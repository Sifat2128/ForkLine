from datetime import datetime, timedelta, timezone
import json
import os
import signal
import socket
import time

from pydantic import BaseModel
from sqlalchemy import exists, func, select
from sqlalchemy.exc import IntegrityError

from forkline.database import SessionLocal
from . import models

AGING_SECONDS_PER_PRIORITY = 10.0


def _get_stale_timeout_seconds(override: float | None = None) -> float:
    if override is not None:
        return float(override)
    return float(os.getenv("FORKLINE_STALE_TIMEOUT", "15"))


def _log_job_event(
    db,
    *,
    kind: str,
    job_id: int | None = None,
    worker_id: str | None = None,
    epoch: int | None = None,
    run_id: str | None = None,
    detail: dict | None = None,
) -> None:
    event = models.JobEvent(
        run_id=run_id,
        job_id=job_id,
        worker_id=worker_id,
        kind=kind,
        epoch=epoch,
        detail=json.dumps(detail) if detail is not None else None,
    )
    db.add(event)


def _log_fenced_event(
    *,
    kind: str = "fenced",
    job_id: int | None = None,
    worker_id: str | None = None,
    epoch: int | None = None,
    detail: dict | None = None,
) -> None:
    try:
        with SessionLocal() as db:
            _log_job_event(
                db,
                kind=kind,
                job_id=job_id,
                worker_id=worker_id,
                epoch=epoch,
                detail=detail,
            )
            db.commit()
    except Exception:
        pass


def _is_task_runner_pgid(pgid: int) -> bool:
    cmdline_path = f"/proc/{pgid}/cmdline"
    try:
        with open(cmdline_path, "rb") as fh:
            raw = fh.read().replace(b"\x00", b" ").decode("utf-8", errors="ignore")
        return "forkline.task_runner" in raw
    except OSError:
        return False


def _kill_orphan_pgid(pgid: int) -> bool:
    if not _is_task_runner_pgid(pgid):
        return False
    try:
        os.killpg(pgid, signal.SIGCONT)
        os.killpg(pgid, signal.SIGKILL)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return False


def submit_job(
    task_name: str,
    task_input: BaseModel,
    priority: int = 0,
    queue: str = "default",
) -> int:
    with SessionLocal() as db:
        try:
            job = models.Job(
                task_name=task_name,
                queue=queue,
                priority=priority,
                payload=task_input.model_dump_json(),
            )

            db.add(job)
            db.flush()
            _log_job_event(
                db,
                kind="state_change",
                job_id=job.id,
                epoch=job.epoch,
                detail={
                    "to": "QUEUED",
                    "task_name": task_name,
                    "queue": queue,
                    "priority": priority,
                },
            )
            db.commit()
            db.refresh(job)

            return job.id

        except Exception:
            db.rollback()
            raise


def list_jobs(limit: int = 20, queue: str | None = None) -> list[models.Job]:
    with SessionLocal() as db:
        query = db.query(models.Job)
        if queue is not None:
            query = query.filter(models.Job.queue == queue)
        return query.order_by(models.Job.id.desc()).limit(limit).all()


def get_job(job_id: int) -> models.Job | None:
    with SessionLocal() as db:
        return db.query(models.Job).filter(models.Job.id == job_id).first()


def cancel_queued_job(job_id: int) -> bool:
    with SessionLocal() as db:
        try:
            now = datetime.now(timezone.utc)
            result = (
                db.query(models.Job)
                .filter(models.Job.id == job_id)
                .filter(models.Job.status == "QUEUED")
                .update(
                    {
                        models.Job.status: "CANCELLED",
                        models.Job.finished_at: now,
                    },
                    synchronize_session=False,
                )
            )
            if result == 1:
                _log_job_event(
                    db,
                    kind="state_change",
                    job_id=job_id,
                    detail={"from": "QUEUED", "to": "CANCELLED"},
                )
                db.commit()
                return True

            current = db.get(models.Job, job_id)
            db.commit()
            _log_fenced_event(
                kind="write_rejected",
                job_id=job_id,
                epoch=current.epoch if current else None,
                detail={
                    "operation": "cancel_queued_job",
                    "current_status": current.status if current else None,
                    "rows": 0,
                },
            )
            return False

        except Exception:
            db.rollback()
            raise


def claim_next_job(worker_id: str, queue: str = "default") -> int | None:
    with SessionLocal() as db:
        try:
            worker = db.get(models.Worker, worker_id)
            if worker is not None and worker.status != "ACTIVE":
                return None

            effective_priority = (
                models.Job.priority
                + func.extract("epoch", func.now() - models.Job.created_at)
                / AGING_SECONDS_PER_PRIORITY
            )
            statement = (
                select(models.Job)
                .where(models.Job.status == "QUEUED")
                .where(models.Job.queue == queue)
                .order_by(effective_priority.desc(), models.Job.id.asc())
                .with_for_update(skip_locked=True)
                .limit(1)
            )

            job = db.execute(statement).scalar_one_or_none()

            if job is None:
                return None

            job.status = "RUNNING"
            job.started_at = datetime.now(timezone.utc)
            job.finished_at = None
            job.suspended_at = None
            job.worker_id = worker_id
            job.epoch = (job.epoch or 0) + 1
            job.context_switches = (job.context_switches or 0) + 1

            _log_job_event(
                db,
                kind="state_change",
                job_id=job.id,
                worker_id=worker_id,
                epoch=job.epoch,
                detail={
                    "from": "QUEUED",
                    "to": "RUNNING",
                    "queue": queue,
                    "epoch": job.epoch,
                },
            )
            db.commit()

            return job.id

        except Exception:
            db.rollback()
            raise


def record_job_pgid(
    job_id: int,
    pgid: int,
    worker_id: str,
    epoch: int | None = None,
) -> bool:
    with SessionLocal() as db:
        try:
            query = (
                db.query(models.Job)
                .filter(models.Job.id == job_id)
                .filter(models.Job.worker_id == worker_id)
                .filter(models.Job.status.in_(["RUNNING", "SUSPENDED"]))
            )
            if epoch is not None:
                query = query.filter(models.Job.epoch == epoch)

            result = query.update(
                {models.Job.pgid: pgid},
                synchronize_session=False,
            )
            if result == 1:
                _log_job_event(
                    db,
                    kind="pgid_recorded",
                    job_id=job_id,
                    worker_id=worker_id,
                    epoch=epoch,
                    detail={"pgid": pgid},
                )
            db.commit()
            return result == 1
        except Exception:
            db.rollback()
            raise


def record_child_reaped(
    job_id: int,
    worker_id: str,
    epoch: int | None,
    exit_code: int | None,
    exit_signal: str | None,
    reaped_ms: float,
    reaped_wall_ts: float | None = None,
) -> None:
    """Record ground-truth child process reap facts independent of status writes."""
    try:
        with SessionLocal() as db:
            _log_job_event(
                db,
                kind="child_reaped",
                job_id=job_id,
                worker_id=worker_id,
                epoch=epoch,
                detail={
                    "exit_code": exit_code,
                    "exit_signal": exit_signal,
                    "reaped_ms": reaped_ms,
                    "reaped_wall_ts": reaped_wall_ts if reaped_wall_ts is not None else time.time(),
                },
            )
            db.commit()
    except Exception:
        pass


def record_timeout_lost_race(
    job_id: int,
    worker_id: str,
    epoch: int | None,
    reaped_ms: float,
    reaped_wall_ts: float,
    timeout_requested_ms: float,
) -> None:
    """Record when a child exited 0 right before a timeout killpg landed."""
    try:
        with SessionLocal() as db:
            _log_job_event(
                db,
                kind="timeout_lost_race",
                job_id=job_id,
                worker_id=worker_id,
                epoch=epoch,
                detail={
                    "reaped_ms": reaped_ms,
                    "reaped_wall_ts": reaped_wall_ts,
                    "timeout_requested_ms": timeout_requested_ms,
                },
            )
            db.commit()
    except Exception:
        pass


def suspend_job(
    job_id: int,
    worker_id: str | None = None,
    epoch: int | None = None,
) -> bool:
    with SessionLocal() as db:
        try:
            now = datetime.now(timezone.utc)
            query = (
                db.query(models.Job)
                .filter(models.Job.id == job_id)
                .filter(models.Job.status == "RUNNING")
            )
            if worker_id is not None:
                query = query.filter(models.Job.worker_id == worker_id)
            if epoch is not None:
                query = query.filter(models.Job.epoch == epoch)

            result = query.update(
                {
                    models.Job.status: "SUSPENDED",
                    models.Job.suspended_at: now,
                    models.Job.preemptions: models.Job.preemptions + 1,
                },
                synchronize_session=False,
            )
            if result == 1:
                _log_job_event(
                    db,
                    kind="state_change",
                    job_id=job_id,
                    worker_id=worker_id,
                    epoch=epoch,
                    detail={"from": "RUNNING", "to": "SUSPENDED"},
                )
            db.commit()
            return result == 1
        except Exception:
            db.rollback()
            raise


def resume_job(
    job_id: int,
    worker_id: str | None = None,
    epoch: int | None = None,
) -> bool:
    with SessionLocal() as db:
        try:
            query = (
                db.query(models.Job)
                .filter(models.Job.id == job_id)
                .filter(models.Job.status == "SUSPENDED")
            )
            if worker_id is not None:
                query = query.filter(models.Job.worker_id == worker_id)
            if epoch is not None:
                query = query.filter(models.Job.epoch == epoch)

            result = query.update(
                {
                    models.Job.status: "RUNNING",
                    models.Job.suspended_at: None,
                    models.Job.context_switches: models.Job.context_switches + 1,
                },
                synchronize_session=False,
            )
            if result == 1:
                _log_job_event(
                    db,
                    kind="state_change",
                    job_id=job_id,
                    worker_id=worker_id,
                    epoch=epoch,
                    detail={"from": "SUSPENDED", "to": "RUNNING"},
                )
            db.commit()
            return result == 1
        except Exception:
            db.rollback()
            raise


def update_job_status(
    job_id: int,
    status: str,
    worker_id: str,
    *,
    epoch: int | None = None,
    exit_code: int | None = None,
    exit_signal: str | None = None,
    failure_reason: str | None = None,
) -> None:
    allowed_statuses = {"COMPLETED", "FAILED", "TIMED_OUT"}

    if status not in allowed_statuses:
        raise ValueError(f"Invalid final status: {status}")

    with SessionLocal() as db:
        try:
            now = datetime.now(timezone.utc)
            query = (
                db.query(models.Job)
                .filter(models.Job.id == job_id)
                .filter(models.Job.status.in_(["RUNNING", "SUSPENDED"]))
                .filter(models.Job.worker_id == worker_id)
            )
            if epoch is not None:
                query = query.filter(models.Job.epoch == epoch)

            result = query.update(
                {
                    models.Job.status: status,
                    models.Job.finished_at: now,
                    models.Job.suspended_at: None,
                    models.Job.pgid: None,
                    models.Job.exit_code: exit_code,
                    models.Job.exit_signal: exit_signal,
                    models.Job.failure_reason: failure_reason,
                },
                synchronize_session=False,
            )

            if result != 1:
                current = db.get(models.Job, job_id)
                db.rollback()
                _log_fenced_event(
                    kind="fenced",
                    job_id=job_id,
                    worker_id=worker_id,
                    epoch=epoch,
                    detail={
                        "attempted_status": status,
                        "stale_epoch": epoch,
                        "current_epoch": current.epoch if current else None,
                        "current_status": current.status if current else None,
                        "current_worker": current.worker_id if current else None,
                        "rows": 0,
                    },
                )
                epoch_info = f" (epoch={epoch})" if epoch is not None else ""
                raise ValueError(
                    f"Cannot update job {job_id}{epoch_info}: stale epoch, "
                    f"not RUNNING/SUSPENDED, or worker {worker_id} does not own it"
                )

            _log_job_event(
                db,
                kind="state_change",
                job_id=job_id,
                worker_id=worker_id,
                epoch=epoch,
                detail={
                    "to": status,
                    "exit_code": exit_code,
                    "exit_signal": exit_signal,
                    "failure_reason": failure_reason,
                },
            )
            db.commit()

        except ValueError:
            raise
        except Exception:
            db.rollback()
            raise


def update_worker_heartbeat(worker_id: str, *, allow_create: bool = True) -> bool:
    with SessionLocal() as db:
        try:
            now = datetime.now(timezone.utc)
            updated = (
                db.query(models.Worker)
                .filter(models.Worker.id == worker_id)
                .filter(models.Worker.status == "ACTIVE")
                .update(
                    {models.Worker.last_heartbeat: now},
                    synchronize_session=False,
                )
            )
            if updated == 1:
                _log_job_event(
                    db,
                    kind="heartbeat_accepted",
                    worker_id=worker_id,
                    detail={"status": "ACTIVE"},
                )
                db.commit()
                return True

            existing = db.get(models.Worker, worker_id)
            if existing is not None:
                _log_job_event(
                    db,
                    kind="heartbeat_rejected",
                    worker_id=worker_id,
                    detail={"current_status": existing.status},
                )
                db.commit()
                return False

            if not allow_create:
                db.commit()
                return False

            worker = models.Worker(
                id=worker_id,
                last_heartbeat=now,
                status="ACTIVE",
            )
            db.add(worker)
            _log_job_event(
                db,
                kind="heartbeat_accepted",
                worker_id=worker_id,
                detail={"created": True, "status": "ACTIVE"},
            )
            db.commit()
            return True

        except IntegrityError:
            db.rollback()
            return False
        except Exception:
            db.rollback()
            raise


def mark_worker_offline(worker_id: str) -> None:
    with SessionLocal() as db:
        try:
            worker = db.get(models.Worker, worker_id)

            if worker is not None:
                worker.status = "OFFLINE"
                _log_job_event(
                    db,
                    kind="worker_declared_offline",
                    worker_id=worker_id,
                    detail={"reason": "graceful_or_explicit"},
                )
                db.commit()

        except Exception:
            db.rollback()
            raise


def mark_stale_workers_offline(timeout_seconds: float | None = None) -> list[str]:
    ttl = _get_stale_timeout_seconds(timeout_seconds)
    cutoff_time = datetime.now(timezone.utc) - timedelta(seconds=ttl)
    with SessionLocal() as db:
        try:
            stale_workers = (
                db.query(models.Worker)
                .filter(
                    models.Worker.status == "ACTIVE",
                    models.Worker.last_heartbeat < cutoff_time,
                )
                .all()
            )
            stale_ids = [worker.id for worker in stale_workers]
            for worker in stale_workers:
                worker.status = "OFFLINE"
                _log_job_event(
                    db,
                    kind="worker_declared_offline",
                    worker_id=worker.id,
                    detail={"reason": "stale_heartbeat", "ttl_seconds": ttl},
                )
            db.commit()
            return stale_ids
        except Exception:
            db.rollback()
            raise


def recover_jobs_from_offline_workers(
    timeout_seconds: float | None = None,
) -> list[int]:
    """Requeue running/suspended jobs assigned to offline workers safely."""
    mark_stale_workers_offline(timeout_seconds=timeout_seconds)
    local_host = socket.gethostname()

    with SessionLocal() as db:
        try:
            stuck_jobs = (
                db.query(
                    models.Job.id,
                    models.Job.worker_id,
                    models.Job.epoch,
                    models.Job.pgid,
                )
                .join(
                    models.Worker,
                    models.Job.worker_id == models.Worker.id,
                )
                .filter(models.Job.status.in_(["RUNNING", "SUSPENDED"]))
                .filter(models.Worker.status == "OFFLINE")
                .with_for_update(skip_locked=True)
                .all()
            )

            recovered_job_ids = []
            orphan_targets: list[tuple[int, int, str]] = []

            for job_id, expected_worker_id, expected_epoch, old_pgid in stuck_jobs:
                offline_worker_exists = exists().where(
                    models.Worker.id == expected_worker_id,
                    models.Worker.status == "OFFLINE",
                )

                result = (
                    db.query(models.Job)
                    .filter(models.Job.id == job_id)
                    .filter(models.Job.status.in_(["RUNNING", "SUSPENDED"]))
                    .filter(models.Job.worker_id == expected_worker_id)
                    .filter(models.Job.epoch == expected_epoch)
                    .filter(offline_worker_exists)
                    .update(
                        {
                            models.Job.status: "QUEUED",
                            models.Job.worker_id: None,
                            models.Job.started_at: None,
                            models.Job.suspended_at: None,
                            models.Job.pgid: None,
                            models.Job.epoch: models.Job.epoch + 1,
                        },
                        synchronize_session=False,
                    )
                )

                if result == 1:
                    recovered_job_ids.append(job_id)
                    _log_job_event(
                        db,
                        kind="epoch_bump",
                        job_id=job_id,
                        worker_id=expected_worker_id,
                        epoch=expected_epoch + 1,
                        detail={
                            "from_epoch": expected_epoch,
                            "to_epoch": expected_epoch + 1,
                            "from_worker": expected_worker_id,
                            "old_pgid": old_pgid,
                        },
                    )
                    if old_pgid and expected_worker_id:
                        worker_host = expected_worker_id.rsplit("-", 1)[0]
                        if worker_host == local_host:
                            orphan_targets.append((job_id, old_pgid, expected_worker_id))

            db.commit()

            # Only the winning recovery transaction kills orphan task_runner groups.
            for job_id, old_pgid, old_wid in orphan_targets:
                if _kill_orphan_pgid(old_pgid):
                    _log_fenced_event(
                        kind="orphan_killed",
                        job_id=job_id,
                        worker_id=old_wid,
                        detail={"pgid": old_pgid, "from_worker": old_wid},
                    )

            return recovered_job_ids

        except Exception:
            db.rollback()
            raise
