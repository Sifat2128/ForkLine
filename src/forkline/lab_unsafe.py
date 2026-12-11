"""Deliberately unsafe / naive variants used ONLY in ForkLine Race Lab (FORKLINE_LAB_MODE=naive).

Never used in production defaults. Each function omits a specific concurrency guard
so real worker subprocesses visibly exhibit the race condition.
"""

from datetime import datetime, timezone
import os
import signal
import subprocess
import time

from sqlalchemy import text

from forkline.database import SessionLocal
from forkline.job_service import _log_job_event


def naive_claim_next_job(worker_id: str, queue: str = "default") -> int | None:
    """Naive claim: SELECT without FOR UPDATE SKIP LOCKED, widen window, UPDATE by id only."""
    with SessionLocal() as db:
        row = db.execute(
            text(
                "SELECT id FROM jobs "
                "WHERE status = 'QUEUED' AND queue = :q "
                "ORDER BY id ASC LIMIT 1"
            ),
            {"q": queue},
        ).fetchone()
        if row is None:
            return None
        job_id = int(row[0])

    # Widening delay between SELECT and UPDATE exposes the TOCTOU window.
    time.sleep(0.12)

    with SessionLocal() as db:
        now = datetime.now(timezone.utc)
        db.execute(
            text(
                "UPDATE jobs "
                "SET status = 'RUNNING', started_at = :now, worker_id = :wid, "
                "epoch = epoch + 1, context_switches = context_switches + 1 "
                "WHERE id = :id"
            ),
            {"now": now, "wid": worker_id, "id": job_id},
        )
        db.execute(
            text(
                "INSERT INTO job_events (job_id, worker_id, kind, detail) "
                "VALUES (:jid, :wid, 'naive_claim', :detail)"
            ),
            {
                "jid": job_id,
                "wid": worker_id,
                "detail": '{"sql": "UPDATE jobs SET status=\'RUNNING\' WHERE id=:id (NO LOCK, NO STATUS GUARD)"}',
            },
        )
        db.commit()
    return job_id


def naive_cancel_queued_job(job_id: int) -> bool:
    """Naive cancel: UPDATE by id without WHERE status = 'QUEUED' guard."""
    with SessionLocal() as db:
        now = datetime.now(timezone.utc)
        res = db.execute(
            text("UPDATE jobs SET status = 'CANCELLED', finished_at = :now WHERE id = :id"),
            {"now": now, "id": job_id},
        )
        if res.rowcount == 1:
            db.execute(
                text(
                    "INSERT INTO job_events (job_id, kind, detail) "
                    "VALUES (:jid, 'naive_cancel', :detail)"
                ),
                {
                    "jid": job_id,
                    "detail": '{"sql": "UPDATE jobs SET status=\'CANCELLED\' WHERE id=:id (NO QUEUED GUARD)"}',
                },
            )
        db.commit()
        return res.rowcount == 1


def naive_update_job_status(
    job_id: int,
    status: str,
    worker_id: str,
    *,
    exit_code: int | None = None,
    exit_signal: str | None = None,
    failure_reason: str | None = None,
) -> None:
    """Naive status write: overwrites by id with NO epoch or worker_id check."""
    with SessionLocal() as db:
        now = datetime.now(timezone.utc)
        db.execute(
            text(
                "UPDATE jobs SET status = :st, finished_at = :now, worker_id = :wid, "
                "pgid = NULL, exit_code = :ec, exit_signal = :sig, failure_reason = :reason "
                "WHERE id = :id"
            ),
            {
                "st": status,
                "now": now,
                "wid": worker_id,
                "ec": exit_code,
                "sig": exit_signal,
                "reason": failure_reason,
                "id": job_id,
            },
        )
        db.execute(
            text(
                "INSERT INTO job_events (job_id, worker_id, kind, detail) "
                "VALUES (:jid, :wid, 'naive_write', :detail)"
            ),
            {
                "jid": job_id,
                "wid": worker_id,
                "detail": f'{{"to": "{status}", "sql": "UPDATE jobs SET status=:st WHERE id=:id (NO EPOCH CHECK)"}}',
            },
        )
        db.commit()


def naive_recover_jobs_from_offline_workers() -> list[int]:
    """Naive recovery: marks stale workers OFFLINE, then unconditionally requeues without SKIP LOCKED."""
    stale_ttl = float(os.getenv("FORKLINE_STALE_TIMEOUT", "15"))
    with SessionLocal() as db:
        db.execute(
            text(
                "UPDATE workers SET status = 'OFFLINE' "
                "WHERE status = 'ACTIVE' AND last_heartbeat < NOW() - (:ttl || ' seconds')::interval"
            ),
            {"ttl": str(stale_ttl)},
        )
        rows = db.execute(
            text(
                "SELECT j.id FROM jobs j JOIN workers w ON j.worker_id = w.id "
                "WHERE j.status IN ('RUNNING', 'SUSPENDED') AND w.status = 'OFFLINE'"
            )
        ).fetchall()
        db.commit()

    if not rows:
        return []

    # Widening delay lets concurrent SIGUSR1-woken workers all requeue the same job.
    time.sleep(0.1)
    recovered: list[int] = []
    with SessionLocal() as db:
        for (job_id,) in rows:
            db.execute(
                text(
                    "UPDATE jobs SET status = 'QUEUED', worker_id = NULL, "
                    "started_at = NULL, suspended_at = NULL, pgid = NULL, "
                    "epoch = epoch + 1 WHERE id = :id"
                ),
                {"id": job_id},
            )
            db.execute(
                text(
                    "INSERT INTO job_events (job_id, kind, detail) "
                    "VALUES (:jid, 'naive_recovery', :detail)"
                ),
                {
                    "jid": job_id,
                    "detail": '{"sql": "UPDATE jobs SET status=\'QUEUED\', epoch=epoch+1 WHERE id=:id (UNCONDITIONAL)"}',
                },
            )
            recovered.append(int(job_id))
        db.commit()
    return recovered


def naive_update_worker_heartbeat(worker_id: str) -> bool:
    """Naive heartbeat: upserts worker back to ACTIVE even if already marked OFFLINE."""
    with SessionLocal() as db:
        db.execute(
            text(
                "INSERT INTO workers (id, last_heartbeat, status) VALUES (:id, NOW(), 'ACTIVE') "
                "ON CONFLICT (id) DO UPDATE SET last_heartbeat = NOW(), status = 'ACTIVE'"
            ),
            {"id": worker_id},
        )
        db.execute(
            text(
                "INSERT INTO job_events (worker_id, kind, detail) "
                "VALUES (:wid, 'naive_heartbeat', :detail)"
            ),
            {
                "wid": worker_id,
                "detail": '{"sql": "ON CONFLICT DO UPDATE status=\'ACTIVE\'"}',
            },
        )
        db.commit()
    return True


def naive_watchdog_killpg(
    job_id: int,
    pgid: int,
    killpg_grace: float,
    worker_id: str,
) -> None:
    """Naive watchdog: fires killpg + TIMED_OUT without transition_lock or proc.poll()."""
    fired_ms = round(time.monotonic() * 1000, 3)
    with SessionLocal() as db:
        db.execute(
            text(
                "INSERT INTO job_events (job_id, worker_id, kind, detail) "
                "VALUES (:jid, :wid, 'naive_watchdog_fired', :detail)"
            ),
            {
                "jid": job_id,
                "wid": worker_id,
                "detail": f'{{"fired_ms": {fired_ms}, "pgid": {pgid}}}',
            },
        )
        db.commit()

    try:
        os.killpg(pgid, signal.SIGCONT)
        os.killpg(pgid, signal.SIGTERM)
    except ProcessLookupError:
        pass

    time.sleep(min(0.15, killpg_grace))
    try:
        os.killpg(pgid, 0)
        os.killpg(pgid, signal.SIGKILL)
    except ProcessLookupError:
        pass

    naive_update_job_status(
        job_id,
        "TIMED_OUT",
        worker_id,
        exit_code=None,
        exit_signal=None,
        failure_reason="Watchdog deadline fired (no lock / no poll check)",
    )
