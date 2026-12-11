import asyncio
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import sys
import threading
import time
from typing import Any

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import FileResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field, ValidationError
from pydantic_core import PydanticUndefined
from sqlalchemy import func

from forkline import models
from forkline.database import SessionLocal
from forkline.job_service import (
    AGING_SECONDS_PER_PRIORITY,
    cancel_queued_job,
    claim_next_job,
    get_job,
    mark_worker_offline,
    record_job_pgid,
    recover_jobs_from_offline_workers,
    resume_job,
    submit_job,
    suspend_job,
    update_job_status,
    update_worker_heartbeat,
)
from forkline.schemas import WaitTaskInput
from forkline.tasks import TASK_REGISTRY
from forkline.web.process_manager import process_manager
from forkline.web.race_orchestrator import RACE_METADATA, race_orchestrator

STATIC_DIR = Path(__file__).resolve().parent / "static"
LOCAL_HOSTNAME = socket.gethostname()

TERMINAL_JOB_STATUSES = {"COMPLETED", "FAILED", "TIMED_OUT", "CANCELLED"}
CONTROL_PLANE_CONFIG = {
    "heartbeat_interval_seconds": 5,
    "stale_heartbeat_seconds": 15,
    "recovery_interval_seconds": 10,
    "job_timeout_seconds": 10,
    "killpg_grace_seconds": 3,
}


@dataclass
class _ObservedJob:
    last_status: str
    last_worker_id: str | None
    finished_at: datetime | None = None
    recovered: bool = False
    recovery_count: int = 0
    recovered_from_worker: str | None = None
    recovered_at: datetime | None = None


@dataclass
class _ObservedWorker:
    last_health_state: str


class ControlPlaneTracker:
    """Tracks state transitions across PostgreSQL polls to enrich UI telemetry."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._seeded = False
        self._jobs: dict[int, _ObservedJob] = {}
        self._workers: dict[str, _ObservedWorker] = {}
        self._events: deque[dict[str, Any]] = deque(maxlen=80)
        self._event_seq = 0

    def record_event(
        self,
        level: str,
        kind: str,
        message: str,
        *,
        job_id: int | None = None,
        worker_id: str | None = None,
        timestamp: datetime | None = None,
    ) -> None:
        ts = timestamp or datetime.now(timezone.utc)
        with self._lock:
            self._append_event_locked(
                level=level,
                kind=kind,
                message=message,
                job_id=job_id,
                worker_id=worker_id,
                timestamp=ts,
            )

    def _append_event_locked(
        self,
        *,
        level: str,
        kind: str,
        message: str,
        job_id: int | None,
        worker_id: str | None,
        timestamp: datetime,
    ) -> None:
        self._event_seq += 1
        self._events.appendleft(
            {
                "id": self._event_seq,
                "timestamp": timestamp.isoformat(),
                "level": level,
                "kind": kind,
                "message": message,
                "job_id": job_id,
                "worker_id": worker_id,
            }
        )

    def reconcile(
        self,
        jobs: list[models.Job],
        workers_meta: list[dict[str, Any]],
        job_telemetry: dict[int, dict[str, Any]],
        now: datetime,
    ) -> tuple[dict[int, dict[str, Any]], list[dict[str, Any]]]:
        with self._lock:
            first_pass = not self._seeded
            job_extra: dict[int, dict[str, Any]] = {}

            for job in jobs:
                prev = self._jobs.get(job.id)
                telem = job_telemetry.get(job.id, {})
                finished_at = getattr(job, "finished_at", None)

                if prev is None:
                    obs = _ObservedJob(
                        last_status=job.status,
                        last_worker_id=job.worker_id,
                        finished_at=finished_at,
                        recovered=bool(telem.get("log_recovered")),
                        recovery_count=1 if telem.get("log_recovered") else 0,
                    )
                    self._jobs[job.id] = obs
                    if not first_pass and job.status == "QUEUED":
                        self._append_event_locked(
                            level="info",
                            kind="queued",
                            message=f"Job #{job.id} ({job.task_name}) queued",
                            job_id=job.id,
                            worker_id=None,
                            timestamp=now,
                        )
                else:
                    obs = prev
                    if (
                        prev.last_status == "RUNNING"
                        and job.status == "QUEUED"
                        and job.worker_id is None
                    ):
                        obs.recovered = True
                        obs.recovery_count += 1
                        obs.recovered_from_worker = prev.last_worker_id
                        obs.recovered_at = now
                        obs.finished_at = None
                        self._append_event_locked(
                            level="warn",
                            kind="recovery",
                            message=(
                                f"Job #{job.id} ({job.task_name}) recovered & requeued "
                                f"from offline worker {prev.last_worker_id or 'unknown'}"
                            ),
                            job_id=job.id,
                            worker_id=prev.last_worker_id,
                            timestamp=now,
                        )
                    elif prev.last_status != job.status:
                        if job.status == "RUNNING":
                            obs.finished_at = None
                            self._append_event_locked(
                                level="info",
                                kind="claimed",
                                message=(
                                    f"Job #{job.id} ({job.task_name}) claimed by "
                                    f"{job.worker_id or 'worker'}"
                                ),
                                job_id=job.id,
                                worker_id=job.worker_id,
                                timestamp=now,
                            )
                        elif job.status in TERMINAL_JOB_STATUSES:
                            if obs.finished_at is None:
                                obs.finished_at = finished_at or now
                            if job.status == "COMPLETED":
                                self._append_event_locked(
                                    level="success",
                                    kind="completed",
                                    message=(
                                        f"Job #{job.id} ({job.task_name}) completed "
                                        f"by {job.worker_id or 'worker'}"
                                    ),
                                    job_id=job.id,
                                    worker_id=job.worker_id,
                                    timestamp=now,
                                )
                            elif job.status == "TIMED_OUT":
                                self._append_event_locked(
                                    level="danger",
                                    kind="timeout",
                                    message=(
                                        f"Job #{job.id} ({job.task_name}) timed out (>10s); "
                                        "process group terminated via os.killpg"
                                    ),
                                    job_id=job.id,
                                    worker_id=job.worker_id,
                                    timestamp=now,
                                )
                            elif job.status == "FAILED":
                                reason = telem.get("failure_reason")
                                detail = f": {reason}" if reason else ""
                                self._append_event_locked(
                                    level="danger",
                                    kind="failed",
                                    message=f"Job #{job.id} ({job.task_name}) failed{detail}",
                                    job_id=job.id,
                                    worker_id=job.worker_id,
                                    timestamp=now,
                                )
                            elif job.status == "CANCELLED":
                                self._append_event_locked(
                                    level="muted",
                                    kind="cancelled",
                                    message=f"Job #{job.id} ({job.task_name}) cancelled while QUEUED",
                                    job_id=job.id,
                                    worker_id=None,
                                    timestamp=now,
                                )
                    elif job.status in TERMINAL_JOB_STATUSES and obs.finished_at is None:
                        obs.finished_at = finished_at

                    obs.last_status = job.status
                    obs.last_worker_id = job.worker_id

                if telem.get("log_recovered") and not obs.recovered:
                    obs.recovered = True
                    obs.recovery_count = max(obs.recovery_count, 1)

                job_extra[job.id] = {
                    "finished_at": _serialize_dt(finished_at or obs.finished_at),
                    "recovered": obs.recovered,
                    "recovery_count": obs.recovery_count,
                    "recovered_from_worker": obs.recovered_from_worker,
                    "recovered_at": _serialize_dt(obs.recovered_at),
                    "exit_code": getattr(job, "exit_code", None) if getattr(job, "exit_code", None) is not None else telem.get("exit_code"),
                    "exit_signal": getattr(job, "exit_signal", None),
                    "failure_reason": getattr(job, "failure_reason", None) or telem.get("failure_reason"),
                    "timed_out_killpg": bool(
                        telem.get("timed_out_killpg") or job.status == "TIMED_OUT"
                    ),
                    "spawned_child_pids": list(telem.get("spawned_child_pids", [])),
                    "fenced_events": list(telem.get("fenced_events", [])),
                }

            for w in workers_meta:
                wid = w["id"]
                health = w["health_state"]
                prev_w = self._workers.get(wid)
                if prev_w is None:
                    self._workers[wid] = _ObservedWorker(last_health_state=health)
                    if not first_pass and health in {"ACTIVE", "STOPPING"}:
                        self._append_event_locked(
                            level="success",
                            kind="worker_online",
                            message=f"Worker {wid} ({w['source']}) registered ACTIVE",
                            job_id=None,
                            worker_id=wid,
                            timestamp=now,
                        )
                else:
                    if prev_w.last_health_state != health:
                        if health == "STALE":
                            self._append_event_locked(
                                level="warn",
                                kind="worker_stale",
                                message=f"Worker {wid} heartbeat exceeded 15s TTL (STALE)",
                                job_id=None,
                                worker_id=wid,
                                timestamp=now,
                            )
                        elif health == "DEAD_AWAITING_RECOVERY":
                            self._append_event_locked(
                                level="danger",
                                kind="worker_dead",
                                message=(
                                    f"Worker {wid} process died without graceful OFFLINE "
                                    "(awaiting 15s recovery)"
                                ),
                                job_id=None,
                                worker_id=wid,
                                timestamp=now,
                            )
                        elif health in {"OFFLINE", "CRASHED"}:
                            self._append_event_locked(
                                level="danger" if health == "CRASHED" else "muted",
                                kind="worker_offline",
                                message=(
                                    f"Worker {wid} marked OFFLINE"
                                    + (
                                        f" (exit code {w['exit_code']})"
                                        if w.get("exit_code") is not None
                                        else ""
                                    )
                                ),
                                job_id=None,
                                worker_id=wid,
                                timestamp=now,
                            )
                        elif health == "ACTIVE" and prev_w.last_health_state in {
                            "OFFLINE",
                            "CRASHED",
                            "STALE",
                        }:
                            self._append_event_locked(
                                level="success",
                                kind="worker_online",
                                message=f"Worker {wid} is ACTIVE",
                                job_id=None,
                                worker_id=wid,
                                timestamp=now,
                            )
                    prev_w.last_health_state = health

            self._seeded = True
            return job_extra, list(self._events)

    def get_job_extra(self, job_id: int) -> dict[str, Any]:
        with self._lock:
            obs = self._jobs.get(job_id)
            if obs is None:
                return {
                    "finished_at": None,
                    "recovered": False,
                    "recovery_count": 0,
                    "recovered_from_worker": None,
                    "recovered_at": None,
                }
            return {
                "finished_at": _serialize_dt(obs.finished_at),
                "recovered": obs.recovered,
                "recovery_count": obs.recovery_count,
                "recovered_from_worker": obs.recovered_from_worker,
                "recovered_at": _serialize_dt(obs.recovered_at),
            }


tracker = ControlPlaneTracker()


@asynccontextmanager
async def lifespan(app: FastAPI):
    loop = asyncio.get_running_loop()
    shutdown_event = asyncio.Event()
    app.state.shutdown_event = shutdown_event

    previous_handlers: dict[int, Any] = {}

    if threading.current_thread() is threading.main_thread():
        def _handle_shutdown_signal(signum: int, frame: Any) -> None:
            if not loop.is_closed():
                try:
                    loop.call_soon_threadsafe(shutdown_event.set)
                except RuntimeError:
                    pass
            prev = previous_handlers.get(signum)
            if callable(prev):
                prev(signum, frame)

        for sig in (signal.SIGINT, signal.SIGTERM):
            previous_handlers[sig] = signal.getsignal(sig)
            signal.signal(sig, _handle_shutdown_signal)

    try:
        yield
    finally:
        shutdown_event.set()
        if threading.current_thread() is threading.main_thread():
            for sig, prev in previous_handlers.items():
                signal.signal(sig, prev)
        active_run = race_orchestrator.get_active_run_id()
        if active_run is not None:
            race_orchestrator.abort_run(active_run)
        process_manager.cleanup_all()


app = FastAPI(title="Forkline Control Plane", lifespan=lifespan)
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")


class SubmitJobRequest(BaseModel):
    task_name: str = "wait"
    priority: int = 0
    payload: dict[str, Any] = Field(default_factory=dict)


def _serialize_dt(dt: datetime | None) -> str | None:
    return dt.isoformat() if dt is not None else None


def _compute_job_timings(
    job: models.Job,
    now: datetime,
    finished_dt: datetime | None = None,
) -> dict[str, float | None]:
    created_at = getattr(job, "created_at", None)
    started_at = getattr(job, "started_at", None)
    finished_at = finished_dt if finished_dt is not None else getattr(job, "finished_at", None)

    created_utc = (
        created_at if created_at is None or created_at.tzinfo is not None else created_at.replace(tzinfo=timezone.utc)
    )
    started_utc = (
        started_at if started_at is None or started_at.tzinfo is not None else started_at.replace(tzinfo=timezone.utc)
    )
    finished_utc = (
        finished_at if finished_at is None or finished_at.tzinfo is not None else finished_at.replace(tzinfo=timezone.utc)
    )

    effective_priority = float(job.priority)
    if job.status == "QUEUED" and created_utc is not None:
        wait_sec = max(0.0, (now - created_utc).total_seconds())
        effective_priority = round(job.priority + wait_sec / AGING_SECONDS_PER_PRIORITY, 2)

    queue_wait_sec = None
    if created_utc is not None:
        wait_end = started_utc or finished_utc or now
        queue_wait_sec = round(max(0.0, (wait_end - created_utc).total_seconds()), 2)

    run_time_sec = None
    if started_utc is not None:
        run_end = finished_utc or (None if job.status in TERMINAL_JOB_STATUSES else now)
        if run_end is not None:
            run_time_sec = round(max(0.0, (run_end - started_utc).total_seconds()), 2)

    turnaround_sec = None
    if created_utc is not None and finished_utc is not None:
        turnaround_sec = round(max(0.0, (finished_utc - created_utc).total_seconds()), 2)

    return {
        "effective_priority": effective_priority,
        "queue_wait_seconds": queue_wait_sec,
        "run_time_seconds": run_time_sec,
        "turnaround_seconds": turnaround_sec,
    }


def _parse_worker_identity(worker_id: str) -> tuple[str | None, int | None]:
    if "-" not in worker_id:
        return None, None
    host, raw_pid = worker_id.rsplit("-", 1)
    try:
        return host, int(raw_pid)
    except ValueError:
        return host, None


def _is_local_pid_alive(hostname: str | None, pid: int | None) -> bool | None:
    if pid is None or pid <= 0 or hostname != LOCAL_HOSTNAME:
        return None
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def _suggest_field_default(field_name: str, prop: dict[str, Any], raw_default: Any) -> Any:
    if raw_default is not PydanticUndefined:
        return raw_default
    if field_name == "seconds":
        return 3.0
    field_type = prop.get("type")
    if field_type in {"number", "integer"}:
        if "minimum" in prop:
            return prop["minimum"]
        if "exclusiveMinimum" in prop:
            val = prop["exclusiveMinimum"]
            return val + 1 if field_type == "integer" else val + 1.0
        return 1 if field_type == "integer" else 1.0
    if field_type == "boolean":
        return False
    if "enum" in prop and prop["enum"]:
        return prop["enum"][0]
    return ""


def get_registered_tasks_metadata() -> list[dict[str, Any]]:
    tasks_meta: list[dict[str, Any]] = []
    for task_name, entry in TASK_REGISTRY.items():
        if entry.get("lab_only"):
            continue
        schema_cls = entry["schema"]
        task_fn = entry["function"]
        json_schema = schema_cls.model_json_schema()
        properties = json_schema.get("properties", {})
        required_set = set(json_schema.get("required", []))

        fields: list[dict[str, Any]] = []
        for field_name, model_field in schema_cls.model_fields.items():
            prop = properties.get(field_name, {})
            raw_default = model_field.default
            has_default = raw_default is not PydanticUndefined
            fields.append(
                {
                    "name": field_name,
                    "title": prop.get("title", field_name),
                    "type": prop.get("type", "string"),
                    "required": field_name in required_set,
                    "default": raw_default if has_default else None,
                    "suggested_default": _suggest_field_default(
                        field_name, prop, raw_default
                    ),
                    "gt": prop.get("exclusiveMinimum"),
                    "ge": prop.get("minimum"),
                    "lt": prop.get("exclusiveMaximum"),
                    "le": prop.get("maximum"),
                    "min_length": prop.get("minLength"),
                    "max_length": prop.get("maxLength"),
                    "enum": prop.get("enum"),
                    "description": model_field.description or prop.get("description") or "",
                }
            )

        tasks_meta.append(
            {
                "name": task_name,
                "description": (task_fn.__doc__ or "").strip(),
                "schema_name": schema_cls.__name__,
                "fields": fields,
            }
        )
    return tasks_meta


def _format_validation_error(exc: ValidationError) -> str:
    messages = []
    for err in exc.errors():
        loc = ".".join(str(part) for part in err.get("loc", []))
        msg = err.get("msg", "Invalid value")
        messages.append(f"{loc}: {msg}" if loc else msg)
    return "; ".join(messages) if messages else str(exc)


def get_state_snapshot() -> dict[str, Any]:
    now = datetime.now(timezone.utc)
    managed_processes = process_manager.list_managed()
    managed_by_pid = {proc["pid"]: proc for proc in managed_processes}
    job_telemetry = process_manager.get_job_telemetry()

    with SessionLocal() as db:
        status_rows = (
            db.query(models.Job.status, func.count(models.Job.id))
            .group_by(models.Job.status)
            .all()
        )
        jobs = (
            db.query(models.Job)
            .order_by(models.Job.id.desc())
            .limit(50)
            .all()
        )
        workers = (
            db.query(models.Worker)
            .order_by(models.Worker.last_heartbeat.desc())
            .all()
        )

    job_counts = {
        "QUEUED": 0,
        "RUNNING": 0,
        "SUSPENDED": 0,
        "COMPLETED": 0,
        "TIMED_OUT": 0,
        "FAILED": 0,
        "CANCELLED": 0,
    }
    for status, count in status_rows:
        job_counts[status] = int(count)

    workers_data: list[dict[str, Any]] = []
    for worker in workers:
        host, pid = _parse_worker_identity(worker.id)
        managed = managed_by_pid.get(pid) if pid is not None else None
        is_managed = managed is not None
        hb = worker.last_heartbeat
        seconds_since_hb = None
        if hb is not None:
            hb_utc = hb if hb.tzinfo is not None else hb.replace(tzinfo=timezone.utc)
            seconds_since_hb = round(max(0.0, (now - hb_utc).total_seconds()), 1)

        if is_managed:
            os_alive: bool | None = managed["alive"]
            exit_code = managed["exit_code"]
            stopping = managed["stopping"]
            signal_sent = managed["signal_sent"]
        else:
            os_alive = _is_local_pid_alive(host, pid)
            exit_code = None
            stopping = False
            signal_sent = None

        if worker.status == "OFFLINE":
            health_state = (
                "CRASHED"
                if exit_code is not None and exit_code < 0
                else "OFFLINE"
            )
        else:
            if (is_managed and not os_alive) or (os_alive is False):
                health_state = "DEAD_AWAITING_RECOVERY"
            elif stopping:
                health_state = "STOPPING"
            elif (
                seconds_since_hb is not None
                and seconds_since_hb >= CONTROL_PLANE_CONFIG["stale_heartbeat_seconds"]
            ):
                health_state = "STALE"
            else:
                health_state = "ACTIVE"

        workers_data.append(
            {
                "id": worker.id,
                "hostname": host,
                "pid": pid,
                "source": "UI-MANAGED" if is_managed else "EXTERNAL CLI",
                "is_managed": is_managed,
                "status": worker.status,
                "health_state": health_state,
                "os_alive": os_alive,
                "stopping": stopping,
                "signal_sent": signal_sent,
                "exit_code": exit_code,
                "last_heartbeat": _serialize_dt(hb),
                "seconds_since_heartbeat": seconds_since_hb,
            }
        )

    job_extra, events = tracker.reconcile(jobs, workers_data, job_telemetry, now)

    jobs_data = []
    for job in jobs:
        extra = job_extra.get(job.id, {})
        created_at = getattr(job, "created_at", None)
        started_at = getattr(job, "started_at", None)
        timings = _compute_job_timings(job, now)

        jobs_data.append(
            {
                "id": job.id,
                "task_name": job.task_name,
                "payload": job.payload,
                "status": job.status,
                "priority": job.priority,
                "effective_priority": timings["effective_priority"],
                "epoch": getattr(job, "epoch", 0),
                "pgid": getattr(job, "pgid", None),
                "context_switches": getattr(job, "context_switches", 0),
                "preemptions": getattr(job, "preemptions", 0),
                "worker_id": job.worker_id,
                "created_at": _serialize_dt(created_at),
                "started_at": _serialize_dt(started_at),
                "suspended_at": _serialize_dt(getattr(job, "suspended_at", None)),
                "finished_at": extra.get("finished_at"),
                "queue_wait_seconds": timings["queue_wait_seconds"],
                "run_time_seconds": timings["run_time_seconds"],
                "turnaround_seconds": timings["turnaround_seconds"],
                "recovered": extra.get("recovered", False),
                "recovery_count": extra.get("recovery_count", 0),
                "recovered_from_worker": extra.get("recovered_from_worker"),
                "recovered_at": extra.get("recovered_at"),
                "exit_code": extra.get("exit_code"),
                "exit_signal": extra.get("exit_signal"),
                "failure_reason": extra.get("failure_reason"),
                "timed_out_killpg": extra.get("timed_out_killpg", False),
                "spawned_child_pids": extra.get("spawned_child_pids", []),
                "fenced_events": extra.get("fenced_events", []),
            }
        )

    return {
        "server_time": now.isoformat(),
        "config": CONTROL_PLANE_CONFIG,
        "tasks": get_registered_tasks_metadata(),
        "job_counts": job_counts,
        "jobs": jobs_data,
        "workers": workers_data,
        "managed_processes": managed_processes,
        "events": events,
    }


@app.get("/")
def index():
    index_file = STATIC_DIR / "index.html"
    if not index_file.exists():
        raise HTTPException(status_code=404, detail="index.html not created yet")
    return FileResponse(index_file)


@app.get("/api/tasks")
def api_tasks():
    return {"tasks": get_registered_tasks_metadata()}


@app.get("/api/state")
def api_state():
    return get_state_snapshot()


@app.get("/api/stream")
async def api_stream(request: Request):
    shutdown_event: asyncio.Event | None = getattr(
        request.app.state, "shutdown_event", None
    )

    async def event_generator():
        try:
            while not await request.is_disconnected():
                if shutdown_event is not None and shutdown_event.is_set():
                    break
                try:
                    snapshot = await asyncio.to_thread(get_state_snapshot)
                    yield f"data: {json.dumps(snapshot)}\n\n"
                    interval = 0.5
                except Exception as exc:
                    payload = json.dumps({"detail": str(exc)})
                    yield f"event: db_error\ndata: {payload}\n\n"
                    interval = 1.0

                if shutdown_event is not None:
                    try:
                        await asyncio.wait_for(shutdown_event.wait(), timeout=interval)
                        break
                    except TimeoutError:
                        pass
                else:
                    await asyncio.sleep(interval)
        except asyncio.CancelledError:
            return

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
        },
    )


@app.post("/api/jobs")
def api_submit_job(req: SubmitJobRequest):
    task_definition = TASK_REGISTRY.get(req.task_name)
    if task_definition is None:
        raise HTTPException(status_code=400, detail=f"Unknown task: {req.task_name}")

    schema_cls = task_definition["schema"]

    try:
        task_input = schema_cls.model_validate(req.payload)
    except ValidationError as exc:
        raise HTTPException(status_code=400, detail=_format_validation_error(exc))
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc))

    job_id = submit_job(req.task_name, task_input, priority=req.priority)
    tracker.record_event(
        "info",
        "submitted",
        f"Submitted Job #{job_id} ({req.task_name}, pri={req.priority}) with {task_input.model_dump_json()}",
        job_id=job_id,
    )

    return {
        "id": job_id,
        "task_name": req.task_name,
        "priority": req.priority,
        "payload": task_input.model_dump(),
        "status": "QUEUED",
    }


@app.get("/api/jobs/{job_id}")
def api_get_job(job_id: int):
    job = get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"Job #{job_id} does not exist")

    extra = tracker.get_job_extra(job_id)
    telem = process_manager.get_job_telemetry().get(job_id, {})
    timings = _compute_job_timings(job, datetime.now(timezone.utc))

    return {
        "id": job.id,
        "task_name": job.task_name,
        "status": job.status,
        "priority": job.priority,
        "effective_priority": timings["effective_priority"],
        "epoch": getattr(job, "epoch", 0),
        "pgid": getattr(job, "pgid", None),
        "context_switches": getattr(job, "context_switches", 0),
        "preemptions": getattr(job, "preemptions", 0),
        "payload": job.payload,
        "worker_id": job.worker_id,
        "created_at": _serialize_dt(getattr(job, "created_at", None)),
        "started_at": _serialize_dt(getattr(job, "started_at", None)),
        "suspended_at": _serialize_dt(getattr(job, "suspended_at", None)),
        "finished_at": _serialize_dt(getattr(job, "finished_at", None)) or extra.get("finished_at"),
        "queue_wait_seconds": timings["queue_wait_seconds"],
        "run_time_seconds": timings["run_time_seconds"],
        "turnaround_seconds": timings["turnaround_seconds"],
        "recovered": extra.get("recovered", False),
        "recovery_count": extra.get("recovery_count", 0),
        "recovered_from_worker": extra.get("recovered_from_worker"),
        "recovered_at": extra.get("recovered_at"),
        "exit_code": getattr(job, "exit_code", None) if getattr(job, "exit_code", None) is not None else telem.get("exit_code"),
        "exit_signal": getattr(job, "exit_signal", None),
        "failure_reason": getattr(job, "failure_reason", None) or telem.get("failure_reason"),
        "timed_out_killpg": bool(
            telem.get("timed_out_killpg") or job.status == "TIMED_OUT"
        ),
        "spawned_child_pids": telem.get("spawned_child_pids", []),
        "fenced_events": telem.get("fenced_events", []),
    }


@app.post("/api/jobs/{job_id}/pause")
def api_pause_job(job_id: int):
    job = get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"Job #{job_id} does not exist")
    if job.status != "RUNNING" or not job.pgid:
        raise HTTPException(
            status_code=409,
            detail=f"Job #{job_id} cannot be paused (status={job.status}, pgid={job.pgid}).",
        )

    sig_res = process_manager.signal_process_group(job.pgid, signal.SIGSTOP)
    if sig_res.get("permission_denied"):
        raise HTTPException(status_code=403, detail=sig_res["message"])
    if not sig_res["delivered"]:
        raise HTTPException(status_code=409, detail=sig_res["message"])

    updated = suspend_job(job.id, worker_id=job.worker_id, epoch=job.epoch)
    if not updated:
        process_manager.signal_process_group(job.pgid, signal.SIGCONT)
        raise HTTPException(
            status_code=409,
            detail=f"Job #{job_id} state changed concurrently (epoch={job.epoch}).",
        )

    tracker.record_event(
        "warn",
        "preempted",
        f"Preempted Job #{job_id} via SIGSTOP on PGID {job.pgid} (epoch={job.epoch})",
        job_id=job_id,
        worker_id=job.worker_id,
    )
    return {"id": job_id, "status": "SUSPENDED", "pgid": job.pgid, "signal": "SIGSTOP"}


@app.post("/api/jobs/{job_id}/resume")
def api_resume_job(job_id: int):
    job = get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"Job #{job_id} does not exist")
    if job.status != "SUSPENDED" or not job.pgid:
        raise HTTPException(
            status_code=409,
            detail=f"Job #{job_id} cannot be resumed (status={job.status}, pgid={job.pgid}).",
        )

    sig_res = process_manager.signal_process_group(job.pgid, signal.SIGCONT)
    if sig_res.get("permission_denied"):
        raise HTTPException(status_code=403, detail=sig_res["message"])
    if not sig_res["delivered"]:
        raise HTTPException(status_code=409, detail=sig_res["message"])

    updated = resume_job(job.id, worker_id=job.worker_id, epoch=job.epoch)
    if not updated:
        raise HTTPException(
            status_code=409,
            detail=f"Job #{job_id} state changed concurrently (epoch={job.epoch}).",
        )

    tracker.record_event(
        "info",
        "resumed",
        f"Resumed Job #{job_id} via SIGCONT on PGID {job.pgid} (epoch={job.epoch})",
        job_id=job_id,
        worker_id=job.worker_id,
    )
    return {"id": job_id, "status": "RUNNING", "pgid": job.pgid, "signal": "SIGCONT"}


@app.post("/api/jobs/{job_id}/cancel")
def api_cancel_job(job_id: int):
    cancelled = cancel_queued_job(job_id)
    if cancelled:
        tracker.record_event(
            "muted",
            "cancelled",
            f"Job #{job_id} cancelled while QUEUED",
            job_id=job_id,
        )
        return {"id": job_id, "cancelled": True, "status": "CANCELLED"}

    job = get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"Job #{job_id} does not exist")

    raise HTTPException(
        status_code=409,
        detail=(
            f"Job #{job_id} was not cancelled because its status is {job.status} "
            "(only QUEUED jobs can be cancelled)."
        ),
    )


@app.post("/api/recovery/run")
def api_run_recovery():
    recovered_job_ids = recover_jobs_from_offline_workers()
    if recovered_job_ids:
        tracker.record_event(
            "warn",
            "manual_recovery",
            f"Manual stale-worker recovery requeued jobs: {recovered_job_ids}",
        )
    else:
        tracker.record_event(
            "info",
            "manual_recovery",
            "Manual stale-worker recovery ran: no stuck jobs found",
        )
    return {
        "recovered_job_ids": recovered_job_ids,
        "count": len(recovered_job_ids),
    }


@app.post("/api/workers/spawn")
def api_spawn_worker():
    pid = process_manager.spawn_worker()
    tracker.record_event(
        "success",
        "worker_spawned",
        f"Spawned UI-managed worker PID {pid}",
    )
    return {"pid": pid, "status": "spawned"}


@app.post("/api/workers/{pid}/stop")
def api_stop_worker(pid: int):
    result = process_manager.stop_worker(pid)
    if result["permission_denied"]:
        raise HTTPException(status_code=403, detail=result["message"])
    if result["delivered"]:
        tracker.record_event(
            "warn",
            "worker_sigterm",
            f"Sent SIGTERM (graceful shutdown) to worker PID {pid}",
        )
    return result


@app.post("/api/workers/{pid}/kill")
def api_kill_worker(pid: int):
    result = process_manager.kill_worker(pid)
    if result["permission_denied"]:
        raise HTTPException(status_code=403, detail=result["message"])
    if result["delivered"]:
        tracker.record_event(
            "danger",
            "worker_sigkill",
            f"Sent SIGKILL (-9) to worker PID {pid}",
        )
    return result


@app.post("/api/workers/{pid}/dismiss")
def api_dismiss_worker(pid: int):
    dismissed = process_manager.dismiss_worker(pid)
    return {"pid": pid, "dismissed": dismissed}


@app.post("/api/workers/clear-exited")
def api_clear_exited_workers():
    removed = process_manager.clear_exited()
    return {"removed": removed}


# ---------- Race Condition Lab Endpoints ----------


@app.get("/api/races")
def api_list_races():
    return {
        "races": [
            {"id": rid, **meta}
            for rid, meta in RACE_METADATA.items()
        ],
        "active_run_id": race_orchestrator.get_active_run_id(),
    }


@app.post("/api/races/{race_name}/start")
def api_start_race(race_name: str, mode: str = "guarded"):
    if race_name not in RACE_METADATA:
        raise HTTPException(status_code=404, detail=f"Unknown race: {race_name}")
    if mode not in {"naive", "guarded", "both"}:
        raise HTTPException(status_code=400, detail=f"Invalid mode: {mode}")
    try:
        run = race_orchestrator.start_run(race_name, mode=mode)
    except RuntimeError as exc:
        raise HTTPException(status_code=409, detail=str(exc))

    tracker.record_event(
        "race_demo",
        "race_demo",
        f"Started Race Lab run {run.run_id} ({race_name}, mode={mode})",
    )
    return {
        "run_id": run.run_id,
        "race": run.race,
        "mode": run.mode,
        "status": run.status,
    }


@app.get("/api/races/runs/{run_id}")
def api_get_race_run(run_id: str):
    run = race_orchestrator.get_run(run_id)
    if run is None:
        raise HTTPException(status_code=404, detail=f"Run {run_id} not found")
    return run.snapshot()


@app.post("/api/races/runs/{run_id}/abort")
def api_abort_race_run(run_id: str):
    ok = race_orchestrator.abort_run(run_id)
    if not ok:
        raise HTTPException(status_code=404, detail=f"Run {run_id} not found")
    return {"run_id": run_id, "status": "aborted"}


@app.get("/api/races/runs/{run_id}/stream")
async def api_stream_race_run(run_id: str, request: Request):
    run = race_orchestrator.get_run(run_id)
    if run is None:
        raise HTTPException(status_code=404, detail=f"Run {run_id} not found")

    shutdown_event: asyncio.Event | None = getattr(
        request.app.state, "shutdown_event", None
    )

    async def event_generator():
        sent_seq = 0
        try:
            while not await request.is_disconnected():
                if shutdown_event is not None and shutdown_event.is_set():
                    break
                snap = run.snapshot()
                for ev in snap["events"]:
                    if ev["seq"] > sent_seq:
                        sent_seq = ev["seq"]
                        yield f"data: {json.dumps(ev)}\n\n"
                if snap["status"] != "running":
                    yield f"event: done\ndata: {json.dumps(snap)}\n\n"
                    break
                if shutdown_event is not None:
                    try:
                        await asyncio.wait_for(shutdown_event.wait(), timeout=0.1)
                        break
                    except TimeoutError:
                        pass
                else:
                    await asyncio.sleep(0.1)
        except asyncio.CancelledError:
            return

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
        },
    )
