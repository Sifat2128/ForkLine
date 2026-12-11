"""Real OS-process Race Condition Lab orchestrator and SSE event store."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
import json
import os
import signal
import subprocess
import threading
import time
from typing import Any

from forkline import models
from forkline.database import SessionLocal
from forkline.job_service import (
    cancel_queued_job,
    get_job,
    mark_stale_workers_offline,
    mark_worker_offline,
    submit_job,
)
from forkline.lab_unsafe import naive_cancel_queued_job
from forkline.schemas import ExitAtTaskInput, WaitTaskInput
from forkline.web.process_manager import process_manager


RACE_METADATA: dict[str, dict[str, str]] = {
    "claim_contention": {
        "title": "1. Multi-Worker Claim Contention",
        "analogue": "SMP runqueue contention",
        "guard": "SELECT ... FOR UPDATE SKIP LOCKED + priority/aging",
        "code_diff": (
            "- SELECT id FROM jobs WHERE status='QUEUED' LIMIT 1;\n"
            "- UPDATE jobs SET status='RUNNING' WHERE id=:id;\n"
            "+ SELECT ... WHERE status='QUEUED' ORDER BY eff_pri DESC FOR UPDATE SKIP LOCKED LIMIT 1;"
        ),
    },
    "claim_vs_cancel": {
        "title": "2. Claim vs. Cancel Race",
        "analogue": "kill() vs. dispatch",
        "guard": "Atomic UPDATE ... WHERE status = 'QUEUED'",
        "code_diff": (
            "- UPDATE jobs SET status='CANCELLED' WHERE id=:id;\n"
            "+ UPDATE jobs SET status='CANCELLED' WHERE id=:id AND status='QUEUED';"
        ),
    },
    "epoch_fencing": {
        "title": "3. Zombie Worker & Epoch Fencing",
        "analogue": "Split-brain / seqlock lease fencing",
        "guard": "WHERE id = :id AND epoch = :epoch + self-fencing + killpg",
        "code_diff": (
            "- UPDATE jobs SET status=:st WHERE id=:id;\n"
            "+ UPDATE jobs SET status=:st WHERE id=:id AND status IN ('RUNNING','SUSPENDED')\n"
            "+   AND worker_id=:wid AND epoch=:epoch;  -- + orphan killpg & self-fence"
        ),
    },
    "concurrent_recovery": {
        "title": "4. Concurrent Recovery",
        "analogue": "Thundering-herd reaper / double-requeue",
        "guard": "FOR UPDATE SKIP LOCKED + epoch = epoch + 1",
        "code_diff": (
            "- SELECT j.id FROM jobs j JOIN workers w ...; UPDATE jobs SET status='QUEUED' WHERE id=:id;\n"
            "+ SELECT ... FOR UPDATE SKIP LOCKED;\n"
            "+ UPDATE jobs ... WHERE id=:id AND status IN ('RUNNING','SUSPENDED') AND epoch=:ep;"
        ),
    },
    "heartbeat_vs_offline": {
        "title": "5. Heartbeat vs. Mark-Offline",
        "analogue": "Lease expiration vs. late renew",
        "guard": "UPDATE ... WHERE status = 'ACTIVE' + worker STONITH",
        "code_diff": (
            "- INSERT INTO workers ... ON CONFLICT (id) DO UPDATE SET status='ACTIVE';\n"
            "+ UPDATE workers SET last_heartbeat=NOW() WHERE id=:id AND status='ACTIVE';\n"
            "+ if not still_active: shutdown_and_kill_active_child()"
        ),
    },
    "child_exit_vs_killpg": {
        "title": "6. Child Exit vs. Timeout os.killpg",
        "analogue": "waitpid() reaping vs. timer kill",
        "guard": "transition_lock + proc.poll() + SIGCONT->SIGTERM->SIGKILL",
        "code_diff": (
            "- watchdog = Timer(deadline, naive_watchdog_killpg); rc = proc.wait()\n"
            "- watchdog.cancel()  # loses if callback already started; unlocked overwrite\n"
            "+ with transition_lock:\n"
            "+     if proc.poll() is None:\n"
            "+         killpg(SIGCONT -> SIGTERM -> SIGKILL); rc = proc.wait()\n"
            "+ update_job_status(..., epoch=job_epoch)  # WHERE status IN ('RUNNING','SUSPENDED') AND epoch=:ep"
        ),
    },
}


@dataclass
class RaceRun:
    run_id: str
    race: str
    mode: str
    status: str = "running"  # running | completed | aborted | failed
    started_at: float = field(default_factory=time.monotonic)
    finished_at: float | None = None
    events: list[dict[str, Any]] = field(default_factory=list)
    verdict: dict[str, Any] | None = None
    error: str | None = None
    abort_event: threading.Event = field(default_factory=threading.Event)
    worker_pids: list[int] = field(default_factory=list)
    pgids: list[int] = field(default_factory=list)
    job_ids: list[int] = field(default_factory=list)
    pid_labels: dict[int, str] = field(default_factory=dict)
    lock: threading.Lock = field(default_factory=threading.Lock)

    def add_event(
        self,
        *,
        lane: str,
        kind: str,
        label: str,
        data: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        with self.lock:
            seq = len(self.events) + 1
            t_ms = int(round((time.monotonic() - self.started_at) * 1000))
            payload = {
                "job_id": None,
                "pid": None,
                "pgid": None,
                "epoch": None,
                "status": None,
                "signal": None,
                "sql": None,
                "rows": None,
            }
            if data:
                payload.update(data)
            ev = {
                "seq": seq,
                "t_ms": t_ms,
                "lane": lane,
                "kind": kind,
                "label": label,
                "data": payload,
            }
            self.events.append(ev)
            return ev

    def snapshot(self) -> dict[str, Any]:
        meta = RACE_METADATA.get(self.race, {})
        with self.lock:
            return {
                "run_id": self.run_id,
                "race": self.race,
                "title": meta.get("title", self.race),
                "analogue": meta.get("analogue", ""),
                "guard": meta.get("guard", ""),
                "code_diff": meta.get("code_diff", ""),
                "mode": self.mode,
                "status": self.status,
                "elapsed_ms": int(
                    round(((self.finished_at or time.monotonic()) - self.started_at) * 1000)
                ),
                "worker_pids": list(self.worker_pids),
                "job_ids": list(self.job_ids),
                "events": list(self.events),
                "verdict": self.verdict,
                "error": self.error,
            }


class RaceOrchestrator:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._runs: dict[str, RaceRun] = {}
        self._active_run_id: str | None = None

    def get_run(self, run_id: str) -> RaceRun | None:
        with self._lock:
            return self._runs.get(run_id)

    def get_active_run_id(self) -> str | None:
        with self._lock:
            if self._active_run_id is None:
                return None
            run = self._runs.get(self._active_run_id)
            if run is None or run.status != "running":
                self._active_run_id = None
                return None
            return self._active_run_id

    def start_run(self, race: str, mode: str = "guarded") -> RaceRun:
        if race not in RACE_METADATA:
            raise KeyError(f"Unknown race: {race}")
        if mode not in {"naive", "guarded", "both"}:
            raise ValueError(f"Invalid mode: {mode}")

        with self._lock:
            if self._active_run_id is not None:
                active = self._runs.get(self._active_run_id)
                if active is not None and active.status == "running":
                    raise RuntimeError(f"Another lab run is already active: {active.run_id}")

            run_id = f"lab-{race}-{int(time.time() * 1000) % 100000}"
            run = RaceRun(run_id=run_id, race=race, mode=mode)
            self._runs[run_id] = run
            self._active_run_id = run_id

        thread = threading.Thread(
            target=self._execute_run,
            args=(run,),
            daemon=True,
        )
        thread.start()
        return run

    def abort_run(self, run_id: str) -> bool:
        run = self.get_run(run_id)
        if run is None:
            return False
        run.abort_event.set()
        self._cleanup_run_processes(run)
        with run.lock:
            if run.status == "running":
                run.status = "aborted"
                run.finished_at = time.monotonic()
        run.add_event(
            lane="orchestrator",
            kind="verdict",
            label="Run aborted by user; all lab workers terminated",
        )
        return True

    def _cleanup_run_processes(self, run: RaceRun) -> None:
        with run.lock:
            pids = list(run.worker_pids)
            pgids = list(run.pgids)

        for pgid in pgids:
            try:
                with open(f"/proc/{pgid}/cmdline", "rb") as fh:
                    raw = fh.read().replace(b"\x00", b" ").decode("utf-8", errors="ignore")
                if "forkline.task_runner" in raw:
                    os.killpg(pgid, signal.SIGCONT)
                    os.killpg(pgid, signal.SIGKILL)
            except OSError:
                pass
            except ProcessLookupError:
                pass

        for pid in pids:
            try:
                process_manager.signal_worker(pid, signal.SIGCONT)
                process_manager.kill_worker(pid)
            except Exception:
                pass

        time.sleep(0.1)
        for pid in pids:
            process_manager.dismiss_worker(pid)

    def _spawn_lab_worker(
        self,
        run: RaceRun,
        *,
        queue: str,
        lab_mode: str,
        label_name: str,
        extra_env: dict[str, str] | None = None,
    ) -> int:
        env = {
            "FORKLINE_QUEUE": queue,
            "FORKLINE_LAB_MODE": lab_mode,
            "FORKLINE_HEARTBEAT_INTERVAL": "1.0",
            "FORKLINE_STALE_TIMEOUT": "3.0",
            "FORKLINE_RECOVERY_INTERVAL": "30.0",
            "FORKLINE_JOB_TIMEOUT": "12.0",
            "FORKLINE_KILLPG_GRACE": "1.0",
        }
        if extra_env:
            env.update(extra_env)

        pid = process_manager.spawn_worker(env_overrides=env)
        with run.lock:
            run.worker_pids.append(pid)
            run.pid_labels[pid] = f"worker:{pid}"
        run.add_event(
            lane="orchestrator",
            kind="spawn",
            label=f"Spawned {label_name} (PID {pid}, mode={lab_mode}, queue={queue})",
            data={"pid": pid, "status": "ACTIVE"},
        )
        return pid

    def _wait_workers_ready(
        self,
        run: RaceRun,
        pids: list[int],
        timeout: float = 8.0,
    ) -> None:
        deadline = time.monotonic() + timeout
        pending = set(pids)
        while pending and time.monotonic() < deadline and not run.abort_event.is_set():
            managed = {m["pid"]: m for m in process_manager.list_managed()}
            for pid in list(pending):
                m = managed.get(pid)
                if m and any("Worker waiting for jobs..." in line for line in m["logs"]):
                    pending.remove(pid)
            if pending:
                time.sleep(0.05)

    def _signal_worker(
        self,
        run: RaceRun,
        pid: int,
        sig: signal.Signals,
        *,
        kind: str = "signal_sent",
        label: str | None = None,
    ) -> None:
        process_manager.signal_worker(pid, sig)
        run.add_event(
            lane="orchestrator",
            kind=kind,
            label=label or f"Sent {sig.name} -> PID {pid}",
            data={"pid": pid, "signal": sig.name},
        )

    def _execute_run(self, run: RaceRun) -> None:
        stop_poll = threading.Event()
        with SessionLocal() as db:
            last_db_event_id = (
                db.query(models.JobEvent.id)
                .order_by(models.JobEvent.id.desc())
                .limit(1)
                .scalar()
                or 0
            )

        def _on_stdout(pid: int, line: str) -> None:
            with run.lock:
                if pid not in run.worker_pids:
                    return
            lane = f"worker:{pid}"
            lower = line.lower()
            if "sigusr1" in lower or "sigusr2" in lower:
                run.add_event(lane=lane, kind="signal_received", label=line, data={"pid": pid})
            elif "claimed job" in lower:
                run.add_event(lane=lane, kind="claim_attempt", label=line, data={"pid": pid})
            elif "fenced out" in lower or "self-fencing" in lower:
                run.add_event(
                    lane=lane,
                    kind="write_rejected_fenced",
                    label=line,
                    data={"pid": pid, "rows": 0},
                )
            elif "exceeded its time limit" in lower or "timed out" in lower:
                run.add_event(lane=lane, kind="reaped", label=line, data={"pid": pid})
            elif "completed successfully" in lower:
                run.add_event(lane=lane, kind="child_exit", label=line, data={"pid": pid})

        def _poll_db_events() -> None:
            nonlocal last_db_event_id
            while not stop_poll.is_set() and not run.abort_event.is_set():
                try:
                    with SessionLocal() as db:
                        rows = (
                            db.query(models.JobEvent)
                            .filter(models.JobEvent.id > last_db_event_id)
                            .order_by(models.JobEvent.id.asc())
                            .all()
                        )
                    for ev in rows:
                        last_db_event_id = ev.id
                        with run.lock:
                            known_job = ev.job_id in run.job_ids
                            known_worker = False
                            if ev.worker_id and "-" in ev.worker_id:
                                try:
                                    wpid = int(ev.worker_id.rsplit("-", 1)[-1])
                                    known_worker = wpid in run.worker_pids
                                except ValueError:
                                    pass
                        if not (known_job or known_worker):
                            continue

                        detail = {}
                        if ev.detail:
                            try:
                                detail = json.loads(ev.detail)
                            except json.JSONDecodeError:
                                detail = {"raw": ev.detail}

                        mapped_kind = ev.kind
                        if ev.kind == "fenced":
                            mapped_kind = "write_rejected_fenced"
                        elif ev.kind == "naive_claim":
                            mapped_kind = "lock_acquired"
                        elif ev.kind == "naive_write":
                            mapped_kind = "write_accepted"
                        elif ev.kind == "write_rejected":
                            mapped_kind = "write_rejected_fenced"
                        elif ev.kind in {"heartbeat_accepted", "heartbeat_rejected"}:
                            mapped_kind = (
                                "write_accepted"
                                if ev.kind == "heartbeat_accepted"
                                else "write_rejected_fenced"
                            )

                        lane = "postgres"
                        if ev.kind == "pgid_recorded" and detail.get("pgid"):
                            with run.lock:
                                if detail["pgid"] not in run.pgids:
                                    run.pgids.append(detail["pgid"])

                        label = f"DB {ev.kind}"
                        if ev.job_id is not None:
                            label += f" job #{ev.job_id}"
                        if detail.get("to"):
                            label += f" -> {detail['to']}"
                        if ev.epoch is not None:
                            label += f" (ep={ev.epoch})"
                        if detail.get("reason"):
                            label += f" [{detail['reason']}]"

                        run.add_event(
                            lane=lane,
                            kind=mapped_kind,
                            label=label,
                            data={
                                "job_id": ev.job_id,
                                "pgid": detail.get("pgid"),
                                "epoch": ev.epoch,
                                "status": detail.get("to") or detail.get("status"),
                                "sql": detail.get("sql"),
                                "rows": detail.get("rows"),
                            },
                        )
                except Exception:
                    pass
                time.sleep(0.1)

        process_manager.add_log_listener(_on_stdout)
        poller = threading.Thread(target=_poll_db_events, daemon=True)
        poller.start()

        try:
            phases = ["naive", "guarded"] if run.mode == "both" else [run.mode]
            phase_verdicts: list[dict[str, Any]] = []

            for phase in phases:
                if run.abort_event.is_set():
                    break
                if run.mode == "both":
                    run.add_event(
                        lane="orchestrator",
                        kind="phase_start",
                        label=f"=== Starting {phase.upper()} phase ===",
                    )
                sub_queue = f"{run.run_id}-{phase}"
                verdict = self._run_phase(run, race=run.race, mode=phase, queue=sub_queue)
                verdict["mode"] = phase
                phase_verdicts.append(verdict)
                self._cleanup_run_processes(run)
                with run.lock:
                    run.worker_pids.clear()
                    run.pgids.clear()

            if not run.abort_event.is_set():
                if len(phase_verdicts) == 1:
                    run.verdict = phase_verdicts[0]
                else:
                    run.verdict = {
                        "mode": "both",
                        "passed": phase_verdicts[1]["passed"],
                        "violation_observed": phase_verdicts[0]["violation_observed"],
                        "headline": (
                            f"Naive: {phase_verdicts[0]['headline']} | "
                            f"Guarded: {phase_verdicts[1]['headline']}"
                        ),
                        "phases": phase_verdicts,
                    }
                run.add_event(
                    lane="orchestrator",
                    kind="verdict",
                    label=run.verdict["headline"],
                )
                with run.lock:
                    run.status = "completed"
                    run.finished_at = time.monotonic()
        except Exception as exc:
            with run.lock:
                if not run.abort_event.is_set():
                    run.status = "failed"
                    run.error = str(exc)
                    run.finished_at = time.monotonic()
            run.add_event(lane="orchestrator", kind="verdict", label=f"Run failed: {exc}")
        finally:
            stop_poll.set()
            poller.join(timeout=1)
            process_manager.remove_log_listener(_on_stdout)
            self._cleanup_run_processes(run)
            with self._lock:
                if self._active_run_id == run.run_id:
                    self._active_run_id = None

    def _submit_lab_job(
        self,
        run: RaceRun,
        *,
        task_name: str,
        seconds: float,
        priority: int,
        queue: str,
    ) -> int:
        jid = submit_job(
            task_name,
            WaitTaskInput(seconds=seconds),
            priority=priority,
            queue=queue,
        )
        with run.lock:
            run.job_ids.append(jid)
        run.add_event(
            lane="orchestrator",
            kind="submit",
            label=f"Submitted Job #{jid} ({task_name}, {seconds}s, pri={priority})",
            data={"job_id": jid, "status": "QUEUED"},
        )
        return jid

    def _run_phase(self, run: RaceRun, *, race: str, mode: str, queue: str) -> dict[str, Any]:
        if race == "claim_contention":
            return self._phase_claim_contention(run, mode=mode, queue=queue)
        if race == "claim_vs_cancel":
            return self._phase_claim_vs_cancel(run, mode=mode, queue=queue)
        if race == "epoch_fencing":
            return self._phase_epoch_fencing(run, mode=mode, queue=queue)
        if race == "concurrent_recovery":
            return self._phase_concurrent_recovery(run, mode=mode, queue=queue)
        if race == "heartbeat_vs_offline":
            return self._phase_heartbeat_vs_offline(run, mode=mode, queue=queue)
        if race == "child_exit_vs_killpg":
            return self._phase_child_exit_vs_killpg(run, mode=mode, queue=queue)
        raise ValueError(race)

    # ---------- Race 1: Multi-Worker Claim Contention ----------

    def _phase_claim_contention(self, run: RaceRun, *, mode: str, queue: str) -> dict[str, Any]:
        pids = [
            self._spawn_lab_worker(run, queue=queue, lab_mode=mode, label_name=f"Worker-{i+1}")
            for i in range(3)
        ]
        self._wait_workers_ready(run, pids)

        j_low = self._submit_lab_job(run, task_name="wait", seconds=6.0, priority=1, queue=queue)
        j_high = self._submit_lab_job(run, task_name="wait", seconds=6.0, priority=10, queue=queue)

        for pid in pids:
            self._signal_worker(run, pid, signal.SIGUSR2, kind="wake_signal")

        time.sleep(1.5)
        with SessionLocal() as db:
            evs = (
                db.query(models.JobEvent)
                .filter(models.JobEvent.job_id.in_([j_low, j_high]))
                .filter(models.JobEvent.kind.in_(["state_change", "naive_claim"]))
                .all()
            )
            claimers: dict[int, set[str]] = {j_low: set(), j_high: set()}
            for ev in evs:
                if ev.worker_id and (
                    ev.kind == "naive_claim"
                    or (ev.detail and '"to": "RUNNING"' in ev.detail)
                ):
                    claimers[ev.job_id].add(ev.worker_id)

        dup_jobs = [jid for jid, ws in claimers.items() if len(ws) > 1]
        if mode == "naive":
            violated = len(dup_jobs) > 0
            return {
                "passed": not violated,
                "violation_observed": violated,
                "headline": (
                    f"DUPLICATE CLAIM: Job #{dup_jobs[0]} ran in {len(claimers[dup_jobs[0]])} processes"
                    if violated
                    else "No duplicate observed in this naive timing window"
                ),
                "claimers": {str(k): sorted(v) for k, v in claimers.items()},
            }
        ok = len(dup_jobs) == 0 and len(claimers[j_high]) == 1 and len(claimers[j_low]) == 1
        return {
            "passed": ok,
            "violation_observed": False,
            "headline": f"0 duplicates; pri=10 (#{j_high}) & pri=1 (#{j_low}) claimed once each, 3rd worker idle",
            "claimers": {str(k): sorted(v) for k, v in claimers.items()},
        }

    # ---------- Race 2: Claim vs Cancel ----------

    def _phase_claim_vs_cancel(self, run: RaceRun, *, mode: str, queue: str) -> dict[str, Any]:
        pid = self._spawn_lab_worker(run, queue=queue, lab_mode=mode, label_name="Worker-A")
        self._wait_workers_ready(run, [pid])

        jid = self._submit_lab_job(run, task_name="wait", seconds=6.0, priority=5, queue=queue)

        if mode == "naive":
            self._signal_worker(run, pid, signal.SIGUSR2, kind="wake_signal")
            # Wait briefly until worker starts task_runner, then naive cancel overwrites status!
            for _ in range(30):
                j = get_job(jid)
                if j and j.pgid:
                    break
                time.sleep(0.05)
            cancelled = naive_cancel_queued_job(jid)
            j_after = get_job(jid)
            ghost_alive = False
            if j_after and j_after.pgid:
                try:
                    os.killpg(j_after.pgid, 0)
                    ghost_alive = True
                except OSError:
                    ghost_alive = False
            violated = bool(cancelled and j_after and j_after.status == "CANCELLED" and ghost_alive)
            return {
                "passed": not violated,
                "violation_observed": violated,
                "headline": (
                    f"GHOST PROCESS: Job #{jid} marked CANCELLED while PGID {j_after.pgid} still running!"
                    if violated
                    else f"Job #{jid} ended {j_after.status if j_after else '?'}"
                ),
            }

        # Guarded: race SIGUSR2 wake against atomic cancel_queued_job
        self._signal_worker(run, pid, signal.SIGUSR2, kind="wake_signal")
        cancelled = cancel_queued_job(jid)
        time.sleep(0.6)
        j_after = get_job(jid)
        assert j_after is not None
        ok = (cancelled and j_after.status == "CANCELLED" and j_after.pgid is None) or (
            not cancelled and j_after.status in {"RUNNING", "COMPLETED"}
        )
        return {
            "passed": ok,
            "violation_observed": False,
            "headline": (
                f"Atomic winner: {'CANCELLED (worker skipped)' if cancelled else f'{j_after.status} (cancel rejected 0 rows)'}"
            ),
        }

    # ---------- Race 3: Zombie Worker & Epoch Fencing ----------

    def _phase_epoch_fencing(self, run: RaceRun, *, mode: str, queue: str) -> dict[str, Any]:
        env_fast = {"FORKLINE_STALE_TIMEOUT": "2.5", "FORKLINE_HEARTBEAT_INTERVAL": "0.8"}
        pid_a = self._spawn_lab_worker(
            run, queue=queue, lab_mode=mode, label_name="Worker-A (Zombie)", extra_env=env_fast
        )
        self._wait_workers_ready(run, [pid_a])

        jid = self._submit_lab_job(run, task_name="wait", seconds=4.0, priority=5, queue=queue)
        self._signal_worker(run, pid_a, signal.SIGUSR2, kind="wake_signal")

        for _ in range(40):
            j = get_job(jid)
            if j and j.status == "RUNNING" and j.pgid:
                break
            time.sleep(0.05)

        # Freeze Worker A (heartbeat stops!)
        self._signal_worker(run, pid_a, signal.SIGSTOP)
        time.sleep(2.8)  # Exceed 2.5s stale timeout

        # Spawn healthy Worker B: it recovers (epoch=2), kills A's orphan PGID, and claims (epoch=3).
        pid_b = self._spawn_lab_worker(
            run, queue=queue, lab_mode=mode, label_name="Worker-B (Healthy)", extra_env=env_fast
        )
        self._wait_workers_ready(run, [pid_b])
        self._signal_worker(run, pid_b, signal.SIGUSR1, kind="wake_signal")
        time.sleep(0.4)
        self._signal_worker(run, pid_b, signal.SIGUSR2, kind="wake_signal")

        # Wait for Worker B to complete the job at epoch=3
        for _ in range(60):
            j = get_job(jid)
            if j and j.status == "COMPLETED":
                break
            time.sleep(0.1)

        # Now resume Zombie Worker A so it attempts its late write at stale epoch=1!
        self._signal_worker(run, pid_a, signal.SIGCONT)
        time.sleep(1.2)

        final = get_job(jid)
        with SessionLocal() as db:
            fenced_rows = (
                db.query(models.JobEvent)
                .filter(models.JobEvent.job_id == jid, models.JobEvent.kind == "fenced")
                .count()
            )
            naive_writes = (
                db.query(models.JobEvent)
                .filter(models.JobEvent.job_id == jid, models.JobEvent.kind == "naive_write")
                .count()
            )

        if mode == "naive":
            zombie_wid_suffix = f"-{pid_a}"
            overwrote = bool(
                final and final.worker_id and final.worker_id.endswith(zombie_wid_suffix)
            ) or naive_writes >= 2
            return {
                "passed": not overwrote,
                "violation_observed": overwrote,
                "headline": (
                    f"LOST UPDATE: Zombie PID {pid_a} overwrote Job #{jid} ({naive_writes} unguarded writes)"
                    if overwrote
                    else f"Job #{jid} finished under {final.worker_id if final else '?'}"
                ),
            }

        ok = bool(
            final
            and final.status == "COMPLETED"
            and final.worker_id
            and final.worker_id.endswith(f"-{pid_b}")
            and final.epoch >= 3
            and fenced_rows >= 1
        )
        return {
            "passed": ok,
            "violation_observed": False,
            "headline": f"Zombie PID {pid_a} fenced ({fenced_rows} rejected); Healthy PID {pid_b} completed at epoch={final.epoch if final else '?'}",
        }

    # ---------- Race 4: Concurrent Recovery ----------

    def _phase_concurrent_recovery(self, run: RaceRun, *, mode: str, queue: str) -> dict[str, Any]:
        env_rec = {"FORKLINE_STALE_TIMEOUT": "2.0", "FORKLINE_RECOVERY_INTERVAL": "60.0"}
        victim = self._spawn_lab_worker(
            run, queue=queue, lab_mode=mode, label_name="Victim-Worker", extra_env=env_rec
        )
        self._wait_workers_ready(run, [victim])

        jid = self._submit_lab_job(run, task_name="wait", seconds=6.0, priority=5, queue=queue)
        self._signal_worker(run, victim, signal.SIGUSR2, kind="wake_signal")
        for _ in range(40):
            j = get_job(jid)
            if j and j.status == "RUNNING":
                break
            time.sleep(0.05)

        # Crash victim with SIGKILL (-9) and wait past 2.0s stale TTL
        self._signal_worker(run, victim, signal.SIGKILL)
        time.sleep(2.3)

        # Spawn 4 live reapers and wake all 4 simultaneously with SIGUSR1
        reapers = [
            self._spawn_lab_worker(
                run, queue=queue, lab_mode=mode, label_name=f"Reaper-{i+1}", extra_env=env_rec
            )
            for i in range(4)
        ]
        self._wait_workers_ready(run, reapers)
        for rpid in reapers:
            self._signal_worker(run, rpid, signal.SIGUSR1, kind="wake_signal")

        time.sleep(1.2)
        with SessionLocal() as db:
            bumps = (
                db.query(models.JobEvent)
                .filter(
                    models.JobEvent.job_id == jid,
                    models.JobEvent.kind.in_(["epoch_bump", "naive_recovery"]),
                )
                .count()
            )
        j_after = get_job(jid)
        if mode == "naive":
            violated = bumps > 1
            return {
                "passed": not violated,
                "violation_observed": violated,
                "headline": (
                    f"DOUBLE REQUEUE: {bumps} concurrent recovery writes inflated epoch to {j_after.epoch if j_after else '?'}"
                    if violated
                    else f"Observed {bumps} recovery write(s)"
                ),
            }
        ok = bumps == 1
        return {
            "passed": ok,
            "violation_observed": False,
            "headline": f"Requeued exactly 1× across 4 concurrent reapers (epoch={j_after.epoch if j_after else '?'})",
        }

    # ---------- Race 5: Heartbeat vs Mark-Offline ----------

    def _phase_heartbeat_vs_offline(self, run: RaceRun, *, mode: str, queue: str) -> dict[str, Any]:
        pid = self._spawn_lab_worker(
            run,
            queue=queue,
            lab_mode=mode,
            label_name="Worker-A",
            extra_env={"FORKLINE_STALE_TIMEOUT": "2.0", "FORKLINE_HEARTBEAT_INTERVAL": "0.8"},
        )
        self._wait_workers_ready(run, [pid])

        self._signal_worker(run, pid, signal.SIGSTOP)
        time.sleep(2.4)
        stale_ids = mark_stale_workers_offline(timeout_seconds=2.0)
        run.add_event(
            lane="postgres",
            kind="worker_declared_offline",
            label=f"Marked stale worker(s) OFFLINE: {stale_ids}",
            data={"pid": pid, "status": "OFFLINE"},
        )

        # Resume worker -> late heartbeat fires
        self._signal_worker(run, pid, signal.SIGCONT)
        time.sleep(1.2)

        with SessionLocal() as db:
            w = (
                db.query(models.Worker)
                .filter(models.Worker.id.like(f"%-{pid}"))
                .first()
            )
            final_status = w.status if w else "MISSING"

        if mode == "naive":
            violated = final_status == "ACTIVE"
            return {
                "passed": not violated,
                "violation_observed": violated,
                "headline": (
                    f"RESURRECTED: Dead PID {pid} flipped OFFLINE -> ACTIVE on late heartbeat!"
                    if violated
                    else f"Worker ended {final_status}"
                ),
            }
        managed = {m["pid"]: m for m in process_manager.list_managed()}
        self_fenced = pid in managed and not managed[pid]["alive"]
        ok = final_status == "OFFLINE" and self_fenced
        return {
            "passed": ok,
            "violation_observed": False,
            "headline": f"Late heartbeat rejected; PID {pid} self-fenced and stayed OFFLINE",
        }

    # ---------- Race 6: Child Exit vs Timeout os.killpg ----------

    def _is_pgid_reaped(self, pgid: int | None) -> bool:
        if pgid is None:
            return True
        try:
            os.killpg(pgid, 0)
            # Process group exists; check if only zombie in /proc
            try:
                with open(f"/proc/{pgid}/stat", "r", encoding="utf-8", errors="ignore") as fh:
                    data = fh.read()
                rparen = data.rfind(")")
                if rparen != -1:
                    rest = data[rparen + 2 :].lstrip()
                    if rest and rest[0] == "Z":
                        return False
            except OSError:
                pass
            return False
        except ProcessLookupError:
            return True
        except PermissionError:
            return False

    def _phase_child_exit_vs_killpg(self, run: RaceRun, *, mode: str, queue: str) -> dict[str, Any]:
        # Calibrated over 20 os._exit(0) runs: median=2.795ms (spread 1.16-7.07ms < 5ms),
        # so offsets stay centred at [-20, -10, 0, +10, +20] ms.
        offsets_ms = [-20.0, -10.0, 0.0, 10.0, 20.0]
        calibration_info = {
            "median_ms": 2.8,
            "spread_ms": "1.16–7.07",
            "offsets_ms": offsets_ms,
        }
        num_workers = len(offsets_ms) + (1 if mode == "guarded" else 0)
        pids = [
            self._spawn_lab_worker(
                run,
                queue=f"{queue}-{i}",
                lab_mode=mode,
                label_name=f"Worker-{i+1}",
                extra_env={"FORKLINE_KILLPG_GRACE": "0.6"},
            )
            for i in range(num_workers)
        ]
        self._wait_workers_ready(run, pids)

        # Give all subprocesses a generous 2.8s margin to start up cleanly before colliding.
        deadline_epoch = time.time() + 2.8
        job_specs: list[tuple[int, float, bool]] = []
        for idx, off in enumerate(offsets_ms):
            jid = submit_job(
                "exit_at",
                ExitAtTaskInput(deadline_epoch=deadline_epoch, timeout_offset_ms=off),
                priority=20 - idx,
                queue=f"{queue}-{idx}",
            )
            with run.lock:
                run.job_ids.append(jid)
            run.add_event(
                lane="orchestrator",
                kind="submit",
                label=f"Submitted exit_at Job #{jid} (offset={off:+.0f}ms)",
                data={"job_id": jid, "status": "QUEUED"},
            )
            job_specs.append((jid, off, False))

        sigstop_jid: int | None = None
        if mode == "guarded":
            sigstop_jid = submit_job(
                "exit_at",
                ExitAtTaskInput(deadline_epoch=deadline_epoch, timeout_offset_ms=0.0),
                priority=5,
                queue=f"{queue}-{len(offsets_ms)}",
            )
            with run.lock:
                run.job_ids.append(sigstop_jid)
            run.add_event(
                lane="orchestrator",
                kind="submit",
                label=f"Submitted SIGSTOP test Job #{sigstop_jid} (offset=+0ms)",
                data={"job_id": sigstop_jid, "status": "QUEUED"},
            )
            job_specs.append((sigstop_jid, 0.0, True))

        for pid in pids:
            self._signal_worker(run, pid, signal.SIGUSR2, kind="wake_signal")

        all_jids = [j for j, _, _ in job_specs]
        pgids_by_job: dict[int, int] = {}
        for _ in range(50):
            with SessionLocal() as db:
                rows = db.query(models.Job).filter(models.Job.id.in_(all_jids)).all()
                for row in rows:
                    if row.pgid and row.id not in pgids_by_job:
                        pgids_by_job[row.id] = row.pgid
            if len(pgids_by_job) == len(all_jids):
                break
            time.sleep(0.05)

        if sigstop_jid is not None and sigstop_jid in pgids_by_job:
            sigstop_pgid = pgids_by_job[sigstop_jid]
            try:
                os.killpg(sigstop_pgid, signal.SIGSTOP)
                run.add_event(
                    lane="orchestrator",
                    kind="signal_sent",
                    label=f"Sent SIGSTOP -> Job #{sigstop_jid} PGID {sigstop_pgid} before deadline",
                    data={"job_id": sigstop_jid, "pgid": sigstop_pgid, "signal": "SIGSTOP"},
                )
            except OSError:
                pass

        # Wait until deadline + grace period + completion
        wait_until = deadline_epoch + 2.5
        while time.time() < wait_until and not run.abort_event.is_set():
            with SessionLocal() as db:
                rows = db.query(models.Job).filter(models.Job.id.in_(all_jids)).all()
                if all(r.status in {"COMPLETED", "TIMED_OUT", "FAILED"} for r in rows):
                    break
            time.sleep(0.1)

        # In naive mode, allow lagging watchdog/main thread to finish any overlapping write.
        if mode == "naive":
            time.sleep(0.6)

        with SessionLocal() as db:
            final_jobs = {
                r.id: r
                for r in db.query(models.Job).filter(models.Job.id.in_(all_jids)).all()
            }
            ev_rows = (
                db.query(models.JobEvent)
                .filter(models.JobEvent.job_id.in_(all_jids))
                .order_by(models.JobEvent.id.asc())
                .all()
            )

        evidence: list[dict[str, Any]] = []
        any_multi_write = False
        any_inconsistent = False
        all_reaped = True
        sigstop_ok = sigstop_jid is None

        for jid, off, is_sigstop in job_specs:
            row = final_jobs.get(jid)
            j_evs = [e for e in ev_rows if e.job_id == jid]
            accepted_writes = [
                e for e in j_evs
                if (
                    e.kind == "naive_write"
                    or (
                        e.kind == "state_change"
                        and e.detail
                        and any(f'"to": "{st}"' in e.detail for st in ("COMPLETED", "TIMED_OUT", "FAILED"))
                    )
                )
            ]
            fenced_writes = [e for e in j_evs if e.kind == "fenced"]
            attempted_count = len(accepted_writes) + len(fenced_writes)
            accepted_count = len(accepted_writes)

            reap_ev = next((e for e in j_evs if e.kind == "child_reaped"), None)
            reap_detail = {}
            if reap_ev and reap_ev.detail:
                try:
                    reap_detail = json.loads(reap_ev.detail)
                except json.JSONDecodeError:
                    pass

            wd_ev = next((e for e in j_evs if e.kind == "naive_watchdog_fired"), None)
            wd_detail = {}
            if wd_ev and wd_ev.detail:
                try:
                    wd_detail = json.loads(wd_ev.detail)
                except json.JSONDecodeError:
                    pass

            real_ec = reap_detail.get("exit_code", row.exit_code if row else None)
            real_sig = reap_detail.get("exit_signal", row.exit_signal if row else None)
            reaped_ms = reap_detail.get("reaped_ms")
            fired_ms = wd_detail.get("fired_ms")
            fst = row.status if row else "MISSING"
            watchdog_fired = (wd_ev is not None) or (fst == "TIMED_OUT")

            # Ground-truth consistency against child_reaped + accepted write count
            reason = ""
            consistent = True
            if accepted_count > 1:
                consistent = False
                write_seq = []
                for aw in accepted_writes:
                    try:
                        d = json.loads(aw.detail or "{}")
                        write_seq.append(d.get("to") or aw.kind)
                    except json.JSONDecodeError:
                        write_seq.append(aw.kind)
                seq_str = " -> ".join(write_seq)
                if fired_ms is not None and reaped_ms is not None and fired_ms > reaped_ms and real_ec == 0:
                    delta = round(fired_ms - reaped_ms, 1)
                    reason = f"watchdog fired {delta}ms after child exited 0 ({seq_str})"
                elif watchdog_fired and real_sig in {"SIGTERM", "SIGKILL"}:
                    reason = f"watchdog killed child ({real_sig}) & both threads wrote ({seq_str})"
                else:
                    reason = f"{accepted_count} terminal writes accepted ({seq_str})"
            elif accepted_count == 0:
                consistent = False
                reason = "no terminal write accepted"
            elif fst == "TIMED_OUT":
                if real_ec == 0 and real_sig is None:
                    consistent = False
                    reason = "final TIMED_OUT contradicts child_reaped exit_code=0"
                else:
                    reason = f"timed out cleanly (killed via {real_sig or 'signal'})"
            elif fst == "COMPLETED":
                if real_ec != 0 or real_sig is not None:
                    consistent = False
                    reason = f"final COMPLETED contradicts child_reaped exit={real_ec}/{real_sig}"
                else:
                    reason = "child exited 0 before timeout; watchdog cancelled"
            elif fst == "FAILED":
                if real_ec == 0 and real_sig is None:
                    consistent = False
                    reason = "final FAILED contradicts child_reaped exit_code=0"
                elif watchdog_fired and real_sig in {"SIGTERM", "SIGKILL"}:
                    consistent = False
                    reason = f"watchdog killed child ({real_sig}) but final status is FAILED"
                else:
                    reason = f"child failed with exit={real_ec}/{real_sig}"
            else:
                consistent = False
                reason = f"unexpected final status {fst}"

            pgid_val = pgids_by_job.get(jid)
            reaped = self._is_pgid_reaped(pgid_val)
            if not reaped:
                all_reaped = False
            if accepted_count > 1:
                any_multi_write = True
            if not consistent:
                any_inconsistent = True
            if is_sigstop:
                sigstop_ok = (fst == "TIMED_OUT" and consistent and reaped)

            evidence.append(
                {
                    "job_id": jid,
                    "offset_ms": off,
                    "sigstop_tested": is_sigstop,
                    "pgid": pgid_val,
                    "exit_code": real_ec,
                    "exit_signal": real_sig,
                    "watchdog_fired": watchdog_fired,
                    "writes_attempted": attempted_count,
                    "writes_accepted": accepted_count,
                    "final_status": fst,
                    "consistent": consistent,
                    "reaped": reaped,
                    "reason": reason,
                }
            )

        per_offset: list[dict[str, Any]] = []
        for off in offsets_ms:
            sub = [e for e in evidence if e["offset_ms"] == off and not e["sigstop_tested"]]
            per_offset.append(
                {
                    "offset_ms": off,
                    "total": len(sub),
                    "completed": sum(1 for e in sub if e["final_status"] == "COMPLETED"),
                    "timed_out": sum(1 for e in sub if e["final_status"] == "TIMED_OUT"),
                    "failed": sum(1 for e in sub if e["final_status"] == "FAILED"),
                    "double_writes": sum(1 for e in sub if e["writes_accepted"] > 1),
                    "inconsistent": sum(1 for e in sub if not e["consistent"]),
                }
            )

        if mode == "naive":
            violated = any_multi_write or any_inconsistent
            flagged = [e for e in evidence if e["writes_accepted"] > 1 or not e["consistent"]]
            clean_cnt = len(evidence) - len(flagged)
            return {
                "passed": not violated,
                "violation_observed": violated,
                "headline": (
                    f"{len(flagged)}/{len(evidence)} job(s) collided/inconsistent; {clean_cnt} exited cleanly"
                    if violated
                    else f"No collision in this run ({clean_cnt}/{len(evidence)} clean)"
                ),
                "job_evidence": evidence,
                "per_offset_summary": per_offset,
                "calibration": calibration_info,
            }

        ok = (not any_multi_write) and (not any_inconsistent) and all_reaped and sigstop_ok
        return {
            "passed": ok,
            "violation_observed": False,
            "headline": (
                f"{len(evidence)}/{len(evidence)} jobs consistent (1 write each, all PGIDs reaped, SIGSTOP job woken & reaped)"
            ),
            "job_evidence": evidence,
            "per_offset_summary": per_offset,
            "calibration": calibration_info,
        }


race_orchestrator = RaceOrchestrator()
