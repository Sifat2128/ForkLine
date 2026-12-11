from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timezone
import os
import re
import signal
import subprocess
import sys
import threading
from typing import Any


_CLAIMED_RE = re.compile(r"^Worker claimed job (\d+):\s*(\S+)(?:\s+\(epoch=(\d+)\))?$")
_CHILD_PID_RE = re.compile(r"^Spawned child process with PID (\d+)$")
_TIMEOUT_START_RE = re.compile(r"^Job (\d+) exceeded its time limit\.$")
_TIMEOUT_DONE_RE = re.compile(r"^Job (\d+) timed out\.$")
_COMPLETED_RE = re.compile(r"^Job (\d+) completed successfully\.$")
_FAILED_RE = re.compile(r"^Job (\d+) failed:\s*(.+)$")
_FENCED_RE = re.compile(r"^Job (\d+) fenced out on (\w+):\s*(.+)$")
_EXIT_CODE_RE = re.compile(r"Task process exited with code (-?\d+)")
_RECOVERED_RE = re.compile(r"^Recovered abandoned jobs:\s*\[([^\]]*)\]$")


@dataclass
class ManagedWorker:
    pid: int
    process: subprocess.Popen
    started_at: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    exited_at: datetime | None = None
    logs: deque[str] = field(default_factory=lambda: deque(maxlen=300))
    signal_sent: str | None = None
    stopping: bool = False
    current_job_id: int | None = None
    lock: threading.Lock = field(default_factory=threading.Lock)


class WorkerProcessManager:
    """Manages UI-spawned worker subprocesses and captures their stdout/telemetry."""

    def __init__(self) -> None:
        self._workers: dict[int, ManagedWorker] = {}
        self._job_telemetry: dict[int, dict[str, Any]] = {}
        self._log_listeners: list[Any] = []
        self._lock = threading.Lock()

    def add_log_listener(self, callback: Any) -> None:
        with self._lock:
            self._log_listeners.append(callback)

    def remove_log_listener(self, callback: Any) -> None:
        with self._lock:
            self._log_listeners = [cb for cb in self._log_listeners if cb is not callback]

    def _ensure_job_entry(self, job_id: int) -> dict[str, Any]:
        entry = self._job_telemetry.get(job_id)
        if entry is None:
            entry = {
                "exit_code": None,
                "failure_reason": None,
                "timed_out_killpg": False,
                "spawned_child_pids": [],
                "log_recovered": False,
                "fenced_events": [],
                "worker_pid": None,
            }
            self._job_telemetry[job_id] = entry
        return entry

    def _parse_log_line(self, worker: ManagedWorker, line: str) -> None:
        stripped = line.strip()
        if not stripped:
            return

        if stripped.startswith("Shutdown requested."):
            with worker.lock:
                worker.stopping = True
            return

        if match := _CLAIMED_RE.match(stripped):
            job_id = int(match.group(1))
            with worker.lock:
                worker.current_job_id = job_id
            with self._lock:
                entry = self._ensure_job_entry(job_id)
                entry["worker_pid"] = worker.pid
            return

        if match := _CHILD_PID_RE.match(stripped):
            child_pid = int(match.group(1))
            with worker.lock:
                job_id = worker.current_job_id
            if job_id is not None:
                with self._lock:
                    entry = self._ensure_job_entry(job_id)
                    if child_pid not in entry["spawned_child_pids"]:
                        entry["spawned_child_pids"].append(child_pid)
            return

        if match := _TIMEOUT_START_RE.match(stripped):
            job_id = int(match.group(1))
            with self._lock:
                entry = self._ensure_job_entry(job_id)
                entry["timed_out_killpg"] = True
            return

        if match := _TIMEOUT_DONE_RE.match(stripped):
            job_id = int(match.group(1))
            with worker.lock:
                if worker.current_job_id == job_id:
                    worker.current_job_id = None
            with self._lock:
                entry = self._ensure_job_entry(job_id)
                entry["timed_out_killpg"] = True
            return

        if match := _COMPLETED_RE.match(stripped):
            job_id = int(match.group(1))
            with worker.lock:
                if worker.current_job_id == job_id:
                    worker.current_job_id = None
            return

        if match := _FAILED_RE.match(stripped):
            job_id = int(match.group(1))
            reason = match.group(2).strip()
            with worker.lock:
                if worker.current_job_id == job_id:
                    worker.current_job_id = None
            with self._lock:
                entry = self._ensure_job_entry(job_id)
                entry["failure_reason"] = reason
                if exit_match := _EXIT_CODE_RE.search(reason):
                    entry["exit_code"] = int(exit_match.group(1))
            return

        if match := _FENCED_RE.match(stripped):
            job_id = int(match.group(1))
            status_name = match.group(2)
            detail = match.group(3).strip()
            with worker.lock:
                if worker.current_job_id == job_id:
                    worker.current_job_id = None
            with self._lock:
                entry = self._ensure_job_entry(job_id)
                entry["fenced_events"].append(f"{status_name}: {detail}")
            return

        if match := _RECOVERED_RE.match(stripped):
            raw_ids = match.group(1).strip()
            if raw_ids:
                with self._lock:
                    for part in raw_ids.split(","):
                        part = part.strip()
                        if part.isdigit():
                            entry = self._ensure_job_entry(int(part))
                            entry["log_recovered"] = True

    def spawn_worker(self, env_overrides: dict[str, str] | None = None) -> int:
        env = os.environ.copy()
        env["PYTHONUNBUFFERED"] = "1"
        if env_overrides:
            for k, v in env_overrides.items():
                env[str(k)] = str(v)

        proc = subprocess.Popen(
            [sys.executable, "-m", "forkline.worker"],
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
            env=env,
        )

        worker = ManagedWorker(pid=proc.pid, process=proc)
        with self._lock:
            self._workers[proc.pid] = worker

        reader = threading.Thread(
            target=self._read_output,
            args=(worker,),
            daemon=True,
        )
        reader.start()

        return proc.pid

    def _read_output(self, worker: ManagedWorker) -> None:
        stdout = worker.process.stdout
        if stdout is None:
            return

        try:
            for line in stdout:
                cleaned = line.rstrip("\n")
                with worker.lock:
                    worker.logs.append(cleaned)
                self._parse_log_line(worker, cleaned)
                with self._lock:
                    listeners = list(self._log_listeners)
                for cb in listeners:
                    try:
                        cb(worker.pid, cleaned)
                    except Exception:
                        pass
        finally:
            stdout.close()
            exit_code = worker.process.wait()
            with worker.lock:
                worker.exited_at = datetime.now(timezone.utc)
                worker.current_job_id = None
                worker.stopping = False
                worker.logs.append(f"[process exited with code {exit_code}]")

    def _send_signal(self, pid: int, sig: signal.Signals) -> dict[str, Any]:
        with self._lock:
            worker = self._workers.get(pid)

        if worker is not None:
            if worker.process.poll() is not None:
                return {
                    "pid": pid,
                    "signal": sig.name,
                    "delivered": False,
                    "already_exited": True,
                    "permission_denied": False,
                    "message": f"Worker PID {pid} has already exited.",
                }
            try:
                worker.process.send_signal(sig)
                with worker.lock:
                    worker.signal_sent = sig.name
                    if sig == signal.SIGTERM:
                        worker.stopping = True
                return {
                    "pid": pid,
                    "signal": sig.name,
                    "delivered": True,
                    "already_exited": False,
                    "permission_denied": False,
                    "message": f"Sent {sig.name} to worker PID {pid}.",
                }
            except ProcessLookupError:
                return {
                    "pid": pid,
                    "signal": sig.name,
                    "delivered": False,
                    "already_exited": True,
                    "permission_denied": False,
                    "message": f"Worker PID {pid} has already exited.",
                }

        # Fallback: allows stopping/killing workers started from an external terminal
        try:
            os.kill(pid, sig)
            return {
                "pid": pid,
                "signal": sig.name,
                "delivered": True,
                "already_exited": False,
                "permission_denied": False,
                "message": f"Sent {sig.name} to external worker PID {pid}.",
            }
        except ProcessLookupError:
            return {
                "pid": pid,
                "signal": sig.name,
                "delivered": False,
                "already_exited": True,
                "permission_denied": False,
                "message": f"Worker PID {pid} is no longer running.",
            }
        except PermissionError:
            return {
                "pid": pid,
                "signal": sig.name,
                "delivered": False,
                "already_exited": False,
                "permission_denied": True,
                "message": f"Permission denied sending {sig.name} to PID {pid}.",
            }

    def stop_worker(self, pid: int) -> dict[str, Any]:
        """Graceful shutdown (SIGTERM): finishes current job, marks OFFLINE."""
        return self._send_signal(pid, signal.SIGTERM)

    def kill_worker(self, pid: int) -> dict[str, Any]:
        """Hard crash (SIGKILL / kill -9): dies immediately without cleanup."""
        return self._send_signal(pid, signal.SIGKILL)

    def signal_worker(self, pid: int, sig: signal.Signals) -> dict[str, Any]:
        """Send an arbitrary OS signal (SIGUSR1, SIGUSR2, SIGSTOP, SIGCONT, etc.) to a worker."""
        return self._send_signal(pid, sig)

    def dismiss_worker(self, pid: int) -> bool:
        """Remove an already-exited managed worker pane from memory."""
        with self._lock:
            worker = self._workers.get(pid)
            if worker is None or worker.process.poll() is None:
                return False
            del self._workers[pid]
            return True

    def clear_exited(self) -> int:
        """Remove all exited managed worker panes and return the count removed."""
        with self._lock:
            exited_pids = [
                pid
                for pid, worker in self._workers.items()
                if worker.process.poll() is not None
            ]
            for pid in exited_pids:
                del self._workers[pid]
            return len(exited_pids)

    def list_managed(self) -> list[dict[str, Any]]:
        with self._lock:
            workers = list(self._workers.values())

        result = []
        for worker in workers:
            exit_code = worker.process.poll()
            with worker.lock:
                logs_snapshot = list(worker.logs)
                stopping = worker.stopping and exit_code is None
                signal_sent = worker.signal_sent
                current_job_id = worker.current_job_id if exit_code is None else None
                started_at = worker.started_at.isoformat()
                exited_at = worker.exited_at.isoformat() if worker.exited_at else None

            result.append(
                {
                    "pid": worker.pid,
                    "alive": exit_code is None,
                    "exit_code": exit_code,
                    "stopping": stopping,
                    "signal_sent": signal_sent,
                    "current_job_id": current_job_id,
                    "started_at": started_at,
                    "exited_at": exited_at,
                    "logs": logs_snapshot,
                }
            )
        return result

    def signal_process_group(self, pgid: int, sig: signal.Signals) -> dict[str, Any]:
        """Send a process-group signal (e.g. SIGSTOP / SIGCONT) to a running job."""
        try:
            os.killpg(pgid, sig)
            return {
                "pgid": pgid,
                "signal": sig.name,
                "delivered": True,
                "message": f"Sent {sig.name} to process group {pgid}.",
            }
        except ProcessLookupError:
            return {
                "pgid": pgid,
                "signal": sig.name,
                "delivered": False,
                "message": f"Process group {pgid} no longer exists.",
            }
        except PermissionError:
            return {
                "pgid": pgid,
                "signal": sig.name,
                "delivered": False,
                "permission_denied": True,
                "message": f"Permission denied sending {sig.name} to PGID {pgid}.",
            }

    def get_job_telemetry(self) -> dict[int, dict[str, Any]]:
        with self._lock:
            return {
                job_id: {
                    "exit_code": info["exit_code"],
                    "failure_reason": info["failure_reason"],
                    "timed_out_killpg": info["timed_out_killpg"],
                    "spawned_child_pids": list(info["spawned_child_pids"]),
                    "log_recovered": info["log_recovered"],
                    "fenced_events": list(info["fenced_events"]),
                    "worker_pid": info["worker_pid"],
                }
                for job_id, info in self._job_telemetry.items()
            }

    def cleanup_all(self) -> None:
        """Gracefully terminate all managed workers when FastAPI shuts down."""
        with self._lock:
            workers = list(self._workers.values())

        for worker in workers:
            if worker.process.poll() is None:
                try:
                    worker.process.terminate()
                except ProcessLookupError:
                    pass


# Single shared instance imported by server.py
process_manager = WorkerProcessManager()
