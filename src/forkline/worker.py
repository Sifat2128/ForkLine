import json
import os
import signal
import socket
import subprocess
import sys
from threading import Event, Lock, Thread, Timer
import time

from forkline.job_service import (
    claim_next_job,
    get_job,
    mark_worker_offline,
    record_child_reaped,
    record_job_pgid,
    record_timeout_lost_race,
    recover_jobs_from_offline_workers,
    update_job_status,
    update_worker_heartbeat,
)

RECOVERY_INTERVAL = 10
JOB_TIMEOUT_SECONDS = 10.0
KILLPG_GRACE_SECONDS = 3.0

shutdown_event = Event()
wake_event = Event()
recovery_requested = Event()

_active_proc_lock = Lock()
_active_proc: subprocess.Popen | None = None
_active_pgid: int | None = None


def _get_env_float(name: str, default: float) -> float:
    raw = os.getenv(name)
    if not raw:
        return default
    try:
        return float(raw)
    except ValueError:
        return default


def _set_active_proc(proc: subprocess.Popen | None, pgid: int | None) -> None:
    global _active_proc, _active_pgid
    with _active_proc_lock:
        _active_proc = proc
        _active_pgid = pgid


def _kill_active_proc() -> None:
    with _active_proc_lock:
        pgid = _active_pgid
        proc = _active_proc
    if pgid is not None:
        try:
            os.killpg(pgid, signal.SIGCONT)
            os.killpg(pgid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    if proc is not None and proc.poll() is None:
        try:
            proc.kill()
        except ProcessLookupError:
            pass


def _is_proc_stopped(pid: int) -> bool:
    """Return True if /proc/<pid>/stat reports state 'T' (stopped by SIGSTOP/SIGTSTP)."""
    try:
        with open(f"/proc/{pid}/stat", "r", encoding="utf-8", errors="ignore") as fh:
            data = fh.read()
        rparen = data.rfind(")")
        if rparen == -1:
            return False
        rest = data[rparen + 2 :].lstrip()
        return bool(rest) and rest[0] == "T"
    except OSError:
        return False


def request_shutdown(sig, frame):
    print("\nShutdown requested. Finishing the current job...")
    shutdown_event.set()
    wake_event.set()


def request_wake(sig, frame):
    print("Signal SIGUSR2 received: waking claim loop")
    wake_event.set()


def request_recovery(sig, frame):
    print("Signal SIGUSR1 received: triggering recovery")
    recovery_requested.set()
    wake_event.set()


def _signal_name_from_returncode(returncode: int | None) -> str | None:
    if returncode is None or returncode >= 0:
        return None
    try:
        return signal.Signals(-returncode).name
    except ValueError:
        return f"SIG{-returncode}"


def classify_guarded_outcome(
    return_code: int | None,
    timed_out_requested: bool,
) -> tuple[str, bool]:
    """Classify final job status from the real reaped exit code/signal.

    Returns (status, timeout_lost_race).
    """
    if return_code == 0:
        return "COMPLETED", timed_out_requested
    if timed_out_requested and return_code in (-signal.SIGTERM, -signal.SIGKILL):
        return "TIMED_OUT", False
    return "FAILED", False


def heartbeat_loop(worker_id: str, interval: float, naive_mode: bool = False) -> None:
    while not shutdown_event.is_set():
        try:
            if naive_mode:
                from forkline.lab_unsafe import naive_update_worker_heartbeat

                still_active = naive_update_worker_heartbeat(worker_id)
            else:
                still_active = update_worker_heartbeat(worker_id, allow_create=True)

            if not still_active and not naive_mode:
                print(
                    f"Worker {worker_id} self-fencing: declared OFFLINE (lease lost)"
                )
                shutdown_event.set()
                wake_event.set()
                _kill_active_proc()
                break
        except Exception:
            import traceback

            traceback.print_exc()
        shutdown_event.wait(timeout=interval)


def run_worker() -> None:
    signal.signal(signal.SIGINT, request_shutdown)
    signal.signal(signal.SIGTERM, request_shutdown)
    if hasattr(signal, "SIGUSR1"):
        signal.signal(signal.SIGUSR1, request_recovery)
    if hasattr(signal, "SIGUSR2"):
        signal.signal(signal.SIGUSR2, request_wake)

    queue_name = os.getenv("FORKLINE_QUEUE", "default")
    job_timeout = _get_env_float("FORKLINE_JOB_TIMEOUT", JOB_TIMEOUT_SECONDS)
    killpg_grace = _get_env_float("FORKLINE_KILLPG_GRACE", KILLPG_GRACE_SECONDS)
    hb_interval = _get_env_float("FORKLINE_HEARTBEAT_INTERVAL", 5.0)
    recovery_interval = _get_env_float("FORKLINE_RECOVERY_INTERVAL", float(RECOVERY_INTERVAL))
    lab_mode = os.getenv("FORKLINE_LAB_MODE", "guarded").strip().lower()
    naive_mode = lab_mode == "naive"

    worker_id = f"{socket.gethostname()}-{os.getpid()}"
    print(f"Worker started: {worker_id} (queue={queue_name}, mode={lab_mode})")

    def _run_recovery() -> list[int]:
        if naive_mode:
            from forkline.lab_unsafe import naive_recover_jobs_from_offline_workers

            return naive_recover_jobs_from_offline_workers()
        return recover_jobs_from_offline_workers()

    # Recover abandoned jobs when the worker starts.
    try:
        recovered_job_ids = _run_recovery()
        if recovered_job_ids:
            print(f"Recovered abandoned jobs: {recovered_job_ids}")
        else:
            print("No abandoned jobs to recover.")
    except Exception as exc:
        print(f"Job recovery failed: {exc}")

    if not naive_mode:
        update_worker_heartbeat(worker_id, allow_create=True)
    else:
        from forkline.lab_unsafe import naive_update_worker_heartbeat

        naive_update_worker_heartbeat(worker_id)

    print("Worker waiting for jobs...")

    heartbeat_thread = Thread(
        target=heartbeat_loop,
        args=(worker_id, hb_interval, naive_mode),
        daemon=True,
    )
    heartbeat_thread.start()

    last_recovery_time = time.monotonic()

    while not shutdown_event.is_set():
        current_time = time.monotonic()

        if recovery_requested.is_set() or (current_time - last_recovery_time >= recovery_interval):
            recovery_requested.clear()
            try:
                recovered_job_ids = _run_recovery()
                if recovered_job_ids:
                    print(f"Recovered abandoned jobs: {recovered_job_ids}")
            except Exception as exc:
                print(f"Periodic job recovery failed: {exc}")

            last_recovery_time = time.monotonic()

        if shutdown_event.is_set():
            break

        if naive_mode:
            from forkline.lab_unsafe import naive_claim_next_job

            job_id = naive_claim_next_job(worker_id, queue=queue_name)
        else:
            job_id = claim_next_job(worker_id, queue=queue_name)

        if job_id is None:
            wake_event.wait(timeout=1.0)
            wake_event.clear()
            continue

        job = get_job(job_id)

        if job is None:
            print(f"Error: claimed job {job_id} could not be found.")
            continue

        job_epoch = job.epoch
        print(f"Worker claimed job {job.id}: {job.task_name} (epoch={job_epoch})")

        transition_lock = Lock()

        try:
            proc = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "forkline.task_runner",
                    job.task_name,
                    job.payload or "{}",
                ],
                start_new_session=True,
            )
            pgid = proc.pid
            _set_active_proc(proc, pgid)
            record_job_pgid(job.id, pgid, worker_id, epoch=job_epoch)

            is_absolute_deadline = False
            deadline = time.monotonic() + job_timeout
            if job.task_name == "exit_at":
                try:
                    p_obj = json.loads(job.payload or "{}")
                    target_wall = float(p_obj["deadline_epoch"]) + float(
                        p_obj.get("timeout_offset_ms", 0.0)
                    ) / 1000.0
                    deadline = time.monotonic() + (target_wall - time.time())
                    is_absolute_deadline = True
                except (ValueError, KeyError, TypeError):
                    pass

            last_tick = time.monotonic()
            timed_out = False
            timeout_requested_ms: float | None = None
            return_code: int | None = None

            watchdog: Timer | None = None
            if naive_mode:
                from forkline.lab_unsafe import naive_watchdog_killpg

                watchdog = Timer(
                    max(0.0, deadline - time.monotonic()),
                    naive_watchdog_killpg,
                    args=(job.id, pgid, killpg_grace, worker_id),
                )
                watchdog.daemon = True
                watchdog.start()
                return_code = proc.wait()
                # Classic buggy pattern: cancel() is a no-op if callback already started!
                watchdog.cancel()
            else:
                while True:
                    now = time.monotonic()
                    if not is_absolute_deadline and _is_proc_stopped(proc.pid):
                        # Do not count SIGSTOP-suspended duration against relative job timeout.
                        deadline += now - last_tick
                    last_tick = now

                    remaining = deadline - now
                    if remaining <= 0:
                        with transition_lock:
                            return_code = proc.poll()
                            if return_code is not None:
                                break
                            timed_out = True
                            timeout_requested_ms = round(time.monotonic() * 1000, 3)
                            print(f"Job {job.id} exceeded its time limit.")

                            try:
                                os.killpg(pgid, signal.SIGCONT)
                                os.killpg(pgid, signal.SIGTERM)
                            except ProcessLookupError:
                                pass

                            try:
                                return_code = proc.wait(timeout=killpg_grace)
                            except subprocess.TimeoutExpired:
                                try:
                                    os.killpg(pgid, signal.SIGKILL)
                                except ProcessLookupError:
                                    pass
                                return_code = proc.wait()
                        break

                    try:
                        return_code = proc.wait(timeout=min(0.15, remaining))
                        break
                    except subprocess.TimeoutExpired:
                        if shutdown_event.is_set() and not _active_pgid:
                            break
                        continue

            _set_active_proc(None, None)
            reaped_ms = round(time.monotonic() * 1000, 3)
            reaped_wall_ts = time.time()
            sig_name = _signal_name_from_returncode(return_code)
            record_child_reaped(
                job.id,
                worker_id,
                job_epoch,
                return_code,
                sig_name,
                reaped_ms,
                reaped_wall_ts=reaped_wall_ts,
            )

            def _commit_final(status_val: str, ec: int | None, sig: str | None, reason: str | None) -> None:
                if naive_mode:
                    from forkline.lab_unsafe import naive_update_job_status

                    naive_update_job_status(
                        job.id,
                        status_val,
                        worker_id,
                        exit_code=ec,
                        exit_signal=sig,
                        failure_reason=reason,
                    )
                else:
                    update_job_status(
                        job.id,
                        status_val,
                        worker_id,
                        epoch=job_epoch,
                        exit_code=ec,
                        exit_signal=sig,
                        failure_reason=reason,
                    )

            if naive_mode:
                final_status = "COMPLETED" if return_code == 0 else "FAILED"
                lost_timeout_race = False
            else:
                final_status, lost_timeout_race = classify_guarded_outcome(
                    return_code, timed_out
                )

            if lost_timeout_race:
                record_timeout_lost_race(
                    job.id,
                    worker_id,
                    job_epoch,
                    reaped_ms=reaped_ms,
                    reaped_wall_ts=reaped_wall_ts,
                    timeout_requested_ms=timeout_requested_ms or reaped_ms,
                )

            if final_status == "TIMED_OUT":
                try:
                    _commit_final("TIMED_OUT", return_code, sig_name, None)
                    print(f"Job {job.id} timed out.")
                except ValueError as fence_exc:
                    print(f"Job {job.id} fenced out on TIMED_OUT: {fence_exc}")
            elif final_status == "COMPLETED":
                try:
                    _commit_final("COMPLETED", 0, None, None)
                    print(f"Job {job.id} completed successfully.")
                except ValueError as fence_exc:
                    print(f"Job {job.id} fenced out on COMPLETED: {fence_exc}")
            else:
                reason = f"Task process exited with code {return_code}"
                try:
                    _commit_final("FAILED", return_code, sig_name, reason)
                except ValueError as fence_exc:
                    print(f"Job {job.id} fenced out on FAILED: {fence_exc}")
                print(f"Job {job.id} failed: {reason}")

            if watchdog is not None:
                watchdog.join(timeout=killpg_grace + 0.6)

        except Exception as exc:
            _set_active_proc(None, None)
            try:
                update_job_status(
                    job.id,
                    "FAILED",
                    worker_id,
                    epoch=job_epoch,
                    failure_reason=str(exc),
                )
            except Exception as status_exc:
                print(f"Could not mark job {job.id} as FAILED: {status_exc}")

            print(f"Job {job.id} failed: {exc}")

    # Graceful shutdown.
    shutdown_event.set()
    wake_event.set()
    heartbeat_thread.join(timeout=2)

    try:
        mark_worker_offline(worker_id)
        print(f"Worker {worker_id} marked OFFLINE.")
    except Exception as exc:
        print(f"Could not mark worker offline: {exc}")

    print("Worker stopped.")


if __name__ == "__main__":
    run_worker()
