from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
import os
import signal
import subprocess
import sys
from threading import Barrier, Lock

import pytest

from forkline import models
from forkline.database import SessionLocal
from forkline.job_service import (
    cancel_queued_job,
    claim_next_job,
    get_job,
    mark_worker_offline,
    record_child_reaped,
    record_job_pgid,
    record_timeout_lost_race,
    recover_jobs_from_offline_workers,
    resume_job,
    submit_job,
    suspend_job,
    update_job_status,
    update_worker_heartbeat,
)
from forkline.schemas import WaitTaskInput
from forkline.worker import _is_proc_stopped, classify_guarded_outcome


def test_submit_claim_and_complete_job():
    job_id = submit_job("wait", WaitTaskInput(seconds=1.0))
    queued = get_job(job_id)
    assert queued is not None
    assert queued.status == "QUEUED"
    assert queued.worker_id is None
    assert queued.epoch == 0

    claimed_id = claim_next_job("worker-1")
    assert claimed_id == job_id

    running = get_job(claimed_id)
    assert running is not None
    assert running.status == "RUNNING"
    assert running.worker_id == "worker-1"
    assert running.started_at is not None
    assert running.epoch == 1
    assert running.context_switches == 1

    update_job_status(job_id, "COMPLETED", "worker-1", epoch=running.epoch, exit_code=0)

    done = get_job(job_id)
    assert done is not None
    assert done.status == "COMPLETED"
    assert done.finished_at is not None
    assert done.exit_code == 0


def test_claim_returns_none_when_queue_empty():
    assert claim_next_job("worker-1") is None


def test_priority_and_aging_scheduling():
    """Higher priority runs first, but an old low-priority job ages past newer high-priority jobs."""
    low_old_id = submit_job("wait", WaitTaskInput(seconds=1.0), priority=0)
    high_new_id = submit_job("wait", WaitTaskInput(seconds=1.0), priority=2)

    # Backdate low_old_id by 60s -> +6.0 aging boost => effective priority 6.0 > 2.0
    with SessionLocal() as db:
        low_job = db.get(models.Job, low_old_id)
        assert low_job is not None
        low_job.created_at = datetime.now(timezone.utc) - timedelta(seconds=60)
        db.commit()

    first = claim_next_job("worker-1")
    second = claim_next_job("worker-1")
    assert first == low_old_id
    assert second == high_new_id


def test_concurrent_claim_skip_locked_no_duplicates():
    """5 workers racing simultaneously for 3 jobs must never double-claim."""
    submitted_ids = {
        submit_job("wait", WaitTaskInput(seconds=1.0)) for _ in range(3)
    }

    barrier = Barrier(5)

    def race_claim(worker_idx: int):
        barrier.wait()
        return claim_next_job(f"worker-{worker_idx}")

    with ThreadPoolExecutor(max_workers=5) as pool:
        results = list(pool.map(race_claim, range(5)))

    claimed = [job_id for job_id in results if job_id is not None]

    assert len(claimed) == 3
    assert results.count(None) == 2
    assert set(claimed) == submitted_ids


def test_concurrent_claim_vs_cancel_race():
    """Concurrent claim and cancel on the same QUEUED job: exactly one wins."""
    job_id = submit_job("wait", WaitTaskInput(seconds=1.0))
    barrier = Barrier(2)

    def do_claim():
        barrier.wait()
        return claim_next_job("worker-racer")

    def do_cancel():
        barrier.wait()
        return cancel_queued_job(job_id)

    with ThreadPoolExecutor(max_workers=2) as pool:
        f_claim = pool.submit(do_claim)
        f_cancel = pool.submit(do_cancel)
        claimed_id = f_claim.result()
        cancelled = f_cancel.result()

    assert (claimed_id == job_id) != cancelled
    final = get_job(job_id)
    assert final is not None
    assert final.status in {"RUNNING", "CANCELLED"}


def test_update_job_status_rejects_wrong_worker_and_stale_epoch():
    """Wrong worker or stale epoch cannot overwrite a RUNNING job."""
    job_id = submit_job("wait", WaitTaskInput(seconds=1.0))
    claimed_id = claim_next_job("worker-A")
    assert claimed_id == job_id

    with pytest.raises(ValueError):
        update_job_status(job_id, "COMPLETED", "worker-B", epoch=1)

    with pytest.raises(ValueError):
        update_job_status(job_id, "COMPLETED", "worker-A", epoch=0)

    current = get_job(job_id)
    assert current is not None
    assert current.status == "RUNNING"
    assert current.worker_id == "worker-A"


def test_stale_worker_epoch_fencing_after_recovery():
    """A stalled worker holding an old epoch is fenced out after recovery + reclaim."""
    job_id = submit_job("wait", WaitTaskInput(seconds=5.0))
    update_worker_heartbeat("worker-dead")
    claim_next_job("worker-dead")
    stale_job = get_job(job_id)
    assert stale_job is not None
    stale_epoch = stale_job.epoch  # epoch=1

    with SessionLocal() as db:
        worker = db.get(models.Worker, "worker-dead")
        assert worker is not None
        worker.last_heartbeat = datetime.now(timezone.utc) - timedelta(seconds=30)
        db.commit()

    recovered = recover_jobs_from_offline_workers()
    assert recovered == [job_id]

    # Recovery bumped epoch to 2; worker-healthy claims -> epoch 3
    claim_next_job("worker-healthy")
    healthy_job = get_job(job_id)
    assert healthy_job is not None
    assert healthy_job.epoch == 3
    assert healthy_job.worker_id == "worker-healthy"

    # Delayed zombie worker-dead attempts late completion with stale_epoch=1 -> fenced!
    with pytest.raises(ValueError):
        update_job_status(job_id, "COMPLETED", "worker-dead", epoch=stale_epoch)

    assert get_job(job_id).worker_id == "worker-healthy"
    assert get_job(job_id).status == "RUNNING"


def test_suspend_and_resume_increments_preemptions_and_context_switches():
    job_id = submit_job("wait", WaitTaskInput(seconds=2.0))
    claim_next_job("worker-1")
    assert suspend_job(job_id, worker_id="worker-1", epoch=1) is True

    paused = get_job(job_id)
    assert paused is not None
    assert paused.status == "SUSPENDED"
    assert paused.preemptions == 1

    assert resume_job(job_id, worker_id="worker-1", epoch=1) is True
    resumed = get_job(job_id)
    assert resumed is not None
    assert resumed.status == "RUNNING"
    assert resumed.context_switches == 2


def test_heartbeat_does_not_resurrect_offline_worker():
    update_worker_heartbeat("worker-shutting-down")
    mark_worker_offline("worker-shutting-down")
    assert update_worker_heartbeat("worker-shutting-down", allow_create=True) is False

    with SessionLocal() as db:
        worker = db.get(models.Worker, "worker-shutting-down")
        assert worker is not None
        assert worker.status == "OFFLINE"


def test_active_worker_job_is_not_recovered():
    """A worker with a fresh heartbeat must not lose its RUNNING job."""
    job_id = submit_job("wait", WaitTaskInput(seconds=5.0))
    update_worker_heartbeat("worker-alive")
    claim_next_job("worker-alive")

    recovered = recover_jobs_from_offline_workers()
    assert recovered == []

    still_running = get_job(job_id)
    assert still_running is not None
    assert still_running.status == "RUNNING"
    assert still_running.worker_id == "worker-alive"


def test_concurrent_recovery_no_double_requeue():
    """4 concurrent recovery calls on the same stale worker requeue the job exactly once."""
    job_id = submit_job("wait", WaitTaskInput(seconds=5.0))
    update_worker_heartbeat("worker-crashed")
    claim_next_job("worker-crashed")

    with SessionLocal() as db:
        worker = db.get(models.Worker, "worker-crashed")
        assert worker is not None
        worker.last_heartbeat = datetime.now(timezone.utc) - timedelta(seconds=30)
        db.commit()

    barrier = Barrier(4)

    def run_recovery(_idx: int):
        barrier.wait()
        return recover_jobs_from_offline_workers()

    with ThreadPoolExecutor(max_workers=4) as pool:
        results = list(pool.map(run_recovery, range(4)))

    all_recovered = [jid for batch in results for jid in batch]
    assert all_recovered == [job_id]

    requeued = get_job(job_id)
    assert requeued is not None
    assert requeued.status == "QUEUED"
    assert requeued.epoch == 2


def test_concurrent_heartbeat_vs_mark_offline_race():
    """Concurrent heartbeat vs. shutdown never leaves an OFFLINE worker resurrected."""
    update_worker_heartbeat("worker-race-hb")
    barrier = Barrier(2)

    def hb():
        barrier.wait()
        return update_worker_heartbeat("worker-race-hb", allow_create=True)

    def shutdown():
        barrier.wait()
        mark_worker_offline("worker-race-hb")

    with ThreadPoolExecutor(max_workers=2) as pool:
        f_hb = pool.submit(hb)
        f_sd = pool.submit(shutdown)
        f_hb.result()
        f_sd.result()

    # Regardless of ordering, once OFFLINE, a subsequent late heartbeat cannot resurrect it.
    mark_worker_offline("worker-race-hb")
    assert update_worker_heartbeat("worker-race-hb", allow_create=True) is False
    with SessionLocal() as db:
        w = db.get(models.Worker, "worker-race-hb")
        assert w is not None and w.status == "OFFLINE"


def test_sigstop_sigcont_before_killpg_reaps_cleanly():
    """A SIGSTOP-suspended process group woken with SIGCONT before SIGTERM reaps cleanly."""
    proc = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(60)"],
        start_new_session=True,
    )
    pgid = proc.pid
    try:
        os.killpg(pgid, signal.SIGSTOP)
        # Wake stopped process group before SIGTERM, matching worker.py timeout handling.
        os.killpg(pgid, signal.SIGCONT)
        os.killpg(pgid, signal.SIGTERM)
        rc = proc.wait(timeout=3)
        assert rc == -signal.SIGTERM
    finally:
        if proc.poll() is None:
            os.killpg(pgid, signal.SIGKILL)
            proc.wait()


def test_concurrent_child_exit_vs_timeout_killpg_race():
    """Child exit racing with timeout os.killpg stays serialized with zero stray processes."""
    job_id = submit_job("wait", WaitTaskInput(seconds=0.1))
    claim_next_job("worker-race")
    claimed = get_job(job_id)
    assert claimed is not None
    job_epoch = claimed.epoch

    proc = subprocess.Popen(
        [sys.executable, "-c", "import time; time.sleep(0.05)"],
        start_new_session=True,
    )
    pgid = proc.pid
    transition_lock = Lock()
    barrier = Barrier(2)
    outcomes: list[str] = []

    def completion_path():
        barrier.wait()
        rc = proc.wait(timeout=3)
        with transition_lock:
            if not outcomes:
                update_job_status(
                    job_id,
                    "COMPLETED",
                    "worker-race",
                    epoch=job_epoch,
                    exit_code=rc,
                    exit_signal=None,
                )
                outcomes.append("COMPLETED")

    def timeout_path():
        barrier.wait()
        with transition_lock:
            if proc.poll() is None and not outcomes:
                try:
                    os.killpg(pgid, signal.SIGCONT)
                    os.killpg(pgid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
                try:
                    rc = proc.wait(timeout=1)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(pgid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                    rc = proc.wait(timeout=2)
                sig_name = signal.Signals(-rc).name if rc < 0 else None
                update_job_status(
                    job_id,
                    "TIMED_OUT",
                    "worker-race",
                    epoch=job_epoch,
                    exit_code=rc,
                    exit_signal=sig_name,
                )
                outcomes.append("TIMED_OUT")

    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(completion_path)
        f2 = pool.submit(timeout_path)
        f1.result()
        f2.result()

    assert len(outcomes) == 1
    final = get_job(job_id)
    assert final is not None
    assert final.status == outcomes[0]
    assert final.epoch == job_epoch
    assert final.pgid is None
    assert final.finished_at is not None
    if final.status == "COMPLETED":
        assert final.exit_code == 0
        assert final.exit_signal is None
    else:
        assert final.exit_code is not None and final.exit_code < 0
        assert final.exit_signal in {"SIGTERM", "SIGKILL"}

    # Process group must be completely reaped.
    with pytest.raises(ProcessLookupError):
        os.killpg(pgid, 0)


def test_concurrent_stale_worker_vs_healthy_worker_epoch_fencing():
    """Concurrent completion from stale worker (epoch=1) and healthy worker (epoch=3)."""
    job_id = submit_job("wait", WaitTaskInput(seconds=1.0))
    update_worker_heartbeat("worker-stale")
    claim_next_job("worker-stale")
    stale_epoch = get_job(job_id).epoch  # 1

    with SessionLocal() as db:
        worker = db.get(models.Worker, "worker-stale")
        assert worker is not None
        worker.last_heartbeat = datetime.now(timezone.utc) - timedelta(seconds=30)
        db.commit()

    assert recover_jobs_from_offline_workers() == [job_id]
    claim_next_job("worker-healthy")
    healthy_epoch = get_job(job_id).epoch  # 3
    assert healthy_epoch == 3

    barrier = Barrier(2)

    def stale_complete():
        barrier.wait()
        update_job_status(job_id, "COMPLETED", "worker-stale", epoch=stale_epoch, exit_code=0)

    def healthy_complete():
        barrier.wait()
        update_job_status(job_id, "COMPLETED", "worker-healthy", epoch=healthy_epoch, exit_code=0)

    with ThreadPoolExecutor(max_workers=2) as pool:
        f_stale = pool.submit(stale_complete)
        f_healthy = pool.submit(healthy_complete)
        with pytest.raises(ValueError):
            f_stale.result()
        f_healthy.result()

    final = get_job(job_id)
    assert final is not None
    assert final.status == "COMPLETED"
    assert final.worker_id == "worker-healthy"
    assert final.epoch == 3


def test_queue_isolation_and_job_events_audit_trail():
    """Workers only claim jobs from their assigned queue and job_events records every transition."""
    lab_jid = submit_job("wait", WaitTaskInput(seconds=1.0), queue="lab-run-1")
    def_jid = submit_job("wait", WaitTaskInput(seconds=1.0), queue="default")

    assert claim_next_job("worker-default", queue="default") == def_jid
    assert claim_next_job("worker-default", queue="default") is None
    assert claim_next_job("worker-lab", queue="lab-run-1") == lab_jid

    with SessionLocal() as db:
        events = db.query(models.JobEvent).order_by(models.JobEvent.id.asc()).all()
        kinds = [(e.job_id, e.kind) for e in events]
        assert (lab_jid, "state_change") in kinds
        assert (def_jid, "state_change") in kinds


def test_fenced_write_persists_job_event():
    """A rejected stale-epoch write persists a 'fenced' JobEvent even though the job update fails."""
    job_id = submit_job("wait", WaitTaskInput(seconds=1.0))
    claim_next_job("worker-1")

    with pytest.raises(ValueError):
        update_job_status(job_id, "COMPLETED", "worker-1", epoch=0)

    with SessionLocal() as db:
        fenced = (
            db.query(models.JobEvent)
            .filter(models.JobEvent.job_id == job_id, models.JobEvent.kind == "fenced")
            .all()
        )
        assert len(fenced) == 1
        assert fenced[0].epoch == 0


def test_claim_refuses_offline_worker_self_fencing():
    """Once a worker is OFFLINE, claim_next_job refuses to let it claim new jobs."""
    job_id = submit_job("wait", WaitTaskInput(seconds=1.0))
    update_worker_heartbeat("worker-fenced")
    mark_worker_offline("worker-fenced")

    assert claim_next_job("worker-fenced") is None
    assert get_job(job_id).status == "QUEUED"


def test_orphan_task_runner_pgid_killed_on_recovery():
    """recover_jobs_from_offline_workers kills surviving task_runner process groups."""
    import socket

    proc = subprocess.Popen(
        [sys.executable, "-m", "forkline.task_runner", "wait", '{"seconds": 30}'],
        start_new_session=True,
    )
    pgid = proc.pid
    wid = f"{socket.gethostname()}-999999"
    try:
        job_id = submit_job("wait", WaitTaskInput(seconds=30.0))
        update_worker_heartbeat(wid)
        claim_next_job(wid)
        record_job_pgid(job_id, pgid, wid, epoch=1)

        with SessionLocal() as db:
            w = db.get(models.Worker, wid)
            w.last_heartbeat = datetime.now(timezone.utc) - timedelta(seconds=30)
            db.commit()

        recovered = recover_jobs_from_offline_workers()
        assert recovered == [job_id]
        proc.wait(timeout=3)

        with pytest.raises(ProcessLookupError):
            os.killpg(pgid, 0)

        with SessionLocal() as db:
            ev = (
                db.query(models.JobEvent)
                .filter(models.JobEvent.job_id == job_id, models.JobEvent.kind == "orphan_killed")
                .first()
            )
            assert ev is not None
    finally:
        if proc.poll() is None:
            os.killpg(pgid, signal.SIGKILL)
            proc.wait()


def test_is_proc_stopped_detects_sigstop_and_sigcont():
    proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(10)"])
    try:
        os.kill(proc.pid, signal.SIGSTOP)
        # Poll briefly until kernel updates /proc/<pid>/stat to 'T'
        import time

        for _ in range(20):
            if _is_proc_stopped(proc.pid):
                break
            time.sleep(0.02)
        assert _is_proc_stopped(proc.pid) is True

        os.kill(proc.pid, signal.SIGCONT)
        for _ in range(20):
            if not _is_proc_stopped(proc.pid):
                break
            time.sleep(0.02)
        assert _is_proc_stopped(proc.pid) is False
    finally:
        proc.kill()
        proc.wait()


def test_guarded_outcome_classification_when_child_exits_0_between_poll_and_killpg():
    """If child exits 0 after poll() returned None and timeout killpg was requested, record COMPLETED + timeout_lost_race."""
    assert classify_guarded_outcome(0, timed_out_requested=True) == ("COMPLETED", True)
    assert classify_guarded_outcome(-signal.SIGTERM, timed_out_requested=True) == ("TIMED_OUT", False)
    assert classify_guarded_outcome(-signal.SIGKILL, timed_out_requested=True) == ("TIMED_OUT", False)
    assert classify_guarded_outcome(1, timed_out_requested=False) == ("FAILED", False)
    assert classify_guarded_outcome(-signal.SIGSEGV, timed_out_requested=True) == ("FAILED", False)

    # Real subprocess simulation: child exits 0 right before SIGTERM lands -> wait() returns 0.
    job_id = submit_job("wait", WaitTaskInput(seconds=0.05))
    claim_next_job("worker-classify")
    proc = subprocess.Popen(
        [sys.executable, "-c", "import os, time; time.sleep(0.05); os._exit(0)"],
        start_new_session=True,
    )
    pgid = proc.pid
    record_job_pgid(job_id, pgid, "worker-classify", epoch=1)
    assert proc.poll() is None

    # Wait for child to finish exiting 0, then issue killpg as happens on race boundary.
    import time

    time.sleep(0.15)
    try:
        os.killpg(pgid, signal.SIGTERM)
    except ProcessLookupError:
        pass
    rc = proc.wait(timeout=2)
    assert rc == 0

    status, lost_race = classify_guarded_outcome(rc, timed_out_requested=True)
    assert status == "COMPLETED"
    assert lost_race is True

    record_child_reaped(job_id, "worker-classify", 1, rc, None, 100.0)
    record_timeout_lost_race(job_id, "worker-classify", 1, 100.0, time.time(), 99.0)
    update_job_status(job_id, status, "worker-classify", epoch=1, exit_code=0, exit_signal=None)

    final = get_job(job_id)
    assert final is not None
    assert final.status == "COMPLETED"
    assert final.exit_code == 0
    with SessionLocal() as db:
        ev = (
            db.query(models.JobEvent)
            .filter(models.JobEvent.job_id == job_id, models.JobEvent.kind == "timeout_lost_race")
            .first()
        )
        assert ev is not None
