import time

import pytest

from forkline.web.process_manager import process_manager
from forkline.web.race_orchestrator import race_orchestrator


def _wait_run_done(run_id: str, timeout: float = 25.0) -> dict:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        run = race_orchestrator.get_run(run_id)
        assert run is not None
        snap = run.snapshot()
        if snap["status"] != "running":
            return snap
        time.sleep(0.15)
    race_orchestrator.abort_run(run_id)
    raise AssertionError(f"Run {run_id} timed out after {timeout}s")


@pytest.mark.parametrize(
    "race_name",
    [
        "claim_contention",
        "claim_vs_cancel",
        "epoch_fencing",
        "concurrent_recovery",
        "heartbeat_vs_offline",
        "child_exit_vs_killpg",
    ],
)
def test_orchestrator_guarded_mode_holds_invariant(race_name: str):
    run = race_orchestrator.start_run(race_name, mode="guarded")
    snap = _wait_run_done(run.run_id, timeout=30.0)
    assert snap["status"] == "completed", snap
    assert snap["verdict"] is not None
    assert snap["verdict"]["passed"] is True, snap["verdict"]
    assert snap["verdict"]["violation_observed"] is False, snap["verdict"]
    assert len(snap["events"]) >= 3
    if race_name == "child_exit_vs_killpg":
        ev = snap["verdict"].get("job_evidence", [])
        assert len(ev) == 6
        assert all(r["writes_accepted"] == 1 and r["consistent"] and r["reaped"] for r in ev)
        assert any(r["sigstop_tested"] and r["final_status"] == "TIMED_OUT" for r in ev)
    assert process_manager.list_managed() == []


@pytest.mark.naive_race
@pytest.mark.parametrize(
    "race_name",
    [
        "claim_contention",
        "claim_vs_cancel",
        "epoch_fencing",
        "concurrent_recovery",
        "heartbeat_vs_offline",
        "child_exit_vs_killpg",
    ],
)
def test_orchestrator_naive_mode_observes_violation(race_name: str):
    """Verify naive mode observably violates the invariant within at most 3 attempts."""
    observed = False
    last_snap = None
    for _ in range(3):
        run = race_orchestrator.start_run(race_name, mode="naive")
        last_snap = _wait_run_done(run.run_id, timeout=30.0)
        if last_snap["verdict"] and last_snap["verdict"]["violation_observed"]:
            if race_name == "child_exit_vs_killpg":
                neg_bad = any(
                    r["offset_ms"] < 0 and (r["writes_accepted"] > 1 or not r["consistent"])
                    for r in last_snap["verdict"].get("job_evidence", [])
                )
                if neg_bad:
                    observed = True
                    break
            else:
                observed = True
                break
    assert observed, f"Naive violation not observed for {race_name}: {last_snap}"
    assert process_manager.list_managed() == []


def test_orchestrator_abort_cleans_up_workers():
    run = race_orchestrator.start_run("epoch_fencing", mode="guarded")
    time.sleep(0.6)
    assert race_orchestrator.abort_run(run.run_id) is True
    snap = run.snapshot()
    assert snap["status"] == "aborted"
    assert process_manager.list_managed() == []
