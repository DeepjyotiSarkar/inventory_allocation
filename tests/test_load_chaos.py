"""Scaled-down Definition of Done in CI: concurrent checkouts on the flash-sale catalogue, a real
kill -9 of one replica mid-run, then invariants, money, replay identity and allocation quality.
The full-size run (5,000 checkouts, 500 replays) is `python -m harness.run_harness`."""
from __future__ import annotations

import pytest

from harness.run_harness import run


@pytest.mark.slow
async def test_definition_of_done_scaled_with_replica_kill(api):
    victim = api.procs["r2"].pid
    report = await run([api.url("r1"), api.url("r2")], api.pay, n=1500, concurrency=200, replays=200,
                       kill_cmd=f"kill -9 {victim}", kill_at=0.35, settle_timeout=90, explain_sample=200,
                       log=lambda *_: None)
    v = report["verdict"]
    assert report["run"]["invariant_failures_during_run"] == 0
    assert v["invariants_ok"], report["invariants"]["violations"]
    assert v["reserved_zero_after_settle"] and v["no_open_sagas"], report["invariants"]
    assert v["money_adds_up"], report["money"]
    assert v["replays_identical"], report["replays"]
    assert v["beats_greedy"], report["allocation"]
    assert api.procs["r2"].poll() is not None  # the replica really was killed
