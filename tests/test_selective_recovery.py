"""Repair decisions after a complete negative gate, with generated identities only."""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
import refresh_state as state


def test_recovery_consumes_only_complete_checked_silver_evidence(monkeypatch):
    monkeypatch.setattr(state, "silver_needs_repair", lambda *_: False)
    monkeypatch.setattr(state, "build_gold_plan", lambda *args: {
        "gold_release_id": "a"*32, "gold_expected_sequence": 0, "gold_expected_head": None,
        "gold_generations": dict.fromkeys(state.MART_NAMES, "a"*32),
    })
    snapshots = {key: f"{key}-1" for key in state.SILVER_MARTS}
    initial = state.refresh_plan(None, "workspace", "first", snapshots, None)
    def retry(evidence, current=snapshots):
        return state.refresh_plan(None, "workspace", "second", current,
                                  ("quality_failed", dict(initial, verified_silver=evidence)))
    healthy = ["narrative_labels", "chemical_annotations"]
    assert retry(healthy)["silver"] == ["adr_reference"]
    changed = dict(snapshots, chemical_annotations="next")
    assert retry(healthy, changed)["silver"] == ["adr_reference", "chemical_annotations"]
    assert retry(list(snapshots))["gold"] == list(snapshots)
    for evidence in [None, [], "narrative_labels", ["bad"], healthy * 2, [[]]]:
        with pytest.raises(RuntimeError, match="Invalid Silver recovery evidence"):
            retry(evidence)
    monkeypatch.setattr(state, "latest_state", lambda *_: (
        "quality_failed", dict(initial, verified_silver=healthy)))
    calls = []
    monkeypatch.setattr(state, "record_state", lambda spark, ops, status, plan: calls.append((status, plan)))
    assert state.plan_for_quality(None, "ops", "first") == initial
    assert calls == [("started", initial)]
    with pytest.raises(RuntimeError, match="No pending Silver"):
        state.started_plan(None, "ops")
