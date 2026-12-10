"""Offline fail-closed tests for synthetic pointer and retained history."""
import json
import pytest
from synthetic.delta_publication import DeltaPublication
from synthetic.publication import VERSIONS

VALID = {source: "a" * 64 for source in VERSIONS}

def test_missing_slot_is_never_bootstrap():
    with pytest.raises(RuntimeError, match="no active pointer"):
        DeltaPublication(lambda _: []).active_manifest()

def test_empty_slot_requires_empty_history():
    responses = iter([[[None, None]], [["old"]]])
    with pytest.raises(RuntimeError, match="history exists"):
        DeltaPublication(lambda _: next(responses)).active_manifest()
    responses = iter([[[None, None]], []])
    assert DeltaPublication(lambda _: next(responses)).active_manifest() == (None, {})

@pytest.mark.parametrize("refs", [{}, {"unknown": "a" * 64}, {**VALID, next(iter(VALID)): None}])
def test_bad_generation_map_blocks_publication(refs):
    with pytest.raises(RuntimeError, match="invalid generation"):
        DeltaPublication(lambda _: [["id", json.dumps({"generations": refs})]]).active_manifest()

def test_preview_blocks_invalid_history_and_keeps_valid_candidates(monkeypatch):
    publisher = DeltaPublication(lambda _: [[1, "unused"]])
    monkeypatch.setattr(publisher, "active_manifest", lambda: ("id", {"generations": VALID}))
    with pytest.raises(RuntimeError, match="invalid manifest history"):
        publisher.unreferenced_generations()
    calls = []
    publisher.run_sql = lambda sql: calls.append(sql) or [[0, "unused"]]
    assert publisher.unreferenced_generations(limit=4) == ["unused"]
    assert "LIMIT 4" in calls[0] and "LEFT ANTI JOIN referenced" in calls[0]
    publisher.run_sql = lambda _: [[0, None]]
    assert publisher.unreferenced_generations() == []
