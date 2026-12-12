"""Offline native Delta recovery and age-evidence guards."""
import json
import pytest
from synthetic.delta_publication import DeltaPublication
from synthetic.publication import VERSIONS

IDS = {source: str(i + 1) * 64 for i, source in enumerate(VERSIONS)}

def duplicate_manifest():
    key = next(iter(IDS))
    return '{"generations":' + json.dumps(IDS)[:-1] + ',' + json.dumps(key) + ':"' + 'a'*64 + '"}}'

def test_active_manifest_rejects_duplicate_json_keys():
    publisher = DeltaPublication(lambda _: [["release", duplicate_manifest(), "receipt"]])
    with pytest.raises(RuntimeError, match="invalid generation"):
        publisher.active_manifest()

def test_rollback_rejects_duplicate_or_incomplete_generation_map(monkeypatch):
    published = '{"status":"published","scenario":"baseline"}'
    stamp = "2026-12-10T00:00:00Z"
    publisher = DeltaPublication(lambda _: [["old", duplicate_manifest(), "a" * 32, "old", published, stamp]])
    monkeypatch.setattr(publisher, "active_manifest", lambda: ("current", {}))
    monkeypatch.setattr(publisher, "start_attempt", lambda *args: pytest.fail("attempt started"))
    with pytest.raises(RuntimeError, match="invalid generation"):
        publisher.rollback("old")
    publisher.run_sql = lambda _: [["old", json.dumps({"generations": {}}), "a" * 32, "old", published, stamp]]
    with pytest.raises(RuntimeError, match="invalid generation"):
        publisher.rollback("old")

def test_generation_requires_complete_row():
    for row in (["adr"], ["adr", None, "1", "{}", "{}"]):
        with pytest.raises(RuntimeError, match="Malformed immutable"):
            DeltaPublication(lambda _: [row]).generation("fixture")

def test_stale_receipts_are_prevalidated_before_mutation(monkeypatch):
    publisher = DeltaPublication(lambda _: [["one", "old", '{"status":"started"}'],
                                            ["one", "old", '{"status":"started"}']])
    monkeypatch.setattr(publisher, "active_manifest", lambda: ("current", {}))
    monkeypatch.setattr(publisher, "finish_attempt", lambda *args: pytest.fail("receipt changed"))
    with pytest.raises(RuntimeError, match="duplicate stale"):
        publisher.abandon_stale_attempts()

def test_age_preview_requires_retained_snapshot_and_valid_age(monkeypatch):
    calls = []
    publisher = DeltaPublication(lambda sql: calls.append(sql) or [[0, "a"*64]])
    monkeypatch.setattr(publisher, "active_manifest", lambda: ("current", {}))
    assert publisher.unreferenced_generations(minimum_age_hours=48) == ["a"*64]
    assert "TIMESTAMP AS OF current_timestamp() - INTERVAL 48 HOURS" in calls[0]
    assert "LEFT ANTI JOIN referenced" in calls[0]
    assert "status') NOT IN" in calls[0]
    assert "generation.gold_rows = old.gold_rows" in calls[0]
    for age in (True, 23, 169, "48"):
        with pytest.raises(ValueError, match="preview age"):
            publisher.unreferenced_generations(minimum_age_hours=age)
    assert len(calls) == 1

def test_age_preview_blocks_unfinished_receipts_and_malformed_candidates(monkeypatch):
    publisher = DeltaPublication(lambda _: [[1, None]])
    monkeypatch.setattr(publisher, "active_manifest", lambda: ("current", {}))
    with pytest.raises(RuntimeError, match="invalid manifest history"):
        publisher.unreferenced_generations(minimum_age_hours=48)
    publisher.run_sql = lambda _: [[0, "not-an-id"]]
    with pytest.raises(RuntimeError, match="Malformed age-qualified"):
        publisher.unreferenced_generations(minimum_age_hours=48)

def test_age_preview_does_not_fallback_when_history_expired(monkeypatch):
    def expired(_):
        raise RuntimeError("history expired")
    publisher = DeltaPublication(expired)
    monkeypatch.setattr(publisher, "active_manifest", lambda: ("current", {}))
    with pytest.raises(RuntimeError, match="history expired"):
        publisher.unreferenced_generations(minimum_age_hours=48)
