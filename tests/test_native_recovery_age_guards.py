"""Offline native Delta recovery and age-evidence guards."""
import json
from copy import deepcopy
import pytest
from synthetic.delta_publication import DeltaPublication
from synthetic.publication import VERSIONS, SCENARIOS, fixture, normalize, change_summary, typed_changes

IDS = {source: str(i + 1) * 64 for i, source in enumerate(VERSIONS)}

def active_row(payload):
    return [["slot", None, "a" * 32, "a" * 32, payload, "b" * 32, '{"status":"published","scenario":"baseline"}']]


def duplicate_manifest():
    key = next(iter(IDS))
    return '{"generations":' + json.dumps(IDS)[:-1] + ',' + json.dumps(key) + ':"' + 'a'*64 + '"}}'

def test_active_manifest_rejects_duplicate_json_keys():
    publisher = DeltaPublication(lambda _: active_row(duplicate_manifest()))
    with pytest.raises(RuntimeError, match="invalid generation"):
        publisher.active_manifest()

def test_rollback_rejects_duplicate_or_incomplete_generation_map(monkeypatch):
    published = '{"status":"published","scenario":"baseline"}'
    stamp = "2026-12-10T00:00:00Z"
    target = "c" * 32
    publisher = DeltaPublication(lambda _: [[target, duplicate_manifest(), "a" * 32, target, published, stamp]])
    monkeypatch.setattr(publisher, "active_manifest", lambda: ("current", {}))
    monkeypatch.setattr(publisher, "start_attempt", lambda *args: pytest.fail("attempt started"))
    with pytest.raises(RuntimeError, match="invalid generation"):
        publisher.rollback(target)
    publisher.run_sql = lambda _: [[target, json.dumps({"generations": {}}), "a" * 32, target, published, stamp]]
    with pytest.raises(RuntimeError, match="invalid generation"):
        publisher.rollback(target)

def test_generation_requires_complete_row():
    for row in (["adr"], ["adr", None, "1", "{}", "{}"]):
        with pytest.raises(RuntimeError, match="Malformed immutable"):
            DeltaPublication(lambda _: [row]).generation("fixture")

def test_stale_receipts_are_prevalidated_before_mutation(monkeypatch):
    publisher = DeltaPublication(lambda _: [["a" * 32, "b" * 32, '{"status":"started"}'],
                                            ["a" * 32, "b" * 32, '{"status":"started"}']])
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


@pytest.mark.parametrize("damage", ["non_object", "missing_field", "unknown_kind", "boolean_count",
                                   "zero_count", "negative_count", "overflow_count", "wrong_field",
                                   "added_observations", "null_product"])
def test_malformed_typed_change_details_block_publication_before_writes(damage):
    details = typed_changes(change_summary(fixture("baseline")["adr"], fixture("label-change")["adr"]))
    revised = next(row for row in details if row["kind"] == "revised")
    if damage == "non_object": details = ["invalid"]
    elif damage == "missing_field": details[0].pop("reaction")
    elif damage == "unknown_kind": details[0]["kind"] = "invented"
    elif damage == "boolean_count": revised["after"][0]["count"] = False
    elif damage == "zero_count": revised["after"][0]["count"] = 0
    elif damage == "negative_count": revised["after"][0]["count"] = -1
    elif damage == "overflow_count": revised["after"][0]["count"] = 2**63
    elif damage == "wrong_field": revised["field"] = None
    elif damage == "added_observations": details[0]["after"] = deepcopy(revised["after"])
    elif damage == "null_product": details[0]["product"] = None
    manifest = json.dumps({"generations": IDS, "change_details": details})
    calls = []
    def read_only(statement):
        calls.append(statement)
        assert statement.strip().startswith("SELECT "), "Malformed manifest attempted a write"
        return active_row(manifest)
    with pytest.raises(RuntimeError, match="typed change evidence"):
        DeltaPublication(read_only).publish("label-change")
    assert len(calls) == 1


def test_typed_change_validation_preserves_generated_and_legacy_manifests():
    baseline = normalize("adr", fixture("baseline")["adr"])["current"]
    examples = [{"generations": IDS}, {"generations": IDS, "change_details": None},
                {"generations": IDS, "change_details": []}]
    for scenario in SCENARIOS:
        current = normalize("adr", fixture(scenario)["adr"])["current"]
        details = typed_changes(change_summary(baseline, current))
        examples.append({"generations": IDS, "change_details": details})
    for manifest in examples:
        manifest["scenario"] = "baseline"
        publisher = DeltaPublication(lambda _, value=json.dumps(manifest): active_row(value))
        assert publisher.active_manifest() == ("a" * 32, manifest)


@pytest.mark.parametrize("number", ["1e999", "-1e999"])
def test_exponent_overflow_in_retained_manifest_blocks_before_writes(number):
    payload = json.dumps({"generations": IDS, "diagnostic": {"value": "OVERFLOW-PROBE"}}).replace(
        '"OVERFLOW-PROBE"', number)
    calls = []

    def read_only(statement):
        calls.append(statement)
        assert statement.strip().startswith("SELECT "), "Invalid retained evidence attempted a write"
        return active_row(payload)

    with pytest.raises(RuntimeError, match="invalid generation references"):
        DeltaPublication(read_only).publish("baseline")
    assert len(calls) == 1


@pytest.mark.parametrize("number", ["1e308", "-1e308"])
def test_retained_manifest_preserves_finite_numeric_metadata(number):
    payload = json.dumps({"scenario": "baseline", "generations": IDS, "diagnostic": {"value": "FINITE-PROBE"}}).replace(
        '"FINITE-PROBE"', number)
    publisher = DeltaPublication(lambda _: active_row(payload))
    _, manifest = publisher.active_manifest()
    assert manifest["diagnostic"]["value"] == float(number)


@pytest.mark.parametrize("rows", [
    [[False, "a" * 64]], [[0.5, "a" * 64]], [[0, "invalid"]],
    [[0, "a" * 64], [0, "a" * 64]], [[0, None], [0, "a" * 64]],
    [[0, "a" * 64], [0, "b" * 64]],
])
def test_unqualified_inventory_rejects_invalid_shape_and_id(monkeypatch, rows):
    publisher = DeltaPublication(lambda _: rows)
    monkeypatch.setattr(publisher, "active_manifest", lambda: ("current", {}))
    with pytest.raises(RuntimeError):
        publisher.unreferenced_generations(limit=1)


def test_stale_cleanup_rejects_malformed_attempt_and_manifest_ids(monkeypatch):
    publisher = DeltaPublication(lambda _: [["malformed", "also malformed", '{"status":"started"}']])
    monkeypatch.setattr(publisher, "active_manifest", lambda: ("current", {}))
    monkeypatch.setattr(publisher, "finish_attempt", lambda *a: pytest.fail("malformed receipt reached update"))
    with pytest.raises(RuntimeError, match="Malformed"):
        publisher.abandon_stale_attempts()
