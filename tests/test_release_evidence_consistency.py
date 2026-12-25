"""Regressions for release, repin and benchmark evidence using generated inputs."""
from copy import deepcopy
import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from synthetic import dashboard_pin as pin
from synthetic.delta_publication import manifest_payload
from synthetic.publication import change_summary, fixture, typed_changes
from synthetic.readback_benchmark import signature


def release():
    changes = change_summary(fixture("baseline")["adr"], fixture("label-change")["adr"])
    return {"generations": {name: str(i) * 64 for i, name in enumerate(("adr", "chemical", "narrative"))},
            "changes": changes, "change_details": typed_changes(changes)}


def test_retained_change_details_must_agree_with_recorded_changes():
    manifest = release()
    assert manifest_payload(json.dumps(manifest))["change_details"] == manifest["change_details"]
    manifest["change_details"].pop()
    with pytest.raises(RuntimeError, match="change evidence"):
        manifest_payload(json.dumps(manifest))


@pytest.mark.parametrize("damage", ["duplicate", "contradiction", "unknown_field", "unchanged", "duplicate_value"])
def test_damaged_details_without_original_summary(damage):
    manifest = release()
    del manifest["changes"]
    details = manifest["change_details"]
    revised = next(row for row in details if row["kind"] == "revised")
    if damage == "duplicate":
        details.append(deepcopy(revised))
    elif damage == "contradiction":
        details.append(dict(revised, kind="removed", field=None, before=[], after=[]))
    elif damage == "unknown_field":
        revised["field"] = "unknown"
    elif damage == "unchanged":
        revised["after"] = revised["before"]
    else:
        revised["after"] *= 2
    with pytest.raises(RuntimeError, match="change evidence"):
        manifest_payload(json.dumps(manifest))


def success():
    return {"statement_id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
            "status": {"state": "SUCCEEDED"},
            "manifest": {"truncated": False, "total_row_count": 1, "total_chunk_count": 1},
            "result": {"data_array": [["1", "1", "1", "1"]]}}


@pytest.mark.parametrize("metadata", [
    {"chunks": []},
    {"chunks": [dict(chunk_index=0, row_count=2, row_offset=0)]},
    {"schema": dict(column_count=3, columns=[{}] * 3)},
    {"schema": dict(column_count=4, columns=[{"position": 0}] * 4)},
])
def test_contradictory_inline_metadata_blocks_repin(monkeypatch, metadata):
    response = success()
    response["manifest"].update(metadata)
    monkeypatch.setattr(pin, "cli_api", Mock(return_value=response))
    with pytest.raises(RuntimeError):
        pin.verify_published_release("warehouse", "a" * 32)


def test_cli_cannot_silently_overwrite_failed_status(monkeypatch):
    output = '{"status":{"state":"FAILED"},' + json.dumps(success())[1:]
    monkeypatch.setattr(pin.subprocess, "run", Mock(return_value=SimpleNamespace(stdout=output)))
    with pytest.raises(RuntimeError):
        pin.verify_published_release("warehouse", "a" * 32)


def test_late_success_does_not_authorize_repin(monkeypatch):
    pending = dict(success(), status={"state": "PENDING"})
    clock = [0]

    def respond(method, *_):
        if method == "get":
            clock[0] = 121
            return success()
        return pending

    monkeypatch.setattr(pin.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(pin.time, "sleep", lambda _: None)
    monkeypatch.setattr(pin, "cli_api", respond)
    with pytest.raises(RuntimeError, match="Timed out"):
        pin.verify_published_release("warehouse", "a" * 32)


def test_formatted_dashboard_must_stay_within_read_limit(tmp_path, monkeypatch):
    target = tmp_path / "dashboard.json"
    data = json.loads(pin.DASHBOARD.read_text())
    data["extra"] = [0] * 5000
    original = json.dumps(data, separators=(",", ":")).encode()
    target.write_bytes(original)
    monkeypatch.setattr(pin, "DASHBOARD_BYTES", len(original))
    verify = Mock()
    monkeypatch.setattr(pin, "verify_published_release", verify)
    with pytest.raises(ValueError, match="too large"):
        pin.pin_dashboard(target, "warehouse", "b" * 32)
    assert target.read_bytes() == original
    verify.assert_not_called()


@pytest.mark.parametrize("value", [2**63, -(2**63)-1])
def test_signature_sum_must_be_possible_for_row_count(value):
    with pytest.raises(RuntimeError, match="signature"):
        signature([[1, value, 0]])
    assert signature([[2, value, 0]]) == (2, value, 0)


@pytest.mark.parametrize("damage", ["wrong_source_history", "changed_during_read"])
def test_publication_rechecks_the_baseline_before_reporting_changes(monkeypatch, damage):
    from synthetic.delta_publication import DeltaPublication
    from synthetic.publication import VERSIONS, build_marts, encode, fingerprint, normalize

    publisher = DeltaPublication(Mock())
    generations = {}

    def stage(source, rows):
        silver = normalize(source, rows)
        candidate = dict(source=source, fingerprint=fingerprint(rows), transform_version=VERSIONS[source],
                         silver_rows=encode(silver), gold_rows=encode(build_marts(source, silver)))
        identifier = fingerprint([candidate])
        generations[identifier] = candidate
        return identifier

    baseline = fixture("baseline")
    prior = {
        "scenario": "baseline", "change_details": [],
        "generations": {k: stage(k, v) for k, v in baseline.items()},
        "contracts": {k: [fingerprint(v), VERSIONS[k]] for k, v in baseline.items()},
    }
    if damage == "wrong_source_history":
        prior["generations"]["adr"] = stage("adr", fixture("duplicate-change")["adr"])
    second = dict(prior, scenario="label-change")
    monkeypatch.setattr(publisher, "active_manifest", Mock(side_effect=[("a" * 32, prior), ("a" * 32, second)]))
    monkeypatch.setattr(publisher, "stage", stage)
    monkeypatch.setattr(publisher, "generation", generations.__getitem__)
    finish = Mock(return_value=1)
    commit = Mock()
    monkeypatch.setattr(publisher, "finish_attempt", finish)
    monkeypatch.setattr(publisher, "commit_publication", commit)
    with pytest.raises(RuntimeError, match="baseline|unsupported contract"):
        publisher.publish("label-change" if damage == "wrong_source_history" else "baseline")
    assert finish.call_args.args[1] == "failed"
    commit.assert_not_called()
