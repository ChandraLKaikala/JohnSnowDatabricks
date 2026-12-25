"""Offline receipt and measurement checks using only generated data."""
import copy
import json
from unittest.mock import Mock

import pytest

from synthetic import benchmark, dashboard_pin as pin, publication, readback_benchmark as reads


def receipt():
    fields = ("manifest_count", "published_receipts", "complete_manifests", "timestamped_receipts")
    columns = [dict(name=name, type_name="LONG", type_text="bigint", position=i)
               for i, name in enumerate(fields)]
    return {
        "statement_id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
        "status": {"state": "SUCCEEDED"},
        "manifest": {
            "truncated": False, "total_row_count": 1, "total_chunk_count": 1, "total_byte_count": 18,
            "chunks": [dict(chunk_index=0, row_offset=0, row_count=1, byte_count=18)],
            "schema": dict(column_count=4, columns=columns),
        },
        "result": {"data_array": [["1", "1", "1", "1"]]},
    }


@pytest.mark.parametrize("damage", ["error", "names", "type_name", "type_text", "bytes", "negative", "boolean"])
def test_conflicting_receipt_cannot_replace_dashboard(tmp_path, monkeypatch, damage):
    response = receipt()
    manifest = response["manifest"]
    columns = manifest["schema"]["columns"]
    if damage == "error":
        response["status"]["error"] = {"message": "warehouse failure"}
    elif damage == "names":
        columns[-1]["name"] = columns[0]["name"]
    elif damage in ("type_name", "type_text"):
        columns[0][damage] = "STRING"
    elif damage == "bytes":
        manifest["chunks"][0]["byte_count"] = 15
    else:
        manifest["total_byte_count"] = -1 if damage == "negative" else True
        manifest["chunks"][0]["byte_count"] = manifest["total_byte_count"]
    fake = Mock(return_value=response)
    monkeypatch.setattr(pin, "cli_api", fake)
    target = tmp_path / "reviewed.json"
    original = pin.DASHBOARD.read_bytes()
    target.write_bytes(original)
    with pytest.raises(RuntimeError):
        pin.pin_dashboard(target, "fixture", "a" * 32)
    assert target.read_bytes() == original
    fake.return_value = receipt()
    pin.pin_dashboard(target, "fixture", "b" * 32)
    assert target.read_text().count("manifest.id = '" + "b" * 32 + "'") == 3


def test_competing_sql_body_is_not_a_reviewed_dashboard():
    data = json.loads(pin.DASHBOARD.read_text())
    data["datasets"][-1]["query"] = "SELECT 42"
    original = copy.deepcopy(data)
    with pytest.raises(ValueError):
        pin.pin_definition(data, "b" * 32)
    assert data == original


@pytest.mark.parametrize("row", [bytearray([1, 2, 3]), memoryview(b"\x01\x02\x03"), range(1, 4)])
def test_binary_and_synthetic_ranges_are_not_signature_records(row):
    with pytest.raises(RuntimeError, match="signature"):
        reads.signature([row])


def test_duplicate_executive_rows_are_not_valid_timing_evidence():
    run = Mock(return_value=[(2, 2, 2)])
    with pytest.raises(RuntimeError, match="executive"):
        reads.benchmark_readback(run, "a" * 32, runtime_reference="spark:fixture", repeats=2)
    run.assert_called_once()


@pytest.mark.parametrize("module", [reads, benchmark])
@pytest.mark.parametrize("end", [0, float("inf"), float("nan")])
def test_invalid_elapsed_times_cannot_enter_measurements(monkeypatch, module, end):
    monkeypatch.setattr(module, "perf_counter", Mock(side_effect=[1, end] * 14))
    with pytest.raises(RuntimeError, match="timing"):
        if module is reads:
            module.benchmark_readback(Mock(return_value=[(1, 2, 3)]), "a" * 32,
                                      runtime_reference="spark:fixture", repeats=2)
        else:
            module.benchmark(1)


@pytest.mark.parametrize("damage", ["id", "unreported_rebuild", "wrong_input"])
def test_local_measurements_require_the_actual_release_and_workload(monkeypatch, damage):
    def substitute(db, rows):
        changed = rows["adr"][0]["frequency"] == "Rare"
        if damage == "wrong_input":
            rows = {name: source * 2 for name, source in rows.items()}
        versions = dict(publication.VERSIONS)
        if damage == "unreported_rebuild" and changed:
            versions["chemical"] = "2"
        result = publication.publish(db, rows, versions)
        if damage == "id":
            result["manifest"] = ("a" if changed else "b") * 32
        if damage == "unreported_rebuild" and changed and result["published"]:
            result["recomputed"] = ["adr"]
        return result

    monkeypatch.setattr(benchmark, "publish", substitute)
    with pytest.raises(RuntimeError, match="phase contract"):
        benchmark.benchmark(1)
