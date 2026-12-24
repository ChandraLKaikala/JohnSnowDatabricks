"""Generated-only before/after traceability and failure-suite safety contracts."""
from contextlib import closing
import json
from pathlib import Path
from unittest.mock import Mock

import pytest

from synthetic import native_acceptance, publication
from synthetic.delta_publication import DeltaPublication, SCHEMA_NAME


def test_new_scenarios_reconcile_and_rerun_without_rebuilding(tmp_path):
    for scenario in ("duplicate-change", "quality-change", "schema-change"):
        with closing(publication.connect(tmp_path / f"{scenario}.sqlite")) as db:
            publication.publish(db, publication.fixture("baseline"))
            result = publication.publish(db, publication.fixture(scenario))
            manifest = publication.active_manifest(db)
            changes = json.loads(manifest["changes"])
            checks = json.loads(manifest["checks"])
            assert set(changes["source_change_details"]) == set(publication.MARTS)
            assert len(publication.published_gold(db)) == 7
            for source, counts in checks.items():
                assert counts["source_rows"] == counts["current_rows"] + counts["quarantined_rows"]
                delta = changes["source_changes"][source]
                assert delta["before_rows"] + delta["added_rows"] - delta["removed_rows"] == delta["after_rows"]
            repeated = publication.publish(db, publication.fixture(scenario))
            assert repeated == {"manifest": result["manifest"], "recomputed": [], "published": False}
            if scenario == "quality-change":
                assert checks["adr"]["quarantined_rows"] == 2
                assert checks["adr"]["missing_terminology_rows"] == 1
            if scenario == "duplicate-change":
                assert all(delta["added_rows"] == 1 and delta["removed_rows"] == 0
                           for delta in changes["source_changes"].values())
            if scenario == "schema-change":
                assert changes["schema_drift"]["chemical"]["added"] == ["fixture_revision"]


def test_field_trace_distinguishes_missing_null_types_and_multiplicity():
    row = publication.fixture("baseline")["chemical"][0]
    after = [{**row, "optional": None}, {**row, "verified": False, "optional": None}]
    detail = publication.record_change_details("chemical", [row], after)
    optional = next(entry for entry in detail if entry.get("field") == "optional")
    assert optional["before"] == [{"present": False, "value": None, "count": 1}]
    assert optional["after"] == [{"present": True, "value": None, "count": 2}]
    verified = next(entry for entry in detail if entry.get("field") == "verified")
    assert any(value["value"] is False for value in verified["after"])
    assert sum(entry["count"] for entry in detail if entry["kind"] == "row_added") == 2
    assert sum(entry["count"] for entry in detail if entry["kind"] == "row_removed") == 1


def test_correlated_field_swap_records_exact_combinations():
    row = publication.fixture("baseline")["chemical"][0]
    old = [row, {**row, "annotated": "Possible", "verified": "Possible"}]
    new = [{**row, "verified": "Possible"}, {**row, "annotated": "Possible"}]
    detail = publication.record_change_details("chemical", old, new)
    combined = [entry for entry in detail if entry["kind"] == "combination_changed"]
    assert len(combined) == 1
    assert combined[0]["before"] != combined[0]["after"]
    assert not any(entry["kind"] == "field_changed" for entry in detail)


def test_unidentified_narrative_is_not_paired_as_a_revision():
    before = publication.fixture("baseline")["narrative"]
    after = [{**before[0], "description": "Generated revision"}]
    detail = publication.record_change_details("narrative", before, after)
    assert {entry["kind"] for entry in detail} == {"row_added", "row_removed"}
    assert all(entry["identity"] is None for entry in detail)


def test_report_exposes_all_source_detail_and_escapes_generated_values(tmp_path):
    with closing(publication.connect(tmp_path / "report.sqlite")) as db:
        publication.publish(db, publication.fixture("all-source-baseline"))
        changed = publication.fixture("all-source-change")
        changed["chemical"][0]["verified"] = "<script>generated</script>"
        publication.publish(db, changed)
        rendered = publication.render_dashboard(db)
        assert "Exact generated source changes" in rendered
        assert "fixture-annotation-1" in rendered
        assert "&lt;script&gt;generated&lt;/script&gt;" in rendered
        assert "<script>generated</script>" not in rendered


@pytest.mark.parametrize("schema", [
    "workspace.drugsafety360_gold", "john_snow_labs_adverse_drug_and_product_reaction.source",
    "workspace.drugsafety360_synthetic_acceptance_", "workspace.drugsafety360_synthetic; DROP SCHEMA workspace",
    "workspace.drugsafety360_synthetic\n", None,
])
def test_native_publisher_rejects_non_synthetic_namespace_before_sql(schema):
    sql = Mock()
    with pytest.raises(ValueError, match="synthetic schema"):
        DeltaPublication(sql, schema_name=schema)
    sql.assert_not_called()


def test_native_isolation_applies_to_generation_and_pointer_mutations():
    schema = SCHEMA_NAME + "_acceptance_" + "ab" * 16
    sql = Mock(return_value=[[3]])
    publisher = DeltaPublication(sql, schema_name=schema)
    publisher.stage("adr", publication.fixture("baseline")["adr"])
    publisher.activate("attempt", "previous", "next", {}, {})
    assert f"MERGE INTO {schema}.source_generations" in sql.call_args_list[0].args[0]
    assert f"MERGE INTO {schema}.publication_state" in sql.call_args_list[1].args[0]
    assert f"{SCHEMA_NAME}.publication_state" not in sql.call_args_list[1].args[0]


@pytest.mark.parametrize("commit,reference", [("main", "run"), ("a" * 39, "run"), ("A" * 40, "run"),
                                               ("a" * 40, ""), ("a" * 40, None)])
def test_native_acceptance_rejects_missing_identity_before_any_sql(commit, reference):
    sql = Mock()
    with pytest.raises(ValueError):
        native_acceptance.run_native_acceptance(sql, commit_sha=commit, runtime_reference=reference)
    sql.assert_not_called()


def test_native_acceptance_failure_retains_exact_partial_evidence():
    sql = Mock(side_effect=PermissionError("Generated acceptance namespace denied"))
    with pytest.raises(native_acceptance.NativeAcceptanceFailure) as failure:
        native_acceptance.run_native_acceptance(sql, commit_sha="a" * 40, runtime_reference="test-only")
    report = failure.value.report
    assert report["status"] == "failed"
    assert report["commit_sha"] == "a" * 40
    assert report["provider_data_used"] is False
    assert len(report["schemas"]) == 1
    assert report["cases"][0]["status"] == "failed"
    assert report["cases"][0]["error_type"] == "PermissionError"
    assert all(len(value) == 64 for value in report["module_sha256"].values())
    assert sql.call_count == 1


@pytest.mark.parametrize("module,error_type,retained_names", [
    (native_acceptance.delta_publication, PermissionError, set()),
    (native_acceptance.publication, FileNotFoundError, {"delta_publication.py"}),
])
def test_native_acceptance_digest_read_failure_retains_report_before_sql(monkeypatch, module, error_type, retained_names):
    original_read = Path.read_bytes
    failed_path = Path(module.__file__)
    cause = error_type("Generated source-file read failure")

    def read_bytes(path):
        if path == failed_path:
            raise cause
        return original_read(path)

    monkeypatch.setattr(Path, "read_bytes", read_bytes)
    sql = Mock()
    with pytest.raises(native_acceptance.NativeAcceptanceFailure) as failure:
        native_acceptance.run_native_acceptance(sql, commit_sha="b" * 40, runtime_reference="generated-only")
    report = failure.value.report
    assert report["status"] == "failed"
    assert report["commit_sha"] == "b" * 40
    assert report["runtime_reference"] == "generated-only"
    assert report["schemas"] == []
    assert report["provider_data_used"] is False
    assert set(report["module_sha256"]) == retained_names
    assert all(len(value) == 64 for value in report["module_sha256"].values())
    assert len(report["cases"]) == 1
    assert report["cases"][0]["name"] == "clean_install_and_initial_publication"
    assert report["cases"][0]["status"] == "failed"
    assert report["cases"][0]["error_type"] == error_type.__name__
    assert report["finished_at_utc"] and report["observed_at"]
    assert failure.value.__cause__ is cause
    assert "Generated source-file read failure" not in json.dumps(report)
    sql.assert_not_called()


@pytest.mark.parametrize("reference", ["line\nbreak", "x" * 2049, "trailing\x7f"],
                         ids=["newline", "too-long", "del-character"])
def test_direct_native_harness_rejects_invalid_runtime_reference_before_sql(reference):
    sql = Mock()
    with pytest.raises(ValueError, match="runtime reference"):
        native_acceptance.run_native_acceptance(sql, commit_sha="a" * 40, runtime_reference=reference)
    sql.assert_not_called()


@pytest.mark.parametrize("rows, minimum", [
    ([], 0), ([[]], 0), ([[0], [1]], 0), ([[-1]], 0), ([[0]], 1),
    ([[True]], 1), ([[2**63]], 0), ([["1"]], 0),
])
def test_native_acceptance_count_evidence_rejects_invalid_delta_results(rows, minimum):
    with pytest.raises(AssertionError, match="Invalid SQL evidence"):
        native_acceptance._bigint_evidence(rows, minimum, "Invalid SQL evidence")
