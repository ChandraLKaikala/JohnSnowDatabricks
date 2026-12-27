"""Generated source/runtime/report evidence checks; no native Delta acceptance."""

from copy import deepcopy
import builtins
import json
import os
from pathlib import Path
import py_compile
import subprocess
import sys
from types import ModuleType, SimpleNamespace
from unittest.mock import Mock

import pytest

from synthetic import native_evidence as evidence


@pytest.fixture
def checkout(tmp_path):
    root = tmp_path / "checkout"
    root.mkdir()
    original = Path(evidence.__file__).resolve().parents[1]
    for name in evidence.SOURCE_FILES:
        target = root / name
        target.parent.mkdir(exist_ok=True)
        target.write_bytes((original / name).read_bytes())
    subprocess.run(["git", "init", "-q"], cwd=root, check=True)
    subprocess.run(["git", "add", "."], cwd=root, check=True)
    subprocess.run(["git", "-c", "user.name=Generated Test", "-c", "user.email=generated@example.invalid",
                    "commit", "-qm", "Generated evidence checkout"], cwd=root, check=True)
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()
    return root, evidence.prepare_manifest(root, commit)


@pytest.fixture
def isolated_modules(checkout, monkeypatch):
    """Keep the actual package/module registry intact outside each local test."""
    root, manifest = checkout
    names = ("synthetic", *evidence.IMPORT_ORDER)
    missing = object()
    saved = {name: sys.modules.get(name, missing) for name in names}
    package = ModuleType("synthetic")
    package.__file__ = str(root / "synthetic/__init__.py")
    package.__path__ = [str(root / "synthetic")]
    sys.modules["synthetic"] = package
    for name in evidence.IMPORT_ORDER:
        sys.modules.pop(name, None)
    monkeypatch.setattr(evidence, "_ROOT", root)
    try:
        yield root, manifest, package
    finally:
        for name, value in saved.items():
            if value is missing:
                sys.modules.pop(name, None)
            else:
                sys.modules[name] = value


def test_native_driver_collection_rejects_oversized_results():
    from unittest.mock import Mock

    frame = Mock()
    frame.take.return_value = list(range(101))
    with pytest.raises(ValueError, match="row limit"):
        evidence.bounded_sql_rows(frame)
    frame.take.assert_called_once_with(101)
    frame.collect.assert_not_called()


def runtime_row():
    return json.dumps({"dbr_version": "17.3", "dbsql_version": None,
                       "u_build_hash": "generated-u", "r_build_hash": "generated-r"})


class DeniedSpark:
    """Only generated version rows; every table statement is denied locally."""
    version = "3.5.8"

    def __init__(self, runtime=None):
        self.statements = []
        self.runtime = runtime_row() if runtime is None else runtime

    def sql(self, statement):
        self.statements.append(statement)
        if statement == evidence.RUNTIME_SQL:
            return SimpleNamespace(take=lambda limit: [[self.runtime]])
        raise PermissionError("Generated diagnostic must not enter JSON evidence")


def run(spark, manifest, destination, **kwargs):
    return evidence.run_reviewed_acceptance(
        spark, manifest, expected_manifest_sha256=manifest["manifest_sha256"],
        runtime_reference="generated-test-only", execute=True,
        approval_reference="GENERATED-TEST-NOT-NATIVE-AUTHORIZATION", evidence_directory=destination, **kwargs)


def complete_fixture(manifest):
    """Structural report fixture, never a claim that the nine SQL cases ran."""
    schemas = [f"workspace.drugsafety360_synthetic_acceptance_{n:032x}" for n in (1, 2, 3)]
    tables = {}
    for schema in schemas:
        for suffix in evidence.TABLE_NAMES:
            tables[f"{schema}.{suffix}"] = {
                "status": "recorded", "table_id": f"00000000-0000-0000-0000-{len(tables) + 1:012x}",
                "format": "delta", "version": 5, "min_reader_version": 1, "min_writer_version": 2}
    cases = [{"name": name, "status": "passed", "evidence": {}} for name in evidence.CASE_NAMES]
    baseline, changed, recovered, winner, rollback = (character * 32 for character in "abcde")
    values = [
        {"manifest_id": baseline, "marts_validated": 7},
        {"preserved_manifest_id": baseline, "staged_generation_count": 4},
        {"manifest_id": changed, "generation_count": 4},
        {"recovered_manifest_id": recovered},
        {"winning_manifest_id": winner, "interleaving": "second writer commits before first activation"},
        {"manifest_id": rollback, "rollback_target": baseline, "marts_validated": 7},
        {"schema": schemas[1], "result": "duplicate pointer rejected"},
        {"schema": schemas[2], "preserved_manifest_id": "f" * 32,
         "result": "corrupt generation rejected; namespace retained for inspection"},
        {"manifest_id": rollback, "delta_versions": {f"{schemas[0]}.{suffix}": 5 for suffix in evidence.TABLE_NAMES}},
    ]
    start, finish = "2020-01-01T00:00:00+00:00", "2020-01-01T00:01:00+00:00"
    for case, value in zip(cases, values):
        case.update(evidence=value, started_at_utc=start, finished_at_utc=start)
    imports = [{"module": name, "source_path": name.replace(".", "/") + ".py",
                "sha256": manifest["files"][name.replace(".", "/") + ".py"]["sha256"],
                "method": "fresh_compile_of_verified_source_bytes"} for name in evidence.IMPORT_ORDER]
    return {"format_version": 1, "repository": evidence.REPOSITORY, "run_id": "a" * 32,
            "status": "passed", "stage": "complete", "provider_data_used": False,
            "started_at_utc": start, "finished_at_utc": finish,
            "native_execution_requested": True, "approval_reference": "GENERATED-STRUCTURE-ONLY",
            "runtime_reference": "generated-test-only", "sql_calls": 13,
            "runtime_reference_method": "operator_supplied_verify_against_run_record",
            "scope": {"new_schemas": 3, "tables_per_schema": list(evidence.TABLE_NAMES),
                      "cases": list(evidence.CASE_NAMES), "schema_pattern": evidence._SCHEMA.pattern,
                      "deliberately_corrupted_schemas": 2,
                      "mutation_types": ["CREATE SCHEMA", "CREATE TABLE", "MERGE", "INSERT", "UPDATE"],
                      "cleanup": False, "provider_processing": False},
            "commit_sha": manifest["commit_sha"], "git_tree": manifest["git_tree"],
            "manifest_sha256": manifest["manifest_sha256"], "source_files": deepcopy(manifest["files"]),
            "imports": imports, "delta_tables": tables,
            "runtime": {"python_version": "3.12.16", "python_implementation": "CPython", "spark_version": "3.5.8",
                        "databricks": json.loads(runtime_row()),
                        "method": "Python runtime, SparkSession.version and current_version SQL"},
            "harness_report": {"status": "passed", "commit_sha": manifest["commit_sha"],
                               "schema_version": 1, "repository": evidence.REPOSITORY,
                               "suite": "drugsafety360-native-synthetic-publication-v1",
                               "stage": "native-synthetic-publication",
                               "commit_identity_method": "operator-selected checkout plus module source-file digests",
                               "runtime_reference": "generated-test-only", "provider_data_used": False,
                               "module_sha256": {Path(path).name: manifest["files"][path]["sha256"] for path in (
                                   "synthetic/delta_publication.py", "synthetic/publication.py")},
                               "schemas": schemas, "cases": cases, "started_at_utc": start,
                               "finished_at_utc": start, "observed_at": start}}


def request_fixture(result):
    """Match the real wrapper's reserved request before imports or SQL."""
    request = {**deepcopy(result), "status": "request_only_not_acceptance", "stage": "reserve_evidence",
               "sql_calls": 0, "imports": [], "runtime": {}, "delta_tables": {}, "harness_report": None}
    del request["finished_at_utc"]
    return request


def test_manifest_uses_real_git_blobs_and_default_preflight_is_sql_free(checkout, monkeypatch):
    root, manifest = checkout
    monkeypatch.setattr(evidence, "_ROOT", root)
    spark = Mock()
    report = evidence.run_reviewed_acceptance(spark, manifest, expected_manifest_sha256=manifest["manifest_sha256"])
    assert report["status"] == "preflight_passed_execution_not_requested"
    assert report["sql_calls"] == 0 and report["harness_report"] is None and report["imports"] == []
    assert set(report["source_files"]) == set(evidence.SOURCE_FILES)
    for name, item in manifest["files"].items():
        blob = subprocess.check_output(["git", "show", f"{manifest['commit_sha']}:{name}"], cwd=root)
        assert evidence._sha(blob) == item["sha256"]
    spark.assert_not_called()
    assert spark.mock_calls == []


@pytest.mark.parametrize("problem", ["wrong_commit", "dirty_checkout", "source_changed", "manifest_tampered", "wrong_digest", "symlink", "blob_mismatch"])
def test_manifest_identity_failures_are_closed(checkout, problem):
    root, manifest = checkout
    path = root / "synthetic/publication.py"
    if problem == "wrong_commit":
        with pytest.raises(ValueError, match="HEAD"):
            evidence.prepare_manifest(root, "a" * 40)
        return
    if problem == "dirty_checkout":
        path.write_text(path.read_text() + "\n# generated change\n")
        with pytest.raises(ValueError, match="clean"):
            evidence.prepare_manifest(root, manifest["commit_sha"])
        return
    if problem == "source_changed":
        path.write_text(path.read_text() + "\n# generated change\n")
    if problem == "manifest_tampered":
        manifest["commit_sha"] = "b" * 40
    if problem == "blob_mismatch":
        manifest["files"]["synthetic/publication.py"]["git_blob"] = "0" * 40
        unsigned = {key: value for key, value in manifest.items() if key != "manifest_sha256"}
        manifest["manifest_sha256"] = evidence._sha(evidence._canonical(unsigned))
    if problem == "symlink":
        destination = root / "copy.py"
        path.rename(destination)
        path.symlink_to(destination)
    expected = "f" * 64 if problem == "wrong_digest" else manifest["manifest_sha256"]
    with pytest.raises(ValueError):
        evidence.verify_source_manifest(manifest, expected, root)


def test_verified_import_ignores_a_valid_stale_pyc(isolated_modules):
    root, manifest, package = isolated_modules
    path = root / "synthetic/publication.py"
    original = path.read_bytes()
    stamp = path.stat()
    altered = original.replace(b'product="Example A"', b'product="Example Z"', 1)
    assert altered != original and len(altered) == len(original)
    path.write_bytes(altered)
    os.utime(path, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
    py_compile.compile(str(path), doraise=True)
    path.write_bytes(original)
    os.utime(path, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
    sources = evidence.verify_source_manifest(manifest, manifest["manifest_sha256"], root)
    native, imports = evidence._load_verified_modules(sources)
    assert package.publication.fixture("baseline")["adr"][0]["product"] == "Example A"
    assert native.DeltaPublication is package.delta_publication.DeltaPublication
    assert len(native._expected_gold("baseline")) == 7
    assert [item["module"] for item in imports] == list(evidence.IMPORT_ORDER)


@pytest.mark.parametrize("problem", ["cached_module", "other_package_origin"])
def test_stale_import_or_wrong_origin_prevents_runtime_sql(isolated_modules, tmp_path, problem):
    _, manifest, package = isolated_modules
    if problem == "cached_module":
        sys.modules["synthetic.publication"] = ModuleType("synthetic.publication")
    else:
        package.__file__ = str(tmp_path / "other/synthetic/__init__.py")
    spark = DeniedSpark()
    destination = tmp_path / "evidence"
    with pytest.raises(evidence.NativeEvidenceFailure) as error:
        run(spark, manifest, destination)
    assert error.value.report["stage"] == "fresh_import"
    assert spark.statements == []
    assert evidence.read_json(destination / "result.json")["status"] == "failed"


def test_existing_evidence_directory_is_never_mutated(isolated_modules, tmp_path):
    _, manifest, _ = isolated_modules
    destination = tmp_path / "historical"
    destination.mkdir()
    original = b'{"retained":"generated prior evidence"}\n'
    (destination / "request.json").write_bytes(original)
    spark = DeniedSpark()
    with pytest.raises(evidence.NativeEvidenceFailure):
        run(spark, manifest, destination)
    assert spark.statements == []
    assert (destination / "request.json").read_bytes() == original
    assert not (destination / "result.json").exists()


def test_partial_import_evidence_survives_a_later_compile_failure(isolated_modules, tmp_path, monkeypatch):
    _, manifest, _ = isolated_modules
    compile_source = builtins.compile
    def fail_second_module(source, filename, *args, **kwargs):
        if str(filename).endswith("synthetic/delta_publication.py"):
            raise SyntaxError("Generated diagnostic must not enter JSON evidence")
        return compile_source(source, filename, *args, **kwargs)
    monkeypatch.setattr(builtins, "compile", fail_second_module)
    spark = DeniedSpark()
    destination = tmp_path / "evidence"
    with pytest.raises(evidence.NativeEvidenceFailure) as failure:
        run(spark, manifest, destination)
    report = evidence.read_json(destination / "result.json")
    assert report["stage"] == "fresh_import" and report["status"] == "failed"
    assert [item["module"] for item in report["imports"]] == ["synthetic.publication"]
    assert report["imports"][0]["sha256"] == manifest["files"]["synthetic/publication.py"]["sha256"]
    assert isinstance(failure.value.__cause__, SyntaxError)
    assert "Generated diagnostic" not in json.dumps(report)
    assert spark.statements == [] and report["sql_calls"] == 0


def test_request_write_failure_prevents_imports_and_sql(isolated_modules, tmp_path, monkeypatch):
    _, manifest, _ = isolated_modules
    write = evidence._write_new
    def deny_request(path, report):
        if Path(path).name == "request.json":
            raise PermissionError("Generated request storage denied")
        write(path, report)
    monkeypatch.setattr(evidence, "_write_new", deny_request)
    spark = DeniedSpark()
    destination = tmp_path / "evidence"
    with pytest.raises(evidence.NativeEvidenceFailure) as failure:
        run(spark, manifest, destination)
    report = evidence.read_json(destination / "result.json")
    assert report["status"] == "failed" and report["stage"] == "reserve_evidence"
    assert isinstance(failure.value.__cause__, PermissionError)
    assert not (destination / "request.json").exists()
    assert report["imports"] == [] and report["sql_calls"] == 0 and spark.statements == []


@pytest.mark.parametrize("field,value", [("approval_reference", None), ("approval_reference", ""),
                                          ("approval_reference", "unapproved\ntext"),
                                          ("runtime_reference", None), ("runtime_reference", ""), ("execute", 1)])
def test_execution_requires_explicit_authorization_and_runtime_reference(isolated_modules, tmp_path, field, value):
    _, manifest, _ = isolated_modules
    spark = DeniedSpark()
    destination = tmp_path / "evidence"
    arguments = dict(expected_manifest_sha256=manifest["manifest_sha256"], runtime_reference="generated-test-only",
                     execute=True, approval_reference="GENERATED-TEST-ONLY", evidence_directory=destination)
    arguments[field] = value
    with pytest.raises(evidence.NativeEvidenceFailure) as failure:
        evidence.run_reviewed_acceptance(spark, manifest, **arguments)
    assert spark.statements == [] and not destination.exists()
    assert failure.value.report["approval_reference"] is None
    assert failure.value.report["runtime_reference"] is None
    json.dumps(failure.value.report, allow_nan=False)


@pytest.mark.parametrize("invalid", ["{}", "[]", '{"dbr_version":"17","dbr_version":"18"}'])
def test_malformed_runtime_metadata_cannot_start_publisher(isolated_modules, tmp_path, invalid):
    _, manifest, _ = isolated_modules
    spark = DeniedSpark(runtime=invalid)
    with pytest.raises(evidence.NativeEvidenceFailure) as failure:
        run(spark, manifest, tmp_path / "evidence")
    assert spark.statements == [evidence.RUNTIME_SQL]
    assert failure.value.report["harness_report"] is None
    assert failure.value.report["stage"] == "runtime_metadata"


def test_actual_harness_permission_failure_retains_safe_report_and_delta_failures(isolated_modules, tmp_path):
    _, manifest, _ = isolated_modules
    spark = DeniedSpark()
    destination = tmp_path / "evidence"
    with pytest.raises(evidence.NativeEvidenceFailure) as failure:
        run(spark, manifest, destination)
    report = evidence.read_json(destination / "result.json")
    assert report["status"] == "failed" and report["harness_report"]["status"] == "failed"
    assert report["harness_report"]["cases"][0]["name"] == evidence.CASE_NAMES[0]
    assert report["harness_report"]["cases"][0]["error_type"] == "PermissionError"
    assert len(report["delta_tables"]) == 2
    assert all(item["status"] == "unavailable" for item in report["delta_tables"].values())
    assert "Generated diagnostic" not in json.dumps(report)
    assert type(failure.value.__cause__).__name__ == "NativeAcceptanceFailure"
    assert spark.statements[0] == evidence.RUNTIME_SQL
    assert spark.statements[1].startswith("CREATE SCHEMA IF NOT EXISTS workspace.drugsafety360_synthetic_acceptance_")
    assert all(statement.startswith("DESCRIBE DETAIL workspace.drugsafety360_synthetic_acceptance_")
               for statement in spark.statements[2:])


def test_result_write_failure_preserves_original_cause_and_in_memory_report(isolated_modules, tmp_path, monkeypatch):
    _, manifest, _ = isolated_modules
    write = evidence._write_new
    def deny_result(path, report):
        if Path(path).name == "result.json":
            raise PermissionError("Generated output denied")
        write(path, report)
    monkeypatch.setattr(evidence, "_write_new", deny_result)
    destination = tmp_path / "evidence"
    with pytest.raises(evidence.NativeEvidenceFailure) as failure:
        run(DeniedSpark(), manifest, destination)
    assert failure.value.report["stage"] == "retain_report"
    assert failure.value.report["status"] == "failed"
    assert failure.value.report["evidence_write_error_type"] == "PermissionError"
    assert type(failure.value.__cause__).__name__ == "NativeAcceptanceFailure"
    assert evidence.read_json(destination / "request.json")["status"] == "request_only_not_acceptance"
    assert not (destination / "result.json").exists()


@pytest.mark.parametrize("outcome", ["complete", "missing_delta", "changed_source"])
def test_wrapper_retention_with_explicit_harness_and_runtime_doubles(isolated_modules, tmp_path, monkeypatch, outcome):
    """Exercise wrapper success/failure retention, not execution of native SQL cases."""
    root, manifest, _ = isolated_modules
    fixture = complete_fixture(manifest)
    original_loader = evidence._load_verified_modules

    def load_for_wrapper_test(sources, evidence_list=None):
        native, imports = original_loader(sources, evidence_list)
        def generated_case_result(*args, **kwargs):
            if outcome == "changed_source":
                path = root / "synthetic/publication.py"
                path.write_text(path.read_text() + "\n# generated concurrent file change\n")
            result = deepcopy(fixture["harness_report"])
            timestamp = evidence._now()
            result.update(started_at_utc=timestamp, finished_at_utc=timestamp, observed_at=timestamp)
            for case in result["cases"]:
                case.update(started_at_utc=timestamp, finished_at_utc=timestamp)
            return result
        # Only this test replaces the nine-case function. The real module is
        # compiled above; the actual permission-failure test does not replace it.
        native.run_native_acceptance = generated_case_result
        return native, imports
    monkeypatch.setattr(evidence, "_load_verified_modules", load_for_wrapper_test)

    class MetadataSpark(DeniedSpark):
        def sql(self, statement):
            if statement == evidence.RUNTIME_SQL:
                return super().sql(statement)
            self.statements.append(statement)
            table = statement.split()[2]
            record = fixture["delta_tables"][table]
            if outcome == "missing_delta" and table == next(iter(fixture["delta_tables"])):
                raise PermissionError("Generated metadata unavailable")
            if statement.startswith("DESCRIBE DETAIL "):
                row = SimpleNamespace(asDict=lambda: {"format": "delta", "id": record["table_id"],
                                                     "minReaderVersion": 1, "minWriterVersion": 2})
                return SimpleNamespace(take=lambda limit: [row])
            assert statement.startswith("DESCRIBE HISTORY ")
            return SimpleNamespace(take=lambda limit: [[record["version"]]])

    destination = tmp_path / "evidence"
    if outcome == "complete":
        report = run(MetadataSpark(), manifest, destination)
        assert report["status"] == "passed" and report["stage"] == "complete"
        assert evidence.verify_completed_report(report, manifest, manifest["manifest_sha256"])["delta_tables"] == 6
        assert evidence.read_json(destination / "result.json") == report
        assert evidence.verify_recorded_pair(evidence.read_json(destination / "request.json"), report,
                                             manifest, manifest["manifest_sha256"])["cases"] == 9
    else:
        with pytest.raises(evidence.NativeEvidenceFailure):
            run(MetadataSpark(), manifest, destination)
        report = evidence.read_json(destination / "result.json")
        assert report["status"] == "failed" and report["harness_report"]["status"] == "passed"
    assert evidence.read_json(destination / "request.json")["status"] == "request_only_not_acceptance"


def test_delta_readback_refuses_non_acceptance_namespaces_without_sql():
    sql = Mock()
    with pytest.raises(ValueError):
        evidence._delta_evidence(sql, ["workspace.drugsafety360_gold"])
    sql.assert_not_called()


@pytest.mark.parametrize("problem", ["changed_sha", "missing_case", "failed_case", "changed_module", "runtime",
                                     "table_missing", "table_version_bool", "table_id", "same_table_id", "protocol", "history_drift"])
def test_recorded_acceptance_requires_complete_exact_evidence(checkout, problem):
    _, manifest = checkout
    report = complete_fixture(manifest)
    assert evidence.verify_completed_report(report, manifest, manifest["manifest_sha256"])["cases"] == 9
    first = next(iter(report["delta_tables"]))
    if problem == "changed_sha": report["commit_sha"] = "b" * 40
    elif problem == "missing_case": report["harness_report"]["cases"].pop()
    elif problem == "failed_case": report["harness_report"]["cases"][2]["status"] = "failed"
    elif problem == "changed_module": report["harness_report"]["module_sha256"]["publication.py"] = "c" * 64
    elif problem == "runtime": report["runtime"] = {"operator_claim": "native"}
    elif problem == "table_missing": report["delta_tables"].pop(first)
    elif problem == "table_version_bool": report["delta_tables"][first]["version"] = True
    elif problem == "table_id": report["delta_tables"][first]["table_id"] = "-" * 36
    elif problem == "same_table_id":
        last = list(report["delta_tables"])[-1]
        report["delta_tables"][last]["table_id"] = report["delta_tables"][first]["table_id"].upper()
    elif problem == "protocol": report["delta_tables"][first]["min_writer_version"] = 0
    elif problem == "history_drift": report["delta_tables"][first]["version"] += 1
    with pytest.raises(ValueError):
        evidence.verify_completed_report(report, manifest, manifest["manifest_sha256"])


def test_json_and_output_files_do_not_accept_duplicates_or_overwrite(tmp_path):
    target = tmp_path / "report.json"
    target.write_text('{"status":"failed","status":"passed"}')
    with pytest.raises(ValueError, match="Duplicate"):
        evidence.read_json(target)
    original = target.read_bytes()
    with pytest.raises(FileExistsError):
        evidence._write_new(target, {"status": "passed"})
    assert target.read_bytes() == original


@pytest.mark.parametrize("number", ["1e999", "-1e999"])
def test_cli_rejects_nested_exponent_overflow_before_acceptance(checkout, tmp_path, number):
    root, manifest = checkout
    result = complete_fixture(manifest)
    request = request_fixture(result)
    result["harness_report"]["cases"][0]["evidence"]["diagnostic"] = {"value": "OVERFLOW-PROBE"}
    destination = tmp_path / "overflow-evidence"
    destination.mkdir()
    evidence._write_new(destination / "request.json", request)
    (destination / "result.json").write_text(
        json.dumps(result).replace('"OVERFLOW-PROBE"', number), encoding="utf-8")
    manifest_file = tmp_path / "manifest.json"
    evidence._write_new(manifest_file, manifest)
    response = subprocess.run(
        [sys.executable, "-m", "synthetic.native_evidence", "verify-report", "--manifest", str(manifest_file),
         "--manifest-sha256", manifest["manifest_sha256"], "--directory", str(destination)],
        cwd=root, capture_output=True, text=True)
    assert response.returncode != 0 and response.stdout == ""
    assert "Nonfinite evidence" in response.stderr


@pytest.mark.parametrize("number", ["1e308", "-1e308"])
def test_evidence_parser_preserves_finite_numeric_metadata(tmp_path, number):
    target = tmp_path / "finite-evidence.json"
    target.write_text('{"diagnostic":[{"value":' + number + '}]}', encoding="utf-8")
    assert evidence.read_json(target) == {"diagnostic": [{"value": float(number)}]}


@pytest.mark.parametrize("boundary", ["completed_report", "pair_result", "pair_request"])
@pytest.mark.parametrize("number", [float("inf"), float("-inf"), float("nan")])
def test_direct_verifiers_reject_nonfinite_nested_evidence(checkout, boundary, number):
    _, manifest = checkout
    result = complete_fixture(manifest)
    request = request_fixture(result)
    target = request if boundary == "pair_request" else result
    target["diagnostic"] = {"nested": [number]}
    with pytest.raises(ValueError):
        if boundary == "completed_report":
            evidence.verify_completed_report(result, manifest, manifest["manifest_sha256"])
        else:
            evidence.verify_recorded_pair(request, result, manifest, manifest["manifest_sha256"])


@pytest.mark.parametrize("number", [1e308, -1e308])
def test_direct_verifiers_preserve_finite_numeric_metadata(checkout, number):
    _, manifest = checkout
    result = complete_fixture(manifest)
    request = request_fixture(result)
    result["diagnostic"] = request["diagnostic"] = {"nested": [number]}
    assert evidence.verify_recorded_pair(request, result, manifest, manifest["manifest_sha256"])[
        "status"] == "passed_evidence_structure_and_source_binding"


def test_cli_verifies_a_complete_recorded_pair_without_runtime(checkout, tmp_path):
    root, manifest = checkout
    result = complete_fixture(manifest)
    request = request_fixture(result)
    destination = tmp_path / "recorded-fixture"
    destination.mkdir()
    evidence._write_new(destination / "request.json", request)
    evidence._write_new(destination / "result.json", result)
    manifest_file = tmp_path / "manifest.json"
    evidence._write_new(manifest_file, manifest)
    command = [sys.executable, "-m", "synthetic.native_evidence", "verify-report", "--manifest", str(manifest_file),
               "--manifest-sha256", manifest["manifest_sha256"], "--directory", str(destination)]
    response = subprocess.run(command, cwd=root, capture_output=True, text=True, check=True)
    assert json.loads(response.stdout)["status"] == "passed_evidence_structure_and_source_binding"
    request["run_id"] = "b" * 32
    (destination / "request.json").write_text(json.dumps(request))
    refused = subprocess.run(command, cwd=root, capture_output=True, text=True)
    assert refused.returncode != 0 and refused.stdout == ""


@pytest.mark.parametrize("problem", ["provider_data", "native_choice", "source_files", "scope_provider",
                                     "scope_schema_count", "scope_removed", "sql_started", "imports_started",
                                     "metadata_started", "harness_started", "phase", "source_files_missing"])
def test_cli_rejects_a_mismatched_or_executed_request(checkout, tmp_path, problem):
    root, manifest = checkout
    result = complete_fixture(manifest)
    request = request_fixture(result)
    if problem == "provider_data": request["provider_data_used"] = True
    elif problem == "native_choice": request["native_execution_requested"] = False
    elif problem == "source_files": request["source_files"] = {}
    elif problem == "scope_provider": request["scope"]["provider_processing"] = True
    elif problem == "scope_schema_count": request["scope"]["new_schemas"] = 4
    elif problem == "scope_removed": request.pop("scope")
    elif problem == "sql_started": request["sql_calls"] = 1
    elif problem == "imports_started": request["imports"] = deepcopy(result["imports"])
    elif problem == "metadata_started": request["runtime"] = deepcopy(result["runtime"])
    elif problem == "harness_started": request["harness_report"] = deepcopy(result["harness_report"])
    elif problem == "phase": request["stage"] = "complete"
    else: request.pop("source_files")
    destination = tmp_path / "recorded-request"
    destination.mkdir()
    evidence._write_new(destination / "request.json", request)
    evidence._write_new(destination / "result.json", result)
    manifest_file = tmp_path / "manifest.json"
    evidence._write_new(manifest_file, manifest)
    response = subprocess.run(
        [sys.executable, "-m", "synthetic.native_evidence", "verify-report", "--manifest", str(manifest_file),
         "--manifest-sha256", manifest["manifest_sha256"], "--directory", str(destination)],
        cwd=root, capture_output=True, text=True)
    assert response.returncode != 0 and response.stdout == ""


@pytest.mark.parametrize("problem", ["provider", "cleanup", "schema_count", "float_schema_count", "missing"])
def test_completed_report_requires_the_fixed_generated_scope(checkout, problem):
    _, manifest = checkout
    result = complete_fixture(manifest)
    if problem == "provider": result["scope"]["provider_processing"] = True
    elif problem == "cleanup": result["scope"]["cleanup"] = True
    elif problem == "schema_count": result["scope"]["new_schemas"] = 4
    elif problem == "float_schema_count": result["scope"]["new_schemas"] = 3.0
    else: result.pop("scope")
    with pytest.raises(ValueError):
        evidence.verify_completed_report(result, manifest, manifest["manifest_sha256"])

@pytest.mark.parametrize("case,change", [
    (0, {"manifest_id": "wrong"}),
    (0, {"marts_validated": True}),
    (1, {"preserved_manifest_id": "e" * 32}),
    (1, {"staged_generation_count": 0}),
    (2, {"generation_count": 8}),
    (2, {"manifest_id": "a" * 32}),
    (3, {"recovered_manifest_id": None}),
    (4, {"interleaving": "not observed"}),
    (5, {"rollback_target": "e" * 32}),
    (6, {"schema": "workspace.another_schema"}),
    (7, {"schema": "workspace.another_schema"}),
    (8, {"manifest_id": "a" * 32}),
])
def test_recorded_case_evidence_must_reconcile(checkout, case, change):
    _, manifest = checkout
    report = complete_fixture(manifest)
    report["harness_report"]["cases"][case]["evidence"].update(change)
    with pytest.raises(ValueError):
        evidence.verify_completed_report(report, manifest, manifest["manifest_sha256"])


@pytest.mark.parametrize("problem", ["missing_finish", "backwards", "naive", "different_request_start",
                                     "short_sql_count", "failed_metadata", "backwards_case"])
def test_recorded_evidence_requires_chronology_and_consistent_scope(checkout, problem):
    _, manifest = checkout
    report = complete_fixture(manifest)
    request = request_fixture(report)
    if problem == "missing_finish":
        del report["finished_at_utc"]
    elif problem == "backwards":
        report["finished_at_utc"] = "2019-12-31T23:59:59+00:00"
    elif problem == "naive":
        report["started_at_utc"] = request["started_at_utc"] = "2026-12-24T00:00:00"
    elif problem == "different_request_start":
        request["started_at_utc"] = "2026-12-23T00:00:00+00:00"
    elif problem == "short_sql_count":
        report["sql_calls"] = 1
    elif problem == "failed_metadata":
        report["error_type"] = "PermissionError"
    elif problem == "backwards_case":
        report["harness_report"]["cases"][2]["started_at_utc"] = "2019-12-31T23:59:59+00:00"
    with pytest.raises(ValueError):
        evidence.verify_recorded_pair(request, report, manifest, manifest["manifest_sha256"])


def test_source_manifest_rejects_files_larger_than_reviewed_identity_before_hashing(checkout):
    root, manifest = checkout
    path = root / "synthetic/native_evidence.py"
    path.write_bytes(path.read_bytes() + b" " * 1_000_000)
    with pytest.raises(ValueError, match="source differs"):
        evidence.verify_source_manifest(manifest, manifest["manifest_sha256"], root)


@pytest.mark.parametrize("field,value", [
    ("python_version", "3.12.0" + "x" * 200),
    ("spark_version", "3.5.8" + "x" * 200),
    ("python_implementation", ["CPython"]),
    ("databricks", {"dbr_version": "17.3\n", "dbsql_version": None, "u_build_hash": "u", "r_build_hash": "r"}),
    ("databricks", {"dbr_version": "17.3", "dbsql_version": "", "u_build_hash": "u", "r_build_hash": "r"}),
])
def test_runtime_evidence_rejects_unbounded_or_ambiguous_metadata(checkout, field, value):
    _, manifest = checkout
    runtime = complete_fixture(manifest)["runtime"]
    runtime[field] = value
    with pytest.raises(ValueError, match="runtime metadata"):
        evidence._validate_runtime(runtime)


@pytest.mark.parametrize(("name", "value"), [("version", 2**63), ("min_reader_version", 2**32)])
def test_delta_evidence_rejects_out_of_range_protocol_and_version(name, value):
    detail = {"format": "delta", "id": "00000000-0000-0000-0000-000000000001",
              "minReaderVersion": value if name == "min_reader_version" else 1, "minWriterVersion": 2}

    def sql(statement):
        return ([SimpleNamespace(asDict=lambda: detail)] if statement.startswith("DESCRIBE DETAIL")
                else [[value if name == "version" else 1]])

    schema = "workspace.drugsafety360_synthetic_acceptance_" + "a" * 32
    retained = evidence._delta_evidence(sql, [schema])
    assert all(item["status"] == "unavailable" for item in retained.values())


@pytest.mark.parametrize("field,bad", [
    ("schema_version", True), ("repository", "unreviewed/example"),
    ("suite", "another-suite"), ("stage", "other-stage"), ("commit_identity_method", "operator claim"),
])
def test_completed_report_rejects_a_different_harness_identity(checkout, field, bad):
    _, manifest = checkout
    report = complete_fixture(manifest)
    report["harness_report"][field] = bad
    with pytest.raises(ValueError, match="incomplete"):
        evidence.verify_completed_report(report, manifest, manifest["manifest_sha256"])


@pytest.mark.parametrize("stamp", ["2999-12-24T00:00:00+00:00", "20300101T000000Z"])
def test_completed_report_rejects_future_or_noncanonical_timestamps(checkout, stamp):
    _, manifest = checkout
    report = complete_fixture(manifest)
    report["finished_at_utc"] = stamp
    with pytest.raises(ValueError, match="timestamps|timestamp"):
        evidence.verify_completed_report(report, manifest, manifest["manifest_sha256"])


@pytest.mark.parametrize("field,bad", [("provider_grant", "reviewed-elsewhere"), ("repository", "another/repository")])
def test_report_completeness_requires_manifest_contract_even_when_digest_matches(checkout, field, bad):
    _, manifest = checkout
    report = complete_fixture(manifest)
    manifest[field] = bad
    manifest["manifest_sha256"] = evidence._sha(evidence._canonical({
        key: value for key, value in manifest.items() if key != "manifest_sha256"
    }))
    report["manifest_sha256"] = manifest["manifest_sha256"]
    with pytest.raises(ValueError, match="reviewed source manifest"):
        evidence.verify_completed_report(report, manifest, manifest["manifest_sha256"])


def test_report_rejects_malformed_source_descriptors_even_when_digest_matches(checkout):
    _, manifest = checkout
    report = complete_fixture(manifest)
    manifest["files"]["synthetic/native_evidence.py"]["bytes"] = True
    manifest["manifest_sha256"] = evidence._sha(evidence._canonical({
        key: value for key, value in manifest.items() if key != "manifest_sha256"
    }))
    report["manifest_sha256"], report["source_files"] = manifest["manifest_sha256"], manifest["files"]
    with pytest.raises(ValueError, match="reviewed source identities"):
        evidence.verify_completed_report(report, manifest, manifest["manifest_sha256"])


@pytest.mark.parametrize("problem", ["unexplained_generation", "untouched_table", "floating_descriptor"])
def test_completed_report_requires_the_fixture_writes_and_exact_source_sizes(checkout, problem):
    _, manifest = checkout
    report = deepcopy(complete_fixture(manifest))
    cases = report["harness_report"]["cases"]
    if problem == "unexplained_generation":
        cases[1]["evidence"]["staged_generation_count"] = 5
        cases[2]["evidence"]["generation_count"] = 5
    elif problem == "untouched_table":
        table = next(iter(cases[-1]["evidence"]["delta_versions"]))
        report["delta_tables"][table]["version"] = 0
        cases[-1]["evidence"]["delta_versions"][table] = 0
    else:
        entry = next(iter(report["source_files"].values()))
        entry["bytes"] = float(entry["bytes"])
    with pytest.raises(ValueError):
        evidence.verify_completed_report(report, manifest, manifest["manifest_sha256"])
