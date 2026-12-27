"""Prepare and retain exact-source evidence for the existing native acceptance.

Preparation and report verification are local and SQL-free. Native execution is
an explicit, separately approved operation in a fresh Python context. This is
not a deployment tool or a cryptographic attestation of the host/interpreter.
"""

import argparse
import ast
from datetime import datetime, timedelta, timezone
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import platform
import re
import stat
import subprocess
import sys
from uuid import uuid4


REPOSITORY = "ChandraLKaikala/JohnSnowDatabricks"
SOURCE_FILES = (
    "synthetic/__init__.py", "synthetic/publication.py",
    "synthetic/delta_publication.py", "synthetic/native_acceptance.py",
    "synthetic/native_evidence.py", "src/marketplace_authorization.py",
)
IMPORT_ORDER = ("synthetic.publication", "synthetic.delta_publication", "synthetic.native_acceptance")
CASE_NAMES = (
    "clean_install_and_initial_publication",
    "failure_after_staging_preserves_reader",
    "retry_reuses_staging_and_repeat_is_unchanged",
    "lost_activation_acknowledgement_recovers_exact_receipt",
    "stale_writer_cannot_replace_winning_release",
    "rollback_revalidates_and_restores_all_marts",
    "duplicate_active_pointer_fails_closed",
    "corrupt_generation_cannot_be_republished",
    "retain_final_delta_version_evidence",
)
TABLE_NAMES = ("source_generations", "publication_state")
RUNTIME_SQL = "SELECT to_json(current_version(), map('ignoreNullFields', 'false')) AS databricks_runtime"
_SCHEMA = re.compile(r"workspace\.drugsafety360_synthetic_acceptance_[0-9a-f]{32}")
_UUID = re.compile(r"[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}")
SOURCE_BYTES_LIMIT = 1_048_576
_ROOT = Path(__file__).resolve().parents[1]
_SOURCE_AT_IMPORT = hashlib.sha256(Path(__file__).read_bytes()).hexdigest()


class NativeEvidenceFailure(RuntimeError):
    """A failed/incomplete request, retaining safe evidence and its original cause."""

    def __init__(self, report):
        self.report = report
        super().__init__(f"Native evidence incomplete at {report['stage']}")


def _now():
    return datetime.now(timezone.utc).isoformat()


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode()


def _execution_scope():
    return {"new_schemas": 3, "tables_per_schema": list(TABLE_NAMES), "cases": list(CASE_NAMES),
            "schema_pattern": _SCHEMA.pattern, "deliberately_corrupted_schemas": 2,
            "mutation_types": ["CREATE SCHEMA", "CREATE TABLE", "MERGE", "INSERT", "UPDATE"],
            "cleanup": False, "provider_processing": False}


def _pairs(pairs):
    result = {}
    for name, value in pairs:
        if name in result:
            raise ValueError("Duplicate evidence key")
        result[name] = value
    return result


def read_json(path):
    with Path(path).open("rb") as stream:
        data = stream.read(2_000_001)
    if len(data) > 2_000_000:
        raise ValueError("Evidence exceeds the bounded metadata budget")
    def reject_constant(_):
        raise ValueError("Nonfinite evidence")
    def finite_float(value):
        number = float(value)
        if not math.isfinite(number):
            raise ValueError("Nonfinite evidence")
        return number
    return json.loads(data, object_pairs_hook=_pairs, parse_constant=reject_constant, parse_float=finite_float)


def _write_new(path, value):
    # No overwrite, replacement, historical cleanup, or partial success claim.
    encoded = json.dumps(value, indent=2, sort_keys=True, allow_nan=False) + "\n"
    with Path(path).open("x", encoding="utf-8") as stream:
        stream.write(encoded)
        stream.flush()
    if Path(path).read_bytes() != encoded.encode("utf-8"):
        raise OSError("Evidence file readback differs from the written result")


def _grant_is_unset(source):
    assignments = [node for node in ast.parse(source).body
                   if (isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name)
                       and node.target.id == "PROVIDER_GRANT")
                   or (isinstance(node, ast.Assign) and any(isinstance(target, ast.Name)
                       and target.id == "PROVIDER_GRANT" for target in node.targets))]
    return len(assignments) == 1 and isinstance(assignments[0].value, ast.Constant) and assignments[0].value.value is None


def _read_reviewed_source(path, byte_count):
    if not 1 <= byte_count <= SOURCE_BYTES_LIMIT:
        raise ValueError("Acceptance source exceeds its review budget")
    with path.open("rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_size != byte_count:
            raise ValueError("Acceptance source differs from the selected source manifest")
        data = stream.read(byte_count + 1)
    if len(data) != byte_count:
        raise ValueError("Acceptance source differs from the selected source manifest")
    return data


def prepare_manifest(repository_root, commit_sha):
    """Bind a clean, exact Git checkout to the six acceptance/source guard files."""
    root = Path(repository_root).resolve()
    if type(commit_sha) is not str or not re.fullmatch(r"[0-9a-f]{40}", commit_sha):
        raise ValueError("Choose an exact lowercase Git commit SHA")

    def git(*args):
        return subprocess.check_output(["git", *args], cwd=root, stderr=subprocess.PIPE)

    if (Path(git("rev-parse", "--show-toplevel").decode().strip()).resolve() != root
            or git("rev-parse", "HEAD").decode().strip() != commit_sha
            or git("status", "--porcelain", "--untracked-files=no")):
        raise ValueError("Prepare from the selected clean repository root and HEAD")
    files = {}
    for name in SOURCE_FILES:
        path = root / name
        entry = git("ls-tree", commit_sha, "--", name).decode().strip()
        if not entry.startswith("100644 blob ") or path.is_symlink() or path.resolve() != path:
            raise ValueError("Acceptance source must be an ordinary tracked file")
        identity = f"{commit_sha}:{name}"
        blob_size = int(git("cat-file", "-s", identity))
        data = _read_reviewed_source(path, blob_size)
        blob = git("show", identity)
        if blob != data:
            raise ValueError("Checkout differs from the selected source blob")
        files[name] = {"sha256": _sha(blob), "git_blob": entry.split()[2], "bytes": len(blob)}
    grant_path = "src/marketplace_authorization.py"
    if not _grant_is_unset(_read_reviewed_source(root / grant_path, files[grant_path]["bytes"])):
        raise ValueError("Keep the provider grant unset for this acceptance request")
    manifest = {"format_version": 1, "repository": REPOSITORY, "commit_sha": commit_sha,
                "git_tree": git("rev-parse", "HEAD^{tree}").decode().strip(),
                "files": files, "provider_grant": "None"}
    manifest["manifest_sha256"] = _sha(_canonical(manifest))
    return manifest


def verify_source_manifest(manifest, expected_manifest_sha256, source_root=None):
    """Verify the externally selected manifest and exact source bytes, without SQL."""
    root = _ROOT if source_root is None else Path(source_root).resolve()
    if type(manifest) is not dict or set(manifest) != {
            "format_version", "repository", "commit_sha", "git_tree", "files", "provider_grant", "manifest_sha256"}:
        raise ValueError("Unexpected source manifest fields")
    unsigned = {key: value for key, value in manifest.items() if key != "manifest_sha256"}
    if (type(expected_manifest_sha256) is not str or not re.fullmatch(r"[0-9a-f]{64}", expected_manifest_sha256)
            or manifest["manifest_sha256"] != expected_manifest_sha256
            or _sha(_canonical(unsigned)) != expected_manifest_sha256
            or manifest["format_version"] != 1 or type(manifest["format_version"]) is not int
            or manifest["repository"] != REPOSITORY or manifest["provider_grant"] != "None"
            or type(manifest["files"]) is not dict or set(manifest["files"]) != set(SOURCE_FILES)
            or any(type(manifest[key]) is not str or not re.fullmatch(r"[0-9a-f]{40}", manifest[key])
                   for key in ("commit_sha", "git_tree"))):
        raise ValueError("Source manifest identity does not match the approved digest")
    sources = {}
    for name in SOURCE_FILES:
        path = root / name
        item = manifest["files"][name]
        if (type(item) is not dict or set(item) != {"sha256", "git_blob", "bytes"}
                or type(item["bytes"]) is not int or item["bytes"] < 1
                or type(item["git_blob"]) is not str or not re.fullmatch(r"[0-9a-f]{40}", item["git_blob"])
                or type(item["sha256"]) is not str or not re.fullmatch(r"[0-9a-f]{64}", item["sha256"])
                or path.is_symlink() or path.resolve() != path):
            raise ValueError("Invalid acceptance file identity")
        data = _read_reviewed_source(path, item["bytes"])
        git_blob = hashlib.sha1(b"blob " + str(len(data)).encode("ascii") + b"\0" + data).hexdigest()
        if len(data) != item["bytes"] or _sha(data) != item["sha256"] or git_blob != item["git_blob"]:
            raise ValueError("Acceptance source differs from the selected Git manifest")
        sources[name] = data
    if not _grant_is_unset(sources["src/marketplace_authorization.py"]):
        raise ValueError("The provider grant must remain unset")
    return sources


def _load_verified_modules(sources, evidence=None):
    """Compile verified byte streams, rejecting prior imports and bytecode caches."""
    package = sys.modules.get("synthetic")
    if package is None or Path(package.__file__).resolve() != _ROOT / "synthetic/__init__.py":
        raise ValueError("The synthetic package was imported from another checkout")
    if any(name in sys.modules or hasattr(package, name.rsplit(".", 1)[1]) for name in IMPORT_ORDER):
        raise ValueError("Start a fresh Python context before importing acceptance modules")
    evidence = [] if evidence is None else evidence
    for name in IMPORT_ORDER:
        relative = name.replace(".", "/") + ".py"
        path = _ROOT / relative
        spec = importlib.util.spec_from_file_location(name, path)
        module = importlib.util.module_from_spec(spec)
        # The only executed inputs are reviewed Python source bytes. No pyc
        # loader, source reload, provider module import, or external input code.
        sys.modules[name] = module
        setattr(package, name.rsplit(".", 1)[1], module)
        exec(compile(sources[relative], str(path), "exec"), module.__dict__)
        evidence.append({"module": name, "source_path": relative, "sha256": _sha(sources[relative]),
                         "method": "fresh_compile_of_verified_source_bytes"})
    return sys.modules[IMPORT_ORDER[-1]], evidence


def _runtime_evidence(spark, run_sql):
    rows = run_sql(RUNTIME_SQL)
    if len(rows) != 1 or len(rows[0]) != 1 or type(rows[0][0]) is not str:
        raise ValueError("Missing Databricks runtime metadata")
    version = json.loads(rows[0][0], object_pairs_hook=_pairs)
    result = {"python_version": platform.python_version(), "python_implementation": platform.python_implementation(),
              "spark_version": spark.version, "databricks": version,
              "method": "Python runtime, SparkSession.version and current_version SQL"}
    _validate_runtime(result)
    return result


def _validate_runtime(runtime):
    if type(runtime) is not dict or set(runtime) != {
            "python_version", "python_implementation", "spark_version", "databricks", "method"}:
        raise ValueError("Missing runtime evidence")
    version = runtime["databricks"]
    required = {"dbr_version", "dbsql_version", "u_build_hash", "r_build_hash"}
    if (type(version) is not dict or set(version) != required
            or sum(version[key] is not None for key in ("dbr_version", "dbsql_version")) != 1
            or any(value is not None and (type(value) is not str or not 1 <= len(value) <= 1024
                                         or value != value.strip()
                                         or any(ord(char) < 32 or ord(char) == 127 for char in value))
                   for value in version.values())
            or any(type(runtime[key]) is not str or not 1 <= len(runtime[key]) <= 128
                   or not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+[A-Za-z0-9_.+-]*", runtime[key])
                   for key in ("python_version", "spark_version"))
            or runtime["python_implementation"] not in ("CPython", "PyPy")
            or runtime["method"] != "Python runtime, SparkSession.version and current_version SQL"):
        raise ValueError("Invalid Databricks or Spark runtime metadata")


def _valid_delta_record(item):
    return (type(item) is dict and set(item) == {"status", "table_id", "format", "version", "min_reader_version", "min_writer_version"}
            and item["status"] == "recorded" and item["format"] == "delta"
            and type(item["table_id"]) is str and _UUID.fullmatch(item["table_id"]) is not None
            and type(item["version"]) is int and 0 <= item["version"] <= 2**63 - 1
            and all(type(item[key]) is int and 1 <= item[key] <= 2**31 - 1 for key in ("min_reader_version", "min_writer_version")))


def _delta_evidence(run_sql, schemas):
    if (type(schemas) is not list or len(schemas) > 3 or len(schemas) != len(set(schemas))
            or any(type(schema) is not str or not _SCHEMA.fullmatch(schema) for schema in schemas)):
        raise ValueError("Unexpected acceptance namespace evidence")
    result = {}
    for schema in schemas:
        for suffix in TABLE_NAMES:
            table = f"{schema}.{suffix}"
            try:
                details = run_sql(f"DESCRIBE DETAIL {table}")
                history = run_sql(f"DESCRIBE HISTORY {table} LIMIT 1")
                if len(details) != 1 or not hasattr(details[0], "asDict"):
                    raise ValueError("Missing Delta identity metadata")
                detail = details[0].asDict()
                if (detail.get("format") != "delta" or type(detail.get("id")) is not str
                        or not _UUID.fullmatch(detail["id"])
                        or len(history) != 1 or type(history[0][0]) is not int or not 0 <= history[0][0] <= 2**63 - 1
                        or any(type(detail.get(key)) is not int or not 1 <= detail[key] <= 2**31 - 1
                               for key in ("minReaderVersion", "minWriterVersion"))):
                    raise ValueError("Invalid Delta identity/version evidence")
                result[table] = {"status": "recorded", "table_id": detail["id"].lower(), "format": "delta",
                                 "version": history[0][0], "min_reader_version": detail["minReaderVersion"],
                                 "min_writer_version": detail["minWriterVersion"]}
            except Exception as error:
                # Read back only this run's generated tables; preserve the
                # original harness failure even if history is unavailable.
                result[table] = {"status": "unavailable", "error_type": type(error).__name__}
    return result


def bounded_sql_rows(frame):
    max_rows = 100
    rows = frame.take(max_rows + 1)
    if len(rows) > max_rows:
        raise ValueError("Native acceptance SQL exceeded the driver row limit")
    return rows


def run_reviewed_acceptance(spark, manifest, *, expected_manifest_sha256, runtime_reference=None,
                            execute=False, approval_reference=None, evidence_directory=None):
    """Default: SQL-free source preflight. Opt-in: retain a native request/result.

    The approval/reference fields document external authorization; they do not
    grant permissions. The supplied runtime reference still needs comparison to
    the authorized notebook/job record. Never use this to bypass an access hold.
    """
    report = {"format_version": 1, "repository": REPOSITORY, "run_id": uuid4().hex,
              "status": "running", "stage": "source_preflight", "started_at_utc": _now(),
              "provider_data_used": False, "native_execution_requested": execute is True,
              "runtime_reference": None, "runtime_reference_method": "operator_supplied_verify_against_run_record",
              "approval_reference": None, "sql_calls": 0, "imports": [],
              "runtime": {}, "delta_tables": {}, "harness_report": None}
    directory = None
    original_error = None
    try:
        if type(execute) is not bool:
            raise ValueError("Use an explicit execution choice")
        sources = verify_source_manifest(manifest, expected_manifest_sha256)
        if sources["synthetic/native_evidence.py"] != Path(__file__).read_bytes() or _SOURCE_AT_IMPORT != _sha(sources["synthetic/native_evidence.py"]):
            raise ValueError("Reload the reviewed evidence wrapper in a fresh context")
        report.update(commit_sha=manifest["commit_sha"], git_tree=manifest["git_tree"],
                      manifest_sha256=expected_manifest_sha256, source_files=json.loads(_canonical(manifest["files"])),
                      scope=_execution_scope())
        if not execute:
            report.update(status="preflight_passed_execution_not_requested", finished_at_utc=_now())
            return report
        if (type(approval_reference) is not str or not approval_reference.strip() or len(approval_reference) > 256
                or any(ord(char) < 32 for char in approval_reference) or evidence_directory is None
                or type(runtime_reference) is not str or not runtime_reference.strip() or len(runtime_reference) > 2048
                or any(ord(char) < 32 or ord(char) == 127 for char in runtime_reference)):
            raise ValueError("Native execution needs recorded approval, a runtime reference and a new evidence directory")
        report.update(runtime_reference=runtime_reference, approval_reference=approval_reference)
        report["stage"] = "reserve_evidence"
        candidate_directory = Path(evidence_directory)
        candidate_directory.mkdir(mode=0o700)  # A collision fails before any SQL or evidence mutation.
        directory = candidate_directory
        _write_new(directory / "request.json", {**report, "status": "request_only_not_acceptance"})
        report["stage"] = "fresh_import"
        native, _ = _load_verified_modules(sources, report["imports"])

        def run_sql(statement):
            report["sql_calls"] += 1
            return bounded_sql_rows(spark.sql(statement))

        report["stage"] = "runtime_metadata"
        report["runtime"] = _runtime_evidence(spark, run_sql)
        report["stage"] = "native_acceptance"
        try:
            report["harness_report"] = native.run_native_acceptance(
                run_sql, commit_sha=manifest["commit_sha"], runtime_reference=runtime_reference)
        except native.NativeAcceptanceFailure as error:
            report["harness_report"] = error.report
            original_error = error
        report["stage"] = "retain_delta_evidence"
        harness = report["harness_report"]
        report["delta_tables"] = _delta_evidence(run_sql, harness["schemas"])
        if original_error is not None:
            raise original_error
        verify_source_manifest(manifest, expected_manifest_sha256)
        completed = {**report, "status": "passed", "stage": "complete", "finished_at_utc": _now()}
        verify_completed_report(completed, manifest, expected_manifest_sha256)
        report = completed
    except Exception as error:
        original_error = original_error or error
        report.update(status="failed", error_type=type(error).__name__)
    if "finished_at_utc" not in report:
        report["finished_at_utc"] = _now()
    if directory is not None:
        try:
            _write_new(directory / "result.json", report)
        except Exception as error:
            report.update(status="failed", stage="retain_report", evidence_write_error_type=type(error).__name__)
            original_error = original_error or error
    if original_error is not None:
        raise NativeEvidenceFailure(report) from original_error
    return report


def _timestamp(value):
    try:
        if type(value) is not str or not re.fullmatch(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?(?:\+00:00|Z)", value
        ):
            raise ValueError("Expected a UTC acceptance timestamp")
        timestamp = datetime.fromisoformat(value)
        if timestamp.utcoffset() == timedelta(0):
            return timestamp
    except (ValueError, TypeError):
        pass
    raise ValueError("Expected a UTC acceptance timestamp")


def _verify_case_evidence(report, harness, schemas):
    start = _timestamp(report.get("started_at_utc"))
    finish = _timestamp(report.get("finished_at_utc"))
    harness_start = _timestamp(harness.get("started_at_utc"))
    harness_finish = _timestamp(harness.get("finished_at_utc"))
    observed = _timestamp(harness.get("observed_at"))
    if not start <= harness_start <= harness_finish <= observed <= finish <= datetime.now(timezone.utc):
        raise ValueError("Acceptance report timestamps are out of order")

    cases = []
    prior_finish = harness_start
    for case in harness["cases"]:
        case_start = _timestamp(case.get("started_at_utc"))
        case_finish = _timestamp(case.get("finished_at_utc"))
        if (not prior_finish <= case_start <= case_finish <= harness_finish
                or "error_type" in case or type(case.get("evidence")) is not dict):
            raise ValueError("Acceptance case is incomplete or out of order")
        prior_finish = case_finish
        cases.append(case["evidence"])

    initial, failure, retry, recovery, stale, rollback, duplicate, corruption, final = cases
    releases = [
        item.get(key) for item, key in (
            (initial, "manifest_id"), (retry, "manifest_id"), (recovery, "recovered_manifest_id"),
            (stale, "winning_manifest_id"), (rollback, "manifest_id"), (corruption, "preserved_manifest_id"))
    ]
    if (any(type(value) is not str or not re.fullmatch(r"[0-9a-f]{32}", value) for value in releases)
            or len(set(releases)) != len(releases)):
        raise ValueError("Missing or ambiguous synthetic acceptance release IDs")

    baseline, _, _, _, restored, _ = releases
    # The fresh v1 namespace has three baseline sources. Only ADR changes
    # before the injected failure, so a stable count alone cannot prove reuse.
    staged = failure.get("staged_generation_count")
    reused = retry.get("generation_count")
    if (any(type(item.get("marts_validated")) is not int or item["marts_validated"] != 7
            for item in (initial, rollback))
            or failure.get("preserved_manifest_id") != baseline
            or type(staged) is not int or staged != 4 or type(reused) is not int or reused != staged
            or stale.get("interleaving") != "second writer commits before first activation"
            or rollback.get("rollback_target") != baseline
            or duplicate.get("schema") != schemas[1] or duplicate.get("result") != "duplicate pointer rejected"
            or corruption.get("schema") != schemas[2]
            or corruption.get("result") != "corrupt generation rejected; namespace retained for inspection"
            or final.get("manifest_id") != restored):
        raise ValueError("Synthetic acceptance case evidence did not reconcile")


def verify_completed_report(report, manifest, expected_manifest_sha256):
    """Check recorded evidence completeness; JSON alone cannot prove live execution."""
    _canonical(report)  # Direct callers must meet the same finite-JSON contract as files.
    if (type(manifest) is not dict or set(manifest) != {
            "format_version", "repository", "commit_sha", "git_tree", "files", "provider_grant", "manifest_sha256"
        } or manifest["repository"] != REPOSITORY or manifest["provider_grant"] != "None"
            or type(manifest["format_version"]) is not int or manifest["format_version"] != 1
            or any(type(manifest[key]) is not str or not re.fullmatch(r"[0-9a-f]{40}", manifest[key])
                   for key in ("commit_sha", "git_tree"))
            or type(manifest["files"]) is not dict or set(manifest["files"]) != set(SOURCE_FILES)):
        raise ValueError("Recorded report requires a reviewed source manifest")
    if any(type(item) is not dict or set(item) != {"sha256", "git_blob", "bytes"}
           or type(item["bytes"]) is not int or not 1 <= item["bytes"] <= SOURCE_BYTES_LIMIT
           or type(item["git_blob"]) is not str or not re.fullmatch(r"[0-9a-f]{40}", item["git_blob"])
           or type(item["sha256"]) is not str or not re.fullmatch(r"[0-9a-f]{64}", item["sha256"])
           for item in manifest["files"].values()):
        raise ValueError("Recorded report requires reviewed source identities")
    unsigned = {key: value for key, value in manifest.items() if key != "manifest_sha256"}
    if _sha(_canonical(unsigned)) != expected_manifest_sha256 or manifest["manifest_sha256"] != expected_manifest_sha256:
        raise ValueError("Recorded report uses another source manifest")
    if type(report) is not dict or type(report.get("harness_report")) is not dict:
        raise ValueError("Missing native report")
    harness = report["harness_report"]
    cases = harness.get("cases")
    if (type(cases) is not list or any(type(case) is not dict for case in cases)):
        raise ValueError("Invalid native cases")
    if (report.get("format_version") != 1 or type(report.get("format_version")) is not int
            or report.get("repository") != REPOSITORY or report.get("stage") != "complete"
            or type(report.get("run_id")) is not str or not re.fullmatch(r"[0-9a-f]{32}", report["run_id"])
            or type(report.get("sql_calls")) is not int or report["sql_calls"] < 1 + 2 * 3 * len(TABLE_NAMES)
            or report.get("status") != "passed" or report.get("native_execution_requested") is not True
            or any(key in report for key in ("error_type", "evidence_write_error_type"))
            or report.get("manifest_sha256") != expected_manifest_sha256
            or report.get("commit_sha") != manifest["commit_sha"] or report.get("git_tree") != manifest["git_tree"]
            or _canonical(report.get("source_files")) != _canonical(manifest["files"]) or report.get("provider_data_used") is not False
            or _canonical(report.get("scope")) != _canonical(_execution_scope())
            or report.get("runtime_reference_method") != "operator_supplied_verify_against_run_record"
            or type(report.get("approval_reference")) is not str or not report["approval_reference"].strip()
            or len(report["approval_reference"]) > 256 or any(ord(char) < 32 for char in report["approval_reference"])
            or type(report.get("runtime_reference")) is not str or not report["runtime_reference"].strip()
            or len(report["runtime_reference"]) > 2048 or any(ord(char) < 32 or ord(char) == 127 for char in report["runtime_reference"])
            or type(harness.get("schema_version")) is not int or harness["schema_version"] != 1
            or harness.get("repository") != REPOSITORY
            or harness.get("suite") != "drugsafety360-native-synthetic-publication-v1"
            or harness.get("stage") != "native-synthetic-publication"
            or harness.get("commit_identity_method") != "operator-selected checkout plus module source-file digests"
            or harness.get("status") != "passed" or harness.get("commit_sha") != manifest["commit_sha"]
            or harness.get("runtime_reference") != report.get("runtime_reference")
            or harness.get("module_sha256") != {Path(name).name: manifest["files"][name]["sha256"]
                                                for name in ("synthetic/delta_publication.py", "synthetic/publication.py")}
            or harness.get("provider_data_used") is not False
            or [case.get("name") for case in cases] != list(CASE_NAMES)
            or any(case.get("status") != "passed" for case in cases)):
        raise ValueError("Native report is incomplete or failed")
    _validate_runtime(report.get("runtime"))
    expected_imports = [{"module": name, "source_path": name.replace(".", "/") + ".py",
                         "sha256": manifest["files"][name.replace(".", "/") + ".py"]["sha256"],
                         "method": "fresh_compile_of_verified_source_bytes"} for name in IMPORT_ORDER]
    schemas = harness.get("schemas")
    if (report.get("imports") != expected_imports or type(schemas) is not list or len(schemas) != 3
            or any(type(schema) is not str or not _SCHEMA.fullmatch(schema) for schema in schemas)
            or len(set(schemas)) != 3):
        raise ValueError("Incomplete fresh-import or namespace evidence")
    _verify_case_evidence(report, harness, schemas)
    tables = report.get("delta_tables", {})
    expected_tables = {f"{schema}.{suffix}" for schema in schemas for suffix in TABLE_NAMES}
    # Every namespace first creates empty tables, then publishes a baseline.
    # A successful suite cannot leave either table at its creation version.
    if (type(tables) is not dict or set(tables) != expected_tables
            or any(not _valid_delta_record(item) or item["version"] == 0 for item in tables.values())
            or len({item["table_id"].lower() for item in tables.values()}) != 6):
        raise ValueError("Missing or ambiguous Delta table evidence")
    final_versions = harness["cases"][-1].get("evidence", {}).get("delta_versions", {})
    if type(final_versions) is not dict or set(final_versions) != {f"{schemas[0]}.{suffix}" for suffix in TABLE_NAMES} or any(
            type(version) is not int or tables[table]["version"] != version for table, version in final_versions.items()):
        raise ValueError("Delta history changed after the harness final snapshot")
    return {"status": "passed_evidence_structure_and_source_binding", "commit_sha": manifest["commit_sha"],
            "manifest_sha256": expected_manifest_sha256, "cases": len(CASE_NAMES), "delta_tables": len(tables),
            "limit": "Verify the authorized runtime/run record separately; metadata is not a signed host attestation."}


def verify_recorded_pair(request, result, manifest, expected_manifest_sha256):
    """Require the retained request to describe this run before imports or SQL."""
    _canonical(request)
    verified = verify_completed_report(result, manifest, expected_manifest_sha256)
    shared = ("format_version", "repository", "run_id", "commit_sha", "git_tree", "manifest_sha256",
              "source_files", "scope", "runtime_reference", "runtime_reference_method", "approval_reference",
              "native_execution_requested", "provider_data_used", "started_at_utc")
    if (type(request) is not dict or request.get("status") != "request_only_not_acceptance"
            or request.get("stage") != "reserve_evidence"
            or type(request.get("sql_calls")) is not int or request["sql_calls"] != 0
            or request.get("imports") != [] or request.get("runtime") != {}
            or request.get("delta_tables") != {} or request.get("harness_report") is not None
            or any(key in request for key in ("finished_at_utc", "error_type", "evidence_write_error_type"))
            or any(_canonical(request.get(key)) != _canonical(result.get(key)) for key in shared)):
        raise ValueError("Request and result evidence do not describe the same preexecution scope")
    return verified


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    prepare = commands.add_parser("prepare")
    prepare.add_argument("--commit", required=True)
    prepare.add_argument("--repository-root", default=str(_ROOT))
    prepare.add_argument("--output", required=True)
    verify = commands.add_parser("verify-report")
    verify.add_argument("--manifest", required=True)
    verify.add_argument("--manifest-sha256", required=True)
    verify.add_argument("--directory", required=True)
    args = parser.parse_args()
    if args.command == "prepare":
        manifest = prepare_manifest(args.repository_root, args.commit)
        _write_new(args.output, manifest)
        print(json.dumps({"commit_sha": manifest["commit_sha"], "manifest_sha256": manifest["manifest_sha256"]}))
    else:
        manifest = read_json(args.manifest)
        directory = Path(args.directory)
        request = read_json(directory / "request.json")
        result = read_json(directory / "result.json")
        print(json.dumps(verify_recorded_pair(request, result, manifest, args.manifest_sha256)))


if __name__ == "__main__":
    main()
