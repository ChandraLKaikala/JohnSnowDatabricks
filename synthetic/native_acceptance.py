"""Manual, generated-only acceptance of the actual Databricks Delta publisher.

This module has no credential loading, provider reads, deployment, or automatic
cleanup. The supplied SQL callable must use the selected Databricks runtime.
"""

from datetime import datetime, timezone
import hashlib
from pathlib import Path
import re
from uuid import uuid4

from synthetic import delta_publication, publication
from synthetic.delta_publication import DeltaPublication, literal


class NativeAcceptanceFailure(RuntimeError):
    def __init__(self, report):
        self.report = report
        super().__init__(f"Native synthetic acceptance failed: {report['cases'][-1]['name']}")


def _require(condition, message):
    if not condition:
        raise AssertionError(message)


def valid_runtime_reference(reference):
    return (type(reference) is str and 1 <= len(reference) <= 2048 and bool(reference.strip())
            and not any(ord(char) < 32 or ord(char) == 127 for char in reference))


def _bigint_evidence(rows, minimum, message):
    _require(len(rows) == 1 and len(rows[0]) >= 1 and type(rows[0][0]) is int
             and minimum <= rows[0][0] <= 2**63 - 1, message)
    return rows[0][0]


def _expected_gold(scenario):
    return {
        mart: rows
        for source, records in publication.fixture(scenario).items()
        for mart, rows in publication.build_marts(source, publication.normalize(source, records)).items()
    }


def run_native_acceptance(run_sql, *, commit_sha, runtime_reference):
    """Run real publisher SQL in fresh synthetic namespaces; return exact evidence.

    A failed check raises NativeAcceptanceFailure with a partial ``report``.
    ``commit_sha`` identifies the checkout chosen by the operator. Module source-
    file digests accompany it; they do not attest to cached Python code identity.
    """
    if type(commit_sha) is not str or not re.fullmatch(r"[0-9a-f]{40}", commit_sha):
        raise ValueError("Supply the full lowercase Git commit SHA of the tested checkout.")
    if not valid_runtime_reference(runtime_reference):
        raise ValueError("Supply the actual Databricks job run or notebook/runtime reference.")
    now = lambda: datetime.now(timezone.utc).isoformat()
    report = {
        "schema_version": 1,
        "repository": "ChandraLKaikala/JohnSnowDatabricks",
        "suite": "drugsafety360-native-synthetic-publication-v1",
        "stage": "native-synthetic-publication",
        "status": "running", "commit_sha": commit_sha,
        "commit_identity_method": "operator-selected checkout plus module source-file digests",
        "runtime_reference": runtime_reference, "started_at_utc": now(),
        "module_sha256": {},
        "schemas": [], "cases": [],
        "provider_data_used": False,
    }

    def new_publisher():
        schema = f"workspace.drugsafety360_synthetic_acceptance_{uuid4().hex}"
        report["schemas"].append(schema)
        publisher = DeltaPublication(run_sql, schema_name=schema)
        publisher.initialize()
        _require(publisher.active_manifest() == (None, {}), "Acceptance namespace was not empty")
        return publisher

    def check(name, function):
        started = now()
        try:
            evidence = function()
        except Exception as error:
            report["cases"].append({"name": name, "status": "failed", "started_at_utc": started,
                                    "finished_at_utc": now(), "error_type": type(error).__name__})
            report.update(status="failed", finished_at_utc=now(), observed_at=now())
            raise NativeAcceptanceFailure(report) from error
        report["cases"].append({"name": name, "status": "passed", "started_at_utc": started,
                                "finished_at_utc": now(), "evidence": evidence or {}})

    state = {}

    def initial():
        # Record each successful digest inside the failure-report boundary and
        # before any SQL. A missing/unreadable file preserves partial evidence.
        for module in (delta_publication, publication):
            path = Path(module.__file__)
            report["module_sha256"][path.name] = hashlib.sha256(path.read_bytes()).hexdigest()
        publisher = new_publisher()
        state["publisher"] = publisher
        outcome, baseline = publisher.publish("baseline")
        _require(outcome == "published", "Initial publication did not activate")
        _require(publisher.active_gold() == _expected_gold("baseline"), "Initial marts differ from fixtures")
        state["baseline"] = baseline
        return {"manifest_id": baseline, "marts_validated": 7}

    check("clean_install_and_initial_publication", initial)
    publisher = state["publisher"]

    def staged_failure():
        before = publisher.active_manifest()[0]
        try:
            publisher.publish("label-change", fail_before_activation=True)
        except RuntimeError as error:
            _require(str(error) == "Injected synthetic publication failure before activation.",
                     "An unexpected failure occurred before the injection point")
        else:
            raise AssertionError("Injected preactivation failure did not fail")
        _require(publisher.active_manifest()[0] == before, "Failed publication moved the active pointer")
        _require(publisher.active_gold() == _expected_gold("baseline"), "Failed staging changed visible marts")
        receipts = run_sql(f"SELECT count(*) FROM {publisher.state_table} WHERE kind='attempt' "
                           "AND get_json_object(payload, '$.status')='failed'")
        _require(_bigint_evidence(receipts, 1, "Invalid failed attempt count") == 1,
                 "Failed attempt receipt was not retained uniquely")
        state["staged_count"] = _bigint_evidence(
            run_sql(f"SELECT count(*) FROM {publisher.generations_table}"), 1,
            "No synthetic generation staging evidence")
        return {"preserved_manifest_id": before, "staged_generation_count": state["staged_count"]}

    check("failure_after_staging_preserves_reader", staged_failure)

    def retry():
        outcome, active = publisher.publish("label-change")
        _require(outcome == "published", "Retry did not publish")
        _require(publisher.active_gold() == _expected_gold("label-change"), "Retry marts differ from fixtures")
        _require(publisher.publish("label-change") == ("unchanged", active), "Repeat was not idempotent")
        count = _bigint_evidence(run_sql(f"SELECT count(*) FROM {publisher.generations_table}"), 1,
                                 "Missing retried generation count")
        _require(count == state["staged_count"], "Retry duplicated immutable generations")
        return {"manifest_id": active, "generation_count": count}

    check("retry_reuses_staging_and_repeat_is_unchanged", retry)

    def lost_ack():
        injected = []

        def submit(statement):
            result = run_sql(statement)
            if not injected and "SELECT candidate.*" in statement and f"MERGE INTO {publisher.state_table}" in statement:
                injected.append(True)
                raise TimeoutError("Injected lost acknowledgement after Delta activation")
            return result

        writer = DeltaPublication(submit, schema_name=publisher.schema_name)
        outcome, active = writer.publish("chemical-change")
        _require(injected and outcome == "published", "Lost acknowledgement was not recovered as published")
        _require(publisher.active_manifest()[0] == active, "Recovered release differs from active pointer")
        _require(publisher.active_gold() == _expected_gold("chemical-change"), "Recovered marts differ from fixtures")
        return {"recovered_manifest_id": active}

    check("lost_activation_acknowledgement_recovers_exact_receipt", lost_ack)

    def stale_writer():
        winner = []

        def submit(statement):
            if not winner and "SELECT candidate.*" in statement and f"MERGE INTO {publisher.state_table}" in statement:
                winner.append(publisher.publish("all-source-change")[1])
            return run_sql(statement)

        stale = DeltaPublication(submit, schema_name=publisher.schema_name)
        try:
            stale.publish("baseline")
        except RuntimeError as error:
            _require("superseded" in str(error), "Stale writer failed for an unexpected reason")
        else:
            raise AssertionError("Stale writer replaced a newer publication")
        _require(winner and publisher.active_manifest()[0] == winner[0], "Winning release was not preserved")
        _require(publisher.active_gold() == _expected_gold("all-source-change"), "Winner marts differ from fixtures")
        return {"winning_manifest_id": winner[0], "interleaving": "second writer commits before first activation"}

    check("stale_writer_cannot_replace_winning_release", stale_writer)

    def rollback():
        outcome, active = publisher.rollback(state["baseline"])
        _require(outcome == "published" and active != state["baseline"], "Rollback did not create an audited release")
        _require(publisher.active_gold() == _expected_gold("baseline"), "Rollback did not restore all seven marts")
        _require(publisher.active_manifest()[1]["rollback_target"] == state["baseline"], "Rollback lineage is missing")
        _require(publisher.rollback(active) == ("unchanged", active), "Repeated current rollback was not unchanged")
        state["restored"] = active
        return {"manifest_id": active, "rollback_target": state["baseline"], "marts_validated": 7}

    check("rollback_revalidates_and_restores_all_marts", rollback)

    def duplicate_pointer():
        damaged = new_publisher()
        damaged.publish("baseline")
        run_sql(f"INSERT INTO {damaged.state_table} SELECT * FROM {damaged.state_table} WHERE kind='active' AND id='slot'")
        try:
            damaged.active_manifest()
        except RuntimeError as error:
            _require("Conflicting" in str(error), "Duplicate pointer failed for an unexpected reason")
        else:
            raise AssertionError("Duplicate active pointer was accepted")
        return {"schema": damaged.schema_name, "result": "duplicate pointer rejected"}

    check("duplicate_active_pointer_fails_closed", duplicate_pointer)

    def corrupt_generation():
        damaged = new_publisher()
        _, manifest_id = damaged.publish("baseline")
        generation_id = damaged.active_manifest()[1]["generations"]["adr"]
        run_sql(f"UPDATE {damaged.generations_table} SET gold_rows='{{}}' WHERE id={literal(generation_id)}")
        try:
            damaged.publish("baseline")
        except RuntimeError as error:
            _require("content identifier" in str(error), "Corruption failed for an unexpected reason")
        else:
            raise AssertionError("Corrupt immutable generation was accepted")
        _require(damaged.active_manifest()[0] == manifest_id, "Corruption recovery moved the pointer")
        return {"schema": damaged.schema_name, "preserved_manifest_id": manifest_id,
                "result": "corrupt generation rejected; namespace retained for inspection"}

    check("corrupt_generation_cannot_be_republished", corrupt_generation)

    def final_snapshot():
        versions = {}
        for table in (publisher.generations_table, publisher.state_table):
            history = run_sql(f"DESCRIBE HISTORY {table} LIMIT 1")
            versions[table] = _bigint_evidence(history, 0, "Missing exact Delta version evidence")
        manifest_id = publisher.active_manifest()[0]
        _require(manifest_id == state["restored"], "Final active release differs from the verified rollback")
        return {"manifest_id": manifest_id, "delta_versions": versions}

    check("retain_final_delta_version_evidence", final_snapshot)
    report.update(status="passed", finished_at_utc=now(), observed_at=now())
    return report
