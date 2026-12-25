"""Exercise the read-only age eligibility SQL over generated Spark snapshots."""

from datetime import datetime
import json

from pyspark.sql import SparkSession
import pytest

from synthetic.delta_publication import DeltaPublication, GENERATIONS, STATE
from synthetic.publication import VERSIONS


def test_age_preview_rejects_changed_or_ambiguous_immutable_evidence():
    spark = (SparkSession.builder.master("local[1]").appName("Synthetic retention preview")
             .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    identities = {source: str(index + 1) * 64 for index, source in enumerate(VERSIONS)}
    release_id = "1" * 32
    manifest = ("manifest", release_id, release_id, json.dumps({"scenario": "baseline", "generations": identities}))
    active = ("active", "slot", release_id, None)
    receipt = ("attempt", "2" * 32, release_id, '{"status":"published","scenario":"baseline"}')

    def set_state(*rows):
        rows = [(*row, datetime(2025, 1, 1)) for row in rows]
        schema = "kind string, id string, manifest_id string, payload string, recorded_at timestamp"
        spark.createDataFrame(rows, schema).createOrReplaceTempView("synthetic_release_state")

    def generation(identifier, gold="{}"):
        return identifier, "adr", "fingerprint", "1", "{}", gold

    def set_generations(name, rows):
        schema = "id string, source string, fingerprint string, transform_version string, silver_rows string, gold_rows string"
        spark.createDataFrame(rows, schema).createOrReplaceTempView(name)

    def execute(statement):
        if statement.startswith("DESCRIBE HISTORY"):
            return [("22", "2026-12-10T08:23:22.420Z")]
        if statement.startswith("SELECT unix_micros"):
            return [["1798000000000000"]]
        assert statement.lstrip().startswith(("SELECT", "WITH"))
        # Supply a generated history snapshot in place of native Delta time travel.
        old_snapshot = f"{GENERATIONS}\n                VERSION AS OF 22"
        return spark.sql(statement.replace(old_snapshot, "synthetic_old_generations")
                         .replace(GENERATIONS, "synthetic_generations")
                         .replace(STATE, "synthetic_release_state")).collect()

    try:
        valid = generation("a" * 64)
        changed = generation("b" * 64)
        duplicate_old = generation("c" * 64)
        duplicate_current = generation("d" * 64)
        recent = generation("e" * 64)
        referenced = generation(identities["adr"])
        set_state(active, manifest, receipt)
        set_generations("synthetic_generations", [valid, changed, duplicate_old, duplicate_current,
                                                 generation(duplicate_current[0], '{"changed":true}'), recent, referenced])
        set_generations("synthetic_old_generations", [valid, generation(changed[0], '{"changed":true}'),
                                                     duplicate_old, generation(duplicate_old[0], '{"changed":true}'),
                                                     duplicate_current, referenced])
        preview = DeltaPublication(execute)
        assert preview.unreferenced_generations(minimum_age_hours=48) == [valid[0]]

        for payload in ('{"status":"future_state"}', '{"status":"started"}', '{"status":null}'):
            set_state(active, manifest, receipt, ("attempt", "unknown", None, payload))
            with pytest.raises(RuntimeError, match="invalid manifest history"):
                preview.unreferenced_generations(minimum_age_hours=48)

        missing_identity = ("manifest", "3" * 32, None, manifest[3])
        mismatched_identity = ("manifest", "4" * 32, "5" * 32, manifest[3])
        malformed_identity = ("manifest", "not-a-release", "not-a-release", manifest[3])
        for bad_state in (missing_identity, mismatched_identity, malformed_identity):
            set_state(active, manifest, receipt, bad_state)
            with pytest.raises(RuntimeError, match="invalid manifest history"):
                preview.unreferenced_generations(minimum_age_hours=48)

        reused = dict.fromkeys(identities, valid[0])
        bad_history = ("manifest", "2" * 32, None, json.dumps({"generations": reused}))
        set_state(active, manifest, receipt, bad_history)
        with pytest.raises(RuntimeError, match="invalid manifest history"):
            preview.unreferenced_generations(minimum_age_hours=48)
    finally:
        spark.stop()


@pytest.fixture(scope="module")
def preview_session():
    session = (SparkSession.builder.master("local[1]").appName("Synthetic historical retention evidence")
               .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    try:
        yield session
    finally:
        session.stop()


@pytest.mark.parametrize("case", [
    "valid", "hidden_reference", "missing_manifest", "missing_receipt", "duplicate_receipt",
    "skew", "scenario", "ambiguous_status", "changed_slot", "vanished_active_release", "empty", "new_history",
])
def test_retained_releases_must_have_unambiguous_evidence(preview_session, case):
    spark = preview_session
    latest, earlier = "a" * 32, "b" * 32
    refs = {source: str(index + 1) * 64 for index, source in enumerate(VERSIONS)}
    candidate = "c" * 64
    stamp = datetime(2025, 1, 1)
    payload = json.dumps({"scenario": "baseline", "generations": refs})
    published = '{"status":"published","scenario":"baseline"}'
    rows = [
        ("active", "slot", latest, None, stamp),
        ("manifest", latest, latest, payload, stamp),
        ("attempt", "d" * 32, latest, published, stamp),
    ]
    historical = payload
    if case == "hidden_reference":
        shadow = json.dumps({**refs, "adr": candidate})
        historical = payload[:-1] + ',"generations":' + shadow + '}'
    if case != "missing_manifest":
        rows.append(("manifest", earlier, earlier, historical, stamp))
    if case != "missing_receipt":
        evidence = published.replace("baseline", "label-change") if case == "scenario" else published
        receipt_at = stamp.replace(microsecond=1) if case == "skew" else stamp
        rows.append(("attempt", "e" * 32, earlier, evidence, receipt_at))
    if case == "duplicate_receipt":
        rows.append(("attempt", "f" * 32, earlier, published, stamp))
    if case == "ambiguous_status":
        rows.append(("attempt", "f" * 32, earlier, '{"status":"failed","status":"started"}', stamp))

    schema = "kind string, id string, manifest_id string, payload string, recorded_at timestamp"
    spark.createDataFrame(rows, schema).createOrReplaceTempView("preview_state")
    spark.createDataFrame([(candidate, "adr", "fingerprint", "1", "{}", "{}")],
                          "id string, source string, fingerprint string, transform_version string,"
                          " silver_rows string, gold_rows string").createOrReplaceTempView("preview_generations")

    def execute(sql):
        if sql.startswith("DESCRIBE HISTORY"):
            return [(7, datetime(2026, 1, 1))]
        if sql.startswith("SELECT unix_micros"):
            return [[1735689600000000]]
        assert sql.lstrip().startswith(("SELECT", "WITH"))
        if case == "changed_slot" and sql.lstrip().startswith("WITH"):
            spark.createDataFrame([("active", "slot", earlier, None, stamp), *rows[1:]], schema
                                  ).createOrReplaceTempView("preview_state")
        if case == "vanished_active_release" and sql.lstrip().startswith("WITH"):
            spark.createDataFrame([rows[0], *rows[3:]], schema).createOrReplaceTempView("preview_state")
        if case in ("empty", "new_history"):
            # An empty slot is only valid before the first publication.
            history = rows[1:] if case == "new_history" and sql.lstrip().startswith("WITH") else []
            spark.createDataFrame([("active", "slot", None, None, stamp), *history], schema
                                  ).createOrReplaceTempView("preview_state")
        snapshot = f"{GENERATIONS}\n                TIMESTAMP AS OF timestamp_micros(1735689600000000)"
        return spark.sql(sql.replace(snapshot, "preview_generations").replace(
            GENERATIONS, "preview_generations").replace(STATE, "preview_state")).collect()

    preview = DeltaPublication(execute)
    if case in ("valid", "empty"):
        assert preview.unreferenced_generations(minimum_age_hours=48) == [candidate]
        assert preview.unreferenced_generations() == [candidate]
    else:
        with pytest.raises(RuntimeError, match="invalid manifest history"):
            preview.unreferenced_generations(minimum_age_hours=48)
