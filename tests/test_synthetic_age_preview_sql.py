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
        assert statement.lstrip().startswith(("SELECT", "WITH"))
        # Supply a generated history snapshot in place of native Delta time travel.
        old_snapshot = f"{GENERATIONS}\n                TIMESTAMP AS OF current_timestamp() - INTERVAL 48 HOURS"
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
