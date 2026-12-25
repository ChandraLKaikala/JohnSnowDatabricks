"""Execute the diagnostic against generated Spark temp views without writing Delta."""

from datetime import datetime

import pytest
from pyspark.sql import SparkSession

from synthetic.delta_publication import GENERATIONS, STATE
from synthetic.pointer_recovery import recovery_evidence
from synthetic.publication import VERSIONS, build_marts, encode, fingerprint, fixture, normalize


def test_read_only_recovery_verifies_explicit_release_with_broken_pointer():
    spark = SparkSession.builder.master("local[1]").appName("Synthetic pointer diagnosis").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    spark.conf.set("spark.sql.shuffle.partitions", "1")
    target, other = "a" * 32, "b" * 32
    generations = {}
    candidates = []
    for source, records in fixture("baseline").items():
        silver = normalize(source, records)
        generation = dict(
            source=source, fingerprint=fingerprint(records), transform_version=VERSIONS[source],
            silver_rows=encode(silver), gold_rows=encode(build_marts(source, silver)),
        )
        generations[source] = fingerprint([generation])
        candidates.append((generations[source], *generation.values()))
    manifest = ("manifest", target, target, encode({"scenario": "baseline", "generations": generations}))
    receipt = ("attempt", "c" * 32, target, '{"status":"published","scenario":"baseline"}')

    def state(*rows):
        stamp = datetime(2026, 12, 10)
        stamped = [(*row, stamp) if len(row) == 4 else row for row in rows]
        spark.createDataFrame(
            stamped, "kind string, id string, manifest_id string, payload string, recorded_at timestamp",
        ).createOrReplaceTempView("recovery_state")

    def set_candidates(rows):
        schema = "id string, source string, fingerprint string, transform_version string, silver_rows string, gold_rows string"
        spark.createDataFrame(rows, schema).createOrReplaceTempView("recovery_candidates")

    def read(query):
        assert query.lstrip().startswith("SELECT")
        return spark.sql(query.replace(STATE, "recovery_state").replace(GENERATIONS, "recovery_candidates")).collect()

    try:
        set_candidates(candidates)
        state(manifest, receipt)
        missing = recovery_evidence(read, target)
        assert missing == {"pointer_state": "missing", "active_rows_observed_up_to_three": 0,
                           "verified_release_id": target, "marts_verified": 7}

        state(manifest, receipt, ("active", "slot", target, None), ("active", "slot", other, None))
        duplicate = recovery_evidence(read, target)
        assert duplicate["pointer_state"] == "duplicate_or_conflicting"
        assert duplicate["active_rows_observed_up_to_three"] == 2
        assert spark.table("recovery_state").where("kind = 'active'").count() == 2

        state(manifest, receipt, ("active", "slot", target, "unexpected"))
        assert recovery_evidence(read, target)["pointer_state"] == "malformed"

        stale = datetime(2026, 12, 9, 23, 59, 59, 999999)
        state(manifest, receipt, ("active", "slot", target, None, stale))
        assert recovery_evidence(read, target)["pointer_state"] == "malformed"

        future = datetime(2999, 1, 1)
        state((*manifest, future), (*receipt, future))
        with pytest.raises(RuntimeError, match="identity is invalid"):
            recovery_evidence(read, target)
        state(manifest, receipt, ("active", "slot", target, None, future))
        assert recovery_evidence(read, target)["pointer_state"] == "malformed"

        state(manifest, receipt, ("attempt", "open", other, '{"status":"started"}'))
        with pytest.raises(RuntimeError, match="Open or unreadable"):
            recovery_evidence(read, target)

        state(manifest, receipt, ("attempt", "repeat", target, '{"status":"published"}'))
        with pytest.raises(RuntimeError, match="one successful receipt"):
            recovery_evidence(read, target)

        state(manifest, ("manifest", other, target, manifest[3]), receipt)
        with pytest.raises(RuntimeError, match="one manifest"):
            recovery_evidence(read, target)

        state(("manifest", target, other, manifest[3]), receipt)
        with pytest.raises(RuntimeError, match="identity is invalid"):
            recovery_evidence(read, target)

        for invalid in ((*receipt, None), (*receipt, datetime(2026, 12, 11))):
            state(manifest, invalid)
            with pytest.raises(RuntimeError, match="identity is invalid"):
                recovery_evidence(read, target)

        state(manifest, ("attempt", receipt[1], target, '{"status":"published","scenario":"label-change"}'))
        with pytest.raises(RuntimeError, match="does not match the recorded scenario"):
            recovery_evidence(read, target)

        invalid = encode({"scenario": "baseline", "generations": generations, "contracts": {}})
        state(("manifest", target, target, invalid), receipt)
        with pytest.raises(RuntimeError, match="inconsistent manifest contract"):
            recovery_evidence(read, target)

        state(manifest, receipt)
        set_candidates(candidates + [candidates[0]])
        with pytest.raises(RuntimeError, match="Duplicate immutable"):
            recovery_evidence(read, target)

        state(manifest, receipt)
        set_candidates(candidates[1:])
        with pytest.raises(RuntimeError, match="generation is missing"):
            recovery_evidence(read, target)
        set_candidates(candidates)

        snapshots = 0

        def moving_pointer(query):
            nonlocal snapshots
            if 'recovery_candidates' not in query and STATE in query:
                snapshots += 1
                if snapshots == 2:
                    state(manifest, receipt, ("active", "slot", other, None))
            return read(query)

        with pytest.raises(RuntimeError, match="evidence changed"):
            recovery_evidence(moving_pointer, target)
    finally:
        spark.stop()


def test_recovery_validates_release_and_generated_schema_before_querying():
    def unexpected(_):
        pytest.fail("Invalid input must fail before SQL")

    for release, schema in (("wrong", "workspace.drugsafety360_synthetic"),
                            ("a" * 32, "workspace.drugsafety360_gold")):
        with pytest.raises(ValueError):
            recovery_evidence(unexpected, release, schema_name=schema)


def test_recovery_rejects_different_instants_with_the_same_local_clock(monkeypatch):
    spark = SparkSession.builder.master("local[1]").appName("Synthetic recovery time").getOrCreate()
    target = "a" * 32
    from synthetic import pointer_recovery

    def unexpected(*_):
        pytest.fail("Mismatched publication instants must be rejected before reading a generation")

    monkeypatch.setattr(pointer_recovery.DeltaPublication, "verified_generation", unexpected)
    payload = encode({"scenario": "baseline", "generations": dict(zip(VERSIONS, [c * 64 for c in "abc"]))})
    old_zone = spark.conf.get("spark.sql.session.timeZone")
    try:
        spark.conf.set("spark.sql.session.timeZone", "America/New_York")
        spark.sql(f"""
            SELECT 'manifest' AS kind, '{target}' AS id, '{target}' AS manifest_id, '{payload}' AS payload,
                   TIMESTAMP '2025-11-02 05:30:00Z' AS recorded_at
            UNION ALL
            SELECT 'attempt', '{"b"*32}', '{target}', '{{"status":"published","scenario":"baseline"}}',
                   TIMESTAMP '2025-11-02 06:30:00Z'
        """).createOrReplaceTempView("recovery_overlap")
        with pytest.raises(RuntimeError, match="identity is invalid"):
            recovery_evidence(lambda sql: spark.sql(sql.replace(STATE, "recovery_overlap")).collect(), target)
    finally:
        spark.conf.set("spark.sql.session.timeZone", old_zone)
        spark.stop()
