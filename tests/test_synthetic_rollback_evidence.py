"""Exercise the historical release reads used by synthetic Delta rollback."""

from datetime import datetime

import pytest
from pyspark.sql import SparkSession

from synthetic.delta_publication import DeltaPublication, STATE
from synthetic.publication import VERSIONS, build_marts, encode, fingerprint, fixture, normalize


def test_rollback_rejects_damaged_receipt_and_manifest_before_attempt(monkeypatch):
    spark = (SparkSession.builder.master("local[1]").appName("Synthetic rollback evidence")
             .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    release = "c" * 32
    prior = "d" * 32
    receipt_id = "e" * 32
    stamp = datetime(2026, 12, 10)
    generations = {}
    generation_ids = {}
    for source, records in fixture("baseline").items():
        silver = normalize(source, records)
        candidate = {"source": source, "fingerprint": fingerprint(records), "transform_version": VERSIONS[source],
                     "silver_rows": encode(silver), "gold_rows": encode(build_marts(source, silver))}
        generation_id = fingerprint([candidate])
        generations[generation_id] = candidate
        generation_ids[source] = generation_id

    manifest = ("manifest", release, release, encode({"scenario": "baseline", "generations": generation_ids}), stamp)
    wrong_contract = ("manifest", release, release, encode({
        "scenario": "baseline", "generations": generation_ids,
        "contracts": {name: ["f" * 64, VERSIONS[name]] for name in VERSIONS},
    }), stamp)
    receipt = ("attempt", receipt_id, release, '{"status":"published","scenario":"baseline"}', stamp)
    schema = "kind string, id string, manifest_id string, payload string, recorded_at timestamp"
    publisher = DeltaPublication(lambda sql: spark.sql(sql.replace(STATE, "synthetic_rollback_fixture")).collect())
    monkeypatch.setattr(publisher, "active_manifest", lambda: (prior, {
        "scenario": "baseline", "generations": generation_ids,
    }))
    monkeypatch.setattr(publisher, "generation", generations.__getitem__)
    attempts, commits = [], []
    monkeypatch.setattr(publisher, "start_attempt", lambda *args: attempts.append(args))
    monkeypatch.setattr(publisher, "commit_publication", lambda *args: commits.append(args) or ("published", args[2]))

    try:
        for damaged in (
            [wrong_contract, receipt],
            [manifest, ("manifest", prior, release, manifest[3], stamp), receipt],
            [("manifest", prior, release, manifest[3], stamp), receipt],
            [("manifest", release, None, manifest[3], stamp), receipt],
            [("manifest", release, prior, manifest[3], stamp), receipt],
            [manifest, ("attempt", receipt_id, release, '{"status":"published","scenario":"label-change"}', stamp)],
            [manifest, ("attempt", receipt_id, release, '{"status":"published","scenario":"baseline","scenario":"baseline"}', stamp)],
            [manifest, ("attempt", "", release, receipt[3], stamp)],
            [manifest, (*receipt[:-1], None)],
            [manifest, (*receipt[:-1], datetime(2026, 12, 11))],
            [(*manifest[:-1], datetime(2999, 1, 1)), (*receipt[:-1], datetime(2999, 1, 1))],
            [manifest, receipt, ("manifest", release, prior, manifest[3], stamp)],
        ):
            spark.createDataFrame(damaged, schema).createOrReplaceTempView("synthetic_rollback_fixture")
            with pytest.raises(RuntimeError, match="Rollback target"):
                publisher.rollback(release)
            assert attempts == commits == []

        spark.createDataFrame([manifest, receipt], schema).createOrReplaceTempView("synthetic_rollback_fixture")
        outcome, new_release = publisher.rollback(release)
        assert outcome == "published" and new_release not in {release, prior}
        [(_, baseline, _, result, report)] = commits
        assert baseline == prior and report["rollback_target"] == release
        assert sum(check["gold_marts_validated"] for check in result["checks"].values()) == 7
        assert len(attempts) == 1
    finally:
        spark.stop()
