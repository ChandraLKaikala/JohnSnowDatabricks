"""Exercise the lost-acknowledgement readback using a generated Spark ledger."""

from datetime import datetime, timedelta, timezone

import pytest
from pyspark.sql import SparkSession

from synthetic.delta_publication import DeltaPublication, STATE
from synthetic.publication import encode


def test_lost_acknowledgement_requires_exact_historical_commit(monkeypatch):
    spark = (SparkSession.builder.master("local[1]").appName("Synthetic release receipt readback")
             .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    release = "a" * 32
    attempt_id = "receipt"
    manifest = {"checks": {"adr": {"source_rows": 2}}}
    report = {"scenario": "baseline"}
    manifest_row = ("manifest", release, release, encode(manifest))
    receipt_row = ("attempt", attempt_id, release, encode({**report, "status": "published"}))
    newer_pointer = ("active", "slot", "b" * 32, None)
    committed_at = datetime(2025, 1, 1, tzinfo=timezone.utc)

    def state(*rows):
        schema = "kind string, id string, manifest_id string, payload string, recorded_at timestamp"
        records = [(*row, committed_at) if len(row) == 4 else row for row in rows]
        spark.createDataFrame(records, schema).createOrReplaceTempView("activation_readback_state")

    statements = []

    def read(query):
        assert query.lstrip().startswith("SELECT")
        statements.append(query)
        return spark.sql(query.replace(STATE, "activation_readback_state")).collect()

    publisher = DeltaPublication(read)

    def disconnect(*_):
        raise TimeoutError("Injected lost Delta acknowledgement.")

    monkeypatch.setattr(publisher, "activate", disconnect)
    monkeypatch.setattr(publisher, "finish_attempt", lambda *_: 0)

    def recover():
        return publisher.commit_publication(attempt_id, None, release, manifest, report)

    try:
        state(newer_pointer, manifest_row, receipt_row)
        assert recover() == ("published", release)
        assert len(statements) == 2
        assert spark.table("activation_readback_state").where("kind='active'").first()["manifest_id"] == "b" * 32

        for rows in (
            (receipt_row,),
            (manifest_row, manifest_row, receipt_row),
            (manifest_row, ("manifest", "c" * 32, release, encode(manifest)), receipt_row),
            (("manifest", "c" * 32, release, encode(manifest)), receipt_row),
            (("manifest", release, release, "{}"), receipt_row),
            (("manifest", release, "b" * 32, encode(manifest)), receipt_row),
            (manifest_row, receipt_row, ("attempt", "another_receipt", release, receipt_row[3])),
            (manifest_row, ("attempt", attempt_id, release, '{"status":"published"}')),
            (manifest_row, (*receipt_row, committed_at + timedelta(seconds=1))),
            (manifest_row, (*receipt_row, None)),
            ((*manifest_row, datetime(2999, 1, 1, tzinfo=timezone.utc)),
             (*receipt_row, datetime(2999, 1, 1, tzinfo=timezone.utc))),
        ):
            state(newer_pointer, *rows)
            with pytest.raises(RuntimeError, match="one exact manifest and receipt"):
                recover()
    finally:
        spark.stop()
