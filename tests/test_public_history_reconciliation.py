"""Run the publisher's preflight and readback SQL on local generated rows."""
from datetime import date, datetime, timezone
import re
from unittest.mock import Mock

import pytest
from pyspark.sql import SparkSession

from public_data import publish_history as publisher


def history_queries(monkeypatch, tmp_path):
    marker = publisher.MARKER
    queries = Mock(side_effect=[
        [], [[marker]], [], [[marker, "MANAGED"]], [[marker, "DELTA", "MANAGED"]],
        [["2", "2", "5", "0", "1", "2025-01-01", "1", "7"]],
        [["2", "2", "2025-01-01", "0"]], [], [["2", "2", "0"]],
    ])
    monkeypatch.setattr(publisher.refresh, "statement", queries)
    monkeypatch.setattr(publisher, "files_request", Mock())
    monkeypatch.setattr(publisher.history, "coverage_dates", lambda _: (date(2025, 1, 1),) * 2)
    monkeypatch.setenv("GITHUB_RUN_ID", "42")
    monkeypatch.setenv("GITHUB_RUN_ATTEMPT", "1")
    batch = tmp_path / "fixture.parquet"
    batch.write_bytes(b"PAR1fixturePAR1")
    publisher.publish(batch, "a" * 40, publisher.file_digest(batch), datetime.now(timezone.utc).isoformat())
    table = f"{publisher.refresh.SCHEMA}_history.{publisher.TABLE}"
    for index in (6, 8):
        sql = queries.call_args_list[index].args[0]
        yield re.sub(r"read_files\('[^']+', format => 'parquet'\)", "incoming", sql).replace(table, "stored")


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[1]").appName("History reconciliation")
               .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    try:
        yield session
    finally:
        session.stop()


@pytest.mark.parametrize("extra", ["'unexpected'", "CAST(NULL AS STRING)", None])
def test_history_proof_accounts_for_every_dashboard_row(monkeypatch, tmp_path, spark, extra):
    preflight, readback = history_queries(monkeypatch, tmp_path)
    spark.sql("""CREATE OR REPLACE TEMP VIEW incoming AS SELECT
        '2025-01-01:HUMAN OTC DRUG' source_key, DATE '2025-01-01' effective_date,
        'HUMAN OTC DRUG' product_type, 7L indexed_label_records, DATE '2025-01-02' source_last_updated""")
    spark.sql("""CREATE OR REPLACE TEMP VIEW complete AS SELECT *, repeat('1', 64) history_id,
        repeat('2', 40) source_revision, TIMESTAMP '2025-01-02 00:00:00Z' ingested_at FROM incoming""")
    if extra:
        spark.sql(f"""CREATE OR REPLACE TEMP VIEW stored AS SELECT * FROM complete
            UNION ALL SELECT {extra}, effective_date, product_type, indexed_label_records, source_last_updated,
            history_id, source_revision, ingested_at FROM complete""")
        assert tuple(spark.sql(preflight, args={"observed": "2025-01-03T12:00:00+00:00"}).first())[:2] == (2, 1)
        assert tuple(spark.sql(readback).first()) != (1, 1, 0)
    else:
        spark.sql("CREATE OR REPLACE TEMP VIEW stored AS SELECT * FROM complete")
        assert tuple(spark.sql(readback).first()) == (1, 1, 0)
        spark.sql("""CREATE OR REPLACE TEMP VIEW stored AS SELECT source_key, effective_date, product_type,
            indexed_label_records, source_last_updated, history_id, source_revision,
            TIMESTAMP '2025-01-01 23:59:59Z' ingested_at FROM complete""")
        assert tuple(spark.sql(readback).first()) == (1, 1, 1)


def test_preflight_rejects_invalid_lineage_and_late_writes_before_replacement(monkeypatch, tmp_path, spark):
    preflight, _ = history_queries(monkeypatch, tmp_path)
    spark.sql("""CREATE OR REPLACE TEMP VIEW incoming AS SELECT
        '2025-01-01:HUMAN OTC DRUG' source_key, DATE '2025-01-01' effective_date,
        'HUMAN OTC DRUG' product_type, 7L indexed_label_records, DATE '2025-01-02' source_last_updated""")
    for count, stamp, digest, revision, conflicts in [
        (6, "2025-01-02 11:59:59", "1" * 64, "2" * 40, 0),
        (6, "2025-01-02 12:00:00", "1" * 64, "2" * 40, 1),
        (6, "2025-01-02 12:00:01", "1" * 64, "2" * 40, 1),
        (7, "2025-01-02 12:00:01", "1" * 64, "2" * 40, 0),
        (6, "2025-01-01 23:59:59", "1" * 64, "2" * 40, 1),
        (6, "2025-01-02 11:59:59", "broken", "2" * 40, 1),
        (6, "2025-01-02 11:59:59", "1" * 64, "bad", 1),
    ]:
        spark.sql(f"""CREATE OR REPLACE TEMP VIEW stored AS SELECT
            source_key, effective_date, product_type, {count}L indexed_label_records, source_last_updated,
            '{digest}' history_id, '{revision}' source_revision, TIMESTAMP '{stamp}Z' ingested_at FROM incoming""")
        row = spark.sql(preflight, args={"observed": "2025-01-02T12:00:00+00:00"}).first()
        assert tuple(row) == (1, 1, "2025-01-02", conflicts)
