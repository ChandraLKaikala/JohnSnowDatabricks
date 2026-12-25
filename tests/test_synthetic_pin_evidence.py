"""Exercise the Databricks repin verification query on generated Spark data."""

from datetime import datetime
import re

import pytest
from pyspark.sql import SparkSession

from synthetic import dashboard_pin


def test_repin_requires_exact_manifest_and_timestamped_receipt(tmp_path, monkeypatch):
    spark = (SparkSession.builder.master("local[1]").appName("Synthetic dashboard repin")
             .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    release = "c" * 32
    stamp = datetime(2026, 12, 10)
    manifest = ("manifest", release, release, '{"scenario":"baseline"}', stamp)
    receipt = ("attempt", "a" * 32, release, '{"status":"published","scenario":"baseline"}', stamp)
    schema = "kind string, id string, manifest_id string, payload string, recorded_at timestamp"
    target = tmp_path / "synthetic.json"
    original = dashboard_pin.DASHBOARD.read_bytes()

    def execute(method, endpoint, body):
        assert (method, endpoint) == ("post", dashboard_pin.STATEMENTS)
        assert body["parameters"] == [{"name": "publication_id", "value": release, "type": "STRING"}]
        sql = body["statement"].replace("workspace.drugsafety360_synthetic.publication_state", "publication_fixture")
        [result] = spark.sql(sql, args={"publication_id": release}).collect()
        return {"statement_id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
                "status": {"state": "SUCCEEDED"},
                "manifest": {"truncated": False, "total_row_count": 1, "total_chunk_count": 1},
                "result": {"data_array": [list(result)]}}

    try:
        monkeypatch.setattr(dashboard_pin, "cli_api", execute)
        for invalid_rows in (
            [manifest, ("manifest", "d" * 32, *manifest[2:]), receipt],
            [("manifest", release, None, manifest[3], stamp), receipt],
            [("manifest", release, "d" * 32, manifest[3], stamp), receipt],
            [("manifest", release, release, None, stamp), receipt],
            [manifest, (*receipt[:-1], None)],
            [manifest, ("attempt", "", *receipt[2:])],
            [manifest, (*receipt[:3], '{"status":"published","scenario":"label-change"}', stamp)],
            [manifest, ("manifest", release, None, None, stamp), receipt],
            [manifest, receipt, (receipt[0], "b" * 32, *receipt[2:-1], None)],
            [(*manifest[:-1], None), receipt],
            [manifest, (*receipt[:-1], datetime(2026, 12, 11))],
            [(*manifest[:3], '{"scenario":"unreviewed"}', stamp),
             (*receipt[:3], '{"status":"published","scenario":"unreviewed"}', stamp)],
            [(*manifest[:-1], datetime(2999, 1, 1)), (*receipt[:-1], datetime(2999, 1, 1))],
        ):
            target.write_bytes(original)
            spark.createDataFrame(invalid_rows, schema).createOrReplaceTempView("publication_fixture")
            with pytest.raises(ValueError, match="incomplete evidence|exactly one"):
                dashboard_pin.pin_dashboard(target, "warehouse", release)
            assert target.read_bytes() == original

        spark.createDataFrame([manifest, receipt], schema).createOrReplaceTempView("publication_fixture")
        dashboard_pin.pin_dashboard(target, "warehouse", release)
        assert re.findall(r"manifest.id = '([0-9a-f]{32})'", target.read_text()) == [release] * 3
    finally:
        spark.stop()
