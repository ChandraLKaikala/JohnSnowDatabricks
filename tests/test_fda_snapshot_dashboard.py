"""Exercise both dashboard datasets on a local Spark Gold fixture."""

import json
from pathlib import Path

import pytest
from pyspark.sql import SparkSession


DASHBOARD = json.loads((Path(__file__).resolve().parents[1] / "public_data/fda_labels.lvdash.json").read_text())
CURRENT_DATASETS = {
    reference["query"]["datasetName"]
    for item in DASHBOARD["pages"][0]["layout"]
    for reference in item["widget"].get("queries", [])
}
QUERIES = {
    dataset["name"]: "".join(dataset["queryLines"]).replace("`workspace`.`drugsafety360_public`.`gold`", "fixture_gold")
    for dataset in DASHBOARD["datasets"] if dataset["name"] in CURRENT_DATASETS
}


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[1]").appName("FDA snapshot dashboard")
               .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    try:
        yield session
    finally:
        session.stop()


FIRST = ("2026-12-07", "2026-12-13", 7, 2, "2026-09-28", "2026-12-20", "2026-12-24", "2026-12-24 14:17:19")
LAST = ("2026-12-14", "2026-12-20", 4, 1, *FIRST[4:])


def install(spark, rows):
    spark.createDataFrame(rows, "week_start STRING, week_end STRING, indexed_label_records BIGINT, "
                          "effective_days BIGINT, coverage_start STRING, coverage_end STRING, "
                          "source_last_updated STRING, observed_at STRING").createOrReplaceTempView("fixture_gold")


def test_freshness_label_and_sparse_week_totals(spark):
    install(spark, [LAST, FIRST])
    summary, = spark.sql(QUERIES["label_window"]).collect()
    assert (summary.weeks_with_matches, summary.indexed_label_records) == (2, 11)
    widget = next(e["widget"] for e in DASHBOARD["pages"][0]["layout"] if e["widget"]["name"] == "freshness")
    shown = {c["displayName"]: summary[c["fieldName"]] for c in widget["spec"]["encodings"]["columns"]}
    assert shown["Snapshot first seen"] == FIRST[-1]
    assert shown["FDA index updated"] == FIRST[-2]
    assert [r.indexed_label_records for r in spark.sql(QUERIES["effective_weeks"]).collect()] == [7, 4]


@pytest.mark.parametrize("rows", [
    [], [FIRST, FIRST], [FIRST, (*LAST[:-1], "2026-12-25 10:00:00")],
    [FIRST, (*LAST[:-1], None)], [FIRST, (*LAST[:2], None, *LAST[3:])],
])
def test_missing_or_conflicting_gold_cannot_supply_window_metrics(spark, rows):
    install(spark, rows)
    for query in QUERIES.values():
        assert spark.sql(query).collect() == []
