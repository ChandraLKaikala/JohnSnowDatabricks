"""Lakeview widget wiring for filters on generated association details."""

import copy
from datetime import datetime
import json
import re

import pytest
from pyspark.sql import SparkSession

from synthetic.dashboard_pin import DASHBOARD, pin_definition


def test_native_filters_bind_to_product_and_substance_on_only_the_detail_dataset():
    definition = json.loads(DASHBOARD.read_text())
    [page] = definition["pages"]
    layout = {tile["widget"]["name"]: tile for tile in page["layout"]}
    detail = layout["change_details"]
    [detail_query] = detail["widget"]["queries"]
    detail_fields = {field["name"] for field in detail_query["query"]["fields"]}
    assert detail_query["query"]["datasetName"] == "change_details"
    assert {tile["widget"]["name"] for tile in layout.values()
            if tile["widget"].get("spec", {}).get("widgetType") == "filter-multi-select"} == {
                "filter_product", "filter_substance",
            }

    for field in ("product", "substance"):
        filter_name = f"filter_{field}"
        filter_tile = layout[filter_name]
        widget = filter_tile["widget"]
        [encoding] = widget["spec"]["encodings"]["fields"]
        [query] = widget["queries"]
        assert widget["spec"]["version"] == 2
        assert encoding["queryName"] == query["name"] == filter_name
        assert encoding["fieldName"] == field and field in detail_fields
        assert query["query"]["datasetName"] == detail_query["query"]["datasetName"]
        assert query["query"]["disaggregated"] is False
        assert query["query"]["fields"] == [
            {"name": field, "expression": f"`{field}`"},
            {"name": f"{field}_associativity", "expression": "COUNT_IF(`associative_filter_predicate_group`)"},
        ]
        area = filter_tile["position"]
        assert area["y"] + area["height"] <= detail["position"]["y"]

    for tile in page["layout"]:
        widget = tile["widget"]
        if widget["name"] in {"change_details", "filter_product", "filter_substance"}:
            continue
        assert all(query["query"]["datasetName"] != "change_details" for query in widget.get("queries", []))


def test_repin_preserves_controls_and_keeps_every_dataset_on_the_same_release():
    definition = json.loads(DASHBOARD.read_text())
    original_pages = copy.deepcopy(definition["pages"])
    original_queries = ["".join(dataset["queryLines"]) for dataset in definition["datasets"]]
    assert all(set(re.findall(r"\bworkspace\.[a-z0-9_.]+", sql)) == {
        "workspace.drugsafety360_synthetic.publication_state"
    } for sql in original_queries)
    pinned = pin_definition(definition, "1" * 32)
    assert pinned["pages"] == original_pages
    assert all(f"manifest.id = '{'1' * 32}'" in "".join(dataset["queryLines"])
               for dataset in pinned["datasets"])


def test_saved_datasets_require_unique_manifest_and_published_receipt(spark):
    """Execute the persisted Lakeview reads against a generated Spark relation."""
    definition = json.loads(DASHBOARD.read_text())
    release = re.search(r"manifest.id = '([0-9a-f]{32})'", definition["datasets"][0]["queryLines"][0])[1]
    stamp = datetime(2026, 12, 10)
    record = ("manifest", release, release, json.dumps({
        "scenario": "label-change",
        "change_details": [{"kind": "added", "product": "Example", "substance": "Substance"}],
    }), stamp)
    receipt = ("attempt", "a" * 32, release, '{"status":"published"}', stamp)
    sql_statements = [
        "".join(dataset["queryLines"]).replace("workspace.drugsafety360_synthetic.publication_state", "fixture_publication")
        for dataset in definition["datasets"]
    ]

    def result_counts(rows):
        spark.createDataFrame(rows, "kind string, id string, manifest_id string, payload string, recorded_at timestamp"
                              ).createOrReplaceTempView("fixture_publication")
        return [spark.sql(statement).count() for statement in sql_statements]

    assert result_counts([record, receipt]) == [1, 1, 1]
    assert result_counts([record, record, receipt]) == [0, 0, 0]
    competing_manifest = (*record[:3], '{"scenario":"different"}', record[-1])
    assert result_counts([record, competing_manifest, receipt]) == [0, 0, 0]
    assert result_counts([record, (record[0], record[1], None, *record[3:]), receipt]) == [0, 0, 0]
    competing_receipt = (receipt[0], "b" * 32, *receipt[2:])
    assert result_counts([record, receipt, competing_receipt]) == [0, 0, 0]


@pytest.fixture
def spark():
    session = (SparkSession.builder.master("local[1]").appName("Synthetic dashboard evidence")
               .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    try:
        yield session
    finally:
        session.stop()
