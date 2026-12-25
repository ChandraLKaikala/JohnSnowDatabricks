"""Lakeview widget wiring for filters on generated association details."""

import copy
from datetime import datetime
import json
import re

import pytest
from pyspark.sql import SparkSession

from synthetic.dashboard_pin import DASHBOARD, pin_definition
from synthetic.publication import fingerprint, fixture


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
    release = re.search(r"manifest.id = '([0-9a-f]{32})'", "".join(definition["datasets"][0]["queryLines"]))[1]
    stamp = datetime(2026, 12, 10)
    record = ("manifest", release, release, json.dumps({
        "scenario": "label-change",
        "change_details": [{"kind": "added", "product": "Example", "substance": "Substance"}],
    }), stamp)
    receipt = ("attempt", "a" * 32, release, '{"status":"published","scenario":"label-change"}', stamp)
    sql_statements = [
        "".join(dataset["queryLines"]).replace("workspace.drugsafety360_synthetic.publication_state", "fixture_publication")
        for dataset in definition["datasets"]
    ]

    def result_counts(rows):
        spark.createDataFrame(rows, "kind string, id string, manifest_id string, payload string, recorded_at timestamp"
                              ).createOrReplaceTempView("fixture_publication")
        return [spark.sql(statement).count() for statement in sql_statements]

    assert result_counts([record, receipt]) == [1, 1, 1]
    alias = ("manifest", "d" * 32, *record[2:])
    assert result_counts([record, alias, receipt]) == [0, 0, 0]
    assert result_counts([record, record, receipt]) == [0, 0, 0]
    competing_manifest = (*record[:3], '{"scenario":"different"}', record[-1])
    assert result_counts([record, competing_manifest, receipt]) == [0, 0, 0]
    assert result_counts([record, (record[0], record[1], None, *record[3:]), receipt]) == [0, 0, 0]
    for invalid in ((*receipt[:3], '{"status":"published","scenario":"baseline"}', stamp),
                    ("attempt", "", *receipt[2:]), (*receipt[:-1], None)):
        assert result_counts([record, invalid]) == [0, 0, 0]
    competing_receipt = (receipt[0], "b" * 32, *receipt[2:])
    assert result_counts([record, receipt, competing_receipt]) == [0, 0, 0]


def test_freshness_distinguishes_source_change_from_migration_and_rollback(spark):
    definition = json.loads(DASHBOARD.read_text())
    query_lines = definition["datasets"][0]["queryLines"]
    pinned_id = re.search(r"manifest.id = '([0-9a-f]{32})'", "".join(query_lines))[1]
    baseline_id, changed_id, migrated_id, later_id = (value * 32 for value in "abcd")

    def time(hour):
        return datetime(2026, 12, 10, hour)

    def manifest(release, scenario, hour, transform="v1"):
        contracts = {source: [fingerprint(rows), transform] for source, rows in fixture(scenario).items()}
        return "manifest", release, release, json.dumps({"scenario": scenario, "contracts": contracts}), time(hour)

    def attempt(release, hour, status="published", **metadata):
        scenario = "baseline" if release in (baseline_id, pinned_id) else "label-change"
        return ("attempt", f"{hour:032x}", release,
                json.dumps({"status": status, "scenario": scenario, **metadata}), time(hour))

    rows = [
        manifest(baseline_id, "baseline", 1), attempt(baseline_id, 1),
        attempt(baseline_id, 2, "unchanged"),
        manifest(changed_id, "label-change", 3), attempt(changed_id, 3),
        attempt(changed_id, 4, "repaired"),
        manifest(migrated_id, "label-change", 5, transform="v2"),
        attempt(migrated_id, 5, migrated_from=changed_id),
        attempt(migrated_id, 6, "unchanged"),
        attempt(migrated_id, 7, "failed"),
        manifest(pinned_id, "baseline", 8), attempt(pinned_id, 8, rollback_target=baseline_id),
        manifest(later_id, "chemical-change", 9), attempt(later_id, 9),
    ]
    spark.createDataFrame(rows, "kind string, id string, manifest_id string, payload string, recorded_at timestamp"
                          ).createOrReplaceTempView("fixture_publication")
    statement = "".join(query_lines).replace("workspace.drugsafety360_synthetic.publication_state", "fixture_publication")
    [result] = spark.sql(statement).collect()
    assert result.activated_at == time(8)
    assert result.last_successful_source_check == time(6)
    assert result.last_changed_source_snapshot == time(3)
    [baseline] = spark.sql(statement.replace(f"manifest.id = '{pinned_id}'", f"manifest.id = '{baseline_id}'")).collect()
    assert baseline.last_successful_source_check == time(1)
    assert baseline.last_changed_source_snapshot is None

    # A damaged historical publication cannot advance freshness through its subsequent repair.
    skewed = [(*row[:-1], time(5).replace(microsecond=1))
              if row[:2] == ("manifest", migrated_id) else row for row in rows]
    spark.createDataFrame(skewed, "kind string, id string, manifest_id string, payload string, recorded_at timestamp"
                          ).createOrReplaceTempView("fixture_publication")
    [historical] = spark.sql(statement).collect()
    assert historical.last_successful_source_check == time(4)
    assert historical.last_changed_source_snapshot == time(3)

    # Neither an orphan publication nor a misattributed no-op can establish
    # freshness. Missing release evidence also interrupts comparisons across
    # that instant, even when both neighboring snapshots are well formed.
    orphan = "e" * 32
    gaps = [
        ("attempt", "e" * 32, orphan, '{"status":"published","scenario":"baseline"}', time(7)),
        ("attempt", "f" * 32, migrated_id, '{"status":"repaired","scenario":"baseline"}', time(7)),
        ("attempt", "d" * 32, "f" * 32, '{"status":"published","scenario":"baseline"}', time(2)),
    ]
    spark.createDataFrame([*rows, *gaps],
                          "kind string, id string, manifest_id string, payload string, recorded_at timestamp"
                          ).createOrReplaceTempView("fixture_publication")
    [damaged] = spark.sql(statement).collect()
    assert damaged.last_successful_source_check == time(6)
    assert damaged.last_changed_source_snapshot is None

    # An ambiguous change observation also blocks comparing the snapshots across it.
    spark.createDataFrame([*rows, attempt(changed_id, 3, rollback_target=baseline_id)],
                          "kind string, id string, manifest_id string, payload string, recorded_at timestamp"
                          ).createOrReplaceTempView("fixture_publication")
    [uncertain] = spark.sql(statement).collect()
    assert uncertain.last_successful_source_check == time(6)
    assert uncertain.last_changed_source_snapshot is None


@pytest.fixture
def spark():
    session = (SparkSession.builder.master("local[1]").appName("Synthetic dashboard evidence")
               .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    try:
        yield session
    finally:
        session.stop()


@pytest.mark.parametrize("defect", ["null", "skew", "future", "scenario"])
def test_saved_datasets_recheck_release_at_read_time(spark, defect):
    definition = pin_definition(json.loads(DASHBOARD.read_text()), "e" * 32)
    scenario = "invented" if defect == "scenario" else "baseline"
    stamp = datetime(2999 if defect == "future" else 2026, 1, 1)
    manifest_at = {"null": None, "skew": stamp.replace(microsecond=1)}.get(defect, stamp)
    rows = [
        ("manifest", "e" * 32, "e" * 32,
         json.dumps({"scenario": scenario, "change_details": [{"kind": "added"}]}), manifest_at),
        ("attempt", "a" * 32, "e" * 32, json.dumps({"scenario": scenario, "status": "published"}), stamp),
    ]
    spark.createDataFrame(rows, "kind string, id string, manifest_id string, payload string, recorded_at timestamp"
                          ).createOrReplaceTempView("fixture_publication")
    counts = {}
    for dataset in definition["datasets"]:
        statement = "".join(dataset["queryLines"]).replace(
            "workspace.drugsafety360_synthetic.publication_state", "fixture_publication")
        counts[dataset["name"]] = spark.sql(statement).count()
    assert counts == {"publication": 0, "attempts": 0, "change_details": 0}


def test_noncanonical_fingerprint_cannot_establish_a_source_change(spark):
    definition = pin_definition(json.loads(DASHBOARD.read_text()), "e" * 32)
    [publication] = [dataset for dataset in definition["datasets"] if dataset["name"] == "publication"]
    sql = "".join(publication["queryLines"]).replace(
        "workspace.drugsafety360_synthetic.publication_state", "fixture_publication")
    rows = []
    for day, key in enumerate("de", start=1):
        timestamp = datetime(2026, 1, day)
        contracts = {source: [fingerprint(data), "1"] for source, data in fixture("baseline").items()}
        if day == 2:
            contracts["adr"][0] += "\n"
        rows.extend([
            ("manifest", key * 32, key * 32, json.dumps({"scenario": "baseline", "contracts": contracts}), timestamp),
            ("attempt", key * 32, key * 32, '{"scenario":"baseline","status":"published"}', timestamp),
        ])
    spark.createDataFrame(rows, "kind string, id string, manifest_id string, payload string, recorded_at timestamp"
                          ).createOrReplaceTempView("fixture_publication")
    [publication_row] = spark.sql(sql).collect()
    assert publication_row.last_changed_source_snapshot is None
    assert publication_row.added_associations is None
    assert publication_row.removed_associations is None
    assert publication_row.revised_associations is None
