"""Lakeview widget wiring for filters on generated association details."""

import copy
import json
import re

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
