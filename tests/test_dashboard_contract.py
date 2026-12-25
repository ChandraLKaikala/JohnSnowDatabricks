"""Static structural tests for DrugSafety360 AI/BI dashboard serialization.

These tests validate the version-controlled schema and binding rules, not
dashboard execution or visual rendering in the Databricks workspace.
"""
import json
import re
from pathlib import Path

from sql_template_helpers import retained_sql_template

DASH = Path(__file__).resolve().parents[1] / "dashboards/jsl_source_explorer.json"
GOLD_DASH = Path(__file__).resolve().parents[1] / "dashboards/gold_explorer.lvdash.json"
BT = chr(96)
CATALOG = "john_snow_labs_adverse_drug_and_product_reaction"
SCHEMA = "drug_and_product_reaction"
TABLES = {
    "adr": "adverse_reaction_with_preferred_term_and_system_organ_class_codes",
    "chemicals": "chemicals_contributing_to_disease",
    "narrative_relations": "drug_relationship_database",
}
ALLOWED_FIELDS = {
    "adr": {
        "Medicinal_Product", "Active_Substance", "Adverse_Drug_Reaction_Term",
        "MedDRA_PT_Code", "Is_Clinical_Trial", "Is_Post_Marketing_Surveillance",
        "Is_Class_Warning", "Frequency", "Causality",
    },
    "chemicals": {
        "Chemical_Id", "Disease_Id", "Patient_Relation_Type",
        "Patient_Relation_Type_Verification",
    },
    "narrative_relations": {
        "Document_Id", "Patient_Relation_Type", "Patient_Relation_Description",
    },
}
FORBIDDEN = {"Remarks_by_Patient", "Form_Sentence", "Judgement_Remarks"}
VERSIONS = {"bar": 3, "counter": 2}

# --- Gold-backed dashboard (dashboards/gold_explorer.lvdash.json) ---
GOLD_CATALOG = "workspace"
GOLD_SCHEMA = "drugsafety360_gold"
GOLD_TABLES = {
    "executive": "executive_metrics",
    "product_summary": "product_reference_summary",
    "product_reactions": "product_reaction_associations",
    "frequency": "frequency_mix",
    "source_flags": "source_flags_mix",
    "chemical": "chemical_evidence_summary",
    "narrative": "narrative_label_summary",
}
GOLD_ALLOWED_FIELDS = {
    "executive": {
        "reference_rows", "distinct_products", "distinct_substances",
        "distinct_reaction_terms", "distinct_meddra_pt_codes",
        "class_warning_rows", "clinical_trial_tagged_rows",
        "postmarketing_tagged_rows",
    },
    "product_summary": {
        "product_name", "active_substance", "reference_rows",
        "unique_reaction_terms", "unique_meddra_pt_codes",
    },
    "product_reactions": {
        "product_name", "active_substance", "reaction_term", "meddra_pt_text",
        "meddra_pt_code", "meddra_soc_code", "reference_rows",
    },
    "frequency": {"frequency_category", "reference_rows"},
    "source_flags": {
        "is_class_warning", "is_clinical_trial_source",
        "is_post_marketing_source", "reference_rows",
    },
    "chemical": {
        "annotated_relation", "verified_relation", "is_ambiguous",
        "annotation_rows", "chemicals", "diseases",
    },
    "narrative": {
        "relation_type", "relation_description", "is_document_ambiguous",
        "annotation_rows",
    },
}
# SUM is allowed only for the already-aggregated Gold count columns, so a
# bar over a Gold mart sums its reference/annotation rows per group instead
# of counting one row per group (which would always be 1).
GOLD_SUM_COLUMNS = {"reference_rows", "annotation_rows"}


def load():
    return json.loads(DASH.read_text(encoding="utf-8"))


def load_gold():
    return json.loads(GOLD_DASH.read_text(encoding="utf-8"))


def test_querylines_and_source_allowlist():
    dash = load()
    assert len(dash["datasets"]) == 3
    assert {d["name"] for d in dash["datasets"]} == set(TABLES)
    for dataset in dash["datasets"]:
        assert "config" not in dataset, "Unsupported legacy dataset config"
        sql = retained_sql_template("".join(dataset["queryLines"]))
        assert sql.startswith("SELECT 1 AS " + BT + "record_marker" + BT + ", ")
        expected_source = BT + CATALOG + BT + "." + BT + SCHEMA + BT + "." + BT + TABLES[dataset["name"]] + BT
        assert sql.endswith(" FROM " + expected_source)
        selected = sql.split(" FROM ", 1)[0][len("SELECT "):].split(", ")
        assert selected[0] == "1 AS " + BT + "record_marker" + BT
        assert {x.strip(BT) for x in selected[1:]} == ALLOWED_FIELDS[dataset["name"]]
        assert not any(s in sql for s in FORBIDDEN)


def test_widgets_have_resolved_binding_names_and_supported_expressions():
    dash = load()
    assert len(dash["pages"]) == 3
    names = set()
    viz_count = 0
    count_count = 0
    for page in dash["pages"]:
        assert page["pageType"] == "PAGE_TYPE_CANVAS"
        for element in page["layout"]:
            widget = element["widget"]
            assert widget["name"] not in names
            names.add(widget["name"])
            pos = element["position"]
            assert 0 <= pos["x"] < 12
            assert pos["x"] + pos["width"] <= 12 and pos["width"] > 0
            assert pos["height"] > 0 and pos["y"] >= 0
            if "queries" not in widget:
                assert "multilineTextboxSpec" in widget
                continue
            viz_count += 1
            assert len(widget["queries"]) == 1
            query = widget["queries"][0]["query"]
            source = query["datasetName"]
            assert source in TABLES
            assert query["disaggregated"] is False
            fields = query["fields"]
            field_names = {field["name"] for field in fields}
            assert len(field_names) == len(fields)
            for field in fields:
                expr = field["expression"]
                if expr.startswith("COUNT("):
                    match = re.fullmatch(r"COUNT\((DISTINCT )?" + BT + r"([^" + BT + r"]+)" + BT + r"\)", expr)
                    assert match, expr
                    column = match.group(2)
                    assert column == "record_marker" or column in ALLOWED_FIELDS[source]
                    if column == "record_marker":
                        count_count += 1
                        assert field["name"] == "count(record_marker)"
                    elif match.group(1):
                        assert field["name"] == "countdistinct(" + column + ")"
                else:
                    assert expr == BT + field["name"] + BT
                    assert field["name"] in ALLOWED_FIELDS[source]
            spec = widget["spec"]
            assert spec["widgetType"] in VERSIONS
            assert spec["version"] == VERSIONS[spec["widgetType"]]
            assert "data" not in spec, "Nonstandard widget spec.data"
            for encoding in spec["encodings"].values():
                if "fieldName" in encoding:
                    assert encoding["fieldName"] in field_names
    assert viz_count == 14
    assert count_count == 9


def test_status_page_and_no_gold_or_patient_text_source_queries():
    dash = load()
    all_sql = " ".join("".join(d["queryLines"]) for d in dash["datasets"])
    assert "drugsafety360_gold" not in all_sql
    assert not any(term in all_sql for term in FORBIDDEN)
    text = " ".join(
        " ".join(item["widget"].get("multilineTextboxSpec", {}).get("lines", []))
        for page in dash["pages"] for item in page["layout"]
    )
    assert "DEPLOYED (2026-11-05)" in text
    assert "NOT DEPLOYED" not in text
    assert "patient" in text.lower()


def test_gold_querylines_and_allowlist():
    dash = load_gold()
    assert len(dash["datasets"]) == 7
    assert {d["name"] for d in dash["datasets"]} == set(GOLD_TABLES)
    for dataset in dash["datasets"]:
        assert "config" not in dataset, "Unsupported legacy dataset config"
        sql = retained_sql_template("".join(dataset["queryLines"]))
        assert sql.startswith("SELECT 1 AS " + BT + "record_marker" + BT + ", ")
        expected_source = (
            BT + GOLD_CATALOG + BT + "." + BT + GOLD_SCHEMA + BT + "."
            + BT + GOLD_TABLES[dataset["name"]] + BT
        )
        assert sql.endswith(" FROM " + expected_source), sql
        selected = sql.split(" FROM ", 1)[0][len("SELECT "):].split(", ")
        assert selected[0] == "1 AS " + BT + "record_marker" + BT
        assert {x.strip(BT) for x in selected[1:]} == GOLD_ALLOWED_FIELDS[dataset["name"]]
        assert not any(s in sql for s in FORBIDDEN)
        assert CATALOG not in sql, "Gold dashboard must not query the Marketplace source catalog"


def test_gold_widgets_have_resolved_binding_names_and_supported_expressions():
    dash = load_gold()
    assert len(dash["pages"]) == 1
    names = set()
    viz_count = 0
    sum_count = 0
    for page in dash["pages"]:
        assert page["pageType"] == "PAGE_TYPE_CANVAS"
        for element in page["layout"]:
            widget = element["widget"]
            assert widget["name"] not in names
            names.add(widget["name"])
            pos = element["position"]
            assert 0 <= pos["x"] < 12
            assert pos["x"] + pos["width"] <= 12 and pos["width"] > 0
            assert pos["height"] > 0 and pos["y"] >= 0
            if "queries" not in widget:
                assert "multilineTextboxSpec" in widget
                continue
            viz_count += 1
            assert len(widget["queries"]) == 1
            query = widget["queries"][0]["query"]
            source = query["datasetName"]
            assert source in GOLD_TABLES
            assert query["disaggregated"] is False
            fields = query["fields"]
            field_names = {field["name"] for field in fields}
            assert len(field_names) == len(fields)
            for field in fields:
                expr = field["expression"]
                if expr.startswith("COUNT("):
                    match = re.fullmatch(r"COUNT\((DISTINCT )?" + BT + r"([^" + BT + r"]+)" + BT + r"\)", expr)
                    assert match, expr
                    column = match.group(2)
                    assert column == "record_marker" or column in GOLD_ALLOWED_FIELDS[source]
                    if column == "record_marker":
                        assert field["name"] == "count(record_marker)"
                    elif match.group(1):
                        assert field["name"] == "countdistinct(" + column + ")"
                elif expr.startswith("SUM("):
                    match = re.fullmatch(r"SUM\(" + BT + r"([^" + BT + r"]+)" + BT + r"\)", expr)
                    assert match, expr
                    column = match.group(1)
                    assert column in GOLD_SUM_COLUMNS, expr
                    assert column in GOLD_ALLOWED_FIELDS[source]
                    assert field["name"] == "sum(" + column + ")"
                    sum_count += 1
                else:
                    assert expr == BT + field["name"] + BT
                    assert field["name"] in GOLD_ALLOWED_FIELDS[source]
            spec = widget["spec"]
            assert spec["widgetType"] in VERSIONS
            assert spec["version"] == VERSIONS[spec["widgetType"]]
            assert "data" not in spec, "Nonstandard widget spec.data"
            for encoding in spec["encodings"].values():
                if "fieldName" in encoding:
                    assert encoding["fieldName"] in field_names
    assert viz_count == 6
    assert sum_count == 5
    assert {w["name"] for p in dash["pages"] for w in [e["widget"] for e in p["layout"]] if "queries" in w} == {
        "executive_reference_rows", "product_summary", "frequency_mix",
        "source_flags", "chemical_evidence", "narrative_labels",
    }


def test_gold_no_source_or_patient_text_queries():
    dash = load_gold()
    all_sql = " ".join("".join(d["queryLines"]) for d in dash["datasets"])
    assert "drugsafety360_gold" in all_sql
    assert CATALOG not in all_sql
    assert not any(term in all_sql for term in FORBIDDEN)
    text = " ".join(
        " ".join(item["widget"].get("multilineTextboxSpec", {}).get("lines", []))
        for page in dash["pages"] for item in page["layout"]
    )
    assert "GOLD-BACKED" in text
    assert "NOT patient incidence" in text
    assert "not incidence" in text.lower()


def test_gold_native_git_serialization():
    """Keep the disabled template stable across Databricks Git folder exports."""
    saved = GOLD_DASH.read_bytes()
    expected = json.loads(saved)
    for dataset in expected["datasets"]:
        dataset["queryLines"] = "".join(dataset["queryLines"]).splitlines(keepends=True)
    for page in expected["pages"]:
        for entry in page["layout"]:
            textbox = entry["widget"].get("multilineTextboxSpec")
            if textbox is not None:
                textbox["lines"] = "".join(textbox["lines"]).splitlines(keepends=True)
    assert saved == (json.dumps(expected, indent=2, ensure_ascii=False) + "\n").encode("utf-8")


def test_repinning_preserves_native_query_lines():
    from synthetic.dashboard_pin import DASHBOARD, pin_definition

    data = json.loads(DASHBOARD.read_text())
    before = ["".join(dataset["queryLines"]) for dataset in data["datasets"]]
    updated = pin_definition(data, "a" * 32)
    for previous, dataset in zip(before, updated["datasets"]):
        expected = re.sub(r"manifest.id = '[0-9a-f]{32}'", "manifest.id = '" + "a" * 32 + "'", previous)
        assert dataset["queryLines"] == expected.splitlines(keepends=True)
