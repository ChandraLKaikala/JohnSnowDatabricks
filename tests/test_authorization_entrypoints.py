"""Standalone SQL and dashboard templates cannot bypass the provider hold."""

import json
from pathlib import Path
import re

import pytest

from sql_template_helpers import retained_sql_template

ROOT = Path(__file__).resolve().parents[1]


def executable_sql(text):
    return "\n".join(line for line in text.splitlines() if not line.lstrip().startswith("--"))


@pytest.mark.parametrize("name", ["read_only_source_validation.sql", "post_deployment_validation.sql",
                                  "read_pinned_gold_release.sql"])
def test_data_sql_templates_are_disabled_without_table_reads(name):
    sql = executable_sql((ROOT / "sql" / name).read_text(encoding="utf-8"))
    assert "raise_error('Marketplace data queries are disabled" in sql
    assert not re.search(r"\b(?:FROM|JOIN)\s+workspace\.drugsafety360_", sql, re.I)
    assert "john_snow_labs_adverse_drug_and_product_reaction" not in sql


@pytest.mark.parametrize("name", ["jsl_source_explorer.json", "gold_explorer.lvdash.json"])
def test_dashboard_templates_are_disabled_without_table_resolution(name):
    definition = json.loads((ROOT / "dashboards" / name).read_text(encoding="utf-8"))
    for dataset in definition["datasets"]:
        sql = executable_sql("".join(dataset["queryLines"]))
        assert "raise_error('Marketplace data queries are disabled" in sql
        assert not re.search(r"\b(?:FROM|JOIN)\b", sql, re.I)
        assert "catalog" not in dataset and "schema" not in dataset


def test_dashboard_default_queries_raise_even_for_aggregate_projection():
    """Run the saved defaults with no provider or owned data tables installed."""
    from pyspark.sql import SparkSession

    spark = (SparkSession.builder.master("local[1]").appName("Disabled Marketplace dashboard defaults")
             .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        for path in sorted((ROOT / "dashboards").glob("*.json")):
            definition = json.loads(path.read_text(encoding="utf-8"))
            for dataset in definition["datasets"]:
                saved = "".join(dataset["queryLines"])
                sql = executable_sql(saved)
                selected = retained_sql_template(saved).split(" FROM ", 1)[0]
                columns = re.findall(r"`([^`]+)`", selected)
                assert spark.sql(sql).columns == columns
                for query in (sql, f"SELECT COUNT(*) FROM ({sql}) AS blocked"):
                    with pytest.raises(Exception, match="Marketplace data queries are disabled"):
                        spark.sql(query).collect()
        for path in sorted((ROOT / "sql").glob("*.sql")):
            if path.name == "maintenance.sql":
                continue
            guard = executable_sql(path.read_text(encoding="utf-8")).split(";", 1)[0]
            with pytest.raises(Exception, match="Marketplace data queries are disabled"):
                spark.sql(guard).collect()
    finally:
        spark.stop()
