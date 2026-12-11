# Databricks notebook source
# MAGIC %md
# MAGIC # 00 — Source preflight (read-only)
# MAGIC **Cell 1:** Declare the precise John Snow Labs catalog and the columns verified from Unity Catalog. Do not create or modify the shared source.

# COMMAND ----------
from marketplace_authorization import require_marketplace_authorization

require_marketplace_authorization(dbutils.widgets)

# JSD-001: Catalog existence validation for Free Edition compatibility
def validate_catalog_exists(spark, catalog_name):
    """Verify that the target catalog exists in Unity Catalog.

    Args:
        spark: SparkSession
        catalog_name: Name of the catalog to validate

    Raises:
        RuntimeError: If catalog does not exist or is not accessible
    """
    import re
    if not isinstance(catalog_name, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog_name):
        raise ValueError(f"Invalid catalog name: {catalog_name}")

    try:
        result = spark.sql(f"SHOW CATALOGS LIKE '{catalog_name}'").collect()
        if not result:
            raise RuntimeError(
                f"Catalog '{catalog_name}' does not exist or is not accessible. "
                f"Ensure the catalog is created in Unity Catalog before running this notebook."
            )
    except Exception as e:
        if "does not exist" in str(e).lower() or "not accessible" in str(e).lower():
            raise RuntimeError(f"Catalog '{catalog_name}' validation failed: {e}")
        raise

# Validate the John Snow Labs source catalog exists before proceeding
validate_catalog_exists(spark, "john_snow_labs_adverse_drug_and_product_reaction")

SOURCE_SCHEMA = "john_snow_labs_adverse_drug_and_product_reaction.drug_and_product_reaction"


def validate_source_catalog(spark, catalog_name):
    """Check exact catalog visibility after the Marketplace authorization guard."""
    import re
    if not isinstance(catalog_name, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog_name):
        raise ValueError("Invalid source catalog identifier")
    catalogs = spark.sql(f"SHOW CATALOGS LIKE '{catalog_name}'").limit(2).collect()
    if len(catalogs) != 1 or catalogs[0][0] != catalog_name:
        raise RuntimeError("The expected Marketplace source catalog is not visible to this identity")


validate_source_catalog(spark, SOURCE_SCHEMA.split(".", 1)[0])

EXPECTED = {
    "adverse_reaction_with_preferred_term_and_system_organ_class_codes": [
        "Medicinal_Product", "Active_Substance", "Date_Of_Most_Recent_SPC",
        "Adverse_Drug_Reaction_Term", "MedDRA_PT_Text", "MedDRA_PT_Code",
        "MedDRA_SOC_Code", "Age_Group", "Gender", "Causality", "Frequency",
        "Is_Class_Warning", "Is_Clinical_Trial", "Is_Post_Marketing_Surveillance"
    ],
    "drug_relationship_database": [
        "Unit_Id", "Document_Id", "Patient_Relation_Type", "Patient_Relation_Description",
        "Trusted_Judgements", "Is_Document_Ambiguous"
    ],
    "chemicals_contributing_to_disease": [
        "Unit_Id", "Chemical_Id", "Chemical_Name", "Disease_Id", "Disease_Name",
        "Patient_Relation_Type", "Patient_Relation_Type_Verification",
        "Is_Unit_Ambiguous", "Trusted_Judgements"
    ],
}

# COMMAND ----------
# MAGIC %md
# MAGIC **Cell 2:** Verify that every expected table can be read and the required field names have not changed. Check nonempty shares using a bounded existence query by default; exact counts are optional. This does **not** validate clinical meaning.

# COMMAND ----------
def verify_sources(spark, source_schema, expected, exact_counts=False):
    import re
    identifier = r"[A-Za-z_][A-Za-z0-9_]*"
    if (not isinstance(source_schema, str)
            or not re.fullmatch(identifier + r"(?:\." + identifier + r")?", source_schema)):
        raise ValueError("Invalid source schema identifier")
    if type(exact_counts) is not bool or not isinstance(expected, dict) or not expected:
        raise ValueError("Expected a nonempty source contract and explicit count mode")
    for source_name, required in expected.items():
        if (not isinstance(source_name, str) or not re.fullmatch(identifier, source_name)
                or not isinstance(required, (list, tuple)) or not required
                or any(not isinstance(name, str) or not re.fullmatch(identifier, name) for name in required)
                or len({name.casefold() for name in required}) != len(required)):
            raise ValueError("Invalid source field contract")
    prepared = []
    for source_name, required in expected.items():
        table_name = f"{source_schema}.{source_name}"
        frame = spark.table(table_name)
        if (any(not isinstance(name, str) or not name.strip() for name in frame.columns)
                or len({name.casefold() for name in frame.columns}) != len(frame.columns)):
            raise RuntimeError(f"{table_name}: ambiguous source columns")
        missing = sorted(set(required) - set(frame.columns))
        if missing:
            raise RuntimeError(f"{table_name}: missing required columns: {missing}")
        prepared.append((table_name, frame))
    for table_name, frame in prepared:
        count = frame.count() if exact_counts else frame.limit(1).count()
        if type(count) is not int or count < 0 or (not exact_counts and count > 1):
            raise RuntimeError(f"{table_name}: invalid source count evidence")
        if count == 0:
            raise RuntimeError(f"{table_name}: empty source; stop before writing downstream")
        rows = f"{count:,}" if exact_counts else "nonempty (exact count not requested)"
        print(f"OK: {table_name}, rows={rows}, columns={len(frame.columns)}")


dbutils.widgets.dropdown("report_exact_source_counts", "false", ["false", "true"])
verify_sources(spark, SOURCE_SCHEMA, EXPECTED, dbutils.widgets.get("report_exact_source_counts") == "true")

# COMMAND ----------
# MAGIC %md
# MAGIC **Cell 3:** Interpretation and governance checkpoint. This is historical/reference and annotated text data, **not** a live event stream. Review John Snow Labs Marketplace terms before copying source rows.

# COMMAND ----------
print("READ-ONLY PREFLIGHT COMPLETED.")
print("CAUTION: Product/reaction rows are labels, not patient-level adverse-event counts.")
print("REVIEW: Provider license and downstream Delta copy rights before running 01_bronze_ingest.")
