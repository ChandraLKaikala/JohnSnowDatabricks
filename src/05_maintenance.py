# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 05 — Maintenance: OPTIMIZE and VACUUM owned Delta tables
# MAGIC **Cell 1:** OPTIMIZE then VACUUM (RETAIN 168 HOURS = 7 days) every Bronze, Silver and Gold
# MAGIC table in `workspace.drugsafety360_*`. This is a housekeeping task only: it
# MAGIC rewrites/compacts owned Delta files and removes files older than the
# MAGIC retention window. It does not change any row, schema, snapshot ID or
# MAGIC quality result, and it never touches the Marketplace source catalog or
# MAGIC any other project's tables.

# COMMAND ----------

# DBTITLE 1,Pin UTC session timezone
import re

dbutils.widgets.text("target_catalog", "workspace")
catalog = dbutils.widgets.get("target_catalog").strip()
if catalog != "workspace" or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
    raise ValueError("Only target_catalog=workspace is allowed for this isolated project")
BRONZE = f"{catalog}.drugsafety360_bronze"
SILVER = f"{catalog}.drugsafety360_silver"
GOLD = f"{catalog}.drugsafety360_gold"
# Pin UTC so maintenance timestamps are reproducible across environments.
spark.conf.set("spark.sql.session.timeZone", "UTC")

# Cell 1 (continued): the full owned-table list, in Bronze -> Silver -> Gold
# order. Ops tables (ingestion_log, quality_check_log) are append-only audit
# logs and are intentionally NOT optimized or vacuumed here.
TABLES = [
    f"{BRONZE}.adr_reference_snapshots",
    f"{BRONZE}.chemical_annotations_snapshots",
    f"{BRONZE}.narrative_labels_snapshots",
    f"{SILVER}.adr_reference_current",
    f"{SILVER}.adr_reference_quarantine",
    f"{SILVER}.chemical_evidence_current",
    f"{SILVER}.narrative_labels_current",
    f"{GOLD}.executive_metrics",
    f"{GOLD}.product_reference_summary",
    f"{GOLD}.product_reaction_associations",
    f"{GOLD}.frequency_mix",
    f"{GOLD}.source_flags_mix",
    f"{GOLD}.chemical_evidence_summary",
    f"{GOLD}.narrative_label_summary",
]

# COMMAND ----------

# MAGIC %md
# MAGIC **Cell 2:** For each table that exists, run OPTIMIZE, then VACUUM RETAIN 168 HOURS
# MAGIC (7 days), optionally reporting exact row counts. A missing table is skipped and reported, not
# MAGIC silently treated as maintained. No .cache()/.persist() calls: Databricks
# MAGIC serverless rejects them.

# COMMAND ----------

dbutils.widgets.dropdown("report_row_counts", "false", ["false", "true"], "Report exact row counts")
report_row_counts = dbutils.widgets.get("report_row_counts") == "true"

maintained = []
skipped = []
for table_fqn in TABLES:
    if not spark.catalog.tableExists(table_fqn):
        skipped.append(table_fqn)
        print(f"SKIPPED (missing): {table_fqn}")
        continue
    spark.sql(f"OPTIMIZE {table_fqn}")
    spark.sql(f"VACUUM {table_fqn} RETAIN 168 HOURS")
    maintained.append(table_fqn)
    if report_row_counts:
        row_count = spark.table(table_fqn).count()
        print(f"MAINTAINED: {table_fqn} rows={row_count:,}")
    else:
        print(f"MAINTAINED: {table_fqn}")

# COMMAND ----------

# MAGIC %md
# MAGIC **Cell 3:** Summary only. If any expected table was missing, fail loudly so
# MAGIC the Job run is not mistaken for a complete maintenance pass.

# COMMAND ----------

print(f"Maintenance complete: {len(maintained)}/{len(TABLES)} tables optimized and vacuumed.")
if skipped:
    raise RuntimeError(f"Maintenance incomplete: missing tables: {skipped}")
print("Maintenance complete. No rows, schemas, snapshot IDs or quality results changed.")