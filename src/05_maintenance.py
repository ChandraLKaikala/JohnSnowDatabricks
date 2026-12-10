# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 05 — Maintenance: OPTIMIZE and VACUUM owned Delta tables
# MAGIC **Cell 1:** On Monday in America/Chicago, use Delta file metadata to choose tables to
# MAGIC compact, then vacuum owned tables with a seven-day file-retention window. This housekeeping
# MAGIC rewrites/compacts owned Delta files and removes files older than the
# MAGIC retention window. It does not change any row, schema, snapshot ID or
# MAGIC quality result, and it never touches the Marketplace source catalog or
# MAGIC any other project's tables.

# COMMAND ----------

# DBTITLE 1,Pin UTC session timezone
from datetime import datetime
import re
from zoneinfo import ZoneInfo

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
# MAGIC **Cell 2:** Require authorization and check the maintenance window. Use file counts
# MAGIC and average file size from DESCRIBE DETAIL to skip compaction on small tables.

# COMMAND ----------

dbutils.widgets.dropdown("marketplace_use_authorized", "false", ["false", "true"])
dbutils.widgets.dropdown("run_maintenance_now", "false", ["false", "true"])
dbutils.widgets.dropdown("report_row_counts", "false", ["false", "true"], "Report exact row counts")

MIN_FILES_FOR_COMPACTION = 8
SMALL_FILE_BYTES = 16 * 1024 * 1024


def maintenance_due(now, forced):
    return forced or now.astimezone(ZoneInfo("America/Chicago")).weekday() == 0


def maintain_tables(tables, report_row_counts):
    missing = [table for table in tables if not spark.catalog.tableExists(table)]
    if missing:
        raise RuntimeError(f"Maintenance incomplete: missing tables: {missing}")

    optimized = 0
    for table_fqn in tables:
        detail = spark.sql(f"DESCRIBE DETAIL {table_fqn}").first()
        files, size_bytes = detail["numFiles"], detail["sizeInBytes"]
        if files >= MIN_FILES_FOR_COMPACTION and size_bytes < files * SMALL_FILE_BYTES:
            spark.sql(f"OPTIMIZE {table_fqn}")
            optimized += 1
        spark.sql(f"VACUUM {table_fqn} RETAIN 168 HOURS")
        row_counts = (f" rows={spark.table(table_fqn).count():,}" if report_row_counts else "")
        print(f"MAINTAINED: {table_fqn} files_before={files} bytes_before={size_bytes}{row_counts}")
    print(f"Maintenance complete: {optimized}/{len(tables)} tables optimized; {len(tables)} vacuumed.")


# COMMAND ----------

# MAGIC %md
# MAGIC **Cell 3:** Off-window runs skip every table command. An authorized operator
# MAGIC can request maintenance immediately with `run_maintenance_now=true`.

# COMMAND ----------

now = datetime.now(ZoneInfo("UTC"))
if dbutils.widgets.get("marketplace_use_authorized") != "true":
    print("Maintenance skipped: Marketplace data-use authorization is disabled.")
elif maintenance_due(now, dbutils.widgets.get("run_maintenance_now") == "true"):
    maintain_tables(TABLES, dbutils.widgets.get("report_row_counts") == "true")
else:
    print("Maintenance skipped: the weekly window is Monday in America/Chicago.")
