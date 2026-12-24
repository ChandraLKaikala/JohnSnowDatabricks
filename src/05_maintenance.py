# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # 05 — Maintenance: OPTIMIZE and VACUUM owned Delta tables
# MAGIC **Cell 1:** On Monday in America/Chicago, use Delta file metadata to choose tables to
# MAGIC compact, then vacuum owned tables only after explicit consumer-retention verification. This housekeeping
# MAGIC rewrites/compacts owned Delta files and removes files older than the
# MAGIC retention window. It does not change any row, schema, snapshot ID or
# MAGIC quality result, and it never touches the Marketplace source catalog or
# MAGIC any other project's tables.

# COMMAND ----------

# DBTITLE 1,Pin UTC session timezone
from datetime import datetime
import re
from zoneinfo import ZoneInfo

from marketplace_authorization import marketplace_authorized

dbutils.widgets.text("target_catalog", "workspace")
catalog = dbutils.widgets.get("target_catalog").strip()
if catalog != "workspace" or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
    raise ValueError("Only target_catalog=workspace is allowed for this isolated project")
BRONZE = f"{catalog}.drugsafety360_bronze"
SILVER = f"{catalog}.drugsafety360_silver"
GOLD = f"{catalog}.drugsafety360_gold"
# Configure Spark only after authorization and the maintenance-window check.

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
    f"{GOLD}.executive_metrics_generations",
    f"{GOLD}.product_reference_summary_generations",
    f"{GOLD}.product_reaction_associations_generations",
    f"{GOLD}.frequency_mix_generations",
    f"{GOLD}.source_flags_mix_generations",
    f"{GOLD}.chemical_evidence_summary_generations",
    f"{GOLD}.narrative_label_summary_generations",
]

# COMMAND ----------

# MAGIC %md
# MAGIC **Cell 2:** Require authorization and check the maintenance window. Use file counts
# MAGIC and average file size from DESCRIBE DETAIL to skip compaction on small tables.

# COMMAND ----------

dbutils.widgets.dropdown("run_maintenance_now", "false", ["false", "true"])
dbutils.widgets.dropdown("report_row_counts", "false", ["false", "true"], "Report exact row counts")
dbutils.widgets.dropdown("verified_consumer_retention", "false", ["false", "true"])

MIN_FILES_FOR_COMPACTION = 8
SMALL_FILE_BYTES = 16 * 1024 * 1024


def maintenance_due(now, forced):
    if type(forced) is not bool or not isinstance(now, datetime) or now.utcoffset() is None:
        raise ValueError("Maintenance requires an aware timestamp and explicit boolean override")
    return forced or now.astimezone(ZoneInfo("America/Chicago")).weekday() == 0


def maintenance_flags(widgets):
    names = ("run_maintenance_now", "report_row_counts", "verified_consumer_retention")
    values = [widgets.get(name) for name in names]
    for name, value in zip(names, values):
        if type(value) is not str or value not in ("false", "true"):
            raise ValueError(f"Invalid maintenance flag: {name}")
    return tuple(value == "true" for value in values)


def owned_delta_detail(table_fqn):
    detail = spark.sql(f"DESCRIBE DETAIL {table_fqn}").first()
    if (detail is None or detail["format"] != "delta"
            or type(detail["numFiles"]) is not int or detail["numFiles"] < 0
            or type(detail["sizeInBytes"]) is not int or detail["sizeInBytes"] < 0
            or ((detail["numFiles"] == 0) != (detail["sizeInBytes"] == 0))
            or not isinstance(detail["id"], str) or not detail["id"].strip()):
        raise RuntimeError(f"Invalid owned Delta metadata for {table_fqn}")
    return detail["id"], detail["numFiles"], detail["sizeInBytes"]


def maintain_tables(tables, report_row_counts, consumer_retention_verified=False):
    if type(report_row_counts) is not bool or type(consumer_retention_verified) is not bool:
        raise ValueError("Maintenance flags must be explicit booleans")
    tables = list(tables)
    if not tables or any(not isinstance(table, str) or table not in TABLES for table in tables):
        raise ValueError("Maintenance requires exact owned physical table names")
    if len(tables) != len(set(tables)):
        raise ValueError("Duplicate maintenance table")
    missing = [table for table in tables if not spark.catalog.tableExists(table)]
    if missing:
        raise RuntimeError(f"Maintenance incomplete: missing tables: {missing}")
    metadata = {table: owned_delta_detail(table) for table in tables}
    if len({identity for identity, _, _ in metadata.values()}) != len(metadata):
        raise RuntimeError("Multiple maintenance targets refer to the same physical Delta table.")

    def recheck(table, identity):
        current = owned_delta_detail(table)
        if current[0] != identity:
            raise RuntimeError(f"Owned Delta table identity changed: {table}")
        return current

    optimized = vacuumed = 0
    for table_fqn, (identity, files, size_bytes) in metadata.items():
        if files >= MIN_FILES_FOR_COMPACTION and size_bytes < files * SMALL_FILE_BYTES:
            _, files_now, bytes_now = recheck(table_fqn, identity)
            if files_now >= MIN_FILES_FOR_COMPACTION and bytes_now < files_now * SMALL_FILE_BYTES:
                spark.sql(f"OPTIMIZE {table_fqn}").collect()
                optimized += 1
        if consumer_retention_verified:
            recheck(table_fqn, identity)
            spark.sql(f"VACUUM {table_fqn} RETAIN 168 HOURS").count()
            vacuumed += 1
        row_counts = ""
        if report_row_counts:
            recheck(table_fqn, identity)
            row_counts = f" rows={spark.table(table_fqn).count():,}"
        print(f"MAINTAINED: {table_fqn} files_before={files} bytes_before={size_bytes}{row_counts}")
    print(f"Maintenance complete: {optimized}/{len(tables)} tables optimized; {vacuumed} vacuumed.")


# COMMAND ----------

# MAGIC %md
# MAGIC **Cell 3:** Off-window runs skip every table command. An authorized operator
# MAGIC can request maintenance immediately with `run_maintenance_now=true`.

# COMMAND ----------

now = datetime.now(ZoneInfo("UTC"))
if not marketplace_authorized(dbutils.widgets):
    print("Maintenance skipped: Marketplace data-use authorization is disabled.")
else:
    force, report_counts, retention_verified = maintenance_flags(dbutils.widgets)
    if maintenance_due(now, force):
        spark.conf.set("spark.sql.session.timeZone", "UTC")
        maintain_tables(TABLES, report_counts, retention_verified)
    else:
        print("Maintenance skipped: the weekly window is Monday in America/Chicago.")
