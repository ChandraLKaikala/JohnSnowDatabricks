# Databricks notebook source
# MAGIC %md
# MAGIC # 01 — Bronze: incremental-detection full snapshots
# MAGIC **Cell 1:** Verify the writable catalog. Create isolated project schemas only AFTER checking all three source tables. Source data is historical, not live.

# COMMAND ----------

# DBTITLE 1,Pin UTC session timezone
import hashlib
import json
import re
import uuid
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, BooleanType

from marketplace_authorization import require_marketplace_authorization

require_marketplace_authorization(dbutils.widgets)

dbutils.widgets.text("target_catalog", "workspace")
catalog = dbutils.widgets.get("target_catalog").strip()
if catalog != "workspace" or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
    raise ValueError("Only target_catalog=workspace is allowed for this isolated project")
SOURCE = "john_snow_labs_adverse_drug_and_product_reaction.drug_and_product_reaction"
BRONZE = f"{catalog}.drugsafety360_bronze"
OPS = f"{catalog}.drugsafety360_ops"
# All pipeline timestamps are timezone-aware and pinned to UTC so snapshot
# capture and poll ordering are reproducible across environments.
spark.conf.set("spark.sql.session.timeZone", "UTC")

# COMMAND ----------

# MAGIC %md
# MAGIC **Cell 2:** Select allowlisted source columns. Patient free-text remarks, full literature sentences, provider comments and judgment remarks are deliberately excluded from owned tables and dashboards.

# COMMAND ----------

SOURCES = {
    "adr_reference": ("adverse_reaction_with_preferred_term_and_system_organ_class_codes", [
        "Medicinal_Product", "Active_Substance", "Date_Of_Most_Recent_SPC",
        "Adverse_Drug_Reaction_Term", "MedDRA_PT_Text", "MedDRA_PT_Code",
        "MedDRA_SOC_Code", "Age_Group", "Gender", "Causality", "Frequency",
        "Is_Class_Warning", "Is_Clinical_Trial", "Is_Post_Marketing_Surveillance"
    ]),
    "chemical_annotations": ("chemicals_contributing_to_disease", [
        "Unit_Id", "Chemical_Id", "Chemical_Name", "Disease_Id", "Disease_Name",
        "Patient_Relation_Type", "Patient_Relation_Type_Verification",
        "Is_Unit_Ambiguous", "Trusted_Judgements"
    ]),
    "narrative_labels": ("drug_relationship_database", [
        "Unit_Id", "Patient_Relation_Type", "Patient_Relation_Description",
        "Is_Document_Ambiguous", "Document_Id", "Trusted_Judgements"
    ]),
}


class BronzePollError(RuntimeError):
    """A repository-authored diagnostic safe for the ingestion log."""


# COMMAND ----------

# MAGIC %md
# MAGIC **Cell 3:** For each table, compare the multiset of SHA-256 record hashes with the previous snapshot. Grouped hash counts retain **duplicate multiplicity**; a changed multiset leads to a new appended snapshot. Do not claim record-level CDC without a provider change feed or stable key.

# COMMAND ----------

def committed_sources():
    log_name = f"{OPS}.ingestion_log"
    if not spark.catalog.tableExists(log_name):
        return {}
    log = spark.table(log_name)
    complete = (
        F.coalesce(F.col("poll_complete"), F.lit(True))
        if "poll_complete" in log.columns else F.lit(True)
    )
    complete = complete & F.coalesce(
        (F.col("status") == "succeeded") & F.col("source_name").isin(*SOURCES)
        & F.col("snapshot_id").isNotNull() & (F.length(F.trim("snapshot_id")) > 0)
        & (F.col("source_rows") > 0) & F.col("checked_at").isNotNull(), F.lit(False))
    eligible = (log.where(F.col("poll_run_id").isNotNull()).groupBy("poll_run_id")
                .agg(F.count("*").alias("entries"),
                     F.countDistinct("source_name").alias("sources"),
                     F.min(complete).alias("complete"),
                     F.max("checked_at").alias("checked_at"))
                .where((F.col("entries") == len(SOURCES)) & (F.col("sources") == len(SOURCES))
                       & F.col("complete"))
                .orderBy(F.desc("checked_at"), F.desc("poll_run_id")).first())
    if eligible is None:
        return {}
    selected = log.where(F.col("poll_run_id") == eligible["poll_run_id"])
    if "source_schema_fingerprint" not in selected.columns:
        selected = selected.withColumn("source_schema_fingerprint", F.lit(None).cast("string"))
    rows = selected.select("source_name", "snapshot_id", "source_schema_fingerprint").limit(len(SOURCES) + 1).collect()
    manifest = {row["source_name"]: row for row in rows}
    if len(rows) != len(SOURCES) or set(manifest) != set(SOURCES):
        raise BronzePollError("Completed Bronze poll has an inconsistent source manifest.")
    return manifest


def schema_fingerprint(raw):
    selected = sorted((field.name, field.dataType.json(), field.nullable) for field in raw.schema)
    return hashlib.sha256(json.dumps(selected, separators=(",", ":")).encode()).hexdigest()


def canonical_record_hash(columns):
    return F.sha2(F.to_json(
        F.struct(*[F.col(name) for name in sorted(columns)]),
        options={"ignoreNullFields": "false"},
    ), 256)


def snapshot_payload_matches(frame, columns, source_fqn):
    """Verify retained hashes against actual selected payload and source lineage."""
    return not frame.where(
        ~F.col("_record_hash").eqNullSafe(canonical_record_hash(columns))
        | ~F.col("_source_table").eqNullSafe(F.lit(source_fqn))
    ).limit(1).count()


def snapshot_metrics():
    # Two independently salted sums over SHA-256 row hash multiplicities
    # keep the pre/post-write integrity comparison bounded in Spark.
    count = F.coalesce(F.col("new_count"), F.lit(0))
    aggregates = [F.sum(count).alias("source_rows")]
    for suffix in ("first", "second"):
        weighted = F.xxhash64(F.col("_record_hash"), F.lit(suffix)).cast("decimal(38,0)") * count
        aggregates.append(F.sum(weighted).alias(f"signature_{suffix}"))
    return aggregates


def signature(row):
    return (int(row["source_rows"] or 0), row["signature_first"], row["signature_second"])


def compare_snapshot(new_frame, previous):
    new_counts = new_frame.groupBy("_record_hash").count().withColumnRenamed("count", "new_count")
    if previous is None:
        return True, signature(new_counts.agg(*snapshot_metrics()).first())
    old_counts = previous.groupBy("_record_hash").count().withColumnRenamed("count", "old_count")
    counts = old_counts.join(new_counts, "_record_hash", "full_outer")
    metrics = counts.agg(
        F.max((~F.col("old_count").eqNullSafe(F.col("new_count"))).cast("int")).alias("changed"),
        *snapshot_metrics(),
    ).first()
    # Only rows observed in the new scan contribute to the signature.
    # Zero-weight historical rows have no effect on a nonempty scan.
    return bool(metrics["changed"]), signature(metrics)

# COMMAND ----------

# DBTITLE 1,Cell 4 — Ingest and validate
# MAGIC %md
# MAGIC **Cell 4:** Preflight all three sources before writes (no df.cache(); serverless rejects cache/persist). Verify retained and staged payload hashes against the selected columns and source lineage. Changed multisets get new snapshots; unchanged sources retain their actual snapshot IDs. A poll_run_id groups the records. Multi-table writes are NOT atomic.

# COMMAND ----------

# DBTITLE 1,Operational log: context, early failures, poll hand-off
poll_run_id = str(uuid.uuid4())
prepared = []
run_log = []

# The job supplies its public dynamic value reference through a notebook widget.
# Interactive authorized runs retain the empty provenance value; unresolved job
# templates and nonnumeric identities are rejected before any provider read/write.
def validated_job_run_id(raw):
    value = raw.strip()
    if value and not re.fullmatch(r"[0-9]{1,32}", value):
        raise ValueError("Invalid job_run_id; expected the numeric Databricks job run identity.")
    return value


dbutils.widgets.text("job_run_id", "")
JOB_RUN_ID = validated_job_run_id(dbutils.widgets.get("job_run_id"))

log_schema = StructType([
    StructField("poll_run_id", StringType()),
    StructField("source_name", StringType()),
    StructField("source_fqn", StringType()),
    StructField("snapshot_id", StringType()),
    StructField("source_rows", LongType()),
    StructField("changed", BooleanType()),
    StructField("status", StringType()),
    StructField("error_message", StringType()),
    StructField("job_run_id", StringType()),
    StructField("source_schema_fingerprint", StringType()),
])

def append_log(rows, complete):
    frame = (spark.createDataFrame(rows, log_schema)
             .withColumn("poll_complete", F.lit(complete))
             .withColumn("checked_at", F.current_timestamp()))
    (frame.write.format("delta").mode("append").option("mergeSchema", "true")
     .saveAsTable(f"{OPS}.ingestion_log"))

# Preflight ALL provider tables before ANY schema creation or writes.
# NOTE: do not add df.cache()/df.persist()/df.unpersist() here; Databricks
# serverless runtimes reject them (CACHE_REQUIRES_NEWER_CLIENT_ON_SERVERLESS_GC).
logical_name = ""
column_fingerprint = None
try:
    prior_sources = committed_sources()
    for logical_name, (physical_name, columns) in SOURCES.items():
        column_fingerprint = None
        source_fqn = f"{SOURCE}.{physical_name}"
        source_df = spark.table(source_fqn)
        missing = sorted(set(columns) - set(source_df.columns))
        if missing:
            raise BronzePollError(f"Source schema changed for {logical_name}: {missing}")
        raw = source_df.select(*[F.col(name) for name in columns])
        column_fingerprint = schema_fingerprint(raw)
        prior = prior_sources.get(logical_name)
        if prior and prior["source_schema_fingerprint"] not in (None, column_fingerprint):
            raise BronzePollError(f"Selected source schema changed for {logical_name}; review before writing.")
        prepared.append((logical_name, source_fqn, columns, raw, column_fingerprint))
        if raw.limit(1).count() < 1:
            raise BronzePollError(f"Empty source table for {logical_name}; refusing all writes.")
except Exception as exc:
    message = str(exc) if type(exc) is BronzePollError else "Bronze source preflight failed."
    # If OPS does not exist yet, the best-effort audit write can fail.
    try:
        append_log([(poll_run_id, logical_name, "", "", 0, False,
                     "failed", message, JOB_RUN_ID, column_fingerprint)], complete=False)
    except Exception:
        pass
    raise BronzePollError(message) from None

try:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {BRONZE}")
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {OPS}")
except Exception:
    raise BronzePollError("Bronze schema setup failed.") from None

try:
    for logical_name, source_fqn, columns, raw, column_fingerprint in prepared:
        active_snapshot_id = ""
        target_fqn = f"{BRONZE}.{logical_name}_snapshots"
        hashed = raw.withColumn("_record_hash", canonical_record_hash(columns))
        previous_source = prior_sources.get(logical_name)
        previous_id = previous_source["snapshot_id"] if previous_source else None
        previous_rows = (
            spark.table(target_fqn).where(F.col("_snapshot_id") == previous_id)
            if previous_id and spark.catalog.tableExists(target_fqn) else None
        )
        if previous_rows is not None and not snapshot_payload_matches(previous_rows, columns, source_fqn):
            raise BronzePollError(f"Retained Bronze payload or source lineage is inconsistent for {logical_name}; review before recovery.")
        changed, expected_signature = compare_snapshot(hashed, previous_rows)
        source_rows = expected_signature[0]
        if not source_rows:
            raise BronzePollError(f"Empty source table for {logical_name}; refusing snapshot write.")
        if changed:
            active_snapshot_id = str(uuid.uuid4())
            (hashed.withColumn("_snapshot_id", F.lit(active_snapshot_id))
             .withColumn("_captured_at", F.current_timestamp())
             .withColumn("_source_table", F.lit(source_fqn))
             .write.format("delta").mode("append").option("mergeSchema", "true")
             .saveAsTable(target_fqn))
            staged = spark.table(target_fqn).where(F.col("_snapshot_id") == active_snapshot_id)
            _, staged_signature = compare_snapshot(staged, None)
            if (staged_signature != expected_signature
                    or not snapshot_payload_matches(staged, columns, source_fqn)):
                raise BronzePollError(f"Source content changed before snapshot persistence for {logical_name}.")
        else:
            # An unchanged poll still references the real previous snapshot.
            active_snapshot_id = previous_id
        run_log.append((poll_run_id, logical_name, source_fqn,
                        active_snapshot_id, int(source_rows), changed,
                        "succeeded", "", JOB_RUN_ID, column_fingerprint))
        print(f"{logical_name}: rows={source_rows:,}; changed={changed}; snapshot={active_snapshot_id}")
except Exception as exc:
    # Early-failure reporting (earlier review finding): persist the rows
    # collected so far plus one failed row for the failing source, ALL marked
    # poll_complete=False so the incomplete poll can never be selected
    # downstream (Silver and the quality gate require a complete flag set).
    message = str(exc) if type(exc) is BronzePollError else "Bronze snapshot processing failed."
    try:
        append_log(list(run_log) + [
            (poll_run_id, logical_name, source_fqn, active_snapshot_id, 0, False,
             "failed", message, JOB_RUN_ID, column_fingerprint)], complete=False)
    except Exception:
        pass
    raise BronzePollError(message) from None

# Log only a completed three-source snapshot loop (not a multi-table ACID commit).
# Explicit transaction flag: these rows are written ONLY after all three source
# snapshot writes finished. poll_complete=True marks a finished poll.
try:
    append_log(run_log, complete=True)
except Exception:
    raise BronzePollError("Bronze committed poll audit write failed.") from None

# Explicit poll hand-off (earlier review finding): downstream tasks must not
# independently resolve 'latest'. Silver and the quality gate cross-check this
# task value against the committed log poll. A scheduled job cannot silently
# continue if publication of its hand-off fails; interactive runs may lack
# the Jobs task-values service and retain their committed log for inspection.
try:
    dbutils.jobs.taskValues.set(key="committed_poll_id", value=poll_run_id)
except Exception:
    if JOB_RUN_ID:
        raise BronzePollError("Failed to publish committed poll hand-off for this job run.") from None

# COMMAND ----------

# DBTITLE 1,Cell 5 — Observability
# MAGIC %md
# MAGIC **Cell 5:** Confirm the log was appended in Cell 4. No other project's data or John Snow Labs provider tables are modified.

# COMMAND ----------

print("Bronze complete. Historical source snapshots, not real-time clinical events.")
