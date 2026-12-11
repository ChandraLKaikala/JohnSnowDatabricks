# Databricks notebook source
# MAGIC %md
# MAGIC # 02 — Silver: read only the last COMMITTED three-source poll
# MAGIC **Cell 1:** Resolve a complete three-source poll from the Bronze ingestion log BEFORE writing Silver. A newer Bronze snapshot may be orphaned by a failed ingestion. Never mix that uncommitted snapshot with older sources.

# COMMAND ----------

# DBTITLE 1,Enforce poll_complete before Silver writes + poll hand-off
import re
from pyspark.sql import functions as F
from refresh_state import latest_state, record_state, refresh_plan

from marketplace_authorization import require_marketplace_authorization

require_marketplace_authorization(dbutils.widgets)

dbutils.widgets.text("target_catalog", "workspace")
dbutils.widgets.dropdown("enable_deduplication", "true", ["true", "false"])
catalog = dbutils.widgets.get("target_catalog").strip()
enable_deduplication = dbutils.widgets.get("enable_deduplication") == "true"
if catalog != "workspace" or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
    raise ValueError("Unexpected target catalog")
BRONZE = f"{catalog}.drugsafety360_bronze"
SILVER = f"{catalog}.drugsafety360_silver"
OPS = f"{catalog}.drugsafety360_ops"
SOURCES = ("adr_reference", "chemical_annotations", "narrative_labels")
# Pin session timezone to UTC so snapshot_at and timestamp ordering match the
# Bronze/quality layers exactly across environments.
spark.conf.set("spark.sql.session.timeZone", "UTC")

# A Delta append of three records constitutes one finished ingestion poll.
# A poll is eligible ONLY if EVERY log row in it is transactionally complete
# (review round 2: poll_complete is enforced HERE, before any Silver write,
# not merely reported by the quality gate afterwards). Migration rule for
# rows written before the poll_complete column existed: NULL means "legacy
# poll, validated by the three-entry structural rule", so NULL counts as
# complete; an explicit false always disqualifies the poll. A poll that
# failed mid-loop carries explicit false rows (early-failure reporting in
# Bronze) and can never be selected.
log = spark.table(f"{OPS}.ingestion_log").where(F.col("poll_run_id").isNotNull())
complete_flag = (F.lit(True) if "poll_complete" not in set(log.columns)
                 else F.coalesce(F.col("poll_complete"), F.lit(True)))
complete_flag = complete_flag & F.coalesce(
        (F.col("status") == "succeeded") & F.col("source_name").isin(*SOURCES)
        & F.col("snapshot_id").isNotNull() & (F.length(F.trim("snapshot_id")) > 0)
        & (F.col("source_rows") > 0) & F.col("checked_at").isNotNull(), F.lit(False))
polls = (log.groupBy("poll_run_id")
         .agg(F.count("*").alias("entries"),
              F.countDistinct("source_name").alias("unique_sources"),
              F.max("checked_at").alias("at"),
              F.min(complete_flag).alias("transactionally_complete"))
         .where((F.col("entries") == len(SOURCES)) &
                (F.col("unique_sources") == len(SOURCES)) &
                F.col("transactionally_complete"))
         .orderBy(F.desc("at"), F.desc("poll_run_id")).limit(1).collect())
if not polls:
    raise RuntimeError("No completed three-source Bronze ingestion poll. Run 01_bronze_ingest first.")
committed_poll_id = polls[0]["poll_run_id"]

# Explicit poll hand-off (earlier review finding): inside a Job, Bronze sets
# the committed_poll_id task value so tasks do not independently resolve
# 'latest'. Cross-check it against the log-derived committed poll; outside a
# Job (interactive runs and tests) the value is unavailable and the log-
# derived poll is authoritative.
try:
    job_poll_id = dbutils.jobs.taskValues.get(
        taskKey="bronze_ingest", key="committed_poll_id",
        default=None, debugValue=None)
except Exception:
    job_poll_id = None
if job_poll_id and job_poll_id != committed_poll_id:
    raise RuntimeError(
        f"Job hand-off poll {job_poll_id} does not match the committed "
        f"log poll {committed_poll_id}")
manifest_rows = (log.where(F.col("poll_run_id") == F.lit(committed_poll_id))
                 .limit(len(SOURCES) + 1).collect())
if len(manifest_rows) != len(SOURCES):
    raise RuntimeError("Committed Bronze poll changed or contains duplicate entries.")
active_ids = {row["source_name"]: row["snapshot_id"] for row in manifest_rows}
if set(active_ids) != set(SOURCES) or any(not sid for sid in active_ids.values()):
    raise RuntimeError("Completed ingestion poll has incomplete or invalid snapshot IDs")

# Persist an intent before overwriting any table. Recover an intent that
# never received a successful quality result on the next poll.
plan = refresh_plan(spark, catalog, committed_poll_id, active_ids, latest_state(spark, OPS))
record_state(spark, OPS, "started", plan)
print(f"Refresh plan: silver={plan['silver']}; gold={plan['gold']}")

# Validate every selected committed snapshot before the first Silver overwrite.
snapshots = {}
for name in plan["silver"]:
    frame = spark.table(f"{BRONZE}.{name}_snapshots").where(
        F.col("_snapshot_id") == F.lit(active_ids[name])
    )
    if frame.limit(1).count() == 0:
        raise RuntimeError(f"Committed Bronze snapshot missing: {name} / {active_ids[name]}")
    snapshots[name] = frame

if plan["silver"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SILVER}")

def latest(name):
    return snapshots[name]

def clean(name):
    return F.trim(F.col(name).cast("string"))

def deduplicate(df, name):
    """Remove duplicate records based on source_record_hash and source_snapshot_id."""
    if "source_record_hash" in df.columns and "source_snapshot_id" in df.columns:
        return df.dropDuplicates(["source_record_hash", "source_snapshot_id"])
    return df

def publish(df, name):
    if enable_deduplication:
        df = deduplicate(df, name)
    (df.write.format("delta").mode("overwrite")
     .option("overwriteSchema", "true").saveAsTable(f"{SILVER}.{name}"))

print(f"Using committed Bronze poll: {committed_poll_id}")

# COMMAND ----------

# MAGIC %md
# MAGIC **Cell 2:** Normalize the product/reaction reference rows and preserve the originating committed snapshot ID. Invalid required product/reaction labels go to quarantine; repeated reference records are not deduplicated.

# COMMAND ----------

# DBTITLE 1,Explicit type normalization for ADR reference columns
if "adr_reference" in plan["silver"]:
    adr = latest("adr_reference").select(
        clean("Medicinal_Product").alias("product_name"),
        clean("Active_Substance").alias("active_substance"),
        F.col("Date_Of_Most_Recent_SPC").cast("date").alias("spc_label_date"),
        clean("Adverse_Drug_Reaction_Term").alias("reaction_term"),
        clean("MedDRA_PT_Text").alias("meddra_pt_text"),
        # MedDRA codes are identifiers, not numbers: cast to string so joins and
        # groupBys stay stable even if the provider column type changes.
        F.col("MedDRA_PT_Code").cast("string").alias("meddra_pt_code"),
        F.col("MedDRA_SOC_Code").cast("string").alias("meddra_soc_code"),
        clean("Age_Group").alias("labeled_age_group"),
        clean("Gender").alias("labeled_gender"),
        clean("Causality").alias("causality_label"),
        clean("Frequency").alias("frequency_category"),
        F.col("Is_Class_Warning").cast("boolean").alias("is_class_warning"),
        F.col("Is_Clinical_Trial").cast("boolean").alias("is_clinical_trial_source"),
        F.col("Is_Post_Marketing_Surveillance").cast("boolean").alias("is_post_marketing_source"),
        F.col("_record_hash").alias("source_record_hash"),
        F.col("_captured_at").alias("snapshot_at"),
        F.col("_snapshot_id").alias("source_snapshot_id")
    )
    adr = adr.withColumn("quality_error", F.concat_ws(";",
        F.when(F.col("product_name").isNull() | (F.length("product_name") == 0), "missing_product"),
        F.when(F.col("reaction_term").isNull() | (F.length("reaction_term") == 0), "missing_reaction_term")
    ))
    publish(adr.where(F.col("quality_error") == "").drop("quality_error"), "adr_reference_current")
    publish(adr.where(F.col("quality_error") != ""), "adr_reference_quarantine")

# COMMAND ----------

# MAGIC %md
# MAGIC **Cell 3:** Keep the original chemical/disease annotation separate from its human-verified relation, and retain the exact committed Bronze snapshot ID.

# COMMAND ----------

# DBTITLE 1,Cast chemical ambiguity flag to boolean
if "chemical_annotations" in plan["silver"]:
    chemical = latest("chemical_annotations").select(
        clean("Chemical_Id").alias("chemical_id"),
        clean("Chemical_Name").alias("chemical_name"),
        clean("Disease_Id").alias("disease_id"),
        clean("Disease_Name").alias("disease_name"),
        clean("Patient_Relation_Type").alias("annotated_relation"),
        clean("Patient_Relation_Type_Verification").alias("verified_relation"),
        F.col("Is_Unit_Ambiguous").cast("boolean").alias("is_ambiguous"),
        F.col("Trusted_Judgements").alias("trusted_judgements"),
        F.col("_record_hash").alias("source_record_hash"),
        F.col("_snapshot_id").alias("source_snapshot_id")
    )
    publish(chemical, "chemical_evidence_current")

# COMMAND ----------

# MAGIC %md
# MAGIC **Cell 4:** Keep coded narrative classifications, never source patient free-text remarks. Preserve the source snapshot ID to verify lineage downstream.

# COMMAND ----------

# DBTITLE 1,Cast narrative ambiguity flag to boolean
if "narrative_labels" in plan["silver"]:
    narrative = latest("narrative_labels").select(
        F.col("Unit_Id").alias("unit_id"),
        clean("Patient_Relation_Type").alias("relation_type"),
        clean("Patient_Relation_Description").alias("relation_description"),
        F.col("Is_Document_Ambiguous").cast("boolean").alias("is_document_ambiguous"),
        F.col("Trusted_Judgements").alias("trusted_judgements"),
        F.col("_record_hash").alias("source_record_hash"),
        F.col("_snapshot_id").alias("source_snapshot_id")
    )
    publish(narrative, "narrative_labels_current")

# COMMAND ----------

# MAGIC %md
# MAGIC **Cell 5:** Silver always represents ONE completed Bronze ingestion poll. Uncommitted newer Bronze rows remain in Bronze for recovery but cannot leak into Silver. Gold and Quality must be re-run after Silver finishes.

# COMMAND ----------

print(f"Silver complete from committed poll {committed_poll_id}.")
print("No raw patient remarks, free-text evidence sentences, or clinical incidence estimates copied.")