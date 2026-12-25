"""Refresh plans for the single-writer DrugSafety360 notebook job."""

import json
import math
import re
from uuid import uuid4

from pyspark.sql import functions as F
from pyspark.sql.types import LongType, StringType

from gold_publication import GOLD_MARTS, MART_NAMES, MAX_PUBLICATION_SEQUENCE, build_gold_plan

MAX_PLAN_BYTES = 128 * 1024
JOB_RUN_ID = re.compile(r"[1-9][0-9]{0,31}")
POLL_ID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")

SILVER_MARTS = {
    "adr_reference": ("adr_reference_current", "adr_reference_quarantine"),
    "chemical_annotations": ("chemical_evidence_current",),
    "narrative_labels": ("narrative_labels_current",),
}
# CI verifies each transformation's AST fingerprint against these identifiers.
TRANSFORM_VERSIONS = {'adr_reference': {'silver': '81802c302dbfc3c41b4898e601749c2849e90e5746e528daf7002ac385a2245d',
                   'gold': '9a21f786634ce0a0f977d771b233031db6ee48f0ee022606f76565d6fab8ac5d'},
 'chemical_annotations': {'silver': '319dfb410c0675aa25e6bc368642f3c0551c149fd7d8c8e3099ef4defac52a3f',
                          'gold': '7cbcee3fdd0a0cda4beb9d0196b5c7f3233961f91e4513c1043ea421b2d4b010'},
 'narrative_labels': {'silver': '2dfb3a85ab3c113be168d77b25a71963f10659351a188f77440a28fe7ddaddaa',
                      'gold': '3c238b3a3800bfa1535913e57365babdd848190587a5e4713c8704e6fe2faa53'}}


def eligible_bronze_polls(log):
    """Every source must have a complete receipt from the same writer era."""
    def optional(name, dtype):
        return F.col(name) if name in log.columns else F.lit(None).cast(dtype)

    flag = optional("poll_complete", "boolean")
    status = optional("status", "string")
    # Both fields were introduced after the explicit completion flag. The
    # interactive writer uses an empty (non-NULL) job ID, which is modern too.
    owner = optional("job_run_id", "string")
    legacy = owner.isNull() & optional("source_schema_fingerprint", "string").isNull()
    # Java regex $ also matches before a final line terminator. Require
    # the exact end, as the writer does with Python fullmatch.
    valid_owner = owner.isNull() | (owner == "") | owner.rlike(r"^[1-9][0-9]{0,31}\z")
    # Python strip also treats the four information separators as whitespace.
    nonblank = r"(?U)[^\s\x1c-\x1f]"
    complete = ((flag | (flag.isNull() & legacy))
                & ((status == "succeeded") | (status.isNull() & legacy))
                & valid_owner
                & F.col("source_name").isin(*SILVER_MARTS)
                & F.col("snapshot_id").rlike(nonblank)
                & (F.col("source_rows") > 0) & F.col("checked_at").isNotNull())
    return (log.where(F.col("poll_run_id").rlike(nonblank)).groupBy("poll_run_id")
            .agg(F.count("*").alias("entries"),
                 F.countDistinct("source_name").alias("unique_sources"),
                 F.max("checked_at").alias("at"),
                 F.count(flag).alias("flags"),
                 F.count(owner).alias("known_owners"),
                 F.countDistinct(owner).alias("distinct_owners"),
                 F.countDistinct("checked_at").alias("timestamps"),
                 F.min(F.coalesce(complete, F.lit(False))).alias("transactionally_complete"))
            .where((F.col("entries") == len(SILVER_MARTS))
                   & (F.col("unique_sources") == len(SILVER_MARTS))
                   & F.col("flags").isin(0, len(SILVER_MARTS))
                   & F.col("known_owners").isin(0, len(SILVER_MARTS))
                   & (F.col("distinct_owners") <= 1)
                   & (F.col("timestamps") == 1)
                   & F.col("transactionally_complete")))


def scheduled_handoff(dbutils):
    """Return the scheduled run and exact Bronze poll, or blanks for interactive repair."""
    widgets = dbutils.widgets
    widgets.text("job_run_id", "")
    widgets.text("bronze_poll_id", "")
    run_id = widgets.get("job_run_id")
    poll_id = widgets.get("bronze_poll_id")
    if run_id == "" and poll_id == "":
        # taskValues.get returns debugValue only outside Jobs. A missing
        # value in a job returns default or raises, never enabling repair.
        interactive = "interactive-" + uuid4().hex
        try:
            observed = dbutils.jobs.taskValues.get(
                taskKey="bronze_ingest", key="committed_poll_id",
                default="missing", debugValue=interactive,
            )
        except Exception:
            raise RuntimeError("Cannot verify interactive repair context.") from None
        if observed != interactive:
            raise RuntimeError("Jobs require a committed Bronze hand-off. Blank parameters are for interactive repair.")
        return "", ""
    if (type(run_id) is not str or not JOB_RUN_ID.fullmatch(run_id)
            or type(poll_id) is not str or not POLL_ID.fullmatch(poll_id)):
        raise RuntimeError("Scheduled DrugSafety task requires an exact committed Bronze poll hand-off.")
    return run_id, poll_id


def check_poll_handoff(handoff, observed_poll, observed_run):
    expected_run, expected_poll = handoff
    if expected_poll and expected_poll != observed_poll:
        raise RuntimeError("Job hand-off poll does not match the committed Bronze poll or refresh plan.")
    if expected_run and observed_run != expected_run:
        raise RuntimeError("The committed Bronze poll or refresh plan belongs to a different Databricks job run.")


def check_bronze_handoff(handoff, poll_id, rows):
    if handoff[0]:
        for row in rows:
            check_poll_handoff(handoff, poll_id, row.asDict().get("job_run_id"))


def _unique_json_object(pairs):
    values = {}
    for key, value in pairs:
        if key in values:
            raise ValueError("Duplicate refresh state JSON key.")
        values[key] = value
    return values


def _finite_float(value):
    number = float(value)
    if not math.isfinite(number):
        raise ValueError("Nonfinite refresh plan number")
    return number


def parse_state(row):
    if row["status"] not in ("started", "succeeded", "quality_failed"):
        raise RuntimeError("Invalid refresh state status.")
    encoded = row["plan"]
    if type(encoded) is not str or len(encoded) > MAX_PLAN_BYTES or len(encoded.encode("utf-8")) > MAX_PLAN_BYTES:
        raise RuntimeError("Invalid refresh state plan byte budget.")
    try:
        plan = json.loads(encoded, object_pairs_hook=_unique_json_object,
                          parse_float=_finite_float, parse_constant=_finite_float)
    except (TypeError, ValueError) as exc:
        raise RuntimeError("Invalid refresh state plan.") from exc
    if (not isinstance(plan, dict) or not isinstance(row["poll_id"], str)
            or not row["poll_id"].strip() or plan.get("poll_id") != row["poll_id"]):
        raise RuntimeError("Refresh state poll identity does not match its plan.")
    job = plan.get("job_run_id", "")
    if type(job) is not str or job and not JOB_RUN_ID.fullmatch(job):
        raise RuntimeError("Refresh state has an invalid writer identity.")
    return row["status"], plan


def legacy_head(rows):
    if not rows:
        return None
    head = rows[0]
    if head["observed_at"] is None:
        raise RuntimeError("Legacy refresh-state head lacks an observation timestamp.")
    # Two rows with the same full ordering key have no deterministic winner.
    ordering = ("observed_at", "status", "poll_id")
    if len(rows) > 1 and all(rows[1][key] == head[key] for key in ordering):
        raise RuntimeError("Conflicting DrugSafety360 legacy refresh-state heads.")
    return parse_state(head)


def checked_sequence(state):
    """Check the entire sequence column, including collisions below the head."""
    if "event_sequence" not in state.columns:
        return 0
    if not isinstance(state.schema["event_sequence"].dataType, LongType):
        raise RuntimeError("Invalid refresh state sequence type.")
    seq = F.col("event_sequence")
    low, high, entries, distinct = state.agg(
        F.min(seq), F.max(seq), F.count(seq), F.countDistinct(seq)).first()
    if entries != distinct:
        raise RuntimeError("Conflicting DrugSafety360 refresh-state sequences.")
    if entries and low < 1:
        raise RuntimeError("Invalid refresh state sequence.")
    return high or 0


def latest_state(spark, ops):
    name = f"{ops}.refresh_state"
    if not spark.catalog.tableExists(name):
        return None
    state = spark.table(name)
    legacy_order = [F.desc("observed_at"), F.desc("status"), F.desc("poll_id")]
    if not checked_sequence(state):
        return legacy_head(state.orderBy(*legacy_order).limit(2).collect())

    latest = state.orderBy(F.desc_nulls_last("event_sequence"), *legacy_order).limit(2).collect()
    if not latest:
        return None
    row = latest[0]
    if (len(latest) == 2 and row["event_sequence"] is not None
            and latest[1]["event_sequence"] == row["event_sequence"]):
        raise RuntimeError("Conflicting DrugSafety360 refresh-state sequences.")
    if row["event_sequence"] is None:
        return legacy_head(latest)
    if row["event_sequence"] < 1:
        raise RuntimeError("Invalid refresh state sequence.")
    return parse_state(row)


def validate_snapshot_set(snapshot_ids):
    if (not isinstance(snapshot_ids, dict) or set(snapshot_ids) != set(SILVER_MARTS)
            or any(not isinstance(value, str) or not value.strip() for value in snapshot_ids.values())):
        raise RuntimeError("Refresh plan requires an exact nonempty three-source snapshot set.")


def validate_plan_membership(plan):
    validate_snapshot_set(plan.get("snapshots"))
    for layer in ("silver", "gold"):
        selected = plan.get(layer)
        if (not isinstance(selected, list)
                or any(not isinstance(source, str) or source not in SILVER_MARTS for source in selected)
                or len(set(selected)) != len(selected)):
            raise RuntimeError(f"Invalid refresh plan {layer} source membership.")
    if not set(plan["silver"]) <= set(plan["gold"]):
        raise RuntimeError("Every refreshed Silver source must also refresh its Gold marts.")
    generations = plan.get("gold_generations")
    release_id = plan.get("gold_release_id")
    expected_head = plan.get("gold_expected_head")
    sequence = plan.get("gold_expected_sequence")
    def valid_id(value):
        return isinstance(value, str) and re.fullmatch(r"[0-9a-f]{32}", value) is not None
    if (not isinstance(generations, dict) or set(generations) != MART_NAMES
            or not valid_id(release_id) or any(not valid_id(value) for value in generations.values())
            or type(sequence) is not int or not 0 <= sequence <= MAX_PUBLICATION_SEQUENCE
            or (plan["gold"] and sequence == MAX_PUBLICATION_SEQUENCE)
            or (sequence == 0 and (expected_head is not None or set(plan["gold"]) != set(GOLD_MARTS)))
            or (sequence > 0 and (not valid_id(expected_head) or release_id == expected_head))):
        raise RuntimeError("Invalid refresh plan Gold generation or expected-head identity.")
    for source, marts in GOLD_MARTS.items():
        if any((generations[mart] == release_id) != (source in plan["gold"]) for mart in marts):
            raise RuntimeError("Refresh plan generation membership does not match selected Gold sources.")
    return plan


def silver_needs_repair(spark, catalog, source):
    """Check existing table metadata only. The quality gate reconciles actual rows."""
    for mart in SILVER_MARTS[source]:
        table = f"{catalog}.drugsafety360_silver.{mart}"
        if not spark.catalog.tableExists(table):
            return True
        schema = spark.table(table).schema
        for column in ("source_snapshot_id", "source_record_hash"):
            if column not in schema.names or not isinstance(schema[column].dataType, StringType):
                return True
    return False


def refresh_plan(spark, catalog, poll_id, snapshot_ids, prior, *, job_run_id=""):
    validate_snapshot_set(snapshot_ids)
    previous = prior[1] if prior and prior[0] == "succeeded" else {}
    reusable = set(SILVER_MARTS)
    if prior and prior[0] == "quality_failed":
        # Reuse only the exact subset checked before the failed activation.
        # Never reuse a candidate Gold generation from this attempt.
        previous = validate_plan_membership(prior[1])
        verified = previous.get("verified_silver")
        if (not isinstance(verified, list) or not verified
                or any(not isinstance(key, str) or key not in SILVER_MARTS for key in verified)
                or len(set(verified)) != len(verified)):
            raise RuntimeError("Invalid Silver recovery evidence.")
        reusable = set(verified)
    previous_snapshots = previous.get("snapshots", {})
    previous_versions = previous.get("versions", {})
    if (not isinstance(previous_snapshots, dict) or not isinstance(previous_versions, dict)
            or any(not isinstance(value, dict) for value in previous_versions.values())
            or (previous and any(not isinstance(value, str) or not value.strip()
                                 for value in previous_snapshots.values()))):
        raise RuntimeError("Invalid prior refresh lineage metadata.")
    plan = {"poll_id": poll_id, "job_run_id": job_run_id, "snapshots": snapshot_ids, "versions": TRANSFORM_VERSIONS,
            "silver": [], "gold": []}
    for source, snapshot in snapshot_ids.items():
        versions = previous_versions.get(source, {})
        source_changed = previous_snapshots.get(source) != snapshot
        if (source not in reusable or source_changed or versions.get("silver") != TRANSFORM_VERSIONS[source]["silver"]
                or silver_needs_repair(spark, catalog, source)):
            plan["silver"].append(source)
        if (prior and prior[0] == "quality_failed") or source in plan["silver"] or versions.get("gold") != TRANSFORM_VERSIONS[source]["gold"]:
            plan["gold"].append(source)
    plan.update(build_gold_plan(spark, f"{catalog}.drugsafety360_gold", plan["gold"]))
    return validate_plan_membership(plan)


def record_state(spark, ops, status, plan):
    encoded = json.dumps(plan, sort_keys=True, allow_nan=False)
    parse_state({"status": status, "poll_id": plan.get("poll_id"), "plan": encoded})
    table = f"{ops}.refresh_state"
    sequence = 1
    if spark.catalog.tableExists(table):
        history = spark.table(table)
        sequence += checked_sequence(history)
    if sequence > 2 ** 63 - 1:
        raise RuntimeError("Invalid refresh state sequence overflow.")
    event = spark.createDataFrame(
        [(plan["poll_id"], status, encoded, sequence)],
        "poll_id string, status string, plan string, event_sequence long",
    ).withColumn("observed_at", F.current_timestamp())
    # One Delta application ID per state table. Competing allocations of
    # the same version conflict or become a no-op. A no-op isn't proof we won.
    (event.write.format("delta").mode("append").option("mergeSchema", "true")
     .option("txnAppId", "drugsafety360:refresh_state").option("txnVersion", sequence)
     .saveAsTable(table))
    observed = (spark.table(table).where(F.col("event_sequence") >= sequence)
                .select("poll_id", "status", "plan", "event_sequence").limit(2).collect())
    if len(observed) != 1 or tuple(observed[0]) != (plan["poll_id"], status, encoded, sequence):
        raise RuntimeError("Refresh state append was suppressed, duplicated or superseded.")


def started_plan(spark, ops):
    state = latest_state(spark, ops)
    if not state or state[0] != "started":
        raise RuntimeError("No pending Silver refresh for this poll. Run Silver before Gold and quality.")
    return verify_transform_versions(state[1])


def verify_transform_versions(plan):
    if plan.get("versions") != TRANSFORM_VERSIONS:
        raise RuntimeError(
            "Transformation versions changed after Silver planning. Rerun Silver before Gold and quality."
        )
    return validate_plan_membership(plan)


def plan_for_quality(spark, ops, poll_id, *, handoff=("", "")):
    state = latest_state(spark, ops)
    if not state or state[1]["poll_id"] != poll_id:
        raise RuntimeError("No Silver refresh recorded for this committed poll.")
    plan = verify_transform_versions(state[1])
    check_poll_handoff(handoff, poll_id, plan.get("job_run_id"))
    if state[0] in {"succeeded", "quality_failed"}:
        # A direct recheck of the same candidate must still run the full gate.
        # Invalidate prior evidence first, including on an interrupted retry.
        plan = {key: value for key, value in plan.items() if key != "verified_silver"}
        record_state(spark, ops, "started", plan)
    return plan
