"""Refresh plans for the single-writer DrugSafety360 notebook job."""

import json

from pyspark.sql import functions as F

SILVER_MARTS = {
    "adr_reference": ("adr_reference_current", "adr_reference_quarantine"),
    "chemical_annotations": ("chemical_evidence_current",),
    "narrative_labels": ("narrative_labels_current",),
}
GOLD_MARTS = {
    "adr_reference": (
        "executive_metrics", "product_reference_summary", "product_reaction_associations",
        "frequency_mix", "source_flags_mix",
    ),
    "chemical_annotations": ("chemical_evidence_summary",),
    "narrative_labels": ("narrative_label_summary",),
}
# CI verifies each transformation's AST fingerprint against these identifiers.
TRANSFORM_VERSIONS = {'adr_reference': {'silver': '9fa63f9821edd0c84e1871c3829f6402c82306740ecfdbe069d6a0f6ef8c9c84',
                   'gold': '285fd75c56ec3c895bbde2ecf801de4586955388d8fb1b9c2fd1d212a22d3b55'},
 'chemical_annotations': {'silver': 'a0dbbf885ce1f57a4fe58a3670ee34a93baeb977da92ab3469a3dc385af9096b',
                          'gold': 'd39f2d210f366acd76c194079b06f8a9e0c4fcfbe1c2757290acb313a8e4e49a'},
 'narrative_labels': {'silver': '12dca380f675ded4e33dfd787bf18e4823461d5c3fa62e1778d2c6e27bb615f2',
                      'gold': '64f72a50c5a1f01ff23686964d03f3e308c43184c4997a7db938f02980b3777c'}}


def latest_state(spark, ops):
    name = f"{ops}.refresh_state"
    if not spark.catalog.tableExists(name):
        return None
    row = (spark.table(name)
           .orderBy(F.desc("observed_at"), F.desc("status"), F.desc("poll_id"))
           .first())
    if row is None:
        return None
    return row["status"], json.loads(row["plan"])


def refresh_plan(spark, catalog, poll_id, snapshot_ids, prior):
    previous = prior[1] if prior and prior[0] == "succeeded" else {}
    plan = {"poll_id": poll_id, "snapshots": snapshot_ids, "versions": TRANSFORM_VERSIONS,
            "silver": [], "gold": []}
    for source, snapshot in snapshot_ids.items():
        versions = previous.get("versions", {}).get(source, {})
        source_changed = previous.get("snapshots", {}).get(source) != snapshot
        silver_missing = any(not spark.catalog.tableExists(f"{catalog}.drugsafety360_silver.{mart}")
                             for mart in SILVER_MARTS[source])
        gold_missing = any(not spark.catalog.tableExists(f"{catalog}.drugsafety360_gold.{mart}")
                           for mart in GOLD_MARTS[source])
        if source_changed or silver_missing or versions.get("silver") != TRANSFORM_VERSIONS[source]["silver"]:
            plan["silver"].append(source)
        if source in plan["silver"] or gold_missing or versions.get("gold") != TRANSFORM_VERSIONS[source]["gold"]:
            plan["gold"].append(source)
    return plan


def record_state(spark, ops, status, plan):
    event = spark.createDataFrame(
        [(plan["poll_id"], status, json.dumps(plan, sort_keys=True))],
        "poll_id string, status string, plan string",
    ).withColumn("observed_at", F.current_timestamp())
    (event.write.format("delta").mode("append").saveAsTable(f"{ops}.refresh_state"))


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
    return plan


def plan_for_quality(spark, ops, poll_id):
    state = latest_state(spark, ops)
    if not state or state[1]["poll_id"] != poll_id:
        raise RuntimeError("No Silver refresh recorded for this committed poll.")
    plan = verify_transform_versions(state[1])
    if state[0] == "succeeded":
        # A manually repeated quality check can invalidate its earlier success.
        record_state(spark, ops, "started", plan)
    return plan
