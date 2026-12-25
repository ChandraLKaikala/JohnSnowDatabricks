"""Stage typed DrugSafety360 Gold marts and activate one validated release."""

import json
import re
from collections.abc import Iterable
from uuid import uuid4

from pyspark.sql import functions as F
from pyspark.sql.types import TimestampType

GOLD_MARTS = {
    "adr_reference": (
        "executive_metrics", "product_reference_summary", "product_reaction_associations",
        "frequency_mix", "source_flags_mix",
    ),
    "chemical_annotations": ("chemical_evidence_summary",),
    "narrative_labels": ("narrative_label_summary",),
}
MART_NAMES = frozenset(name for marts in GOLD_MARTS.values() for name in marts)
GENERATION_FIELD = "_publication_generation_id"
MANIFEST = "publication_manifest"
MAX_PUBLICATION_SEQUENCE = 2**63 - 1


def generation_table(gold, mart):
    if mart not in MART_NAMES:
        raise ValueError("Unknown DrugSafety360 Gold mart.")
    return f"{gold}.{mart}_generations"


def parse_manifest(row):
    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("duplicate manifest key")
            result[key] = value
        return result
    try:
        generations = json.loads(row["generations"], object_pairs_hook=unique_object)
    except (ValueError, TypeError, KeyError) as exc:
        raise RuntimeError("Gold publication manifest has invalid generation JSON.") from exc
    if not isinstance(generations, dict) or set(generations) != MART_NAMES or any(
        not isinstance(value, str) or not re.fullmatch("[0-9a-f]{32}", value)
        for value in generations.values()
    ):
        raise RuntimeError("Gold publication manifest has an invalid generation map.")
    if (not isinstance(row["release_id"], str) or not re.fullmatch("[0-9a-f]{32}", row["release_id"])
            or type(row["sequence"]) is not int or not 1 <= row["sequence"] <= MAX_PUBLICATION_SEQUENCE
            or not isinstance(row["poll_id"], str) or not row["poll_id"].strip()):
        raise RuntimeError("Gold publication manifest has an invalid release identity.")
    return {"release_id": row["release_id"], "sequence": row["sequence"],
            "generations": generations, "poll_id": row["poll_id"]}


def _receipt_for(release_id):
    # Count claims by either identity before requiring both to match. Otherwise
    # a second row under a different key can hide a contradictory receipt.
    return (F.col("kind") == "release") & (
        (F.col("id") == release_id) | (F.col("release_id") == release_id)
    )


def read_head(spark, gold, release_id=None):
    table = f"{gold}.{MANIFEST}"
    if not spark.catalog.tableExists(table):
        return None
    state = spark.table(table)
    if "published_at" not in state.columns or not isinstance(state.schema["published_at"].dataType, TimestampType):
        raise RuntimeError("Gold publication timestamp column is missing or invalid.")
    # Compare absolute instants, even during a repeated local clock hour on the driver.
    state = state.withColumn("published_at", F.unix_micros("published_at"))
    selection = (F.col("kind") == "active") if release_id is None else _receipt_for(release_id)
    rows = state.where(selection).limit(2).collect()
    if len(rows) > 1:
        raise RuntimeError("Gold publication control has conflicting records.")
    if not rows:
        if release_id is None and state.where(F.col("kind") == "release").limit(1).count():
            raise RuntimeError("Gold publication history exists but the active pointer is missing.")
        return None
    # Reject stray active records before selecting a slot. Historical reads
    # resolve their immutable receipt independently of the current pointer.
    if release_id is None and rows[0]["id"] != "slot":
        raise RuntimeError("Gold publication control has an invalid active pointer.")
    if rows[0]["published_at"] is None:
        raise RuntimeError("Gold publication timestamp is missing.")
    manifest = parse_manifest(rows[0])
    if release_id is not None:
        if rows[0]["id"] != release_id or manifest["release_id"] != release_id:
            raise RuntimeError("Gold publication history has conflicting release identities.")
    else:
        receipts = state.where(_receipt_for(manifest["release_id"])).limit(2).collect()
        if (len(receipts) != 1 or receipts[0]["id"] != manifest["release_id"]
                or parse_manifest(receipts[0]) != manifest
                or receipts[0]["published_at"] != rows[0]["published_at"]):
            raise RuntimeError("Gold active pointer has no unique matching immutable release receipt.")
    return manifest


def build_gold_plan(spark, gold, affected_sources):
    if isinstance(affected_sources, (str, bytes, dict)) or not isinstance(affected_sources, Iterable):
        raise ValueError("Expected a Gold source selection.")
    affected = set()
    for source in affected_sources:
        if not isinstance(source, str) or source not in GOLD_MARTS or source in affected:
            raise ValueError("Unknown Gold source or repeated selection in the refresh plan.")
        affected.add(source)
    head = read_head(spark, gold)
    previous = head["generations"] if head else {}
    for source, marts in GOLD_MARTS.items():
        if any(mart not in previous or not spark.catalog.tableExists(generation_table(gold, mart))
               for mart in marts):
            affected.add(source)
    if head and affected and head["sequence"] == MAX_PUBLICATION_SEQUENCE:
        raise RuntimeError("Gold publication sequence is exhausted.")
    generation = uuid4().hex
    return {
        "gold": [source for source in GOLD_MARTS if source in affected],
        "gold_expected_head": head["release_id"] if head else None,
        "gold_expected_sequence": head["sequence"] if head else 0,
        "gold_release_id": generation,
        "gold_generations": {
            mart: generation if source in affected else previous[mart]
            for source, marts in GOLD_MARTS.items() for mart in marts
        },
    }


def staging_plan(spark, gold, plan):
    """Check a persisted plan once before any generation write."""
    if not plan["gold"]:
        return plan
    head = read_head(spark, gold)
    target = plan["gold_release_id"]
    if head and head["release_id"] == target:
        # The prior activation may have committed before its acknowledgement
        # or the final refresh-state append. Leave all published rows untouched.
        if (head["sequence"] != plan["gold_expected_sequence"] + 1
                or head["poll_id"] != plan["poll_id"]
                or head["generations"] != plan["gold_generations"]):
            raise RuntimeError("Gold staging conflicts with an active publication.")
        return {**plan, "gold": []}
    if ((head["release_id"] if head else None) != plan["gold_expected_head"]
            or (head["sequence"] if head else 0) != plan["gold_expected_sequence"]):
        raise RuntimeError("Gold staging baseline changed. Replan from the active release.")
    if head:
        # Inherited generation IDs remain occupied even if a historical
        # release receipt is damaged or missing.
        if target in head["generations"].values():
            raise RuntimeError("Gold staging would reuse an active Gold generation.")
        if any(value != target and value != head["generations"][mart]
               for mart, value in plan["gold_generations"].items()):
            raise RuntimeError("Gold staging cannot substitute a different inherited generation.")
        if read_head(spark, gold, target):
            raise RuntimeError("Gold staging would reuse a previously published release ID.")
    return plan


def stage_mart(spark, gold, plan, mart, frame):
    generation = plan["gold_generations"][mart]
    if generation != plan["gold_release_id"]:
        raise RuntimeError("Attempted to rewrite a previously published Gold generation.")
    if any(column.lower() == GENERATION_FIELD for column in frame.columns):
        raise ValueError("Gold input already contains the reserved generation column.")
    # One idempotent Delta transaction per immutable mart generation.
    # A restarted Gold task cannot append a second copy or overwrite rows.
    (frame.withColumn(GENERATION_FIELD, F.lit(generation))
     .write.format("delta").mode("append")
     .option("txnAppId", f"drugsafety360:{mart}:{generation}").option("txnVersion", 0)
     .saveAsTable(generation_table(gold, mart)))


def read_generation(spark, gold, mart, generation):
    return (spark.table(generation_table(gold, mart))
            .where(F.col(GENERATION_FIELD) == generation).drop(GENERATION_FIELD))


def candidate_mart(spark, gold, plan, mart):
    return read_generation(spark, gold, mart, plan["gold_generations"][mart])


def published_mart(spark, gold, mart, release_id):
    """Read the release ID pinned by a caller across multiple mart queries."""
    # read_head(None) deliberately resolves the moving head. A caller that
    # requested a pinned read must never fall back to it.
    if not isinstance(release_id, str) or not re.fullmatch("[0-9a-f]{32}", release_id):
        raise ValueError("A pinned Gold read requires a valid release ID.")
    manifest = read_head(spark, gold, release_id)
    if not manifest:
        raise RuntimeError("The requested DrugSafety360 Gold release does not exist.")
    frame = read_generation(spark, gold, mart, manifest["generations"][mart])
    # Activation requires nonempty Silver inputs. Each grouped mart therefore
    # has at least one unfiltered row, and the executive mart has exactly one.
    if mart == "executive_metrics":
        if "reference_rows" not in frame.columns:
            raise RuntimeError("Missing published executive reference count.")
        counts = frame.select("reference_rows").limit(2).collect()
        if not counts:
            raise RuntimeError("The published Gold generation is missing.")
        if len(counts) != 1:
            raise RuntimeError("The published executive generation is ambiguous.")
        count = counts[0]["reference_rows"]
        if type(count) is not int or count < 0:
            raise RuntimeError("Invalid published executive reference count.")
    elif frame.limit(1).count() == 0:
        raise RuntimeError("The published Gold generation is missing.")
    return frame


def sql_text(value):
    if value is None:
        return "CAST(NULL AS STRING)"
    return f"decode(unhex('{value.encode().hex()}'), 'UTF-8')"


def atomic_merge(spark, gold, plan):
    expected_sequence = plan["gold_expected_sequence"]
    if type(expected_sequence) is not int or not 0 <= expected_sequence < MAX_PUBLICATION_SEQUENCE:
        raise ValueError("Gold publication sequence cannot be incremented.")
    table = f"{gold}.{MANIFEST}"
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table} (
            kind STRING NOT NULL, id STRING NOT NULL, release_id STRING NOT NULL,
            sequence BIGINT NOT NULL, generations STRING NOT NULL,
            poll_id STRING NOT NULL, published_at TIMESTAMP NOT NULL
        ) USING DELTA TBLPROPERTIES ('delta.isolationLevel' = 'Serializable')
    """).collect()
    target = plan["gold_release_id"]
    generations = json.dumps(plan["gold_generations"], sort_keys=True)
    sequence = expected_sequence + 1
    latest = sql_text(plan["gold_expected_head"])
    poll = sql_text(plan["poll_id"])
    common = (f"{sql_text(target)} AS release_id, {sequence} AS sequence, "
              f"{sql_text(generations)} AS generations, {poll} AS poll_id")
    # Recheck in the mutation snapshot. A missing pointer after staging
    # cannot bootstrap over history, and a surviving slot alone cannot
    # substitute for its unique immutable receipt.
    if plan["gold_expected_head"] is None:
        baseline = f"NOT EXISTS (SELECT 1 FROM {table})"
    else:
        # Recheck inheritance in the same snapshot as the mutation. A
        # different historical generation can contain identical aggregates.
        # Each rebuilt mart must move off its current generation. NULL
        # comparisons fail closed if a predecessor entry has disappeared.
        generation_checks = []
        for mart in sorted(MART_NAMES):
            candidate = plan["gold_generations"][mart]
            operator = "<>" if candidate == target else "="
            generation_checks.append(
                f"get_json_object(head.generations, '$.{mart}') {operator} {sql_text(candidate)}"
            )
        baseline = f"""
            (SELECT count(*) FROM {table} WHERE kind='active') = 1
            AND EXISTS (
                SELECT 1 FROM {table} AS head
                JOIN {table} AS receipt ON receipt.kind='release'
                  AND (receipt.id=head.release_id OR receipt.release_id=head.release_id)
                WHERE head.kind='active' AND head.id='slot'
                  AND head.release_id={latest} AND head.sequence={sequence - 1}
                HAVING count(*)=1 AND count_if(
                    receipt.id=head.release_id AND receipt.release_id=head.release_id
                    AND receipt.sequence=head.sequence AND receipt.poll_id=head.poll_id
                    AND receipt.generations=head.generations AND receipt.published_at=head.published_at
                    AND {" AND ".join(generation_checks)}
                )=1
            )
            AND NOT EXISTS (
                SELECT 1 FROM {table} WHERE kind='release'
                  AND (id={sql_text(target)} OR release_id={sql_text(target)})
            )
        """
    rows = spark.sql(f"""
        MERGE INTO {table} AS target
        USING (
            SELECT candidate.* FROM (
                SELECT 'active' AS kind, 'slot' AS id, {common}
                UNION ALL
                SELECT 'release' AS kind, {sql_text(target)} AS id, {common}
            ) AS candidate
            WHERE {baseline}
        ) AS entry
        ON target.kind=entry.kind AND target.id=entry.id
        WHEN MATCHED AND entry.kind='active' THEN UPDATE SET
            release_id=entry.release_id, sequence=entry.sequence,
            generations=entry.generations, poll_id=entry.poll_id,
            published_at=current_timestamp()
        WHEN NOT MATCHED THEN INSERT (
            kind, id, release_id, sequence, generations, poll_id, published_at
        ) VALUES (
            entry.kind, entry.id, entry.release_id, entry.sequence,
            entry.generations, entry.poll_id, current_timestamp()
        )
    """).collect()
    if len(rows) != 1 or not rows[0]:
        raise RuntimeError("Missing or ambiguous Gold mutation acknowledgement.")
    affected = rows[0][0]
    if type(affected) is not int and (type(affected) is not str or affected not in ("0", "2")):
        raise RuntimeError("Invalid Gold mutation acknowledgement.")
    if affected in (0, "0"):
        raise RuntimeError("Gold publication was superseded. Replan from the active release.")
    if affected not in (2, "2"):
        raise RuntimeError("Unexpected Gold mutation acknowledgement.")


def verified_active(spark, gold, release_id, generations, sequence):
    head = read_head(spark, gold)
    if (not head or head["release_id"] != release_id or head["generations"] != generations
            or head["sequence"] != sequence):
        raise RuntimeError("The validated Gold plan no longer matches the active release.")


def activate_validated(spark, gold, plan):
    if not plan["gold"]:
        verified_active(spark, gold, plan["gold_expected_head"], plan["gold_generations"],
                        plan["gold_expected_sequence"])
        return
    after = plan["gold_release_id"]
    existing = read_head(spark, gold, after)
    if not existing:
        try:
            atomic_merge(spark, gold, plan)
        except Exception:
            committed = read_head(spark, gold, after)
            if not committed:
                raise
        existing = read_head(spark, gold, after)
    expected_sequence = plan["gold_expected_sequence"] + 1
    if (not existing or existing["poll_id"] != plan["poll_id"]
            or existing["generations"] != plan["gold_generations"]
            or existing["sequence"] != expected_sequence):
        raise RuntimeError("The Gold publication receipt does not match the validated plan.")
    verified_active(spark, gold, after, plan["gold_generations"], expected_sequence)
