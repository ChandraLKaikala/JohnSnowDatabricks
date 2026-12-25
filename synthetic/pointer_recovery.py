"""Inspect synthetic pointer recovery evidence without changing the workspace."""

from collections import Counter

from synthetic.dashboard_pin import RELEASE_ID, validate_release_id
from synthetic.delta_publication import DeltaPublication, SCHEMA_NAME, literal, verified_manifest_receipt
from synthetic.publication import fixture

EVIDENCE_BUDGET = {"active": 3, "open_attempt": 1, "manifest": 2, "receipt": 2}


def recovery_evidence(run_sql, release_id, *, schema_name=SCHEMA_NAME):
    """Validate an explicitly selected last-good release even if its pointer is broken.

    Run under the synthetic single-writer maintenance window. A verified
    historical target is evidence for an operator, never permission to repair.
    """
    validate_release_id(release_id)
    reader = DeltaPublication(run_sql, schema_name=schema_name)
    state_table = reader.state_table
    release = literal(release_id)
    # Local clock strings can repeat during a daylight-saving transition.
    observed = "CAST(CASE WHEN recorded_at <= current_timestamp() THEN unix_micros(recorded_at) END AS STRING)"
    statement = f"""
        SELECT 'active' AS category, id, manifest_id, payload, {observed} AS observed_at
          FROM (SELECT id, manifest_id, payload, recorded_at FROM {state_table}
                WHERE kind='active' LIMIT 3)
        UNION ALL
        SELECT 'open_attempt', id, NULL, NULL, NULL
          FROM (SELECT id FROM {state_table} WHERE kind='attempt'
                  AND coalesce(get_json_object(payload, '$.status'), 'invalid')
                      NOT IN ('published', 'failed', 'abandoned', 'repaired', 'unchanged') LIMIT 1)
        UNION ALL
        SELECT 'manifest', id, manifest_id, payload, {observed}
          FROM (SELECT id, manifest_id, payload, recorded_at FROM {state_table} WHERE kind='manifest'
                AND (id={release} OR manifest_id={release}) LIMIT 2)
        UNION ALL
        SELECT 'receipt', id, manifest_id, payload, {observed}
          FROM (SELECT id, manifest_id, payload, recorded_at FROM {state_table}
                WHERE kind='attempt' AND manifest_id={release}
                  AND get_json_object(payload, '$.status')='published' LIMIT 2)
    """

    def observed_state():
        grouped = {key: [] for key in EVIDENCE_BUDGET}
        for row in run_sql(statement):
            if len(row) != 5 or any(value is not None and type(value) is not str for value in row):
                raise RuntimeError("Malformed synthetic pointer assessment evidence.")
            category, *fields = row
            if category not in grouped or len(grouped[category]) >= EVIDENCE_BUDGET[category]:
                raise RuntimeError("Unexpected or oversized synthetic pointer assessment evidence.")
            grouped[category].append(tuple(fields))
        return grouped

    grouped = observed_state()
    slots = grouped["active"]
    if not slots:
        pointer_state = "missing"
    elif len(slots) > 1:
        pointer_state = "duplicate_or_conflicting"
    elif slots[0][0] != "slot" or slots[0][2] is not None or not slots[0][3] or (
        slots[0][1] is not None and (
            not isinstance(slots[0][1], str) or not RELEASE_ID.fullmatch(slots[0][1])
        )
    ):
        pointer_state = "malformed"
    elif slots[0][1] is None:
        pointer_state = "empty"
    elif slots[0][1] != release_id:
        pointer_state = "points_to_another_release"
    else:
        pointer_state = "points_to_selected_release"

    if grouped["open_attempt"]:
        raise RuntimeError("Open or unreadable synthetic attempts block recovery assessment.")
    if len(grouped["manifest"]) != 1 or len(grouped["receipt"]) != 1:
        raise RuntimeError("Recovery target must have one manifest and one successful receipt.")
    manifest_key, manifest_identity, manifest_json, manifest_at = grouped["manifest"][0]
    receipt_key, receipt_identity, receipt_json, receipt_at = grouped["receipt"][0]
    if (manifest_key != release_id or manifest_identity != release_id or receipt_identity != release_id
            or not manifest_at or not receipt_at or manifest_at != receipt_at):
        raise RuntimeError("Recovery target manifest or receipt identity is invalid.")
    if pointer_state == "points_to_selected_release" and int(slots[0][3]) < int(manifest_at):
        pointer_state = "malformed"
    target = verified_manifest_receipt(manifest_json, receipt_key, receipt_json, "Recovery target")
    expected = fixture(target.get("scenario"))
    marts_verified = 0
    for source, records in expected.items():
        _, checks = reader.verified_generation(target, source, records, "Recovery target")
        marts_verified += checks["gold_marts_validated"]
    current = observed_state()
    if any(Counter(current[key]) != Counter(rows) for key, rows in grouped.items()):
        raise RuntimeError("Synthetic pointer evidence changed during assessment.")
    return {
        "pointer_state": pointer_state,
        "active_rows_observed_up_to_three": len(slots),
        "verified_release_id": release_id,
        "marts_verified": marts_verified,
    }
