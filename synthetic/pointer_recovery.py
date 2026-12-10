"""Inspect synthetic pointer recovery evidence without changing the workspace."""

from collections import Counter
import re

from synthetic.delta_publication import (
    STATE, DeltaPublication, literal, manifest_payload, strict_object,
)
from synthetic.publication import VERSIONS, fingerprint, fixture, validate

RELEASE_ID = re.compile(r"[0-9a-f]{32}")


def recovery_evidence(run_sql, release_id):
    """Validate an explicitly selected last-good release even if its pointer is broken.

    Run under the synthetic single-writer maintenance window. A verified
    historical target is evidence for an operator, never permission to repair.
    """
    if not isinstance(release_id, str) or not RELEASE_ID.fullmatch(release_id):
        raise ValueError("Supply one explicit historical synthetic release ID.")
    release = literal(release_id)
    statement = f"""
        SELECT 'active' AS category, id, manifest_id
          FROM (SELECT id, manifest_id FROM {STATE}
                WHERE kind='active' LIMIT 3)
        UNION ALL
        SELECT 'open_attempt', id, NULL
          FROM (SELECT id FROM {STATE} WHERE kind='attempt'
                  AND coalesce(get_json_object(payload, '$.status'), 'invalid')
                      NOT IN ('published', 'failed', 'abandoned', 'repaired', 'unchanged') LIMIT 1)
        UNION ALL
        SELECT 'manifest', id, payload
          FROM (SELECT id, payload FROM {STATE} WHERE kind='manifest' AND id={release} LIMIT 2)
        UNION ALL
        SELECT 'receipt', id, payload
          FROM (SELECT id, payload FROM {STATE}
                WHERE kind='attempt' AND manifest_id={release}
                  AND get_json_object(payload, '$.status')='published' LIMIT 2)
    """
    observed = list(run_sql(statement))
    grouped = {key: [] for key in ("active", "open_attempt", "manifest", "receipt")}
    for category, identity, value in observed:
        grouped[category].append((identity, value))
    slots = grouped["active"]
    if not slots:
        pointer_state = "missing"
    elif len(slots) > 1:
        pointer_state = "duplicate_or_conflicting"
    elif slots[0][0] != "slot" or (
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
    target = manifest_payload(grouped["manifest"][0][1])
    receipt = strict_object(grouped["receipt"][0][1])
    if receipt.get("status") != "published":
        raise RuntimeError("Recovery target receipt is invalid.")
    expected = fixture(target.get("scenario"))
    reader = DeltaPublication(lambda query: run_sql(query.rstrip() + " LIMIT 2"))
    marts_verified = 0
    for source, records in expected.items():
        generation = reader.generation(target["generations"][source])
        if (generation["source"], generation["fingerprint"], generation["transform_version"]) != (
            source, fingerprint(records), VERSIONS[source],
        ):
            raise RuntimeError(f"Recovery target has an unsupported synthetic contract for {source}.")
        marts_verified += validate(source, records, generation)["gold_marts_validated"]
    if Counter(map(tuple, run_sql(statement))) != Counter(map(tuple, observed)):
        raise RuntimeError("Synthetic pointer evidence changed during assessment.")
    return {
        "pointer_state": pointer_state,
        "active_rows_observed_up_to_three": len(slots),
        "verified_release_id": release_id,
        "marts_verified": marts_verified,
    }
