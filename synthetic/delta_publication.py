"""Publish generated fixtures to a dedicated Databricks Delta schema."""

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
import json
import math
import re
from uuid import uuid4

from synthetic.publication import (
    SCENARIOS, VERSIONS, build_marts, change_summary, encode, fingerprint, fixture,
    normalize, record_changes, record_change_details, source_schema, typed_changes, validate,
)

SCHEMA_NAME = "workspace.drugsafety360_synthetic"
GENERATIONS = f"{SCHEMA_NAME}.source_generations"
STATE = f"{SCHEMA_NAME}.publication_state"
_RELEASE_ID = re.compile(r"[0-9a-f]{32}")
_GENERATION_ID = re.compile(r"[0-9a-f]{64}")


def _history_integer(value):
    if type(value) is str and re.fullmatch(r"0|[1-9][0-9]{0,18}", value):
        value = int(value)
    if type(value) is not int or not 0 <= value <= 2**63 - 1:
        raise RuntimeError("Invalid Delta history integer evidence.")
    return value


def literal(value):
    """Use a SQL expression with no text escaping or source interpolation."""
    if value is None:
        return "NULL"
    return f"decode(unhex('{value.encode().hex()}'), 'UTF-8')"



def strict_object(payload):
    def unique_pairs(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("Duplicate JSON key")
            result[key] = value
        return result
    def invalid_constant(_):
        raise ValueError("Nonfinite JSON number")
    def finite_float(value):
        number = float(value)
        if not math.isfinite(number):
            raise ValueError("Nonfinite JSON number")
        return number
    value = json.loads(payload, object_pairs_hook=unique_pairs, parse_constant=invalid_constant,
                       parse_float=finite_float)
    if not isinstance(value, dict):
        raise ValueError("Expected JSON object")
    return value


def _validate_typed_changes(details):
    """Validate the retained typed ADR display contract without rewriting it."""
    fields = {"kind", "product", "substance", "reaction", "field", "before", "after"}
    if type(details) is not list:
        raise RuntimeError("Synthetic manifest has invalid typed change evidence.")
    seen = {}
    labels = {"term", "pt", "soc", "frequency", "warning", "trial", "postmarketing", "label_combination"}
    for row in details:
        if (type(row) is not dict or set(row) != fields
                or row["kind"] not in ("added", "removed", "revised")
                or any(type(row[name]) is not str or not row[name] for name in ("product", "reaction"))
                or row["substance"] is not None and type(row["substance"]) is not str
                or type(row["before"]) is not list or type(row["after"]) is not list):
            raise RuntimeError("Synthetic manifest has invalid typed change evidence.")
        if row["kind"] != "revised":
            if row["field"] is not None or row["before"] or row["after"]:
                raise RuntimeError("Synthetic manifest has invalid typed change evidence.")
        elif (type(row["field"]) is not str or row["field"] not in labels
              or not row["before"] or not row["after"]):
            raise RuntimeError("Synthetic manifest has invalid typed change evidence.")
        key = (row["product"], row["substance"], row["reaction"])
        fields_seen = seen.setdefault(key, set())
        if (row["field"] in fields_seen or fields_seen and (
                row["field"] in (None, "label_combination") or None in fields_seen or "label_combination" in fields_seen)):
            raise RuntimeError("Synthetic manifest has conflicting typed change evidence.")
        fields_seen.add(row["field"])
        for value in (*row["before"], *row["after"]):
            if (type(value) is not dict or set(value) != {"value", "count"}
                    or value["value"] is not None and type(value["value"]) is not str
                    or type(value["count"]) is not int or not 1 <= value["count"] <= 2**63 - 1):
                raise RuntimeError("Synthetic manifest has invalid typed change evidence.")
        if row["kind"] == "revised":
            before, after = ({v["value"]: v["count"] for v in row[side]} for side in ("before", "after"))
            if before == after or len(before) != len(row["before"]) or len(after) != len(row["after"]):
                raise RuntimeError("Synthetic manifest has inconsistent typed change evidence.")


def checked_details(changes):
    try:
        details = typed_changes(changes)
    except (KeyError, TypeError, ValueError, AttributeError) as exc:
        raise RuntimeError("Malformed synthetic association change evidence.") from exc
    _validate_typed_changes(details)
    return details


def manifest_payload(payload):
    try:
        manifest = strict_object(payload)
        generations = manifest["generations"]
        if (not isinstance(generations, dict) or set(generations) != set(VERSIONS)
                or any(not isinstance(value, str) or not re.fullmatch(r"[0-9a-f]{64}", value)
                       for value in generations.values())
                or len(set(generations.values())) != len(generations)):
            raise ValueError("Invalid generation references")
    except (TypeError, ValueError, KeyError):
        raise RuntimeError("Synthetic manifest has invalid generation references.") from None
    # Absent/null details are legacy input for the existing guarded migration.
    # An explicitly typed empty list is valid and remains unchanged.
    if manifest.get("change_details") is not None:
        _validate_typed_changes(manifest["change_details"])
        if "changes" in manifest and checked_details(manifest["changes"]) != manifest["change_details"]:
            raise RuntimeError("Synthetic manifest disagrees with its recorded change evidence.")
    return manifest


def verified_manifest_receipt(payload, receipt_id, receipt_json, context):
    """The current release needs the same receipt evidence as a rollback target."""
    if not isinstance(receipt_id, str) or not re.fullmatch(r"[0-9a-f]{32}", receipt_id):
        raise RuntimeError(f"{context} receipt identity is incomplete.")
    target = manifest_payload(payload)
    try:
        receipt = strict_object(receipt_json)
    except (TypeError, ValueError):
        raise RuntimeError(f"{context} has invalid receipt evidence.") from None
    scenario = target.get("scenario")
    if scenario not in SCENARIOS or receipt.get("status") != "published" or receipt.get("scenario") != scenario:
        raise RuntimeError(f"{context} receipt does not match the recorded scenario.")
    return target


def mutation_count(rows, allowed):
    if (not isinstance(rows, Sequence) or isinstance(rows, (str, bytes)) or len(rows) != 1
            or not isinstance(rows[0], Sequence) or isinstance(rows[0], (str, bytes)) or not rows[0]):
        raise RuntimeError("Missing or ambiguous Delta mutation acknowledgement")
    value = rows[0][0]
    if type(value) is str and re.fullmatch(r"0|[1-9][0-9]{0,18}", value):
        value = int(value)
    if type(value) is int and 0 <= value <= 2**63 - 1 and value in allowed:
        return value
    raise RuntimeError("Invalid Delta mutation acknowledgement")


class MissingGeneration(RuntimeError):
    """A referenced immutable generation is absent."""


@dataclass
class DeltaPublication:
    """The callable runs one Spark SQL statement and returns its result rows."""

    run_sql: Callable[[str], Sequence[Sequence]]
    schema_name: str = SCHEMA_NAME

    def __post_init__(self):
        # Acceptance uses fresh generated-data namespaces, never provider tables.
        if (type(self.schema_name) is not str or not re.fullmatch(
                r"workspace\.drugsafety360_synthetic(?:_acceptance_[0-9a-f]{32})?",
                self.schema_name)):
            raise ValueError("Use the synthetic schema or an isolated acceptance namespace.")

    @property
    def generations_table(self):
        return f"{self.schema_name}.source_generations"

    @property
    def state_table(self):
        return f"{self.schema_name}.publication_state"

    def initialize(self):
        self.run_sql(f"CREATE SCHEMA IF NOT EXISTS {self.schema_name}")
        self.run_sql(f"""
            CREATE TABLE IF NOT EXISTS {self.generations_table} (
                id STRING NOT NULL, source STRING NOT NULL, fingerprint STRING NOT NULL,
                transform_version STRING NOT NULL, silver_rows STRING NOT NULL,
                gold_rows STRING NOT NULL
            ) USING DELTA
        """)
        self.run_sql(f"""
            CREATE TABLE IF NOT EXISTS {self.state_table} (
                kind STRING NOT NULL, id STRING NOT NULL, manifest_id STRING,
                payload STRING, recorded_at TIMESTAMP NOT NULL
            ) USING DELTA
        """)
        self.run_sql(f"""
            MERGE INTO {self.state_table} AS target USING (
                SELECT 'active' AS kind, 'slot' AS id
                WHERE NOT EXISTS (SELECT 1 FROM {self.state_table})
                  AND NOT EXISTS (SELECT 1 FROM {self.generations_table})
            ) AS entry
            ON target.kind = entry.kind AND target.id = entry.id
            WHEN NOT MATCHED THEN INSERT (kind, id, manifest_id, payload, recorded_at)
            VALUES ('active', 'slot', NULL, NULL, current_timestamp())
        """)
        self.active_manifest()

    def _publication_history(self):
        # Failed, abandoned and open attempts can legitimately precede the
        # first activation. A published receipt is history even if its manifest
        # has since disappeared.
        return f"""SELECT id FROM {self.state_table}
                   WHERE kind='manifest' OR (
                       kind='attempt' AND get_json_object(payload, '$.status')='published'
                   )"""

    def active_manifest(self):
        rows = self.run_sql(f"""
            SELECT CASE WHEN active.recorded_at <= current_timestamp() THEN active.id END,
                   active.payload, active.manifest_id,
                   CASE WHEN manifest.id=manifest.manifest_id
                              AND manifest.recorded_at = receipt.recorded_at
                              AND manifest.recorded_at <= active.recorded_at THEN manifest.manifest_id END,
                   manifest.payload, receipt.id, receipt.payload
            FROM {self.state_table} AS active
            LEFT JOIN {self.state_table} AS manifest ON manifest.kind = 'manifest'
                AND (manifest.id = active.manifest_id OR manifest.manifest_id = active.manifest_id)
            LEFT JOIN {self.state_table} AS receipt ON receipt.kind = 'attempt' AND receipt.manifest_id = active.manifest_id
                AND get_json_object(receipt.payload, '$.status') = 'published'
            WHERE active.kind = 'active'
            LIMIT 2
        """)
        if len(rows) > 1:
            raise RuntimeError("Conflicting synthetic publication pointers, manifests or receipts; activation blocked.")
        if not rows:
            raise RuntimeError("The initialized synthetic publication has no active pointer.")
        if len(rows[0]) != 7 or rows[0][0] != "slot" or rows[0][1] is not None:
            raise RuntimeError("Malformed synthetic active pointer")
        _, _, manifest_id, recorded_id, payload, receipt_id, receipt_json = rows[0]
        if manifest_id is None:
            if any(value is not None for value in rows[0][3:]):
                raise RuntimeError("Malformed empty synthetic active pointer")
            history = self.run_sql(f"{self._publication_history()} LIMIT 1")
            if history:
                raise RuntimeError("Synthetic publication history exists but the active pointer is empty.")
            return None, {}
        if payload is None:
            raise RuntimeError("The active synthetic pointer references a missing manifest.")
        if receipt_id is None:
            raise RuntimeError("The active synthetic manifest has no successful publication receipt.")
        if (not isinstance(manifest_id, str) or not re.fullmatch(r"[0-9a-f]{32}", manifest_id)
                or recorded_id != manifest_id):
            raise RuntimeError("Malformed synthetic active manifest identity.")
        return manifest_id, verified_manifest_receipt(payload, receipt_id, receipt_json, "Active release")

    def abandon_stale_attempts(self, *, age_minutes=60, limit=25):
        if type(age_minutes) is not int or not 15 <= age_minutes <= 1440:
            raise ValueError("Use a receipt age of 15 to 1440 minutes.")
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError("Select 1 to 100 stale receipts.")
        active_id, _ = self.active_manifest()
        rows = self.run_sql(f"""
            SELECT id, manifest_id, payload
            FROM {self.state_table}
            WHERE kind='attempt' AND get_json_object(payload, '$.status')='started'
              AND recorded_at < timestampadd(MINUTE, -{age_minutes}, current_timestamp())
            ORDER BY recorded_at, id
            LIMIT {limit}
        """)
        # Validate the entire bounded receipt page before changing any receipt.
        pending = []
        seen = set()
        if len(rows) > limit:
            raise RuntimeError("Stale receipt page exceeds its budget.")
        for row in rows:
            if len(row) != 3:
                raise RuntimeError("Malformed stale receipt.")
            attempt, prior_id, payload = row
            try:
                report = strict_object(payload)
            except (TypeError, ValueError) as error:
                raise RuntimeError("Malformed stale receipt.") from error
            if (type(attempt) is not str or not _RELEASE_ID.fullmatch(attempt) or attempt in seen
                    or (prior_id is not None and (type(prior_id) is not str or not _RELEASE_ID.fullmatch(prior_id)))
                    or report.get("status") != "started"):
                raise RuntimeError("Malformed or duplicate stale receipt.")
            seen.add(attempt)
            pending.append((attempt, prior_id, report))
        abandoned = []
        for attempt, prior_id, report in pending:
            result = self.finish_attempt(attempt, "abandoned", prior_id, {
                **report,
                "reason": "stale unfinished attempt",
                "active_id_at_reconciliation": active_id,
            })
            if result == 1:
                abandoned.append(attempt)
        return abandoned

    def verified_generation(self, manifest, source, records, context):
        """Bind a content-addressed generation to the requested scenario and release."""
        candidate = self.generation(manifest["generations"][source])
        if candidate["source"] != source:
            raise RuntimeError(f"{context} references a generation from another source.")
        expected = [fingerprint(records), VERSIONS[source]]
        if [candidate["fingerprint"], candidate["transform_version"]] != expected:
            raise RuntimeError(f"{context} has an unsupported contract for {source}.")
        # Older manifests can lack contracts. An explicitly recorded contract
        # must agree with both the generated inputs and the retained generation.
        if "contracts" in manifest:
            contracts = manifest["contracts"]
            if (not isinstance(contracts, dict) or set(contracts) != set(VERSIONS)
                    or contracts[source] not in (expected, tuple(expected))):
                raise RuntimeError(f"{context} has an inconsistent manifest contract for {source}.")
        try:
            checks = validate(source, records, candidate)
        except (ValueError, TypeError, KeyError) as exc:
            raise RuntimeError(f"{context} has inconsistent generation content for {source}.") from exc
        return candidate, checks

    def active_gold(self):
        _, manifest = self.active_manifest()
        if not manifest:
            return {}
        published = {}
        sources = fixture(manifest["scenario"])
        for source, records in sources.items():
            candidate, _ = self.verified_generation(manifest, source, records, "Active release")
            published.update(json.loads(candidate["gold_rows"]))
        return published

    def generation(self, generation_id):
        rows = self.run_sql(f"""
            SELECT source, fingerprint, transform_version, silver_rows, gold_rows
            FROM {self.generations_table} WHERE id = {literal(generation_id)}
            LIMIT 2
        """)
        if not rows:
            raise MissingGeneration("Referenced synthetic generation is missing.")
        if len(rows) != 1:
            raise RuntimeError("Duplicate immutable synthetic generation identifier.")
        if len(rows[0]) != 5 or any(type(value) is not str for value in rows[0]):
            raise RuntimeError("Malformed immutable synthetic generation row.")
        candidate = dict(zip(
            ("source", "fingerprint", "transform_version", "silver_rows", "gold_rows"), rows[0]
        ))
        if fingerprint([candidate]) != generation_id:
            raise RuntimeError("Synthetic generation does not match its content identifier.")
        return candidate

    def stage(self, source, records, *, expected_id=None):
        silver = normalize(source, records)
        candidate = dict(
            source=source, fingerprint=fingerprint(records), transform_version=VERSIONS[source],
            silver_rows=encode(silver), gold_rows=encode(build_marts(source, silver)),
        )
        generation_id = fingerprint([candidate])
        if expected_id is not None and generation_id != expected_id:
            raise RuntimeError(f"Cannot reconstruct the missing generation for {source}.")
        values = ", ".join(literal(value) for value in (generation_id, *candidate.values()))
        self.run_sql(f"""
            MERGE INTO {self.generations_table} AS target USING (SELECT {literal(generation_id)} AS id) AS entry
            ON target.id = entry.id
            WHEN NOT MATCHED THEN INSERT (id, source, fingerprint, transform_version, silver_rows, gold_rows)
            VALUES ({values})
        """)
        return generation_id

    def attempt_result(self, attempt):
        rows = self.run_sql(f"""
            SELECT get_json_object(payload, '$.status'), manifest_id
            FROM {self.state_table} WHERE kind='attempt' AND id={literal(attempt)}
            LIMIT 2
        """)
        if len(rows) != 1 or len(rows[0]) != 2:
            raise RuntimeError("Expected one synthetic publication receipt.")
        status, manifest_id = rows[0]
        if status not in ("started", "published", "failed", "abandoned", "repaired", "unchanged"):
            raise RuntimeError("Invalid synthetic receipt status")
        if manifest_id is not None and (type(manifest_id) is not str or not _RELEASE_ID.fullmatch(manifest_id)):
            raise RuntimeError("Invalid synthetic receipt manifest identity")
        if status in ("published", "repaired", "unchanged") and manifest_id is None:
            raise RuntimeError("Missing synthetic receipt manifest identity")
        return status, manifest_id

    def finish_attempt(self, attempt, status, manifest_id, report):
        if status not in ("failed", "abandoned", "repaired", "unchanged"):
            raise ValueError("Invalid nonactivation receipt transition")
        rows = self.run_sql(f"""
            UPDATE {self.state_table} SET
                manifest_id = {literal(manifest_id)},
                payload = {literal(encode({**report, "status": status}))},
                recorded_at = current_timestamp()
            WHERE kind='attempt' AND id={literal(attempt)}
              AND get_json_object(payload, '$.status')='started'
              AND manifest_id <=> {literal(manifest_id)}
              AND (SELECT count(*) FROM {self.state_table} WHERE kind='attempt' AND id={literal(attempt)}) = 1
        """)
        return mutation_count(rows, {0, 1})

    def _activation_baseline(self, previous_id):
        """Recheck the prior manifest and receipt in the MERGE snapshot."""
        if previous_id is None:
            return f"NOT EXISTS ({self._publication_history()})"
        prior = literal(previous_id)
        scenarios = ", ".join(literal(name) for name in SCENARIOS)
        # Count all claims before enforcing both keys. Filtering out malformed
        # identities first could hide a second, conflicting manifest.
        return f"""EXISTS (
            SELECT 1 FROM {self.state_table}
            WHERE kind='active'
               OR (kind='manifest' AND (id={prior} OR manifest_id={prior}))
               OR (kind='attempt' AND manifest_id={prior}
                   AND get_json_object(payload, '$.status')='published')
            HAVING count(*)=3 AND count(recorded_at)=3
               AND max(CASE WHEN kind='manifest' THEN recorded_at END)
                   = max(CASE WHEN kind='attempt' THEN recorded_at END)
               AND max(CASE WHEN kind='manifest' THEN recorded_at END)
                   <= max(CASE WHEN kind='active' THEN recorded_at END)
               AND max(recorded_at) <= current_timestamp()
               AND count_if(kind='manifest' AND id=manifest_id
                            AND get_json_object(payload, '$.scenario') IN ({scenarios}))=1
               AND count_if(kind='attempt' AND length(id)=32 AND id RLIKE '^[0-9a-f]{{32}}$')=1
               AND min(CASE WHEN kind='manifest' THEN get_json_object(payload, '$.scenario') END)
                   = min(CASE WHEN kind='attempt' THEN get_json_object(payload, '$.scenario') END)
        )"""

    def activate(self, attempt, previous_id, manifest_id, manifest, report):
        if (not isinstance(manifest_id, str) or not manifest_id.strip()
                or manifest_id == previous_id):
            raise ValueError("Activation requires a new release identity")
        published = encode({**report, "status": "published"})
        columns = ("kind", "id", "manifest_id", "payload")
        candidates = (
            ("active", "slot", manifest_id, None),
            ("manifest", manifest_id, manifest_id, encode(manifest)),
            ("attempt", attempt, manifest_id, published),
        )
        source = " UNION ALL ".join(
            "SELECT " + ", ".join(
                f"{literal(value)} AS {column}" for column, value in zip(columns, row)
            )
            for row in candidates
        )
        rows = self.run_sql(f"""
            MERGE INTO {self.state_table} AS target
            USING (
                SELECT candidate.*
                FROM ({source}) AS candidate
                WHERE (SELECT count(*) FROM {self.state_table}
                       WHERE kind='active') = 1
                  AND EXISTS (
                    SELECT 1 FROM {self.state_table}
                    WHERE kind='active' AND id='slot' AND payload IS NULL
                      AND recorded_at <= current_timestamp()
                      AND manifest_id <=> {literal(previous_id)}
                ) AND {self._activation_baseline(previous_id)}
                  AND (SELECT count(*) FROM {self.state_table}
                       WHERE kind='attempt' AND id={literal(attempt)}) = 1
                  AND EXISTS (
                    SELECT 1 FROM {self.state_table}
                    WHERE kind='attempt' AND id={literal(attempt)}
                      AND recorded_at <= current_timestamp()
                      AND manifest_id <=> {literal(previous_id)}
                      AND get_json_object(payload, '$.status')='started'
                ) AND NOT EXISTS (
                    SELECT 1 FROM {self.state_table}
                    WHERE (kind='manifest' AND (id={literal(manifest_id)} OR manifest_id={literal(manifest_id)}))
                       OR (kind='attempt' AND manifest_id={literal(manifest_id)}
                           AND get_json_object(payload, '$.status')='published')
                )
            ) AS entry
            ON target.kind=entry.kind AND target.id=entry.id
            WHEN MATCHED THEN UPDATE SET
                manifest_id=entry.manifest_id, payload=entry.payload, recorded_at=current_timestamp()
            WHEN NOT MATCHED THEN INSERT (kind, id, manifest_id, payload, recorded_at)
            VALUES (entry.kind, entry.id, entry.manifest_id, entry.payload, current_timestamp())
        """)
        if mutation_count(rows, {0, 3}) != 3:
            raise RuntimeError("Synthetic publication was superseded. Retry against the active manifest.")

    def start_attempt(self, attempt, previous_id, report):
        self.run_sql(f"""
            INSERT INTO {self.state_table}
            SELECT 'attempt', {literal(attempt)}, {literal(previous_id)},
                {literal(encode({**report, "status": "started"}))}, current_timestamp()
        """)

    def verify_recovered_publication(self, attempt, manifest_id, manifest, report):
        rows = self.run_sql(f"""
            SELECT CASE WHEN manifest.id=manifest.manifest_id AND manifest.recorded_at=receipt.recorded_at
                             AND manifest.recorded_at <= current_timestamp() THEN manifest.manifest_id END,
                   manifest.payload, receipt.id, receipt.payload
            FROM {self.state_table} AS manifest
            JOIN {self.state_table} AS receipt ON receipt.kind='attempt'
                AND receipt.manifest_id={literal(manifest_id)}
                AND get_json_object(receipt.payload, '$.status')='published'
            WHERE manifest.kind='manifest'
              AND (manifest.id={literal(manifest_id)} OR manifest.manifest_id={literal(manifest_id)})
            LIMIT 2
        """)
        expected = (manifest_id, encode(manifest), attempt, encode({**report, "status": "published"}))
        if len(rows) != 1 or tuple(rows[0]) != expected:
            raise RuntimeError("Recovered synthetic publication lacks one exact manifest and receipt.")

    def commit_publication(self, attempt, previous_id, manifest_id, manifest, report):
        try:
            self.activate(attempt, previous_id, manifest_id, manifest, report)
        except Exception:
            # The failed update and activation both require an open receipt.
            # Confirm the exact historical commit independently of the active pointer.
            try:
                self.finish_attempt(attempt, "failed", previous_id, report)
            except Exception:
                pass
            try:
                outcome, committed = self.attempt_result(attempt)
            except Exception as read_error:
                raise RuntimeError(
                    f"Synthetic activation outcome could not be confirmed for attempt {attempt}."
                ) from read_error
            if outcome == "published":
                if committed != manifest_id:
                    raise RuntimeError("Recovered publication receipt points to a different release.")
                self.verify_recovered_publication(attempt, manifest_id, manifest, report)
                return outcome, committed
            if outcome != "failed":
                raise RuntimeError(f"Synthetic activation remains unresolved for attempt {attempt}.")
            raise
        return "published", manifest_id

    def rollback(self, target_id):
        if type(target_id) is not str or not _RELEASE_ID.fullmatch(target_id):
            raise ValueError("Rollback target must be a canonical synthetic release ID.")
        previous_id, previous = self.active_manifest()
        rows = self.run_sql(f"""
            SELECT CASE WHEN manifest.id=manifest.manifest_id AND manifest.recorded_at=attempt.recorded_at
                             AND manifest.recorded_at <= current_timestamp() THEN manifest.manifest_id END,
                   manifest.payload, attempt.id, attempt.manifest_id,
                   attempt.payload, attempt.recorded_at
            FROM {self.state_table} AS manifest
            JOIN {self.state_table} AS attempt ON attempt.kind='attempt'
                AND attempt.manifest_id={literal(target_id)}
                AND get_json_object(attempt.payload, '$.status')='published'
            WHERE manifest.kind='manifest'
              AND (manifest.id={literal(target_id)} OR manifest.manifest_id={literal(target_id)})
            LIMIT 2
        """)
        if len(rows) != 1:
            raise RuntimeError("Rollback target must be one previously published synthetic manifest.")
        if len(rows[0]) != 6:
            raise RuntimeError("Rollback target evidence has an unexpected shape.")
        manifest_id, payload, receipt_id, receipt_release, receipt_json, recorded_at = rows[0]
        if manifest_id != target_id or receipt_release != target_id or recorded_at is None:
            raise RuntimeError("Rollback target manifest or receipt identity is incomplete.")
        target = verified_manifest_receipt(payload, receipt_id, receipt_json, "Rollback target")
        scenario = target["scenario"]
        sources = fixture(scenario)
        checks, current = {}, {}
        for source, records in sources.items():
            candidate, checks[source] = self.verified_generation(target, source, records, "Rollback target")
            current[source] = json.loads(candidate["silver_rows"])["current"]
        if previous_id == target_id:
            if self.active_manifest() != (previous_id, previous):
                raise RuntimeError("Rollback baseline changed during validation.")
            return "unchanged", target_id

        attempt = uuid4().hex
        report = {"scenario": target["scenario"], "previous_id": previous_id,
                  "rollback_target": target_id, "rebuilt": []}
        prior = {}
        for source, records in fixture(previous["scenario"]).items() if previous else ():
            candidate, _ = self.verified_generation(previous, source, records, "Rollback baseline")
            prior[source] = json.loads(candidate["silver_rows"])["current"]
        changes = change_summary(prior.get("adr", []), current["adr"])
        changes["source_changes"] = {
            source: record_changes(source, prior.get(source, []), rows)
            for source, rows in current.items()
        }
        changes["source_change_details"] = {
            source: record_change_details(source, prior.get(source, []), rows)
            for source, rows in current.items()
        }
        changed_schemas = [source for source in current
                           if previous.get("schemas", {}).get(source) != target.get("schemas", {}).get(source)]
        self.start_attempt(attempt, previous_id, report)
        manifest = {**target, **report, "checks": checks, "changed_schemas": changed_schemas,
                    "changes": changes, "change_details": typed_changes(changes)}
        return self.commit_publication(attempt, previous_id, uuid4().hex, manifest, report)

    def _latest_generation_commit(self):
        rows = self.run_sql(f"DESCRIBE HISTORY {self.generations_table} LIMIT 1")
        if (not isinstance(rows, (list, tuple)) or len(rows) != 1
                or not isinstance(rows[0], (list, tuple)) or len(rows[0]) < 2):
            raise RuntimeError("Missing or ambiguous Delta history.")
        version = _history_integer(rows[0][0])
        stamp = rows[0][1]
        try:
            # SQL Statement Execution returns ISO text. PySpark collect() returns
            # a datetime in the local Python timezone, including its DST fold.
            if type(stamp) is str:
                if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}"
                                    r"(?:[.][0-9]{1,6})?(?:Z|[+-][0-9]{2}:[0-9]{2})", stamp):
                    raise ValueError
                stamp = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
            if type(stamp) is not datetime:
                raise ValueError
            elapsed = stamp.astimezone(timezone.utc) - datetime(1970, 1, 1, tzinfo=timezone.utc)
            return version, _history_integer(elapsed // timedelta(microseconds=1))
        except (ValueError, OverflowError, OSError):
            raise RuntimeError("Invalid Delta history commit timestamp.") from None

    def unreferenced_generations(self, *, limit=25, minimum_age_hours=None):
        """Read-only preview; optional age is evidenced by a retained Delta snapshot."""
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError("Select 1 to 100 preview candidates.")
        if minimum_age_hours is not None and (type(minimum_age_hours) is not int
                                               or not 24 <= minimum_age_hours <= 168):
            raise ValueError("Choose a preview age of 24 to 168 hours.")
        active_id, _ = self.active_manifest()
        age_join = ""
        age_match = ""
        open_receipt_check = "0"
        if minimum_age_hours is not None:
            latest = self._latest_generation_commit()
            clock = self.run_sql(f"SELECT unix_micros(current_timestamp() - INTERVAL {minimum_age_hours} HOURS)")
            if (not isinstance(clock, (list, tuple)) or len(clock) != 1
                    or not isinstance(clock[0], (list, tuple)) or len(clock[0]) != 1):
                raise RuntimeError("Missing server cutoff for Delta history.")
            cutoff = _history_integer(clock[0][0])
            # Delta rejects timestamps newer than its last commit. Freeze the
            # cutoff once and never retry an expired historical read as current.
            snapshot = (f"VERSION AS OF {latest[0]}" if latest[1] <= cutoff
                        else f"TIMESTAMP AS OF timestamp_micros({cutoff})")
            age_join = f"""INNER JOIN (
                SELECT id, source, fingerprint, transform_version, silver_rows, gold_rows
                FROM {self.generations_table}
                {snapshot}
            ) AS old ON generation.id=old.id"""
            # Join on identity first so duplicate current or historical rows
            # cannot disappear by filtering on matching payloads before counting.
            age_match = """AND count_if(
                generation.source = old.source AND generation.fingerprint = old.fingerprint
                AND generation.transform_version = old.transform_version
                AND generation.silver_rows = old.silver_rows AND generation.gold_rows = old.gold_rows
            ) = 1"""
            open_receipt_check = f"""(SELECT count(*) FROM {self.state_table} WHERE kind='attempt'
                AND (size(filter(json_object_keys(payload), key -> key = 'status')) <> 1
                     OR get_json_object(payload, '$.status') IS NULL
                     OR get_json_object(payload, '$.status') NOT IN
                         ('published', 'failed', 'abandoned', 'repaired', 'unchanged')))"""
        expected_sources = ", ".join(f"'{source}'" for source in sorted(VERSIONS))
        scenarios = ", ".join(literal(name) for name in SCENARIOS)
        # Verify historical commits in the same snapshot as the anti-join.
        # A missing manifest can hide every generation used by that release.
        rows = self.run_sql(f"""
            WITH releases AS (
                SELECT manifest_id, kind, id, recorded_at,
                       get_json_object(payload, '$.scenario') AS scenario,
                       json_object_keys(payload) AS fields,
                       from_json(payload, 'struct<generations:map<string,string>>').generations AS refs
                FROM {self.state_table}
                WHERE kind='manifest' OR (kind='attempt' AND get_json_object(payload, '$.status')='published')
            ), manifests AS (
                SELECT id, manifest_id, refs, recorded_at FROM releases WHERE kind='manifest'
            ), invalid AS (
                SELECT count(*) AS n FROM manifests
                WHERE id IS NULL OR length(id) <> 32 OR NOT id RLIKE '^[0-9a-f]{{32}}$'
                   OR NOT (id <=> manifest_id)
                   OR refs IS NULL OR size(refs) <> {len(VERSIONS)}
                   OR array_sort(map_keys(refs)) <> array({expected_sources})
                   OR size(array_distinct(map_values(refs))) <> {len(VERSIONS)}
                   OR exists(map_values(refs), value -> value IS NULL OR length(value) <> 64
                                               OR NOT value RLIKE '^[0-9a-f]{{64}}$')
            ), damaged_releases AS (
                SELECT manifest_id FROM releases GROUP BY manifest_id
                HAVING {literal(active_id)} IS NULL
                    OR count(*) <> 2 OR count_if(kind='manifest') <> 1
                    OR count_if(kind='attempt' AND length(id)=32 AND id RLIKE '^[0-9a-f]{{32}}$') <> 1
                    OR count_if(size(array_distinct(fields)) = size(fields)) <> 2
                    OR count_if(scenario IN ({scenarios})) <> 2 OR min(scenario) <> max(scenario)
                    OR count(recorded_at) <> 2 OR min(recorded_at) <> max(recorded_at)
                    OR max(recorded_at) > current_timestamp()
            ), slot AS (
                SELECT CASE WHEN count(*) = 1 AND count_if(
                    active.id='slot' AND active.payload IS NULL AND active.recorded_at <= current_timestamp()
                    AND (active.manifest_id <=> {literal(active_id)})
                    AND (active.manifest_id IS NULL OR manifest.recorded_at <= active.recorded_at)
                ) = 1 THEN 0 ELSE 1 END AS changed
                FROM {self.state_table} AS active
                LEFT JOIN manifests AS manifest ON manifest.id=active.manifest_id
                WHERE active.kind='active'
            ), referenced AS (
                SELECT explode(map_values(refs)) AS generation_id FROM manifests
            ), candidates AS (
                SELECT generation.id FROM {self.generations_table} AS generation
                {age_join}
                LEFT ANTI JOIN referenced ON generation.id=referenced.generation_id
                GROUP BY generation.id HAVING count(*) = 1 {age_match}
                ORDER BY generation.id LIMIT {limit}
            )
            SELECT invalid.n + slot.changed + (SELECT count(*) FROM damaged_releases)
                   + {open_receipt_check} AS invalid_manifests, candidates.id
            FROM invalid CROSS JOIN slot LEFT JOIN candidates ON true
            ORDER BY candidates.id
        """)
        if minimum_age_hours is not None and self._latest_generation_commit() != latest:
            raise RuntimeError("Delta generation history changed during the preview.")
        if not rows or any(len(row) != 2 or not (
                type(row[0]) is int and row[0] == 0 or type(row[0]) is str and row[0] == "0")
                for row in rows):
            raise RuntimeError("Synthetic generation preview blocked by ambiguous or invalid manifest history.")
        if len(rows) == 1 and rows[0][1] is None:
            return []
        candidates = [row[1] for row in rows]
        if (len(candidates) > limit
                or any(type(value) is not str or not _GENERATION_ID.fullmatch(value) for value in candidates)
                or len(set(candidates)) != len(candidates)):
            raise RuntimeError("Malformed age-qualified or unqualified candidate inventory.")
        return candidates

    def publish(self, scenario, *, fail_before_activation=False):
        if scenario not in SCENARIOS:
            raise ValueError("Select one of the built-in synthetic scenarios.")
        attempt = uuid4().hex
        previous_id, previous = self.active_manifest()
        sources = fixture(scenario)
        contracts = {
            source: (fingerprint(records), VERSIONS[source])
            for source, records in sources.items()
        }
        generations = dict(previous.get("generations", {}))
        schemas = {source: source_schema(records) for source, records in sources.items()}
        rebuilt = []
        report = {"scenario": scenario, "rebuilt": rebuilt, "previous_id": previous_id}
        self.start_attempt(attempt, previous_id, report)
        try:
            candidates = {}
            repaired = []
            for source, records in sources.items():
                if tuple(previous.get("contracts", {}).get(source, ())) != contracts[source]:
                    generations[source] = self.stage(source, records)
                    rebuilt.append(source)
                try:
                    candidates[source] = self.generation(generations[source])
                except MissingGeneration:
                    restored = self.stage(source, records, expected_id=generations[source])
                    candidates[source] = self.generation(restored)
                    repaired.append(source)
            for source, candidate in candidates.items():
                if (candidate["source"] != source
                        or (candidate["fingerprint"], candidate["transform_version"]) != contracts[source]):
                    raise RuntimeError(f"Synthetic generation contract mismatch for {source}.")
            checks = {source: validate(source, rows, candidates[source])
                      for source, rows in sources.items()}
            if not rebuilt and previous.get("change_details") is not None:
                if not isinstance(previous["change_details"], list):
                    raise RuntimeError("Synthetic baseline has invalid typed change evidence.")
                if self.active_manifest() != (previous_id, previous):
                    raise RuntimeError("Synthetic publication baseline changed during validation.")
                outcome = "repaired" if repaired else "unchanged"
                affected = self.finish_attempt(attempt, outcome, previous_id, {**report, "repaired": repaired})
                if affected != 1:
                    raise RuntimeError("Synthetic unchanged attempt receipt was already finalized.")
                return outcome, previous_id

            current = {source: json.loads(candidate["silver_rows"])["current"]
                       for source, candidate in candidates.items()}
            previous_schemas = previous.get("schemas", {})
            if rebuilt:
                prior = {}
                previous_inputs = fixture(previous["scenario"]) if previous else {}
                for source, version in previous.get("generations", {}).items():
                    if version == generations[source]:
                        prior[source] = current[source]
                    else:
                        old_candidate, _ = self.verified_generation(
                            previous, source, previous_inputs[source], "Synthetic baseline"
                        )
                        prior[source] = json.loads(old_candidate["silver_rows"])["current"]
                changes = change_summary(prior.get("adr", []), current["adr"])
                changes["source_changes"] = {
                    source: record_changes(source, prior.get(source, []), rows)
                    for source, rows in current.items()
                }
                changes["source_change_details"] = {
                    source: record_change_details(source, prior.get(source, []), rows)
                    for source, rows in current.items()
                }
            else:
                report["migrated_from"] = previous_id
                changes = previous.get("changes")
                fields = ("added_associations", "removed_associations", "label_or_terminology_changes")
                if not isinstance(changes, dict) or any(not isinstance(changes.get(field), list) for field in fields):
                    raise RuntimeError("Legacy synthetic release lacks recorded association change evidence.")
            manifest = {
                **report,
                "generations": generations,
                "checks": checks,
                "changes": changes,
                "change_details": checked_details(changes),
                "contracts": contracts,
                "schemas": schemas,
                "schema_fingerprints": {source: fingerprint([schema]) for source, schema in schemas.items()},
                "changed_schemas": [
                    source for source in previous_schemas if schemas[source] != previous_schemas[source]
                ],
            }
            manifest_id = uuid4().hex
            if fail_before_activation:
                raise RuntimeError("Injected synthetic publication failure before activation.")
        except Exception:
            self.finish_attempt(attempt, "failed", previous_id, report)
            raise
        return self.commit_publication(attempt, previous_id, manifest_id, manifest, report)
