"""Publish generated fixtures to a dedicated Databricks Delta schema."""

from collections.abc import Callable, Sequence
from dataclasses import dataclass
import json
from uuid import uuid4

from synthetic.publication import (
    VERSIONS, build_marts, change_summary, encode, fingerprint, fixture,
    normalize, source_schema, typed_changes, validate,
)

SCHEMA_NAME = "workspace.drugsafety360_synthetic"
GENERATIONS = f"{SCHEMA_NAME}.source_generations"
STATE = f"{SCHEMA_NAME}.publication_state"
SCENARIOS = ("baseline", "label-change", "chemical-change")


def literal(value):
    """Use a SQL expression with no text escaping or source interpolation."""
    if value is None:
        return "NULL"
    return f"decode(unhex('{value.encode().hex()}'), 'UTF-8')"


@dataclass
class DeltaPublication:
    """The callable runs one Spark SQL statement and returns its result rows."""

    run_sql: Callable[[str], Sequence[Sequence]]

    def initialize(self):
        self.run_sql(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA_NAME}")
        self.run_sql(f"""
            CREATE TABLE IF NOT EXISTS {GENERATIONS} (
                id STRING NOT NULL, source STRING NOT NULL, fingerprint STRING NOT NULL,
                transform_version STRING NOT NULL, silver_rows STRING NOT NULL,
                gold_rows STRING NOT NULL
            ) USING DELTA
        """)
        self.run_sql(f"""
            CREATE TABLE IF NOT EXISTS {STATE} (
                kind STRING NOT NULL, id STRING NOT NULL, manifest_id STRING,
                payload STRING, recorded_at TIMESTAMP NOT NULL
            ) USING DELTA
        """)
        self.run_sql(f"""
            MERGE INTO {STATE} AS target USING (SELECT 'active' AS kind, 'slot' AS id) AS entry
            ON target.kind = entry.kind AND target.id = entry.id
            WHEN NOT MATCHED THEN INSERT (kind, id, manifest_id, payload, recorded_at)
            VALUES ('active', 'slot', NULL, NULL, current_timestamp())
        """)

    def active_manifest(self):
        row = self.run_sql(f"""
            SELECT manifest.id, manifest.payload
            FROM {STATE} AS active
            JOIN {STATE} AS manifest ON manifest.kind = 'manifest' AND manifest.id = active.manifest_id
            WHERE active.kind = 'active' AND active.id = 'slot'
        """)
        return (row[0][0], json.loads(row[0][1])) if row else (None, {})

    def active_gold(self):
        _, manifest = self.active_manifest()
        return {
            mart: rows
            for generation_id in manifest.get("generations", {}).values()
            for mart, rows in json.loads(self.generation(generation_id)["gold_rows"]).items()
        }

    def generation(self, generation_id):
        rows = self.run_sql(f"""
            SELECT source, fingerprint, transform_version, silver_rows, gold_rows
            FROM {GENERATIONS} WHERE id = {literal(generation_id)}
        """)
        if len(rows) != 1:
            raise RuntimeError("Expected one immutable synthetic generation.")
        candidate = dict(zip(
            ("source", "fingerprint", "transform_version", "silver_rows", "gold_rows"), rows[0]
        ))
        if fingerprint([candidate]) != generation_id:
            raise RuntimeError("Synthetic generation does not match its content identifier.")
        return candidate

    def stage(self, source, records):
        silver = normalize(source, records)
        candidate = dict(
            source=source, fingerprint=fingerprint(records), transform_version=VERSIONS[source],
            silver_rows=encode(silver), gold_rows=encode(build_marts(source, silver)),
        )
        generation_id = fingerprint([candidate])
        values = ", ".join(literal(value) for value in (generation_id, *candidate.values()))
        self.run_sql(f"""
            MERGE INTO {GENERATIONS} AS target USING (SELECT {literal(generation_id)} AS id) AS entry
            ON target.id = entry.id
            WHEN NOT MATCHED THEN INSERT (id, source, fingerprint, transform_version, silver_rows, gold_rows)
            VALUES ({values})
        """)
        return generation_id

    def attempt_result(self, attempt):
        rows = self.run_sql(f"""
            SELECT get_json_object(payload, '$.status'), manifest_id
            FROM {STATE} WHERE kind='attempt' AND id={literal(attempt)}
        """)
        if len(rows) != 1:
            raise RuntimeError("Expected one synthetic publication receipt.")
        return tuple(rows[0])

    def finish_attempt(self, attempt, status, manifest_id, report):
        self.run_sql(f"""
            UPDATE {STATE} SET
                manifest_id = {literal(manifest_id)},
                payload = {literal(encode({**report, "status": status}))},
                recorded_at = current_timestamp()
            WHERE kind='attempt' AND id={literal(attempt)}
              AND get_json_object(payload, '$.status')='started'
        """)

    def activate(self, attempt, previous_id, manifest_id, manifest, report):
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
        [result] = self.run_sql(f"""
            MERGE INTO {STATE} AS target
            USING (
                SELECT candidate.*
                FROM ({source}) AS candidate
                WHERE EXISTS (
                    SELECT 1 FROM {STATE}
                    WHERE kind='active' AND id='slot'
                      AND manifest_id <=> {literal(previous_id)}
                ) AND EXISTS (
                    SELECT 1 FROM {STATE}
                    WHERE kind='attempt' AND id={literal(attempt)}
                      AND get_json_object(payload, '$.status')='started'
                )
            ) AS entry
            ON target.kind=entry.kind AND target.id=entry.id
            WHEN MATCHED THEN UPDATE SET
                manifest_id=entry.manifest_id, payload=entry.payload, recorded_at=current_timestamp()
            WHEN NOT MATCHED THEN INSERT (kind, id, manifest_id, payload, recorded_at)
            VALUES (entry.kind, entry.id, entry.manifest_id, entry.payload, current_timestamp())
        """)
        if int(result[0]) != 3:
            raise RuntimeError("Synthetic publication was superseded. Retry against the active manifest.")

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
        self.run_sql(f"""
            INSERT INTO {STATE}
            SELECT 'attempt', {literal(attempt)}, {literal(previous_id)},
                {literal(encode({**report, "status": "started"}))}, current_timestamp()
        """)
        activation_started = False
        try:
            for source, records in sources.items():
                if tuple(previous.get("contracts", {}).get(source, ())) != contracts[source]:
                    generations[source] = self.stage(source, records)
                    rebuilt.append(source)

            candidates = {source: self.generation(version) for source, version in generations.items()}
            for source, candidate in candidates.items():
                if (candidate["source"] != source
                        or (candidate["fingerprint"], candidate["transform_version"]) != contracts[source]):
                    raise RuntimeError(f"Synthetic generation contract mismatch for {source}.")
            checks = {source: validate(source, rows, candidates[source])
                      for source, rows in sources.items()}
            if not rebuilt:
                self.finish_attempt(attempt, "unchanged", previous_id, report)
                return "unchanged", previous_id

            previous_adr = (
                json.loads(self.generation(previous["generations"]["adr"])["silver_rows"])["current"]
                if previous_id else []
            )
            current_adr = json.loads(candidates["adr"]["silver_rows"])["current"]
            previous_schemas = previous.get("schemas", {})
            changes = change_summary(previous_adr, current_adr)
            manifest = {
                **report,
                "generations": generations,
                "checks": checks,
                "changes": changes,
                "change_details": typed_changes(changes),
                "contracts": contracts,
                "schemas": schemas,
                "changed_schemas": [
                    source for source in previous_schemas if schemas[source] != previous_schemas[source]
                ],
            }
            manifest_id = uuid4().hex
            if fail_before_activation:
                raise RuntimeError("Injected synthetic publication failure before activation.")
            activation_started = True
            self.activate(attempt, previous_id, manifest_id, manifest, report)
        except Exception:
            # Activation and its receipt share one Delta commit. Read back a
            # lost response before reporting the attempt as a failure.
            if not activation_started:
                self.finish_attempt(attempt, "failed", previous_id, report)
                raise
            try:
                self.finish_attempt(attempt, "failed", previous_id, report)
            except Exception:
                # A concurrent successful activation may win this update.
                pass
            try:
                outcome, committed = self.attempt_result(attempt)
            except Exception as read_error:
                raise RuntimeError(
                    f"Synthetic activation outcome could not be confirmed for attempt {attempt}."
                ) from read_error
            if outcome == "published":
                return outcome, committed
            if outcome != "failed":
                raise RuntimeError(f"Synthetic activation remains unresolved for attempt {attempt}.")
            raise
        return "published", manifest_id
