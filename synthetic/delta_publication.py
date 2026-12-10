"""Publish generated fixtures to a dedicated Databricks Delta schema."""

from collections.abc import Callable, Sequence
from dataclasses import dataclass
import json
from uuid import uuid4

from synthetic.publication import (
    VERSIONS, build_marts, change_summary, encode, fingerprint, fixture,
    normalize, source_schema, validate,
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
            SELECT silver_rows, gold_rows
            FROM {GENERATIONS} WHERE id = {literal(generation_id)}
        """)
        if len(rows) != 1:
            raise RuntimeError("Expected one immutable synthetic generation.")
        return dict(zip(("silver_rows", "gold_rows"), rows[0]))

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
        return generation_id, validate(source, records, self.generation(generation_id))

    def record(self, kind, entry_id, manifest_id, payload):
        values = ", ".join(literal(value) for value in (kind, entry_id, manifest_id, encode(payload)))
        self.run_sql(f"INSERT INTO {STATE} SELECT {values}, current_timestamp()")

    def publish(self, scenario, *, fail_before_activation=False):
        if scenario not in SCENARIOS:
            raise ValueError("Select one of the built-in synthetic scenarios.")
        attempt = uuid4().hex
        previous_id, previous = self.active_manifest()
        sources = fixture(scenario)
        generations = dict(previous.get("generations", {}))
        schemas = {source: source_schema(records) for source, records in sources.items()}
        checks = dict(previous.get("checks", {}))
        rebuilt = []
        report = {"scenario": scenario, "rebuilt": rebuilt, "previous_id": previous_id}
        manifest_id = previous_id
        try:
            for source, records in sources.items():
                fingerprint_with_version = fingerprint(records), VERSIONS[source]
                if tuple(previous.get("contracts", {}).get(source, ())) != fingerprint_with_version:
                    generations[source], checks[source] = self.stage(source, records)
                    rebuilt.append(source)
            if not rebuilt:
                self.record("attempt", attempt, previous_id, {**report, "status": "unchanged"})
                return "unchanged", previous_id

            previous_adr = (
                json.loads(self.generation(previous["generations"]["adr"])["silver_rows"])["current"]
                if previous_id else []
            )
            current_adr = json.loads(self.generation(generations["adr"])["silver_rows"])["current"]
            previous_schemas = previous.get("schemas", {})
            manifest = {
                **report,
                "generations": generations,
                "checks": checks,
                "changes": change_summary(previous_adr, current_adr),
                "contracts": {
                    source: (fingerprint(records), VERSIONS[source])
                    for source, records in sources.items()
                },
                "schemas": schemas,
                "changed_schemas": [
                    source for source in previous_schemas if schemas[source] != previous_schemas[source]
                ],
            }
            manifest_id = uuid4().hex
            self.record("manifest", manifest_id, manifest_id, manifest)
            if fail_before_activation:
                raise RuntimeError("Injected synthetic publication failure before activation.")
            [result] = self.run_sql(f"""
                UPDATE {STATE} SET manifest_id = {literal(manifest_id)}, recorded_at = current_timestamp()
                WHERE kind = 'active' AND id = 'slot' AND manifest_id <=> {literal(previous_id)}
            """)
            if int(result[0]) != 1:
                raise RuntimeError("Synthetic publication was superseded. Retry against the active manifest.")
        except Exception:
            self.record("attempt", attempt, manifest_id, {**report, "status": "failed"})
            raise
        self.record("attempt", attempt, manifest_id, {**report, "status": "published"})
        return "published", manifest_id
