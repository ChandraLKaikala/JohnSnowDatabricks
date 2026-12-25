"""Runnable DrugSafety360 publication model using generated records and local SQLite."""

import argparse
from collections import Counter, defaultdict
from contextlib import closing
from datetime import date, datetime
from decimal import Decimal
import hashlib
from html import escape
import json
import math
import os
from pathlib import Path
import re
import sqlite3
import tempfile
import uuid


MARTS = {
    "adr": (
        "executive_metrics", "product_reference_summary", "product_reaction_associations",
        "frequency_mix", "source_flags_mix",
    ),
    "chemical": ("chemical_evidence_summary",),
    "narrative": ("narrative_label_summary",),
}
VERSIONS = {source: "1" for source in MARTS}
SCENARIOS = (
    "baseline", "label-change", "chemical-change", "all-source-baseline", "all-source-change",
    "duplicate-change", "quality-change", "schema-change",
)
SOURCE_FIELD_TYPES = {
    "adr": {
        **dict.fromkeys(("product", "substance", "reaction", "term", "pt", "soc", "frequency"), str),
        **dict.fromkeys(("warning", "trial", "postmarketing"), bool),
    },
    "chemical": {**dict.fromkeys(("chemical", "disease", "annotated", "verified"), str), "ambiguous": bool},
    "narrative": {**dict.fromkeys(("annotation_id", "relation", "description"), str), "ambiguous": bool},
}
SOURCE_KEYS = {
    "adr": ("product", "substance", "reaction"),
    "chemical": ("chemical", "disease"),
    "narrative": ("annotation_id",),
}
SCHEMA = """
PRAGMA foreign_keys=ON;
CREATE TABLE IF NOT EXISTS generations (
    id TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    transform_version TEXT NOT NULL,
    silver_rows TEXT NOT NULL,
    gold_rows TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS manifests (
    id TEXT PRIMARY KEY,
    generations TEXT NOT NULL,
    checks TEXT NOT NULL,
    changes TEXT NOT NULL,
    published_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS observations (
    id TEXT PRIMARY KEY,
    observed_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP,
    status TEXT NOT NULL,
    schemas TEXT NOT NULL,
    detail TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS active (
    slot INTEGER PRIMARY KEY CHECK (slot=1),
    manifest_id TEXT NOT NULL REFERENCES manifests(id)
);
"""


def fixture(scenario):
    """Generate reference labels locally. No external input or workspace credentials."""
    if scenario not in SCENARIOS:
        raise ValueError("Select one of the built-in synthetic scenarios.")
    adr = [
        dict(product="Example A", substance="Compound A", reaction="Reaction A",
             term="Preferred A", pt="100", soc="200", frequency="Common",
             warning=False, trial=True, postmarketing=False),
        dict(product="Example B", substance="Compound B", reaction="Reaction B",
             term="Preferred B", pt="101", soc="201", frequency=None,
             warning=True, trial=False, postmarketing=True),
    ]
    chem = [dict(chemical="C1", disease="D1", annotated="Direct", verified="Direct", ambiguous=False)]
    narr = [dict(relation="Personal", description="Example classification", ambiguous=False)]
    if scenario in {"label-change", "all-source-change"}:
        adr[0].update(term="Preferred A, revised", frequency="Rare")
        adr[1].update(reaction="Reaction C", term="Preferred C", pt="102")
    if scenario in {"chemical-change", "all-source-change"}:
        chem.append(dict(chemical="C2", disease="D1", annotated="Direct", verified="Possible", ambiguous=False))
    if scenario in {"all-source-baseline", "all-source-change"}:
        narr[0]["annotation_id"] = "fixture-annotation-1"
    if scenario == "all-source-change":
        chem[0]["verified"] = "Possible"
        narr[0]["description"] = "Revised generated classification"
    if scenario == "duplicate-change":
        adr.append(adr[0].copy())
        chem.append(chem[0].copy())
        narr.append(narr[0].copy())
    if scenario == "quality-change":
        adr[0]["pt"] = None
        adr.extend([{**adr[1], "product": " "}, {**adr[1], "reaction": " "}])
    if scenario == "schema-change":
        chem[0]["fixture_revision"] = "generated-v2"
        narr[0]["fixture_revision"] = None
    return {"adr": adr, "chemical": chem, "narrative": narr}


def encode(value):
    def typed_scalar(item):
        if isinstance(item, (date, datetime)):
            return {"python_date_type": type(item).__name__, "value": item.isoformat()}
        if isinstance(item, Decimal):
            if not item.is_finite():
                raise ValueError("Nonfinite synthetic decimal")
            return {"python_decimal": str(item)}
        raise TypeError(f"Unsupported synthetic value type: {type(item).__name__}")

    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=typed_scalar, allow_nan=False)


def fingerprint(rows):
    serialized = encode(sorted(map(encode, rows)))
    return hashlib.sha256(serialized.encode()).hexdigest()


def groups(rows, fields):
    result = defaultdict(list)
    for row in rows:
        result[tuple(row[field] for field in fields)].append(row)
    return result


def grouped(rows, keys, measures):
    output = [
        {**dict(zip(keys, values)), **{name: measure(group) for name, measure in measures.items()}}
        for values, group in groups(rows, keys).items()
    ]
    return sorted(output, key=encode)


def normalize(source, rows):
    if source != "adr":
        return {"current": sorted(rows, key=encode)}
    current, quarantine = [], []
    for record in rows:
        row = {key: value.strip() if isinstance(value, str) else value
               for key, value in record.items()}
        target = current if row["product"] and row["reaction"] else quarantine
        target.append(row)
    return {"current": sorted(current, key=encode), "quarantine": sorted(quarantine, key=encode)}


def build_marts(source, silver):
    rows = silver["current"]
    if source == "chemical":
        return {"chemical_evidence_summary": grouped(
            rows, ("annotated", "verified", "ambiguous"),
            {"annotation_rows": len, "chemicals": lambda rs: len({r["chemical"] for r in rs}),
             "diseases": lambda rs: len({r["disease"] for r in rs})},
        )}
    if source == "narrative":
        return {"narrative_label_summary": grouped(
            rows, ("relation", "description", "ambiguous"), {"annotation_rows": len},
        )}

    count = {"reference_rows": len}
    executive = {
        "reference_rows": len(rows),
        **{f"distinct_{field}": len({r[field] for r in rows if r[field] is not None})
           for field in ("product", "substance", "reaction", "pt")},
        **{f"{field}_rows": sum(r[field] is True for r in rows)
           for field in ("warning", "trial", "postmarketing")},
    }
    return {
        "executive_metrics": [executive],
        "product_reference_summary": grouped(
            rows, ("product", "substance"),
            {**count, "unique_reactions": lambda rs: len({r["reaction"] for r in rs}),
             "unique_pt": lambda rs: len({r["pt"] for r in rs if r["pt"] is not None})},
        ),
        "product_reaction_associations": grouped(
            rows, ("product", "substance", "reaction", "term", "pt", "soc"), count,
        ),
        "frequency_mix": grouped(rows, ("frequency",), count),
        "source_flags_mix": grouped(rows, ("warning", "trial", "postmarketing"), count),
    }



def _has_identity(row, fields):
    return all(isinstance(row.get(field), str) and row[field].strip() for field in fields)


def record_changes(source, before, after):
    """Reconcile exact row occurrences and compare only known identity groups."""
    key = SOURCE_KEYS[source]

    def identity_groups(rows):
        return groups([row for row in rows if _has_identity(row, key)], key)

    old_rows, new_rows = Counter(map(encode, before)), Counter(map(encode, after))
    old_groups, new_groups = identity_groups(before), identity_groups(after)
    revised = []
    for identity in sorted(old_groups.keys() & new_groups.keys(), key=encode):
        old = Counter(map(encode, old_groups[identity]))
        new = Counter(map(encode, new_groups[identity]))
        if old != new:
            revised.append({
                "key": dict(zip(key, identity)),
                "before_count": old.total(),
                "after_count": new.total(),
                "change": "values" if old.keys() != new.keys() else "multiplicity",
            })
    return {
        "before_rows": len(before),
        "after_rows": len(after),
        "added_rows": (new_rows - old_rows).total(),
        "removed_rows": (old_rows - new_rows).total(),
        "identity_fields": list(key),
        "before_rows_without_identity": len(before) - sum(map(len, old_groups.values())),
        "after_rows_without_identity": len(after) - sum(map(len, new_groups.values())),
        "revised_groups": revised,
    }


def record_change_details(source, before, after):
    """Exact occurrence and field evidence; absent identities are never guessed."""
    identity_fields = SOURCE_KEYS[source]

    def identity(row):
        if _has_identity(row, identity_fields):
            return {field: row[field] for field in identity_fields}
        return None

    old_counts, new_counts = Counter(map(encode, before)), Counter(map(encode, after))
    details = []
    for kind, delta in (("row_added", new_counts - old_counts), ("row_removed", old_counts - new_counts)):
        for encoded, count in sorted(delta.items()):
            record = json.loads(encoded)
            details.append({"source": source, "kind": kind, "identity": identity(record),
                            "record": record, "count": count})
    old_groups = groups([row for row in before if identity(row) is not None], identity_fields)
    new_groups = groups([row for row in after if identity(row) is not None], identity_fields)
    for key in sorted(old_groups.keys() & new_groups.keys(), key=encode):
        old, new = old_groups[key], new_groups[key]
        old_combinations, new_combinations = Counter(map(encode, old)), Counter(map(encode, new))
        if old_combinations == new_combinations:
            continue
        changed_fields = []
        fields = set().union(*(row.keys() for row in old + new)) - set(identity_fields)
        for field in sorted(fields):
            def values(rows):
                counted = Counter(encode({"present": field in row, "value": row.get(field)}) for row in rows)
                return [{**json.loads(value), "count": count} for value, count in sorted(counted.items())]
            previous, current = values(old), values(new)
            if encode(previous) != encode(current):
                changed_fields.append(field)
                details.append({"source": source, "kind": "field_changed",
                                "identity": dict(zip(identity_fields, key)), "field": field,
                                "before": previous, "after": current})
        if not changed_fields:
            # Equal marginal counts can still conceal changed field combinations.
            def combinations(counted):
                return [{"record": json.loads(value), "count": count} for value, count in sorted(counted.items())]
            details.append({"source": source, "kind": "combination_changed",
                            "identity": dict(zip(identity_fields, key)),
                            "before": combinations(old_combinations), "after": combinations(new_combinations)})
    return details


def change_summary(before, after):
    key = ("product", "substance", "reaction")
    fields = ("term", "pt", "soc", "frequency", "warning", "trial", "postmarketing")
    old, new = groups(before, key), groups(after, key)
    comparisons = []
    for association in sorted(old.keys() & new.keys(), key=encode):
        def combinations(rows):
            return Counter(encode({field: row[field] for field in fields}) for row in rows)

        previous_combinations = combinations(old[association])
        current_combinations = combinations(new[association])
        if previous_combinations == current_combinations:
            continue
        changed = {}
        for field in fields:
            previous = Counter(r[field] for r in old[association])
            current = Counter(r[field] for r in new[association])
            if previous != current:
                changed[field] = {
                    "before": sorted(previous.items(), key=encode),
                    "after": sorted(current.items(), key=encode),
                }
        if not changed:
            changed["label_combination"] = {
                "before": sorted(previous_combinations.items()),
                "after": sorted(current_combinations.items()),
            }
        comparisons.append({"association": association, "fields": sorted(changed), "values": changed})
    old_counts = Counter(map(encode, before))
    new_counts = Counter(map(encode, after))
    def category_counts(rows):
        return sorted(Counter(row["frequency"] for row in rows).items(), key=encode)

    return {
        "frequency_distribution_before": category_counts(before),
        "frequency_distribution_after": category_counts(after),
        "added_associations": sorted(new.keys() - old.keys(), key=encode),
        "removed_associations": sorted(old.keys() - new.keys(), key=encode),
        "label_or_terminology_changes": comparisons,
        "added_reference_rows": sum((new_counts - old_counts).values()),
        "removed_reference_rows": sum((old_counts - new_counts).values()),
        "baseline_reference_rows": len(before),
        "current_reference_rows": len(after),
    }



def _change_evidence(before, after):
    changes = change_summary(before.get("adr", []), after["adr"])
    changes["source_changes"] = {source: record_changes(source, before.get(source, []), rows)
                                 for source, rows in after.items()}
    changes["source_change_details"] = {
        source: record_change_details(source, before.get(source, []), rows)
        for source, rows in after.items()
    }
    return changes


def typed_changes(changes):
    """Flatten association and label differences into records with typed counts."""
    def details(kind, association, field=None, before=None, after=None):
        product, substance, reaction = association
        return {"kind": kind, "product": product, "substance": substance, "reaction": reaction,
                "field": field, "before": before or [], "after": after or []}

    def observed(values):
        return [{"value": None if value is None else str(value), "count": count}
                for value, count in values]

    return [
        *(details("added", key) for key in changes["added_associations"]),
        *(details("removed", key) for key in changes["removed_associations"]),
        *(details("revised", entry["association"], field,
                  observed(values["before"]), observed(values["after"]))
          for entry in changes["label_or_terminology_changes"]
          for field, values in sorted(entry["values"].items())),
    ]


def connect(path):
    db = sqlite3.connect(path)
    db.row_factory = sqlite3.Row
    db.executescript(SCHEMA)
    return db


def active_manifest(db):
    row = db.execute(
        "SELECT m.* FROM active a JOIN manifests m ON a.manifest_id=m.id WHERE a.slot=1"
    ).fetchone()
    if row is None and (db.execute("SELECT 1 FROM active LIMIT 1").fetchone()
                        or db.execute("SELECT 1 FROM manifests LIMIT 1").fetchone()):
        raise RuntimeError("Synthetic active publication pointer is missing or invalid")
    return row


def generation(db, generation_id):
    return db.execute("SELECT * FROM generations WHERE id=?", (generation_id,)).fetchone()


def _retained_json(payload):
    def unique_keys(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("Duplicate retained JSON key")
            result[key] = value
        return result

    def finite_float(value):
        number = float(value)
        if not math.isfinite(number):
            raise ValueError("Nonfinite retained JSON number")
        return number

    return json.loads(payload, object_pairs_hook=unique_keys,
                      parse_constant=finite_float, parse_float=finite_float)


def generation_map(manifest):
    try:
        mapping = _retained_json(manifest["generations"])
    except (ValueError, TypeError, KeyError, IndexError) as error:
        raise RuntimeError("Invalid synthetic generation map") from error
    if (not isinstance(mapping, dict) or set(mapping) != set(MARTS)
            or any(type(value) is not str or not re.fullmatch(r"[0-9a-f]{32}", value)
                   for value in mapping.values())
            or len(set(mapping.values())) != len(MARTS)):
        raise RuntimeError("Invalid synthetic generation map")
    return mapping


def published_gold(db, manifest=None):
    manifest = active_manifest(db) if manifest is None else manifest
    if manifest is None:
        return {}
    return _read_gold(db, manifest, {})


def _previous_manifest(db, manifest_id):
    # SQLite appends one manifest per activation. Legacy rows have no
    # predecessor ID, and publication timestamps can tie within a second.
    return db.execute(
        "SELECT * FROM manifests WHERE rowid < (SELECT rowid FROM manifests WHERE id=?) "
        "ORDER BY rowid DESC LIMIT 1", (manifest_id,)
    ).fetchone()


def _read_gold(db, manifest, snapshots):
    published, current, changes = _read_generations(db, manifest, snapshots)
    previous = _previous_manifest(db, manifest["id"])
    previous_id = previous["id"] if previous else None
    if changes.get("previous_manifest_id", previous_id) != previous_id:
        raise RuntimeError("Missing or mismatched synthetic change baseline")
    before = _read_generations(db, previous, snapshots)[1] if previous else {}
    expected = _change_evidence(before, current)
    # Exact field detail was added before generation digests. Never backfill
    # missing detail into an older release on read or repeat publication.
    if not {"generation_digests", "previous_manifest_id", "source_change_details"} & changes.keys():
        del expected["source_change_details"]
    if any(key not in changes or encode(changes[key]) != encode(value) for key, value in expected.items()):
        raise RuntimeError("Inconsistent synthetic change evidence")
    return published


def _read_generations(db, manifest, snapshots):
    mart_versions = generation_map(manifest)
    checks = _retained_json(manifest["checks"])
    changes = _retained_json(manifest["changes"])
    versions = changes.get("transform_versions") if isinstance(changes, dict) else None
    if (type(checks) is not dict or set(checks) != set(MARTS)
            or type(versions) is not dict or set(versions) != set(MARTS)):
        raise RuntimeError("Incomplete synthetic publication evidence")
    digests = changes.get("generation_digests")
    if "generation_digests" in changes and (type(digests) is not dict or set(digests) != set(MARTS)):
        raise RuntimeError("Incomplete synthetic generation digests")
    published, current = {}, {}
    for source, version in mart_versions.items():
        candidate = snapshots.get(version) or generation(db, version)
        if candidate is None or candidate["source"] != source:
            raise RuntimeError("Missing or mismatched synthetic generation")
        gold = _retained_json(candidate["gold_rows"])
        silver = _retained_json(candidate["silver_rows"])
        if (type(versions[source]) is not str or not versions[source].strip()
                or candidate["transform_version"] != versions[source]
                or type(candidate["fingerprint"]) is not str
                or not re.fullmatch("[0-9a-f]{64}", candidate["fingerprint"])):
            raise RuntimeError("Invalid synthetic generation metadata")
        expected_fields = {"current", "quarantine"} if source == "adr" else {"current"}
        if (type(silver) is not dict or set(silver) != expected_fields
                or any(type(rows) is not list for rows in silver.values())):
            raise RuntimeError("Invalid synthetic Silver partitions")
        retained = silver["current"] + silver.get("quarantine", [])
        try:
            _validate_rows(source, retained)
            if encode(silver) != encode(normalize(source, retained)):
                raise RuntimeError("Invalid synthetic Silver routing")
            if encode(checks[source]) != encode(_quality_counts(source, silver)):
                raise RuntimeError("Inconsistent synthetic publication checks")
        except (KeyError, TypeError, ValueError) as exc:
            raise RuntimeError("Invalid synthetic Silver evidence") from exc
        if (type(gold) is not dict or set(gold) != set(MARTS[source])
                or encode(gold) != encode(build_marts(source, silver))):
            raise RuntimeError("Synthetic published Gold content is inconsistent")
        if digests is not None and fingerprint([dict(candidate)]) != digests[source]:
            raise RuntimeError("Synthetic generation digest differs from the recorded publication")
        snapshots[version] = candidate
        published.update(gold)
        current[source] = silver["current"]
    return published, current, changes


def validate(source, expected_input, candidate):
    silver = _retained_json(candidate["silver_rows"])
    gold = _retained_json(candidate["gold_rows"])
    current, quarantine = silver["current"], silver.get("quarantine", [])
    if (encode(silver) != encode(normalize(source, expected_input))
            or len(current) + len(quarantine) != len(expected_input)):
        raise ValueError(f"Silver reconciliation failed for {source}")
    if set(gold) != set(MARTS[source]) or encode(gold) != encode(build_marts(source, silver)):
        raise ValueError(f"Gold content reconciliation failed for {source}")
    count_column = "reference_rows" if source == "adr" else "annotation_rows"
    for mart, rows in gold.items():
        if sum(row[count_column] for row in rows) != len(current):
            raise ValueError(f"Gold row conservation failed for {mart}")
    return _quality_counts(source, silver)


def _quality_counts(source, silver):
    current, quarantine = silver["current"], silver.get("quarantine", [])
    counts = {"source_rows": len(current) + len(quarantine), "current_rows": len(current),
              "quarantined_rows": len(quarantine), "gold_marts_validated": len(MARTS[source])}
    if source == "adr":
        counts["missing_terminology_rows"] = sum(not (row["pt"] and row["soc"]) for row in current)
        counts["quarantine_reasons"] = {
            f"missing_{field}": sum(not row[field] for row in quarantine)
            for field in ("product", "reaction")
        }
    return counts


def source_schema(rows):
    """Track observed types and distinguish partial field absence from explicit null."""
    fields = defaultdict(set)
    presence = Counter()
    row_count = 0
    for row in rows:
        row_count += 1
        for key, value in row.items():
            fields[key].add(type(value).__name__)
            presence[key] += 1
    for key, types in fields.items():
        if presence[key] < row_count:
            types.add("<missing>")
    return {key: sorted(types) for key, types in fields.items()}


def validate_source_inputs(sources, versions):
    if not isinstance(sources, dict) or set(sources) != set(MARTS):
        raise ValueError("Supply the three source datasets and their transform versions.")
    if (not isinstance(versions, dict) or set(versions) != set(MARTS)
            or any(type(value) is not str or not value.strip() for value in versions.values())):
        raise ValueError("Supply three nonempty transformation version strings.")
    for source, rows in sources.items():
        # Materialized sequences can be traversed repeatedly without losing rows.
        if not isinstance(rows, (list, tuple)):
            raise ValueError(f"Expected materialized synthetic rows for {source}.")
        _validate_rows(source, rows)


def _validate_rows(source, rows):
    for row in rows:
        if not isinstance(row, dict):
            raise ValueError(f"Expected synthetic row objects for {source}.")
        if any(type(key) is not str or not key.strip() for key in row):
            raise ValueError(f"Invalid synthetic field name for {source}.")
        invalid_fields = [field for field, expected in SOURCE_FIELD_TYPES[source].items()
                          if row.get(field) is not None and type(row[field]) is not expected]
        if invalid_fields:
            raise ValueError(f"Invalid synthetic fields for {source}: {', '.join(invalid_fields)}")


def publish(db, sources, versions=VERSIONS):
    validate_source_inputs(sources, versions)
    schemas = {source: source_schema(rows) for source, rows in sources.items()}
    previous = db.execute(
        "SELECT schemas FROM observations WHERE status IN ('published','unchanged') ORDER BY rowid DESC LIMIT 1"
    ).fetchone()
    try:
        previous_schemas = _retained_json(previous["schemas"]) if previous else {}
    except (ValueError, TypeError, KeyError) as error:
        raise RuntimeError("Invalid synthetic schema lineage") from error
    if previous and (type(previous_schemas) is not dict or set(previous_schemas) != set(MARTS)
                     or any(type(schema) is not dict for schema in previous_schemas.values())
                     or any(not name.strip() or type(types) is not list or not types
                            or any(type(t) is not str or not t.strip() for t in types)
                            or types != sorted(set(types))
                            for schema in previous_schemas.values() for name, types in schema.items())):
        raise RuntimeError("Invalid synthetic schema lineage")
    drift = {}
    for source, schema in schemas.items():
        old = previous_schemas.get(source, {})
        if previous and old != schema:
            drift[source] = {
                "added": sorted(schema.keys() - old.keys()),
                "removed": sorted(old.keys() - schema.keys()),
                "types_changed": sorted(k for k in schema.keys() & old.keys() if schema[k] != old[k]),
            }
    poll_id = uuid.uuid4().hex
    with db:
        db.execute("INSERT INTO observations(id,status,schemas,detail) VALUES(?,?,?,?)",
                   (poll_id, "staged", encode(schemas), encode({"schema_drift": drift})))
    try:
        return publish_staged(db, sources, versions, poll_id, drift)
    except Exception as exc:
        with db:
            db.execute("UPDATE observations SET status='failed',detail=? WHERE id=? AND status='staged'",
                       (encode({"failure": str(exc), "schema_drift": drift}), poll_id))
        raise


def _finish_observation(db, poll_id, status, evidence, snapshots):
    updated = db.execute("""UPDATE observations SET status=? WHERE id=? AND status='staged'
                            AND schemas=? AND detail=?""", (status, poll_id, *evidence))
    if updated.rowcount != 1 or db.execute(
        "SELECT 1 FROM observations WHERE id=? AND status=? AND schemas=? AND detail=?",
        (poll_id, status, *evidence),
    ).fetchone() is None:
        raise RuntimeError("Synthetic publication observation is no longer open or changed")
    # The writer lock is already held. Recheck both inherited and staged rows
    # against the exact bytes used to calculate the proposed change history.
    for key, snapshot in snapshots.items():
        if generation(db, key) != snapshot:
            raise RuntimeError("Synthetic generation changed during validation")


def publish_staged(db, sources, versions, poll_id, drift):
    validate_source_inputs(sources, versions)
    evidence = (encode({source: source_schema(rows) for source, rows in sources.items()}),
                encode({"schema_drift": drift}))
    if db.execute("""SELECT 1 FROM observations WHERE id=? AND status='staged'
                     AND schemas=? AND detail=?""", (poll_id, *evidence)).fetchone() is None:
        raise RuntimeError("Synthetic publication requires an open observation")
    baseline = active_manifest(db)
    snapshots = {}
    if baseline is not None:
        # Changed-source publication must not silently supersede corrupt Gold
        # or calculate change evidence from a damaged prior generation.
        try:
            _read_gold(db, baseline, snapshots)
        except (RuntimeError, ValueError, KeyError, TypeError) as exc:
            raise ValueError("Previous synthetic publication is inconsistent; review before refresh") from exc
    active_ids = generation_map(baseline) if baseline else {}
    next_ids = {}
    # Staged generations are committed individually. Readers still resolve the
    # previous manifest even if this run stops after any staged write.
    for source, rows in sources.items():
        signature = fingerprint(rows)
        previous = snapshots[active_ids[source]] if source in active_ids else None
        if source in active_ids and (previous is None or previous["source"] != source):
            raise RuntimeError("Missing or mismatched synthetic generation")
        if (previous and previous["fingerprint"] == signature
                and previous["transform_version"] == versions[source]):
            next_ids[source] = previous["id"]
            continue
        silver = normalize(source, rows)
        gold = build_marts(source, silver)
        next_ids[source] = uuid.uuid4().hex
        expected = (next_ids[source], source, signature, versions[source], encode(silver), encode(gold))
        with db:
            db.execute("INSERT INTO generations VALUES(?,?,?,?,?,?)", expected)
            staged = generation(db, next_ids[source])
            if staged is None or tuple(staged) != expected:
                raise RuntimeError("Synthetic staged generation differs from its source")
            snapshots[next_ids[source]] = staged

    checks = {source: validate(source, rows, snapshots[next_ids[source]])
              for source, rows in sources.items()}
    if next_ids == active_ids:
        with db:
            db.execute("BEGIN IMMEDIATE")
            if active_manifest(db) != baseline:
                raise RuntimeError("Publication baseline changed. Retry against the new active manifest.")
            _finish_observation(db, poll_id, "unchanged", evidence, snapshots)
            if active_manifest(db) != baseline:
                raise RuntimeError("Synthetic activation changed during observation")
        return {"manifest": baseline["id"], "recomputed": [], "published": False}
    before = {source: _retained_json(snapshots[version]["silver_rows"])["current"]
              for source, version in active_ids.items()}
    after = {source: _retained_json(snapshots[version]["silver_rows"])["current"]
             for source, version in next_ids.items()}
    changes = _change_evidence(before, after)
    changes["previous_manifest_id"] = baseline["id"] if baseline else None
    changes["generation_digests"] = {source: fingerprint([dict(snapshots[key])])
                                     for source, key in next_ids.items()}
    changes["transform_versions"] = versions
    changes["schema_drift"] = drift
    new_manifest = uuid.uuid4().hex
    # Serialize activation and reject a concurrent publish that changed the
    # baseline while staging. Both visibility records commit together.
    with db:
        db.execute("BEGIN IMMEDIATE")
        latest = active_manifest(db)
        if latest != baseline:
            raise RuntimeError("Publication baseline changed. Retry against the new active manifest.")
        expected = (new_manifest, encode(next_ids), encode(checks), encode(changes))
        db.execute("INSERT INTO manifests(id,generations,checks,changes) VALUES(?,?,?,?)", expected)
        db.execute("INSERT INTO active VALUES(1,?) ON CONFLICT(slot) DO UPDATE SET manifest_id=excluded.manifest_id",
                   (new_manifest,))
        _finish_observation(db, poll_id, "published", evidence, snapshots)
        activated = active_manifest(db)
        if activated is None or tuple(activated[k] for k in ("id", "generations", "checks", "changes")) != expected:
            raise RuntimeError("Synthetic activation differs from the validated manifest")
        if _previous_manifest(db, new_manifest) != baseline:
            raise RuntimeError("Synthetic activation baseline changed")
    return {"manifest": new_manifest, "recomputed": [s for s in next_ids if next_ids[s] != active_ids.get(s)],
            "published": True}


def render_dashboard(db, *, product=None, substance=None):
    manifest = active_manifest(db)
    if manifest is None:
        raise ValueError("Publish a synthetic fixture before rendering the dashboard.")
    published = published_gold(db, manifest)
    observations = [
        {"checked_at_utc": row["observed_at"], "status": row["status"],
         "schema": _retained_json(row["schemas"]), "detail": _retained_json(row["detail"])}
        for row in db.execute("SELECT * FROM observations ORDER BY rowid DESC LIMIT 10")
    ]
    changes = _retained_json(manifest["changes"])
    all_details = typed_changes(changes)
    adr_details = [
        row for row in all_details
        if (not product or isinstance(row["product"], str) and row["product"].casefold() == product.casefold())
        and (not substance or isinstance(row["substance"], str) and row["substance"].casefold() == substance.casefold())
    ]
    filters = {"product": product, "substance": substance}
    control = render_adr_filters(all_details, adr_details, filters)
    sections = [("Source lineage", generation_map(manifest)),
                ("Recent source checks and schema changes", observations),
                ("Latest source and Gold quality checks", _retained_json(manifest["checks"])),
                ("Source changes", changes.get("source_changes", {})),
                ("Exact generated source changes", changes.get("source_change_details", {})),
                ("Publication quality history (latest 20)", [
                    {"manifest": row["id"], "published_at_utc": row["published_at"],
                     "checks": _retained_json(row["checks"])}
                    for row in db.execute("SELECT id,published_at,checks FROM manifests ORDER BY rowid DESC LIMIT 20")
                ]),
                ("Published Gold counts", {mart: len(rows) for mart, rows in published.items()})]
    cards = "".join(f"<section><h2>{escape(title)}</h2><pre>{escape(json.dumps(data, indent=2))}</pre></section>"
                    for title, data in sections)
    return ("""<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>DrugSafety360 synthetic change explorer</title>
<style>body{font:16px system-ui,sans-serif;background:#f2f6f8;color:#122c3b;max-width:70rem;margin:2rem auto;padding:1rem}
main{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(100%,24rem),1fr));gap:1rem}
section{background:white;border:1px solid #c7d9df;border-radius:.5rem;padding:1rem}pre{white-space:pre-wrap;overflow-wrap:anywhere}</style>
<h1>DrugSafety360 synthetic change explorer</h1>"""
            f"<p>Active publication {escape(manifest['id'])} · {escape(manifest['published_at'])} UTC</p>"
            f"<main>{control}{cards}</main></html>")



def render_adr_filters(all_details, selected_details, filters):
    # Python casefold and JavaScript lowercase disagree on some Unicode
    # labels. Ship the same comparison keys to the interactive controls.
    labels = {value for row in all_details for value in (row["product"], row["substance"])
              if isinstance(value, str) and value}
    labels.update(value for value in filters.values() if value)
    folded = {value: value.casefold() for value in sorted(labels)}

    def options(field):
        values = sorted({row[field] for row in all_details if row[field]})
        choices = {folded[value]: value for value in values}
        requested = filters[field]
        if requested:
            choices.setdefault(folded[requested], requested)
        return "".join(
            f'<option value="{escape(value)}"'
            + (" selected" if requested and key == folded[requested] else "")
            + f'>{escape(value)}</option>'
            for key, value in sorted(choices.items())
        )

    payload = json.dumps({"details": all_details, "folded": folded})
    payload = payload.replace("<", r"\u003c").replace(">", r"\u003e").replace("&", r"\u0026")
    selected = escape(json.dumps(selected_details, indent=2))
    return (
        '<section><h2>ADR association changes</h2><p>'
        '<label for="adr-product">Product</label> '
        '<select id="adr-product"><option value="">All products</option>'
        f'{options("product")}</select> '
        '<label for="adr-substance">Active substance</label> '
        '<select id="adr-substance"><option value="">All substances</option>'
        f'{options("substance")}</select></p>'
        f'<p><output id="adr-count" aria-live="polite">{len(selected_details)} matching changes</output></p>'
        f'<pre id="adr-details">{selected}</pre>'
        f'<script type="application/json" id="adr-data">{payload}</script>'
        """<script>
        const {details, folded} = JSON.parse(document.getElementById("adr-data").textContent);
        const product = document.getElementById("adr-product");
        const substance = document.getElementById("adr-substance");
        const output = document.getElementById("adr-details");
        const count = document.getElementById("adr-count");
        function filterDetails() {
            const selected = details.filter(row =>
                (!product.value || typeof row.product === "string" && folded[row.product] === folded[product.value]) &&
                (!substance.value || typeof row.substance === "string" && folded[row.substance] === folded[substance.value])
            );
            output.textContent = JSON.stringify(selected, null, 2);
            count.textContent = `${selected.length} matching changes`;
        }
        product.addEventListener("change", filterDetails);
        substance.addEventListener("change", filterDetails);
        </script></section>"""
    )


def _report_conflicts(database, dashboard):
    # Paths may spell one file differently or resolve through a symlink.
    target = dashboard.resolve()
    resolved = database.resolve()
    if not dashboard.parent.is_dir() or dashboard.is_symlink():
        return True
    for suffix in ("", "-journal", "-shm", "-wal"):
        reserved = Path(str(resolved) + suffix)
        if target == reserved or (target.exists() and reserved.exists() and target.samefile(reserved)):
            return True
    if not target.exists():
        return False
    if not target.is_file():
        return True
    with target.open("rb") as stream:
        return stream.read(16) == b"SQLite format 3\0"


def _write_dashboard(database, dashboard, report):
    if _report_conflicts(database, dashboard):
        raise ValueError("The dashboard must not point to the synthetic database")
    fd, filename = tempfile.mkstemp(prefix=f".{dashboard.name}.", dir=dashboard.parent)
    temporary = Path(filename)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(report)
        if _report_conflicts(database, dashboard):
            raise ValueError("The dashboard now points to the synthetic database")
        os.replace(temporary, dashboard)
    finally:
        temporary.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--database", required=True, type=Path)
    parser.add_argument("--scenario", required=True, choices=SCENARIOS)
    parser.add_argument("--dashboard", type=Path, help="Optional HTML summary of the latest successful publication")
    parser.add_argument("--product", help="Exact product filter for ADR change details")
    parser.add_argument("--substance", help="Exact active substance filter for ADR change details")
    args = parser.parse_args()
    if (args.product or args.substance) and not args.dashboard:
        parser.error("ADR detail filters require --dashboard")
    if args.dashboard and _report_conflicts(args.database, args.dashboard):
        parser.error("Choose a regular dashboard file in an existing directory outside SQLite storage")
    with closing(connect(args.database)) as db:
        print(json.dumps(publish(db, fixture(args.scenario))))
        if args.dashboard:
            _write_dashboard(args.database, args.dashboard,
                             render_dashboard(db, product=args.product, substance=args.substance))


if __name__ == "__main__":
    main()
