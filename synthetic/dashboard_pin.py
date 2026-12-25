"""Verify a validated synthetic release before pinning its dashboard."""

import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import tempfile
import time

from synthetic.delta_publication import strict_object
from synthetic.publication import SCENARIOS

DASHBOARD = Path(__file__).with_name("change_intelligence.lvdash.json")
RELEASE_ID = re.compile(r"[0-9a-f]{32}")
RELEASE_MARKER = re.compile(r"\bmanifest\.id = '[0-9a-f]{32}'")
# SHA-256 of each reviewed SQL body after replacing only the release pin.
REVIEWED_QUERY_SHA256 = {
    "publication": "cbca71fdbc1b3533461ffaaa76c1b665824798207af124350e9fb6b49a413205",
    "attempts": "024aa187b4a988ac2368fb063d8a3213c80761d4b7e5e4e3a9e0151e09be1692",
    "change_details": "5a6e9cab14325b8fd84c399764005ae347e5dad04a152089b2400adcd83ecac2",
}
PINNED_DATASETS = frozenset(REVIEWED_QUERY_SHA256)
STATEMENTS = "/api/2.0/sql/statements"
PENDING_STATES = {"PENDING", "RUNNING"}
VERIFICATION_STATES = PENDING_STATES | {"CANCELED", "CLOSED", "FAILED", "SUCCEEDED"}
STATEMENT_ID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
DASHBOARD_BYTES = 2_000_000
_SCENARIO_SQL = ", ".join(f"'{scenario}'" for scenario in SCENARIOS)
RELEASE_CHECK = f"""
SELECT
  count_if(kind = 'manifest') AS manifest_count,
  count_if(kind = 'attempt' AND manifest_id = :publication_id
           AND get_json_object(payload, '$.status') = 'published') AS published_receipts,
  count_if(kind = 'manifest' AND id = :publication_id AND manifest_id = id
           AND get_json_object(payload, '$.scenario') IN ({_SCENARIO_SQL})
           AND recorded_at IS NOT NULL AND recorded_at <= current_timestamp()) AS complete_manifests,
  CASE WHEN max(CASE WHEN kind = 'manifest' THEN get_json_object(payload, '$.scenario') END)
              = max(CASE WHEN kind = 'attempt' AND get_json_object(payload, '$.status') = 'published'
                         THEN get_json_object(payload, '$.scenario') END)
      AND max(CASE WHEN kind = 'manifest' THEN recorded_at END)
              = max(CASE WHEN kind = 'attempt' AND get_json_object(payload, '$.status') = 'published'
                         THEN recorded_at END)
       THEN count_if(kind = 'attempt' AND recorded_at IS NOT NULL AND length(id) = 32
                    AND id RLIKE '^[0-9a-f]{{32}}$' AND get_json_object(payload, '$.status') = 'published'
                    AND length(trim(get_json_object(payload, '$.scenario'))) > 0)
       ELSE 0 END AS timestamped_receipts
FROM workspace.drugsafety360_synthetic.publication_state
WHERE (kind = 'manifest' AND (id = :publication_id OR manifest_id = :publication_id))
   OR (kind = 'attempt' AND manifest_id = :publication_id)
"""


def validate_release_id(release_id):
    if type(release_id) is not str or not RELEASE_ID.fullmatch(release_id):
        raise ValueError("Provide the 32-character lowercase hex ID of one validated synthetic publication.")


def pin_definition(definition, release_id):
    validate_release_id(release_id)
    datasets = definition.get("datasets") if isinstance(definition, dict) else None
    if (not isinstance(datasets, list) or len(datasets) != len(PINNED_DATASETS)
            or any(not isinstance(dataset, dict) or not isinstance(dataset.get("name"), str) for dataset in datasets)
            or {dataset["name"] for dataset in datasets} != PINNED_DATASETS):
        raise ValueError("Expected exactly the three synthetic release datasets.")

    # Match reviewed SQL bodies before altering any of the datasets.
    replacements = []
    previous_markers = set()
    for dataset in datasets:
        if "query" in dataset:
            raise ValueError("Competing dashboard query alongside reviewed query lines")
        lines = dataset.get("queryLines")
        if not isinstance(lines, list) or not lines or any(not isinstance(line, str) for line in lines):
            raise ValueError("Expected explicit dashboard query lines")
        query = "".join(lines)
        matches = RELEASE_MARKER.findall(query)
        normalized = RELEASE_MARKER.sub("<reviewed-release>", query)
        if len(matches) != 1 or sha256(normalized.encode()).hexdigest() != REVIEWED_QUERY_SHA256[dataset["name"]]:
            raise ValueError(f"Expected the reviewed historical release predicate and SQL in {dataset['name']}.")
        previous_markers.add(matches[0])
        pinned = RELEASE_MARKER.sub(f"manifest.id = '{release_id}'", query)
        replacements.append((dataset, pinned))
    if len(previous_markers) != 1:
        raise ValueError("Existing dashboard datasets pin different releases; review before repinning.")
    for dataset, pinned in replacements:
        dataset["queryLines"] = pinned.splitlines(keepends=True)
    return definition


def cli_api(method, path, body=None):
    command = ["databricks", "api", method, path, "-o", "json"]
    if body is not None:
        command.extend(["--json", "@-"])
    try:
        result = subprocess.run(
            command, input=json.dumps(body) if body is not None else None,
            text=True, capture_output=True, check=True, timeout=45,
        )
        response = strict_object(result.stdout)
    except (OSError, subprocess.SubprocessError, ValueError):
        raise RuntimeError("The Databricks CLI could not verify the synthetic release.") from None
    if not isinstance(response, dict):
        raise RuntimeError("Unexpected response from the Databricks CLI.")
    return response


def statement_state(response):
    status = response.get("status")
    state = status.get("state") if isinstance(status, dict) else None
    if type(state) is not str or state not in VERIFICATION_STATES:
        raise RuntimeError("Databricks returned an invalid statement status.")
    return state


def verify_published_release(warehouse_id, release_id):
    validate_release_id(release_id)
    if type(warehouse_id) is not str or not re.fullmatch("[A-Za-z0-9_-]{1,128}", warehouse_id):
        raise ValueError("Provide a valid existing SQL warehouse ID.")
    deadline = time.monotonic() + 120
    response = cli_api("post", STATEMENTS, {
        "warehouse_id": warehouse_id,
        "statement": RELEASE_CHECK,
        "parameters": [{"name": "publication_id", "value": release_id, "type": "STRING"}],
        "wait_timeout": "30s",
        "on_wait_timeout": "CONTINUE",
        "disposition": "INLINE",
        "format": "JSON_ARRAY",
        "row_limit": 1,
    })
    statement_id = response.get("statement_id")
    if type(statement_id) is not str or not STATEMENT_ID.fullmatch(statement_id):
        raise RuntimeError("Databricks did not return a valid verification statement ID.")
    state = None
    try:
        state = statement_state(response)
        while state in PENDING_STATES:
            endpoint = f"{STATEMENTS}/{statement_id}"
            if time.monotonic() >= deadline:
                raise RuntimeError("Timed out verifying the synthetic release.")
            time.sleep(min(2, max(0, deadline-time.monotonic())))
            if time.monotonic() >= deadline:
                raise RuntimeError("Timed out verifying the synthetic release.")
            response = cli_api("get", endpoint)
            if response.get("statement_id") != statement_id:
                raise RuntimeError("Verification statement identity changed.")
            state = statement_state(response)
    except Exception:
        if state is None or state in PENDING_STATES:
            try:
                cli_api("post", f"{STATEMENTS}/{statement_id}/cancel", {})
            except Exception:
                pass
        raise
    if time.monotonic() >= deadline:
        raise RuntimeError("Timed out verifying the synthetic release.")
    if state != "SUCCEEDED" or response["status"].get("error") is not None:
        raise RuntimeError(f"Synthetic release verification did not succeed ({state or 'unknown status'}).")
    manifest = response.get("manifest")
    result = response.get("result")
    # The receipt query returns one aggregate row in one inline chunk. Missing
    # or inconsistent manifest metadata cannot establish receipt uniqueness.
    if (not isinstance(manifest, dict) or not isinstance(result, dict)
            or manifest.get("truncated") is not False
            or manifest.get("format", "JSON_ARRAY") != "JSON_ARRAY"
            or type(manifest.get("total_row_count")) is not int
            or manifest["total_row_count"] != 1
            or type(manifest.get("total_chunk_count")) is not int
            or manifest["total_chunk_count"] != 1
            or ("chunk_index" in result and (type(result["chunk_index"]) is not int or result["chunk_index"] != 0))
            or ("row_offset" in result and (type(result["row_offset"]) is not int or result["row_offset"] != 0))
            or ("row_count" in result and (type(result["row_count"]) is not int or result["row_count"] != 1))
            or result.get("external_links") not in (None, [])
            or result.get("next_chunk_index") is not None
            or result.get("next_chunk_internal_link") is not None):
        raise RuntimeError("Synthetic release verification result is incomplete.")
    sizes = [manifest["total_byte_count"]] if "total_byte_count" in manifest else []
    if "chunks" in manifest:
        chunks = manifest["chunks"]
        expected = {"chunk_index": 0, "row_offset": 0, "row_count": 1}
        if (not isinstance(chunks, list) or len(chunks) != 1 or not isinstance(chunks[0], dict)
                or any(type(chunks[0].get(k)) is not int or chunks[0][k] != v for k, v in expected.items())):
            raise RuntimeError("Inconsistent synthetic verification chunk metadata.")
        if "byte_count" in chunks[0]:
            sizes.append(chunks[0]["byte_count"])
    if any(type(size) is not int or size < 0 or size != sizes[0] for size in sizes):
        raise RuntimeError("Inconsistent synthetic verification byte counts.")
    if "schema" in manifest:
        schema = manifest["schema"]
        columns = schema.get("columns") if isinstance(schema, dict) else None
        if (not isinstance(columns, list) or len(columns) != 4
                or type(schema.get("column_count")) is not int or schema["column_count"] != 4
                or any(not isinstance(column, dict) or ("position" in column and (
                    type(column["position"]) is not int or column["position"] != index))
                       for index, column in enumerate(columns))):
            raise RuntimeError("Inconsistent synthetic verification schema.")
        names = ("manifest_count", "published_receipts", "complete_manifests", "timestamped_receipts")
        for name, column in zip(names, columns):
            if column.get("name", name) != name:
                raise RuntimeError("Unexpected synthetic verification column name.")
            for key in ("type_name", "type_text"):
                reported = column.get(key, "BIGINT")
                if not isinstance(reported, str) or reported.upper() not in ("BIGINT", "LONG"):
                    raise RuntimeError("Unexpected synthetic verification column type.")
    rows = result.get("data_array", [])
    if not isinstance(rows, list) or len(rows) != 1 or not isinstance(rows[0], list) or len(rows[0]) != 4:
        raise RuntimeError("Unexpected response from the synthetic release verification query.")
    if any(not (type(value) is int and 0 <= value <= 2**63 - 1
                or type(value) is str and re.fullmatch(r"0|[1-9][0-9]{0,18}", value) and int(value) <= 2**63 - 1)
           for value in rows[0]):
        raise RuntimeError("Invalid counts from the synthetic release verification query.")
    manifests, receipts, complete_manifests, timestamped_receipts = map(int, rows[0])
    if manifests != 1:
        raise ValueError("The requested synthetic publication must have exactly one recorded manifest.")
    if receipts == 0:
        raise ValueError("The requested synthetic publication has no successful publication receipt.")
    if receipts != 1:
        raise ValueError("The requested synthetic publication must have exactly one successful receipt.")
    if (complete_manifests, timestamped_receipts) != (1, 1):
        raise ValueError("The requested synthetic publication has incomplete evidence.")


def pin_dashboard(path, warehouse_id, release_id):
    validate_release_id(release_id)
    if path.is_symlink() or not path.is_file():
        raise ValueError("Dashboard pin requires an ordinary file")
    with path.open("rb") as stream:
        original = stream.read(DASHBOARD_BYTES + 1)
    if len(original) > DASHBOARD_BYTES:
        raise ValueError("Dashboard definition is too large")
    def unique_pairs(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("Duplicate dashboard JSON key")
            result[key] = value
        return result
    def invalid_constant(_):
        raise ValueError("Nonfinite dashboard JSON value")

    current = json.loads(original.decode("utf-8"), object_pairs_hook=unique_pairs,
                         parse_constant=invalid_constant)
    updated = pin_definition(current, release_id)
    encoded = json.dumps(updated, indent=2, ensure_ascii=False, allow_nan=False) + "\n"
    if len(encoded.encode("utf-8")) > DASHBOARD_BYTES:
        raise ValueError("Formatted dashboard definition is too large")
    verify_published_release(warehouse_id, release_id)
    handle, name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    temporary = Path(name)
    try:
        with os.fdopen(handle, "w", encoding="utf-8") as file:
            file.write(encoded)
        temporary.chmod(stat.S_IMODE(path.stat().st_mode))
        if path.is_symlink() or not path.is_file():
            raise RuntimeError("Dashboard changed during repin; refusing to overwrite")
        with path.open("rb") as stream:
            current_bytes = stream.read(DASHBOARD_BYTES + 1)
        if current_bytes != original:
            raise RuntimeError("Dashboard changed during repin; refusing to overwrite")
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--publication-id", required=True)
    parser.add_argument("--warehouse-id", required=True, help="Existing SQL warehouse for read-only validation")
    args = parser.parse_args()
    try:
        pin_dashboard(DASHBOARD, args.warehouse_id, args.publication_id)
    except (OSError, RuntimeError, ValueError) as exc:
        parser.exit(1, f"{exc}\n")
