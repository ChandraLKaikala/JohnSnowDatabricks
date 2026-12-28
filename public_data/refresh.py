"""Stage one public observation window, then publish via the existing SQL warehouse."""
import hashlib
import json
import math
import os
import re
import stat
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, Request, build_opener

if __package__:
    from . import source
else:
    import source

SCHEMA = "workspace.drugsafety360_public"
WORKSPACE = "https://dbc-11dcf304-ed66.cloud.databricks.com"
WAREHOUSE = "0b79d2324706010c"
SQL_POLL_BUDGET_SECONDS = 120
SQL_REQUEST_TIMEOUT_SECONDS = 40
SQL_POLL_INTERVAL_SECONDS = 3
SQL_ROW_LIMIT = 20
PENDING_STATES = {"PENDING", "RUNNING"}
TERMINAL_STATES = {"SUCCEEDED", "FAILED", "CANCELED", "CLOSED"}
MAX_ROWS = 89
MAX_SIZE = 900_000
# Staging stores the original objects, not the nested escaped SQL payload.
# The SQL bound plus metadata headroom is sufficient for any packed window.
MAX_STAGING_BYTES = MAX_SIZE + 1024
STATEMENT_ID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
MARKER = "Public source window v1 " + source.HOST
BRONZE = """
SELECT explode(from_json(payload, 'array<string>')) AS record_json,
       observed_at, snapshot_id, source_name, source_url, source_revision
FROM (SELECT * FROM {table} ORDER BY observed_at DESC, snapshot_id DESC LIMIT 1)
"""
# Compare the proposed window and both typed projections before making it visible.
QUALITY = """SELECT (SELECT count(*) FROM {p}bronze), (SELECT count(*) FROM {p}silver), count(*),
       (count(*) = count(DISTINCT week_start) AND count(*) BETWEEN 1 AND 12
        AND min(indexed_label_records) > 0 AND sum(indexed_label_records) =
        (SELECT sum(indexed_label_records) FROM {p}silver WHERE record_type = 'effective_day')
        AND sum(effective_days) = (SELECT count(*) FROM {p}silver WHERE record_type = 'effective_day')) AS valid FROM {p}gold"""


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def encode(value):
    return json.dumps(value, ensure_ascii=True, allow_nan=False, sort_keys=True, separators=(",", ":"))


def digest(text):
    return hashlib.sha256(text.encode()).hexdigest()


def record_fetch(data):
    """Pin the exact staged bytes outside the runner's mutable scratch files."""
    if os.environ.get("GITHUB_ACTIONS") == "true":
        with Path(os.environ["GITHUB_OUTPUT"]).open("a", encoding="utf-8") as output:
            print("receipt_sha256=" + hashlib.sha256(data).hexdigest(), file=output)


def verify_fetch(data, variable):
    if (os.environ.get("GITHUB_ACTIONS") == "true"
            and os.environ.get(variable) != hashlib.sha256(data).hexdigest()):
        raise ValueError("Missing or mismatched protected fetch digest")


def open_staged(path):
    """Only consume ordinary runner files. Avoid following links or waiting on pipes."""
    if path.is_symlink() or not path.is_file():
        raise ValueError("Expected a regular public staging file")
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    handle = os.open(path, flags)
    try:
        if not stat.S_ISREG(os.fstat(handle).st_mode):
            raise ValueError("Expected a regular public staging file")
        return os.fdopen(handle, "rb")
    except BaseException:
        os.close(handle)
        raise


def parse_json(data):
    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("JSON contains a duplicate key")
            result[key] = value
        return result

    def reject_constant(_):
        raise ValueError("JSON contains a non-finite constant")

    def finite_float(value):
        parsed = float(value)
        if not math.isfinite(parsed):
            reject_constant(value)
        return parsed

    return json.loads(data, object_pairs_hook=unique_object, parse_constant=reject_constant,
                      parse_float=finite_float)


def check_content_length(headers, data):
    # Message.items() preserves repeated fields, including on HTTP errors.
    lengths = [value for key, value in headers.items() if key.lower() == "content-length"]
    if lengths and (len(lengths) != 1 or not re.fullmatch(r"[0-9]+", lengths[0])
                    or int(lengths[0]) != len(data)):
        raise ValueError("Unexpected response size")


def request_json(request, limit, *, timeout=SQL_REQUEST_TIMEOUT_SECONDS):
    with build_opener(NoRedirect()).open(request, timeout=timeout) as response:
        data = response.read(limit + 1)
        check_content_length(response.headers, data)
        if response.status != 200 or len(data) > limit:
            raise ValueError("Unexpected response status or size")
        return parse_json(data)


def fetch(url):
    parsed = urlsplit(url)
    if (parsed.scheme != "https" or parsed.netloc != source.HOST
            or parsed.path != urlsplit(source.SOURCE_URL).path or parsed.fragment):
        raise ValueError("Unexpected public endpoint")
    return request_json(Request(url, headers={
        "User-Agent": "DatabricksFreeEditionStudy/1.0 (github.com/ChandraLKaikala/JohnSnowDatabricks)",
        "Accept": "application/json",
    }), 8_000_000)


def pack(rows):
    if not isinstance(rows, list) or not 1 <= len(rows) <= MAX_ROWS:
        raise ValueError("Missing or oversized observation window")
    if any(not isinstance(row, dict) or not row for row in rows):
        raise ValueError("Missing record")
    records = sorted(map(encode, rows))
    payload = encode(records)
    if len(set(records)) != len(records) or len(payload) > MAX_SIZE:
        raise ValueError("Duplicate record or excessive payload")
    return payload


def statement_state(response):
    status = response.get("status") if isinstance(response, dict) else None
    state = status.get("state") if isinstance(status, dict) else None
    if type(state) is not str or state not in PENDING_STATES | TERMINAL_STATES:
        raise RuntimeError("Warehouse returned an invalid statement status.")
    return state


def statement(sql, params=None, *, require_rows=True):
    if os.environ.get("DATABRICKS_HOST", "").rstrip("/") != WORKSPACE or not os.getenv("DATABRICKS_TOKEN"):
        raise ValueError("Expected the bound workspace and its protected credentials")

    def api(path, body=None, *, timeout=SQL_REQUEST_TIMEOUT_SECONDS):
        return request_json(Request(WORKSPACE + "/api/2.0/sql/statements" + path,
            data=encode(body).encode() if body else None,
            headers={"Authorization": "Bearer " + os.environ["DATABRICKS_TOKEN"],
                     "Content-Type": "application/json"}), 2_000_000, timeout=timeout)

    result = api("", {"warehouse_id": WAREHOUSE, "statement": sql,
                      "parameters": [{"name": key, "value": value} for key, value in (params or {}).items()],
                      "wait_timeout": "20s", "on_wait_timeout": "CONTINUE", "row_limit": SQL_ROW_LIMIT,
                      "format": "JSON_ARRAY", "disposition": "INLINE"})
    sid = result.get("statement_id") if isinstance(result, dict) else None
    if not isinstance(sid, str) or not STATEMENT_ID.fullmatch(sid):
        raise ValueError("Unexpected statement ID")
    terminal = False
    try:
        deadline = time.monotonic() + SQL_POLL_BUDGET_SECONDS
        state = statement_state(result)
        while state in PENDING_STATES:
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            time.sleep(min(remaining, SQL_POLL_INTERVAL_SECONDS))
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            result = api("/" + sid, timeout=min(remaining, SQL_REQUEST_TIMEOUT_SECONDS))
            if not isinstance(result, dict) or result.get("statement_id") != sid:
                raise RuntimeError("Warehouse verification statement identity changed.")
            state = statement_state(result)
        terminal = state in TERMINAL_STATES
        if terminal and time.monotonic() >= deadline:
            raise RuntimeError("Warehouse statement returned after the polling deadline.")
        if state == "SUCCEEDED" and result["status"].get("error") is not None:
            raise RuntimeError("Warehouse statement returned contradictory terminal evidence.")
        if not terminal:
            raise RuntimeError(
                f"Warehouse statement {sid} did not finish. Verify its final state before retrying."
            )
    finally:
        if not terminal:
            # A cancellation request can race a commit. It does not attest rollback.
            # The cancel endpoint can return an empty body.
            cancel = Request(WORKSPACE + "/api/2.0/sql/statements/" + sid + "/cancel",
                headers={"Authorization": "Bearer " + os.environ["DATABRICKS_TOKEN"]},
                method="POST")
            try:
                with build_opener(NoRedirect()).open(cancel, timeout=10):
                    pass
            except (OSError, ValueError):
                print(f"Could not confirm cancellation request for statement {sid}", file=sys.stderr)
    print("Warehouse statement", sid, state, flush=True)
    if state != "SUCCEEDED":
        raise RuntimeError("Warehouse execution failed. Inspect the statement in query history.")
    manifest = result.get("manifest")
    chunk = result.get("result")
    # Reads must have a complete manifest even when the inline result is empty.
    if manifest is None and chunk is None and not require_rows:
        # The explicitly write-only call still requires a terminal acknowledgement;
        # its caller reconciles durable state in a separate, mandatory read.
        return []
    if not isinstance(manifest, dict) or not isinstance(chunk, dict):
        raise RuntimeError("Warehouse result is incomplete.")
    rows = chunk.get("data_array", [])
    count = manifest.get("total_row_count")
    chunks = manifest.get("total_chunk_count")
    if (manifest.get("truncated") is not False
            or manifest.get("format", "JSON_ARRAY") != "JSON_ARRAY"
            or type(count) is not int or not 0 <= count <= SQL_ROW_LIMIT
            or type(chunks) is not int or chunks not in ((0, 1) if count == 0 else (1,))
            or not isinstance(rows, list) or len(rows) != count
            or any(not isinstance(row, list) or not row or len(row) != len(rows[0])
                   or any(type(value) is not str and value is not None for value in row)
                   for row in rows)
            or chunk.get("external_links") not in (None, [])
            or chunk.get("next_chunk_index") is not None
            or chunk.get("next_chunk_internal_link") is not None
            or any(key in chunk and (type(chunk[key]) is not int or chunk[key] != expected)
                   for key, expected in (("row_offset", 0), ("chunk_index", 0), ("row_count", count)))):
        raise RuntimeError("Warehouse result is incomplete. Inspect the statement in query history.")
    if "schema" in manifest:
        schema = manifest["schema"]
        columns = schema.get("columns") if isinstance(schema, dict) else None
        width = schema.get("column_count") if isinstance(schema, dict) else None
        # Databricks omits columns on zero-column DDL acknowledgements.
        if not require_rows and not rows and type(width) is int and width == 0 and "columns" not in schema:
            columns = []
        if (type(width) is not int or not isinstance(columns, list) or width != len(columns)
                or any(len(row) != width for row in rows)):
            raise RuntimeError("Warehouse result schema is incomplete. Inspect the statement in query history.")
        if (any(not isinstance(column, dict) or ("position" in column and (
                    type(column["position"]) is not int or column["position"] != index))
                       for index, column in enumerate(columns))):
            raise RuntimeError("Warehouse result schema is incomplete. Inspect the statement in query history.")
    sizes = [obj[key] for obj, key in ((manifest, "total_byte_count"), (chunk, "byte_count"))
             if key in obj]
    if "chunks" in manifest:
        parts = manifest["chunks"]
        if not isinstance(parts, list) or len(parts) != manifest.get("total_chunk_count", int(bool(rows))):
            raise RuntimeError("Warehouse result is incomplete. Inspect the statement in query history.")
        if parts and (not isinstance(parts[0], dict)
                      or any(type(parts[0].get(key)) is not int or parts[0][key] != expected
                             for key, expected in (("chunk_index", 0), ("row_offset", 0), ("row_count", len(rows))))):
            raise RuntimeError("Warehouse result is incomplete. Inspect the statement in query history.")
        if parts and "byte_count" in parts[0]:
            sizes.append(parts[0]["byte_count"])
    if any(type(size) is not int or size < 0 or size != sizes[0] for size in sizes):
        raise RuntimeError("Warehouse inline byte counts are inconsistent.")
    return rows


def definitions(prefix):
    return {
        "bronze": BRONZE.format(table=prefix + "snapshots"),
        "silver": source.SILVER_SQL.format(bronze=prefix + "bronze"),
        "gold": source.GOLD_SQL.format(silver=prefix + "silver"),
    }


def preflight(params):
    candidate = """SELECT :payload AS payload, :id AS snapshot_id,
        CAST(:observed AS TIMESTAMP) AS observed_at, :name AS source_name,
        :url AS source_url, :revision AS source_revision"""
    views = ", ".join(f"{k} AS ({sql})" for k, sql in definitions("").items())
    return statement(f"WITH snapshots AS ({candidate}), {views} " + QUALITY.format(p=""), params)


def verify(result, count):
    if (len(result) != 1 or len(result[0]) != 4 or result[0][0:2] != [str(count)] * 2
            or type(result[0][2]) is not str or not re.fullmatch(r"[1-9][0-9]?", result[0][2])
            or int(result[0][2]) > min(count, source.WEEKS) or result[0][3] != "true"):
        raise ValueError("Bronze, Silver and Gold projection checks failed")


def install():
    # Existing unrelated objects must never be replaced, even on a retry.
    statement(f"CREATE SCHEMA IF NOT EXISTS {SCHEMA} COMMENT '{MARKER}'", require_rows=False)
    owner = statement("SELECT comment FROM workspace.information_schema.schemata WHERE schema_name = :schema",
                      {"schema": SCHEMA.split(".")[1]})
    if owner != [[MARKER]]:
        raise ValueError("Public schema ownership marker missing")
    objects = definitions(SCHEMA + ".")
    expected = {"snapshots": MARKER}
    expected.update({key: MARKER + " " + digest(query) for key, query in objects.items()})
    current = statement(
        "SELECT table_name, comment, table_type, data_source_format "
        "FROM workspace.information_schema.tables WHERE table_schema = :schema",
        {"schema": SCHEMA.split(".")[1]},
    )
    existing = set()
    for name, tag, kind, storage in current:
        if name in existing:
            raise ValueError("Conflicting public object metadata. Review before publishing.")
        if (name not in expected or expected[name] != tag
                or (name == "snapshots" and (kind, storage) != ("MANAGED", "DELTA"))
                or (name != "snapshots" and kind != "VIEW")):
            raise ValueError("Unrecognized object or view revision. Review migration before publishing.")
        existing.add(name)
    existing_views = existing & objects.keys()
    if existing_views:
        rows = statement(
            "SELECT table_name, view_definition FROM workspace.information_schema.views "
            "WHERE table_schema = :schema",
            {"schema": SCHEMA.split(".")[1]},
        )
        if (len(rows) != len(existing_views)
                or {row[0] for row in rows if len(row) == 2} != existing_views
                or any(len(row) != 2 or type(row[1]) is not str
                       or row[1].strip() != objects[row[0]].strip() for row in rows)):
            raise ValueError("Public view definition differs from the reviewed SQL.")
    if "snapshots" not in existing:
        statement(f"""CREATE TABLE {SCHEMA}.snapshots (
            snapshot_id STRING NOT NULL, observed_at TIMESTAMP NOT NULL, payload STRING NOT NULL,
            source_name STRING NOT NULL, source_url STRING NOT NULL, source_revision STRING NOT NULL
        ) USING DELTA COMMENT '{MARKER}'""", require_rows=False)
    for key, query in objects.items():
        if key not in existing:
            statement(f"CREATE VIEW {SCHEMA}.{key} COMMENT '{expected[key]}' AS {query}", require_rows=False)


def parameters(rows, observed, revision):
    if not re.fullmatch("[a-f0-9]{40}", revision):
        raise ValueError("Missing source commit")
    payload = pack(rows)
    daily_counts = [source._positive_integer(row.get("indexed_label_records"))
                    for row in rows if row.get("record_type") == "effective_day"]
    if daily_counts:
        source._positive_integer(sum(daily_counts))
    return dict(id=digest(payload), observed=observed, payload=payload, revision=revision,
                name=source.SOURCE_NAME, url=source.SOURCE_URL)


def publish(rows, observed, revision):
    if type(observed) is not str:
        raise ValueError("Invalid fetch timestamp")
    instant = datetime.fromisoformat(observed)
    now = datetime.now(timezone.utc)
    if (instant.isoformat() != observed or not observed.endswith("+00:00")
            or not now - timedelta(minutes=30) <= instant <= now):
        raise ValueError("Stale or invalid fetch timestamp")
    params = parameters(rows, observed, revision)
    index_date = source._date(rows[0].get("source_last_updated")).isoformat()
    before = preflight(params)
    verify(before, len(rows))
    weeks = {source._date(row["effective_date"]).isocalendar()[:2] for row in rows
             if row.get("record_type") == "effective_day"}
    if weeks and int(before[0][2]) != len(weeks):
        raise ValueError("Gold weeks differ from the validated daily coverage")
    install()
    # One serialized writer. A retry with the same content does not create another window.
    statement(f"""INSERT INTO {SCHEMA}.snapshots
        SELECT :id, CAST(:observed AS TIMESTAMP), :payload, :name, :url, :revision
        WHERE NOT EXISTS (
          SELECT 1 FROM (SELECT snapshot_id, observed_at FROM {SCHEMA}.snapshots
                         ORDER BY observed_at DESC, snapshot_id DESC LIMIT 1)
          WHERE snapshot_id = :id OR observed_at >= CAST(:observed AS TIMESTAMP)
        ) AND NOT EXISTS (
          SELECT 1 FROM {SCHEMA}.silver
          WHERE source_last_updated > CAST(:index_date AS DATE)
        )""", {**params, "index_date": index_date}, require_rows=False)
    after = statement(QUALITY.format(p=SCHEMA + "."))
    verify(after, len(rows))
    receipt = statement(f"""WITH latest AS (
        SELECT snapshot_id, payload, source_revision, observed_at, source_name, source_url
        FROM {SCHEMA}.snapshots ORDER BY observed_at DESC LIMIT 2
    )
    SELECT snapshot_id, sha2(payload, 256), source_revision, observed_at, source_name, source_url
    FROM latest WHERE observed_at = (SELECT max(observed_at) FROM latest)""")
    if (after != before or len(receipt) != 1 or len(receipt[0]) != 6
            or receipt[0][:2] != [params["id"]] * 2 or receipt[0][4:] != [params["name"], params["url"]]):
        raise ValueError("Current snapshot readback did not match the validated window")
    origin, origin_time = receipt[0][2:4]
    try:
        receipt_time = (datetime.fromisoformat(origin_time)
                        if isinstance(origin_time, str) and re.fullmatch(
                            r"[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}:[0-9]{2}"
                            r"(?:[.][0-9]{1,6})?(?:Z|[+]00:00)?", origin_time) else None)
    except ValueError:
        receipt_time = None
    if receipt_time is not None and receipt_time.utcoffset() is None:
        # The warehouse returns timestamp strings without an offset in UTC.
        receipt_time = receipt_time.replace(tzinfo=timezone.utc)
    if (type(origin) is not str or not re.fullmatch(r"[a-f0-9]{40}", origin)
            or receipt_time is None or not datetime(1970, 1, 1, tzinfo=timezone.utc) <= receipt_time <= instant
            or receipt_time.date() < source._date(index_date)
            or ("coverage_end" in rows[0] and receipt_time.date() <= source._date(rows[0]["coverage_end"]))
            or (receipt_time == instant and origin != revision)):
        raise ValueError("Current snapshot readback has invalid originating metadata")
    print(SCHEMA, "snapshot", params["id"], "origin", origin, origin_time,
          "Bronze / Silver / Gold", *after[0][:3])


def main(command):
    runner_temp = os.getenv("RUNNER_TEMP")
    if runner_temp and (not re.fullmatch(r"[a-f0-9]{40}", os.getenv("GITHUB_SHA", ""))
                        or os.getenv("GITHUB_REF") != "refs/heads/main"):
        raise ValueError("Unexpected source revision or branch")
    if command == "fetch":
        now = datetime.now(timezone.utc)
        rows = source.feed(fetch, now.date())
        payload = pack(rows)
        print(source.SOURCE_NAME, len(rows), "validated records", digest(payload))
        if os.getenv("RUNNER_TEMP"):
            path = Path(os.environ["RUNNER_TEMP"]) / "public-window.json"
            data = encode([now.isoformat(), rows, os.environ["GITHUB_SHA"]]).encode()
            with path.open("xb") as output:
                output.write(data)
            record_fetch(data)
    elif command == "publish":
        path = Path(os.environ["RUNNER_TEMP"]) / "public-window.json"
        with open_staged(path) as staged:
            data = staged.read(MAX_STAGING_BYTES + 1)
        if len(data) > MAX_STAGING_BYTES:
            raise ValueError("Public staged window is oversized")
        verify_fetch(data, "FDA_SNAPSHOT_DIGEST")
        document = parse_json(data)
        if not isinstance(document, list) or len(document) != 3:
            raise ValueError("Invalid public staged window")
        observed, rows, revision = document
        if revision != os.environ["GITHUB_SHA"] or os.environ["GITHUB_REF"] != "refs/heads/main":
            raise ValueError("Unexpected source revision or branch")
        # The artifact may have changed after the credential-free fetch.
        # The checked-out adapter contract must still hold at the publish edge.
        pack(rows)
        observed_at = datetime.fromisoformat(observed)
        source.validate_staged_rows(rows, observed_at.date())
        publish(rows, observed, revision)
    else:
        raise ValueError("Specify fetch or publish")


if __name__ == "__main__":
    try:
        main(sys.argv[1])
    except HTTPError as exc:
        sys.exit(f"HTTP {exc.code} during public refresh")
    except (OSError, KeyError, ValueError, TypeError, IndexError) as exc:
        sys.exit(f"Public refresh stopped during {sys.argv[1:2]} ({type(exc).__name__})")
