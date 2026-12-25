"""Fetch bounded openFDA human drug label metadata and index counts."""

from collections import Counter
from collections.abc import Callable
from datetime import date, timedelta
from urllib.parse import urlencode
from uuid import UUID

HOST = "api.fda.gov"
SOURCE_URL = f"https://{HOST}/drug/label.json"
SOURCE_NAME = "U.S. FDA openFDA Drug Labeling"
WEEKS = 12
SAMPLE_LIMIT = 5
PRODUCT_TYPES = ("HUMAN PRESCRIPTION DRUG", "HUMAN OTC DRUG")
COMMON_FIELDS = frozenset({"coverage_start", "coverage_end", "source_last_updated",
                           "record_type", "record_key", "effective_date"})
LABEL_FIELDS = frozenset({"label_id", "label_set_id", "label_version",
                          "boxed_warning_present", "adverse_reactions_present"})


def _date(value: object, *, compact: bool = False) -> date:
    if not isinstance(value, str):
        raise ValueError("openFDA date must be a string")
    parsed = date.fromisoformat(value)
    canonical = parsed.isoformat()
    if compact:
        canonical = canonical.replace("-", "")
    if value != canonical:
        raise ValueError("openFDA date has an unexpected format")
    return parsed


def _positive_integer(value: object) -> int:
    if type(value) is not int or not 0 < value <= 2**63 - 1:
        raise ValueError("openFDA count or version is not a positive signed 64-bit integer")
    return value


def _uuid(value: object) -> str:
    if not isinstance(value, str) or len(value) != 36:
        raise ValueError("openFDA label identifier is not a UUID")
    parsed = str(UUID(value))
    if parsed != value.lower():
        raise ValueError("openFDA label identifier is not a canonical UUID")
    return parsed


def _response(payload: object, today: date) -> tuple[date, dict, list]:
    if not isinstance(payload, dict):
        raise ValueError("openFDA response is not an object")
    if payload.get("error") is not None:
        raise ValueError("openFDA returned an error alongside its response")
    meta = payload.get("meta")
    results = payload.get("results")
    if not isinstance(meta, dict) or not isinstance(results, list) or not results:
        raise ValueError("openFDA response is missing metadata or results")
    updated = _date(meta.get("last_updated"))
    if updated > today:
        raise ValueError("openFDA source update date is in the future")
    if not all(isinstance(record, dict) for record in results):
        raise ValueError("openFDA results must contain objects")
    return updated, meta, results


def _section_present(record: dict, field: str) -> bool:
    values = record.get(field, [])
    if not isinstance(values, list) or not all(isinstance(value, str) for value in values):
        raise ValueError("openFDA label section has an unexpected structure")
    return any(value.strip() for value in values)


def coverage_dates(today):
    first_day_this_week = today - timedelta(days=today.weekday())
    return first_day_this_week - timedelta(weeks=WEEKS), first_day_this_week - timedelta(days=1)


def validate_staged_rows(rows, today):
    """Revalidate the typed, bounded window after reading it back from runner scratch."""
    start, end = coverage_dates(today)
    keys, daily, updates = set(), {}, set()
    samples = Counter()
    for row in rows:
        kind = row.get("record_type")
        fields = COMMON_FIELDS | ({"indexed_label_records"} if kind == "effective_day" else LABEL_FIELDS)
        if kind not in ("effective_day", "label_sample") or row.keys() != fields:
            raise ValueError("Invalid staged FDA record shape")
        stamp = _date(row["effective_date"])
        update = _date(row["source_last_updated"])
        if (_date(row["coverage_start"]) != start or _date(row["coverage_end"]) != end
                or not start <= stamp <= end or update > today):
            raise ValueError("Invalid staged FDA date or coverage")
        updates.add(update)
        if kind == "effective_day":
            expected_key = f"day:{stamp.isoformat()}"
            daily[stamp] = _positive_integer(row["indexed_label_records"])
        else:
            label_id = _uuid(row["label_id"])
            if row["label_id"] != label_id or row["label_set_id"] != _uuid(row["label_set_id"]):
                raise ValueError("Noncanonical staged FDA label identifiers")
            expected_key = f"label:{label_id}"
            _positive_integer(row["label_version"])
            if any(type(row[name]) is not bool for name in ("boxed_warning_present", "adverse_reactions_present")):
                raise ValueError("Invalid staged FDA label flags")
            samples[stamp] += 1
        if row["record_key"] != expected_key or expected_key in keys:
            raise ValueError("Invalid or duplicate staged FDA business key")
        keys.add(expected_key)
    if len(updates) != 1 or not daily:
        raise ValueError("Missing daily evidence or mixed staged FDA index dates")
    remaining = min(_positive_integer(sum(daily.values())), SAMPLE_LIMIT)
    expected_samples = Counter()
    for stamp, count in sorted(daily.items(), reverse=True):
        expected_samples[stamp] = min(count, remaining)
        remaining -= expected_samples[stamp]
        if remaining == 0:
            break
    if samples != expected_samples:
        raise ValueError("Staged FDA sample coverage does not match daily counts")


def feed(fetch: Callable[[str], object], today: date) -> list[dict]:
    """Return validated daily counts and up to five recent label metadata examples."""
    coverage_start, coverage_end = coverage_dates(today)
    exact_product_filter = " OR ".join(
        f'openfda.product_type.exact:"{product_type}"' for product_type in PRODUCT_TYPES
    )
    search = f"effective_time:[{coverage_start:%Y%m%d} TO {coverage_end:%Y%m%d}] AND ({exact_product_filter})"
    count_url = f"{SOURCE_URL}?{urlencode({'search': search, 'count': 'effective_time', 'limit': WEEKS * 7})}"
    source_updated, _, buckets = _response(fetch(count_url), today)
    coverage = {
        "coverage_start": coverage_start.isoformat(),
        "coverage_end": coverage_end.isoformat(),
        "source_last_updated": source_updated.isoformat(),
    }
    counts = {}
    for bucket in buckets:
        effective_day = _date(bucket.get("time"), compact=True)
        if not coverage_start <= effective_day <= coverage_end or effective_day in counts:
            raise ValueError("openFDA count bucket is outside the requested window or repeated")
        counts[effective_day] = _positive_integer(bucket.get("count"))

    sample_params = {"search": search, "sort": "effective_time:desc", "limit": SAMPLE_LIMIT, "skip": 0}
    sample_url = f"{SOURCE_URL}?{urlencode(sample_params)}"
    sample_updated, sample_meta, labels = _response(fetch(sample_url), today)
    sample_results = sample_meta.get("results")
    if not isinstance(sample_results, dict) or sample_updated != source_updated:
        raise ValueError("openFDA index changed between the counts and label queries")
    if any(type(sample_results.get(key)) is not int or sample_results[key] != sample_params[key]
           for key in ("limit", "skip")):
        raise ValueError("openFDA sample pagination does not match the requested first page")
    total = _positive_integer(sample_results.get("total"))
    if sum(counts.values()) != total or len(labels) != min(total, SAMPLE_LIMIT):
        raise ValueError("openFDA counts and label sample have inconsistent coverage")

    rows = [
        {
            **coverage,
            "record_type": "effective_day",
            "record_key": f"day:{effective_day.isoformat()}",
            "effective_date": effective_day.isoformat(),
            "indexed_label_records": counts[effective_day],
        }
        for effective_day in sorted(counts)
    ]
    remaining = len(labels)
    expected_sample_counts = {}
    for day, count in sorted(counts.items(), reverse=True):
        expected_sample_counts[day] = min(count, remaining)
        remaining -= expected_sample_counts[day]
        if remaining == 0:
            break

    seen_ids = set()
    sample_counts = Counter()
    latest_day = max(counts)
    for label in labels:
        effective_day = _date(label.get("effective_time"), compact=True)
        label_id = _uuid(label.get("id"))
        version = label.get("version")
        if (isinstance(version, str) and 1 <= len(version) <= 19 and version[0] != "0"
                and version.isascii() and version.isdecimal()):
            version = int(version)
        if effective_day not in counts or effective_day > latest_day or label_id in seen_ids:
            raise ValueError("openFDA sample label is out of order, outside coverage, or repeated")
        openfda = label.get("openfda")
        products = openfda.get("product_type") if isinstance(openfda, dict) else None
        if not isinstance(products, list) or not products or any(product not in PRODUCT_TYPES for product in products):
            raise ValueError("openFDA sample label has an unexpected product type")
        latest_day = effective_day
        seen_ids.add(label_id)
        sample_counts[effective_day] += 1
        rows.append(
            {
                **coverage,
                "record_type": "label_sample",
                "record_key": f"label:{label_id}",
                "effective_date": effective_day.isoformat(),
                "label_id": label_id,
                "label_set_id": _uuid(label.get("set_id")),
                "label_version": _positive_integer(version),
                "boxed_warning_present": _section_present(label, "boxed_warning"),
                "adverse_reactions_present": _section_present(label, "adverse_reactions"),
            }
        )
    if sample_counts != expected_sample_counts:
        raise ValueError("openFDA sample date counts do not reconcile with the latest daily totals")
    return rows


SILVER_SQL = """
SELECT
    get_json_object(record_json, '$.record_type') AS record_type,
    get_json_object(record_json, '$.record_key') AS record_key,
    try_cast(get_json_object(record_json, '$.effective_date') AS DATE) AS effective_date,
    try_cast(get_json_object(record_json, '$.indexed_label_records') AS BIGINT) AS indexed_label_records,
    get_json_object(record_json, '$.label_id') AS label_id,
    get_json_object(record_json, '$.label_set_id') AS label_set_id,
    try_cast(get_json_object(record_json, '$.label_version') AS BIGINT) AS label_version,
    try_cast(get_json_object(record_json, '$.boxed_warning_present') AS BOOLEAN) AS boxed_warning_present,
    try_cast(get_json_object(record_json, '$.adverse_reactions_present') AS BOOLEAN) AS adverse_reactions_present,
    try_cast(get_json_object(record_json, '$.coverage_start') AS DATE) AS coverage_start,
    try_cast(get_json_object(record_json, '$.coverage_end') AS DATE) AS coverage_end,
    try_cast(get_json_object(record_json, '$.source_last_updated') AS DATE) AS source_last_updated,
    observed_at,
    snapshot_id,
    source_name,
    source_url
FROM {bronze}
"""


GOLD_SQL = """
WITH daily_counts AS (
    SELECT *,
        cast(date_trunc('WEEK', effective_date) AS DATE) AS week_start
    FROM {silver}
    WHERE record_type = 'effective_day'
)
SELECT
    week_start,
    date_add(week_start, 6) AS week_end,
    sum(indexed_label_records) AS indexed_label_records,
    count(*) AS effective_days,
    coverage_start,
    coverage_end,
    source_last_updated,
    observed_at
FROM daily_counts
GROUP BY week_start, coverage_start, coverage_end, source_last_updated, observed_at
"""
