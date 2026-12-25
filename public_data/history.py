"""Build a typed history of openFDA index counts by SPL date and product type."""

from collections.abc import Callable
from datetime import date, timedelta
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlencode

if __package__:
    from . import refresh, source
else:
    import refresh
    import source

HOST = source.HOST
COLUMNS = ("source_key", "effective_date", "product_type", "indexed_label_records", "source_last_updated")
PRIMARY_KEY = "source_key"
METADATA_COLUMNS = ("source_last_updated",)
FIRST_YEAR = 2010
TYPE_FIELD = "openfda.product_type.exact"


def coverage_dates(today):
    return date(FIRST_YEAR, 1, 1), today - timedelta(days=today.weekday() + 1)


def _counts(fetch, start: date, end: date, products: tuple[str, ...], field: str, today: date):
    types = " OR ".join(f'{TYPE_FIELD}:"{product}"' for product in products)
    query = urlencode({
        "search": f"effective_time:[{start:%Y%m%d} TO {end:%Y%m%d}] AND ({types})",
        "count": field,
        "limit": 366 if field == "effective_time" else len(products),
    })
    try:
        payload = fetch(f"{source.SOURCE_URL}?{query}")
    except HTTPError as error:
        with error:
            if error.code == 404:
                body = error.read(4097)
                refresh.check_content_length(error.headers, body)
                if len(body) <= 4096:
                    try:
                        response = refresh.parse_json(body)
                    except ValueError:
                        response = None
                    if response == {"error": {"code": "NOT_FOUND", "message": "No matches found!"}}:
                        return None, []
        raise
    updated, _, buckets = source._response(payload, today)
    return updated, buckets


def _rows(fetch: Callable[[str], object], today: date) -> list[tuple[str, date, str, int, date]]:
    coverage_start, coverage_end = coverage_dates(today)
    counts = {}
    index_updated = None
    for year in range(FIRST_YEAR, coverage_end.year + 1):
        start, end = date(year, 1, 1), min(date(year, 12, 31), coverage_end)
        updated, totals = _counts(fetch, start, end, source.PRODUCT_TYPES, TYPE_FIELD, today)
        if not totals:
            continue
        if index_updated is not None and updated != index_updated:
            raise ValueError("openFDA index updated during historical extraction")
        index_updated = updated
        expected = {}
        for bucket in totals:
            product = bucket.get("term")
            if product not in source.PRODUCT_TYPES or product in expected:
                raise ValueError("Unexpected or repeated openFDA product type")
            expected[product] = source._positive_integer(bucket.get("count"))

        for product, total in sorted(expected.items()):
            daily_updated, buckets = _counts(fetch, start, end, (product,), "effective_time", today)
            if daily_updated != index_updated:
                raise ValueError("openFDA daily counts and yearly totals have different index dates")
            dates = {}
            for bucket in buckets:
                effective_date = source._date(bucket.get("time"), compact=True)
                if not start <= effective_date <= end or effective_date in dates:
                    raise ValueError("openFDA daily count is outside its partition or repeated")
                dates[effective_date] = source._positive_integer(bucket.get("count"))
            if sum(dates.values()) != total:
                raise ValueError("openFDA daily counts do not match the independent product total")
            counts.update(((day, product), count) for day, count in dates.items())
    if not counts or index_updated is None:
        raise ValueError("openFDA historical counts are empty")
    # The history dashboard sums BIGINT counts by type. A valid set of
    # individually bounded yearly totals must also fit those aggregates.
    for product in source.PRODUCT_TYPES:
        total = sum(count for (_, kind), count in counts.items() if kind == product)
        if total:
            source._positive_integer(total)

    # Every partition was reconciled with the index, so absent day/type buckets are zero.
    days = (coverage_start + timedelta(days=offset) for offset in range((coverage_end - coverage_start).days + 1))
    return [
        (f"{day.isoformat()}:{product}", day, product, counts.get((day, product), 0), index_updated)
        for day in days
        for product in sorted(source.PRODUCT_TYPES)
    ]


def build(path: Path, today: date) -> None:
    """Query historical aggregates and write validated rows to a local Parquet file."""
    import duckdb

    rows = _rows(refresh.fetch, today)
    with duckdb.connect() as connection:
        connection.execute("""CREATE TABLE observations (
            source_key VARCHAR PRIMARY KEY,
            effective_date DATE NOT NULL,
            product_type VARCHAR NOT NULL,
            indexed_label_records BIGINT NOT NULL,
            source_last_updated DATE NOT NULL
        )""")
        connection.executemany("INSERT INTO observations VALUES (?, ?, ?, ?, ?)", rows)
        connection.execute("""COPY (
            SELECT * FROM observations ORDER BY effective_date, product_type
        ) TO ? (FORMAT PARQUET, COMPRESSION ZSTD)""", [str(path)])
