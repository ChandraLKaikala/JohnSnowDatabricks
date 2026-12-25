"""Exercise historical date partitions, reconciliation, and the Parquet contract."""

from datetime import date
from io import BytesIO
from urllib.error import HTTPError
from urllib.parse import parse_qs, urlsplit

import pytest

from public_data import history, source

TODAY = date(2026, 1, 7)
INDEX_UPDATED = date(2026, 1, 6)
RX, OTC = source.PRODUCT_TYPES


def response(*rows, updated=INDEX_UPDATED):
    return {"meta": {"last_updated": updated.isoformat()}, "results": list(rows)}


def totals(product=RX, count=7):
    return response({"term": product, "count": count})


def days(effective_time="20251231", count=7, updated=INDEX_UPDATED):
    return response({"time": effective_time, "count": count}, updated=updated)


def test_partitioned_bounded_requests_reconcile_both_drug_types(monkeypatch):
    monkeypatch.setattr(history, "FIRST_YEAR", 2025)
    results = iter([
        response({"term": RX, "count": 7}, {"term": OTC, "count": 11}),
        days(count=11),
        days(),
        totals(count=2),
        days("20260104", 2),
    ])
    requests = []

    def fetch(url):
        parts = urlsplit(url)
        assert (parts.scheme, parts.netloc, parts.path) == ("https", history.HOST, "/drug/label.json")
        requests.append(parse_qs(parts.query))
        return next(results)

    rows = history._rows(fetch, TODAY)
    assert len(rows) == 2 * (365 + 4)
    assert len({row[0] for row in rows}) == len(rows)
    assert rows[0] == (f"2025-01-01:{OTC}", date(2025, 1, 1), OTC, 0, INDEX_UPDATED)
    assert {row[1] for row in rows if row[3] == 0} >= {date(2026, 1, 4), date(2025, 1, 1)}
    assert [row for row in rows if row[3] != 0] == [
        (f"2025-12-31:{OTC}", date(2025, 12, 31), OTC, 11, INDEX_UPDATED),
        (f"2025-12-31:{RX}", date(2025, 12, 31), RX, 7, INDEX_UPDATED),
        (f"2026-01-04:{RX}", date(2026, 1, 4), RX, 2, INDEX_UPDATED),
    ]
    assert [params["count"][0] for params in requests] == [
        history.TYPE_FIELD, "effective_time", "effective_time", history.TYPE_FIELD, "effective_time",
    ]
    assert requests[0]["search"] == [
        f'effective_time:[20250101 TO 20251231] AND ({history.TYPE_FIELD}:"{RX}" OR {history.TYPE_FIELD}:"{OTC}")'
    ]
    assert requests[-1]["search"] == [
        f'effective_time:[20260101 TO 20260104] AND ({history.TYPE_FIELD}:"{RX}")'
    ]
    assert all(query["limit"] == ["366"] for query in (requests[1], requests[2], requests[4]))


@pytest.mark.parametrize(("annual", "daily", "message"), [
    (totals(count=8), days(), "independent product total"),
    (totals(), days("20260105"), "outside its partition"),
    (totals(), days(updated=date(2026, 1, 5)), "different index dates"),
    (totals(), response({"time": "20251231", "count": 1}, {"time": "20251231", "count": 6}), "or repeated"),
    (totals(), days(count=True), "positive signed 64-bit integer"),
    (totals(product="ANIMAL DRUG"), days(), "Unexpected or repeated"),
])
def test_rejects_unreconciled_partitions(monkeypatch, annual, daily, message):
    monkeypatch.setattr(history, "FIRST_YEAR", 2025)
    results = iter([annual, daily])
    with pytest.raises(ValueError, match=message):
        history._rows(lambda _: next(results), TODAY)


def test_handles_only_fda_no_matches_response_as_empty_year(monkeypatch):
    monkeypatch.setattr(history, "FIRST_YEAR", 2025)
    results = iter([None, totals(), days("20260104")])

    def fetch(url):
        result = next(results)
        if result is None:
            body = BytesIO(b'{"error":{"code":"NOT_FOUND","message":"No matches found!"}}')
            raise HTTPError(url, 404, "Not Found", {}, body)
        return result

    rows = history._rows(fetch, TODAY)
    assert len(rows) == 2 * (365 + 4)
    assert len([row for row in rows if row[3] != 0]) == 1
    assert all(row[3] == 0 for row in rows if row[1].year == 2025)

    def invalid_endpoint(url):
        body = BytesIO(b'{"error":{"code":"UNKNOWN_ENDPOINT"}}')
        raise HTTPError(url, 404, "Not Found", {}, body)

    with pytest.raises(HTTPError):
        history._rows(invalid_endpoint, TODAY)


def test_dashboard_product_total_must_fit_across_individually_valid_years(monkeypatch):
    monkeypatch.setattr(history, "FIRST_YEAR", 2025)
    limit = 2**63 - 1
    results = iter([totals(count=limit), days(count=limit), totals(count=1), days("20260104", 1)])
    with pytest.raises(ValueError, match="signed 64-bit integer"):
        history._rows(lambda _: next(results), TODAY)



@pytest.mark.parametrize("body", (
    b'{"error":{"code":"NOT_FOUND","message":"No matches found!"}}' + b' ' * 4096,
    b'{"error":{"code":"NOT_FOUND","message":"other","message":"No matches found!"}}',
    b'not JSON',
), ids=("oversized", "duplicate-key", "malformed"))
def test_only_complete_unambiguous_fda_no_matches_are_empty(monkeypatch, body):
    monkeypatch.setattr(history, "FIRST_YEAR", 2025)

    def fetch(url):
        raise HTTPError(url, 404, "Not Found", {}, BytesIO(body))

    with pytest.raises(HTTPError):
        history._rows(fetch, TODAY)

def test_typed_parquet_contract(monkeypatch, tmp_path):
    duckdb = pytest.importorskip("duckdb")
    row = (f"2025-12-31:{RX}", date(2025, 12, 31), RX, 7, INDEX_UPDATED)
    monkeypatch.setattr(history, "_rows", lambda *_: [row])
    path = tmp_path / "history.parquet"
    history.build(path, TODAY)
    with duckdb.connect() as connection:
        cursor = connection.execute("SELECT * FROM read_parquet(?)", [str(path)])
        assert tuple(column[0] for column in cursor.description) == history.COLUMNS
        assert tuple(str(column[1]) for column in cursor.description) == ("VARCHAR", "DATE", "VARCHAR", "BIGINT", "DATE")
        assert cursor.fetchall() == [row]


@pytest.mark.parametrize("lengths", [["99"], ["2", "30"], ["-1"]])
def test_incomplete_no_match_response_cannot_zero_an_entire_year(monkeypatch, lengths):
    from email.message import Message

    monkeypatch.setattr(history, "FIRST_YEAR", 2025)
    headers = Message()
    for value in lengths:
        headers["Content-Length"] = value
    results = iter([None, totals(), days("20260104")])

    def fetch(url):
        result = next(results)
        if result is None:
            body = BytesIO(b'{"error":{"code":"NOT_FOUND","message":"No matches found!"}}')
            raise HTTPError(url, 404, "Not Found", headers, body)
        return result

    with pytest.raises((HTTPError, ValueError)):
        history._rows(fetch, TODAY)
