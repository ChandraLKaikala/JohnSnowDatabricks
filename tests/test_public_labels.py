"""Validate the openFDA adapter without a network connection."""

import json
from datetime import date
from urllib.parse import parse_qs, urlsplit

import pytest

from public_data import source


TODAY = date(2026, 12, 14)
UPDATED = "2026-12-13"
LABEL_ID = "aaaaaaaa-1234-4321-9abc-aaaaaaaaaaaa"
SET_ID = "bbbbbbbb-9876-6789-abcd-bbbbbbbbbbbb"


@pytest.fixture
def responses():
    counts = {
        "meta": {"last_updated": UPDATED},
        "results": [{"time": "20261213", "count": 1}, {"time": "20260921", "count": 1}],
    }
    sample = {
        "meta": {"last_updated": UPDATED, "results": {"total": 2}},
        "results": [
            {
                "effective_time": "20261213",
                "id": LABEL_ID.upper(),
                "set_id": SET_ID,
                "version": "12",
                "boxed_warning": ["test label text"],
                "adverse_reactions": [" ", ""],
                "description": ["test description"],
                "openfda": {"brand_name": ["test brand"]},
            },
            {
                "effective_time": "20260921",
                "id": SET_ID,
                "set_id": LABEL_ID,
                "version": 2,
            },
        ],
    }
    return counts, sample


def read_responses(responses):
    payloads = iter(responses)
    return source.feed(lambda _: next(payloads), TODAY)


def test_bounded_human_product_queries_and_primitive_rows(responses):
    payloads = iter(responses)
    requests = []

    def fetch(url):
        parts = urlsplit(url)
        assert (parts.scheme, parts.netloc, parts.path) == ("https", source.HOST, "/drug/label.json")
        requests.append(parse_qs(parts.query))
        return next(payloads)

    rows = source.feed(fetch, TODAY)
    assert len(requests) == 2
    aggregate, sample = requests
    assert aggregate["search"] == sample["search"] == [
        'effective_time:[20260921 TO 20261213] AND (openfda.product_type.exact:"HUMAN PRESCRIPTION DRUG" '
        'OR openfda.product_type.exact:"HUMAN OTC DRUG")'
    ]
    assert aggregate["count"] == ["effective_time"]
    assert sample["sort"] == ["effective_time:desc"]
    assert sample["limit"] == ["5"]
    assert [row["record_key"] for row in rows] == [
        "day:2026-09-21",
        "day:2026-12-13",
        f"label:{LABEL_ID}",
        f"label:{SET_ID}",
    ]
    assert rows[0]["indexed_label_records"] == 1
    assert rows[2] == {
        "coverage_start": "2026-09-21",
        "coverage_end": "2026-12-13",
        "source_last_updated": UPDATED,
        "record_type": "label_sample",
        "record_key": f"label:{LABEL_ID}",
        "effective_date": "2026-12-13",
        "label_id": LABEL_ID,
        "label_set_id": SET_ID,
        "label_version": 12,
        "boxed_warning_present": True,
        "adverse_reactions_present": False,
    }
    assert rows[3]["boxed_warning_present"] is False
    assert "test " not in json.dumps(rows)


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("time", "20261214", "outside the requested window"),
        ("time", "20260920", "outside the requested window"),
        ("time", "20260921", "or repeated"),
        ("time", "2026-12-13", "unexpected format"),
        ("count", True, "positive signed 64-bit integer"),
        ("count", 0, "positive signed 64-bit integer"),
        ("count", 2, "inconsistent coverage"),
    ],
)
def test_rejects_inconsistent_date_counts(responses, field, value, message):
    counts, _ = responses
    counts["results"][0][field] = value
    with pytest.raises(ValueError, match=message):
        read_responses(responses)


def test_rejects_index_changes_and_future_update_dates(responses):
    _, sample = responses
    sample["meta"]["last_updated"] = "2026-12-14"
    with pytest.raises(ValueError, match="index changed"):
        read_responses(responses)
    sample["meta"]["last_updated"] = "2026-12-15"
    with pytest.raises(ValueError, match="update date is in the future"):
        read_responses(responses)


@pytest.mark.parametrize(
    ("field", "value", "message"),
    [
        ("id", SET_ID, "or repeated"),
        ("id", "invalid", "is not a UUID"),
        ("effective_time", "20261220", "outside coverage"),
        ("version", "1.2", "positive signed 64-bit integer"),
        ("boxed_warning", "test label text", "unexpected structure"),
    ],
)
def test_rejects_bad_label_metadata(responses, field, value, message):
    _, sample = responses
    sample["results"][0][field] = value
    with pytest.raises(ValueError, match=message):
        read_responses(responses)


def test_rejects_short_sample(responses):
    _, sample = responses
    sample["results"].pop()
    with pytest.raises(ValueError, match="inconsistent coverage"):
        read_responses(responses)
