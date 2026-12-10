"""Local synthetic publisher input and generation identity guards."""
from contextlib import closing
import json

import pytest

from synthetic import publication


@pytest.fixture
def db():
    with closing(publication.connect(":memory:")) as conn:
        yield conn


def assert_no_attempt(db):
    assert db.execute("SELECT COUNT(*) FROM observations").fetchone()[0] == 0
    assert publication.active_manifest(db) is None


def test_requires_exact_source_map_before_observation(db):
    source = publication.fixture("baseline")
    for invalid in (None, [], {"adr": source["adr"]}, {**source, "extra": []}):
        with pytest.raises(ValueError, match="three source"):
            publication.publish(db, invalid)
    assert_no_attempt(db)


def test_version_values_must_be_nonempty_strings(db):
    for version in (None, 2, "", "  "):
        with pytest.raises(ValueError, match="version strings"):
            publication.publish(db, publication.fixture("baseline"),
                                {**publication.VERSIONS, "adr": version})
    assert_no_attempt(db)


def test_source_rows_must_be_reusable_materialized_sequences(db):
    source = publication.fixture("baseline")
    for rows in (iter(source["adr"]), "rows", {}, None):
        with pytest.raises(ValueError, match="materialized"):
            publication.publish(db, {**source, "adr": rows})
    assert_no_attempt(db)


def test_each_row_must_be_an_object(db):
    source = publication.fixture("baseline")
    for row in (None, 1, ["product"]):
        with pytest.raises(ValueError, match="row objects"):
            publication.publish(db, {**source, "adr": [row]})
    assert_no_attempt(db)


def test_field_names_must_be_nonempty_strings(db):
    source = publication.fixture("baseline")
    for name in (None, 1, "", " "):
        row = {**source["adr"][0], name: "test"}
        with pytest.raises(ValueError, match="field name"):
            publication.publish(db, {**source, "adr": [row]})
    assert_no_attempt(db)


def test_writer_rejects_cross_source_baseline_even_on_changed_input(db):
    baseline = publication.publish(db, publication.fixture("baseline"))
    ids = json.loads(publication.active_manifest(db)["generations"])
    ids["adr"], ids["chemical"] = ids["chemical"], ids["adr"]
    with db:
        db.execute("UPDATE manifests SET generations=? WHERE id=?",
                   (json.dumps(ids), baseline["manifest"]))
    with pytest.raises(ValueError, match="Previous synthetic publication is inconsistent") as error:
        publication.publish(db, publication.fixture("label-change"))
    assert isinstance(error.value.__cause__, RuntimeError)
    assert "mismatched synthetic generation" in str(error.value.__cause__)
    assert publication.active_manifest(db)["id"] == baseline["manifest"]


def test_duplicate_generation_map_keys_rejected_by_reader_and_writer(db):
    baseline = publication.publish(db, publication.fixture("baseline"))
    manifest = publication.active_manifest(db)
    raw = manifest["generations"]
    duplicate = '{"adr":"wrong",' + raw[1:]
    with db:
        db.execute("UPDATE manifests SET generations=? WHERE id=?",
                   (duplicate, baseline["manifest"]))
    with pytest.raises(RuntimeError, match="Invalid synthetic generation map"):
        publication.published_gold(db)
    with pytest.raises(ValueError, match="Previous synthetic publication is inconsistent") as error:
        publication.publish(db, publication.fixture("baseline"))
    assert isinstance(error.value.__cause__, RuntimeError)
    assert "Invalid synthetic generation map" in str(error.value.__cause__)
    assert publication.active_manifest(db)["id"] == baseline["manifest"]
