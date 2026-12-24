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


@pytest.mark.parametrize("status", [None, "published", "failed", "unchanged"])
def test_staged_publication_requires_one_open_observation(db, status):
    if status:
        db.execute("INSERT INTO observations(id,status,schemas,detail) VALUES(?,?,?,?)",
                   ("attempt", status, "{}", "{}"))
        db.commit()
    inputs = publication.fixture("baseline")
    with pytest.raises(RuntimeError, match="open observation"):
        publication.publish_staged(db, inputs, publication.VERSIONS, "attempt", {})
    assert db.execute("SELECT COUNT(*) FROM generations").fetchone()[0] == 0
    assert publication.active_manifest(db) is None


def test_valid_empty_generated_inputs_return_an_initial_manifest(db):
    result = publication.publish(db, {source: [] for source in publication.MARTS})
    assert result["published"] is True
    assert publication.active_manifest(db)["id"] == result["manifest"]


def test_sqlite_activation_commits_receipt_and_reader_pointer_together(db):
    baseline = publication.publish(db, publication.fixture("baseline"))
    db.execute("""CREATE TRIGGER invalidate_attempt BEFORE INSERT ON manifests
                  BEGIN UPDATE observations SET status='failed' WHERE status='staged'; END""")
    with pytest.raises(RuntimeError, match="no longer open"):
        publication.publish(db, publication.fixture("label-change"))
    assert publication.active_manifest(db)["id"] == baseline["manifest"]


def test_local_reader_rejects_nonfinite_and_duplicate_generation_payloads(db):
    publication.publish(db, publication.fixture("baseline"))
    manifest = publication.active_manifest(db)
    key = publication.generation_map(manifest)["adr"]
    row = publication.generation(db, key)
    gold = row["gold_rows"]
    for altered in ('{"executive_metrics":[],' + gold[1:], gold.replace('"reference_rows":2', '"reference_rows":NaN', 1)):
        with db:
            db.execute("UPDATE generations SET gold_rows=? WHERE id=?", (altered, key))
        with pytest.raises((RuntimeError, ValueError)):
            publication.published_gold(db)


@pytest.mark.parametrize("alias", ["same", "symlink", "hardlink"])
def test_cli_cannot_overwrite_sqlite_database_with_dashboard(tmp_path, monkeypatch, alias):
    import os
    import sys

    database = tmp_path / "generated.db"
    with closing(publication.connect(database)) as conn:
        publication.publish(conn, publication.fixture("baseline"))
    initial = database.read_bytes()
    output = tmp_path / "dashboard.html"
    if alias == "same":
        output = database
    elif alias == "symlink":
        output.symlink_to(database)
    else:
        os.link(database, output)
    monkeypatch.setattr(sys, "argv", ["publication", "--database", str(database), "--scenario", "label-change",
                                      "--dashboard", str(output)])
    with pytest.raises(SystemExit):
        publication.main()
    assert database.read_bytes() == initial


def test_html_report_does_not_replace_existing_output_if_render_fails(tmp_path, monkeypatch):
    import sys
    from unittest.mock import Mock

    database = tmp_path / "generated.db"
    output = tmp_path / "dashboard.html"
    output.write_text("prior dashboard")
    monkeypatch.setattr(sys, "argv", ["publication", "--database", str(database), "--scenario", "baseline",
                                      "--dashboard", str(output)])
    monkeypatch.setattr(publication, "render_dashboard", Mock(side_effect=ValueError("cannot render")))
    with pytest.raises(ValueError, match="cannot render"):
        publication.main()
    assert output.read_text() == "prior dashboard"
