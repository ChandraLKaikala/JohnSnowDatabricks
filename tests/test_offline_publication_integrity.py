"""Exercise offline SQLite reads and CLI behavior with local generated records."""
from contextlib import closing
from decimal import Decimal
import json
import os
import sys

import pytest

from synthetic import publication as pub


@pytest.fixture
def db():
    with closing(pub.connect(":memory:")) as connection:
        pub.publish(connection, pub.fixture("baseline"))
        yield connection


def test_empty_to_populated_schema_change_is_not_lost():
    with closing(pub.connect(":memory:")) as connection:
        inputs = pub.fixture("baseline")
        pub.publish(connection, dict(inputs, adr=[]))
        pub.publish(connection, inputs)
        drift = json.loads(pub.active_manifest(connection)["changes"])["schema_drift"]
        assert drift["adr"]["added"] == sorted(inputs["adr"][0])


@pytest.mark.parametrize("types", ["str", [], [3], ["str", "str"]])
def test_bad_retained_schema_cannot_create_false_drift(db, types):
    schemas = json.loads(db.execute("SELECT schemas FROM observations").fetchone()[0])
    schemas["adr"]["product"] = types
    with db:
        db.execute("UPDATE observations SET schemas=?", (pub.encode(schemas),))
    with pytest.raises(RuntimeError, match="schema lineage"):
        pub.publish(db, pub.fixture("baseline"))
    assert db.execute("SELECT count(*) FROM observations").fetchone()[0] == 1


@pytest.mark.parametrize("kind", ["transform", "checks", "quarantine", "silver_type", "fingerprint"])
def test_local_gold_reader_rejects_damaged_provenance(db, kind):
    manifest = pub.active_manifest(db)
    key = pub.generation_map(manifest)["adr"]
    with db:
        if kind == "transform":
            db.execute("UPDATE generations SET transform_version='2' WHERE id=?", (key,))
        elif kind == "fingerprint":
            db.execute("UPDATE generations SET fingerprint='truncated' WHERE id=?", (key,))
        elif kind == "checks":
            checks = json.loads(manifest["checks"])
            checks["chemical"]["source_rows"] = True
            db.execute("UPDATE manifests SET checks=?", (pub.encode(checks),))
        else:
            silver = json.loads(pub.generation(db, key)["silver_rows"])
            if kind == "quarantine":
                silver["quarantine"].append(silver["current"][0])
            else:
                silver["current"][0]["warning"] = 0
            db.execute("UPDATE generations SET silver_rows=?,gold_rows=? WHERE id=?",
                       (pub.encode(silver), pub.encode(pub.build_marts("adr", silver)), key))
    with pytest.raises((ValueError, RuntimeError)):
        pub.published_gold(db)
    with pytest.raises(ValueError, match="Previous synthetic publication"):
        pub.publish(db, pub.fixture("label-change"))
    assert pub.active_manifest(db)["id"] == manifest["id"]


@pytest.mark.parametrize("scenario,source", [
    ("baseline", "adr"), ("label-change", "adr"), ("label-change", "chemical")
])
def test_generation_changes_during_validation_abort_cutover(db, monkeypatch, scenario, source):
    prior = pub.active_manifest(db)["id"]
    real = pub.validate

    def concurrent_write(name, rows, candidate):
        result = real(name, rows, candidate)
        if name == source:
            with db:
                db.execute("UPDATE generations SET gold_rows='{}' WHERE id=?", (candidate["id"],))
        return result

    monkeypatch.setattr(pub, "validate", concurrent_write)
    with pytest.raises(RuntimeError, match="generation changed"):
        pub.publish(db, pub.fixture(scenario))
    assert pub.active_manifest(db)["id"] == prior
    assert db.execute("SELECT status FROM observations ORDER BY rowid DESC LIMIT 1").fetchone()[0] == "failed"


def test_staged_observation_must_belong_to_the_proposed_schema(db):
    with db:
        db.execute("INSERT INTO observations VALUES('other',CURRENT_TIMESTAMP,'staged','{}','{}')")
    with pytest.raises(RuntimeError, match="observation"):
        pub.publish_staged(db, pub.fixture("label-change"), pub.VERSIONS, "other", {})
    assert db.execute("SELECT count(*) FROM generations").fetchone()[0] == 3


@pytest.mark.parametrize("field", ["schemas", "detail"])
def test_altered_observation_cannot_be_marked_successful(db, field):
    prior = pub.active_manifest(db)["id"]
    db.execute(f"""CREATE TRIGGER alter_observation BEFORE INSERT ON manifests
                   BEGIN UPDATE observations SET {field}='{{}}' WHERE status='staged'; END""")
    with pytest.raises(RuntimeError, match="observation"):
        pub.publish(db, pub.fixture("label-change"))
    assert pub.active_manifest(db)["id"] == prior


@pytest.mark.parametrize("suffix", ["-wal", "-shm", "-journal", ".other.db", ".folder", ".fifo"])
def test_unsafe_cli_report_destinations_are_rejected_before_publication(tmp_path, monkeypatch, suffix):
    database = tmp_path / "source.db"
    dashboard = tmp_path / ("source.db" + suffix)
    if suffix == ".other.db":
        with closing(pub.connect(dashboard)) as other:
            pub.publish(other, pub.fixture("baseline"))
    elif suffix == ".folder":
        dashboard.mkdir()
    elif suffix == ".fifo":
        os.mkfifo(dashboard)
    monkeypatch.setattr(sys, "argv", ["publication", "--database", str(database), "--scenario", "baseline",
                                      "--dashboard", str(dashboard)])
    with pytest.raises(SystemExit):
        pub.main()
    assert not database.exists()


def test_missing_dashboard_parent_does_not_commit_a_new_release(tmp_path, monkeypatch):
    database = tmp_path / "source.db"
    monkeypatch.setattr(sys, "argv", ["publication", "--database", str(database), "--scenario", "baseline",
                                      "--dashboard", str(tmp_path / "missing" / "report.html")])
    with pytest.raises(SystemExit):
        pub.main()
    assert not database.exists()


def test_nonfinite_decimal_is_not_a_valid_synthetic_scalar():
    with pytest.raises(ValueError):
        pub.fingerprint([{"dose": Decimal("NaN")}])


def test_casefold_equivalent_labels_have_one_selected_filter_option(db):
    rows = pub.fixture("baseline")
    rows["adr"][0]["product"] = "Straße"
    rows["adr"][1]["product"] = "STRASSE"
    pub.publish(db, rows)
    html = pub.render_dashboard(db, product="strasse")
    assert html.count(" selected>") == 1
    assert "2 matching changes" in html


def test_individually_consistent_but_substituted_generation_is_not_the_recorded_one(db):
    manifest = pub.active_manifest(db)
    key = pub.generation_map(manifest)["adr"]
    other = pub.fixture("label-change")["adr"]
    silver = pub.normalize("adr", other)
    with db:
        db.execute("UPDATE generations SET fingerprint=?,silver_rows=?,gold_rows=? WHERE id=?",
                   (pub.fingerprint(other), pub.encode(silver), pub.encode(pub.build_marts("adr", silver)), key))
    with pytest.raises(RuntimeError, match="generation digest"):
        pub.published_gold(db)


def test_changed_metadata_on_stage_cannot_certify_success(db):
    prior = pub.active_manifest(db)["id"]
    db.execute("""CREATE TRIGGER change_version AFTER INSERT ON generations
                  BEGIN UPDATE generations SET transform_version='unexpected' WHERE id=NEW.id; END""")
    with pytest.raises(RuntimeError, match="staged generation"):
        pub.publish(db, pub.fixture("label-change"))
    assert pub.active_manifest(db)["id"] == prior


def test_local_legacy_manifest_without_digests_remains_readable(db):
    manifest = pub.active_manifest(db)
    changes = json.loads(manifest["changes"])
    changes.pop("generation_digests", None)
    with db:
        db.execute("UPDATE manifests SET changes=?", (pub.encode(changes),))
    assert len(pub.published_gold(db)) == 7
