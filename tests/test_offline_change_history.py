"""Local change evidence must agree with generated records at both ends."""
from contextlib import closing
import json

import pytest

from synthetic import publication as pub


@pytest.fixture
def db():
    with closing(pub.connect(":memory:")) as connection:
        pub.publish(connection, pub.fixture("all-source-baseline"))
        yield connection


@pytest.mark.parametrize("old,new", [(True, 1), (1, 1.0), ({"codes": [False]}, {"codes": [0]})])
def test_json_type_edits_are_field_revisions(old, new):
    row = pub.fixture("baseline")["chemical"][0]
    details = pub.record_change_details("chemical", [dict(row, extra=old)], [dict(row, extra=new)])
    assert [d["kind"] for d in details] == ["row_added", "row_removed", "field_changed"]
    assert details[-1]["field"] == "extra"
    assert pub.encode(details[-1]["before"]) != pub.encode(details[-1]["after"])


@pytest.mark.parametrize("source,field,blank", [
    ("chemical", "disease", "  "), ("chemical", "chemical", "\t"), ("narrative", "annotation_id", "\u2003"),
])
def test_whitespace_keys_never_join_unidentified_records(source, field, blank):
    known = pub.fixture("all-source-baseline")[source][0]
    unknown = dict(known, **{field: blank})
    before = [known, unknown]
    after = [dict(row, ambiguous=True) for row in before]
    changes = pub.record_changes(source, before, after)
    assert changes["before_rows_without_identity"] == changes["after_rows_without_identity"] == 1
    assert len(changes["revised_groups"]) == 1
    details = pub.record_change_details(source, before, after)
    assert [d["kind"] for d in details if d["identity"] is None] == ["row_added", "row_removed"]
    assert [d["identity"][field] for d in details if d["kind"] == "field_changed"] == [known[field]]


@pytest.mark.parametrize("field,replacement", [
    ("current_reference_rows", 99999), ("added_associations", []), ("removed_reference_rows", False),
    ("frequency_distribution_after", []), ("source_changes", {}), ("source_change_details", {}),
])
def test_damaged_change_history_blocks_reads_and_repeat_publication(db, field, replacement):
    active = pub.active_manifest(db)
    changes = json.loads(active["changes"])
    assert pub.encode(changes[field]) != pub.encode(replacement)
    changes[field] = replacement
    with db:
        db.execute("UPDATE manifests SET changes=?", (pub.encode(changes),))
    with pytest.raises(RuntimeError, match="change evidence"):
        pub.published_gold(db)
    with pytest.raises(RuntimeError, match="change evidence"):
        pub.render_dashboard(db)
    with pytest.raises(ValueError, match="Previous synthetic publication"):
        pub.publish(db, pub.fixture("all-source-baseline"))
    assert pub.active_manifest(db)["id"] == active["id"]


def test_previous_release_is_compared_even_when_timestamps_tie(db):
    original = pub.active_manifest(db)
    pub.publish(db, pub.fixture("all-source-change"))
    changed = pub.active_manifest(db)
    pub.publish(db, pub.fixture("baseline"))
    with db:
        db.execute("UPDATE manifests SET published_at='2025-01-01 00:00:00'")
    assert pub.published_gold(db, original)
    assert pub.published_gold(db, changed)
    assert pub.published_gold(db)
    edits = json.loads(changed["changes"])
    edits["source_change_details"]["chemical"] = []
    edits["label_or_terminology_changes"] = []
    with pytest.raises(RuntimeError, match="change evidence"):
        pub.published_gold(db, dict(changed, changes=pub.encode(edits)))


def test_deleted_baseline_cannot_be_reinterpreted_as_initial_activation(db):
    original = pub.active_manifest(db)
    pub.publish(db, pub.fixture("all-source-baseline"), dict(pub.VERSIONS, adr="2"))
    with db:
        db.execute("DELETE FROM manifests WHERE id=?", (original["id"],))
    with pytest.raises(RuntimeError, match="baseline"):
        pub.published_gold(db)


@pytest.mark.parametrize("action", [
    "UPDATE manifests SET changes='{}' WHERE id=NEW.manifest_id",
    "UPDATE active SET manifest_id=OLD.manifest_id WHERE slot=1",
])
def test_cutover_verifies_activated_manifest_before_commit(db, action):
    prior = pub.active_manifest(db)
    db.execute(f"CREATE TRIGGER redirect AFTER UPDATE ON active BEGIN {action}; END")
    with pytest.raises(RuntimeError, match="activation"):
        pub.publish(db, pub.fixture("label-change"))
    assert pub.active_manifest(db) == prior
    assert db.execute("SELECT count(*) FROM manifests").fetchone()[0] == 1
    assert db.execute("SELECT status FROM observations ORDER BY rowid DESC LIMIT 1").fetchone()[0] == "failed"


@pytest.mark.parametrize("action", [
    "UPDATE observations SET detail='{}' WHERE id=NEW.id",
    "UPDATE generations SET gold_rows='{}'",
])
@pytest.mark.parametrize("scenario", ["all-source-baseline", "all-source-change"])
def test_observation_side_effects_cannot_escape_validation(db, action, scenario):
    prior = pub.active_manifest(db)
    db.execute(f"""CREATE TRIGGER alter_final AFTER UPDATE ON observations
                   WHEN NEW.status IN ('published','unchanged') BEGIN {action}; END""")
    with pytest.raises(RuntimeError, match="observation|generation"):
        pub.publish(db, pub.fixture(scenario))
    assert pub.active_manifest(db) == prior
    assert pub.published_gold(db)
    assert db.execute("SELECT status FROM observations ORDER BY rowid DESC LIMIT 1").fetchone()[0] == "failed"


def test_legacy_rows_without_exact_details_are_readable_without_backfill(db):
    original = pub.active_manifest(db)
    changes = json.loads(original["changes"])
    for key in ("previous_manifest_id", "generation_digests", "source_change_details"):
        changes.pop(key, None)
    with db:
        db.execute("UPDATE manifests SET changes=?", (pub.encode(changes),))
    assert pub.published_gold(db)
    assert not pub.publish(db, pub.fixture("all-source-baseline"))["published"]
    assert pub.active_manifest(db)["changes"] == pub.encode(changes)
    assert pub.publish(db, pub.fixture("all-source-change"))["published"]
    assert pub.published_gold(db)


def test_previous_manifest_cannot_disappear_during_activation(db):
    prior = pub.active_manifest(db)
    db.execute("""CREATE TRIGGER lose_baseline AFTER UPDATE ON active
                  BEGIN DELETE FROM manifests WHERE id=OLD.manifest_id; END""")
    with pytest.raises(RuntimeError, match="baseline"):
        pub.publish(db, pub.fixture("all-source-change"))
    assert pub.active_manifest(db) == prior
    assert pub.published_gold(db)
