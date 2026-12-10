"""Generated-only tests for version cutover, recovery and change intelligence."""

from contextlib import closing
import json
from pathlib import Path
import re

import pytest

from synthetic import delta_publication, publication


@pytest.fixture
def db(tmp_path):
    with closing(publication.connect(tmp_path / "synthetic.sqlite")) as connection:
        yield connection


def test_selective_recomputation_and_transform_version(db):
    baseline = publication.publish(db, publication.fixture("baseline"))
    assert set(baseline["recomputed"]) == set(publication.MARTS)
    assert len(publication.published_gold(db)) == 7
    assert publication.publish(db, publication.fixture("baseline")) == {
        "manifest": baseline["manifest"], "recomputed": [], "published": False
    }
    old_ids = json.loads(publication.active_manifest(db)["generations"])
    version_only = publication.publish(db, publication.fixture("baseline"),
                                       {**publication.VERSIONS, "narrative": "2"})
    assert version_only["recomputed"] == ["narrative"]
    new_ids = json.loads(publication.active_manifest(db)["generations"])
    assert old_ids["adr"] == new_ids["adr"]
    assert old_ids["chemical"] == new_ids["chemical"]
    assert old_ids["narrative"] != new_ids["narrative"]


def test_partial_write_preserves_last_good_and_retries_unchanged_input(db, monkeypatch):
    base = publication.publish(db, publication.fixture("baseline"))
    original = publication.published_gold(db)
    source = publication.fixture("label-change")
    validation = publication.validate

    def interrupt(source_name, rows, candidate):
        if source_name == "adr":
            cells = dict(candidate)
            gold = json.loads(cells["gold_rows"])
            gold["frequency_mix"] = []
            cells["gold_rows"] = publication.encode(gold)
            return validation(source_name, rows, cells)
        return validation(source_name, rows, candidate)

    monkeypatch.setattr(publication, "validate", interrupt)
    with pytest.raises(ValueError, match="Gold content reconciliation failed"):
        publication.publish(db, source)
    assert publication.active_manifest(db)["id"] == base["manifest"]
    assert publication.published_gold(db) == original
    assert db.execute("SELECT count(*) FROM generations").fetchone()[0] == 4
    assert db.execute("SELECT status FROM observations ORDER BY rowid DESC LIMIT 1").fetchone()[0] == "failed"

    monkeypatch.setattr(publication, "validate", validation)
    recovered = publication.publish(db, source)
    assert recovered["recomputed"] == ["adr"]
    assert recovered["manifest"] != base["manifest"]
    assert publication.published_gold(db)["frequency_mix"] != original["frequency_mix"]
    assert "Publication quality history" in publication.render_dashboard(db)


def test_label_changes_schema_drift_and_snapshot_reconciliation(db):
    initial = publication.fixture("baseline")
    publication.publish(db, initial)
    changed = publication.fixture("label-change")
    changed["chemical"][0]["example_field"] = 12
    changed["adr"].append(changed["adr"][0].copy())
    publication.publish(db, changed)
    manifest = publication.active_manifest(db)
    changes = json.loads(manifest["changes"])
    assert changes["added_associations"] == [["Example B", "Compound B", "Reaction C"]]
    assert changes["removed_associations"] == [["Example B", "Compound B", "Reaction B"]]
    first = changes["label_or_terminology_changes"][0]
    assert first["association"] == ["Example A", "Compound A", "Reaction A"]
    assert {"term", "frequency"} <= set(first["fields"])
    assert first["values"]["term"] == {
        "before": [["Preferred A", 1]], "after": [["Preferred A, revised", 2]]
    }

    assert changes["schema_drift"]["chemical"]["added"] == ["example_field"]
    assert changes["current_reference_rows"] == 3
    assert (changes["baseline_reference_rows"] + changes["added_reference_rows"]
            - changes["removed_reference_rows"] == changes["current_reference_rows"])


def test_schema_removal_fails_and_leaves_published_baseline(db):
    baseline = publication.publish(db, publication.fixture("baseline"))
    missing = publication.fixture("baseline")
    for row in missing["adr"]:
        del row["reaction"]
    with pytest.raises(KeyError, match="reaction"):
        publication.publish(db, missing)
    assert publication.active_manifest(db)["id"] == baseline["manifest"]
    observed = db.execute("SELECT status,detail FROM observations ORDER BY rowid DESC LIMIT 1").fetchone()
    assert observed["status"] == "failed"
    assert json.loads(observed["detail"])["schema_drift"]["adr"]["removed"] == ["reaction"]


def test_reader_observes_previous_manifest_during_staging(db, tmp_path, monkeypatch):
    baseline = publication.publish(db, publication.fixture("baseline"))
    original = publication.published_gold(db)
    validation = publication.validate

    def inspect_while_staged(source, rows, candidate):
        with closing(publication.connect(tmp_path / "synthetic.sqlite")) as reader:
            assert publication.active_manifest(reader)["id"] == baseline["manifest"]
            assert publication.published_gold(reader) == original
        return validation(source, rows, candidate)

    monkeypatch.setattr(publication, "validate", inspect_while_staged)
    published = publication.publish(db, publication.fixture("chemical-change"))
    assert published["recomputed"] == ["chemical"]
    assert publication.active_manifest(db)["id"] == published["manifest"]
    assert len(publication.published_gold(db)["chemical_evidence_summary"]) == 2



def test_native_publication_rejects_external_scenarios():
    executed = []
    publisher = delta_publication.DeltaPublication(executed.append)
    with pytest.raises(ValueError, match="built-in synthetic"):
        publisher.publish("workspace.provider_table")
    assert executed == []


def test_native_dashboard_reads_only_synthetic_publication_state():
    definition = Path(delta_publication.__file__).with_name("change_intelligence.lvdash.json")
    datasets = json.loads(definition.read_text(encoding="utf-8"))["datasets"]
    for dataset in datasets:
        assert (dataset["catalog"], dataset["schema"]) == ("workspace", "drugsafety360_synthetic")
        query = " ".join(dataset["queryLines"])
        assert set(re.findall(r"\bworkspace\.[a-z0-9_.]+", query)) == {delta_publication.STATE}
    active = " ".join(datasets[0]["queryLines"])
    assert "manifest.id = active.manifest_id" in active
