"""Verify damaged generated audit records cannot certify healthy output."""

from contextlib import closing
from unittest.mock import Mock

import pytest

from synthetic import delta_publication as delta, publication


@pytest.mark.parametrize("rows", [None, ["3"], [None], [["03"]], [["0" * 5000]]])
def test_generated_delta_ack_rejects_malformed_count_evidence(rows):
    with pytest.raises(RuntimeError, match="mutation acknowledgement"):
        delta.mutation_count(rows, {0, 3})


@pytest.mark.parametrize("status", ["failed", "published", "started"])
def test_generated_attempt_read_rejects_noncanonical_release_id(status):
    reader = delta.DeltaPublication(Mock(return_value=[[status, "wrong-release"]]))
    with pytest.raises(RuntimeError, match="manifest identity"):
        reader.attempt_result("a" * 32)


@pytest.mark.parametrize("bad", [
    {"product": 1}, {"warning": {"bad": True}}, {"trial": 1}, {"term": []},
])
def test_generated_current_row_schema_contract_fails_before_state_writes(bad):
    with closing(publication.connect(":memory:")) as db:
        sources = publication.fixture("baseline")
        sources["adr"][0].update(bad)
        with pytest.raises(ValueError, match="synthetic fields"):
            publication.publish(db, sources)
        assert db.execute("SELECT count(*) FROM observations").fetchone()[0] == 0


def test_sqlite_dashboard_rejects_nonfinite_retained_checks():
    with closing(publication.connect(":memory:")) as db:
        publication.publish(db, publication.fixture("baseline"))
        db.execute("UPDATE manifests SET checks='{\"metric\":1e999}'")
        db.commit()
        with pytest.raises(ValueError, match="Nonfinite"):
            publication.render_dashboard(db)



def test_sqlite_reader_cannot_accept_boolean_corrupted_as_numeric():
    with closing(publication.connect(":memory:")) as db:
        publication.publish(db, publication.fixture("baseline"))
        stored = publication.generation_map(publication.active_manifest(db))["adr"]
        old = publication.generation(db, stored)["gold_rows"]
        damaged = old.replace('"warning":false', '"warning":0', 1)
        assert damaged != old
        with db:
            db.execute("UPDATE generations SET gold_rows=? WHERE id=?", (damaged, stored))
        with pytest.raises(RuntimeError, match="Gold content"):
            publication.published_gold(db)
