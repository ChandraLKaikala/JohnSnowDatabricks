"""Run the actual activation predicates against generated local Spark views."""

from datetime import datetime
import json
from types import SimpleNamespace

import pytest
from pyspark.sql import SparkSession

from src import gold_publication
from synthetic.delta_publication import DeltaPublication, STATE


def test_activation_rechecks_the_whole_active_set():
    spark = (SparkSession.builder.master("local[1]").appName("Publication fencing")
             .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    previous, attempt, release = "a" * 32, "b" * 32, "c" * 32
    schema = ("kind string, id string, release_id string, sequence long, manifest_id string,"
              " payload string, poll_id string, generations string, published_at timestamp")
    prior_map = dict.fromkeys(gold_publication.MART_NAMES, previous)
    prior_evidence = ("poll-a", json.dumps(prior_map), datetime(2026, 1, 1))
    receipt = ("release", previous, previous, 1, None, None, *prior_evidence)
    pointer = ("active", "slot", previous, 1, previous, None)
    stray = ("active", "other", previous, 1, previous, None)
    started = ("attempt", attempt, None, None, previous, '{"status":"started"}')

    manifest = ("manifest", previous, None, None, previous, '{"scenario":"baseline"}')
    published = ("attempt", "d" * 32, None, None, previous, '{"status":"published","scenario":"baseline"}')

    def set_control(*rows):
        expanded = [(*row, *prior_evidence) if len(row) == 6 else row for row in rows]
        expanded = [(*row, row[8]) for row in expanded]
        spark.createDataFrame(expanded, schema + ", recorded_at timestamp").createOrReplaceTempView("fixture_control")

    def execute(sql):
        if sql.strip().startswith("CREATE"):
            return []
        # Spark cannot MERGE a temp view. Count only the candidates the
        # production SQL would offer the writer, without simulating Delta.
        query = sql.split("USING (", 1)[1].split(") AS entry", 1)[0]
        query = query.replace(STATE, "fixture_control").replace(
            f"fixture.{gold_publication.MANIFEST}", "fixture_control")
        return [[spark.sql(query).count()]]

    def publish_gold(prior, inherited=None):
        session = SimpleNamespace(sql=lambda sql: SimpleNamespace(collect=lambda: execute(sql)))
        gold_publication.atomic_merge(session, "fixture", {
            "gold_release_id": release, "gold_expected_head": prior,
            "gold_expected_sequence": int(prior is not None), "poll_id": "fixture",
            "gold_generations": {**dict.fromkeys(gold_publication.MART_NAMES, release), **(inherited or {})},
        })

    def publish_synthetic(prior=previous):
        DeltaPublication(execute).activate(attempt, prior, release, {}, {})

    try:
        set_control()
        publish_gold(None)
        set_control(stray)
        with pytest.raises(RuntimeError, match="superseded"):
            publish_gold(None)
        set_control(pointer, started, manifest, published, receipt)
        publish_gold(previous)
        publish_gold(previous, {"narrative_label_summary": previous})
        with pytest.raises(RuntimeError, match="superseded"):
            publish_gold(previous, {"narrative_label_summary": "f" * 32})
        publish_synthetic()
        future = datetime(2999, 1, 1)
        for invalid in (pointer, started, manifest, published):
            set_control(*[(*row, *prior_evidence[:2], future) if row == invalid else row
                          for row in (pointer, started, manifest, published)])
            with pytest.raises(RuntimeError, match="superseded"):
                publish_synthetic()
        set_control(pointer, started, manifest, (*published, *prior_evidence[:2], datetime(2025, 1, 1)))
        with pytest.raises(RuntimeError, match="superseded"):
            publish_synthetic()
        # An old receipt may have disappeared, even while the active release
        # still uses a generation with that ID. Never rewrite that generation.
        inherited = json.dumps({**prior_map, "narrative_label_summary": release})
        set_control((*pointer, prior_evidence[0], inherited, prior_evidence[2]),
                    (*receipt[:7], inherited, receipt[8]))
        with pytest.raises(RuntimeError, match="superseded"):
            publish_gold(previous)
        set_control(pointer, started, manifest, published, receipt, ("release", "other", release, 2, None, None))
        with pytest.raises(RuntimeError, match="superseded"):
            publish_gold(previous)
        set_control(pointer, started, manifest, published, ("manifest", "other", None, None, release, "{}"))
        with pytest.raises(RuntimeError, match="superseded"):
            publish_synthetic()
        set_control(pointer, started, manifest, published, receipt, stray)
        with pytest.raises(RuntimeError, match="superseded"):
            publish_gold(previous)
        with pytest.raises(RuntimeError, match="superseded"):
            publish_synthetic()
        # A writer may lose the prior receipt or pointer after staging. Neither
        # a valid-looking slot alone nor retained history permits a new release.
        set_control(receipt)
        with pytest.raises(RuntimeError, match="superseded"):
            publish_gold(None)
        for history in (
            (),
            (receipt, receipt),
            (receipt, ("release", "alias", *receipt[2:])),
            ((*receipt[:3], 2, *receipt[4:]),),
            ((*receipt[:6], "wrong-poll", *receipt[7:]),),
            ((*receipt[:7], "wrong-map", receipt[8]),),
            ((*receipt[:8], datetime(2026, 1, 1, 0, 0, 0, 1)),),
        ):
            set_control(pointer, *history)
            with pytest.raises(RuntimeError, match="superseded"):
                publish_gold(previous)
        # Recheck the synthetic predecessor after staging, including both
        # identities on each manifest and the single published receipt.
        for history in (
            (published,), (manifest,), (manifest, published, published),
            (manifest, published, ("manifest", "alias", None, None, previous, manifest[5])),
            (manifest, (*published[:5], '{"status":"published","scenario":"label-change"}')),
            (manifest, published, ("attempt", "e" * 32, None, None, release, published[5])),
        ):
            set_control(pointer, started, *history)
            with pytest.raises(RuntimeError, match="superseded"):
                publish_synthetic()
        # Re-read the slot chronology even when the same release ID remains active.
        stale = (*pointer, *prior_evidence[:2], datetime(2025, 12, 31, 23, 59, 59, 999999))
        set_control(stale, started, manifest, published)
        with pytest.raises(RuntimeError, match="superseded"):
            publish_synthetic()
        empty = (*pointer[:4], None, None)
        first = (*started[:4], None, started[5])
        set_control(empty, first)
        publish_synthetic(None)
        for orphan in (manifest, published):
            set_control(empty, first, orphan)
            with pytest.raises(RuntimeError, match="superseded"):
                publish_synthetic(None)
        set_control((*pointer[:-1], "unexpected"), started, manifest, published)
        with pytest.raises(RuntimeError, match="superseded"):
            publish_synthetic()
    finally:
        spark.stop()


@pytest.mark.parametrize("pin", [None, "", "a" * 31, "A" * 32, "a" * 32 + "\n", 7])
def test_published_mart_rejects_invalid_pin_before_any_lookup(pin, monkeypatch):
    def unexpected(*_):
        pytest.fail("A pinned read must not resolve an active or malformed release")

    monkeypatch.setattr(gold_publication, "read_head", unexpected)
    with pytest.raises(ValueError, match="release ID"):
        gold_publication.published_mart(None, "fixture", "executive_metrics", pin)
