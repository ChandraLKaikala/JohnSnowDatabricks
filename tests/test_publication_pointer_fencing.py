"""Run the actual activation predicates against generated local Spark views."""

from types import SimpleNamespace

import pytest
from pyspark.sql import SparkSession

from src import gold_publication
from synthetic.delta_publication import DeltaPublication, STATE


def test_activation_rechecks_the_whole_active_set():
    spark = (SparkSession.builder.master("local[1]").appName("Publication fencing")
             .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    previous, attempt, release = "a" * 32, "b" * 32, "c" * 32
    schema = "kind string, id string, release_id string, sequence long, manifest_id string, payload string"
    pointer = ("active", "slot", previous, 1, previous, None)
    stray = ("active", "other", previous, 1, previous, None)
    started = ("attempt", attempt, None, None, previous, '{"status":"started"}')

    def set_control(*rows):
        spark.createDataFrame(rows, schema).createOrReplaceTempView("fixture_control")

    def execute(sql):
        if sql.strip().startswith("CREATE"):
            return []
        # Spark cannot MERGE a temp view. Count only the candidates the
        # production SQL would offer the writer, without simulating Delta.
        query = sql.split("USING (", 1)[1].split(") AS entry", 1)[0]
        query = query.replace(STATE, "fixture_control").replace(
            f"fixture.{gold_publication.MANIFEST}", "fixture_control")
        return [[spark.sql(query).count()]]

    def publish_gold(prior):
        session = SimpleNamespace(sql=lambda sql: SimpleNamespace(collect=lambda: execute(sql)))
        gold_publication.atomic_merge(session, "fixture", {
            "gold_release_id": release, "gold_expected_head": prior,
            "gold_expected_sequence": int(prior is not None), "poll_id": "fixture",
            "gold_generations": dict.fromkeys(gold_publication.MART_NAMES, release),
        })

    def publish_synthetic():
        DeltaPublication(execute).activate(attempt, previous, release, {}, {})

    try:
        set_control()
        publish_gold(None)
        set_control(stray)
        with pytest.raises(RuntimeError, match="superseded"):
            publish_gold(None)
        set_control(pointer, started)
        publish_gold(previous)
        publish_synthetic()
        set_control(pointer, started, ("release", "other", release, 2, None, None))
        with pytest.raises(RuntimeError, match="superseded"):
            publish_gold(previous)
        set_control(pointer, started, ("manifest", "other", None, None, release, "{}"))
        with pytest.raises(RuntimeError, match="superseded"):
            publish_synthetic()
        set_control(pointer, started, stray)
        with pytest.raises(RuntimeError, match="superseded"):
            publish_gold(previous)
        with pytest.raises(RuntimeError, match="superseded"):
            publish_synthetic()
        set_control((*pointer[:-1], "unexpected"), started)
        with pytest.raises(RuntimeError, match="superseded"):
            publish_synthetic()
    finally:
        spark.stop()
