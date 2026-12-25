"""Offline fail-closed tests for synthetic pointer and retained history."""
from datetime import datetime
import json
import pytest
from synthetic.delta_publication import DeltaPublication, GENERATIONS, STATE
from synthetic.publication import VERSIONS

VALID = {source: str(index + 1) * 64 for index, source in enumerate(VERSIONS)}

def test_missing_slot_is_never_bootstrap():
    with pytest.raises(RuntimeError, match="no active pointer"):
        DeltaPublication(lambda _: []).active_manifest()

def test_empty_slot_requires_empty_history():
    responses = iter([[["slot", None, None, None, None, None, None]], [["old"]]])
    with pytest.raises(RuntimeError, match="history exists"):
        DeltaPublication(lambda _: next(responses)).active_manifest()
    responses = iter([[["slot", None, None, None, None, None, None]], []])
    assert DeltaPublication(lambda _: next(responses)).active_manifest() == (None, {})

@pytest.mark.parametrize("refs", [{}, {"unknown": "a" * 64}, {**VALID, next(iter(VALID)): None}])
def test_bad_generation_map_blocks_publication(refs):
    with pytest.raises(RuntimeError, match="invalid generation"):
        state = ["slot", None, "a" * 32, "a" * 32, json.dumps({"generations": refs}), "b" * 32, None]
        DeltaPublication(lambda _: [state]).active_manifest()

def test_preview_blocks_invalid_history_and_keeps_valid_candidates(monkeypatch):
    publisher = DeltaPublication(lambda _: [[1, "unused"]])
    monkeypatch.setattr(publisher, "active_manifest", lambda: ("id", {"generations": VALID}))
    with pytest.raises(RuntimeError, match="invalid manifest history"):
        publisher.unreferenced_generations()
    calls = []
    publisher.run_sql = lambda sql: calls.append(sql) or [[0, "d" * 64]]
    assert publisher.unreferenced_generations(limit=4) == ["d" * 64]
    assert "LIMIT 4" in calls[0] and "LEFT ANTI JOIN referenced" in calls[0]
    publisher.run_sql = lambda _: [[0, None]]
    assert publisher.unreferenced_generations() == []


def test_manifest_and_bootstrap_guards_execute_in_spark():
    from pyspark.sql import SparkSession

    spark = (SparkSession.builder.master("local[1]").appName("Synthetic manifest guard")
             .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    stamp = datetime(2025, 1, 1)
    state_schema = "kind string, id string, manifest_id string, payload string, recorded_at timestamp"
    release = "a" * 32
    payload = {"scenario": "baseline", "generations": VALID}
    manifest = ("manifest", release, release, json.dumps(payload))
    pointer = ("active", "slot", release, None)
    failed = ("attempt", "failed", release, '{"status":"failed"}')
    published = ("attempt", "b" * 32, release, '{"status":"published","scenario":"baseline"}')

    def set_state(*rows):
        rows = [(*row, stamp) if len(row) == 4 else row for row in rows]
        spark.createDataFrame(rows, state_schema).createOrReplaceTempView("manifest_state")

    def execute(sql):
        sql = sql.strip().replace(STATE, "manifest_state").replace(GENERATIONS, "manifest_generations")
        if sql.startswith("CREATE "):
            return []
        if sql.startswith("MERGE "):
            # Spark does not merge into temp views. Execute the exact MERGE
            # source and materialize only the row it would insert.
            start = sql.index("USING (") + len("USING (")
            query = sql[start:sql.index(") AS entry", start)]
            if spark.sql(query).collect():
                set_state(("active", "slot", None, None))
            return []
        return spark.sql(sql).collect()

    try:
        publisher = DeltaPublication(execute)
        spark.createDataFrame([], "id string").createOrReplaceTempView("manifest_generations")
        set_state()
        publisher.initialize()
        assert publisher.active_manifest() == (None, {})

        empty = ("active", "slot", None, None)
        set_state(empty, failed)
        assert publisher.active_manifest() == (None, {})
        set_state(empty, published)
        with pytest.raises(RuntimeError, match="history exists"):
            publisher.active_manifest()

        set_state(manifest, published)
        with pytest.raises(RuntimeError, match="no active pointer"):
            publisher.initialize()

        set_state()
        spark.createDataFrame([("staged",)], "id string").createOrReplaceTempView("manifest_generations")
        with pytest.raises(RuntimeError, match="no active pointer"):
            publisher.initialize()

        set_state(pointer, manifest, failed)
        with pytest.raises(RuntimeError, match="no successful publication receipt"):
            publisher.active_manifest()

        set_state(pointer, manifest, published, (*published[:1], "duplicate", *published[2:]))
        with pytest.raises(RuntimeError, match="Conflicting"):
            publisher.active_manifest()

        set_state(pointer, manifest, failed, published)
        publisher.initialize()
        assert publisher.active_manifest() == (release, payload)

        future = datetime(2999, 1, 1)
        for damaged in (
            (pointer, manifest, (*published, datetime(2025, 1, 2))),
            (pointer, (*manifest, future), (*published, future)),
            ((*pointer, future), manifest, published),
            ((*pointer, datetime(2024, 1, 1)), manifest, published),
            ((*empty, None),),
        ):
            set_state(*damaged)
            with pytest.raises(RuntimeError, match="Malformed"):
                publisher.active_manifest()

        alias = ("manifest", "e" * 32, *manifest[2:])
        set_state(pointer, manifest, alias, published)
        with pytest.raises(RuntimeError, match="Conflicting"):
            publisher.active_manifest()
        set_state(pointer, alias, published)
        with pytest.raises(RuntimeError, match="manifest"):
            publisher.active_manifest()

        for malformed in (("active", "other", release, None), ("active", "slot", release, "unexpected")):
            set_state(pointer, malformed, manifest, published)
            with pytest.raises(RuntimeError, match="Conflicting"):
                publisher.active_manifest()
            set_state(malformed, manifest, published)
            with pytest.raises(RuntimeError, match="Malformed"):
                publisher.active_manifest()
        for damaged in (
            (pointer, ("manifest", release, None, manifest[3]), published),
            (pointer, manifest, ("attempt", "", release, published[3])),
            (pointer, manifest, (*published[:3], '{"status":"published","scenario":"label-change"}')),
            (pointer, manifest, (*published[:3], '{"status":"published","scenario":"baseline","scenario":"baseline"}')),
        ):
            set_state(*damaged)
            with pytest.raises(RuntimeError, match="manifest identity|receipt"):
                publisher.active_manifest()
    finally:
        spark.stop()
