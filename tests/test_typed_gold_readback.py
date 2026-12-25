"""Read the pinned generated data through Spark, independent of a workspace."""

from datetime import datetime
import json

from py4j.protocol import Py4JJavaError
from pyspark.sql import SparkSession
import pytest

from synthetic.delta_publication import GENERATIONS, STATE
from synthetic.publication import MARTS, build_marts, encode, fixture, normalize
from synthetic.typed_gold_readback import MART_SCHEMAS, mart_query


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]").appName("Typed synthetic Gold query")
        .config("spark.sql.shuffle.partitions", "1").getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_typed_queries_reconcile_all_marts_and_reject_ambiguous_releases(spark):
    publication_id, newer_id = "1" * 32, "2" * 32
    generation_ids = {source: str(index + 1) * 64 for index, source in enumerate(MARTS)}
    source_rows = fixture("baseline")
    source_rows["adr"][0]["substance"] = None
    expected = {source: build_marts(source, normalize(source, rows)) for source, rows in source_rows.items()}
    generations = [(generation_ids[source], source, encode(marts)) for source, marts in expected.items()]
    generation_schema = "id string, source string, gold_rows string"
    state_schema = "kind string, id string, manifest_id string, payload string, recorded_at timestamp"
    manifest = ("manifest", publication_id, publication_id, encode({"scenario": "baseline", "generations": generation_ids}))
    receipt = ("attempt", "e" * 32, publication_id, '{"status":"published","scenario":"baseline"}')
    failed = ("attempt", "failed", publication_id, '{"status":"failed"}')
    pointer = ("active", "slot", newer_id, None)

    def state(*rows):
        stamped = [(*row, datetime(2026, 12, 10)) if len(row) == 4 else row for row in rows]
        spark.createDataFrame(stamped, state_schema).createOrReplaceTempView("typed_readback_status")

    def candidates(rows):
        spark.createDataFrame(rows, generation_schema).createOrReplaceTempView("typed_readback_generations")

    def read(mart, identity=publication_id):
        sql = mart_query(mart).replace(STATE, "typed_readback_status").replace(GENERATIONS, "typed_readback_generations")
        return spark.sql(sql, args={"publication_id": identity})

    candidates(generations)
    state(pointer, manifest, receipt, failed)
    assert set(MART_SCHEMAS) == {mart for marts in MARTS.values() for mart in marts}
    for marts in expected.values():
        for mart, rows in marts.items():
            frame = read(mart)
            assert [name for name, _ in frame.dtypes] == list(rows[0])
            assert encode(sorted([row.asDict() for row in frame.collect()], key=encode)) == encode(sorted(rows, key=encode))

    assert dict(read("source_flags_mix").dtypes)["warning"] == "boolean"
    assert dict(read("executive_metrics").dtypes)["reference_rows"] == "bigint"
    assert read("executive_metrics", newer_id).collect() == []
    invalid_id = publication_id + "\n"
    state(("manifest", invalid_id, invalid_id, manifest[3]), ("attempt", receipt[1], invalid_id, receipt[3]))
    assert read("executive_metrics", invalid_id).collect() == []

    for states in (
        (manifest, failed), (manifest, manifest, receipt),
        (manifest, ("manifest", newer_id, publication_id, manifest[3]), receipt),
        (("manifest", publication_id, None, manifest[3]), receipt),
        (manifest, (*receipt, None)),
        (manifest, (receipt[0], "", *receipt[2:])),
        (manifest, (*receipt[:3], '{"status":"published","scenario":"other"}')),
        ((*manifest[:3], encode({"scenario": "other", "generations": generation_ids})),
         (*receipt[:3], '{"status":"published","scenario":"other"}')),
        ((*manifest, None), receipt),
        (manifest, (*receipt, datetime(2026, 12, 11))),
        ((*manifest, datetime(2999, 1, 1)), (*receipt, datetime(2999, 1, 1))),
        (manifest, receipt, ("attempt", "duplicate", publication_id, '{"status":"published"}')),
        (("manifest", publication_id, publication_id,
          encode({"scenario": "baseline", "generations": {"adr": generation_ids["adr"]}})), receipt),
    ):
        state(*states)
        assert read("executive_metrics").collect() == []

    state(manifest, receipt)
    for mart, field, value in (
        ("executive_metrics", "warning_rows", 10000),
        ("product_reference_summary", "unique_reactions", 10000),
        ("product_reaction_associations", "reaction", None),
        ("chemical_evidence_summary", "chemicals", 10000),
    ):
        damaged = []
        for key, source, gold in generations:
            data = json.loads(gold)
            if mart in data:
                data[mart][0][field] = value
            damaged.append((key, source, encode(data)))
        candidates(damaged)
        with pytest.raises(Py4JJavaError, match="Invalid synthetic Gold mart evidence"):
            read(mart).collect()

    candidates([*generations, generations[0]])
    assert read("executive_metrics").collect() == []
    candidates([(key, "chemical" if source == "adr" else source, gold) for key, source, gold in generations])
    assert read("executive_metrics").collect() == []


def test_mart_selection_cannot_change_query_scope():
    for invalid in ("unknown", None, []):
        with pytest.raises(ValueError, match="synthetic Gold"):
            mart_query(invalid)


def test_typed_readback_distinguishes_empty_mart_from_damaged_payload(spark):
    release_id = "a" * 32
    generation_ids = {source: str(index + 1) * 64 for index, source in enumerate(MARTS)}
    stamp = datetime(2026, 12, 10)
    spark.createDataFrame([
        ("manifest", release_id, release_id,
         encode({"scenario": "baseline", "generations": generation_ids}), stamp),
        ("attempt", "b" * 32, release_id, '{"status":"published","scenario":"baseline"}', stamp),
    ], "kind string, id string, manifest_id string, payload string, recorded_at timestamp"
    ).createOrReplaceTempView("typed_readback_status")
    sql = mart_query("frequency_mix").replace(STATE, "typed_readback_status").replace(GENERATIONS, "typed_readback_generations")

    def read(payload):
        spark.createDataFrame([(generation_ids["adr"], "adr", payload)],
                              "id string, source string, gold_rows string"
                              ).createOrReplaceTempView("typed_readback_generations")
        return spark.sql(sql, args={"publication_id": release_id}).collect()

    assert read('{"frequency_mix": []}') == []
    for payload in (
            '{"frequency_mix": [{"frequency": "common", "reference_rows": 0}]}',
            '{"frequency_mix": [{"frequency": null, "reference_rows": 1},'
            ' {"frequency": null, "reference_rows": 2}]}',
            '{}', '{"frequency_mix": null}', '{"frequency_mix": [null]}',
            '{"frequency_mix": [{"frequency": "common"}]}',
            '{"frequency_mix": [{"frequency": "common", "reference_rows": -1}]}'):
        with pytest.raises(Py4JJavaError, match="Invalid synthetic Gold mart evidence"):
            read(payload)
