"""Measure the exact read-only SQL against generated Spark relations."""

from datetime import datetime
from unittest.mock import Mock

import pytest
from pyspark.sql import SparkSession

from synthetic.delta_publication import GENERATIONS, STATE
from synthetic.publication import build_marts, encode, fixture, normalize
from synthetic.readback_benchmark import benchmark_readback, signature

RELEASE = "a" * 32


def test_generated_readback_benchmark_measures_all_seven_typed_marts():
    spark = (SparkSession.builder.master("local[1]").appName("Synthetic readback benchmark")
             .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    generations, candidates, counts = {}, [], {}
    try:
        for index, (source, rows) in enumerate(fixture("baseline").items(), start=1):
            identifier = str(index) * 64
            marts = build_marts(source, normalize(source, rows))
            generations[source] = identifier
            candidates.append((identifier, source, encode(marts)))
            counts.update({mart: len(data) for mart, data in marts.items()})
        spark.createDataFrame(candidates, "id string, source string, gold_rows string"
                              ).createOrReplaceTempView("benchmark_generations")
        spark.createDataFrame([
            ("manifest", RELEASE, RELEASE, encode({"scenario": "baseline", "generations": generations}),
             datetime(2026, 12, 10)),
            ("attempt", "b" * 32, RELEASE, '{"status":"published","scenario":"baseline"}', datetime(2026, 12, 10)),
        ], "kind string, id string, manifest_id string, payload string, recorded_at timestamp").createOrReplaceTempView("benchmark_state")
        requests = []

        def run(sql, parameters):
            assert sql.lstrip().startswith("SELECT")
            assert parameters == {"publication_id": RELEASE}
            requests.append(sql)
            fitted = sql.replace(STATE, "benchmark_state").replace(GENERATIONS, "benchmark_generations")
            return spark.sql(fitted, args=parameters).collect()

        report = benchmark_readback(run, RELEASE, runtime_reference=f"spark:{spark.version}", repeats=2)
        assert report["release_id"] == RELEASE and report["runtime_reference"] == f"spark:{spark.version}"
        assert len(requests) == 14
        assert {mart: entry["row_count"] for mart, entry in report["marts"].items()} == counts
        assert all(len(row["samples_seconds"]) == 2 and row["min_seconds"] <= row["median_seconds"]
                   <= row["max_seconds"] for row in report["marts"].values())
    finally:
        spark.stop()


def test_benchmark_stops_on_drift_or_bad_run_arguments():
    run = Mock(side_effect=[[(1, "123", "-123")]] * 7 + [[(1, "124", "-123")]])
    with pytest.raises(RuntimeError, match="changed between samples"):
        benchmark_readback(run, RELEASE, runtime_reference="warehouse:fixture", repeats=2)
    assert run.call_count == 8
    for arguments in (
        {"runtime_reference": "not a runtime reference", "repeats": 2},
        {"runtime_reference": "warehouse:fixture", "repeats": 6},
    ):
        never = Mock()
        with pytest.raises(ValueError):
            benchmark_readback(never, RELEASE, **arguments)
        never.assert_not_called()


@pytest.mark.parametrize("rows", [[], [(0, None, None)], [(1, True, 0)], [(1, "1e3", 0)], [(1, 2)]])
def test_benchmark_rejects_empty_or_malformed_signatures(rows):
    with pytest.raises(RuntimeError):
        signature(rows)


@pytest.mark.parametrize("rows", [
    [(True, 1, 1)],
    [("01", 2, 3)],
    [(1, "-0", 2)],
    [(1, 2, 2**63)],
    [(1, 2, -2**63 - 1)],
    [(2**63, 2, 3)],
    [None],
    ["123"],
    None,
])
def test_benchmark_rejects_noncanonical_or_out_of_range_results(rows):
    with pytest.raises(RuntimeError, match="signature"):
        signature(rows)
