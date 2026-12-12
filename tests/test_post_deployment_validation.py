"""Execute post-deployment checks against generated audit tables in local Spark."""

from datetime import datetime
from pathlib import Path
import re

import pytest
from pyspark.sql import SparkSession


VALIDATION_SQL = Path(__file__).resolve().parents[1] / "sql/post_deployment_validation.sql"
SOURCES = ("adr_reference", "chemical_annotations", "narrative_labels")


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[1]").appName("DrugSafety validation SQL")
               .config("spark.sql.shuffle.partitions", "1").getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def statements():
    sql = re.sub(r"(?m)^--[^\n]*$", "", VALIDATION_SQL.read_text(encoding="utf-8"))
    return [part.strip() for part in sql.split(";") if part.strip()]


def fixture_sql(sql):
    return re.sub(r"workspace\.drugsafety360_(bronze|silver|gold|ops)\.", r"fixture_\1_", sql)


@pytest.mark.parametrize("flag_column", [True, False])
def test_all_orphans_require_a_committed_poll_for_the_same_source(spark, flag_column):
    stamp = datetime(2026, 12, 10)

    def poll(poll_id, snapshot, *, flag=True):
        return [(poll_id, source, snapshot(source), 4, "succeeded", stamp, flag) for source in SOURCES]

    valid = poll("committed", lambda source: f"valid-{source}")
    legacy = poll("legacy", lambda source: f"legacy-{source}", flag=None)
    flag_false = poll("explicit-false", lambda source: f"false-{source}", flag=False)
    failed = poll("failed", lambda source: f"failed-{source}")
    failed[1] = (*failed[1][:4], "failed", *failed[1][5:])
    partial = poll("partial", lambda source: f"partial-{source}")[:2]
    same_source_duplicates = [*poll("duplicate", lambda source: f"duplicate-{source}"),
                              ("duplicate", SOURCES[0], "extra-duplicate", 4, "succeeded", stamp, True)]
    null_timestamp = poll("null-time", lambda source: f"null-time-{source}")
    null_timestamp[2] = (*null_timestamp[2][:5], None, True)
    zero_count = poll("zero-count", lambda source: f"zero-count-{source}")
    zero_count[2] = (*zero_count[2][:3], 0, *zero_count[2][4:])
    unknown_source = poll("unknown", lambda source: f"unknown-{source}")
    unknown_source[2] = ("unknown", "unrecognized", *unknown_source[2][2:])
    blanks = poll("blank-snapshot", lambda source: f"blank-snapshot-{source}")
    blanks[2] = (*blanks[2][:2], " ", *blanks[2][3:])
    rows = [*valid, *legacy, *flag_false, *failed, *partial, *same_source_duplicates, *null_timestamp, *zero_count,
            *unknown_source, *blanks, (None, SOURCES[0], None, 4, "succeeded", stamp, True)]
    schema = "poll_run_id string, source_name string, snapshot_id string, source_rows long, status string, checked_at timestamp"
    if flag_column:
        schema += ", poll_complete boolean"
    else:
        rows = [row[:-1] for row in rows]
    spark.createDataFrame(rows, schema).createOrReplaceTempView("fixture_ops_ingestion_log")

    expected = set()
    for index, source in enumerate(SOURCES):
        wrong_source = f"valid-{SOURCES[(index + 1) % len(SOURCES)]}"
        bad_ids = [wrong_source, f"failed-{source}", f"partial-{source}", f"duplicate-{source}",
                   f"null-time-{source}", f"zero-count-{source}", f"unknown-{source}", f"blank-snapshot-{source}", None]
        if flag_column:
            bad_ids.append(f"false-{source}")
        all_ids = [*bad_ids, f"valid-{source}", f"legacy-{source}", bad_ids[0]]
        if not flag_column:
            all_ids.append(f"false-{source}")
        expected.update((source, snapshot, 2 if snapshot == bad_ids[0] else 1) for snapshot in bad_ids)
        spark.createDataFrame([(snapshot,) for snapshot in all_ids], "_snapshot_id string").createOrReplaceTempView(
            f"fixture_bronze_{source}_snapshots")

    orphan_queries = [statement for statement in statements() if "AS orphan_rows" in statement]
    assert orphan_queries
    observed = set()
    for query in orphan_queries:
        observed.update((row.asDict().get("source_name"), row["_snapshot_id"], row["orphan_rows"])
                        for row in spark.sql(fixture_sql(query)).collect())
    assert observed == expected


def test_gold_reconciliation_uses_exact_published_poll_and_ignores_legacy_and_later_checks(spark):
    release_id = "1" * 32
    next_id = "2" * 32
    old_check = datetime(2026, 12, 10, 5)
    new_check = datetime(2026, 12, 10, 6)
    publication = datetime(2026, 12, 10, 7)
    later_check = datetime(2026, 12, 10, 8)
    executive = {"single_executive_metrics_row", "gold_executive_matches_silver", "gold_executive_metrics_content"}
    marts = {"product_reference_summary", "product_reaction_associations", "frequency_mix", "source_flags_mix",
             "chemical_evidence_summary", "narrative_label_summary"}
    expected = [*executive, *(f"gold_{mart}_matches_silver" for mart in marts)]
    checks = [(name, int(name == "single_executive_metrics_row"), True, new_check, "publish-poll", release_id)
              for name in expected if name != "gold_narrative_label_summary_matches_silver"]
    checks = [row for row in checks if row[0] != "gold_source_flags_mix_matches_silver"] + [
        ("gold_frequency_mix_matches_silver", 0, True, new_check, "publish-poll", release_id),
        ("gold_source_flags_mix_matches_silver", 1, True, new_check, "publish-poll", release_id),
        ("gold_narrative_label_summary_matches_silver", 0, True, old_check, "publish-poll", release_id),
        ("gold_narrative_label_summary_matches_silver", 0, True, later_check, "other-poll", release_id),
        ("gold_frequency_mix_matches_silver", 0, True, later_check, "publish-poll", release_id),
        ("gold_frequency_mix_matches_silver", 0, True, later_check, "publish-poll", next_id),
    ]
    check_schema = "check_name string, observed long, passed boolean, run_at timestamp, poll_id string, candidate_release_id string"
    spark.createDataFrame(checks, check_schema).createOrReplaceTempView("fixture_ops_quality_check_log")
    result = ("release", release_id, release_id, "publish-poll", publication)
    control = [result, ("active", "slot", next_id, "another-poll", later_check)]
    manifest_schema = "kind string, id string, release_id string, poll_id string, published_at timestamp"
    spark.createDataFrame(control, manifest_schema).createOrReplaceTempView("fixture_gold_publication_manifest")

    [query] = [statement for statement in statements() if "AS all_checks_passed" in statement]
    query = fixture_sql(query)
    complete = [(name, int(name == "single_executive_metrics_row"), True, new_check, "publish-poll", release_id)
                for name in expected]
    spark.createDataFrame(complete, check_schema).createOrReplaceTempView("fixture_ops_quality_check_log")
    rows = spark.sql(query, args={"publication_id": release_id}).collect()
    assert len(rows) == 7 and all(row["all_checks_passed"] for row in rows)

    spark.createDataFrame(checks, check_schema).createOrReplaceTempView("fixture_ops_quality_check_log")
    rows = spark.sql(query, args={"publication_id": release_id}).collect()
    assert {row["mart"] for row in rows} == marts | {"executive_metrics"}
    assert {(row["publication_id"], row["poll_id"]) for row in rows} == {(release_id, "publish-poll")}
    failures = {row["mart"]: row["unique_checks"] for row in rows if not row["all_checks_passed"]}
    assert failures == {"frequency_mix": 0, "narrative_label_summary": 0, "source_flags_mix": 1}
    assert spark.sql(query, args={"publication_id": next_id}).collect() == []

    spark.createDataFrame([*control, result], manifest_schema).createOrReplaceTempView("fixture_gold_publication_manifest")
    assert spark.sql(query, args={"publication_id": release_id}).collect() == []
