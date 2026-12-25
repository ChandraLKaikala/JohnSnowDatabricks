"""Execute post-deployment checks against generated audit tables in local Spark."""

from datetime import datetime
from json import dumps
from pathlib import Path
import re

import pytest
from pyspark.sql import SparkSession

from src.gold_publication import MART_NAMES
from sql_template_helpers import retained_sql_template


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
    sql = re.sub(r"(?m)^--[^\n]*$", "", retained_sql_template(VALIDATION_SQL.read_text(encoding="utf-8")))
    return [part.strip() for part in sql.split(";") if part.strip()]


def fixture_sql(sql):
    rebound = re.sub(r"workspace\.drugsafety360_(bronze|silver|gold|ops)\.", r"fixture_\1_", sql)
    assert "workspace." not in rebound, "Retained examples must read generated temporary views only."
    return rebound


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
    mixed_time = poll("mixed-time", lambda source: f"mixed-time-{source}")
    mixed_time[0] = (*mixed_time[0][:5], datetime(2026, 12, 11), True)
    rows = [*valid, *legacy, *flag_false, *failed, *partial, *same_source_duplicates, *null_timestamp, *zero_count,
            *mixed_time,
            *unknown_source, *blanks, (None, SOURCES[0], None, 4, "succeeded", stamp, True)]
    schema = "poll_run_id string, source_name string, snapshot_id string, source_rows long, status string, checked_at timestamp"
    if flag_column:
        schema += ", poll_complete boolean, job_run_id string, source_schema_fingerprint string"
        rows = [(*row, None, None) for row in rows]
        for name, owner in (("job", "123"), ("interactive", "")):
            rows.extend((*row, owner, "schema-hash") for row in
                        poll(name, lambda source: f"{name}-{source}", flag=None))
        mixed = poll("mixed", lambda source: f"mixed-{source}")
        mixed[0] = (*mixed[0][:-1], None)
        rows.extend((*row, None, None) for row in mixed)
        rows.extend((*row, ("123", "456", "123")[idx], "schema-hash") for idx, row in
                    enumerate(poll("mixed-owner", lambda source: f"mixed-owner-{source}")))
        rows.extend((*row, ("123", None, "123")[idx], "schema-hash") for idx, row in
                    enumerate(poll("missing-owner", lambda source: f"missing-owner-{source}")))
        rows.extend((*row, " 123 ", "schema-hash") for row in
                    poll("bad-owner", lambda source: f"bad-owner-{source}"))
    else:
        rows = [row[:-1] for row in rows]
    spark.createDataFrame(rows, schema).createOrReplaceTempView("fixture_ops_ingestion_log")

    expected = set()
    for index, source in enumerate(SOURCES):
        wrong_source = f"valid-{SOURCES[(index + 1) % len(SOURCES)]}"
        bad_ids = [wrong_source, f"failed-{source}", f"partial-{source}", f"duplicate-{source}",
                   f"null-time-{source}", f"zero-count-{source}", f"unknown-{source}", f"blank-snapshot-{source}",
                   f"mixed-time-{source}", None]
        if flag_column:
            bad_ids.extend(f"{name}-{source}" for name in ("false", "job", "interactive", "mixed", "mixed-owner", "missing-owner", "bad-owner"))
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
    encoded = dumps(dict.fromkeys(MART_NAMES, release_id))
    result = ("release", release_id, release_id, 1, encoded, "publish-poll", publication)
    control = [result, ("active", "slot", next_id, 2, encoded, "another-poll", later_check)]
    manifest_schema = ("kind string, id string, release_id string, sequence long, generations string,"
                       " poll_id string, published_at timestamp")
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

    for duplicate in (result, ("release", next_id, *result[2:])):
        spark.createDataFrame([*control, duplicate], manifest_schema).createOrReplaceTempView("fixture_gold_publication_manifest")
        assert spark.sql(query, args={"publication_id": release_id}).collect() == []


def test_pinned_gold_readers_require_exact_activated_receipt_and_generation(spark):
    sample_sql = VALIDATION_SQL.with_name("read_pinned_gold_release.sql").read_text(encoding="utf-8")
    sample_sql = re.sub(r"(?m)^--[^\n]*$", "", retained_sql_template(sample_sql))
    active, mart, quality = [fixture_sql(sql.strip()) for sql in sample_sql.split(";") if sql.strip()]
    other_active = [fixture_sql(sql) for sql in statements() if "AS publication_id" in sql and "'slot'" in sql]
    assert len(other_active) == 1
    publication_id, later_id, staged_id = [digit * 32 for digit in "123"]
    publication_time = datetime(2026, 12, 10, 7)
    check_time = datetime(2026, 12, 10, 6)
    newer_time = datetime(2026, 12, 10, 8)
    encoded = dumps(dict.fromkeys(MART_NAMES, publication_id))
    receipt = ("release", publication_id, publication_id, 1, encoded, "published-poll", publication_time)
    pointer = ("active", "slot", *receipt[2:])
    control_schema = ("kind string, id string, release_id string, sequence long, generations string,"
                      " poll_id string, published_at timestamp")
    generation_schema = (
        "_publication_generation_id string, reference_rows long, distinct_products long,"
        " distinct_substances long, distinct_reaction_terms long, distinct_meddra_pt_codes long,"
        " class_warning_rows long, clinical_trial_tagged_rows long, postmarketing_tagged_rows long, computed_at timestamp"
    )

    def control(*rows):
        spark.createDataFrame(rows, control_schema).createOrReplaceTempView("fixture_gold_publication_manifest")

    def generation(*rows):
        spark.createDataFrame([(*row, 0, 0, 0, 0, 0, 0, 0, publication_time) for row in rows],
                              generation_schema).createOrReplaceTempView("fixture_gold_executive_metrics_generations")

    def read(query, pid=publication_id):
        return spark.sql(query, args={"publication_id": pid}).collect()

    checks = [("eligible", 0, True, check_time, "published-poll", publication_id),
              ("older", 1, True, datetime(2026, 12, 10, 5), "published-poll", publication_id),
              ("later", 1, False, newer_time, "published-poll", publication_id),
              ("foreign-poll", 1, False, check_time, "other-poll", publication_id),
              ("candidate-only", 0, True, check_time, "candidate-poll", staged_id)]
    spark.createDataFrame(checks, ("check_name string, observed long, passed boolean, run_at timestamp,"
                                 " poll_id string, candidate_release_id string")).createOrReplaceTempView(
        "fixture_ops_quality_check_log")

    generation((publication_id, 0), (later_id, 9), (staged_id, 7))
    control(pointer, receipt)
    for query in [active, *other_active]:
        assert [row["publication_id"] for row in read(query)] == [publication_id]
    assert [(row["generation_status"], row["reference_rows"]) for row in read(mart)] == [("VERIFIED", 0)]
    assert [row["check_name"] for row in read(quality)] == ["eligible"]
    # Existing explicitly projected readers accept both the historical schema
    # and the additive policy-revision field without changing result identity.
    from pyspark.sql import functions as F
    legacy_result = read(quality)
    (spark.table("fixture_ops_quality_check_log")
     .withColumn("quality_rule_revision", F.lit("a" * 64))
     .createOrReplaceTempView("fixture_ops_quality_check_log"))
    assert read(quality) == legacy_result

    later_map = dumps(dict.fromkeys(MART_NAMES, later_id))
    next_receipt = ("release", later_id, later_id, 2, later_map, "next-poll", newer_time)
    control(("active", "slot", *next_receipt[2:]), next_receipt, receipt)
    assert [row["publication_id"] for row in read(active)] == [later_id]
    assert [row["reference_rows"] for row in read(mart)] == [0]
    assert read(mart, staged_id) == []
    assert read(quality, staged_id) == []
    # Unchanged marts may be reused by a newer independently validated release.
    reused_receipt = (*next_receipt[:4], encoded, *next_receipt[5:])
    control(("active", "slot", *reused_receipt[2:]), reused_receipt, receipt)
    assert [(row["generation_id"], row["reference_rows"]) for row in read(mart, later_id)] == [
        (publication_id, 0)]

    for damaged in (
        (pointer, pointer, receipt),
        (pointer, ("active", "other", *pointer[2:]), receipt),
        (("active", "other", *pointer[2:]), receipt),
        (pointer,),
        (pointer, receipt, receipt),
        (pointer, (*receipt[:3], 2, *receipt[4:])),
        (pointer, (*receipt[:6], newer_time)),
    ):
        control(*damaged)
        for query in [active, *other_active]:
            assert read(query) == []
    alias = ("release", later_id, *receipt[2:])
    for damaged in ((pointer, receipt, receipt), (pointer, receipt, alias), (pointer, alias)):
        control(*damaged)
        for query in [active, *other_active, mart, quality]:
            assert read(query) == []

    for invalid_generation_map in (dumps({"executive_metrics": publication_id}),
                                   dumps({**dict.fromkeys(MART_NAMES, publication_id), "extra": publication_id}),
                                   dumps(dict.fromkeys(MART_NAMES, "bad")),
                                   encoded[:-1] + f', "executive_metrics": "{publication_id}"}}',
                                   "{", None):
        control((*receipt[:4], invalid_generation_map, *receipt[5:]))
        assert read(mart) == []
        assert read(quality) == []

    control(pointer, receipt)
    generation((later_id, 9))
    assert [(row["generation_status"], row["reference_rows"]) for row in read(mart)] == [
        ("GENERATION_MISSING", None)]
    generation((publication_id, 0), (publication_id, 0))
    assert [(row["generation_status"], row["reference_rows"]) for row in read(mart)] == [
        ("GENERATION_AMBIGUOUS", None)]


def test_bronze_identity_policy_matches_orphan_inventory(spark, monkeypatch):
    """Exercise identical persisted receipts against Spark and the disabled SQL template."""
    monkeypatch.syspath_prepend(str(VALIDATION_SQL.parents[1] / "src"))
    from refresh_state import eligible_bronze_polls

    cases = [
        ("legacy", None, "old-key", True),
        ("interactive", "", "manual-key", True),
        ("max-owner", "9" * 32, "max-key", True),
        ("long-owner", "9" * 33, "long-key", False),
    ]
    for index, blank in enumerate(("\t", "\n", "\r\n", "\u0085", "\u2028", "\u2029", "\u00a0", "\u2003", "\x1c")):
        cases.extend([
            (f"owner-{index}", "123" + blank, f"owner-key-{index}", False),
            (blank, "123", f"poll-key-{index}", False),
            (f"snapshot-{index}", "123", blank, False),
        ])
    rows = [(poll, source, snapshot, 1, datetime(2026, 1, 1),
             True if owner is not None else None, owner, "succeeded" if owner is not None else None)
            for poll, owner, snapshot, _ in cases for source in SOURCES]
    log = spark.createDataFrame(rows, "poll_run_id string, source_name string, snapshot_id string, "
                                "source_rows long, checked_at timestamp, poll_complete boolean, "
                                "job_run_id string, status string")
    log.createOrReplaceTempView("fixture_ops_ingestion_log")
    for source in SOURCES:
        spark.createDataFrame([(snapshot,) for _, _, snapshot, _ in cases], "_snapshot_id string")\
            .createOrReplaceTempView(f"fixture_bronze_{source}_snapshots")
    [query] = [fixture_sql(q) for q in statements() if "AS orphan_rows" in q]
    orphans = {(row.source_name, row._snapshot_id) for row in spark.sql(query).collect()}
    eligible = {row.poll_run_id for row in eligible_bronze_polls(log).collect()}
    assert eligible == {poll for poll, _, _, valid in cases if valid}
    assert orphans == {(source, snapshot) for _, _, snapshot, valid in cases if not valid for source in SOURCES}


@pytest.fixture
def pinned_release(spark):
    """Only generated temporary views. All SQL names are rebound before use."""
    raw = retained_sql_template(VALIDATION_SQL.with_name("read_pinned_gold_release.sql").read_text())
    active, executive, quality = [fixture_sql(q.strip()) for q in re.sub(r"(?m)^--[^\n]*$", "", raw).split(";")
                                  if q.strip()]
    [summary] = [fixture_sql(q) for q in statements() if "AS all_checks_passed" in q]
    [current] = [fixture_sql(q) for q in statements() if "AS publication_id" in q and "'slot'" in q]
    release = "a" * 32
    encoded = dumps(dict.fromkeys(MART_NAMES, release))

    def create(poll="published"):
        control = [("release", release, release, 1, encoded, poll, datetime(2026, 1, 4)),
                   ("active", "slot", release, 1, encoded, poll, datetime(2026, 1, 4))]
        schema = ("kind string, id string, release_id string, sequence long, generations string,"
                  " poll_id string, published_at timestamp")
        spark.createDataFrame(control, schema).createOrReplaceTempView("fixture_gold_publication_manifest")

    create()
    queries = dict(active=active, current=current, executive=executive, quality=quality, summary=summary)

    def read(name):
        return spark.sql(queries[name], args={"publication_id": release}).collect()

    return create, read, release


@pytest.mark.parametrize("revision,other,valid", [
    ("a" * 64, "b" * 64, False), ("a" * 64, None, False), ("broken", "broken", False),
    ("a" * 64, "a" * 64, True), (None, None, True),
])
def test_quality_revision_consistency(spark, pinned_release, revision, other, valid):
    _, read, release = pinned_release
    names = ["single_executive_metrics_row", "gold_executive_matches_silver", "gold_executive_metrics_content"]
    names.extend(f"gold_{mart}_matches_silver" for mart in MART_NAMES if mart != "executive_metrics")
    rows = []
    # Neither the older valid batch nor a later recheck may certify the published release.
    for day, policy in [(1, "c" * 64), (2, revision), (5, "d" * 64)]:
        for name in names:
            stamp = other if day == 2 and name == "single_executive_metrics_row" else policy
            rows.append((name, int(name == "single_executive_metrics_row"), True, datetime(2026, 1, day),
                         "published", release, stamp))
    schema = ("check_name string, observed long, passed boolean, run_at timestamp, poll_id string, "
              "candidate_release_id string, quality_rule_revision string")
    spark.createDataFrame(rows, schema).createOrReplaceTempView("fixture_ops_quality_check_log")
    summary = read("summary")
    details = read("quality")
    assert len(summary) == 7 and all(row.all_checks_passed is valid for row in summary)
    assert len(details) == (len(names) if valid else 0)
    assert all(row.run_at == datetime(2026, 1, 2) for row in details)


def test_gold_sql_rejects_whitespace_only_poll_identity(spark, pinned_release):
    create, read, release = pinned_release
    poll = "\t\u2003"
    create(poll)
    spark.createDataFrame([("eligible", 0, True, datetime(2026, 1, 2), poll, release)],
                          "check_name string, observed long, passed boolean, run_at timestamp, "
                          "poll_id string, candidate_release_id string").createOrReplaceTempView(
        "fixture_ops_quality_check_log")
    executive_generation(spark, release, 0)
    for name in ("active", "current", "summary", "quality", "executive"):
        assert read(name) == [], name


def executive_generation(spark, release, count):
    dtype = "double" if type(count) is float else "long"
    spark.createDataFrame([(release, count, 0, 0, 0, 0, 0, 0, 0, datetime(2026, 1, 1))],
                          f"_publication_generation_id string, reference_rows {dtype}, distinct_products long,"
                          "distinct_substances long, distinct_reaction_terms long, distinct_meddra_pt_codes long,"
                          "class_warning_rows long, clinical_trial_tagged_rows long, postmarketing_tagged_rows long,"
                          "computed_at timestamp").createOrReplaceTempView("fixture_gold_executive_metrics_generations")


@pytest.mark.parametrize("count", [None, -1, 0.5])
def test_retained_executive_count_cannot_be_certified_when_invalid(spark, pinned_release, count):
    _, read, release = pinned_release
    executive_generation(spark, release, count)
    [result] = read("executive")
    assert result.generation_status == "GENERATION_INVALID"
    assert result.reference_rows is None and result.computed_at is None


@pytest.mark.parametrize("count", [None, -1, 0.5])
def test_python_published_executive_rejects_corrupted_count(spark, monkeypatch, count):
    from src import gold_publication as publication
    release = "a" * 32
    monkeypatch.setattr(publication, "read_head", lambda *_: {"generations": {"executive_metrics": release}})
    frame = spark.createDataFrame([(count,)], "reference_rows double" if type(count) is float else "reference_rows long")
    monkeypatch.setattr(publication, "read_generation", lambda *_: frame)
    with pytest.raises(RuntimeError, match="reference count"):
        publication.published_mart(spark, "fixture", "executive_metrics", release)
