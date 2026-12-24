"""Local PySpark execution test for REAL notebook Python code (not a syntax-only check).

Requires Java 17 and pyspark. A lightweight in-memory Delta/Unity Catalog adapter
intercepts saveAsTable / CREATE SCHEMA; therefore it tests transformations, not
Delta transactions, Marketplace permissions, or Databricks bundle deployment.
"""
import os
import json
from pathlib import Path
from datetime import date, datetime, timezone
from types import SimpleNamespace

import pytest
import traceback

if os.environ.get("CI"):
    # Review remediation: never silently skip Spark coverage in CI. A missing
    # pyspark must fail the job loudly (import error), not skip as green.
    import pyspark  # noqa: F401
else:
    pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession
from pyspark.sql import types as T
from pyspark.sql import functions as F
from pyspark.sql.readwriter import DataFrameWriter

ROOT = Path(__file__).resolve().parents[1]
SOURCE = "john_snow_labs_adverse_drug_and_product_reaction.drug_and_product_reaction"


class _Widgets:
    def __init__(self, marketplace_use_authorized):
        self.values = {"marketplace_use_authorized": marketplace_use_authorized}

    def text(self, name, default):
        self.values.setdefault(name, default)

    def dropdown(self, name, default, choices, label=None):
        assert default in choices
        self.values.setdefault(name, default)

    def get(self, name):
        return self.values[name]


class _Runtime:
    def __init__(self, session):
        self.session = session
        # Real notebooks configure Spark session settings such as UTC timezone.
        # Expose the genuine SparkConf API through the synthetic catalog adapter.
        self.conf = session.conf
        self.tables = {}
        self.created_schemas = []
        # Notebooks pin spark.sql.session.timeZone via spark.conf.set; the
        # mock must expose the real session's runtime configuration so the
        # configuration actually applies (review round 2).
        self.conf = session.conf
        self.catalog = SimpleNamespace(tableExists=lambda name: name in self.tables)

    def table(self, name):
        if name not in self.tables:
            raise RuntimeError(f"Table missing in synthetic runtime: {name}")
        return self.tables[name]

    def createDataFrame(self, *args, **kwargs):
        return self.session.createDataFrame(*args, **kwargs)

    def sql(self, command):
        catalog = SOURCE.split(".", 1)[0]
        if command == f"SHOW CATALOGS LIKE '{catalog}'":
            exists = any(name.startswith(SOURCE + ".") for name in self.tables)
            rows = [(catalog,)] if exists else []
            return self.session.createDataFrame(rows, "catalog string")
        prefix = "CREATE SCHEMA IF NOT EXISTS "
        assert command.startswith(prefix), f"Unexpected SQL write: {command}"
        name = command[len(prefix):]
        assert name.startswith("workspace.drugsafety360_"), name
        self.created_schemas.append(name)



TEST_GOLD = "workspace.drugsafety360_gold"


def _candidate(runtime, mart):
    from gold_publication import candidate_mart
    from refresh_state import latest_state

    _, plan = latest_state(runtime, "workspace.drugsafety360_ops")
    return candidate_mart(runtime, TEST_GOLD, plan, mart)


def _published(runtime, mart):
    from gold_publication import published_mart, read_head

    head = read_head(runtime, TEST_GOLD)
    return published_mart(runtime, TEST_GOLD, mart, head["release_id"])


@pytest.fixture(scope="module", autouse=True)
def _notebook_module_path():
    with pytest.MonkeyPatch.context() as patch:
        patch.syspath_prepend(str(ROOT / "src"))
        yield



@pytest.fixture(autouse=True)
def _generated_fixture_authorization(monkeypatch):
    import marketplace_authorization as license_control

    fixture_grant = license_control.ProviderGrant(
        "local-generated-fixtures-only", license_control.LISTING_ID,
        license_control.WORKSPACE_ID, date.min, date.max,
        agreement_version="local-fixture-only",
        identity_scope_reference="local-fixture-only",
        retention_terms_reference="local-fixture-only",
        permitted_operations=license_control.REQUIRED_JOB_OPERATIONS,
        allowed_principal_ids=frozenset({"generated-scim-test-id"}),
    )
    monkeypatch.setattr(license_control, "PROVIDER_GRANT", fixture_grant)
    monkeypatch.setattr(license_control, "executing_identity",
                        lambda: (license_control.WORKSPACE_ID, "generated-scim-test-id"))



@pytest.mark.parametrize("state", ["absent", "expired", "other_workspace", "not_yet_effective"])

def test_operator_cannot_override_provider_hold(monkeypatch, state):
    import marketplace_authorization as license_control

    grant = {
        "absent": None,
        "expired": license_control.ProviderGrant(
            "fixture", license_control.LISTING_ID, license_control.WORKSPACE_ID, date.min, date.min,
        ),
        "other_workspace": license_control.ProviderGrant(
            "fixture", license_control.LISTING_ID, "different", date.min, date.max,
        ),
        "not_yet_effective": license_control.ProviderGrant(
            "fixture", license_control.LISTING_ID, license_control.WORKSPACE_ID, date.max, date.max,
        ),
    }[state]
    monkeypatch.setattr(license_control, "PROVIDER_GRANT", grant)
    with pytest.raises(PermissionError, match="current provider grant"):
        _execute_notebook("01_bronze_ingest.py", None)


@pytest.mark.parametrize("missing_field", [
    "agreement_version", "identity_scope_reference", "retention_terms_reference",
    "automated_read", "bronze_silver_copy", "derived_gold", "snapshot_retention", "maintenance",
])
def test_incomplete_grant_cannot_enable_provider_job(monkeypatch, missing_field):
    from dataclasses import replace
    import marketplace_authorization as license_control

    grant = license_control.PROVIDER_GRANT
    assert license_control.marketplace_authorized(_Widgets("true"))
    if missing_field in license_control.REQUIRED_JOB_OPERATIONS:
        grant = replace(grant, permitted_operations=grant.permitted_operations - {missing_field})
    else:
        grant = replace(grant, **{missing_field: ""})
    monkeypatch.setattr(license_control, "PROVIDER_GRANT", grant)
    assert not license_control.marketplace_authorized(_Widgets("true"))
    with pytest.raises(PermissionError, match="current provider grant"):
        _execute_notebook("01_bronze_ingest.py", None)


def _execute_notebook(filename, runtime, marketplace_use_authorized="true", *, parameters=None, task_values=None):
    # Databricks source notebook markers are all Python comments, so
    # executing the saved Python source exercises the same code cells.
    path = ROOT / "src" / filename
    code = compile(path.read_text(encoding="utf-8"), str(path), "exec")
    widgets = _Widgets(marketplace_use_authorized)
    widgets.values.update(parameters or {})
    if task_values is None:
        # Databricks returns debugValue only outside a Jobs run.
        task_values = SimpleNamespace(get=lambda **kwargs: kwargs["debugValue"])
    ns = {
        "__name__": "__notebook_test__",
        "spark": runtime,
        "dbutils": SimpleNamespace(widgets=widgets, jobs=SimpleNamespace(taskValues=task_values)),
    }
    exec(code, ns)
    return ns


@pytest.mark.parametrize("notebook", [
    "02_silver_standardize.py", "03_gold_analytics.py", "04_quality_gate.py",
])
@pytest.mark.parametrize("parameters", [
    {"job_run_id": "123", "bronze_poll_id": ""},
    {"job_run_id": "0", "bronze_poll_id": "aee26e90-1eea-4a51-948b-30fa23e4a89c"},
    {"job_run_id": "123", "bronze_poll_id": "{{tasks.bronze_ingest.values.committed_poll_id}}"},
    {"job_run_id": "{{job.run_id}}", "bronze_poll_id": "aee26e90-1eea-4a51-948b-30fa23e4a89c"},
    {"job_run_id": "", "bronze_poll_id": "aee26e90-1eea-4a51-948b-30fa23e4a89c"},
])
def test_downstream_notebooks_require_both_valid_scheduled_parameters_before_spark(notebook, parameters):
    with pytest.raises(RuntimeError, match="requires an exact committed Bronze poll"):
        _execute_notebook(notebook, None, parameters=parameters)


def test_downstream_tasks_stop_before_writes_for_a_different_committed_poll(spark_session, monkeypatch):
    runtime = _prepare(spark_session, monkeypatch, "silver")
    previous_tables = dict(runtime.tables)
    previous_schemas = list(runtime.created_schemas)
    mismatched = {"job_run_id": "123", "bronze_poll_id": "aee26e90-1eea-4a51-948b-30fa23e4a89c"}
    for notebook in ("02_silver_standardize.py", "03_gold_analytics.py", "04_quality_gate.py"):
        with pytest.raises(RuntimeError, match="Job hand-off poll does not match"):
            _execute_notebook(notebook, runtime, parameters=mismatched)
    assert runtime.created_schemas == previous_schemas
    assert runtime.tables.keys() == previous_tables.keys()
    assert all(runtime.tables[key] is frame for key, frame in previous_tables.items())

    committed_poll = runtime.table("workspace.drugsafety360_ops.ingestion_log").first()["poll_run_id"]
    exact = {"job_run_id": "123", "bronze_poll_id": committed_poll}
    previous_log = runtime.table("workspace.drugsafety360_ops.ingestion_log")
    runtime.tables["workspace.drugsafety360_ops.ingestion_log"] = previous_log.withColumn("job_run_id", F.lit("123"))
    _execute_notebook("02_silver_standardize.py", runtime, parameters=exact)
    _execute_notebook("03_gold_analytics.py", runtime, parameters=exact)
    _execute_notebook("04_quality_gate.py", runtime, parameters=exact)
    assert _published(runtime, "executive_metrics").first()["reference_rows"] == 3


def test_scheduled_handoff_checks_owner_of_the_exact_poll_and_refresh_plan(spark_session, monkeypatch):
    runtime = _prepare(spark_session, monkeypatch, "silver")
    log = "workspace.drugsafety360_ops.ingestion_log"
    snapshot = runtime.table(log)
    committed_poll = snapshot.first()["poll_run_id"]
    exact = {"job_run_id": "123", "bronze_poll_id": committed_poll}

    for records in (
        snapshot.drop("job_run_id"),
        snapshot.withColumn("job_run_id", F.lit("456")),
        snapshot.withColumn("job_run_id", F.when(F.col("source_name") == "adr_reference", "456").otherwise("123")),
    ):
        runtime.tables[log] = records
        previous_tables = dict(runtime.tables)
        with pytest.raises(RuntimeError, match="different Databricks job run|No completed three-source"):
            _execute_notebook("02_silver_standardize.py", runtime, parameters=exact)
        assert all(runtime.tables[key] is frame for key, frame in previous_tables.items())
        assert runtime.tables.keys() == previous_tables.keys()

    runtime.tables[log] = snapshot.withColumn("job_run_id", F.lit("123"))
    with pytest.raises(RuntimeError, match="different Databricks job run"):
        _execute_notebook("03_gold_analytics.py", runtime, parameters=exact)
    with pytest.raises(RuntimeError, match="different Databricks job run"):
        _execute_notebook("04_quality_gate.py", runtime, parameters=exact)

    _execute_notebook("02_silver_standardize.py", runtime, parameters=exact)
    previous_tables = dict(runtime.tables)
    mismatched = {**exact, "job_run_id": "456"}
    for notebook in ("03_gold_analytics.py", "04_quality_gate.py"):
        with pytest.raises(RuntimeError, match="different Databricks job run"):
            _execute_notebook(notebook, runtime, parameters=mismatched)
    assert all(runtime.tables[key] is frame for key, frame in previous_tables.items())
    assert runtime.tables.keys() == previous_tables.keys()

    # Authorized interactive repair is still usable with a legacy ingestion log.
    runtime.tables[log] = snapshot.drop("job_run_id")
    _execute_notebook("02_silver_standardize.py", runtime)
    _execute_notebook("03_gold_analytics.py", runtime)
    _execute_notebook("04_quality_gate.py", runtime)
    assert _published(runtime, "executive_metrics").first()["reference_rows"] == 3


@pytest.mark.parametrize("notebook", [
    "00_source_preflight.py", "01_bronze_ingest.py", "02_silver_standardize.py",
    "03_gold_analytics.py", "04_quality_gate.py",
])
def test_marketplace_authorization_required_before_any_spark_access(notebook):
    with pytest.raises(PermissionError, match="Marketplace data use is disabled"):
        _execute_notebook(notebook, None, marketplace_use_authorized="false")


def test_maintenance_window_and_file_threshold():
    commands = []
    table_sizes = {
        "workspace.drugsafety360_bronze.adr_reference_snapshots": (9, 9 * 1024 * 1024),
        "workspace.drugsafety360_bronze.chemical_annotations_snapshots": (9, 9 * 16 * 1024 * 1024),
        "workspace.drugsafety360_bronze.narrative_labels_snapshots": (2, 1024),
    }

    def command(sql):
        commands.append(sql)
        if sql.startswith("DESCRIBE DETAIL "):
            files, size = table_sizes[sql.removeprefix("DESCRIBE DETAIL ")]
            return SimpleNamespace(first=lambda: {"format": "delta", "numFiles": files, "sizeInBytes": size, "id": sql.removeprefix("DESCRIBE DETAIL ")})
        return SimpleNamespace(collect=lambda: [], count=lambda: 0)

    runtime = SimpleNamespace(conf=SimpleNamespace(set=lambda *_: None), sql=command,
                              catalog=SimpleNamespace(tableExists=table_sizes.__contains__))
    notebook = _execute_notebook("05_maintenance.py", runtime, marketplace_use_authorized="false")
    assert not commands
    monday_utc_sunday_ct = datetime(2026, 12, 14, 5, tzinfo=timezone.utc)
    monday_ct = datetime(2026, 12, 14, 6, tzinfo=timezone.utc)
    assert not notebook["maintenance_due"](monday_utc_sunday_ct, False)
    assert notebook["maintenance_due"](monday_ct, False)
    assert notebook["maintenance_due"](monday_utc_sunday_ct, True)

    missing = "workspace.drugsafety360_silver.adr_reference_current"
    with pytest.raises(RuntimeError, match="missing tables"):
        notebook["maintain_tables"]([*table_sizes, missing], False)
    assert not commands

    notebook["maintain_tables"](table_sizes, False)
    assert not [cmd for cmd in commands if cmd.startswith("VACUUM ")]
    commands.clear()
    notebook["maintain_tables"](table_sizes, False, consumer_retention_verified=True)
    assert [cmd for cmd in commands if cmd.startswith("OPTIMIZE ")] == [
        "OPTIMIZE workspace.drugsafety360_bronze.adr_reference_snapshots"
    ]
    assert [cmd for cmd in commands if cmd.startswith("VACUUM ")] == [
        f"VACUUM {table} RETAIN 168 HOURS" for table in table_sizes
    ]


def _add_sources(runtime):
    adr_schema = T.StructType([
        T.StructField("Medicinal_Product", T.StringType()),
        T.StructField("Active_Substance", T.StringType()),
        T.StructField("Date_Of_Most_Recent_SPC", T.DateType()),
        T.StructField("Adverse_Drug_Reaction_Term", T.StringType()),
        T.StructField("MedDRA_PT_Text", T.StringType()),
        T.StructField("MedDRA_PT_Code", T.IntegerType()),
        T.StructField("MedDRA_SOC_Code", T.IntegerType()),
        T.StructField("Age_Group", T.StringType()),
        T.StructField("Gender", T.StringType()),
        T.StructField("Causality", T.StringType()),
        T.StructField("Frequency", T.StringType()),
        T.StructField("Is_Class_Warning", T.BooleanType()),
        T.StructField("Is_Clinical_Trial", T.BooleanType()),
        T.StructField("Is_Post_Marketing_Surveillance", T.BooleanType()),
    ])
    good = ("Drug A", "Active A", date(2016, 2, 3), "Nausea", "Nausea", 120, 100,
            "Unspecified", "Unspecified", "Established", "Common", False, True, False)
    other = ("Drug B", "Active B", date(2015, 1, 7), "Headache", "Headache", 121, 100,
             "Unspecified", "Unspecified", "Possible", "Rare", True, False, True)
    quarantine = ("", "Active C", date(2015, 1, 7), "Dizziness", "Dizziness", 122, 100,
                  "Unspecified", "Unspecified", "Possible", "Rare", False, False, True)
    runtime.tables[SOURCE + ".adverse_reaction_with_preferred_term_and_system_organ_class_codes"] = (
        runtime.session.createDataFrame([good, good, other, quarantine], adr_schema)
    )

    chem_schema = T.StructType([
        T.StructField("Unit_Id", T.IntegerType()),
        T.StructField("Chemical_Id", T.StringType()),
        T.StructField("Chemical_Name", T.StringType()),
        T.StructField("Disease_Id", T.StringType()),
        T.StructField("Disease_Name", T.StringType()),
        T.StructField("Patient_Relation_Type", T.StringType()),
        T.StructField("Patient_Relation_Type_Verification", T.StringType()),
        T.StructField("Is_Unit_Ambiguous", T.BooleanType()),
        T.StructField("Trusted_Judgements", T.IntegerType()),
    ])
    runtime.tables[SOURCE + ".chemicals_contributing_to_disease"] = (
        runtime.session.createDataFrame([(1, "C1", "Chemical1", "D1", "Disease1",
                                          "Direct", "No Relation", True, 3)], chem_schema)
    )

    narrative_schema = T.StructType([
        T.StructField("Unit_Id", T.IntegerType()),
        T.StructField("Patient_Relation_Type", T.StringType()),
        T.StructField("Patient_Relation_Description", T.StringType()),
        T.StructField("Is_Document_Ambiguous", T.BooleanType()),
        T.StructField("Document_Id", T.StringType()),
        T.StructField("Trusted_Judgements", T.IntegerType()),
    ])
    runtime.tables[SOURCE + ".drug_relationship_database"] = (
        runtime.session.createDataFrame([(2, "Personal", "No relation", False,
                                          "doc1", 5)], narrative_schema)
    )


@pytest.fixture(scope="module")
def spark_session():
    os.environ["SPARK_LOCAL_IP"] = "127.0.0.1"
    spark = (SparkSession.builder.master("local[2]")
             .appName("DrugSafety360 notebook integration tests")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.ui.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    yield spark
    spark.stop()


def _fresh_runtime(spark, monkeypatch):
    """Fresh synthetic catalog + writer interception scoped to ONE test."""
    runtime = _Runtime(spark)
    _add_sources(runtime)

    import gold_publication

    original_mode = DataFrameWriter.mode
    original_option = DataFrameWriter.option
    generation_transactions = set()

    def _record_option(self, key, value):
        if key == "txnAppId":
            self._synthetic_generation = value
        if key == "txnVersion":
            self._synthetic_version = value
        return original_option(self, key, value)

    def _merge(spark_runtime, gold, plan):
        table = f"{gold}.{gold_publication.MANIFEST}"
        active = gold_publication.read_head(spark_runtime, gold)
        if (active["release_id"] if active else None) != plan["gold_expected_head"]:
            raise RuntimeError("Gold publication was superseded.")
        values = (plan["gold_release_id"], plan["gold_expected_sequence"] + 1,
                  json.dumps(plan["gold_generations"]), plan["poll_id"], datetime.now(timezone.utc))
        frame = spark.createDataFrame([("active", "slot", *values), ("release", values[0], *values)],
                                      "kind string, id string, release_id string, sequence long,"
                                      "generations string, poll_id string, published_at timestamp")
        if table in runtime.tables:
            frame = frame.unionByName(runtime.tables[table].where("kind = 'release'"))
        runtime.tables[table] = frame

    monkeypatch.setattr(gold_publication, "atomic_merge", _merge)

    def _record_mode(self, save_mode):
        self._synthetic_save_mode = save_mode.lower()
        return original_mode(self, save_mode)

    def _save_to_synthetic_catalog(self, name, **kwargs):
        assert name.startswith("workspace.drugsafety360_"), f"Unexpected write: {name}"
        mode = getattr(self, "_synthetic_save_mode", "error")
        transaction = getattr(self, "_synthetic_generation", None)
        if transaction:
            transaction = (transaction, self._synthetic_version)
        if transaction in generation_transactions:
            return
        # Collect to remove lazy lineage. This is the only mock: actual Spark
        # expressions, groupBy, joins, filters and aggregates execute normally.
        rows = self._df.collect()
        frame = spark.createDataFrame(rows, schema=self._df.schema)
        if mode == "append" and name in runtime.tables:
            runtime.tables[name] = runtime.tables[name].unionByName(
                frame, allowMissingColumns=True
            )
        else:
            assert mode in ("append", "overwrite"), (name, mode)
            runtime.tables[name] = frame
        if transaction:
            generation_transactions.add(transaction)

    monkeypatch.setattr(DataFrameWriter, "option", _record_option)
    monkeypatch.setattr(DataFrameWriter, "mode", _record_mode)
    monkeypatch.setattr(DataFrameWriter, "saveAsTable", _save_to_synthetic_catalog)
    return runtime


def _run_end_to_end_sweep(runtime, spark):
    """Retained full end-to-end regression sweep: bronze→silver→gold→quality,
    idempotence, changed-snapshot versioning, fault injection and orphan
    handling, exactly as the former single scenario test."""
    if True:  # former end-to-end body; indentation kept
        _execute_notebook("00_source_preflight.py", runtime)
        _execute_notebook("01_bronze_ingest.py", runtime)
        bronze = "workspace.drugsafety360_bronze.adr_reference_snapshots"
        assert runtime.table(bronze).count() == 4
        assert runtime.table(bronze).select("_snapshot_id").distinct().count() == 1

        _execute_notebook("01_bronze_ingest.py", runtime)
        assert runtime.table(bronze).count() == 4
        assert runtime.table(bronze).select("_snapshot_id").distinct().count() == 1
        log = runtime.table("workspace.drugsafety360_ops.ingestion_log")
        assert log.count() == 6
        assert log.where("changed = true").count() == 3
        assert log.where("changed = false").count() == 3
        assert log.where("snapshot_id = 'unchanged'").count() == 0
        assert log.select("poll_run_id").distinct().count() == 2

        _execute_notebook("02_silver_standardize.py", runtime)
        valid = runtime.table("workspace.drugsafety360_silver.adr_reference_current")
        rejected = runtime.table("workspace.drugsafety360_silver.adr_reference_quarantine")
        assert valid.count() == 3
        assert rejected.count() == 1
        assert valid.where("product_name = 'Drug A'").count() == 2

        labels = runtime.table("workspace.drugsafety360_silver.narrative_labels_current")
        assert "Remarks_by_Patient" not in labels.columns
        chem = runtime.table("workspace.drugsafety360_silver.chemical_evidence_current")
        assert chem.first()["verified_relation"] == "No Relation"

        _execute_notebook("03_gold_analytics.py", runtime)
        gold = _candidate(runtime, "executive_metrics")
        row = gold.first()
        assert row["reference_rows"] == 3
        assert row["distinct_products"] == 2
        assert row["class_warning_rows"] == 1
        for mart in ("product_reference_summary", "product_reaction_associations",
                     "frequency_mix", "source_flags_mix", "chemical_evidence_summary",
                     "narrative_label_summary"):
            assert _candidate(runtime, mart).count() >= 1

        _execute_notebook("04_quality_gate.py", runtime)
        from gold_publication import read_head, published_mart
        original_release = read_head(runtime, TEST_GOLD)["release_id"]
        quality = runtime.table("workspace.drugsafety360_ops.quality_check_log")
        assert quality.count() >= 6
        assert quality.where("passed = false").count() == 0

        # A changed provider snapshot must append exactly one NEW ADR version,
        # update Silver current and Gold, and preserve earlier Bronze rows.
        source_name = SOURCE + ".adverse_reaction_with_preferred_term_and_system_organ_class_codes"
        existing_source = runtime.table(source_name)
        newer = spark.createDataFrame([
            ("Drug C", "Active C", date(2016, 5, 1), "Rash", "Rash", 122, 100,
             "Unspecified", "Unspecified", "Possible", "Uncommon", False, False, True)
        ], schema=existing_source.schema)
        runtime.tables[source_name] = existing_source.unionByName(newer)
        _execute_notebook("01_bronze_ingest.py", runtime)
        assert runtime.table(bronze).count() == 9  # first 4 rows + second 5-row snapshot
        assert runtime.table(bronze).select("_snapshot_id").distinct().count() == 2
        new_log = runtime.table("workspace.drugsafety360_ops.ingestion_log")
        assert new_log.count() == 9
        assert new_log.where("changed = true").count() == 4  # first 3 + changed ADR
        assert new_log.select("poll_run_id").distinct().count() == 3

        unaffected = {
            name: runtime.table(name) for name in (
                "workspace.drugsafety360_silver.chemical_evidence_current",
                "workspace.drugsafety360_silver.narrative_labels_current",
                "workspace.drugsafety360_gold.chemical_evidence_summary_generations",
                "workspace.drugsafety360_gold.narrative_label_summary_generations",
            )
        }
        _execute_notebook("02_silver_standardize.py", runtime)
        _execute_notebook("03_gold_analytics.py", runtime)
        assert all(runtime.table(name) is before for name, before in unaffected.items())
        updated = _candidate(runtime, "executive_metrics").first()
        assert updated["reference_rows"] == 4  # 5 source records less 1 quarantined
        assert updated["distinct_products"] == 3
        assert _published(runtime, "executive_metrics").first()["reference_rows"] == 3
        _execute_notebook("04_quality_gate.py", runtime)
        assert _published(runtime, "executive_metrics").first()["reference_rows"] == 4
        pinned = published_mart(runtime, TEST_GOLD, "executive_metrics", original_release)
        assert pinned.first()["reference_rows"] == 3
        quality = runtime.table("workspace.drugsafety360_ops.quality_check_log")
        assert quality.count() >= 12
        assert quality.where("passed = false").count() == 0

        # Fault injection: missing THIRD source after FIRST source changed must
        # prevent all earlier Bronze snapshot writes and any poll log append.
        source_table = SOURCE + ".adverse_reaction_with_preferred_term_and_system_organ_class_codes"
        old_source = runtime.table(source_table)
        extra_source_row = spark.createDataFrame([
            ("Drug D", "Active D", date(2016, 5, 2), "Fever", "Fever", 123, 100,
             "Unspecified", "Unspecified", "Possible", "Rare", False, False, True)
        ], schema=old_source.schema)
        runtime.tables[source_table] = old_source.unionByName(extra_source_row)
        missing_name = SOURCE + ".drug_relationship_database"
        saved_narrative = runtime.tables.pop(missing_name)
        bronze_rows_before = runtime.table(bronze).count()
        poll_rows_before = runtime.table("workspace.drugsafety360_ops.ingestion_log").count()
        try:
            with pytest.raises(RuntimeError, match="Bronze source preflight failed"):
                _execute_notebook("01_bronze_ingest.py", runtime)
        finally:
            runtime.tables[missing_name] = saved_narrative
            runtime.tables[source_table] = old_source
        assert runtime.table(bronze).count() == bronze_rows_before
        # Early-failure reporting (review round 2): the failed poll is logged
        # immediately, marked poll_complete=False so it can never be selected
        # by Silver or the quality gate.
        failed_log = runtime.table("workspace.drugsafety360_ops.ingestion_log")
        assert failed_log.count() == poll_rows_before + 1
        failed_row = failed_log.where("status = 'failed'").first()
        assert failed_row is not None
        assert failed_row["poll_complete"] is False
        assert failed_row["source_name"] == "narrative_labels"

        # Append an unlogged "newer" Bronze snapshot, as if a later
        # three-source poll failed before its final ingestion log append.
        # Silver MUST keep using the last committed poll's source IDs.
        before_orphan = runtime.table(bronze)
        orphan = (before_orphan.where("Medicinal_Product = 'Drug C'")
                  .withColumn("_snapshot_id", F.lit("UNCOMMITTED_ORPHAN"))
                  .withColumn("_captured_at", F.current_timestamp()))
        assert orphan.count() == 1
        runtime.tables[bronze] = before_orphan.unionByName(orphan)
        _execute_notebook("02_silver_standardize.py", runtime)
        accepted = runtime.table("workspace.drugsafety360_silver.adr_reference_current")
        assert accepted.count() == 4
        ids = [row[0] for row in accepted.select("source_snapshot_id").distinct().collect()]
        assert len(ids) == 1 and ids[0] != "UNCOMMITTED_ORPHAN"
        _execute_notebook("03_gold_analytics.py", runtime)
        _execute_notebook("04_quality_gate.py", runtime)
        assert _candidate(runtime, "executive_metrics").first()["reference_rows"] == 4

        # A same-size Silver table with the WRONG snapshot ID must fail.
        silver_name = "workspace.drugsafety360_silver.adr_reference_current"
        original_silver = runtime.table(silver_name)
        runtime.tables[silver_name] = original_silver.withColumn(
            "source_snapshot_id", F.lit("NOT_THE_COMMITTED_SNAPSHOT"))
        with pytest.raises(RuntimeError, match="silver_snapshot_adr_reference_0"):
            _execute_notebook("04_quality_gate.py", runtime)
        runtime.tables[silver_name] = original_silver

        # Fault injection: if one Gold mart is truncated, the quality Job MUST
        # record failed checks before raising, not give a false passing result.
        frequency_name = "workspace.drugsafety360_gold.frequency_mix_generations"
        frequency_before = runtime.table(frequency_name)
        runtime.tables[frequency_name] = frequency_before.where("frequency_category != 'Common'")
        with pytest.raises(RuntimeError, match="gold_frequency_mix_matches_silver"):
            _execute_notebook("04_quality_gate.py", runtime)
        quality = runtime.table("workspace.drugsafety360_ops.quality_check_log")
        assert quality.where("passed = false").count() >= 1
        runtime.tables[frequency_name] = frequency_before


@pytest.mark.integration
def test_end_to_end_sweep(spark_session, monkeypatch):
    """Focused tests isolate failures; this retained sweep proves the whole
    pipeline still behaves correctly across stages and fault injections."""
    runtime = _fresh_runtime(spark_session, monkeypatch)
    _run_end_to_end_sweep(runtime, spark_session)


# ---------------------------------------------------------------------------
# Focused integration tests (review remediation): each test builds a fresh
# synthetic catalog and executes only the notebooks it needs, so one early
# failure no longer masks later recovery checks. The scenario helper above is
# retained as the full end-to-end regression sweep.
# ---------------------------------------------------------------------------

_STAGE_STAGES = {
    "bronze": ["01_bronze_ingest.py"],
    "silver": ["01_bronze_ingest.py", "02_silver_standardize.py"],
    "gold": ["01_bronze_ingest.py", "02_silver_standardize.py", "03_gold_analytics.py"],
}


def _prepare(spark_session, monkeypatch, through):
    runtime = _fresh_runtime(spark_session, monkeypatch)
    _execute_notebook("00_source_preflight.py", runtime)
    for name in _STAGE_STAGES[through]:
        _execute_notebook(name, runtime)
    return runtime


@pytest.mark.integration
def test_source_preflight_fails_when_catalog_is_not_visible(spark_session):
    runtime = _Runtime(spark_session)
    with pytest.raises(RuntimeError, match="source catalog is not visible"):
        _execute_notebook("00_source_preflight.py", runtime)
    assert runtime.created_schemas == []


@pytest.mark.integration
def test_bronze_ingest_is_idempotent_on_unchanged_repoll(spark_session, monkeypatch):
    runtime = _prepare(spark_session, monkeypatch, "bronze")
    bronze = "workspace.drugsafety360_bronze.adr_reference_snapshots"
    assert runtime.table(bronze).count() == 4
    assert runtime.table(bronze).select("_snapshot_id").distinct().count() == 1
    _execute_notebook("01_bronze_ingest.py", runtime)
    assert runtime.table(bronze).count() == 4
    assert runtime.table(bronze).select("_snapshot_id").distinct().count() == 1
    log = runtime.table("workspace.drugsafety360_ops.ingestion_log")
    assert log.count() == 6
    assert log.where("changed = true").count() == 3
    assert log.where("changed = false").count() == 3
    assert log.where("snapshot_id = 'unchanged'").count() == 0
    assert log.select("poll_run_id").distinct().count() == 2
    # Explicit transaction flag: every logged poll row is a COMPLETED poll.
    assert log.where("poll_complete != true").count() == 0


@pytest.mark.integration
def test_silver_quarantines_invalid_rows_and_never_copies_patient_text(spark_session, monkeypatch):
    runtime = _prepare(spark_session, monkeypatch, "silver")
    valid = runtime.table("workspace.drugsafety360_silver.adr_reference_current")
    rejected = runtime.table("workspace.drugsafety360_silver.adr_reference_quarantine")
    assert valid.count() == 3
    assert rejected.count() == 1
    assert valid.where("product_name = 'Drug A'").count() == 2
    labels = runtime.table("workspace.drugsafety360_silver.narrative_labels_current")
    assert "Remarks_by_Patient" not in labels.columns
    chem = runtime.table("workspace.drugsafety360_silver.chemical_evidence_current")
    assert chem.first()["verified_relation"] == "No Relation"


@pytest.mark.integration
def test_gold_marts_reconcile_to_silver(spark_session, monkeypatch):
    runtime = _prepare(spark_session, monkeypatch, "gold")
    row = _candidate(runtime, "executive_metrics").first()
    assert row["reference_rows"] == 3
    assert row["distinct_products"] == 2
    assert row["class_warning_rows"] == 1
    for mart in ("product_reference_summary", "product_reaction_associations",
                 "frequency_mix", "source_flags_mix", "chemical_evidence_summary",
                 "narrative_label_summary"):
        assert _candidate(runtime, mart).count() >= 1


@pytest.mark.integration
def test_quality_gate_passes_on_a_healthy_poll(spark_session, monkeypatch):
    runtime = _prepare(spark_session, monkeypatch, "gold")
    _execute_notebook("04_quality_gate.py", runtime)
    quality = runtime.table("workspace.drugsafety360_ops.quality_check_log")
    assert quality.count() >= 6
    assert quality.where("passed = false").count() == 0
    names = {r["check_name"] for r in quality.select("check_name").collect()}
    assert "committed_poll_complete_flag" in names
    assert "uncommitted_bronze_snapshot_rows_ignored" in names


@pytest.mark.integration
def test_quality_revision_preserves_failure_retry_and_legacy_rows(spark_session, monkeypatch):
    """New evidence is versioned; retries cannot rewrite older or failed evidence."""
    from gold_publication import read_head
    from test_contract import quality_contract_revision

    runtime = _prepare(spark_session, monkeypatch, "gold")
    log_name = "workspace.drugsafety360_ops.quality_check_log"
    legacy = ("legacy", 3, True, datetime(2026, 1, 1), "legacy-poll", "legacy-release")
    old_columns = ["check_name", "observed", "passed", "run_at", "poll_id", "candidate_release_id"]
    runtime.tables[log_name] = spark_session.createDataFrame(
        [legacy], "check_name string, observed long, passed boolean, run_at timestamp,"
                  " poll_id string, candidate_release_id string")
    executive_table = f"{TEST_GOLD}.executive_metrics_generations"
    valid_executive = runtime.table(executive_table)
    runtime.tables[executive_table] = valid_executive.withColumn(
        "latest_snapshot_at", F.lit(None).cast("timestamp"))
    with pytest.raises(RuntimeError, match="gold_executive_metrics_content"):
        _execute_notebook("04_quality_gate.py", runtime)
    assert read_head(runtime, TEST_GOLD) is None
    failed_attempt = runtime.table(log_name)
    assert "quality_rule_revision" in failed_attempt.columns
    expected_revision = quality_contract_revision()
    failed_rows = failed_attempt.where("check_name <> 'legacy'").collect()
    assert len(failed_rows) == 33
    assert {row["quality_rule_revision"] for row in failed_rows} == {expected_revision}
    assert sum(not row["passed"] for row in failed_rows) == 1
    assert tuple(failed_attempt.where("check_name = 'legacy'").select(*old_columns).first()) == legacy
    assert failed_attempt.where("check_name = 'legacy'").first()["quality_rule_revision"] is None

    runtime.tables[executive_table] = valid_executive
    _execute_notebook("04_quality_gate.py", runtime)
    complete = runtime.table(log_name)
    assert read_head(runtime, TEST_GOLD) is not None
    assert complete.count() == 67  # legacy + failed 33 checks + successful 33 checks
    assert complete.exceptAll(failed_attempt).count() == 33
    assert failed_attempt.exceptAll(complete).count() == 0
    assert complete.where("passed = false").count() == 1
    assert complete.where("check_name <> 'legacy'").select("quality_rule_revision").distinct().first()[0] == expected_revision
    assert complete.where("check_name = 'legacy'").first()["quality_rule_revision"] is None


@pytest.mark.integration
def test_changed_snapshot_appends_new_bronze_version_and_refreshes_gold(spark_session, monkeypatch):
    runtime = _prepare(spark_session, monkeypatch, "gold")
    source_name = SOURCE + ".adverse_reaction_with_preferred_term_and_system_organ_class_codes"
    existing_source = runtime.table(source_name)
    newer = spark_session.createDataFrame([
        ("Drug C", "Active C", date(2016, 5, 1), "Rash", "Rash", 122, 100,
         "Unspecified", "Unspecified", "Possible", "Uncommon", False, False, True)
    ], schema=existing_source.schema)
    runtime.tables[source_name] = existing_source.unionByName(newer)
    _execute_notebook("01_bronze_ingest.py", runtime)
    bronze = "workspace.drugsafety360_bronze.adr_reference_snapshots"
    assert runtime.table(bronze).count() == 9  # first 4 rows + second 5-row snapshot
    assert runtime.table(bronze).select("_snapshot_id").distinct().count() == 2
    new_log = runtime.table("workspace.drugsafety360_ops.ingestion_log")
    # _prepare ran Bronze exactly once (1 poll = 3 log rows); this changed
    # re-poll adds one more poll (3 rows): 6 rows, 2 distinct poll IDs, and
    # 4 changed source rows (3 first-poll + ADR).
    assert new_log.count() == 6
    assert new_log.where("changed = true").count() == 4
    assert new_log.select("poll_run_id").distinct().count() == 2
    _execute_notebook("02_silver_standardize.py", runtime)
    _execute_notebook("03_gold_analytics.py", runtime)
    updated = _candidate(runtime, "executive_metrics").first()
    assert updated["reference_rows"] == 4  # 5 source records less 1 quarantined
    assert updated["distinct_products"] == 3


@pytest.mark.integration
def test_failed_third_source_prevents_all_bronze_writes(spark_session, monkeypatch):
    runtime = _prepare(spark_session, monkeypatch, "bronze")
    source_table = SOURCE + ".adverse_reaction_with_preferred_term_and_system_organ_class_codes"
    old_source = runtime.table(source_table)
    extra_source_row = spark_session.createDataFrame([
        ("Drug D", "Active D", date(2016, 5, 2), "Fever", "Fever", 123, 100,
         "Unspecified", "Unspecified", "Possible", "Rare", False, False, True)
    ], schema=old_source.schema)
    runtime.tables[source_table] = old_source.unionByName(extra_source_row)
    missing_name = SOURCE + ".drug_relationship_database"
    saved_narrative = runtime.tables.pop(missing_name)
    bronze_rows_before = runtime.table(
        "workspace.drugsafety360_bronze.adr_reference_snapshots").count()
    poll_rows_before = runtime.table("workspace.drugsafety360_ops.ingestion_log").count()
    try:
        with pytest.raises(RuntimeError, match="Bronze source preflight failed") as caught:
            _execute_notebook("01_bronze_ingest.py", runtime)
    finally:
        runtime.tables[missing_name] = saved_narrative
        runtime.tables[source_table] = old_source
    assert runtime.table(
        "workspace.drugsafety360_bronze.adr_reference_snapshots").count() == bronze_rows_before
    # Early-failure reporting (review round 2): the failed poll is logged
    # immediately, marked poll_complete=False so it can never be selected
    # by Silver or the quality gate.
    failed_log = runtime.table("workspace.drugsafety360_ops.ingestion_log")
    assert failed_log.count() == poll_rows_before + 1
    failed_row = failed_log.where("status = 'failed'").first()
    assert failed_row is not None
    assert failed_row["poll_complete"] is False
    assert failed_row["source_name"] == "narrative_labels"
    assert failed_row["error_message"] == "Bronze source preflight failed."
    assert missing_name not in "".join(traceback.format_exception(caught.value))


@pytest.mark.integration
def test_silver_ignores_uncommitted_orphan_snapshot(spark_session, monkeypatch):
    runtime = _prepare(spark_session, monkeypatch, "gold")
    bronze = "workspace.drugsafety360_bronze.adr_reference_snapshots"
    # Drug A is intentionally duplicated; use the single Drug B reference row.
    orphan = (runtime.table(bronze).where("Medicinal_Product = 'Drug B'")
              .withColumn("_snapshot_id", F.lit("UNCOMMITTED_ORPHAN"))
              .withColumn("_captured_at", F.current_timestamp()))
    # The orphan fixture selects the unique Drug B record, not duplicate Drug A.
    assert orphan.count() == 1
    runtime.tables[bronze] = runtime.table(bronze).unionByName(orphan)
    log_table = "workspace.drugsafety360_ops.ingestion_log"
    log = runtime.table(log_table)
    # A failed poll may know the staged ID. Its incomplete log must not
    # make the snapshot appear committed during orphan reconciliation.
    failed = (log.where("source_name = 'adr_reference'")
              .withColumn("poll_run_id", F.lit("FAILED_POLL"))
              .withColumn("snapshot_id", F.lit("UNCOMMITTED_ORPHAN"))
              .withColumn("poll_complete", F.lit(False)))
    runtime.tables[log_table] = log.unionByName(failed)
    _execute_notebook("02_silver_standardize.py", runtime)
    accepted = runtime.table("workspace.drugsafety360_silver.adr_reference_current")
    assert accepted.count() == 3
    ids = [r[0] for r in accepted.select("source_snapshot_id").distinct().collect()]
    assert len(ids) == 1 and ids[0] != "UNCOMMITTED_ORPHAN"
    # The informational orphan check must NOT fail the gate.
    _execute_notebook("03_gold_analytics.py", runtime)
    _execute_notebook("04_quality_gate.py", runtime)
    quality = runtime.table("workspace.drugsafety360_ops.quality_check_log")
    assert quality.where(
        "check_name = 'uncommitted_bronze_snapshot_rows_ignored' AND passed = true AND observed = 1"
    ).count() >= 1
    assert quality.where("passed = false").count() == 0


@pytest.mark.integration
def test_quality_gate_fails_on_wrong_snapshot_and_truncated_gold(spark_session, monkeypatch):
    runtime = _prepare(spark_session, monkeypatch, "gold")
    # A same-size Silver table with the WRONG snapshot ID must fail.
    silver_name = "workspace.drugsafety360_silver.adr_reference_current"
    original_silver = runtime.table(silver_name)
    runtime.tables[silver_name] = original_silver.withColumn(
        "source_snapshot_id", F.lit("NOT_THE_COMMITTED_SNAPSHOT"))
    with pytest.raises(RuntimeError, match="silver_snapshot_adr_reference_0"):
        _execute_notebook("04_quality_gate.py", runtime)
    runtime.tables[silver_name] = original_silver
    # Fault injection: one truncated Gold mart must record failed checks
    # before raising, not give a false passing result.
    frequency_name = "workspace.drugsafety360_gold.frequency_mix_generations"
    frequency_before = runtime.table(frequency_name)
    runtime.tables[frequency_name] = frequency_before.where("frequency_category != 'Common'")
    with pytest.raises(RuntimeError, match="gold_frequency_mix_matches_silver"):
        _execute_notebook("04_quality_gate.py", runtime)
    quality = runtime.table("workspace.drugsafety360_ops.quality_check_log")
    assert quality.where("passed = false").count() >= 1
    from gold_publication import read_head
    assert read_head(runtime, TEST_GOLD) is None


@pytest.mark.integration
def test_refresh_skips_unchanged_and_repairs_incomplete_downstream(spark_session, monkeypatch):
    from refresh_state import latest_state

    runtime = _prepare(spark_session, monkeypatch, "gold")
    _execute_notebook("04_quality_gate.py", runtime)
    preserved = {name: frame for name, frame in runtime.tables.items()
                 if "drugsafety360_silver." in name or "drugsafety360_gold." in name}

    _execute_notebook("01_bronze_ingest.py", runtime)
    _execute_notebook("02_silver_standardize.py", runtime)
    _execute_notebook("03_gold_analytics.py", runtime)
    status, plan = latest_state(runtime, "workspace.drugsafety360_ops")
    assert status == "started"
    assert plan["silver"] == plan["gold"] == []
    assert all(runtime.tables[name] is frame for name, frame in preserved.items())

    # Simulate a partial downstream failure between refresh intent and quality.
    # The same source IDs on the next poll must not cause a skip.
    frequency = "workspace.drugsafety360_gold.frequency_mix_generations"
    runtime.tables[frequency] = preserved[frequency].where("frequency_category != 'Common'")
    _execute_notebook("01_bronze_ingest.py", runtime)
    _execute_notebook("02_silver_standardize.py", runtime)
    _execute_notebook("03_gold_analytics.py", runtime)
    status, recovery = latest_state(runtime, "workspace.drugsafety360_ops")
    assert status == "started"
    assert recovery["snapshots"] == plan["snapshots"]
    assert set(recovery["gold"]) == set(recovery["silver"]) == set(recovery["snapshots"])
    assert _candidate(runtime, "frequency_mix").where("frequency_category = 'Common'").count() == 1
    _execute_notebook("04_quality_gate.py", runtime)
    assert latest_state(runtime, "workspace.drugsafety360_ops")[0] == "succeeded"


@pytest.mark.integration
@pytest.mark.parametrize(("table", "damage", "expected"), [
    ("chemical_evidence_current", "missing", ["chemical_annotations"]),
    ("chemical_evidence_current", "invalid_type", ["chemical_annotations"]),
    ("adr_reference_quarantine", "invalid_type", ["adr_reference"]),
    ("narrative_labels_current", "legacy_unsupported_name", ["narrative_labels"]),
    ("narrative_labels_current", "absent_table", ["narrative_labels"]),
    (None, None, []),
])
def test_unchanged_refresh_checks_silver_provenance_schema(spark_session, monkeypatch, table, damage, expected):
    import gold_publication
    from refresh_state import TRANSFORM_VERSIONS, refresh_plan

    snapshots = {source: f"{source}-snapshot" for source in (
        "adr_reference", "chemical_annotations", "narrative_labels")}
    runtime = _Runtime(spark_session)
    monkeypatch.setattr("gold_publication.read_head", lambda *_: {
        "release_id": "a" * 32, "sequence": 1,
        "generations": {mart: "a" * 32 for mart in gold_publication.MART_NAMES},
    })
    initial = spark_session.createDataFrame([], "source_snapshot_id string, source_record_hash string")
    for name in ("adr_reference_current", "adr_reference_quarantine", "chemical_evidence_current",
                 "narrative_labels_current"):
        runtime.tables[f"workspace.drugsafety360_silver.{name}"] = initial
    for mart in gold_publication.MART_NAMES:
        runtime.tables[f"workspace.drugsafety360_gold.{mart}_generations"] = initial
    if table:
        name = f"workspace.drugsafety360_silver.{table}"
        if damage == "missing":
            runtime.tables[name] = initial.drop("source_snapshot_id")
        elif damage == "invalid_type":
            runtime.tables[name] = initial.withColumn("source_record_hash", F.lit(5))
        elif damage == "legacy_unsupported_name":
            runtime.tables[name] = initial.withColumnRenamed("source_snapshot_id", "legacy_snapshot_id")
        else:
            del runtime.tables[name]
    # Legacy successful intents without a job_run_id still allow unchanged reuse.
    prior = ("succeeded", {"snapshots": snapshots, "versions": TRANSFORM_VERSIONS})
    plan = refresh_plan(runtime, "workspace", "repoll", snapshots, prior)
    assert plan["silver"] == plan["gold"] == expected


def test_transform_version_changes_only_the_affected_layer(monkeypatch):
    import refresh_state

    import gold_publication

    schema = T.StructType([T.StructField(name, T.StringType()) for name in (
        "source_snapshot_id", "source_record_hash")])
    runtime = SimpleNamespace(catalog=SimpleNamespace(tableExists=lambda _: True),
                              table=lambda _: SimpleNamespace(schema=schema))
    monkeypatch.setattr(gold_publication, "read_head", lambda *_: {
        "release_id": "a" * 32, "sequence": 1,
        "generations": {mart: "a" * 32 for mart in gold_publication.MART_NAMES},
    })
    snapshots = {name: f"{name}_snapshot" for name in refresh_state.SILVER_MARTS}
    previous = refresh_state.refresh_plan(runtime, "workspace", "first", snapshots, None)
    versions = {name: values.copy() for name, values in refresh_state.TRANSFORM_VERSIONS.items()}
    versions["chemical_annotations"]["gold"] = "2"
    monkeypatch.setattr(refresh_state, "TRANSFORM_VERSIONS", versions)
    current = refresh_state.refresh_plan(runtime, "workspace", "next", snapshots, ("succeeded", previous))
    assert current["silver"] == []
    assert current["gold"] == ["chemical_annotations"]


def test_gold_and_quality_reject_a_stale_silver_transform_plan(monkeypatch):
    import refresh_state

    plan = {"poll_id": "poll", "versions": {}}
    monkeypatch.setattr(refresh_state, "latest_state", lambda *_: ("started", plan))
    with pytest.raises(RuntimeError, match="Transformation versions changed"):
        refresh_state.started_plan(None, "ops")
    with pytest.raises(RuntimeError, match="Transformation versions changed"):
        refresh_state.plan_for_quality(None, "ops", "poll")


@pytest.mark.integration
def test_refresh_state_sequence_supersedes_timestamps_and_rejects_duplicate_head(spark_session):
    from refresh_state import latest_state

    runtime = _Runtime(spark_session)
    table = "workspace.drugsafety360_ops.refresh_state"
    fields = "poll_id string, status string, plan string, event_sequence long, timestamp_text string"
    state = spark_session.createDataFrame(
        [("old", "succeeded", '{"sequence":1,"poll_id":"old"}', 1, "2027-01-01 01:00:00"),
         ("new", "started", '{"sequence":2,"poll_id":"new"}', 2, "2026-01-01 01:00:00")],
        fields,
    ).withColumn("observed_at", F.col("timestamp_text").cast("timestamp")).drop("timestamp_text")
    runtime.tables[table] = state
    assert latest_state(runtime, "workspace.drugsafety360_ops") == ("started", {"sequence": 2, "poll_id": "new"})
    runtime.tables[table] = state.unionByName(state.where("event_sequence = 2"))
    with pytest.raises(RuntimeError, match="Conflicting"):
        latest_state(runtime, "workspace.drugsafety360_ops")


@pytest.mark.integration
@pytest.mark.parametrize("mutate_hash", [False, True])
def test_bronze_rejects_same_size_source_mutation_during_write(spark_session, monkeypatch, mutate_hash):
    runtime = _fresh_runtime(spark_session, monkeypatch)
    table = "workspace.drugsafety360_bronze.adr_reference_snapshots"
    save = DataFrameWriter.saveAsTable

    def changed_source(writer, name, **kwargs):
        if name == table:
            writer._df = writer._df.withColumn("Medicinal_Product", F.lit("Changed at write"))
            if mutate_hash:
                writer._df = writer._df.withColumn(
                    "_record_hash", F.sha2(F.concat(F.col("_record_hash"), F.lit("-changed")), 256))
        return save(writer, name, **kwargs)

    monkeypatch.setattr(DataFrameWriter, "saveAsTable", changed_source)
    with pytest.raises(RuntimeError, match="Source content changed before snapshot persistence"):
        _execute_notebook("01_bronze_ingest.py", runtime)
    assert runtime.table(table).count() == 4
    log = runtime.table("workspace.drugsafety360_ops.ingestion_log")
    failed = log.first()
    assert failed["snapshot_id"], "Persist the staged ID for a later recovery review."
    assert failed["poll_complete"] is False


@pytest.mark.integration
def test_bronze_rejects_selected_schema_change_without_writing(spark_session, monkeypatch):
    runtime = _prepare(spark_session, monkeypatch, "bronze")
    name = SOURCE + ".adverse_reaction_with_preferred_term_and_system_organ_class_codes"
    runtime.tables[name] = runtime.table(name).withColumn("MedDRA_PT_Code", F.col("MedDRA_PT_Code").cast("string"))
    bronze = "workspace.drugsafety360_bronze.adr_reference_snapshots"
    before = runtime.table(bronze)
    with pytest.raises(RuntimeError, match="Selected source schema changed"):
        _execute_notebook("01_bronze_ingest.py", runtime)
    assert runtime.table(bronze) is before
    log = runtime.table("workspace.drugsafety360_ops.ingestion_log")
    assert log.where("poll_complete = false").count() == 1


def test_native_gold_checks_reused_release_against_current_pointer(monkeypatch):
    import gold_publication

    release_id = "1" * 32
    generation_map = {mart: release_id for mart in gold_publication.MART_NAMES}
    plan = {"gold": [], "gold_expected_head": release_id, "gold_generations": generation_map,
            "gold_expected_sequence": 3}
    head = {"release_id": release_id, "generations": generation_map, "sequence": 3}
    monkeypatch.setattr(gold_publication, "read_head", lambda *_: head)
    gold_publication.activate_validated(None, TEST_GOLD, plan)
    monkeypatch.setattr(gold_publication, "read_head", lambda *_: {**head, "sequence": 4})
    with pytest.raises(RuntimeError, match="no longer matches the active release"):
        gold_publication.activate_validated(None, TEST_GOLD, plan)
    monkeypatch.setattr(gold_publication, "read_head", lambda *_: {**head, "release_id": "2" * 32})
    with pytest.raises(RuntimeError, match="no longer matches the active release"):
        gold_publication.activate_validated(None, TEST_GOLD, plan)


def test_native_gold_recovery_does_not_reactivate_a_superseded_receipt(monkeypatch):
    import gold_publication

    release_id = "1" * 32
    next_id = "2" * 32
    casts = {mart: release_id for mart in gold_publication.MART_NAMES}
    plan = {"gold": ["adr_reference"], "gold_release_id": release_id,
            "gold_generations": casts, "poll_id": "poll", "gold_expected_sequence": 2}
    stored = {"release_id": release_id, "poll_id": "poll", "generations": casts, "sequence": 3}

    def manifest(_, __, requested=None):
        return stored if requested else {**stored, "release_id": next_id}

    monkeypatch.setattr(gold_publication, "read_head", manifest)
    monkeypatch.setattr(gold_publication, "atomic_merge", lambda *_: pytest.fail("Replayed historical receipt."))
    with pytest.raises(RuntimeError, match="no longer matches the active release"):
        gold_publication.activate_validated(None, TEST_GOLD, plan)


@pytest.mark.integration
def test_native_gold_rejects_missing_pointer_with_retained_history(spark_session):
    import gold_publication

    runtime = _Runtime(spark_session)
    runtime.tables[f"{TEST_GOLD}.{gold_publication.MANIFEST}"] = spark_session.createDataFrame(
        [("release", "a" * 32, "a" * 32, 1, "{}", "poll", datetime(2026, 12, 17))],
        "kind string, id string, release_id string, sequence long, generations string, poll_id string, published_at timestamp",
    )
    with pytest.raises(RuntimeError, match="active pointer is missing"):
        gold_publication.read_head(runtime, TEST_GOLD)


@pytest.mark.integration
def test_bronze_rejects_corrupted_payload_with_unchanged_stored_hash(spark_session, monkeypatch):
    runtime = _prepare(spark_session, monkeypatch, "bronze")
    table = "workspace.drugsafety360_bronze.adr_reference_snapshots"
    runtime.tables[table] = runtime.table(table).withColumn("Medicinal_Product", F.lit("Corrupt fixture"))
    before = runtime.table(table)
    with pytest.raises(RuntimeError, match="Retained Bronze payload"):
        _execute_notebook("01_bronze_ingest.py", runtime)
    assert runtime.table(table) is before
    assert runtime.table("workspace.drugsafety360_ops.ingestion_log").where("poll_complete = false").count() == 1


@pytest.mark.integration
def test_quality_rejects_same_count_silver_hash_substitution(spark_session, monkeypatch):
    runtime = _prepare(spark_session, monkeypatch, "gold")
    table = "workspace.drugsafety360_silver.adr_reference_current"
    runtime.tables[table] = runtime.table(table).withColumn(
        "source_record_hash", F.lit("substituted_hash"))
    with pytest.raises(RuntimeError, match="bronze_silver_adr_reference_hash_mismatch"):
        _execute_notebook("04_quality_gate.py", runtime)
    assert runtime.table("workspace.drugsafety360_ops.quality_check_log").where(
        "check_name = 'bronze_silver_adr_reference_hash_mismatch' AND passed = false").count() == 1


def test_native_manifest_rejects_non_object_and_duplicate_json_keys():
    import gold_publication as gp
    generations = {mart: "a"*32 for mart in gp.MART_NAMES}
    row = {"release_id":"a"*32, "sequence":1, "poll_id":"poll",
           "generations":json.dumps(generations)}
    assert gp.parse_manifest(row)["generations"] == generations
    for payload in ("null", "[]", "{", json.dumps(generations)[:-1] + ',"executive_metrics":"' + "b"*32 + '"}'):
        with pytest.raises(RuntimeError, match="invalid generation"):
            gp.parse_manifest({**row, "generations":payload})


@pytest.mark.integration
def test_native_gold_active_pointer_requires_matching_receipt(spark_session):
    import gold_publication as gp
    runtime = _Runtime(spark_session)
    table = f"{TEST_GOLD}.{gp.MANIFEST}"
    identifier = "a"*32
    payload = json.dumps({mart: identifier for mart in gp.MART_NAMES})
    fields = "kind string, id string, release_id string, sequence long, generations string, poll_id string, published_at timestamp"
    published = datetime(2026, 12, 17)
    active = ("active", "slot", identifier, 1, payload, "poll", published)
    for rows in ([active], [active, ("release", identifier, identifier, 1, payload, "different", published)]):
        runtime.tables[table] = spark_session.createDataFrame(rows, fields)
        with pytest.raises(RuntimeError, match="matching immutable release receipt"):
            gp.read_head(runtime, TEST_GOLD)
    runtime.tables[table] = spark_session.createDataFrame(
        [active, ("release", identifier, identifier, 1, payload, "poll", published)], fields)
    assert gp.read_head(runtime, TEST_GOLD)["release_id"] == identifier
    receipt = ("release", identifier, *active[2:])
    foreign = ("active", "other", *active[2:])
    for rows in ([active, foreign, receipt], [foreign, receipt], [foreign]):
        runtime.tables[table] = spark_session.createDataFrame(rows, fields)
        with pytest.raises(RuntimeError, match="conflicting|invalid active pointer"):
            gp.read_head(runtime, TEST_GOLD)
        if receipt in rows:
            assert gp.read_head(runtime, TEST_GOLD, identifier)["release_id"] == identifier
    alias = ("release", "b" * 32, *active[2:])
    for rows in ([active, receipt, alias], [active, alias]):
        runtime.tables[table] = spark_session.createDataFrame(rows, fields)
        with pytest.raises(RuntimeError, match="matching immutable release receipt"):
            gp.read_head(runtime, TEST_GOLD)
        with pytest.raises(RuntimeError, match="conflicting"):
            gp.read_head(runtime, TEST_GOLD, identifier)


def test_refresh_state_rejects_inconsistent_identity_and_status():
    from refresh_state import parse_state
    row = {"status":"started", "poll_id":"poll", "plan":'{"poll_id":"poll"}'}
    assert parse_state(row) == ("started", {"poll_id":"poll"})
    for changed in ({"status":"unknown"}, {"plan":"null"}, {"plan":"{"},
                    {"plan":'{"poll_id":"other"}'}, {"poll_id":""}):
        with pytest.raises(RuntimeError):
            parse_state({**row, **changed})


@pytest.mark.parametrize("plan", [
    '{"poll_id":"other","poll_id":"poll"}',
    '{"poll_id":"poll","versions":{"silver":"a","silver":"b"}}',
])
def test_refresh_state_rejects_duplicate_json_keys(plan):
    from refresh_state import parse_state

    with pytest.raises(RuntimeError, match="Invalid refresh state plan"):
        parse_state({"status": "started", "poll_id": "poll", "plan": plan})


@pytest.mark.integration
def test_silver_ignores_structurally_complete_but_failed_poll(spark_session, monkeypatch):
    runtime = _prepare(spark_session, monkeypatch, "gold")
    log_table = "workspace.drugsafety360_ops.ingestion_log"
    log = runtime.table(log_table)
    malformed = (log.withColumn("poll_run_id", F.lit("FAILED_COMPLETE"))
                 .withColumn("status", F.lit("failed"))
                 .withColumn("poll_complete", F.lit(True))
                 .withColumn("checked_at", F.current_timestamp()))
    runtime.tables[log_table] = malformed
    with pytest.raises(RuntimeError, match="No completed three-source"):
        _execute_notebook("02_silver_standardize.py", runtime)
    with pytest.raises(RuntimeError, match="No completed three-source"):
        _execute_notebook("04_quality_gate.py", runtime)


@pytest.mark.integration
def test_orphan_snapshot_identity_is_scoped_to_source(spark_session, monkeypatch):
    runtime = _prepare(spark_session, monkeypatch, "gold")
    log = runtime.table("workspace.drugsafety360_ops.ingestion_log")
    other_id = log.where("source_name = 'chemical_annotations'").first()["snapshot_id"]
    name = "workspace.drugsafety360_bronze.adr_reference_snapshots"
    frame = runtime.table(name)
    orphan = frame.limit(1).withColumn("_snapshot_id", F.lit(other_id))
    runtime.tables[name] = frame.unionByName(orphan)
    _execute_notebook("04_quality_gate.py", runtime)
    quality = runtime.table("workspace.drugsafety360_ops.quality_check_log")
    assert quality.where("check_name = 'uncommitted_bronze_snapshot_rows_ignored' AND observed = 1").count() == 1

@pytest.mark.integration
def test_quality_rejects_normalized_payload_tampering_without_hash_change(spark_session, monkeypatch):
    runtime = _prepare(spark_session, monkeypatch, "gold")
    table = "workspace.drugsafety360_silver.adr_reference_current"
    runtime.tables[table] = runtime.table(table).withColumn("frequency_category", F.lit("tampered"))
    with pytest.raises(RuntimeError, match="bronze_silver_adr_reference_normalized_payload_mismatch"):
        _execute_notebook("04_quality_gate.py", runtime)
    log = runtime.table("workspace.drugsafety360_ops.quality_check_log")
    assert log.where("check_name = 'bronze_silver_adr_reference_normalized_payload_mismatch' AND passed = false").count() == 1
    assert log.where("check_name = 'bronze_silver_adr_reference_hash_mismatch' AND passed = true").count() == 1

    # A completed, failed gate provides per-source Silver evidence. Unlike
    # an interrupted gate, it should not rewrite healthy reference tables.
    from refresh_state import latest_state
    others = {key: frame for key, frame in runtime.tables.items()
              if key.endswith((".chemical_evidence_current", ".narrative_labels_current"))}
    assert len(others) == 2
    _execute_notebook("02_silver_standardize.py", runtime)
    status, plan = latest_state(runtime, "workspace.drugsafety360_ops")
    assert status == "started" and plan["silver"] == ["adr_reference"]
    assert set(plan["gold"]) == set(plan["snapshots"])
    assert all(runtime.tables[key] is frame for key, frame in others.items())
    assert runtime.table(table).where("frequency_category = 'tampered'").count() == 0
    _execute_notebook("03_gold_analytics.py", runtime)
    _execute_notebook("04_quality_gate.py", runtime)
    assert latest_state(runtime, "workspace.drugsafety360_ops")[0] == "succeeded"


@pytest.mark.integration
def test_partial_bronze_write_is_not_committed_and_retry_recovers(spark_session, monkeypatch):
    runtime = _fresh_runtime(spark_session, monkeypatch)
    adr = "workspace.drugsafety360_bronze.adr_reference_snapshots"
    chemical = "workspace.drugsafety360_bronze.chemical_annotations_snapshots"
    log_name = "workspace.drugsafety360_ops.ingestion_log"
    save = DataFrameWriter.saveAsTable

    def interrupt(writer, name, **kwargs):
        if name == chemical:
            raise RuntimeError("provider diagnostic contains a generated confidential value")
        return save(writer, name, **kwargs)

    with monkeypatch.context() as patcher:
        patcher.setattr(DataFrameWriter, "saveAsTable", interrupt)
        with pytest.raises(RuntimeError, match="Bronze snapshot processing failed") as caught:
            _execute_notebook("01_bronze_ingest.py", runtime)
    assert runtime.table(adr).count() > 0
    assert runtime.table(log_name).where("poll_complete = true").count() == 0
    failed = runtime.table(log_name).where("status = 'failed'").first()
    assert failed["error_message"] == "Bronze snapshot processing failed."
    assert "generated confidential value" not in "".join(traceback.format_exception(caught.value))
    _execute_notebook("01_bronze_ingest.py", runtime)
    committed = runtime.table(log_name).where("poll_complete = true")
    assert committed.count() == 3
    assert committed.select("poll_run_id").distinct().count() == 1
    _execute_notebook("02_silver_standardize.py", runtime)
    _execute_notebook("03_gold_analytics.py", runtime)
    _execute_notebook("04_quality_gate.py", runtime)
    quality = runtime.table("workspace.drugsafety360_ops.quality_check_log")
    assert quality.where("passed = false").count() == 0
def test_refresh_plan_rejects_incomplete_or_inconsistent_membership():
    from refresh_state import SILVER_MARTS, TRANSFORM_VERSIONS, validate_plan_membership, verify_transform_versions
    from gold_publication import GOLD_MARTS, MART_NAMES
    release = "a" * 32
    old = "b" * 32
    snapshots = {source: source + "_snapshot" for source in SILVER_MARTS}
    selected = ["adr_reference"]
    plan = {"poll_id": "fixture", "versions": TRANSFORM_VERSIONS,
            "snapshots": snapshots, "silver": selected, "gold": selected,
            "gold_release_id": release, "gold_expected_head": old, "gold_expected_sequence": 1,
            "gold_generations": {mart: release if mart in GOLD_MARTS["adr_reference"] else old
                                 for mart in MART_NAMES}}
    assert verify_transform_versions(plan) == plan
    for changed in ({"snapshots": {}}, {"snapshots": {**snapshots, "adr_reference": " "}},
                    {"gold": ["adr_reference", "adr_reference"]}, {"gold": []},
                    {"silver": ["unknown"]}, {"gold_expected_sequence": True},
                    {"gold_expected_head": None},
                    {"gold_generations": {**plan["gold_generations"], "executive_metrics": old}}):
        with pytest.raises(RuntimeError):
            validate_plan_membership({**plan, **changed})

@pytest.mark.integration
@pytest.mark.parametrize("mixed_schema", [False, True])
def test_legacy_refresh_state_rejects_ambiguous_head_and_missing_time(spark_session, mixed_schema):
    from refresh_state import latest_state

    runtime = _Runtime(spark_session)
    table = "workspace.drugsafety360_ops.refresh_state"
    fields = "poll_id string, status string, plan string, timestamp_text string"
    state = spark_session.createDataFrame([
        ("poll", "started", '{"poll_id":"poll","version":1}', "2026-01-01 01:00:00"),
        ("poll", "started", '{"poll_id":"poll","version":2}', "2026-01-01 01:00:00"),
    ], fields).withColumn("observed_at", F.col("timestamp_text").cast("timestamp")).drop("timestamp_text")
    if mixed_schema:
        state = state.withColumn("event_sequence", F.lit(None).cast("long"))
    runtime.tables[table] = state
    with pytest.raises(RuntimeError, match="Conflicting.*legacy"):
        latest_state(runtime, "workspace.drugsafety360_ops")
    runtime.tables[table] = state.limit(1).withColumn("observed_at", F.lit(None).cast("timestamp"))
    with pytest.raises(RuntimeError, match="lacks an observation timestamp"):
        latest_state(runtime, "workspace.drugsafety360_ops")
    runtime.tables[table] = state.where(F.col("plan").contains('"version":1'))
    assert latest_state(runtime, "workspace.drugsafety360_ops") == ("started", {"poll_id": "poll", "version": 1})

def test_native_gold_recovery_rejects_receipt_at_wrong_sequence(monkeypatch):
    import gold_publication

    release = "1" * 32
    generations = {mart: release for mart in gold_publication.MART_NAMES}
    plan = {"gold": ["adr_reference"], "gold_release_id": release, "poll_id": "poll",
            "gold_generations": generations, "gold_expected_sequence": 7}
    receipt = {"release_id": release, "poll_id": "poll", "generations": generations, "sequence": 9}
    monkeypatch.setattr(gold_publication, "read_head", lambda *_: receipt)
    monkeypatch.setattr(gold_publication, "atomic_merge", lambda *_: pytest.fail("Must not rewrite receipt."))
    with pytest.raises(RuntimeError, match="receipt does not match"):
        gold_publication.activate_validated(None, TEST_GOLD, plan)


@pytest.mark.integration
@pytest.mark.parametrize("damaged_at", [None, datetime(2000, 1, 1)])
def test_quality_rejects_wrong_executive_snapshot_freshness(spark_session, monkeypatch, damaged_at):
    """A correct row count must not authorize false source-freshness evidence."""
    from gold_publication import read_head

    runtime = _prepare(spark_session, monkeypatch, "gold")
    table = f"{TEST_GOLD}.executive_metrics_generations"
    runtime.tables[table] = runtime.table(table).withColumn(
        "latest_snapshot_at", F.lit(damaged_at).cast("timestamp"))
    with pytest.raises(RuntimeError, match="gold_executive_metrics_content"):
        _execute_notebook("04_quality_gate.py", runtime)
    assert read_head(runtime, TEST_GOLD) is None
    checks = runtime.table("workspace.drugsafety360_ops.quality_check_log")
    assert checks.where(
        "check_name = 'gold_executive_metrics_content' AND passed = false AND observed = 1"
    ).count() == 1


@pytest.mark.integration
def test_modern_poll_with_missing_completion_cannot_certify_any_layer(spark_session, monkeypatch):
    runtime = _fresh_runtime(spark_session, monkeypatch)
    log = "workspace.drugsafety360_ops.ingestion_log"
    rows = [("poll", source, "snapshot", 1, "succeeded", datetime(2026, 1, 1),
             None if source == "adr_reference" else True, "", "digest")
            for source in ("adr_reference", "chemical_annotations", "narrative_labels")]
    runtime.tables[log] = spark_session.createDataFrame(
        rows, "poll_run_id string, source_name string, snapshot_id string, source_rows long, "
        "status string, checked_at timestamp, poll_complete boolean, job_run_id string, source_schema_fingerprint string")
    for notebook in ("02_silver_standardize.py", "04_quality_gate.py"):
        with pytest.raises(RuntimeError, match="No completed three-source"):
            _execute_notebook(notebook, runtime)
    assert "workspace.drugsafety360_ops.refresh_state" not in runtime.tables


@pytest.mark.integration
@pytest.mark.parametrize("seq", [[1, 1, 2], [0, 1, 2], [-1, 1, 2]])
def test_corrupt_older_refresh_sequence_cannot_hide_under_newer_head(spark_session, seq):
    from refresh_state import latest_state

    runtime = _Runtime(spark_session)
    runtime.tables["ops.refresh_state"] = spark_session.createDataFrame(
        [("poll", "started", '{"poll_id":"poll"}', i, datetime(2026, 1, 1)) for i in seq],
        "poll_id string, status string, plan string, event_sequence long, observed_at timestamp")
    with pytest.raises(RuntimeError, match="Conflicting|Invalid"):
        latest_state(runtime, "ops")


@pytest.mark.integration
def test_legacy_and_modern_poll_eligibility(spark_session):
    from refresh_state import eligible_bronze_polls

    sources = ("adr_reference", "chemical_annotations", "narrative_labels")
    rows = [(poll, source, "id", 1, datetime(2026, 1, 1), flag, owner, fingerprint, status)
            for poll, flag, owner, fingerprint, status in (
                ("legacy", None, None, None, None), ("modern", True, "123", "hash", "succeeded"),
                ("job", None, "123", None, "succeeded"), ("manual", None, "", "hash", "succeeded"),
                ("missing-status", True, "123", "hash", None), ("invalid", False, None, None, None),
                (" ", True, "123", "hash", "succeeded"),
                ("mixed-owner", True, "123", "hash", "succeeded"),
                ("missing-owner", True, "123", "hash", "succeeded"),
                ("owner-malformed", True, " 123 ", "hash", "succeeded"),
                ("mixed-time", True, "123", "hash", "succeeded"))
            for source in sources]
    rows = [
        (*row[:4], datetime(2026, 1, 2), *row[5:]) if row[0] == "mixed-time" and row[1] == sources[0]
        else (*row[:6], "456", *row[7:]) if row[0] == "mixed-owner" and row[1] == sources[0]
        else (*row[:6], None, *row[7:]) if row[0] == "missing-owner" and row[1] == sources[0]
        else row
        for row in rows
    ]
    log = spark_session.createDataFrame(rows, "poll_run_id string, source_name string, snapshot_id string, "
        "source_rows long, checked_at timestamp, poll_complete boolean, job_run_id string, "
        "source_schema_fingerprint string, status string")
    assert {r.poll_run_id for r in eligible_bronze_polls(log).collect()} == {"legacy", "modern"}
    pre_flag = log.where("poll_run_id = 'legacy'").drop(
        "status", "poll_complete", "job_run_id", "source_schema_fingerprint")
    assert eligible_bronze_polls(pre_flag).first().poll_run_id == "legacy"


@pytest.mark.integration
def test_suppressed_competing_refresh_append_cannot_claim_success(spark_session, monkeypatch):
    import refresh_state

    runtime = _fresh_runtime(spark_session, monkeypatch)
    refresh_state.record_state(runtime, "workspace.drugsafety360_ops", "started", {"poll_id": "winner"})
    # Two writers observed the same prior high water mark. Simulate the
    # loser's stale read, with Delta transaction suppression in the adapter.
    monkeypatch.setattr(refresh_state, "checked_sequence", lambda _: 0)
    with pytest.raises(RuntimeError, match="suppressed"):
        refresh_state.record_state(runtime, "workspace.drugsafety360_ops", "started", {"poll_id": "loser"})
    assert runtime.table("workspace.drugsafety360_ops.refresh_state").select("poll_id").collect() == [("winner",)]


@pytest.mark.integration
def test_pinned_gold_read_requires_published_generation_before_user_filters(spark_session):
    import gold_publication as gp

    runtime = _Runtime(spark_session)
    release = "a" * 32
    manifest = json.dumps({mart: release for mart in gp.MART_NAMES})
    runtime.tables[f"{TEST_GOLD}.{gp.MANIFEST}"] = spark_session.createDataFrame(
        [("release", release, release, 1, manifest, "poll", datetime(2026, 12, 17))],
        "kind string, id string, release_id string, sequence long, generations string, poll_id string, published_at timestamp")
    schema = f"{gp.GENERATION_FIELD} string, reference_rows long"
    for mart in ("executive_metrics", "product_reference_summary"):
        table = gp.generation_table(TEST_GOLD, mart)
        runtime.tables[table] = spark_session.createDataFrame([("b" * 32, 10)], schema)
        with pytest.raises(RuntimeError, match="missing"):
            gp.published_mart(runtime, TEST_GOLD, mart, release)
        runtime.tables[table] = spark_session.createDataFrame([(release, 0)], schema)
        published = gp.published_mart(runtime, TEST_GOLD, mart, release)
        assert published.first()["reference_rows"] == 0
        assert published.where("reference_rows > 0").count() == 0
    runtime.tables[gp.generation_table(TEST_GOLD, "executive_metrics")] = spark_session.createDataFrame(
        [(release, 1), (release, 2)], schema)
    with pytest.raises(RuntimeError, match="ambiguous"):
        gp.published_mart(runtime, TEST_GOLD, "executive_metrics", release)


@pytest.mark.integration
@pytest.mark.parametrize("committed_before_error", [False, True])
def test_bronze_audit_failure_and_lost_ack_retry(spark_session, monkeypatch, committed_before_error):
    runtime = _fresh_runtime(spark_session, monkeypatch)
    log = "workspace.drugsafety360_ops.ingestion_log"
    adr = "workspace.drugsafety360_bronze.adr_reference_snapshots"
    save = DataFrameWriter.saveAsTable

    def interrupt(writer, name, **kwargs):
        if name != log:
            return save(writer, name, **kwargs)
        if committed_before_error:
            save(writer, name, **kwargs)
        raise RuntimeError("private generated diagnostic")

    with monkeypatch.context() as patcher:
        patcher.setattr(DataFrameWriter, "saveAsTable", interrupt)
        with pytest.raises(RuntimeError, match="committed poll audit write failed") as caught:
            _execute_notebook("01_bronze_ingest.py", runtime)
    assert "private generated diagnostic" not in "".join(traceback.format_exception(caught.value))
    assert (log in runtime.tables) is committed_before_error
    original_ids = {r[0] for r in runtime.table(adr).select("_snapshot_id").collect()}
    assert len(original_ids) == 1

    _execute_notebook("01_bronze_ingest.py", runtime)
    receipts = runtime.table(log)
    assert receipts.count() == (6 if committed_before_error else 3)
    assert receipts.where("poll_complete IS NOT TRUE OR status <> 'succeeded'").count() == 0
    accepted = {r[0] for r in receipts.where("source_name = 'adr_reference'").select("snapshot_id").collect()}
    assert len(accepted) == 1
    assert (accepted == original_ids) is committed_before_error
    assert runtime.table(adr).count() == (4 if committed_before_error else 8)
    _execute_notebook("02_silver_standardize.py", runtime)
    assert runtime.table("workspace.drugsafety360_silver.adr_reference_current").count() == 3


@pytest.mark.parametrize("notebook", [
    "02_silver_standardize.py", "03_gold_analytics.py", "04_quality_gate.py",
])
@pytest.mark.parametrize("context", ["job", "missing-value", "service-error"])
def test_missing_both_parameters_must_not_enable_interactive_repair(notebook, context):
    lookups = []

    def get(*, taskKey, key, default, debugValue):
        lookups.append((taskKey, key))
        if context == "service-error":
            raise RuntimeError("private service diagnostic")
        return default if context == "missing-value" else "aee26e90-1eea-4a51-948b-30fa23e4a89c"

    with pytest.raises(RuntimeError, match="interactive repair") as caught:
        _execute_notebook(notebook, None, task_values=SimpleNamespace(get=get))
    assert lookups == [("bronze_ingest", "committed_poll_id")]
    assert "private service diagnostic" not in "".join(traceback.format_exception(caught.value))


def test_interactive_repair_requires_debug_value_and_explicit_handoff_needs_no_lookup():
    from refresh_state import scheduled_handoff

    widgets = _Widgets("true")
    interactive = SimpleNamespace(widgets=widgets, jobs=SimpleNamespace(
        taskValues=SimpleNamespace(get=lambda **kwargs: kwargs["debugValue"])))
    assert scheduled_handoff(interactive) == ("", "")
    poll = "aee26e90-1eea-4a51-948b-30fa23e4a89c"
    widgets.values.update(job_run_id="123", bronze_poll_id=poll)
    assert scheduled_handoff(SimpleNamespace(widgets=widgets)) == ("123", poll)


@pytest.mark.integration
def test_publication_reader_rejects_inconsistent_publication_time(spark_session):
    import gold_publication as gp

    runtime = _Runtime(spark_session)
    table = f"{TEST_GOLD}.{gp.MANIFEST}"
    release = "d" * 32
    manifest = json.dumps(dict.fromkeys(gp.MART_NAMES, release))
    published = datetime(2026, 12, 17, 9, tzinfo=timezone.utc)
    fields = ("kind string, id string, release_id string, sequence long, generations string,"
              " poll_id string, published_at timestamp")
    identity = (release, 1, manifest, "poll")
    pointer = ("active", "slot", *identity, published)
    receipt = ("release", release, *identity, published)
    runtime.tables[table] = spark_session.createDataFrame(
        [pointer, (*receipt[:-1], published.replace(microsecond=1))], fields)
    with pytest.raises(RuntimeError, match="matching immutable release receipt"):
        gp.read_head(runtime, TEST_GOLD)
    # Explicitly pinned historical consumers may read a valid receipt independently.
    assert gp.read_head(runtime, TEST_GOLD, release)["release_id"] == release

    for rows, pin in (([(*pointer[:-1], None), receipt], None), ([(*receipt[:-1], None)], release)):
        runtime.tables[table] = spark_session.createDataFrame(rows, fields)
        with pytest.raises(RuntimeError, match="publication timestamp"):
            gp.read_head(runtime, TEST_GOLD, pin)
    valid = spark_session.createDataFrame([pointer, receipt], fields)
    for damaged in (valid.drop("published_at"), valid.withColumn("published_at", F.lit("2026-12-17"))):
        runtime.tables[table] = damaged
        with pytest.raises(RuntimeError, match="publication timestamp"):
            gp.read_head(runtime, TEST_GOLD)


@pytest.mark.integration
def test_valid_adr_hidden_in_quarantine_blocks_consistent_but_incomplete_gold(spark_session, monkeypatch):
    from gold_publication import read_head
    from refresh_state import latest_state

    runtime = _prepare(spark_session, monkeypatch, "silver")
    current = "workspace.drugsafety360_silver.adr_reference_current"
    quarantine = "workspace.drugsafety360_silver.adr_reference_quarantine"
    valid = runtime.table(current)
    # Move both legitimate duplicate records without changing the combined
    # payload, row count, hashes or snapshot IDs. Gold now agrees with Silver.
    hidden = valid.where("product_name = 'Drug A'").withColumn("quality_error", F.lit(""))
    runtime.tables[current] = valid.where("product_name <> 'Drug A'")
    runtime.tables[quarantine] = runtime.table(quarantine).unionByName(hidden)
    _execute_notebook("03_gold_analytics.py", runtime)
    assert _candidate(runtime, "executive_metrics").first()["reference_rows"] == 1
    with pytest.raises(RuntimeError, match="bronze_silver_adr_reference_normalized_payload_mismatch"):
        _execute_notebook("04_quality_gate.py", runtime)
    assert read_head(runtime, TEST_GOLD) is None
    status, plan = latest_state(runtime, "workspace.drugsafety360_ops")
    assert status == "quality_failed"
    assert set(plan["verified_silver"]) == {"chemical_annotations", "narrative_labels"}


@pytest.mark.integration
def test_null_executive_count_preserves_failed_gate_receipt(spark_session, monkeypatch):
    from gold_publication import read_head
    runtime = _prepare(spark_session, monkeypatch, "gold")
    table = f"{TEST_GOLD}.executive_metrics_generations"
    runtime.tables[table] = runtime.table(table).withColumn("reference_rows", F.lit(None).cast("long"))
    with pytest.raises(RuntimeError, match="gold_executive_matches_silver"):
        _execute_notebook("04_quality_gate.py", runtime)
    assert read_head(runtime, TEST_GOLD) is None
    log = runtime.table("workspace.drugsafety360_ops.quality_check_log")
    assert log.where("check_name = 'gold_executive_matches_silver' AND passed = false AND observed IS NULL").count() == 1


@pytest.mark.integration
def test_gold_staging_preserves_published_generations_and_inherited_identity(spark_session, monkeypatch):
    import gold_publication as gp
    import refresh_state

    runtime = _Runtime(spark_session)
    older, active, fresh = ("1" * 32, "2" * 32, "3" * 32)
    fields = ("kind string, id string, release_id string, sequence long, generations string,"
              " poll_id string, published_at timestamp")
    published = datetime(2026, 12, 17, 9, tzinfo=timezone.utc)
    previous = dict.fromkeys(gp.MART_NAMES, active)
    current = (active, 2, json.dumps(previous), "previous", published)
    runtime.tables[f"{TEST_GOLD}.{gp.MANIFEST}"] = spark_session.createDataFrame([
        ("release", older, older, 1, json.dumps(dict.fromkeys(gp.MART_NAMES, older)), "first", published),
        ("active", "slot", *current), ("release", active, *current),
    ], fields)
    source = "narrative_labels"
    mart, = gp.GOLD_MARTS[source]
    plan = {"poll_id": "current", "versions": refresh_state.TRANSFORM_VERSIONS,
            "snapshots": {key: key + "_snapshot" for key in gp.GOLD_MARTS},
            "silver": [], "gold": [source], "gold_expected_head": active, "gold_expected_sequence": 2,
            "gold_release_id": fresh, "gold_generations": {**previous, mart: fresh}}
    selected = dict(plan)
    monkeypatch.setattr(refresh_state, "latest_state", lambda *_: ("started", selected))

    # A bad plan must fail before CREATE SCHEMA or any Silver read.
    for changed in (
        {"gold_release_id": older, "gold_generations": {**previous, mart: older}},
        {"gold_expected_head": older, "gold_expected_sequence": 1},
        {"gold_generations": {**plan["gold_generations"], "executive_metrics": older}},
        {"gold": list(gp.GOLD_MARTS), "gold_release_id": active, "gold_generations": previous},
        {"gold_expected_head": None, "gold_expected_sequence": 0},
    ):
        selected = {**plan, **changed}
        with pytest.raises(RuntimeError, match="Gold (staging|generation|publication)"):
            _execute_notebook("03_gold_analytics.py", runtime)
        assert runtime.created_schemas == []

    # Lost acknowledgement after activation can lead to a retry of a completed
    # generation. Quality still owns the final check, no mart may be restaged.
    selected = {**plan, "gold": list(gp.GOLD_MARTS), "gold_release_id": active,
                "gold_generations": previous, "poll_id": "previous",
                "gold_expected_head": older, "gold_expected_sequence": 1}
    _execute_notebook("03_gold_analytics.py", runtime)
    assert runtime.created_schemas == []
    assert selected["gold"] == list(gp.GOLD_MARTS)

    # An active release can legitimately inherit a mart from an older
    # release. Loss of the older receipt must not free that generation ID.
    inherited = {**previous, mart: older}
    current = (active, 2, json.dumps(inherited), "previous", published)
    runtime.tables[f"{TEST_GOLD}.{gp.MANIFEST}"] = spark_session.createDataFrame([
        ("active", "slot", *current), ("release", active, *current),
    ], fields)
    selected = {**plan, "gold_release_id": older, "gold_generations": inherited}
    with pytest.raises(RuntimeError, match="reuse an active Gold generation"):
        _execute_notebook("03_gold_analytics.py", runtime)
    assert runtime.created_schemas == []
    assert gp.staging_plan(runtime, TEST_GOLD, plan) == plan
