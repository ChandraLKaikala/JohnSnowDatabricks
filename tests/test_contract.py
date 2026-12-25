from pathlib import Path
import ast
import re

import yaml

ROOT = Path(__file__).resolve().parents[1]
EXPECTED_SOURCE = "john_snow_labs_adverse_drug_and_product_reaction"
NOTEBOOKS = [
    "00_source_preflight.py", "00_workspace_readonly_audit.py", "01_bronze_ingest.py",
    "02_silver_standardize.py", "03_gold_analytics.py", "04_quality_gate.py",
    "05_maintenance.py"
]
def test_notebooks_parse_and_have_cells():
    for name in NOTEBOOKS:
        path = ROOT / "src" / name
        source = path.read_text(encoding="utf-8")
        assert source.startswith("# Databricks notebook source")
        assert source.count("# COMMAND ----------") >= 3
        assert "# MAGIC %md" in source
        ast.parse(source, filename=str(path))
def test_asset_bundle_references():
    bundle = yaml.safe_load((ROOT / "databricks.yml").read_text())
    job = yaml.safe_load((ROOT / "resources/job.yml").read_text())["resources"]["jobs"]["drugsafety360_refresh"]
    assert bundle["bundle"]["name"] == "drugsafety360_jsl"
    deployment_root = bundle["targets"]["dev"]["workspace"]["root_path"]
    assert "/.bundle/" in deployment_root
    assert "/DrugSafety360/.bundle/" not in deployment_root
    assert job["max_concurrent_runs"] == 1
    assert job["schedule"]["pause_status"] == "UNPAUSED"
    assert {p["name"]: p["default"] for p in job["parameters"]}["marketplace_use_authorized"] == "false"
    assert "resources" not in bundle["targets"]["dev"]
    experimental = bundle["targets"]["free"]["resources"]["jobs"]["drugsafety360_refresh"]
    assert experimental == {"schedule": {"pause_status": "PAUSED"}}
    for task in job["tasks"]:
        if "condition_task" in task:
            continue
        assert (ROOT / "resources" / task["notebook_task"]["notebook_path"]).resolve().is_file()
def test_bundle_has_dev_and_free_targets():
    # Free Edition second target, same pattern as retail-ai-free-edition:
    # development mode, same root_path pattern, dev stays the default so the
    # deployed [dev lokeshchandra_kaikala] drugsafety360_refresh job is
    # unaffected. Nothing here changes the job definition (resources/job.yml).
    bundle = yaml.safe_load((ROOT / "databricks.yml").read_text())
    targets = bundle["targets"]
    assert set(targets) >= {"dev", "free"}
    assert targets["dev"].get("default") is True
    assert targets["dev"]["mode"] == "development"
    assert targets["free"]["mode"] == "development"
    assert "default" not in targets["free"]
    for name in ("dev", "free"):
        root_path = targets[name]["workspace"]["root_path"]
        assert "/.bundle/" in root_path
        assert "${bundle.target}" in root_path
        assert "/DrugSafety360/.bundle/" not in root_path
def test_quality_schema_absence_is_by_design():
    # The quality gate writes to workspace.drugsafety360_ops.quality_check_log;
    # there is deliberately no drugsafety360_quality schema, and no code may
    # reference one. Both docs must say so explicitly.
    quality = (ROOT / "src/04_quality_gate.py").read_text()
    assert "drugsafety360_ops" in quality
    assert "quality_check_log" in quality
    assert "drugsafety360_quality" not in quality
    for path in list((ROOT / "src").glob("*.py")) + list((ROOT / "sql").glob("*.sql")):
        assert "drugsafety360_quality" not in path.read_text(encoding="utf-8"), path
    for doc in ("README.md", "docs/ARCHITECTURE.md"):
        text = (ROOT / doc).read_text(encoding="utf-8")
        assert "drugsafety360_quality" in text
        assert "BY DESIGN" in text
        assert "drugsafety360_ops.quality_check_log" in text
def test_job_has_an_authorization_gate_before_its_five_processing_tasks():
    job = yaml.safe_load((ROOT / "resources/job.yml").read_text())["resources"]["jobs"]["drugsafety360_refresh"]
    assert job["max_concurrent_runs"] == 1
    task_keys = [task["task_key"] for task in job["tasks"]]
    assert task_keys == [
        "check_marketplace_authorization", "marketplace_processing_allowed", "bronze_ingest", "silver_standardize", "gold_analytics",
        "quality_gate", "maintenance",
    ]
    depends = {task["task_key"]: [d["task_key"] for d in task.get("depends_on", [])] for task in job["tasks"]}
    assert depends["marketplace_processing_allowed"] == ["check_marketplace_authorization"]
    assert job["tasks"][1]["condition_task"] == {
        "op": "EQUAL_TO",
        "left": "{{tasks.check_marketplace_authorization.values.authorized}}",
        "right": "true",
    }
    assert job["tasks"][2]["depends_on"] == [{"task_key": "marketplace_processing_allowed", "outcome": "true"}]
    assert depends["silver_standardize"] == ["bronze_ingest"]
    assert depends["gold_analytics"] == ["silver_standardize"]
    assert depends["quality_gate"] == ["gold_analytics"]
    assert depends["maintenance"] == ["quality_gate"]
    maintenance = job["tasks"][-1]
    assert maintenance["max_retries"] == 0
    assert maintenance["notebook_task"]["notebook_path"] == "../src/05_maintenance.py"
    assert maintenance["notebook_task"]["base_parameters"]["target_catalog"] == "${var.target_catalog}"
    assert all(task.get("run_if", "ALL_SUCCESS") == "ALL_SUCCESS" for task in job["tasks"])
def test_release_guard_rejects_the_wrong_branch_and_downstream_bypass(monkeypatch):
    import runpy
    import pytest

    monkeypatch.syspath_prepend(str(ROOT / ".github"))
    check = runpy.run_path(str(ROOT / ".github/databricks_release_check.py"))["check_scheduled_authorization"]
    job = yaml.safe_load((ROOT / "resources/job.yml").read_text())["resources"]["jobs"]["drugsafety360_refresh"]
    check(job)
    bronze = job["tasks"][2]
    bronze["depends_on"][0]["outcome"] = "false"
    with pytest.raises(SystemExit, match="Unsafe provider task dependency"):
        check(job)
    bronze["depends_on"][0]["outcome"] = "true"
    job["tasks"][-1]["run_if"] = "ALL_DONE"
    with pytest.raises(SystemExit, match="Unsafe provider task dependency"):
        check(job)

def test_source_is_real_and_privacy_is_preserved():
    bronze = (ROOT / "src/01_bronze_ingest.py").read_text()
    assert EXPECTED_SOURCE in bronze
    assert "Remarks_by_Patient" not in bronze
    assert "Form_Sentence" not in bronze
    assert "Clinical_Study_Id" not in bronze
    assert "drugsafety360_bronze" in bronze
    assert "drugsafety360_ops" in bronze
def test_notebooks_avoid_unsupported_spark_cache_ops():
    # Databricks serverless rejects Spark .cache()/.persist()/.unpersist() on serverless
    # compute (CACHE_REQUIRES_NEWER_CLIENT_ON_SERVERLESS_GC, SQLSTATE 0A000). A bronze
    # re-run failed on 2026-11-05 because of .cache(); forbid these calls in all
    # notebooks. Detection walks the AST so comments/docs that merely mention the
    # APIs do not trigger the check.
    for name in NOTEBOOKS:
        source = (ROOT / "src" / name).read_text(encoding="utf-8")
        for node in ast.walk(ast.parse(source)):
            if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
                    and node.func.attr in ("cache", "persist", "unpersist")):
                raise AssertionError(
                    f"{name} uses forbidden Spark cache op at line {node.lineno}: "
                    f".{node.func.attr}()")
def test_cleanup_notebook_never_modifies_workspace():
    audit = (ROOT / "src/00_workspace_readonly_audit.py").read_text()
    for prohibited in ("workspace.delete(", "workspace.move(", "workspace.import_(", "workspace.mkdirs(", "workspace.export("):
        assert prohibited not in audit
def test_documentation_and_no_secrets():
    for path in ("PRESENTATION.md", "docs/CELL_BY_CELL.md", "docs/ARCHITECTURE.md", "docs/DEPLOYMENT_GUIDE.md"):
        assert (ROOT / path).is_file()
    # Review round 2: asserting on ONE hardcoded example string gives false
    # confidence (the string can never appear in the repo). Scan every text
    # asset for REALISTIC credential/token shapes instead.
    token_patterns = [
        r"dapi[0-9a-f]{28,}",           # Databricks PAT
        r"jdbc:postgresql://[^\s]*:[^\s*@]+@",  # URL-embedded password
        r"(?i)(api[_-]?key|secret[_-]?access[_-]?key)\s*[:=]\s*['\"][^'\"]{8,}",
        r"AKIA[0-9A-Z]{16}",             # AWS access key id
        r"-----BEGIN (?:RSA |EC )?PRIVATE KEY-----",
    ]
    for path in ROOT.rglob("*"):
        if path.is_file() and path.suffix in (".py", ".yml", ".yaml", ".md", ".sql"):
            content = path.read_text(encoding="utf-8")
            for pattern in token_patterns:
                assert not re.search(pattern, content), \
                    f"{path}: content matches credential pattern {pattern!r}"
def test_post_deployment_sql_is_read_only():
    sql = (ROOT / "sql/post_deployment_validation.sql").read_text(encoding="utf-8").upper()
    assert "DRUGSAFETY360_GOLD.EXECUTIVE_METRICS" in sql
    assert "QUALITY_CHECK_LOG" in sql
    for prefix in ("DROP ", "DELETE FROM ", "TRUNCATE ", "ALTER TABLE ", "INSERT INTO "):
        assert prefix not in sql
def test_reliability_contract_is_documented_and_enabled():
    bronze = (ROOT / 'src/01_bronze_ingest.py').read_text()
    quality = (ROOT / 'src/04_quality_gate.py').read_text()
    assert 'poll_run_id' in bronze and 'poll_run_id' in quality
    assert bronze.index('raw.limit(1).count() < 1') < bronze.index('CREATE SCHEMA IF NOT EXISTS')
    assert 'bronze_silver_' in quality
    assert 'silver_snapshot_' in quality
    silver = (ROOT / 'src/02_silver_standardize.py').read_text()
    assert 'committed_poll_id' in silver and 'active_ids' in silver
    assert 'source_snapshot_id' in silver and 'source_snapshot_id' in quality
    # Explicit transaction flag on the ingestion log + quality-side check.
    assert 'poll_complete' in bronze and 'committed_poll_complete_flag' in quality
    for mart in ('product_reference_summary', 'product_reaction_associations',
                 'frequency_mix', 'source_flags_mix', 'chemical_evidence_summary',
                 'narrative_label_summary'):
        assert mart in quality
def test_notebooks_pin_utc_timezone_and_normalize_types():
    # Review remediation: pin the structural guarantees that the behavioral
    # Spark tests in tests/test_spark_pipeline.py rely on. These checks read
    # constant VALUES from the AST instead of substrings, so a renamed
    # comment or string cannot fake a pass.
    for name in ("01_bronze_ingest.py", "02_silver_standardize.py",
                 "03_gold_analytics.py", "04_quality_gate.py", "05_maintenance.py"):
        tree = ast.parse((ROOT / "src" / name).read_text(encoding="utf-8"))
        # Assert the (key, value) PAIR, not just that the key is mentioned:
        # a conf.set('spark.sql.session.timeZone', 'Europe/Paris') or a key
        # in a comment must not pass (review round 2).
        utc_sets = [node for node in ast.walk(tree)
                    if isinstance(node, ast.Call)
                    and isinstance(node.func, ast.Attribute)
                    and node.func.attr == "set" and len(node.args) >= 2
                    and isinstance(node.args[0], ast.Constant)
                    and node.args[0].value == "spark.sql.session.timeZone"]
        assert utc_sets, f"{name} never sets spark.sql.session.timeZone"
        for call in utc_sets:
            value = call.args[1].value if isinstance(call.args[1], ast.Constant) else None
            assert isinstance(call.args[1], ast.Constant) and value == "UTC", \
                f"{name} must pin spark.sql.session.timeZone to the literal 'UTC' (found {value!r})"
    silver = ast.parse((ROOT / "src/02_silver_standardize.py").read_text(encoding="utf-8"))
    casts = [node.args[0].value for node in ast.walk(silver)
             if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)
             and node.func.attr == "cast" and node.args
             and isinstance(node.args[0], ast.Constant)]
    assert "boolean" in casts and "date" in casts and "string" in casts, \
        "Silver no longer normalizes flag/date/code column types explicitly"
def test_maintenance_notebook_only_touches_owned_tables():
    maintenance = (ROOT / "src/05_maintenance.py").read_text()
    assert "Only target_catalog=workspace is allowed" in maintenance
    assert "OPTIMIZE" in maintenance and "VACUUM" in maintenance
    assert "RETAIN 168 HOURS" in maintenance
    assert "RETAIN 7 DAYS" not in maintenance, "Databricks VACUUM only accepts RETAIN <n> HOURS, not DAYS"
    for table in ("drugsafety360_bronze", "drugsafety360_silver", "drugsafety360_gold"):
        assert table in maintenance
    assert "john_snow_labs" not in maintenance
    assert "careflow360" not in maintenance.lower()
    assert "retail_" not in maintenance
    sql = (ROOT / "sql/maintenance.sql").read_text()
    assert "DESCRIBE DETAIL workspace.drugsafety360_gold.executive_metrics_generations" in sql
    assert "DESCRIBE DETAIL workspace.drugsafety360_gold.narrative_label_summary_generations" in sql
    statements = [line.strip() for line in sql.splitlines()
                  if line.strip() and not line.lstrip().startswith("--")]
    assert len(statements) == 14 and all(line.startswith("DESCRIBE DETAIL ") for line in statements)
    assert "RETAIN 7 DAYS" not in sql, "Databricks VACUUM only accepts RETAIN <n> HOURS, not DAYS"
    assert "RETAIN 168 HOURS" not in sql
    # Count OPTIMIZE/VACUUM STATEMENTS (one per owned table), not raw
    # substrings: only lines starting with the keyword (after stripping
    # leading whitespace) are statements; "-- ..." comment lines never
    # start with the keyword, so they are excluded either way.
    statements = [line.strip() for line in sql.splitlines()]
    assert sum(1 for line in statements if line.startswith("OPTIMIZE")) == 0
    assert sum(1 for line in statements if line.startswith("VACUUM")) == 0


def fingerprint_ast(node):
    if isinstance(node, ast.AST):
        return {
            "type": node.__class__.__name__,
            **{name: fingerprint_ast(value) for name, value in ast.iter_fields(node)
               if name != "type_params" or value},
        }
    if isinstance(node, list):
        return [fingerprint_ast(item) for item in node]
    return node


def transform_contract_versions():
    import hashlib
    import json

    sources = ("adr_reference", "chemical_annotations", "narrative_labels")
    layers = {
        "silver": ("02_silver_standardize.py", {"latest", "clean", "publish"}),
        "gold": ("03_gold_analytics.py", {"publish"}),
    }
    expected = {source: {} for source in sources}
    for layer, (file_name, helper_names) in layers.items():
        notebook = ast.parse((ROOT / "src" / file_name).read_text())
        helpers = [node for node in notebook.body
                   if isinstance(node, ast.FunctionDef) and node.name in helper_names]
        assert {node.name for node in helpers} == helper_names
        for source in sources:
            condition = ast.parse(f'{source!r} in plan[{layer!r}]', mode="eval").body
            body = [item for node in notebook.body if isinstance(node, ast.If)
                    and ast.dump(node.test) == ast.dump(condition) for item in node.body]
            assert body, (source, layer)
            tree = ast.Module(body=[*helpers, *body], type_ignores=[])
            canonical = json.dumps(fingerprint_ast(tree), sort_keys=True, separators=(",", ":"))
            expected[source][layer] = hashlib.sha256(canonical.encode()).hexdigest()
    return expected


def test_transform_contract_versions_match_each_source_and_layer():
    """Fail CI when a transformation changes without refreshing its contract ID."""
    state = ast.parse((ROOT / "src/refresh_state.py").read_text())
    assignment = next(
        node for node in state.body if isinstance(node, ast.Assign)
        and any(isinstance(target, ast.Name) and target.id == "TRANSFORM_VERSIONS"
                for target in node.targets)
    )
    recorded = ast.literal_eval(assignment.value)
    expected = transform_contract_versions()
    assert recorded == expected, f"Refresh TRANSFORM_VERSIONS with {expected!r}"


def quality_contract_revision(source=None, *, receipt_source=None):
    """Bind quality evidence to executable policy, excluding only its own ID."""
    import hashlib
    import json

    tree = ast.parse(source if source is not None else
                     (ROOT / "src/04_quality_gate.py").read_text(encoding="utf-8"))
    assignments = [node for node in tree.body if isinstance(node, ast.Assign)
                   and any(isinstance(target, ast.Name) and target.id == "QUALITY_RULE_REVISION"
                           for target in node.targets)]
    assert len(assignments) == 1, "Exactly one quality-rule revision is required."
    assert len(assignments[0].targets) == 1
    tree.body.remove(assignments[0])
    shared = ast.parse(receipt_source if receipt_source is not None else
                       (ROOT / "src/refresh_state.py").read_text(encoding="utf-8"))
    receipt_policy = [node for node in shared.body if isinstance(node, ast.FunctionDef)
                      and node.name == "eligible_bronze_polls"]
    assert len(receipt_policy) == 1
    tree.body.extend(receipt_policy)
    canonical = json.dumps(fingerprint_ast(tree), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def test_quality_rule_revision_matches_executed_policy():
    source = (ROOT / "src/04_quality_gate.py").read_text(encoding="utf-8")
    tree = ast.parse(source)
    recorded = [ast.literal_eval(node.value) for node in tree.body
                if isinstance(node, ast.Assign)
                and any(isinstance(target, ast.Name) and target.id == "QUALITY_RULE_REVISION"
                        for target in node.targets)]
    expected = quality_contract_revision(source)
    assert recorded == [expected], f"Refresh QUALITY_RULE_REVISION with {expected!r}"


def test_quality_rule_revision_tracks_policy_changes_but_not_comments_or_its_own_value():
    source = (ROOT / "src/04_quality_gate.py").read_text(encoding="utf-8")
    expected = quality_contract_revision(source)
    assert quality_contract_revision("# presentation-only comment\n" + source) == expected
    different_id = re.sub(r'QUALITY_RULE_REVISION = "[0-9a-f]{64}"',
                          'QUALITY_RULE_REVISION = "' + "0" * 64 + '"', source)
    assert different_id != source
    assert quality_contract_revision(different_id) == expected
    relaxed_gate = source.replace("if failures:", "if failures and False:")
    assert relaxed_gate != source
    assert quality_contract_revision(relaxed_gate) != expected
    shared = (ROOT / "src/refresh_state.py").read_text(encoding="utf-8")
    relaxed_receipts = shared.replace('F.col("source_rows") > 0', 'F.col("source_rows") >= 0')
    assert quality_contract_revision(source, receipt_source=relaxed_receipts) != expected


def test_workspace_inventory_consumes_only_bounded_items_and_rejects_other_paths():
    from collections import deque
    from types import SimpleNamespace
    import ast
    tree = ast.parse((ROOT / "src/00_workspace_readonly_audit.py").read_text())
    function = next(n for n in tree.body if getattr(n, "name", "") == "inventory")
    scope = {"deque": deque}
    exec(compile(ast.Module(body=[function], type_ignores=[]), "<inventory>", "exec"), scope)
    consumed = []
    def listing(folder):
        assert folder == "/Users/fixture"
        for path in ("/Users/other/folder", "/Users/fixture/../outside", "/Users/fixture/a", "/Users/fixture/b"):
            consumed.append(path)
            yield SimpleNamespace(path=path, object_type="DIRECTORY")
    rows, queued, truncated = scope["inventory"](SimpleNamespace(list=listing), "/Users/fixture", 3, (PermissionError,))
    assert rows == [("/Users/fixture/a", "DIRECTORY")]
    assert queued == 1 and truncated and len(consumed) == 3

def test_source_preflight_checks_all_schemas_before_counting():
    import pytest
    from types import SimpleNamespace
    import ast
    tree = ast.parse((ROOT / "src/00_source_preflight.py").read_text())
    node = next(n for n in tree.body if getattr(n,"name",None)=="verify_sources")
    scope = {}
    exec(compile(ast.Module(body=[node],type_ignores=[]),"<preflight>","exec"),scope)
    calls = []
    class Frame:
        def __init__(self,columns):
            self.columns=columns
        def limit(self,n):
            calls.append(("limit",n))
            return self
        def count(self):
            calls.append("count")
            return 1
    frames={"fixture.one":Frame(["x"]),"fixture.two":Frame([])}
    spark=SimpleNamespace(table=frames.__getitem__)
    with pytest.raises(RuntimeError,match="missing required"):
        scope["verify_sources"](spark,"fixture",{"one":["x"],"two":["x"]})
    assert calls == []
    frames["fixture.two"]=Frame(["x"])
    scope["verify_sources"](spark,"fixture",{"one":["x"],"two":["x"]})
    assert calls == [("limit",1),"count",("limit",1),"count"]


def test_bronze_job_linkage_uses_public_dynamic_parameter():
    source = (ROOT / "src/01_bronze_ingest.py").read_text()
    tree = ast.parse(source)
    function = next(n for n in tree.body if isinstance(n, ast.FunctionDef)
                    and n.name == "validated_job_run_id")
    namespace = {"re": re}
    exec(compile(ast.Module(body=[function], type_ignores=[]), "<job-id>", "exec"), namespace)
    validate = namespace["validated_job_run_id"]
    assert validate("") == ""
    assert validate("123456") == "123456"
    for invalid in ("{{job.run_id}}", "other", "-1", "1.5", "0", "01", " 123456 ", " ", 42):
        try:
            validate(invalid)
        except ValueError:
            pass
        else:
            raise AssertionError("Accepted invalid job identity")
    job = yaml.safe_load((ROOT / "resources/job.yml").read_text())["resources"]["jobs"]["drugsafety360_refresh"]
    bronze = next(task for task in job["tasks"] if task["task_key"] == "bronze_ingest")
    assert bronze["notebook_task"]["base_parameters"]["job_run_id"] == "{{job.run_id}}"
    downstream = ("silver_standardize", "gold_analytics", "quality_gate")
    for task in job["tasks"]:
        if task["task_key"] in downstream:
            parameters = task["notebook_task"]["base_parameters"]
            assert parameters["job_run_id"] == "{{job.run_id}}"
            assert parameters["bronze_poll_id"] == "{{tasks.bronze_ingest.values.committed_poll_id}}"
    assert "dbruntime.databricks_repl_context" not in source
    handoff = next(node for node in tree.body if isinstance(node, ast.Try)
                   and any(isinstance(x, ast.Call) and isinstance(x.func, ast.Attribute)
                           and x.func.attr == "set" for x in ast.walk(node)))
    class BrokenTaskValues:
        def set(self, **kwargs):
            raise RuntimeError("task values unavailable")
    from types import SimpleNamespace
    namespace.update(dbutils=SimpleNamespace(jobs=SimpleNamespace(taskValues=BrokenTaskValues())),
                     poll_run_id="poll", JOB_RUN_ID="")
    code = compile(ast.Module(body=[handoff], type_ignores=[]), "<handoff>", "exec")
    exec(code, namespace)
    namespace["JOB_RUN_ID"] = "123456"
    try:
        exec(code, namespace)
    except RuntimeError as exc:
        assert "committed poll hand-off" in str(exc)
    else:
        raise AssertionError("Scheduled job swallowed hand-off failure")
