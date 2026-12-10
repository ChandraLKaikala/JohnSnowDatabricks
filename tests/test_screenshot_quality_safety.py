"""Screenshot source guards; no provider access."""
import ast
from pathlib import Path
import yaml

ROOT = Path(__file__).resolve().parents[1]

def test_alternate_target_is_rejected_by_existing_catalog_guards():
    bundle = yaml.safe_load((ROOT / "databricks.yml").read_text())
    assert bundle["variables"]["target_catalog"]["default"] == "workspace"
    assert bundle["targets"]["free"]["variables"]["target_catalog"] != "workspace"
    for name in ("01_bronze_ingest.py", "02_silver_standardize.py", "03_gold_analytics.py", "04_quality_gate.py", "05_maintenance.py"):
        assert 'catalog != "workspace"' in (ROOT / "src" / name).read_text()

def test_quality_independently_projects_normalized_payload_and_checks_both_directions():
    source = (ROOT / "src/04_quality_gate.py").read_text()
    function = next(n for n in ast.parse(source).body
                    if isinstance(n, ast.FunctionDef) and n.name == "normalized_payload_mismatches")
    text = ast.unparse(function)
    for column in ("product_name", "reaction_term", "quality_error", "chemical_id", "relation_type"):
        assert column in text
    assert "expected.exceptAll(actual)" in text
    assert "actual.exceptAll(expected)" in text
    assert "normalized_payload_mismatch" in source

def test_manual_maintenance_is_inspection_only():
    statements = [line.strip() for line in (ROOT / "sql/maintenance.sql").read_text().splitlines()
                  if line.strip() and not line.lstrip().startswith("--")]
    assert len(statements) == 14
    assert all(line.startswith("DESCRIBE DETAIL workspace.drugsafety360_") for line in statements)
