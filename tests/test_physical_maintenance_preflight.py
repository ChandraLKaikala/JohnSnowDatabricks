"""Fail-closed maintenance and source preflight tests; no workspace access."""
import ast
from decimal import Decimal
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import Mock
from zoneinfo import ZoneInfo
import pytest

ROOT = Path(__file__).resolve().parents[1]
TABLE = "workspace.drugsafety360_gold.executive_metrics_generations"

def functions(file, names, scope):
    tree=ast.parse((ROOT / "src" / file).read_text())
    nodes=[n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name in names]
    exec(compile(ast.Module(body=nodes,type_ignores=[]),file,"exec"),scope)
    return scope

def maintenance(spark):
    return functions("05_maintenance.py", {"maintenance_due","maintain_tables","owned_delta_detail"},
        dict(spark=spark,TABLES=[TABLE],MIN_FILES_FOR_COMPACTION=8,SMALL_FILE_BYTES=16*1024*1024,datetime=datetime,ZoneInfo=ZoneInfo))

def test_owned_physical_table_inventory_matches_manual_sql():
    tree=ast.parse((ROOT/"src/05_maintenance.py").read_text())
    assignment=next(n for n in tree.body if isinstance(n,ast.Assign) and any(isinstance(x,ast.Name) and x.id=="TABLES" for x in n.targets))
    scope={name:"workspace.drugsafety360_"+name.lower() for name in ("BRONZE","SILVER","GOLD")}
    exec(compile(ast.Module(body=[assignment],type_ignores=[]),"<tables>","exec"),scope)
    actual=[line.split()[-1].rstrip(";") for line in (ROOT/"sql/maintenance.sql").read_text().splitlines() if line.startswith("DESCRIBE DETAIL")]
    assert actual==scope["TABLES"]
    assert len([name for name in actual if ".drugsafety360_gold." in name and name.endswith("_generations")])==7

def test_maintenance_rejects_unsafe_names_duplicates_and_truthy_flags():
    spark=Mock()
    run=maintenance(spark)["maintain_tables"]
    for tables, flag in ((["workspace.other.table"],False),([TABLE,TABLE],False),([TABLE],"false"),([],False)):
        with pytest.raises(ValueError):
            run(tables,False,flag)
    spark.sql.assert_not_called()
    spark.catalog.tableExists.assert_not_called()

def test_maintenance_window_rejects_naive_or_nonboolean_inputs():
    due=maintenance(None)["maintenance_due"]
    with pytest.raises(ValueError):
        due(datetime(2026,12,14),False)
    with pytest.raises(ValueError):
        due(datetime(2026,12,14,tzinfo=timezone.utc),"false")

def detail(**kw):
    return {"format":"delta","numFiles":9,"sizeInBytes":100,"id":"one",**kw}

@pytest.mark.parametrize("bad",[{"numFiles":True},{"sizeInBytes":1.5},{"numFiles":0},{"id":""},{"format":"view"}])
def test_invalid_delta_evidence_prevents_mutation(bad):
    spark=Mock()
    spark.catalog.tableExists.return_value=True
    spark.sql.return_value.first.return_value=detail(**bad)
    with pytest.raises(RuntimeError,match="Invalid owned Delta"):
        maintenance(spark)["maintain_tables"]([TABLE],False,True)
    assert all(call.args[0].startswith("DESCRIBE DETAIL") for call in spark.sql.call_args_list)

def test_changed_physical_identity_prevents_vacuum():
    spark=Mock()
    spark.catalog.tableExists.return_value=True
    spark.sql.return_value.first.side_effect=[detail(numFiles=1),detail(numFiles=1,id="two")]
    with pytest.raises(RuntimeError,match="identity changed"):
        maintenance(spark)["maintain_tables"]([TABLE],False,True)
    assert all(call.args[0].startswith("DESCRIBE DETAIL") for call in spark.sql.call_args_list)


def test_aliases_of_one_delta_table_block_the_entire_inventory_before_writes():
    spark = Mock()
    spark.catalog.tableExists.return_value = True
    names = [TABLE, "workspace.drugsafety360_gold.frequency_mix_generations",
             "workspace.drugsafety360_gold.source_flags_mix_generations"]
    identities = dict(zip(names, ["first", "shared", "shared"]))
    spark.sql.side_effect = lambda query: NS(first=lambda: detail(id=identities[query.split()[2]]))
    scope = maintenance(spark)
    scope["TABLES"] = names
    with pytest.raises(RuntimeError, match="same physical Delta table"):
        scope["maintain_tables"](names, False, True)
    assert [call.args[0] for call in spark.sql.call_args_list] == [
        f"DESCRIBE DETAIL {name}" for name in names
    ]


def test_after_compaction_an_identity_swap_blocks_vacuum():
    spark = Mock()
    spark.catalog.tableExists.return_value = True
    observations = iter([detail(), detail(), detail(id="replacement")])
    spark.sql.side_effect = lambda query: NS(first=lambda: next(observations), collect=lambda: [])
    with pytest.raises(RuntimeError, match="identity changed"):
        maintenance(spark)["maintain_tables"]([TABLE], False, True)
    describe = f"DESCRIBE DETAIL {TABLE}"
    assert [call.args[0] for call in spark.sql.call_args_list] == [
        describe, describe, f"OPTIMIZE {TABLE}", describe
    ]


def test_preflight_validates_all_contracts_before_access():
    verify=functions("00_source_preflight.py",{"verify_sources"}, {})["verify_sources"]
    spark=Mock()
    for schema, expected, mode in (("bad;sql",{"a":["x"]},False),("fixture",{},False),("fixture",{"a":["x"],"b":["X","x"]},False),("fixture",{"a":["x"]},"false")):
        with pytest.raises(ValueError):
            verify(spark,schema,expected,mode)
    spark.table.assert_not_called()

def test_preflight_rejects_ambiguous_columns_and_invalid_counts():
    verify=functions("00_source_preflight.py",{"verify_sources"}, {})["verify_sources"]
    spark=Mock()
    spark.table.return_value.columns=["x","X"]
    with pytest.raises(RuntimeError,match="ambiguous"):
        verify(spark,"fixture",{"a":["x"]})
    spark.table.return_value.columns=["x"]
    for count in (True,-1,2):
        spark.table.return_value.limit.return_value.count.return_value=count
        with pytest.raises(RuntimeError,match="invalid source count"):
            verify(spark,"fixture",{"a":["x"]})


def test_preflight_rejects_case_insensitive_duplicate_sources_before_lookup():
    verify = functions("00_source_preflight.py", {"verify_sources"}, {})["verify_sources"]
    spark = Mock()
    with pytest.raises(ValueError, match="Ambiguous source table"):
        verify(spark, "fixture", {"Repeated": ["x"], "repeated": ["x"]})
    spark.table.assert_not_called()


def test_preflight_does_not_print_partial_success_or_impossible_counts(capsys):
    verify = functions("00_source_preflight.py", {"verify_sources"}, {})["verify_sources"]
    class Fixture:
        columns = ["x"]
        def __init__(self, rows):
            self.rows = rows
        def count(self):
            return self.rows
    frames = {"fixture.first": Fixture(1), "fixture.second": Fixture(2**63)}
    with pytest.raises(RuntimeError, match="invalid source count"):
        verify(NS(table=frames.__getitem__), "fixture", {"first": ["x"], "second": ["x"]}, True)
    assert "OK:" not in capsys.readouterr().out


@pytest.mark.parametrize("mistyped", ["TRUE", " true ", "", None, True])
def test_source_count_widget_requires_explicit_mode(mistyped):
    parse = functions("00_source_preflight.py", {"exact_count_requested"}, {})["exact_count_requested"]
    with pytest.raises(ValueError, match="exact source count flag"):
        parse(NS(get=lambda _: mistyped))


def test_bronze_signature_requires_lossless_count_and_checksum_values():
    scope = {"Decimal": Decimal, "BronzePollError": RuntimeError}
    signature = functions("01_bronze_ingest.py", {"signature"}, scope)["signature"]
    valid = {"source_rows": 2, "signature_first": Decimal("-12"), "signature_second": Decimal("17")}
    assert signature(valid) == (2, Decimal("-12"), Decimal("17"))
    assert signature(dict.fromkeys(valid)) == (0, None, None)
    for change in ({"source_rows": True}, {"source_rows": -1}, {"source_rows": "2"},
                   {"signature_first": None}, {"signature_second": Decimal("NaN")},
                   {"signature_second": Decimal("1.5")}):
        with pytest.raises(RuntimeError, match="snapshot signature"):
            signature({**valid, **change})


def test_positive_file_count_requires_a_positive_physical_byte_count():
    spark = Mock()
    spark.catalog.tableExists.return_value = True
    spark.sql.return_value.first.return_value = detail(numFiles=9, sizeInBytes=0)
    with pytest.raises(RuntimeError, match="Invalid owned Delta"):
        maintenance(spark)["maintain_tables"]([TABLE], False, True)
    assert [call.args[0] for call in spark.sql.call_args_list] == [f"DESCRIBE DETAIL {TABLE}"]


def test_maintenance_count_rejects_physical_identity_swap():
    spark = Mock()
    spark.catalog.tableExists.return_value = True
    spark.sql.return_value.first.side_effect = [detail(numFiles=1), detail(numFiles=1, id="replacement")]
    with pytest.raises(RuntimeError, match="identity changed"):
        maintenance(spark)["maintain_tables"]([TABLE], True, False)
    spark.table.assert_not_called()


@pytest.mark.parametrize("name,invalid", [
    ("run_maintenance_now", "TRUE"), ("report_row_counts", ""), ("verified_consumer_retention", True),
])
def test_maintenance_widgets_require_explicit_strings(name, invalid):
    widgets = Mock()
    settings = {"run_maintenance_now": "false", "report_row_counts": "true",
                "verified_consumer_retention": "false", name: invalid}
    widgets.get.side_effect = settings.__getitem__
    parse = functions("05_maintenance.py", {"maintenance_flags"}, {})["maintenance_flags"]
    with pytest.raises(ValueError, match=name):
        parse(widgets)


def test_maintenance_collects_each_mutation_before_reporting_success():
    spark = Mock()
    spark.catalog.tableExists.return_value = True
    details = NS(first=lambda: detail())
    optimize, vacuum = Mock(), Mock()
    optimize.collect.side_effect = RuntimeError("mutation failure surfaced by collect")
    spark.sql.side_effect = lambda query: (
        details if query.startswith("DESCRIBE") else optimize if query.startswith("OPTIMIZE") else vacuum
    )
    with pytest.raises(RuntimeError, match="surfaced by collect"):
        maintenance(spark)["maintain_tables"]([TABLE], False, True)
    optimize.collect.assert_called_once_with()
    assert not vacuum.collect.called
    assert not any(call.args[0].startswith("VACUUM") for call in spark.sql.call_args_list)



def test_maintenance_materializes_vacuum_without_collecting_file_paths():
    spark = Mock()
    spark.catalog.tableExists.return_value = True
    detail_result = NS(first=lambda: detail(numFiles=1))
    vacuum = Mock()
    spark.sql.side_effect = lambda query: detail_result if query.startswith("DESCRIBE") else vacuum
    maintenance(spark)["maintain_tables"]([TABLE], False, True)
    vacuum.count.assert_called_once_with()
    vacuum.collect.assert_not_called()
