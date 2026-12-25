"""Offline native activation, workspace inventory and dashboard file guards."""
import ast
import copy
import json
from collections import deque
from pathlib import Path
from types import SimpleNamespace as NS
from unittest.mock import Mock
import pytest

from synthetic import dashboard_pin as pin
from synthetic.delta_publication import DeltaPublication, manifest_payload, mutation_count, strict_object
from synthetic.publication import VERSIONS

ROOT=Path(__file__).resolve().parents[1]

def test_nonfinite_and_reused_generation_ids_are_rejected():
    with pytest.raises(ValueError,match="Nonfinite"):
        strict_object('{"value":NaN}')
    with pytest.raises(RuntimeError,match="invalid generation"):
        manifest_payload(json.dumps({"generations":{source:"a"*64 for source in VERSIONS}}))

@pytest.mark.parametrize("rows", [[],[[True]],[[3.0]],[["3.0"]],[[2]],[[3],[3]]])
def test_mutation_acknowledgement_is_exact(rows):
    with pytest.raises(RuntimeError):
        mutation_count(rows,{0,3})

def test_empty_pointer_cannot_have_receipt():
    with pytest.raises(RuntimeError,match="Malformed empty"):
        DeltaPublication(lambda _: [["slot", None, None, None, None, "receipt", None]]).active_manifest()

@pytest.mark.parametrize("row",[["unknown","x"],["published",None],["failed",""],["failed"]])
def test_receipt_status_identity_and_shape(row):
    with pytest.raises(RuntimeError):
        DeltaPublication(lambda _: [row]).attempt_result("attempt")

def test_activation_fences_exact_pointer_receipt_prior_and_new_release():
    sql=Mock(return_value=[[3]])
    publisher=DeltaPublication(sql)
    publisher.activate("attempt","old","new",{}, {})
    statement=sql.call_args.args[0]
    assert "kind='active') = 1" in statement
    assert "kind='active' AND id='slot' AND payload IS NULL" in statement
    assert "kind='attempt' AND id=" in statement and "AND NOT EXISTS" in statement
    assert statement.count("manifest_id <=>") == 2
    with pytest.raises(ValueError):
        publisher.activate("attempt","old","old",{}, {})
    with pytest.raises(ValueError):
        publisher.finish_attempt("attempt","published","new",{})
    assert sql.call_count==1

def test_lost_ack_does_not_accept_different_release(monkeypatch):
    publisher=DeltaPublication(lambda _: [])
    monkeypatch.setattr(publisher,"activate",Mock(side_effect=TimeoutError()))
    monkeypatch.setattr(publisher,"finish_attempt",Mock(return_value=0))
    monkeypatch.setattr(publisher,"attempt_result",Mock(return_value=("published","other")))
    with pytest.raises(RuntimeError,match="different release"):
        publisher.commit_publication("attempt","old","new",{},{})

def inventory():
    node=next(n for n in ast.parse((ROOT/"src/00_workspace_readonly_audit.py").read_text()).body if getattr(n,"name",None)=="inventory")
    scope={"deque":deque}
    exec(compile(ast.Module(body=[node],type_ignores=[]),"<audit>","exec"),scope)
    return scope["inventory"]

def test_inventory_rejects_nonhome_root_before_api():
    workspace=Mock()
    for root in ("/Users/","/Users/../other","/Shared","/Users/name\n"):
        with pytest.raises(ValueError):
            inventory()(workspace,root,10,(PermissionError,))
    workspace.list.assert_not_called()

def test_inventory_marks_duplicates_nested_and_unreadable_as_incomplete():
    def listing(folder):
        if folder.endswith("/folder"):
            raise PermissionError()
        return iter([NS(path=folder+"/folder",object_type="DIRECTORY"),NS(path=folder+"/folder",object_type="DIRECTORY"),NS(path=folder+"/nested/file",object_type="FILE")])
    rows,queued,incomplete=inventory()(NS(list=listing),"/Users/test",10,(PermissionError,))
    assert rows==[("/Users/test/folder","DIRECTORY")] and queued==0 and incomplete

def test_pin_rejects_invalid_query_lines_without_mutating_definition():
    data=json.loads(pin.DASHBOARD.read_text())
    data["datasets"][-1]["queryLines"]="SELECT 1"
    original=copy.deepcopy(data)
    with pytest.raises(ValueError,match="query lines"):
        pin.pin_definition(data,"b"*32)
    assert data==original

def test_pin_rejects_duplicate_json_and_symlink(tmp_path,monkeypatch):
    monkeypatch.setattr(pin,"verify_published_release",lambda *_:None)
    target=tmp_path/"dashboard.json"
    target.write_text('{"datasets":[],"datasets":[]}')
    with pytest.raises(ValueError,match="Duplicate dashboard"):
        pin.pin_dashboard(target,"warehouse","b"*32)
    link=tmp_path/"link.json"
    link.symlink_to(target)
    with pytest.raises(ValueError,match="ordinary file"):
        pin.pin_dashboard(link,"warehouse","b"*32)

def test_pin_detects_concurrent_file_change(tmp_path,monkeypatch):
    monkeypatch.setattr(pin,"verify_published_release",lambda *_:None)
    target=tmp_path/"dashboard.json"
    target.write_bytes(pin.DASHBOARD.read_bytes())
    original=pin.pin_definition
    def concurrent(definition,release):
        target.write_text("changed")
        return original(definition,release)
    monkeypatch.setattr(pin,"pin_definition",concurrent)
    with pytest.raises(RuntimeError,match="changed during"):
        pin.pin_dashboard(target,"warehouse","b"*32)
    assert target.read_text()=="changed"


def test_inventory_retains_unknown_entries_but_marks_possible_unwalked_children():
    listing = Mock(return_value=iter([NS(path="/Users/test/subfolder", object_type=None)]))
    rows, queued, incomplete = inventory()(NS(list=listing), "/Users/test", 10, (PermissionError,))
    assert rows == [("/Users/test/subfolder", "UNKNOWN")]
    assert queued == 0 and incomplete
    listing.assert_called_once_with("/Users/test")



def test_inventory_rejects_blank_workspace_account_before_listing():
    workspace = Mock()
    with pytest.raises(ValueError, match="canonical user home"):
        inventory()(workspace, "/Users/ ", 10, (PermissionError,))
    workspace.list.assert_not_called()


@pytest.mark.parametrize("root", ["/Users/user ", "/Users/ user", "/Users/user\\other"])
def test_inventory_rejects_noncanonical_home_before_listing(root):
    workspace = Mock()
    with pytest.raises(ValueError, match="canonical user home"):
        inventory()(workspace, root, 10, (PermissionError,))
    workspace.list.assert_not_called()
