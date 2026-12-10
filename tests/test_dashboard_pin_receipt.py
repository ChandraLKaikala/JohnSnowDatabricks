"""Offline tests: no credentials, network or provider data needed."""
import json
import pytest

from synthetic.dashboard_pin import DASHBOARD, verify_publication, write_verified_definition

RELEASE = "1" * 32

@pytest.mark.parametrize("rows", [[], [["0", "0"]], [["1", "0"]], [["2", "1"]],
                                  [["1", "2"]], None, [["1"]]])
def test_unverified_release_does_not_change_file(tmp_path, rows):
    path = tmp_path / "draft.json"
    original = DASHBOARD.read_bytes()
    path.write_bytes(original)
    with pytest.raises(RuntimeError):
        write_verified_definition(path, RELEASE, lambda _: rows)
    assert path.read_bytes() == original

def test_verified_release_updates_all_datasets(tmp_path):
    path = tmp_path / "draft.json"
    path.write_bytes(DASHBOARD.read_bytes())
    calls = []
    def execute(statement):
        calls.append(statement)
        assert "workspace.drugsafety360_synthetic.publication_state" in statement
        assert RELEASE in statement
        return [["1", "1"]]
    write_verified_definition(path, RELEASE, execute)
    assert len(calls) == 1
    for dataset in json.loads(path.read_text())["datasets"]:
        assert f"manifest.id = '{RELEASE}'" in "".join(dataset["queryLines"])

def test_invalid_release_never_executes_sql():
    with pytest.raises(ValueError):
        verify_publication("not-an-id", lambda _: pytest.fail("SQL must not run"))

def test_unavailable_warehouse_preserves_file(tmp_path):
    path = tmp_path / "draft.json"
    original = DASHBOARD.read_bytes()
    path.write_bytes(original)
    def failed(_):
        raise RuntimeError("unavailable")
    with pytest.raises(RuntimeError):
        write_verified_definition(path, RELEASE, failed)
    assert path.read_bytes() == original
