"""Malformed grant and inconsistent dashboard evidence must fail closed."""
import copy
from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
import json
from pathlib import Path
import runpy
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from synthetic.dashboard_pin import DASHBOARD, pin_definition, validate_release_id

ROOT = Path(__file__).resolve().parents[1]
POLICY = runpy.run_path(str(ROOT / "src/marketplace_authorization.py"))
authorize = POLICY["marketplace_authorized"]
Grant = POLICY["ProviderGrant"]
today = datetime.now(timezone.utc).date()
WIDGETS = SimpleNamespace(dropdown=lambda *args: None, get=lambda _: "true")


def grant(**changes):
    valid = Grant(
        reference="test-reference", listing_id=POLICY["LISTING_ID"],
        workspace_id=POLICY["WORKSPACE_ID"],
        effective_on=today - timedelta(days=1), expires_on=today + timedelta(days=1),
        agreement_version="test-version", identity_scope_reference="test-scope",
        retention_terms_reference="test-retention",
        permitted_operations=POLICY["REQUIRED_JOB_OPERATIONS"],
        allowed_principal_ids=frozenset({"scim-fixture-1"}),
    )
    return replace(valid, **changes)


def allowed(value, identity=(POLICY["WORKSPACE_ID"], "scim-fixture-1")):
    with patch.dict(authorize.__globals__, {"PROVIDER_GRANT": value, "executing_identity": lambda: identity}):
        return authorize(WIDGETS)


def test_untyped_or_absent_grant_is_denied_even_with_operator_flag():
    assert allowed(grant())
    for value in (None, {}, "approved", SimpleNamespace(reference="test")):
        assert allowed(value) is False


def test_grant_requires_verified_executing_workspace_and_principal():
    assert allowed(grant(), (POLICY["WORKSPACE_ID"], "scim-fixture-1"))
    for identity in (
        None, ("other-workspace", "scim-fixture-1"),
        (POLICY["WORKSPACE_ID"], "another-principal"),
        (POLICY["WORKSPACE_ID"], ""), ("", "scim-fixture-1"),
    ):
        assert not allowed(grant(), identity)


def test_runtime_identity_is_server_reported_and_disallows_redirects():
    from email.message import Message
    from unittest.mock import MagicMock, Mock

    request = MagicMock()
    request.headers = Message()
    request.headers["X-Databricks-Org-Id"] = POLICY["WORKSPACE_ID"]
    request.__enter__.return_value = request
    request.read.return_value = b'{"id":"scim-fixture-1"}'
    client = SimpleNamespace(host=POLICY["WORKSPACE_HOST"],
                             authenticate=lambda: {"Authorization": "fixture"})
    opener = Mock()
    opener.open.return_value = request
    with patch.dict(authorize.__globals__, {"build_opener": Mock(return_value=opener)}):
        assert POLICY["read_workspace_principal"](client) == (POLICY["WORKSPACE_ID"], "scim-fixture-1")
    with patch.dict(authorize.__globals__, {"build_opener": Mock(return_value=opener)}):
        with pytest.raises(ValueError, match="workspace"):
            POLICY["read_workspace_principal"](SimpleNamespace(host="https://other.example"))
    with patch.dict(authorize.__globals__, {"build_opener": Mock(return_value=opener)}):
        request.headers.replace_header("X-Databricks-Org-Id", "")
        with pytest.raises(ValueError, match="identity"):
            POLICY["read_workspace_principal"](client)


@pytest.mark.parametrize("workspace_ids,body,expected", [
    ([POLICY["WORKSPACE_ID"]], b'{"id":"not-approved","id":"scim-fixture-1"}', False),
    ([POLICY["WORKSPACE_ID"]], b'{"id":"scim-fixture-1","id":"scim-fixture-1"}', False),
    ([POLICY["WORKSPACE_ID"], "9999999999999999"], b'{"id":"scim-fixture-1"}', False),
    ([POLICY["WORKSPACE_ID"], POLICY["WORKSPACE_ID"]], b'{"id":"scim-fixture-1"}', False),
    ([POLICY["WORKSPACE_ID"]],
     b'{"id":"scim-fixture-1","groups":[{"value":"one"},{"value":"two"}]}', True),
])
def test_runtime_identity_requires_unambiguous_body_and_workspace_headers(workspace_ids, body, expected):
    from email.message import Message
    from unittest.mock import MagicMock, Mock

    response = MagicMock()
    response.headers = Message()
    for workspace_id in workspace_ids:
        response.headers["X-Databricks-Org-Id"] = workspace_id
    response.__enter__.return_value = response
    response.read.return_value = body
    opener = Mock()
    opener.open.return_value = response
    client = SimpleNamespace(host=POLICY["WORKSPACE_HOST"], authenticate=lambda: {"Authorization": "fixture"})
    with patch.dict(authorize.__globals__, {
        "PROVIDER_GRANT": grant(), "build_opener": Mock(return_value=opener),
        "executing_identity": lambda: POLICY["read_workspace_principal"](client),
    }):
        assert authorize(WIDGETS) is expected
    opener.open.assert_called_once()


def test_malformed_grant_references_are_denied():
    for name in ("reference", "agreement_version", "identity_scope_reference", "retention_terms_reference"):
        for value in (None, 7, "", "   "):
            assert allowed(grant(**{name: value})) is False


def test_grant_dates_require_exact_utc_calendar_dates():
    for value in (None, today.isoformat(), datetime.now(timezone.utc)):
        assert allowed(grant(effective_on=value)) is False
        assert allowed(grant(expires_on=value)) is False
    assert allowed(grant(expires_on=today)) is False
    assert allowed(grant(effective_on=today + timedelta(days=1))) is False


def test_grant_operations_require_immutable_valid_strings():
    required = POLICY["REQUIRED_JOB_OPERATIONS"]
    for value in (None, list(required), set(required), required | {None},
                  required | {""}, frozenset()):
        assert allowed(grant(permitted_operations=value)) is False


def test_release_id_must_be_a_lowercase_hex_string():
    for invalid in (None, 1, b"ab" * 16, "AB" * 16):
        with pytest.raises(ValueError, match="lowercase hex"):
            validate_release_id(invalid)


def test_mixed_existing_dashboard_pins_are_rejected_without_mutation():
    import re
    definition = json.loads(DASHBOARD.read_text(encoding="utf-8"))
    dataset = definition["datasets"][0]
    dataset["queryLines"] = [re.sub(r"manifest.id = '[0-9a-f]{32}'",
                                    "manifest.id = '" + "ef" * 16 + "'",
                                    "".join(dataset["queryLines"]))]
    original = copy.deepcopy(definition)
    with pytest.raises(ValueError, match="different releases"):
        pin_definition(definition, "ab" * 16)
    assert definition == original


def test_late_invalid_dataset_does_not_partially_repin_earlier_datasets():
    definition = json.loads(DASHBOARD.read_text(encoding="utf-8"))
    definition["datasets"][-1]["queryLines"] = ["SELECT 1"]
    original = copy.deepcopy(definition)
    with pytest.raises(ValueError, match="historical release predicate"):
        pin_definition(definition, "ab" * 16)
    assert definition == original


@pytest.mark.parametrize("field,value", [
    ("listing_id", "unreviewed-listing"),
    ("workspace_id", "another-workspace"),
])
def test_reviewed_grant_cannot_be_reused_for_another_scope(field, value):
    assert allowed(grant(**{field: value})) is False


@pytest.mark.parametrize("operation", sorted(POLICY["REQUIRED_JOB_OPERATIONS"]))
def test_every_required_operation_must_be_explicitly_covered(operation):
    assert allowed(grant(permitted_operations=POLICY["REQUIRED_JOB_OPERATIONS"] - {operation})) is False


@pytest.mark.parametrize("operator", ["false", "TRUE", "1", "", None])
def test_valid_grant_still_requires_exact_operator_opt_in(operator):
    widgets = SimpleNamespace(dropdown=lambda *args: None, get=lambda _: operator)
    with patch.dict(authorize.__globals__, {"PROVIDER_GRANT": grant()}):
        assert authorize(widgets) is False


def test_scheduled_guard_short_circuits_without_any_data_access(monkeypatch):
    from types import SimpleNamespace

    class Widgets:
        def dropdown(self, name, default, options):
            assert name == "marketplace_use_authorized"

        def get(self, name):
            return "true"  # Operator approval alone cannot enable a missing grant.

    values = {}
    monkeypatch.syspath_prepend(str(ROOT / "src"))
    runpy.run_path(
        str(ROOT / "src/00_check_marketplace_authorization.py"),
        init_globals={"dbutils": SimpleNamespace(
            widgets=Widgets(), jobs=SimpleNamespace(taskValues=SimpleNamespace(
                set=lambda *, key, value: values.update({key: value})
            ))
        )},
    )
    assert values == {"authorized": "false"}


@pytest.mark.parametrize("identifier", ["identity\ninvalid", "x" * 2049])
def test_malformed_runtime_principal_cannot_match_a_reviewed_grant(identifier):
    assert not allowed(grant(allowed_principal_ids=frozenset({identifier})),
                       (POLICY["WORKSPACE_ID"], identifier))


def test_dashboard_pin_rejects_query_whose_only_marker_is_a_comment():
    definition = json.loads(DASHBOARD.read_text(encoding="utf-8"))
    old = "7603b299d05040db916ce9ada1c76e5e"
    definition["datasets"][0]["queryLines"] = [f"-- manifest.id = '{old}'\n", "SELECT 1"]
    with pytest.raises(ValueError, match="historical release predicate"):
        pin_definition(definition, "ab" * 16)


def test_dashboard_pin_rejects_secondary_release_with_alternative_spacing():
    definition = json.loads(DASHBOARD.read_text(encoding="utf-8"))
    lines = definition["datasets"][0]["queryLines"]
    index = next(i for i, line in enumerate(lines) if "manifest.id =" in line)
    lines.insert(index + 1, f"       OR manifest.id='{('f' * 32)}'\n")
    with pytest.raises(ValueError, match="historical release predicate"):
        pin_definition(definition, "ab" * 16)
