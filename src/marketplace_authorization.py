"""Release-controlled provider authorization for the installed listing."""

from dataclasses import dataclass
from datetime import date, datetime, timezone
import json
import re
from urllib.request import build_opener, HTTPRedirectHandler, Request

LISTING_ID = "d5c4e7d2-59e5-4b05-87bc-fee2038a0f66"
WORKSPACE_ID = "7474657016054534"
WORKSPACE_HOST = "https://dbc-11dcf304-ed66.cloud.databricks.com"

# Every operation exercised by the existing scheduled data job must be covered.
# Dashboard distribution is intentionally a separate decision.
REQUIRED_JOB_OPERATIONS = frozenset({
    "automated_read", "bronze_silver_copy", "derived_gold",
    "snapshot_retention", "maintenance",
})


@dataclass(frozen=True)
class ProviderGrant:
    reference: str
    listing_id: str
    workspace_id: str
    effective_on: date
    expires_on: date
    agreement_version: str = ""
    identity_scope_reference: str = ""
    retention_terms_reference: str = ""
    permitted_operations: frozenset[str] = frozenset()
    allowed_principal_ids: frozenset[str] = frozenset()


# This control is changed through a reviewed release only after inspecting
# the actual provider terms. The operator's run parameter cannot replace it.
PROVIDER_GRANT: ProviderGrant | None = None


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def valid_principal_id(value):
    return (type(value) is str and 1 <= len(value) <= 1024 and value == value.strip()
            and not any(ord(char) < 32 or ord(char) == 127 for char in value))


def read_workspace_principal(config):
    """Read the server-reported workspace and current runtime SCIM principal."""
    if config.host.rstrip("/") != WORKSPACE_HOST:
        raise ValueError("Unexpected executing workspace.")
    headers = {**config.authenticate(), "Accept": "application/json"}
    request = Request(WORKSPACE_HOST + "/api/2.0/preview/scim/v2/Me", headers=headers)
    limit = 1024 * 1024
    with build_opener(NoRedirect()).open(request, timeout=15) as response:
        workspace_ids = response.headers.get_all("X-Databricks-Org-Id", [])
        body = response.read(limit + 1)
    if len(body) > limit or len(workspace_ids) != 1:
        raise ValueError("Invalid executing workspace identity.")
    workspace_id = workspace_ids[0]
    if type(workspace_id) is not str or not re.fullmatch(r"[1-9][0-9]*", workspace_id):
        raise ValueError("Invalid executing workspace identity.")

    def unique_pairs(pairs):
        subject = {}
        for name, value in pairs:
            if name in subject:
                raise ValueError("Ambiguous executing principal identity.")
            subject[name] = value
        return subject

    subject = json.loads(body, object_pairs_hook=unique_pairs)
    principal = subject.get("id") if isinstance(subject, dict) else None
    if not valid_principal_id(principal):
        raise ValueError("Invalid executing principal identity.")
    return workspace_id, principal


def executing_identity():
    from databricks.sdk.core import Config

    # Restrict authentication to the notebook's runtime so an unrelated profile
    # or a personal access token cannot stand in for the actual run-as identity.
    return read_workspace_principal(Config(auth_type="runtime"))


def marketplace_authorized(widgets):
    widgets.dropdown("marketplace_use_authorized", "false", ["false", "true"])
    grant = PROVIDER_GRANT
    if widgets.get("marketplace_use_authorized") != "true" or type(grant) is not ProviderGrant:
        return False
    references = (grant.reference, grant.agreement_version,
                  grant.identity_scope_reference, grant.retention_terms_reference)
    if not all(type(value) is str and value.strip() for value in references):
        return False
    # datetime is a date subclass, but a grant is expressed in UTC calendar dates.
    if type(grant.effective_on) is not date or type(grant.expires_on) is not date:
        return False
    if (type(grant.permitted_operations) is not frozenset
            or not all(type(operation) is str and operation.strip()
                       for operation in grant.permitted_operations)):
        return False
    today = datetime.now(timezone.utc).date()
    reviewed = (
        REQUIRED_JOB_OPERATIONS <= grant.permitted_operations
        and grant.listing_id == LISTING_ID
        and grant.workspace_id == WORKSPACE_ID
        and grant.effective_on <= today < grant.expires_on
    )
    if (not reviewed or type(grant.allowed_principal_ids) is not frozenset or not grant.allowed_principal_ids
            or not all(valid_principal_id(principal) for principal in grant.allowed_principal_ids)):
        return False
    try:
        workspace_id, principal = executing_identity()
    except Exception:
        # Identity service failures must leave all licensed operations closed.
        return False
    return (workspace_id == grant.workspace_id and valid_principal_id(principal)
            and principal in grant.allowed_principal_ids)


def require_marketplace_authorization(widgets):
    if not marketplace_authorized(widgets):
        raise PermissionError(
            "Marketplace data use is disabled. A current provider grant and operator approval are required."
        )
