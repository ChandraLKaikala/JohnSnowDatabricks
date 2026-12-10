"""Release-controlled provider authorization for the installed listing."""

from dataclasses import dataclass
from datetime import date, datetime, timezone

LISTING_ID = "d5c4e7d2-59e5-4b05-87bc-fee2038a0f66"
WORKSPACE_ID = "7474657016054534"


@dataclass(frozen=True)
class ProviderGrant:
    reference: str
    listing_id: str
    workspace_id: str
    effective_on: date
    expires_on: date


# This control is changed through a reviewed release only after inspecting
# the actual provider terms. The operator's run parameter cannot replace it.
PROVIDER_GRANT: ProviderGrant | None = None


def marketplace_authorized(widgets):
    widgets.dropdown("marketplace_use_authorized", "false", ["false", "true"])
    grant = PROVIDER_GRANT
    today = datetime.now(timezone.utc).date()
    return (
        widgets.get("marketplace_use_authorized") == "true"
        and grant is not None
        and bool(grant.reference.strip())
        and grant.listing_id == LISTING_ID
        and grant.workspace_id == WORKSPACE_ID
        and grant.effective_on <= today < grant.expires_on
    )


def require_marketplace_authorization(widgets):
    if not marketplace_authorized(widgets):
        raise PermissionError(
            "Marketplace data use is disabled. A current provider grant and operator approval are required."
        )
