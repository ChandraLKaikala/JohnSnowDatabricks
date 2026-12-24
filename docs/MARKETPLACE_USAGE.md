# Marketplace usage and retention

The installed John Snow Labs **Adverse Drug And Product Reaction** Marketplace listing says use is free for personal and research purposes and points commercial users to the Data Library subscription. The provider's product page presents a Standard EULA for research, private study, and personal use. It restricts automated access and storage, and limits copying and derivative works to the granted scope. The listing's linked commercial EULA requires an active paid license and separately restricts automated use, copying, and retention. The listing's statement about underlying data-source licenses does not establish this account's permission to automate the shared product, retain Delta copies and changes, or publish outputs. The review found no grant covering that complete workflow. [Marketplace listing](https://marketplace.databricks.com/details/d5c4e7d2-59e5-4b05-87bc-fee2038a0f66) · [Product page and Standard EULA](https://www.johnsnowlabs.com/marketplace/drug-and-product-reaction-data-package) · [Commercial EULA, sections 4 and 8](https://www.johnsnowlabs.com/healthcare-data-library-eula/)

The adopted `dev` job runs its authorization check daily at midnight America/Chicago. If the gate returns false, Databricks skips all five provider processing tasks before they can access Marketplace data or process retained copies. Both bundle targets default the operator flag `marketplace_use_authorized` to `false`. All data and maintenance notebooks also check the independently reviewed grant in `src/marketplace_authorization.py`. An operator override alone cannot open the gate. The grant must match the installed listing and covered workspace and be effective and unexpired on the current UTC date. No provider grant is configured. A grant also requires a nonsecret agreement version, identity-scope reference and retention-terms reference, plus explicit coverage of automated reads, Bronze/Silver copies, derived Gold, snapshot retention and maintenance. The reviewed grant must name the exact allowed Databricks SCIM principal IDs. At execution, runtime-only authentication checks the workspace ID returned by Databricks and the current SCIM principal. Missing identity, service failure, or an identity outside the reviewed grant closes the gate. A completed authorization check alone does not mean that any licensed data was refreshed. Dashboard publication and export are not enabled by this job grant.

John Snow Labs received a written request for automation, retention and dashboard scope. A response is pending. Document the actual terms and effective dates before changing the reviewed control or enabling provider processing.

The existing unpublished Gold Explorer and workspace access remain unchanged. Production versioned Gold, new retention rules, public dashboard publication, and external distribution remain outside this change. Synthetic Spark and isolated Delta remain available for development.

The notebook's seven-day Delta VACUUM window governs obsolete files only. It does not age out active Bronze snapshot rows or establish license-compliant retention. An atomic production cutover needs dashboard queries that can see only validated versions and a grant covering the permitted retention window.

## Required authorization evidence

Record the installed listing ID, the version/date of the accepted terms or written provider grant, the covered workspace/account and permitted users, and the scope for each operation when the provider responds. Store a nonsecret evidence reference in the reviewed control, with the first disallowed UTC date as `expires_on`. Keep the actual correspondence private.

| Operation | Evidence needed before proceeding |
| --- | --- |
| Scheduled source polling | Permission for the job identity to use the installed datasets through automated Databricks reads. |
| Downstream Delta data | Permission to store row-level Bronze/Silver data, derived Gold aggregates, staged candidates and previous validated generations. |
| Data and history retention | A permitted retention period or handling rule for active rows, abandoned candidates, historical snapshots, Delta history, backups and derived artifacts, including after access expires or ends. |
| Dashboard use and distribution | Which derived fields may be shown, which operators or viewers may access them, and whether publication, exporting, redistribution or embedded credentials is allowed. |

Manual SQL and dashboard queries against the listing or retained licensed outputs also require applicable provider authorization for their specific identity and purpose. The repository's three data SQL templates and both provider dashboard definitions now fail before data-table resolution. Their original queries remain in `BEGIN_AUTHORIZED_TEMPLATE` / `END_AUTHORIZED_TEMPLATE` comments for review. No widget or runtime parameter can enable those examples; enabling them requires a reviewed repository change after the grant and explicit operator approval. Metadata-only inventory and `sql/maintenance.sql` remain available. Existing live drafts, sharing settings, pinned generations, and the synthetic dashboard are unchanged. If live artifacts can still query retained data, their access needs a separately approved workspace review; this repository change cannot revoke live access. A Unity Catalog or dashboard permission proves technical access only. Preserve existing artifacts for a separately authorized disposition decision and use [the generated-data publication check](SYNTHETIC_PUBLICATION.md) for isolated testing.

## Historical performance baseline

The Jobs API reported these task execution seconds for three successful December 9, 2026 manual runs of the old five-task version.

| Run | Bronze | Silver | Gold | Quality | Maintenance |
| --- | ---: | ---: | ---: | ---: | ---: |
| 72150245555678 | 57 | 20 | 26 | 33 | 102 |
| 501339926570528 | 43 | 20 | 25 | 31 | 115 |
| 785134983891756 | 55 | 19 | 21 | 28 | 102 |

The median maintenance task took 102 seconds. For six daily runs out of seven, the new weekly window skips all table-level maintenance SQL. On Monday, Delta file metadata determines which tables are eligible for compaction. Synthetic tests verify the command decisions. Actual post-change Databricks timings require an authorized run, so the table above is a baseline only. [Databricks job runs](https://dbc-11dcf304-ed66.cloud.databricks.com/jobs/1006176148395277)

### Fail-closed grant representation

The reviewed release control denies authorization if the grant is absent or
not a ProviderGrant, references are missing or not text, the effective and
expiry values are not calendar dates, or the operations are not an immutable
set of nonempty strings. The UTC half-open validity interval and required
operation coverage remain in force. Regression tests use fabricated grants
only. The checked-in provider grant remains unset and the daily job skips provider processing.

The authorization gate rejects blank, oversized, or control-bearing principal IDs in both the approved grant and the runtime identity. An unset grant continues to deny processing.
