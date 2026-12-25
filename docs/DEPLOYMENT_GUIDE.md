# Deployment and Verification — Databricks Free Edition

## 0. Prerequisites (do not skip)
- Databricks workspace where Unity Catalog lists `john_snow_labs_adverse_drug_and_product_reaction.drug_and_product_reaction` and three tables. If the provider removes a share, stop.
- Permission to create schemas/tables in the `workspace` catalog; serverless notebook/Job compute must be enabled for your workspace.
- Confirm listing-specific rights for automated use, downstream copies and retention before running any live notebook. See [Marketplace usage and retention](MARKETPLACE_USAGE.md).
- GitHub account and Databricks Git-folder access to https://github.com/ChandraLKaikala/JohnSnowDatabricks.
- **Preferred:** Databricks bundle editor in the Git folder, which can validate, deploy and run the bundle without a local CLI (requires workspace files and serverless capabilities).
- **Alternative:** current authenticated Databricks CLI on your machine/CI runner. Simply cloning a Git folder does not automatically deploy the bundle.

## 1. Put the code in its OWN Databricks folder
1. Open Databricks → Workspace → your user home.
2. Choose **Create → Git folder** (or **Repos**, depending on UI version).
3. Paste `https://github.com/ChandraLKaikala/JohnSnowDatabricks`, use branch `main`, name the folder `DrugSafety360`.
4. Verify `README.md`, `PRESENTATION.md`, `src/`, `resources/`, `docs/`, `sql/` and `databricks.yml`.
5. **Do not clone into CareFlow360 or Retail-AI**, and do not move existing jobs based on guesses.

## 2. Source-only tests first
After authorization, open `src/00_source_preflight.py`, set `marketplace_use_authorized=true`, and run all cells on permitted serverless compute. Source tables must exist, columns match, and counts be nonzero. If not: stop, check Unity Catalog permissions/catalog name/license.

The query examples in `sql/read_only_source_validation.sql` are deliberately disabled. Their original definitions remain in comments; a reviewed grant, explicit operator approval, and a reviewed query change are required before any source count query can run. The source is static/reference data and row counts can change when provider publishes updates. Do not interpret counts as reports of harm.

## 3. Manual execution (minimal infrastructure)
After verifying copying is permitted, run **one at a time**:
1. `01_bronze_ingest.py` → create `workspace.drugsafety360_bronze` and `workspace.drugsafety360_ops`.
2. `02_silver_standardize.py` → create `workspace.drugsafety360_silver`.
3. `03_gold_analytics.py` → create `workspace.drugsafety360_gold`.
4. `04_quality_gate.py` → append quality logs, fail on structural check violations.
5. `05_maintenance.py` → check the Monday window and Delta file sizes before compaction. VACUUM remains disabled unless separately approved consumer-retention evidence enables its widget.

Check `target_catalog` widget is `workspace`. Never set it to the provider's read-only Marketplace catalog.

## 4. Deploy the bundle (managed serverless Job)

### Option A — Databricks workspace editor (recommended; no CLI installation)

1. In Workspace, navigate to your `DrugSafety360` **Git folder** on `main`.
2. Since `databricks.yml` is at the repository root, Databricks can recognize it as a Declarative Automation Bundle. Choose **Open in editor** for the bundle/Git folder.
3. Open the **Deployments** pane; under Targets select **dev**.
4. Before selecting **Deploy**, verify the existing owner identity, workspace root and `dev` binding with `databricks bundle summary -t dev`: `drugsafety360_refresh` must be job `1006176148395277`. Review `databricks bundle plan -t dev`; it must preserve that resource and midnight America/Chicago schedule. Stop on a missing binding and use the [adoption runbook](DATABRICKS_CI_CD.md#verify-the-existing-drugsafety360-deployment). Apply only after separate deployment approval.
5. Under **Bundle resources**, find the `drugsafety360_refresh` Job and click **Run** / the play control.
6. Verify the authorization check and branch first. After a documented grant and operator approval, monitor Bronze → Silver → Gold → Quality → Maintenance and verify the published evidence.

The bundle root uses the standard user-owned `/Workspace/Users/<user>/.bundle/drugsafety360_jsl/dev` path for **deployed artifacts**, separate from `/Workspace/Users/<user>/DrugSafety360` (Git checkout). Do not manually copy generated `.bundle` files into your Git folder.

Databricks official guide: https://docs.databricks.com/aws/en/dev-tools/bundles/workspace-tutorial

### Option B — Authenticated Databricks CLI

From a **local clone** of the repository (not the Databricks browser SQL editor):
- `databricks auth describe` — verify workspace and identity, never share tokens.
- `databricks bundle validate -t dev` — validate configuration against the target workspace.
- `databricks bundle summary -t dev` — verify the existing job binding before any deployment.
- `databricks bundle plan -t dev` — review the existing resource update and schedule. Apply a validated saved plan through the guarded workflow only after separate deployment approval.
- `databricks bundle run drugsafety360_refresh -t dev` — after separate execution approval, run the seven-task authorization/condition/five-processing graph. A closed provider gate skips all five processing tasks.

Deploy to the adopted `dev` job to preserve its identity and its midnight America/Chicago schedule. The alternate `free` target stays inactive. Verify the scheduled authorization check in Runs. With the grant absent, the five processing tasks should be skipped. See [bundle adoption and releases](DATABRICKS_CI_CD.md).

## 5. Verify table metadata and authorized data separately
These metadata-only statements inspect the project inventory without reading source records:
```sql
SHOW SCHEMAS IN workspace;
SHOW TABLES IN workspace.drugsafety360_bronze;
SHOW TABLES IN workspace.drugsafety360_silver;
SHOW TABLES IN workspace.drugsafety360_gold;
SHOW TABLES IN workspace.drugsafety360_ops;
```

After the provider grant and explicit operator approval, use the retained validation examples through a reviewed query change. Re-run Bronze on unchanged data and confirm the poll log says `changed=false` and that Bronze snapshot count is unchanged. (Verified live 2026-11-05: 6 ingestion-log rows, 3 `changed=false`, exactly one snapshot per Bronze table.) Verify accepted + quarantined ADR rows reconcile with the **latest completed ingestion poll's committed ADR snapshot ID**, not an unlogged newer Bronze snapshot; source contents may change.

## 6. Dashboard
Historical project records identify an unpublished Gold Explorer draft. Current dashboard inventory, publication state and sharing were not accessible in this audit; the separate synthetic draft is described in its own runbook. The repository template retains seven legacy Gold queries in comments and deliberately fails before any data lookup. This source correction does not alter the existing draft. Before any live query or draft update, verify the provider grant, explicit operator approval, intended viewers and warehouse permissions. Keep the draft unpublished. [Gold Explorer draft](https://dbc-11dcf304-ed66.cloud.databricks.com/sql/dashboardsv3/01f1f3e1d8ee14bbb157e3c80cb0634b)

The Git folder provides the Gold draft. Bundle file sync excludes the dashboard definitions.

## 7. Rollback, retry and recovery
- All three sources are checked before any Bronze writes. However, a later Delta failure can still leave some project-owned tables updated: there is no atomic transaction across Bronze, Silver and Gold. The quality gate checks latest poll lineage and aggregate reconciliations. Inspect the failure, ingestion log and `drugsafety360_ops.refresh_state` before rerunning. An unfinished refresh intent forces downstream recovery even when Bronze snapshots are unchanged.
- If source columns changed, update documented schema mapping and tests; do not force positional casts.
- If permissions fail, obtain the required catalog, schema, and table privileges. Keep credentials out of commits and logs.
- If the job exhausts Free Edition quota, reduce schedule frequency, shut down unused resources, and use manual notebook runs.
- Cleanup requires a *separate* reviewed inventory and dependencies. **Never drop CareFlow360, Retail-AI, Lakeflow-managed materialization objects, or the Marketplace source as part of this project.**

## 8. Zero-error caveat
CI checks Python syntax and configuration, and exercises notebook transformations using local PySpark with a simulated table writer. It does not run Databricks Delta/Unity Catalog writes, bundle deployment, permissions, quotas, or provider licensing checks. If a run fails, save the failing task name, error text and run ID (redact secrets/PII), then follow `docs/TROUBLESHOOTING.md`.


## 9. Optional Source Explorer reference

The source explorer is preserved as `dashboards/jsl_source_explorer.json`. Its commented examples retain the three direct provider queries, while every executable dataset is disabled. The plain JSON filename preserves the definition without registering another Workspace dashboard on Git pull.

Before using the reference to recreate a preview, confirm the Marketplace terms, intended viewers' access to the source, and the dashboard's SQL warehouse permissions. Validate each chart and its interpretation before considering publication.


## Versioned Gold rollout after provider authorization

The bundle includes the Gold publication path. Before enabling provider
processing, review the grant for staged private copies, previous validated releases,
retention and named reader access. The first authorized run creates the
typed generation tables and validates all seven marts before activating a
release. Existing dashboard queries continue reading their current legacy
tables at this point. Validate a pinned release with
[`sql/read_pinned_gold_release.sql`](../sql/read_pinned_gold_release.sql) and
record the selected release ID before moving any consumer. These SQL templates remain disabled until a separately reviewed authorized query change. The maintenance inventory addresses the seven physical generation tables,
alongside three Bronze and four Silver tables. OPTIMIZE requires provider
authorization; VACUUM also requires separately approved consumer-retention
evidence. Legacy unversioned marts and all Ops/control tables stay outside
that inventory.

The retained examples in [`sql/post_deployment_validation.sql`](../sql/post_deployment_validation.sql)
describe checks for an authorized run. Their data statements are disabled by default. The legacy baseline query is optional and labeled
separately. For versioned Gold, pass the selected publication ID as
`:publication_id`. The query reports all seven marts using the latest quality
checks for the receipt's own Bronze poll at the time of publication. Missing,
duplicated or failing checks appear as failed evidence for the affected mart.
An unknown or ambiguous release produces no rows. A Gold receipt with a
whitespace-only poll identifier is invalid, including tabs and Unicode spaces.

For both quality queries, inspect the latest batch at or before publication
for that exact release and poll. Historical batches can have no policy revision
on any row. Otherwise every row must carry the same 64-character lowercase
hexadecimal revision. A malformed revision, a mixture of populated and null
revisions or conflicting values invalidates the entire batch. The seven-mart
summary reports failed evidence and the pinned check list returns no rows.
Neither query substitutes an older batch. Inspect the immutable receipt and
the original log before using any such release. Consistency does not establish
that the policy was approved or that its code ran on a particular workspace.

Both queries resolve the active pointer only when a single `active` record
has ID `slot` and matches one immutable release receipt. An extra active
row under any other key also blocks activation. Match historical receipts
by both their key and stored release ID. A second row claiming either
identity invalidates the selection.
The Python reader applies the same publication-time check.
It compares the pointer and receipt at microsecond precision before using
the active release. A historical read pinned to a release ID checks the
receipt's own timestamp independently of the current pointer. If the
timestamp is absent, has the wrong column type, or disagrees with the
pointer, stop and inspect the original publication transaction. Never
substitute the current time or a quality-log timestamp.

The Gold writer rechecks the previous release in the source query of its
[Delta MERGE](https://docs.databricks.com/aws/en/sql/language-manual/delta-merge-into).
The first activation requires an empty control table. A later activation
requires the expected slot and sequence and exactly one receipt with matching
release ID, sequence, generation map, poll ID and publication timestamp.
If control evidence disappears or conflicts after staging, inspect the
original transaction before replanning. Retain every staged generation and
historical receipt. These checks do not replace exclusive writer coordination
for the Bronze and Silver tables.

A recorded candidate check alone cannot establish that a
release activated. The pinned reader reports only the latest check batch
from the receipt's poll no later than publication. Its executive-metrics
example hides metrics for missing and ambiguous generations. A single
executive row with a null, negative or nonintegral reference count receives
`GENERATION_INVALID` with no metrics. The Python reader rejects this row.
A verified executive row can legitimately report zero reference records.
The Python `published_mart` reader requires a 32-character lowercase
hexadecimal release ID before any catalog lookup. For a current report, resolve
`read_head(spark, gold)` once, check that it returned a release and pass its
`release_id` to every mart read. A missing pin fails even if a current release
exists. The reader also requires an unfiltered row
in each requested grouped mart, because activation requires all three input
populations to be nonempty. Missing rows or multiple executive rows raise an
error before returning a DataFrame. A caller filter may legitimately return
no rows. This bounded check does not prove every grouped row is intact or
serialize changes made outside the immutable generation contract.

If a Bronze completion log write fails, retry the source poll after checking
the audit history. A committed poll whose acknowledgement was lost can reuse
its snapshots. Snapshots without a committed log remain unreferenced, and
the next poll may append replacements. Do not delete the earlier evidence.

The Bronze orphan inventory labels every result by source and snapshot ID.
A matching log entry is eligible only when all three expected sources form
one complete poll. This includes structurally complete logs written before
`poll_complete` existed. An explicit false flag, failed source, invalid
snapshot, or wrong-source reference cannot hide an orphan. The inventory is
read-only and does not remove retained snapshots.


### Scheduled poll identity and interactive repair

Require all three entries to carry explicit success and completion on current
polls. The older three-source writer predates status and completion fields.
A structurally valid poll with no flags can qualify only if all entries lack
both Jobs identity and schema fingerprint. An empty interactive job ID is a
modern identity. Mixed NULL and populated flags always disqualify the poll.

A populated job ID must contain 1–32 ASCII digits with a nonzero first
digit. A trailing line break invalidates the job ID. Poll and snapshot
identifiers must contain at least one non-whitespace character, including
on legacy receipts. A tab or a nonbreaking space alone fails this check.
If a receipt fails, preserve the original history and investigate the
writer before retrying. The policy does not rewrite identifiers.
The same policy applies to snapshot reuse, Silver selection, quality and
the disabled orphan diagnostic template.

Keep manual writers out of the scheduled run window. Before repair, confirm
the job is idle and coordinate exclusive access with other operators.
Refresh state checks all populated sequence values for positivity and
uniqueness. Each append uses a stable Delta transaction application ID and
the proposed sequence as its transaction version. The writer reads back
the exact event before proceeding. On conflict or ambiguous acknowledgement,
inspect the committed head and rerun Silver only under the single-writer
contract. Never reset sequence numbers or erase history to resolve a conflict.
Transaction fencing applies only to the state append. It cannot lock other
tables or serialize independent notebook sessions across the full workflow.

The adopted Jobs workflow passes its run ID and the committed Bronze poll ID
to Silver, Gold, and Quality through Databricks dynamic values. These tasks
stop before writes if the scheduled identity is missing, unresolved, or
different from the eligible poll or persisted refresh plan. Every source row
in the committed poll must identify the scheduled run. Silver carries that
identity into the refresh intent, and Gold and Quality verify it before
staging marts or appending evidence. Run an authorized
interactive repair with both widgets empty when you want the notebook to
resolve the current committed poll and plan, including legacy rows without a
recorded run ID. With both widgets empty, only the outside-Jobs
`debugValue` response from [taskValues.get](https://docs.databricks.com/aws/en/dev-tools/databricks-utils#get-command-dbutilsjobstaskvaluesget)
enables this fallback. A Jobs task value, a missing Jobs value or a lookup
error stops the task before Spark access. Inspect the existing receipt and
repair Bronze first if the original run could not publish its task value. The
Marketplace authorization check remains a prerequisite for both paths.
- Scheduled recovery requires exact unpadded job and poll widget identities. Persisted refresh plans have a 128 KiB JSON budget and reject malformed explicit writer IDs. Older plans without a writer field remain readable for interactive review. Gold planning rejects duplicate source selections before reading publication state.
