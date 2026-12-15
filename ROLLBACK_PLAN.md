# DrugSafety360 rollback and recovery plan — December 14, 2026

Baseline: `68830aa68cc8557dd8c056cb66dc3c21d608c6e1`. Initial correction commit: `45ed97cb262ff532f1fae04e56187812838fb103`. No live deployment or data migration occurred, so the present rollback is a repository review decision only.

## Per-change recovery

| Change | Safe response | What to preserve / verification |
| --- | --- | --- |
| DS360-001 disabled SQL/dashboard templates | Prefer a forward fix if a typed field or visual contract needs correction. Keep data queries disabled while the grant is absent. Original SQL remains in the clearly marked comment block. | Do not restore the pre-audit executable query defaults or modify live sharing to bypass the hold. Run default-denial, retained query, widget and generated-view tests. Existing live/pinned dashboard definitions are unchanged by this branch. |
| DS360-002 executive freshness check | Diagnose the candidate timestamp and the Silver `snapshot_at` source. Correct the defect and restage a new authorized generation through the normal plan and gate. | Preserve prior active release, history and failed quality evidence. A wrong timestamp must not be force-published. Do not overwrite old generations or fabricate check results. |
| DS360-003 deployment prerequisites | Retain owner/root/binding and schedule preflight while fixing any documentation ambiguity. | No resource, deployment-state or data rollback is needed; the adopted `dev` job remains `1006176148395277`. |
| DS360-004 prose/diagrams | Revert individual inaccurate prose changes on the review branch, with source evidence. | Keep correct current notebook/table counts, provider hold, physical maintenance scope and historical-evidence qualification. |
| DS360-005 unambiguous identity response | Leave processing disabled if the endpoint returns duplicate identity evidence; diagnose metadata under an authorized identity-only review and apply a forward correction. | Do not accept a convenient first/last duplicate value or weaken grant/operator checks. Retain the generated valid/duplicate response regressions. No data rollback is involved. |
| DS360-006 native digest-failure evidence | Preserve the failed report and chained cause, restore access to the selected checkout in a fresh Python context, verify module files and rerun only under the separate native approval. | Before digest preflight succeeds there are zero namespace/SQL operations. Later native failures retain their generated schemas under the existing procedure; do not delete evidence or substitute a passing receipt. |

## If the code is deployed after a separate approval

1. Capture the approved Git SHA, bundle state/root, actual deployed module digests, job identity and last known good release receipt before an apply. Reverting Git does not roll back Delta state.
2. If a quality check exposes invalid candidate data, leave the validated active pointer and existing readers on the prior release. Preserve orphan candidates and failure logs for diagnosis. Do not rerun only the activation statement.
3. Choose a forward source correction first. If code rollback is necessary, construct a reviewed branch containing the specific affected source rollback while retaining the provider-denial templates and existing authorization controls. Do not apply an unrestricted whole-commit rollback that reopens DS360-001.
4. Validate the exact rollback revision locally and in the required CI environment. Obtain a fresh authenticated saved plan against the existing bound `dev` target and owner root. The plan must preserve all IDs, tasks, midnight schedule, provider flag and single-writer settings.
5. Obtain separate deployment approval, apply through the guarded workflow, and read back deployed source, ID and schedule. Do not create another job, rebind to another root, change live permissions or start provider processing as part of rollback.
6. If a previously authorized consumer cutover must move back, select an already retained and independently verified release ID for every mart. Any live consumer repin or data-state change needs its own approval and evidence. The existing synthetic rollback helper is for synthetic data only; do not repurpose its namespace guard.

## Data and retention safeguards

The original corrections require no data restore, checkpoint migration, or retention change. The A45 completion adds an optional `quality_rule_revision` column only on a future approved quality-log append. If code is subsequently rolled back under an approved deployment, preserve that column and every recorded revision/failure; older explicit-column readers remain compatible and older writes may leave the optional field NULL. Never fabricate historical revisions or drop the column to make an older schema appear current. Never run `DROP`, delete retained generation rows, reset checkpoints, reduce retention, or vacuum history to make a test or recovery pass. The seven-day physical-file setting is not a license-retention policy and cannot by itself establish pinned-reader safety. Keep maintenance retention disabled until all historical consumers, rollback windows and provider terms have been reviewed.

Native Delta rollback, concurrent publication and lost-acknowledgement behavior for this revision are **BLOCKED** pending the existing generated-only native acceptance matrix. Local Spark substitutes table storage and publication effects; local Delta-RS acceptance covers generic installation/recovery, not the project publisher's Databricks SQL. Preserve that distinction when approving recovery.

## Acceptance-evidence follow-up

The earlier follow-up through `069d73730ce99802005e31239b00670a113594ab` changed reports, coverage metadata and native-run instructions only. The later source correction `0b5e03eda2ed2dcd8ad4fbeac8a6fcd7071b15f3` adds the two guard/evidence corrections above and still requires no data conversion or resource migration. If its prose/evidence is wrong, correct it on a review branch while retaining historical observations. Do not revert the previously merged provider-denial or freshness corrections as part of a documentation rollback.

The owner merge of earlier PR131 produced `ed8e0849da0c7c75935ce8616e65dd954e6f5484`. The prior guard review used `audit/2026-12-14-drugsafety-identity-guards`, with same-tree source correction `c7636e83bbbcece3b45e5a4bc03cfb3febc930b3`. The original branches and commits were preserved; only a new branch and ordinary cherry-picks were used. The branch transfer creates no data or workspace rollback requirement. Main-push CI49284472601/deployment outcome was pending at readback and must be checked separately.

## Exact-source evidence wrapper recovery

For DS360-011, preserve any rejected nonfinite input and diagnose its source; do not strip invalid fields or replace a failed receipt to manufacture acceptance. Prefer a forward parser correction, retaining duplicate-key and nonfinite-number rejection. Reverting wrapper code cannot make malformed historical evidence trustworthy and requires its own reviewed source manifest. No live data, schema, checkpoint or resource rollback is part of this correction.

The new wrapper is opt-in and excluded from the deployment bundle. Disabling
its invocation or reverting only this additive tooling requires no data or
resource migration. Preserve its manifest, request and result; do not overwrite
a retained evidence directory. A failed preflight created no native resources;
a later failed native run may retain partial generated schemas. Preserve those
objects and diagnose the reported stage. A retry uses a fresh Python context,
a newly prepared/verified approved source pin and a new evidence directory,
under the same separately reviewed resource/execution scope. Missing storage
leaves a failed in-memory report and never authorizes a passing receipt.
Cleanup or provider-resource actions remain outside this procedure.

### Reviewed source and owner-merge provenance

After the owner merged PR132, this work uses
`audit/2026-12-14-drugsafety-native-evidence` from main
`cce8e184de1934620e40b8c2f63e5f19e4a9bfc0`. Canonical source
`3d85b3c73cab5781473e35f98fc635b02b2c2987` has the exact tested
`5d22370daf35b70d6bfeb524093fc8b1c7abe70a` tree. Original history is preserved.
The independent 42-case repeat passed; final new-tree CI remains pending at
this checkpoint. See [validation evidence](VALIDATION_REPORT.md) for exact
parentage, historical 377-case CI and execution limits. Audit agents did not
merge, deploy or perform native execution.

## Current guard/evidence correction recovery

Source `3e49ea4087889f7de5baf267c6c365a1662e87f7` on `audit/2026-12-14-drugsafety-issue-reconciliation` requires no schema, data or checkpoint migration.
For DS360-007, retain the mismatching environment plan/readback and correct the
reviewed specification; do not disable verification to accept drift. For
DS360-008, preserve the original manifest/request/result and reject a mismatched
or already-executed request; an approved retry uses fresh context and files.
For DS360-009, preserve any malformed historical manifest and active state for
diagnosis. The new guard refuses it before publication writes; it does not
rewrite history or manufacture typed facts. A verified synthetic recovery target
is evidence for a separately approved repair, not authorization to change it.
Any code revert must retain provider-denial controls and pass new exact-tree CI.
No live rollback or cleanup was executed in this pass.

For DS360-010, retain observed run history and report unknown schedule metadata explicitly. Reverting the local reporter has no data or schedule rollback step; do not reinterpret an unknown schedule as success. Annex reconciliation changed evidence only and does not authorize pointer repair, historical table mutation, branch deletion or a cardinality-schema migration.
