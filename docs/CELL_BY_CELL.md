# DrugSafety360 — Cell-by-Cell Notebook Walkthrough

## Scheduled authorization check

`src/00_check_marketplace_authorization.py` evaluates the existing provider grant
and the operator flag, then emits a Boolean result as a task value. The
Databricks condition task opens the processing branch only for an affirmative
result. The notebook checks authorization metadata in code and never opens the
Marketplace catalog or workspace tables.

This guide follows the `# COMMAND ----------` boundaries in the eight source notebooks under `src/` (58 physical cells: 29 Markdown and 29 Python). Each numbered **code step** is a Python cell **preceded by a separate Markdown explanation cell**. Therefore, code step 1 is the *second physical notebook cell*, code step 2 is the fourth, and so on; the guide's numbers do **not** correspond to the full Databricks cell index. CI exercises these code cells with synthetic Spark data but cannot validate real Databricks permissions or Delta writes.

## Notebook 00_source_preflight.py — start here

**Goal:** Validate access to the installed Marketplace share **without writing data**.

### Cell 1 — Define the contract
- Declares the fully qualified Unity Catalog source schema `john_snow_labs_adverse_drug_and_product_reaction.drug_and_product_reaction`.
- Lists three exact table names and required columns separately.
- Why: a generic "adverse events" API schema would be incorrect for this listing.
- After provider authorization, verifies that the exact source catalog is visible via a bounded read-only catalog lookup. The three source tables are still checked separately in the next cell.

### Cell 2 — Validate and count
- Uses `spark.table` on each table; `frame.columns` detects missing fields.
- Checks all selected column names before running existence queries. By default uses `limit(1).count()`; set `report_exact_source_counts=true` only for an authorized diagnostic requiring exact row counts.
- If a source is missing, empty or unreadable, stop and resolve access before any copying.
- Expected historical ballpark from Nov 4, 2026: 64,482 / 2,020 / 5,713 rows. These are reference/annotation records, not incidence counts.

### Cell 3 — Interpretation gate
- Logs explicit warnings about historical source and licensing.
- Review provider license before any downstream copying into owned Delta tables.
- A successful preflight proves only that the tables are present and readable; it does not confirm current license permissions or correctness of clinical interpretation.

## Notebook 00_workspace_readonly_audit.py — independent read-only cleanup investigation

**Goal:** Gather evidence to reorganize CareFlow360/Retail-AI notebook paths. **This code never moves or deletes objects.**

### Cell 1 — Create SDK client and limit
- `WorkspaceClient()` obtains current-user credentials within the notebook runtime.
- Reads the current user's home folder and caps the inventory at `MAX_OBJECTS=5000`.
- If SDK isn't installed or access is blocked, do not run an unauthenticated workaround.

### Cell 2 — Traverse folder tree
- Performs a bounded breadth-first traversal with the SDK iterator, without materializing every page. The cap includes rejected entries; only children under the inspected folder are traversed, and truncation is reported explicitly.
- Catches NotFound/PermissionDenied and reports unreadable folders. Unknown object types mark the inventory as incomplete because child traversal cannot be confirmed.
- Finds notebook/file paths; unlike SQL `information_schema`, this actually addresses workspace files.

### Cell 3 — Candidate misplacement flags
- Checks file paths for both CareFlow and Retail identifiers.
- A flag means **review**, not "delete"; jobs may depend on exact paths and names can be misleading.
- Print the inventory and compare it to job dependencies before planning a move.

### Cell 4 — No-action confirmation
- Prints an explicit statement that the notebook did not write, delete, or move files.
- Keep the two *existing* projects under CareFlow360 and Retail-AI; this *third* project gets its own DrugSafety360 folder.

## Notebook 01_bronze_ingest.py — Snapshot-based Bronze

**Goal:** Preserve source reference data over time without implying source event CDC.

### Cell 1 — Isolated writable schemas
- Declares `target_catalog` widget. Only `workspace` is accepted.
- Defers schema creation until every Marketplace source has been validated as readable, structurally compatible, and nonempty.
- Never writes to Marketplace, CareFlow360 or Retail-AI catalogs/schemas.
- The explicit catalog guard protects against accidentally overwriting a provider share.

### Cell 2 — Allowlist for three sources
- Maps user-friendly logical names to exact Marketplace source table names.
- Selects an explicit column allowlist. No `Remarks_by_Patient`, `Form_Sentence`, `Comment` or `Judgement_Remarks`.
- This is **data minimization**, not proof that all retained fields are non-sensitive.

### Cell 3 — Change detection
- `latest_snapshot` resolves each source snapshot from the latest eligible complete three-source poll; newer uncommitted Bronze rows are excluded.
- `compare_snapshot` compares SHA-256 hash multiplicities and returns the exact new row count in the same Spark action. It detects row additions, deletions and changes to duplicate counts.
- Why no simple MERGE? The source has no verified stable row/event primary key, and the shared data are not a per-event feed.
- Caveat: hash-based comparisons are not a general CDC guarantee. Full scans cost compute; the privacy/licensing position still applies.

### Cell 4 — Ingest and validate
- Validates all THREE source tables before writing. Missing/empty third-source data cannot cause a partial first/second-source refresh.
- **No `df.cache()`** — Databricks serverless rejects cache/persist/unpersist (`CACHE_REQUIRES_NEWER_CLIENT_ON_SERVERLESS_GC`, SQLSTATE 0A000); the fixed notebook re-scans sources without caching (verified live 2026-11-05).
- Uses `limit(1).count()` to reject empty source tables before schema creation or snapshot writes. During ingestion it still records an exact source row count for the poll.
- Writes a new Delta **append** snapshot only when the multiset changes. Each write has `_snapshot_id`, `_captured_at`, `_source_table`, `_record_hash`.
- On unchanged data, reuses the prior completed poll’s actual Bronze snapshot ID. The schema fingerprint checks selected names, types and nullability. Retained and staged Bronze rows are checked against recomputed payload hashes and expected source lineage; the post-write integrity check catches same-size source mutations, even if stored hash metadata is unchanged, before committing the poll. A failed poll retains its staged ID for diagnosis. Each three-source poll uses one unique `poll_run_id`.

### Cell 5 — Observability
- A successful poll appends `ingestion_log` after all three source checks and any required snapshot writes succeed. The log contains `poll_run_id`, source name, row count, actual active snapshot ID, changed flag, `poll_complete`, `status`, `error_message`, `job_run_id` and the check timestamp. If a poll FAILS (unreadable third source, source schema change, mid-loop write error), the failed poll is logged immediately with `poll_complete=false`, so partial polls are visible in the operational log instead of silent. No Spark cache/persist is used; source frames are simply re-scanned per action (serverless-compatible).
- Failure messages are assigned by the notebook. Unexpected provider or Spark exceptions produce a fixed stage message in the audit log and task failure. Use the stage, source name, audit identifiers, and schema fingerprint to triage. Access engine diagnostics separately under the workspace's existing access controls.
- This is a low-cost basis for a freshness/operations report; it does **not** mean every change was immediately observed.

An eligible three-source Bronze poll must have a single commit timestamp. Modern rows must also identify the same job run, or all be marked interactive. A scheduled job ID must be entirely numeric, including its last character. Poll and snapshot IDs must contain at least one non-whitespace character. The orphan-snapshot diagnostic applies the same rules.

## Notebook 02_silver_standardize.py — Normalized Silver plus quarantine

### Cell 1 — Resolve the latest completed poll manifest
- Validates writable catalog, creates only `workspace.drugsafety360_silver`.
- Reads `workspace.drugsafety360_ops.ingestion_log`, identifies the last complete three-source `poll_run_id`, and uses its recorded snapshot IDs. A poll is eligible ONLY if every log row in it carries `poll_complete=true` (a fully legacy three-entry poll may lack all flags if it has neither job identity nor schema fingerprint; an explicit `false` — e.g. from a failed poll — always disqualifies). Inside the adopted Job, Silver receives Bronze's `committed_poll_id` task value and the numeric Jobs run ID through dynamic parameters. It checks that the exact poll and every committed source row agree with the supplied poll and job run IDs before any writes. With both parameters empty, Silver, Gold and Quality must verify an interactive session via the Databricks task-values API before resolving the log-derived poll. Validates all selected committed Bronze snapshots before writing any Silver table. Newer unlogged/orphaned Bronze snapshots are excluded. Before the first overwrite, Silver persists a refresh intent with the scheduled run ID, source IDs and layer versions. A previous successful intent lets it skip unaffected Silver tables if their schema retains string source snapshot and record-hash columns. A missing or incompatible provenance column triggers repair of the owning source and dependent Gold marts. The check uses table schema metadata. An unfinished intent rebuilds all downstream tables.
- `publish()` overwrites each **project-owned** current Silver table only. Every output retains `source_snapshot_id` so the quality gate can prove the source generation, even when row counts match.

### Cell 2 — Product–reaction reference
- Renames source columns into consistent snake_case.
- Retains the SPC label date as `spc_label_date`, NOT an event-onset date.
- Creates `quality_error` for missing product or reaction term. Routes accepted rows to `adr_reference_current` and rejected rows to `adr_reference_quarantine`.
- Null Boolean flags and unspecified frequency are not automatically errors; the source includes unknown values.

### Cell 3 — Chemical/disease evidence
- Keeps chemical/disease IDs, labels, ambiguity, judgments and both annotated and verified relation fields.
- Do not collapse `annotated_relation` into `verified_relation`; a predicted Direct relation can be rejected by reviewers.
- Omits `Form_Sentence` (raw evidence text).

### Cell 4 — Narrative relation classifications
- Keeps only unit ID, relation type, relation description, ambiguity and judgment count.
- Intentionally excludes `Remarks_by_Patient` and document-level narrative text.
- This Silver table is suitable for aggregate classification counts, not exposing patient experiences.

### Cell 5 — Final confirmation
- Prints names of the completed Silver assets.
- Silver tables describe *current reference rows* and text annotations; they are not a patient-level clinical fact table.

## Notebook 03_gold_analytics.py — Seven analytical marts

The adopted Jobs task verifies both the committed Bronze poll and its run ID against the stored Silver plan before staging any Gold marts.

### Cell 1 — Read Gold inputs
- Validates the catalog and verifies the plan against the current release before creating `workspace.drugsafety360_gold` when staging is needed. A first publication must build all seven marts. A partial refresh must inherit every untouched mart from the planned predecessor. New writes must use a generation ID absent from all seven active marts, even if an older release has lost its own receipt. The activation merge checks these conditions again against the active pointer in the mutation snapshot.
- Rejects stale baselines and previously published candidate IDs. When the candidate is already active with the exact poll, sequence and generation map, the notebook skips staging without changing the persisted plan. Quality must still verify that same publication. After a conflict, inspect publication history and replan from Silver under the existing single-writer procedure. The preflight does not lock other writers.
- Reads Silver current tables; `publish()` appends immutable typed `<mart>_generations` rows using the plan's generation ID and a retry-safe Delta transaction identifier. Legacy unversioned marts are preserved.

### Cell 2 — Executive and association tables
- `executive_metrics`: reference rows, distinct products/substances/reactions/PT codes, class-warning and source-tagged row counts.
- `product_reference_summary`: count of reference rows and distinct reactions per product/substance.
- `product_reaction_associations`: distinct attribute combinations plus their source-row multiplicity.
- **Never** label these as adverse-event reports or absolute patient risk.

### Cell 3 — Label mix
- `frequency_mix` groups source frequency categories.
- `source_flags_mix` groups class warning, clinical-trial flag, and post-marketing flag.
- Counts may overlap across flags and are not denominators for incidence.

### Cell 4 — Evidence and narrative summaries
- `chemical_evidence_summary` groups annotated relation, verified relation and ambiguity.
- `narrative_label_summary` aggregates only coded classifications and ambiguity.
- This creates seven Gold outputs total, with no free-text public exposure.

## Notebook 04_quality_gate.py — Gate and operational audit

The adopted Jobs task verifies the same Bronze hand-off before writing quality results or activating Gold.

### Cell 1 — Isolate quality outputs
- Uses `workspace.drugsafety360_ops` to resolve the committed Bronze poll and stored refresh intent. Scheduled execution verifies their run identity before writing quality evidence.
- No CareFlow/Retail modification.

### Cell 2 — Null and non-empty checks
- Reconciles latest Bronze snapshot counts to all three corresponding Silver tables, including quarantined ADR records.
- Requires nonempty current Silver tables. Compares the expected ADR destination from Bronze with the actual Silver table in the same two-way multiset comparison. A valid row hidden in quarantine fails the gate even when the combined counts and hashes agree.
- Checks that all three latest Bronze snapshot IDs equal the IDs logged for the last completed ingestion poll.

### Cell 3 — Cross-layer reconciliation
- Requires exactly one executive metrics row; its business content, including all distinct metrics and `latest_snapshot_at = max(snapshot_at)`, is recomputed from Silver and compared column by column. Only the publication timestamp `computed_at` is excluded.
- Reads the executive count from the same row as the other metrics. A missing or invalid count fails the comparison and leaves its observed difference NULL.
- Each of the six remaining Gold summaries is RECOMPUTED from Silver with exactly the publish aggregation and compared to Gold as a full row multiset in both directions (`exceptAll`), so wrong grouping labels or incorrect per-group distinct metrics fail the gate — not just wrong totals.
- This is an engineering consistency check, not clinical safety validation.

### Cell 4 — Append log, fail if required
- Appends a timestamped record of each test to `quality_check_log`, including the policy-content `quality_rule_revision` declared in Cell 1. CI checks this revision against the notebook's canonical executable AST and the shared receipt policy. The additive optional field does not backfill or relabel historical rows.
- Raises `RuntimeError` if mandatory assertions fail so the scheduled Job is marked failed.
- A failed gate with fully checked sources appends a `quality_failed` intent listing only those Silver sources with complete passing evidence. For regeneration, review failures and restart at Silver. A direct quality retry after a verified repair first invalidates all previous reuse evidence and runs every check on the same candidate. The job still requires the correct committed Bronze poll. Changes to snapshots, schemas or transformation versions override any reuse decision.
- The retry rebuilds all candidate Gold marts and repeats every quality check. An interruption without a completed gate keeps conservative full recovery. Never treat the negative receipt as approval or activation. Before reverting to code that predates this status, complete the repair with the compatible reader. Older code rejects the new status and must not be made to skip it.

The source preflight, Bronze, Silver, Gold and quality notebooks all require `marketplace_use_authorized=true` before accessing data. See [Marketplace usage and retention](MARKETPLACE_USAGE.md).

## Notebook 05_maintenance.py — Delta housekeeping

### Cell 1 — Select the project tables
- Validates the writable catalog and lists the 14 physical owned tables: three Bronze snapshots, four Silver current/quarantine tables, and seven Gold generation tables.

### Cell 2 — Maintain each table
- After the quality gate, authorized maintenance runs on Mondays in America/Chicago, or with `run_maintenance_now=true`. It checks `DESCRIBE DETAIL` for every target and stops before any mutations if names share a physical Delta ID. It optimizes tables with at least eight active files averaging under 16 MiB, and runs `VACUUM RETAIN 168 HOURS` only with separate explicit `verified_consumer_retention=true` approval after every pinned consumer and recovery window is reviewed. The ops logs and refresh-state table are outside this list.
- Reports exact row counts only when the `report_row_counts` widget is enabled and the physical Delta identity still matches.

### Cell 3 — Report the outcome
- Prints the completed table count and fails the task if any expected table was missing.

## Suggested authorized demo order

While the provider grant is absent, demonstrate [generated-data publication](SYNTHETIC_PUBLICATION.md) and source code. The following provider-backed steps are conditional on the documented grant and explicit operator approval; the schedule alone does not authorize them.


1. Read-only source preflight, show the three exact source tables.
2. Explain difference between reference-term counts and adverse-event cases.
3. Run Bronze; inspect `_snapshot_id` and poll log.
4. Run Silver; inspect accepted/quarantined row counts.
5. Run Gold; show reference-product and frequency breakdowns.
6. Run Quality; inspect the appended log.
7. Re-run Bronze unchanged; confirm no new snapshot if source rows are identical.
8. Show Maintenance and its output. Then show the deployed `dev` job's daily midnight America/Chicago schedule and distinguish manual and scheduled runs in the history.

See `docs/DEPLOYMENT_GUIDE.md` for detailed commands and `docs/TROUBLESHOOTING.md` for failure modes.


### Gold publication and the quality boundary

Gold cell 1 uses the Silver intent to pin immutable candidate generations.
Cells 2–4 append only the marts selected for the new release. The existing
published generation IDs stay readable during staging. Quality cell 3
reconciles all seven planned generations. Cell 4 writes its quality evidence
before atomically committing the validated release and head pointer.
The merge requires either an empty manifest for first publication or the
expected previous pointer and a unique matching receipt. If quality fails,
a reader can continue using its previous pinned release.

### Maintenance retention gate
Even after the provider grant and operator approval are satisfied, the default maintenance run only compacts eligible tables. All owned table metadata must describe valid Delta storage before any commands run. Set `verified_consumer_retention=true` only after reviewing licensed retention, every pinned reader and rollback window, and excluding concurrent writers. The seven-day physical file-retention interval is unchanged. This does not authorize deletion of logical snapshots.

The Silver refresh preserves repeated source records so committed snapshot counts
and downstream reconciliation use the same multiplicity. Stored refresh plans with
duplicate JSON keys are rejected before they can control recovery.

Refresh intent writes verify status and poll identity and refuse nonfinite
JSON before looking up or writing the state table. Existing Silver lineage
can be reused only from structured prior snapshot and transformation metadata.
Gold staging reserves its generation column for the publisher, and activation
checks the exact affected-row result before confirming the new release.
Source preflight validates the exact-count widget and reports successful checks
after all expected tables pass. The read-only workspace inventory requires a
canonical user home and skips malformed child paths.

Bronze checks case-insensitive source-column uniqueness, exact run identity
and typed multiset signatures before reporting an observed snapshot. These
checks preserve legitimate duplicate source rows.
