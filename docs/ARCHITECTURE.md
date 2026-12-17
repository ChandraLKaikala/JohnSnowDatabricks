# Detailed Architecture and Engineering Decisions

## Problem statement
Build a reproducible, governed data engineering portfolio project on Databricks Free Edition using the **installed** John Snow Labs Adverse Drug & Product Reaction Marketplace listing. Deliver: source validation, Bronze/Silver/Gold Delta tables, change detection, data quality, operational logs, dashboards and documentation.

The business goal is **product-label and text-annotation exploration**. It is **not** measuring spontaneous adverse-event incidence, computing clinical risks, validating causal associations or forecasting real-time patient events.

## Historical source observations (November 4, 2026; not reverified here)

The source identifiers below are configured in code. Row counts, provider metadata and workspace observations are dated project records, not a fresh inspection during the December 14 audit. Authorized workspace access was unavailable and no provider data was read.

- Catalog: `john_snow_labs_adverse_drug_and_product_reaction`.
- Data schema: `drug_and_product_reaction`.
- `adverse_reaction_with_preferred_term_and_system_organ_class_codes`: 64,482 rows; 917 medicinal products, 575 active substances, 6,910 distinct reaction terms, 3,140 PT codes, 30 SOC codes.
- `drug_relationship_database`: 2,020 annotation rows, 2,019 distinct documents.
- `chemicals_contributing_to_disease`: 5,713 literature-derived relation annotation rows.
- Product information (SPC) dates are historical (2006–2016). There is no provider-exposed live event timestamp or confirmed CDC feed here.
- Some chemical-disease relations labeled Direct are later verified as No Relation. Keep labels and human verification separate.

## Logical architecture

```mermaid
flowchart TD
    Grant["Provider grant and operator approval"] --> Poll["All three source contracts and snapshots"]
    Poll --> Bronze["Bronze: three append-only snapshot tables"]
    Bronze --> Manifest["Ops: complete three-source poll manifest"]
    Manifest --> Silver["Silver: three current tables and quarantine"]
    Silver --> Stage["Gold: seven immutable generation tables"]
    Stage --> Gate["Quality: exact payload and mart reconciliation"]
    Gate -->|all checks pass| Head["One transaction: release receipt and active pointer"]
    Head --> Reader["Authorized reader pins one release ID"]
    Gate -->|failure| Prior["Prior published release remains authoritative"]
```

The four owned schemas are `workspace.drugsafety360_bronze`,
`workspace.drugsafety360_silver`, `workspace.drugsafety360_gold`, and
`workspace.drugsafety360_ops`. Ops holds ingestion, quality, and refresh-state
logs; it is not a separate quality schema. Existing legacy Gold tables are
retained historical assets. Maintenance covers 14 physical data tables,
excludes control/log tables, and requires a separate retention approval for
VACUUM. There are no streaming checkpoints or ML models in this project.


Historical project records identify an unpublished Gold Explorer draft based on `dashboards/gold_explorer.lvdash.json`. The retained repository template has seven disabled datasets; the original legacy queries remain in comments. No live dashboard was changed by this audit. The optional disabled Source Explorer definition lives in `dashboards/jsl_source_explorer.json` as a reference. See [the deployment guide](DEPLOYMENT_GUIDE.md#6-dashboard) for the independent checks required before publication.

## Bronze semantics
A source table is not a Kafka topic. There is no dependable event ID in the verified schema. A full snapshot can at best detect that the *multiset* of current source records changed. For each source:
1. Select a stable allowlist of columns to reduce data movement, limit exposure and avoid schema drift from unrelated source columns.
2. Serialize fields deterministically with nulls and hash with SHA-256.
3. Group hashes and compare their multiplicities against the newest captured snapshot.
4. If unchanged, do not append another Bronze copy.
5. If changed, write a new snapshot with ID, capture timestamp, source name and hash.
6. Validate the schema and read at most one result row per source before the first write. Recheck the exact row count during ingestion for the audit log. This path uses no DataFrame caching on serverless compute.
7. Log a unique poll run ID and the actual active source snapshot ID even when unchanged; this enables lineage checks. Multi-table writes still are not atomic.

This design is **idempotent for unchanged source** in sequential runs. It is not transactional across all three sources; concurrent writers should be disabled. Full snapshot polling is finite-cost but not strictly incremental.

## Silver semantics
Silver current tables use the **last completed three-source ingestion poll's manifest**, not the newest raw Bronze snapshot. A failed ingestion may append one Bronze table without committing a complete poll; newer unlogged data are kept for recovery but never used by Silver. Only accepted ADR rows with product and reaction terms enter the current table; invalid rows are in the quarantine table. Row duplicates may reflect repeated label associations, so do not deduplicate blindly. Null age, gender, and frequency values are expected labels, not automatically corrupt records. Carefully distinguish coding fields:
- `MedDRA_PT_Code`: preferred-term code (cast to STRING in Silver; identifier, not arithmetic — malformed/unparseable values are normalized to NULL, never silently numeric-coerced)
- `MedDRA_SOC_Code`: system organ class code (cast to STRING in Silver; identifier, not arithmetic — malformed/unparseable values are normalized to NULL, never silently numeric-coerced)
- `Date_Of_Most_Recent_SPC`: label date (DATE)
- `Is_Clinical_Trial`, `Is_Post_Marketing_Surveillance`: source flags, not cohort sizes

## Gold semantics and data products
- **Executive overview:** number of reference rows, products, substances, reaction terms and source tags.
- **Product catalog:** number of reference associations and unique reaction vocabulary per product.
- **Product-reaction map:** coded label associations and their recorded multiplicities.
- **Label-frequency mix:** counts of source frequency descriptors.
- **Source tag mix:** class warning, trial, and postmarketing flags.
- **Evidence quality:** annotated vs human-verified chemical-disease relations.
- **Narrative classification:** aggregate relation labels without revealing free text.

No treatment suggestions, safety conclusions, side-effect probabilities, patient-level risks or diagnosis predictions are generated.

## Orchestration and \"real-time\"
The adopted Databricks Asset Bundle job runs a serverless authorization check and branches before its five sequential processing tasks: Bronze → Silver → Gold → Quality → Maintenance (`src/05_maintenance.py`, weekly compaction according to Delta file metadata and a separately gated seven-day file-retention window, `max_retries: 0`, after the quality gate). The adopted `dev` target runs the gate at midnight America/Chicago. The disabled-by-default provider branch requires a documented grant. A daily batch provides eventual detection of **Marketplace changes only if the provider publishes them**; it cannot make a static 2006–2016 dataset real-time. Triggered/continuous streaming would require a separately licensed live source (and different event-time/event-ID contracts).

For Free Edition keep costs bounded: one job run at once, no simultaneous tasks, inspect compute quota, adjust recurrence downwards for static data, and turn off idle resources. Feature availability and quota can vary; confirm in your workspace.

## Bronze snapshot stability

Bronze only compares against snapshot IDs in the latest complete three-source
poll. The first poll following a legacy deployment records the allowlisted
column names, types and nullability as a fingerprint. Later incompatible
selected-column changes stop writes for all three sources until the contract
is reviewed. Extra columns outside the allowlist have no effect.

Before a changed snapshot can enter the completed poll manifest, Bronze
compares the observed row count and two independent salted aggregate sums
over record-hash multiplicity with the staged Delta snapshot. These bounded
integrity signals detect intervening content changes even when row counts
match. They do not supply a provider transaction ID or prove an immutable
shared-source read. An incomplete poll records the staged identifier for
review and never becomes the comparison baseline.

## Selective downstream refresh and recovery

Silver records an intent in `workspace.drugsafety360_ops.refresh_state` before the first overwrite. It compares the committed Bronze snapshot IDs and the source/layer versions in `src/refresh_state.py` with the last state. After a successful run, a poll with unchanged snapshots and transformation versions makes no Silver or Gold writes. A changed source or version refreshes its affected outputs. Reuse also requires both Silver provenance columns to exist with string types. Missing tables or incompatible lineage schemas trigger repair of that source and its Gold marts. This check reads table schema metadata. The independent quality gate still reconciles rows before activation. The quality gate still checks all Gold marts and records success only after every validation passes. An unfinished intent triggers a full downstream rebuild on the next poll, including when Bronze IDs are unchanged. Keep one writer per bundle job. The contract test calculates a code fingerprint for each source and layer, including shared transformation helpers. Update the identifiers in `src/refresh_state.py` from the contract test output when the transformations change. Gold and quality reject a staged plan if the deployed transformation versions change before either task starts. Restart from Silver to record a new plan.

Gold uses one typed Delta generation table per mart. Silver pins its expected Gold head and selects the staged or previously validated generation for each mart. Job retries use a per-generation Delta transaction identifier, and a failed Gold or quality run cannot move the active release. The quality task reconciles all seven marts, including executive snapshot freshness, before a conditional Delta merge inserts both the release receipt and active pointer in one transaction. The monotonic Gold release sequence is distinct from the Bronze polling and downstream refresh log. Activation refuses to re-register an existing release ID, and recovery or unchanged quality checks reject a plan that no longer represents the active release.

The configured daily job skips the provider processing branch while the grant is absent; current live execution was not inspected. Historical records describe the existing Gold dashboard as referencing legacy tables; its current deployed query text was not accessible in this audit. The first authorized run stages all seven marts without overwriting those tables. After the owner has documented a grant covering private staging, historical releases and reader access, configure consumers to pass one explicit release ID to every dataset, using [the pinned query](../sql/read_pinned_gold_release.sql). A previous release remains addressable while its authorized generation rows exist. No production query or dashboard has been switched to the versioned interface. The [generated-data publication check](SYNTHETIC_PUBLICATION.md) covers isolated synthetic readers and history.

## Data privacy, security and provider rights
- Reads are limited to the John Snow Labs shared catalog.
- Writes are explicitly restricted to new `workspace.drugsafety360_*` schemas.
- The ingestion allowlist excludes `Remarks_by_Patient`, long source sentences, comments and judgment remarks.
- Verify provider Marketplace terms before copying into your own Delta tables, exporting, publishing, or redistributing output.
- Marketplace processing is disabled by default. See [Marketplace usage and retention](MARKETPLACE_USAGE.md).
- Do not commit Marketplace data, account tokens, user details, patient text or notebook output containing narratives into GitHub.
- Use Unity Catalog privileges for separate reader/writer roles; the example does **not** automatically grant access to users or service principals.

## Data quality and operational observability
- Preflight: required fields and nonempty sources; optional records shown only with privacy review.
- Ingestion: compare hash counts, refuse empty sources, append poll log.
- Silver: quarantine missing ADR product/reaction, preserve provenance hashes.
- Gold: descriptive aggregates and timestamped computation.
- Quality gate: check the committed poll's Bronze-to-Silver counts, verify `source_snapshot_id` on each nonempty Silver output (not only record counts), and validate all seven Gold marts by RECOMPUTING each aggregation from Silver and comparing the full row multisets in both directions (`exceptAll`) — wrong grouping labels or incorrect per-group distinct metrics fail, not just wrong totals. The committed poll must carry `poll_complete=true` (only a wholly legacy three-row poll without job identity or schema fingerprint can omit flags; an explicit `false` fails), orphan Bronze snapshot rows from failed polls are surfaced informationally via a NULL-safe `left_anti` join, and the Job task value `committed_poll_id` published by Bronze is cross-checked so tasks never independently resolve 'latest'.
- **No `drugsafety360_quality` schema — BY DESIGN.** There is deliberately no `workspace.drugsafety360_quality` schema. `src/04_quality_gate.py` writes every check result to `workspace.drugsafety360_ops.quality_check_log` (alongside the ingestion log in the same ops schema), and no notebook or SQL file references a `drugsafety360_quality` schema. Do not create that schema; its absence is not a gap.
- Maintenance: on Mondays in America/Chicago, use `DESCRIBE DETAIL` to detect eight or more active files averaging under 16 MiB, compact those tables, and run `VACUUM RETAIN 168 HOURS` only after explicit consumer-retention approval. This applies to three Bronze, four Silver and seven physical Gold generation tables. Control and Ops tables are excluded. A missing table fails the maintenance task loudly instead of being silently treated as maintained.
- Limitations: no automated medical/coding validation, no source SLA, no reliable source event-time latency measure, no regulatory compliance certification.

## Existing-workspace cleanup isolation
The project contains a **read-only audit** notebook for user-home workspace folders. An earlier Unity Catalog scan found CareFlow360 and Retail-AI tables separated by schema. Folder placement cannot be inferred from table schema. Avoid manually deleting Lakeflow-managed `__materialization_*` tables; a \"LEGACY\" label is not a verified deletion plan.

## Failure handling and recovery
Every write targets isolated DrugSafety360 tables. If an ingestion task fails, the next run can compare the previous successfully committed snapshot; partial multi-source snapshot writes may exist, so inspect logs. If a Gold table is invalid, rerun Silver then Gold after correcting source issues. Save backups/checkpoints before any manual destructive changes. On deployment, verify the authorization-only path in a manual run. Verify processing stages after grant review. Keep the alternate `free` target inactive. It is not a supported path to creating another live job; any future isolated deployment needs a separate approved resource and data-scope plan.
