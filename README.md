# DrugSafety360 — Public drug labeling and gated reference analytics

The [public openFDA pipeline](public_data/README.md) tracks weekly counts of indexed U.S. human drug labeling documents by effective date. It uses a separate public endpoint and does not require a Marketplace grant. GitHub Actions checks the snapshot and history against independent fetch-step digests before publication. The FDA dashboard shows when the current snapshot was first observed. Unchanged refreshes preserve that timestamp.

The historical loader queries daily openFDA counts for human prescription and over-the-counter drug labels from 2010 onward. Before replacing historical counts, the publisher checks stored provenance and rejects conflicting writes made since extraction began. The history reflects the FDA’s current index, where older effective dates are sparse. [History and table guide](public_data/HISTORY.md) · [FDA Drug Labeling dataset](https://open.fda.gov/apis/drug/label/) · [Direct FDA API example for 2025 counts by type](https://api.fda.gov/drug/label.json?search=effective_time%3A%5B20250101%20TO%2020251231%5D%20AND%20%28openfda.product_type.exact%3A%22HUMAN%20PRESCRIPTION%20DRUG%22%20OR%20openfda.product_type.exact%3A%22HUMAN%20OTC%20DRUG%22%29&count=openfda.product_type.exact&limit=2)

The John Snow Labs Marketplace reference pipeline remains separately authorization-gated. A successful gate alone does not indicate a provider refresh. This repository does not redistribute provider data.

The [generated-data checks](docs/SYNTHETIC_PUBLICATION.md#release-consistency-checks) verify release timestamps, recorded changes and grouped Gold metrics. [Schedule diagnostics](docs/DATABRICKS_CI_CD.md#schedule-evidence-and-task-budgets) use bounded UTC history and leave ambiguous daily slots unresolved.

The [offline SQLite CLI](docs/SYNTHETIC_PUBLICATION.md#local-publication-and-report-integrity) checks retained generation digests on new publications and protects database files when writing reports. The public history uploader streams a private copy of the verified Parquet bytes.

The [release checks](docs/DATABRICKS_CI_CD.md#protected-job-and-release-records) compare execution settings and notification destinations with the reviewed configuration. The guarded workflow requires Databricks CLI 1.32.0 and a fresh version 3 plan. Saved plans and bundle summaries must identify each protected resource exactly once.

## Verified deployment

The records below are dated historical evidence. The [December 14 repository audit](FULL_REPOSITORY_AUDIT.md) records the exact source revision and fresh local checks; current workspace state remains unverified because authorized workspace access was unavailable.


On December 12, 2026, the adopted `dev` job ran at midnight America/Chicago. The authorization check and its condition succeeded, and all five Marketplace processing tasks were excluded. The later guarded deployment of `d8a1d5c` preserved the job ID and daily schedule, and its source was verified against GitHub. See the [native scheduled run](https://dbc-11dcf304-ed66.cloud.databricks.com/jobs/1006176148395277/runs/780486882579276), [guarded deployment](https://github.com/ChandraLKaikala/JohnSnowDatabricks/actions/runs/48956470785), and [Marketplace terms](docs/MARKETPLACE_USAGE.md).

Historical project records identify the Workspace Gold Explorer as an unpublished draft; this audit did not inspect its current live state. The optional Source Explorer is retained as reference JSON. GitHub Actions validates changes, and automated deployment requires the configuration in the [deployment runbook](docs/DATABRICKS_CI_CD.md).

## Dataset: configured source and historical observations

Catalog: `john_snow_labs_adverse_drug_and_product_reaction`

Schema: `drug_and_product_reaction`

| Source table (within that schema) | Observed rows | Meaning |
| --- | ---: | --- |
| `adverse_reaction_with_preferred_term_and_system_organ_class_codes` | 64,482 | Product-to-adverse-reaction labeling/reference terms and MedDRA fields |
| `drug_relationship_database` | 2,020 | Annotated text relationship classifications (patient narratives are excluded from replication) |
| `chemicals_contributing_to_disease` | 5,713 | Literature-derived chemical/disease annotation pairs and human verification fields |

These are **NOT a live adverse-event stream**, patient-level incidence, confirmed causality, or treatment advice. The `Date_Of_Most_Recent_SPC` column refers to the product information/label date, not the onset of a reaction. Never calculate risk rates from the number of reference rows. The source data were observed through the connected workspace on November 4, 2026; counts may differ when you run the project.

## Architecture

Marketplace / Unity Catalog (source share, read-only) → Bronze (`workspace.drugsafety360_bronze`; append-only snapshots, duplicate multiplicities retained) → Silver (`workspace.drugsafety360_silver`; trimmed fields, explicit quarantine, patient remarks excluded) → Gold (`workspace.drugsafety360_gold`; 7 summary marts) → Quality/operational logs (`workspace.drugsafety360_ops`) → optional AI/BI dashboard.

The adopted `dev` Databricks job runs daily at midnight America/Chicago. It evaluates the Marketplace authorization gate before the five sequential processing tasks: **Bronze → Silver → Gold → Quality → Maintenance**. Periodic polling can only detect changes that the Marketplace provider has published; it does **not** create genuine event-stream latency.

The Gold Explorer repository template follows the Databricks Git folder format. The template (`dashboards/gold_explorer.lvdash.json`) retains the seven legacy mart queries as nonexecuting comments. All provider-derived SQL and dashboard data queries fail closed until a reviewed grant and explicit operator approval support a separate query change. Existing live and historical dashboards are untouched. These counts mean reference records or annotations; they do not measure incidence or risk.

> **No `drugsafety360_quality` schema — BY DESIGN.** There is deliberately no `workspace.drugsafety360_quality` schema. Quality results live in `workspace.drugsafety360_ops.quality_check_log`, written by `src/04_quality_gate.py` alongside the ingestion log. Do not create a `drugsafety360_quality` schema; a missing one is not a gap.

## Contents

- `src/00_check_marketplace_authorization.py`: metadata-only grant check for the scheduled authorization branch.
- `src/00_source_preflight.py`: read-only source presence/schema/count check.
- `src/00_workspace_readonly_audit.py`: read-only inventory of your workspace files for CareFlow360/Retail-AI cleanup review. **No moves/deletes.**
- `src/01_bronze_ingest.py`: change-aware snapshots into owned Unity Catalog Delta tables.
- `src/02_silver_standardize.py`: normalization, current snapshots and ADR quarantine.
- `src/03_gold_analytics.py`: seven bounded business/reference summaries.
- `src/04_quality_gate.py`: source/Gold consistency checks and append-only quality log, with a source-derived quality-rule revision for each new result. A completed negative gate records which Silver sources passed reconciliation for the next authorized retry.
- `src/05_maintenance.py`: weekly authorized housekeeping for three Bronze, four Silver and seven physical Gold generation tables. Each target must have a distinct physical Delta ID before any maintenance begins. Compaction uses file metadata. VACUUM additionally requires `verified_consumer_retention=true` and retains at least seven days.
- `databricks.yml` + `resources/job.yml`: Databricks Asset Bundle and serverless Job.
- `sql/read_only_source_validation.sql`: disabled source query examples plus a metadata-only inventory.
- `sql/post_deployment_validation.sql`: disabled query examples for Bronze orphan inventory and pinned versioned Gold evidence, with metadata-only table inventory still available.
- `sql/maintenance.sql`: 14 metadata-only `DESCRIBE DETAIL` statements; it performs no maintenance. Use the gated notebook for separately authorized conditional maintenance.
- `dashboards/jsl_source_explorer.json`: disabled reference JSON for the optional source-data AI/BI dashboard (3 pages, 17 widgets). The plain JSON filename keeps it from registering another dashboard when the Workspace Git folder is pulled.
- `dashboards/gold_explorer.lvdash.json`: disabled Gold-backed AI/BI template (1 page, 6 visual widgets + header; original seven query definitions retained in comments).
- `tests/test_contract.py` + `tests/test_spark_pipeline.py` + `tests/test_dashboard_contract.py` + `.github/workflows/static-checks.yml`: source-format/bundle contract tests and **synthetic PySpark execution of notebook transformations**. Spark tests simulate owned-table writes in memory; they do not test Databricks Delta/Unity Catalog I/O.
- `docs/CELL_BY_CELL.md`: **cell-by-cell explanations** matching each notebook's explicit `# COMMAND ----------` boundaries.
- `docs/ARCHITECTURE.md`: detailed design and governance explanation.
- [GitHub release guide](docs/DATABRICKS_CI_CD.md) covers the guarded
  manual `dev` deployment. The DrugSafety360 schedule is enabled with Marketplace processing gated.
- `docs/DEPLOYMENT_GUIDE.md`: deployment **directly from the Databricks Git-folder bundle editor** or from a separate authenticated CLI, verification and rollback.
- `docs/DATA_DICTIONARY.md`: source-to-target lineage.
- `docs/WORKSPACE_CLEANUP.md`: cautious audit plan for existing projects.
- `docs/CODE_REVIEW.md`: verified corrections and remaining runtime test limitations.
- `docs/TROUBLESHOOTING.md`: error cases and remediations.
- `PRESENTATION.md`: presentation-ready Markdown slides, narrative and demo agenda.

## Import into Databricks without mixing existing projects

1. In Databricks, create a **Git folder** under your user home named `DrugSafety360`; choose **GitHub** and repository URL: https://github.com/ChandraLKaikala/JohnSnowDatabricks . Select the repository default branch (`main`).
2. Open the Git folder and verify `src`, `docs`, `resources`, `sql`, and `databricks.yml` are visible. The Python files use Databricks notebook-source markers; open each under `src` as notebooks.
3. Confirm rights to automated access, copying, and retention before using the Marketplace data. See [Marketplace usage and retention](docs/MARKETPLACE_USAGE.md).
4. Before any deploy, use the existing owner identity and verify the `dev` bundle summary binds `drugsafety360_refresh` to job `1006176148395277`. Inspect a plan that preserves the current resource and midnight America/Chicago schedule. Stop if the binding is absent or another bundle owns it; follow [the adoption runbook](docs/DATABRICKS_CI_CD.md#verify-the-existing-drugsafety360-deployment).
5. After separate deployment approval, apply the reviewed saved plan through the guarded workflow. The workspace bundle editor is an alternative only when it uses the same verified deployment identity, root, target and existing binding. See [deployment prerequisites](DEPLOYMENT_SAFETY_CHECKLIST.md).
6. The adopted `dev` job keeps its schedule enabled with provider processing disabled by default. The alternate `free` target stays inactive. Use synthetic tests for isolated checks. Git-folder sync updates the checkout. The bundle deploy step updates the Job and its files.
7. Do not import this project into your CareFlow360 or Retail-AI directories. This is a **third independent project**.

Once authorized, a manual alternative is to run the notebook sequence from the Git folder (Bronze, Silver, Gold, Quality, Maintenance). Manual notebook execution is not the same as deploying the Asset Bundle Job.

## Boundaries, Free Edition and safety

- This project targets serverless notebooks/Jobs **where enabled** for the account and subject to Free Edition quota. It uses a sequential task graph and `max_concurrent_runs: 1`.
- The project **does not** touch `workspace.careflow360*` or `workspace.retail_*`; its writes are restricted to `workspace.drugsafety360_*`.
- Source `Remarks_by_Patient`, `Form_Sentence`, unstructured comments and judgment narratives are deliberately excluded; don't put these into public dashboards.
- A source change is detected by comparing SHA-256 hashes **and multiplicities** across snapshot versions. There is no stable source event ID, so full snapshot polling is used; do not claim exactly-once streaming.
- The quality gate compares each ADR row’s destination (current or quarantine) and payload against Bronze, preserving repeated valid rows. A missing executive count records a failed comparison and blocks activation.
- Before Gold staging, the job checks the planned predecessor, inherited generations and whether the proposed release ID is already published. Every generation still referenced by an active mart remains protected even when an older release receipt is missing. An exact replay after activation skips writes and still runs Quality. Gold activation requires an empty manifest for the first publication. Each subsequent publication rechecks the active pointer, inherited generations and unique matching receipt in the same Delta merge.
- For historical Gold reads, pass an explicit release ID to `published_mart`. A missing pin no longer silently selects the active release. The synthetic `active_gold()` reader verifies each generation against its declared scenario and transformation version before returning the seven marts.
- [Synthetic publication](docs/SYNTHETIC_PUBLICATION.md) also checks the prior manifest and published receipt during activation. A dangling successful receipt blocks reuse of its release ID and initialization over retained history. The saved dashboard queries recheck the synthetic scenario and publication time on each read. A missing or mistimed publication interrupts freshness comparisons. Pointer diagnosis and activation reject a slot that predates its selected release. The read-only generation inventory rechecks the slot and historical release evidence before listing candidates. Age checks on idle synthetic tables use the latest retained Delta version when it is old enough.
- Quality checks verify structural properties, not medical safety, causation, model calibration, or regulatory fitness.
- The optional `quality_rule_revision` log column identifies the executable quality policy through a CI-checked canonical-AST SHA-256. Historical rows keep their original evidence and can have no revision; the new column takes effect only after a separately approved deployment and provider-authorized execution. See [the data dictionary](docs/DATA_DICTIONARY.md).
- All destructive workspace cleanup must be separately reviewed. A table called LEGACY or a file with an odd location is not evidence that deletion is safe.
- The linked provider terms restrict automated access, copying, derivative works and retention. Obtain an applicable listing-specific grant before using data. See [Marketplace usage and retention](docs/MARKETPLACE_USAGE.md).

## Review and limitations

The repository's checks parse notebook Python, validate YAML and isolation contracts, and **run notebook transformations using local PySpark with synthetic source rows and an in-memory replacement for table writes**. This does not perform real Databricks Delta/Unity Catalog writes or Databricks Asset Bundle validation. **Workspace permissions, provider terms, runtime availability, Delta sink behavior, actual job scheduling and dashboard rendering still require validation in your workspace.** No one can truthfully promise zero execution errors without that environment test.

See [DEPLOYMENT_GUIDE](docs/DEPLOYMENT_GUIDE.md), [CELL_BY_CELL](docs/CELL_BY_CELL.md), [ARCHITECTURE](docs/ARCHITECTURE.md) and [PRESENTATION](PRESENTATION.md).


### Reliability corrections

Earlier reliability work added all-source preflight before any Bronze writes, a poll-level run ID with real active snapshot IDs, full Bronze/Silver/Gold count reconciliation, and failure-path PySpark tests. See [CODE_REVIEW](docs/CODE_REVIEW.md). It still cannot guarantee atomic cross-table commits or runtime compatibility in your Databricks workspace.


### Committed-snapshot protection

Silver reads the last completed three-source Bronze ingestion **manifest**, not an unlogged newer Bronze snapshot from an interrupted run. Bronze, Silver and Quality use [one receipt policy](docs/DEPLOYMENT_GUIDE.md#scheduled-poll-identity-and-interactive-repair) to reject missing completion evidence on modern polls. Persisted job IDs must match the whole numeric string. Poll and snapshot IDs containing only whitespace are ineligible. Silver, Gold and Quality accept blank poll parameters only after verifying an interactive session. Delta transaction versions protect refresh sequence allocation. Keep a single writer across all layers. Before a completed Bronze poll can reuse or commit a snapshot, the retained or newly written payload must match its stored record hash and expected source lineage. Both Gold and synthetic publishers reject stray active pointers, including rows under unexpected keys. The synthetic dashboard, pin utility and typed Gold readers reject conflicting manifest identities and mismatched receipt scenarios. The Python Gold reader requires a publication timestamp on each selected receipt and checks the active pointer against the receipt down to the microsecond. The published-mart reader checks the selected generation before caller filters and rejects a missing generation, duplicate executive rows or an invalid executive reference count. The disabled SQL examples reject whitespace-only Gold poll IDs and inconsistent quality revisions in the latest eligible batch. Each Silver table carries its source snapshot ID, and the quality gate checks these IDs and row counts. See [CODE_REVIEW](docs/CODE_REVIEW.md). This does **not** turn cross-table overwrites into a single atomic transaction.


## Full code and workspace audit (2026-11-04)

The earlier dashboard export used a broken dataset contract and unbound measure expressions. The reviewed source-dashboard JSON now uses SQL queryLines, a record_marker COUNT, and matching widget field bindings. The GitHub workflow tests these bindings. Refer to [FULL_PROJECT_AUDIT](docs/FULL_PROJECT_AUDIT.md) for verified findings and remaining risks.

**Historical evidence (November 5, 2026):** The earlier four-task deployment produced 16 Delta tables across four schemas and passed 24 of 24 quality checks. An unchanged-source rerun logged `changed=false` for each source and reused its snapshot ID. See [the current verified deployment](#verified-deployment) for the later authorization-gated job.

## GitHub Actions deployment

See the [Databricks deployment runbook](docs/DATABRICKS_CI_CD.md) for bundle adoption and automated deployment from `main`.

## Generated-data release acceptance and change detail

The provider grant remains unset, the operator flag remains false, and the
daily schedule skips the Marketplace path. The generated-data path includes
the unchanged nine-case `synthetic/native_acceptance.py` harness for staged
failure, retry, lost acknowledgements, stale writers, rollback and corruption.
The additive `synthetic/native_evidence.py` wrapper prepares an exact-Git,
six-file manifest and defaults to a SQL-free preflight. After separate native
approval, it compiles verified source bytes in a fresh context and retains
request/result, runtime metadata and six-table Delta identity/version evidence.
Offline verification also requires the request to be a matching preexecution
record with the same generated-only scope and provider exclusion.
File and direct-call verification reject nonfinite JSON metadata, including
numeric exponent overflow. Retained synthetic manifests use the same finite
number boundary before publication can write; finite values remain supported.
Native execution remains blocked; local tests and a structurally valid JSON
report do not prove native acceptance or an authenticated host. Follow the
[synthetic runbook](docs/SYNTHETIC_PUBLICATION.md) for approval scope, trusted
manifest digest, execution and independent run-record verification.

Generated scenarios also cover duplicate multiplicity, quarantine and missing
terminology, and additive schema changes. New publications retain exact
added/removed rows and before/after field evidence for all three sources.
Missing and whitespace-only identities remain unpaired. Field history
distinguishes absent fields from nulls and JSON booleans from numbers.
The local SQLite publisher checks changes against both releases before
displaying or reusing the active publication. Historical manifests and
release predicates stay unchanged. The three public and synthetic dashboard
files use version 2 table widgets. The local pin tool checks verification
metadata before replacement, and the benchmark checks the active release,
source fingerprints and actual recomputations before reporting timings.

The Free Edition compatibility tests scan Python and SQL in the runtime sources, extensions, scripts, synthetic fixtures and public data adapters. Driver collection and cross joins are flagged for review of their input bounds.

The native synthetic acceptance runner fails if a statement returns more than 100 rows to the driver.
