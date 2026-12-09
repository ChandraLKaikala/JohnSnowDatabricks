# DrugSafety360 — John Snow Labs Adverse Drug & Product Reaction Lakehouse

A documented, reproducible **Databricks Free Edition-oriented** Medallion lakehouse project using **real John Snow Labs Marketplace data** in Unity Catalog. This repository contains **code and deployment definitions, not redistributed provider data**.

> **Status (2026-11-05): DEPLOYED AND VALIDATED in the connected Databricks workspace.** The bundle's paused job `drugsafety360_refresh` (job_id 121764449857357) ran all four tasks end-to-end successfully; 16 Delta tables exist across four `workspace.drugsafety360_*` schemas; Bronze counts reconcile exactly with source (64,482 ADR reference / 5,713 chemical / 2,020 narrative rows, one snapshot each); 24/24 quality-gate checks passed; an unchanged-source re-run logged `changed=false` for all three sources (idempotent). The source-explorer AI/BI dashboard renders and is published. This GitHub repository is the SOURCE CODE release for that verified deployment.

> **Branch note:** this branch adds a Gold-backed dashboard (`dashboards/gold_explorer.lvdash.json`) and a fifth, sequential maintenance task (`src/05_maintenance.py`). Those additions have **not yet been deployed or validated** in Databricks — bundle validate/deploy, a full job run including maintenance, and Gold dashboard rendering still need a live run (see the PR description).

## Dataset: exact installed source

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

A serverless five-task Databricks Job runs **Bronze → Silver → Gold → Quality → Maintenance** sequentially. The schedule is intentionally **PAUSED** after deployment. Periodic polling can only detect changes that the Marketplace provider has published; it does **not** create genuine event-stream latency.

The Gold-backed dashboard (`dashboards/gold_explorer.lvdash.json`) queries only the seven Gold marts. Its counts are reference-record / annotation counts, not incidence or risk.

> **No `drugsafety360_quality` schema — BY DESIGN.** There is deliberately no `workspace.drugsafety360_quality` schema. Quality results live in `workspace.drugsafety360_ops.quality_check_log`, written by `src/04_quality_gate.py` alongside the ingestion log. Do not create a `drugsafety360_quality` schema; a missing one is not a gap.

## Contents

- `src/00_source_preflight.py`: read-only source presence/schema/count check.
- `src/00_workspace_readonly_audit.py`: read-only inventory of your workspace files for CareFlow360/Retail-AI cleanup review. **No moves/deletes.**
- `src/01_bronze_ingest.py`: change-aware snapshots into owned Unity Catalog Delta tables.
- `src/02_silver_standardize.py`: normalization, current snapshots and ADR quarantine.
- `src/03_gold_analytics.py`: seven bounded business/reference summaries.
- `src/04_quality_gate.py`: source/Gold consistency checks and append-only quality log.
- `src/05_maintenance.py`: OPTIMIZE + VACUUM RETAIN 168 HOURS (7 days) on all 14 Bronze/Silver/Gold tables; housekeeping only, no rows or schemas change.
- `databricks.yml` + `resources/job.yml`: Databricks Asset Bundle and paused serverless Job.
- `sql/read_only_source_validation.sql`: source SQL checks.
- `sql/post_deployment_validation.sql`: read-only Silver/Gold/quality reconciliation to run after first deployment.
- `sql/maintenance.sql`: the same OPTIMIZE/VACUUM statements as `src/05_maintenance.py`, for manual use.
- `dashboards/jsl_source_explorer.lvdash.json`: serialized *source-data* AI/BI dashboard exported from the connected Databricks draft (3 pages, 17 widgets; importing this file does not automatically publish or execute it).
- `dashboards/gold_explorer.lvdash.json`: Gold-backed AI/BI dashboard (1 page, 6 visual widgets + header; SQL queryLines datasets over the 7 Gold marts only; importing this file does not automatically publish or execute it).
- `tests/test_contract.py` + `tests/test_spark_pipeline.py` + `tests/test_dashboard_contract.py` + `.github/workflows/static-checks.yml`: source-format/bundle contract tests and **synthetic PySpark execution of notebook transformations**. Spark tests simulate owned-table writes in memory; they do not test Databricks Delta/Unity Catalog I/O.
- `docs/CELL_BY_CELL.md`: **cell-by-cell explanations** matching each notebook's explicit `# COMMAND ----------` boundaries.
- `docs/ARCHITECTURE.md`: detailed design and governance explanation.
- `docs/DEPLOYMENT_GUIDE.md`: deployment **directly from the Databricks Git-folder bundle editor** or from a separate authenticated CLI, verification and rollback.
- `docs/DATA_DICTIONARY.md`: source-to-target lineage.
- `docs/WORKSPACE_CLEANUP.md`: cautious audit plan for existing projects.
- `docs/CODE_REVIEW.md`: verified corrections and remaining runtime test limitations.
- `docs/TROUBLESHOOTING.md`: error cases and remediations.
- `PRESENTATION.md`: presentation-ready Markdown slides, narrative and demo agenda.

## Import into Databricks without mixing existing projects

1. In Databricks, create a **Git folder** under your user home named `DrugSafety360`; choose **GitHub** and repository URL: https://github.com/ChandraLKaikala/JohnSnowDatabricks . Select the repository default branch (`main`).
2. Open the Git folder and verify `src`, `docs`, `resources`, `sql`, and `databricks.yml` are visible. The Python files use Databricks notebook-source markers; open each under `src` as notebooks.
3. **Before any write**, run `src/00_source_preflight.py`. Review the provider's Marketplace terms, especially whether downstream copying into owned Delta tables is permitted.
4. **Preferred (no local CLI required):** open the Git folder in the Databricks **bundle editor** (it is recognized by root `databricks.yml`), choose the **Deployments** panel, select `dev`, click **Deploy** and confirm, then run the generated `drugsafety360_refresh` Job. The editor requires workspace-file support and serverless permissions; see `docs/DEPLOYMENT_GUIDE.md`.
5. **Alternative CLI:** `databricks bundle validate -t dev`, `databricks bundle deploy -t dev`, `databricks bundle run drugsafety360_refresh -t dev`.
6. Verify the actual tables exist and quality checks pass. Only then consider enabling the schedule. **Git-folder sync alone does not create tables, run notebooks, or deploy Jobs.**
7. Do not import this project into your CareFlow360 or Retail-AI directories. This is a **third independent project**.

A manual alternative is to run the notebook sequence from the Git folder (Bronze, Silver, Gold, Quality, Maintenance). Manual notebook execution is not the same as deploying the Asset Bundle Job.

## Boundaries, Free Edition and safety

- This project targets serverless notebooks/Jobs **where enabled** for the account and subject to Free Edition quota. It uses 5 dependent tasks and `max_concurrent_runs: 1`.
- The project **does not** touch `workspace.careflow360*` or `workspace.retail_*`; its writes are restricted to `workspace.drugsafety360_*`.
- Source `Remarks_by_Patient`, `Form_Sentence`, unstructured comments and judgment narratives are deliberately excluded; don't put these into public dashboards.
- A source change is detected by comparing SHA-256 hashes **and multiplicities** across snapshot versions. There is no stable source event ID, so full snapshot polling is used; do not claim exactly-once streaming.
- Quality checks verify structural properties, not medical safety, causation, model calibration, or regulatory fitness.
- All destructive workspace cleanup must be separately reviewed. A table called LEGACY or a file with an odd location is not evidence that deletion is safe.
- **Marketplace downstream-copy rights remain unconfirmed.** Do not claim otherwise; review the provider's Marketplace terms before copying, exporting, publishing, or redistributing output.

## Review and limitations

The repository's checks parse notebook Python, validate YAML and isolation contracts, and **run notebook transformations using local PySpark with synthetic source rows and an in-memory replacement for table writes**. This does not perform real Databricks Delta/Unity Catalog writes or Databricks Asset Bundle validation. **Workspace permissions, provider terms, runtime availability, Delta sink behavior, actual job scheduling and dashboard rendering still require validation in your workspace.** No one can truthfully promise zero execution errors without that environment test.

See [DEPLOYMENT_GUIDE](docs/DEPLOYMENT_GUIDE.md), [CELL_BY_CELL](docs/CELL_BY_CELL.md), [ARCHITECTURE](docs/ARCHITECTURE.md) and [PRESENTATION](PRESENTATION.md).


### Reliability corrections

The latest audit adds all-source preflight before any Bronze writes, a poll-level run ID with real active snapshot IDs, full Bronze/Silver/Gold count reconciliation, and failure-path PySpark tests. See [CODE_REVIEW](docs/CODE_REVIEW.md). It still cannot guarantee atomic cross-table commits or runtime compatibility in your Databricks workspace.


### Committed-snapshot protection

Silver reads the last completed three-source Bronze ingestion **manifest**, not an unlogged newer Bronze snapshot from an interrupted run. Each Silver table carries its source snapshot ID, and the quality gate checks these IDs and row counts. See [CODE_REVIEW](docs/CODE_REVIEW.md). This does **not** turn cross-table overwrites into a single atomic transaction.


## Full code and workspace audit (2026-11-04)

The earlier dashboard export used a broken dataset contract and unbound measure expressions. The reviewed source-dashboard JSON now uses SQL queryLines, a record_marker COUNT, and matching widget field bindings. The GitHub workflow tests these bindings. Refer to [FULL_PROJECT_AUDIT](docs/FULL_PROJECT_AUDIT.md) for verified findings and remaining risks.

**Important:** the connected workspace now (2026-11-05) holds the verified live deployment: 4 schemas, 16 Delta tables, a successful four-task serverless Job run, 24/24 quality checks passed, and a proven idempotent unchanged-source re-run (`changed=false` × 3 with snapshot IDs reused, no duplicate rows). Do not interpret any of these counts as adverse-event incidence, patient risk, or causality.

## GitHub Actions deployment

See the [Databricks deployment runbook](docs/DATABRICKS_CI_CD.md) for bundle adoption and automated deployment from `main`.
