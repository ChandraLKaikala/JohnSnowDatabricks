# Marketplace usage and retention

The installed John Snow Labs **Adverse Drug And Product Reaction** Marketplace listing says use is free for personal and research purposes and points commercial users to the Data Library subscription. The provider's product page presents a Standard EULA for research, private study, and personal use. It restricts automated access and storage, and limits copying and derivative works to the granted scope. The listing's linked commercial EULA requires an active paid license and separately restricts automated use, copying, and retention. The listing's statement about underlying data-source licenses does not establish this account's permission to automate the shared product, retain Delta copies and changes, or publish outputs. The review found no grant covering that complete workflow. [Marketplace listing](https://marketplace.databricks.com/details/d5c4e7d2-59e5-4b05-87bc-fee2038a0f66) · [Product page and Standard EULA](https://www.johnsnowlabs.com/marketplace/drug-and-product-reaction-data-package) · [Commercial EULA, sections 4 and 8](https://www.johnsnowlabs.com/healthcare-data-library-eula/)

The existing job retains its daily midnight America/Chicago schedule in a paused state. Both bundle targets default `marketplace_use_authorized` to `false` and preflight and the data notebooks check it before reading or writing data. Existing workspace tables and the unpublished dashboard draft were preserved. Use the synthetic Spark tests for development during the hold. Hold manual SQL and dashboard queries involving the provider data or its derivatives.

Before processing again, document the applicable accepted terms or written provider permission for automated access, downstream tables and aggregates, change history, retention during and after the license term, access by operators and dashboard viewers, and any published outputs. Set `marketplace_use_authorized=true` only for the confirmed scope. Resume the schedule through the bundle after the requirements and retention rules are encoded. Resolve how to handle existing derived artifacts with the workspace owner and provider. The notebook's seven-day Delta VACUUM window governs obsolete files only. It does not age out active Bronze snapshot rows or establish a license-compliant retention period.

Versioned tables, dashboard publication, retained change comparisons, and live source benchmarks are on hold. A metadata-only release manifest can track version IDs and validation results, but an atomic cutover also needs a supported way for every dashboard query to access those versions within the permitted retention window. Do not persist another provider snapshot or publish another dashboard while rights remain outstanding.

## Required authorization evidence

Record the installed listing ID, the version/date of the accepted terms or written provider grant, the covered workspace/account and permitted users, and the scope for each operation before changing the production job or dashboard.

| Operation | Evidence needed before proceeding |
| --- | --- |
| Scheduled source polling | Permission for the job identity to use the installed datasets through automated Databricks reads. |
| Downstream Delta data | Permission to store row-level Bronze/Silver data, derived Gold aggregates, staged candidates and previous validated generations. |
| Data and history retention | A permitted retention period or handling rule for active rows, abandoned candidates, historical snapshots, Delta history, backups and derived artifacts, including after access expires or ends. |
| Dashboard use and distribution | Which derived fields may be shown, which operators or viewers may access them, and whether publication, exporting, redistribution or embedded credentials is allowed. |

Without a documented grant for these operations, keep the production schedule paused, keep new provider copies and dashboard publication disabled, and preserve existing artifacts for a separately authorized disposition decision. A Unity Catalog or dashboard permission proves technical access only. Use [the generated-data publication check](SYNTHETIC_PUBLICATION.md) for isolated testing while the hold remains active.

## Historical performance baseline

The Jobs API reported these task execution seconds for three successful December 9, 2026 manual runs of the old five-task version.

| Run | Bronze | Silver | Gold | Quality | Maintenance |
| --- | ---: | ---: | ---: | ---: | ---: |
| 72150245555678 | 57 | 20 | 26 | 33 | 102 |
| 501339926570528 | 43 | 20 | 25 | 31 | 115 |
| 785134983891756 | 55 | 19 | 21 | 28 | 102 |

The median maintenance task took 102 seconds. For six daily runs out of seven, the new weekly window skips all table-level maintenance SQL. On Monday, Delta file metadata determines which tables are eligible for compaction. Synthetic tests verify the command decisions. Actual post-change Databricks timings require an authorized run, so the table above is a baseline only. [Databricks job runs](https://dbc-11dcf304-ed66.cloud.databricks.com/jobs/1006176148395277)
