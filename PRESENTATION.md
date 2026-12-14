# DrugSafety360 — Presentation Deck (Markdown)

*Use each numbered section as one slide. Suggested talk length: 12–15 minutes plus live demo. Do not claim that source labels are observed adverse-event incidence.*

---

## Slide 1 — Title
**DrugSafety360: A Governed Medication-Safety Reference Lakehouse on Databricks Free Edition**

Source: John Snow Labs Adverse Drug & Product Reaction Marketplace listing  
Stack: Unity Catalog, Delta Lake, PySpark, Databricks Asset Bundles, serverless Jobs, AI/BI  
Presenter note: "This is a portfolio engineering demonstration of reference-data processing, not a live safety surveillance system."

---

## Slide 2 — Problem and project goal
- Drug labeling, chemical/disease evidence, and annotated relationships are split across source tables.
- Analysts need a reproducible, auditable way to explore terminology and reference associations.
- Goal: build governable Bronze/Silver/Gold tables, data checks, and operational refresh visibility.
- Non-goal: measuring clinical incidence, causal risk, or making treatment recommendations.
Presenter note: Explain why governance and terminology matter even when no real-time feed exists.

---

## Slide 3 — Source evidence
- Exact catalog: `john_snow_labs_adverse_drug_and_product_reaction`.
- Schema: `drug_and_product_reaction`.
- 64,482 product/reaction reference rows, 2,020 drug relationship annotation rows, 5,713 chemical/disease annotation rows (observed Nov 4, 2026).
- Product reference subset covers 917 medicinal products and 575 active substances.
- Source data are historical/reference; no source CDC feed has been verified.
Presenter note: These are historical counts, not current verification. Show generated fixtures while the provider grant is absent.

---

## Slide 4 — Architecture
```mermaid
flowchart TD
    Grant["Reviewed provider grant and operator approval"] --> Bronze["Bronze: immutable source snapshots"]
    Bronze --> Poll["Complete poll manifest"]
    Poll --> Silver["Silver: normalize and quarantine"]
    Silver --> Gold["Gold: stage seven immutable generations"]
    Gold --> Quality["Quality gate and evidence"]
    Quality -->|pass| Release["Atomic release receipt and active pointer"]
    Quality -->|fail| Prior["Keep previous published release"]
    Release --> Reader["Authorized reader pins one release"]
```

Presenter note: The job has seven tasks: authorization, condition, then five sequential processing tasks. Maintenance follows the quality gate. Provider processing is disabled while the grant is absent.

---

## Slide 5 — Why snapshot polling instead of streaming?
- Marketplace listing does not supply a verified live event stream or stable event key.
- Hash + multiplicity comparison detects the changed **source snapshot**.
- Unchanged source → no redundant Bronze version.
- Controlled batch cadence fits Free Edition better than false "real-time" claims.
Presenter note: Explain that low latency requires live upstream publishing, not just Spark Streaming APIs.

---

## Slide 6 — Bronze engineering
- Three source-specific tables with selected fields only.
- Append-only snapshot metadata: source table, capture timestamp, snapshot ID, SHA-256 record hash.
- Change detection on grouped record hashes detects multiplicity changes.
- Empty or incompatible source fails fast.
Presenter note: Source share remains read-only; all writes isolated to `workspace.drugsafety360_*`.

---

## Slide 7 — Silver and data quality
- Standardized product, ingredient, MedDRA, causality and frequency fields.
- Invalid missing product/reaction rows go to quarantine.
- Chemical relation *annotation* stored separately from *verification*.
- Source patient free text excluded from owned datasets.
Presenter note: Show accepted + quarantined reconciliation.

---

## Slide 8 — Gold analytics
Seven marts:
1. Executive source statistics
2. Product and active-substance summary
3. Product/reaction association map
4. Frequency category distribution
5. Warning and source flags
6. Chemical/disease evidence and verification
7. Narrative classification summary
Presenter note: Every count is a reference/annotation count, not patient cases or probabilities.

---

## Slide 9 — Orchestration and observability
- The daily job checks Marketplace authorization before Bronze → Silver → Gold → Quality → Maintenance.
- Max concurrent runs 1; tasks sequential.
- Poll log records changed/unchanged source and row count.
- Quality gate writes timestamped checks and fails the job on required regressions.
- The adopted job runs at midnight America/Chicago. A closed authorization gate skips the processing tasks. The experimental target stays inactive.
Presenter note: Show `resources/job.yml`, then the Job after deployment.

---

## Slide 10 — Governance, safety and privacy
- Unity Catalog source access and separate owned schemas.
- No `Remarks_by_Patient` nor raw evidence sentences copied into downstream tables.
- Marketplace redistribution/copy permissions must be checked.
- Clinical conclusions require stronger evidence and cannot be inferred from this dataset.
Presenter note: Distinguish project pipeline quality from medical/regulatory validation.

---

## Slide 11 — Free Edition trade-offs
- Use serverless tasks where enabled and respect account quota.
- Schedule infrequent source polls; static source doesn't justify minute-by-minute processing.
- Don't provision unnecessary endpoints or concurrent Jobs.
- Validate bundle configuration and required privileges in the actual target workspace.
Presenter note: "Free Edition-compatible design" is not a guarantee all features are available for every account.

---

## Slide 12 — Verification and status

The December 14 audit independently checked repository source and generated local tests. Native Databricks execution and current live state remain blocked by unavailable authorized workspace access.

- Historical November 4 evidence reported the source catalog, schemas and counts; it is not a fresh provider inspection.
- Repository stores notebooks, documentation, tests, and the Job definition.
- CI checks source contracts and runs PySpark on synthetic data.
- The December 9 manual run passed all five deployed tasks. The Gold Explorer is a Workspace draft.
Presenter note: Mark the manual run as verified and check the Runs page separately for a scheduled result. [Current deployment evidence](README.md#verified-deployment)

---

## Slide 13 — Live demo plan
1. Show the source files, eight notebooks and 58 physical cells.
2. Show the unset provider grant and the seven-task authorization branch.
3. Generate `baseline` in a fresh local SQLite database using the synthetic runbook.
4. Publish `label-change`; inspect the manifest, exact additions/removals and seven marts.
5. Repeat the same input and demonstrate unchanged generation reuse.
6. Show generated partial-failure and retry tests, then explain their native-runtime limits.
7. Explain the disabled provider dashboard templates and unchanged historical/pinned releases.
8. Use the existing native acceptance runner only in an authorized isolated synthetic namespace.

Provider-backed preflight, copying, queries, and any dashboard publication require their own applicable grant and explicit operator approval.

---

## Slide 14 — Future enhancements
- Provider-documented CDC/live feed (if made available under a suitable license).
- Delta Change Data Feed on owned Delta tables where supported.
- Data freshness SLO relative to provider publish timestamps, if exposed.
- Stronger clinical terminology checks using licensed mappings.
- Approved restricted-access analyst dashboards and external validation.
- Historical evidence reports a December 10 deployment and five-task manual run. These records do not establish runtime acceptance of this audit revision or permission to resume provider processing.

---

## Slide 15 — Final takeaway
**DrugSafety360 is an explainable, source-accurate, privacy-conscious lakehouse architecture for pharmaceutical labeling and annotation reference data.**

The technical achievement is reproducible engineering and governance—not predicting patient risk from label-row counts.

**References:** repo README, ARCHITECTURE, DATA_DICTIONARY, CELL_BY_CELL, DEPLOYMENT_GUIDE, and the installed source's Marketplace terms.
