# DrugSafety360 full repository audit — December 14, 2026

## Completion delta after PR134

The focused completion review starts from merged `main@4c3cdf370f99935de3cef03cdf9c5f1e0b39f782`; it does not repeat the historical full audit below. The ten previously confirmed corrections remain preserved. Shared requirement A45 adds an explicit quality-policy revision to each new Ops check result, with canonical-AST enforcement in CI. A45 is completion of a requested evidence contract, not an additional confirmed output defect. All 33 checks keep their existing failure gates; legacy log rows and named-column readers remain compatible.

The affected source and behavioral selection passes **25 distinct local cases**, including five actual local Spark cases. Independent source review and a separate 20-case contract rerun passed; the repeated cases are not added to the total. [Validation](VALIDATION_REPORT.md) records exact scope and environment. Final feature-branch and post-merge CI remain separate evidence stages. No native resource, provider processing, schema change, deployment or permission change occurred. The additive log column takes effect only through a separately approved deployment and provider-authorized run. Current native access remains administrator-blocked; JSD-026 still lacks a defined historical cardinality/consumer acceptance contract, and the six opaque JSD IDs still lack original descriptions.

## Decision and scope

**Repository corrections are ready for review; live deployment and provider processing are not accepted.** The register now contains eleven confirmed findings: the ten preserved corrections plus DS360-011, reproduced against feature commit `6837c961e23a1dfa5e5fc19f14dd8db8a97e0aa6`. DS360-011 corrects nonfinite numeric evidence accepted by two synthetic parsers and the direct report-verification boundary; its 115-case affected suite and independent 19-case rerun pass. All 47 D requirements, 42 separately namespaced JSD annex rows and two additional legacy IDs remain accounted for; these overlapping records are not defect counts. Six annex IDs lack original descriptions and the historical per-mart consumer cardinality contract remains partial. Prior full and focused test records below retain their exact source scope; final feature/main CI for this new correction is a separate gate. Current Databricks/native acceptance remains blocked. No provider records, live resources, schedules, permissions, data, checkpoints or dashboard pins were changed.

| Item | Evidence |
| --- | --- |
| Repository | `ChandraLKaikala/JohnSnowDatabricks` |
| Latest default branch fetched | `main` |
| Baseline commit | `68830aa68cc8557dd8c056cb66dc3c21d608c6e1` |
| Initial checkout | Clean; full Git clone, default remote branch verified |
| Original review branch | `audit/2026-12-14-drugsafety360` |
| Locally tested correction commit | `45ed97cb262ff532f1fae04e56187812838fb103` |
| Baseline coverage | 94/94 tracked files, 15,208/15,208 lines, 58/58 notebook cells; 100% source-review coverage |
| Notebook format | Eight Databricks Python source notebooks; 29 Markdown and 29 Python cells |
| Binary inspection | No tracked binary files, PDFs, Office presentations or image assets; presentation and diagrams are Markdown |
| Finding totals | P0: 0; P1: 3; P2: 7; P3: 1; eleven confirmed findings with repository corrections; DS360-011 is locally verified and pending final PR135 CI/merge; native status is separate |
| Continued guard review | Reproduction base `069d73730ce99802005e31239b00670a113594ab`; tested correction `0b5e03eda2ed2dcd8ad4fbeac8a6fcd7071b15f3`; same-tree correction `c7636e83bbbcece3b45e5a4bc03cfb3febc930b3` on `audit/2026-12-14-drugsafety-identity-guards` |
| Earlier owner-merge checkpoint | `ed8e0849da0c7c75935ce8616e65dd954e6f5484`, tree `18d349022656150fec2f6982dba1a9c871deccd2`; owner merged prior PR131 at 12:18:23 UTC. Push CI49284472601 was in progress at readback; deployment outcome was not yet observed. |
| Remote equivalent correction | `882154f1ac45ecbabfccdbcf70967d2a4d56a866`; exact Git tree `3a13a97790cb9b57121e080ddb3655c9f4faa151` matches local correction; API publication changes commit metadata, not content |
| Latest observed main / current branch | `a5714d8f3705a5320f4043178ed7fa7098d92c89`, tree `2246dc84968a561d8823bb70ccfd45c5bb05e52e`, after the external owner PR133 merge; `audit/2026-12-14-drugsafety-issue-reconciliation`. Current correction source: `3e49ea4087889f7de5baf267c6c365a1662e87f7`. |
| Evidence limits | Source review is not runtime coverage or a guarantee of no remaining defects |

The baseline file denominator comes from `git ls-tree -r --name-only` and `git ls-files`, including hidden files, workflows, lockfiles, every SQL statement, all three dashboard JSON definitions, and every test. Every baseline file was read completely in bounded chunks; truncated reads were repeated. [AUDIT_COVERAGE.csv](AUDIT_COVERAGE.csv) records file hashes, full line/cell review, changes and verification scope. Generated audit files and new regression helpers are identified separately so they do not inflate the baseline coverage denominator. Previous audit prose and historical run claims were treated as evidence to inspect, not as a passing test.

## What, why and how

DrugSafety360 demonstrates governed processing of pharmaceutical **reference records and annotations**. It does not estimate adverse-event incidence, prevalence, clinical risk or causality, and contains no clinical prediction model. SPC dates remain product-label dates. The provider hold prevents the scheduled processing branch from reading either the share or retained licensed copies.

| Component | What and why | Inputs → outputs / failure and recovery |
| --- | --- | --- |
| `marketplace_authorization.py` and authorization notebook | Require an independently reviewed, time-bounded provider grant and explicit operator choice | Grant, exact workspace and SCIM identity → Boolean/exception. Absent, malformed, expired, wrong-identity or unavailable identity evidence fails closed. The checked-in grant is `None`. |
| `00_source_preflight.py` | Verify exact allowlisted schema and nonempty inputs before copying | Three authorized provider tables → bounded existence checks; optional exact counts. Missing columns, unreadable/empty source or ambiguous names abort before writes. |
| `00_workspace_readonly_audit.py` | Inventory user-home workspace paths without guessing ownership | Current user's canonical home → at most 5,000 examined objects, incomplete flags. No moves/deletes; permissions and malformed/duplicate children are reported. |
| `01_bronze_ingest.py` | Preserve source payloads and duplicate multiplicity without inventing a stable event key | All-source preflight → three append-only snapshot tables and one complete poll-log transaction. Selected fields are sorted, explicit nulls serialized, SHA-256 hashed, UTC used. Unchanged multisets reuse snapshots. Orphan writes remain retained and ineligible. |
| `refresh_state.py` and Silver notebook | Resolve one committed poll, normalize types and support selective retry/rebuild | Poll manifest plus transformation digests → three current Silver tables and ADR quarantine; intent is logged before overwrite. Missing lineage or unfinished intent forces repair; tied/corrupt state fails closed. |
| Gold notebook and `gold_publication.py` | Stage all required analytics without replacing the published generation prematurely | Silver plan → seven typed immutable generation tables, retry transaction IDs and conditional publication control. Stale writers, duplicate pointers, corrupt plans and mismatched receipts fail. Legacy Gold is preserved. |
| Quality notebook | Independently reconcile exact payloads, provenance and all Gold business metrics | Committed Bronze, Silver and candidate generations → append-only Ops checks. Failure prevents activation; success atomically changes one release control table containing receipt and pointer. Latest snapshot freshness is now included. |
| Maintenance notebook and metadata SQL | Limit housekeeping to reviewed owned physical objects | Three Bronze, four Silver and seven Gold generation tables → metadata-based compaction; VACUUM additionally requires explicit consumer-retention approval. All metadata is checked before mutation and table identity rechecked. No retention execution was performed here. |
| Provider SQL and dashboard templates | Preserve analytical definitions without bypassing the hold | Original queries remain nonexecuting comments. Default executable SQL errors before any data-table resolution. Typed dashboard fields preserve widget contracts. Existing live dashboard state is outside this source change. |
| `synthetic/publication.py` | Exercise change intelligence locally without provider data or credentials | Built-in generated fixtures → SQLite immutable generations, manifests, observations and escaped HTML. Exact additions/removals, absent versus null, duplicates and before/after combinations are retained. |
| `synthetic/delta_publication.py` | Exercise the same publication concerns with native Delta SQL in isolated namespaces | Built-in scenarios only → two synthetic Delta tables. Conditional merge, receipts, lost-acknowledgement recovery, rollback and corruption detection require native acceptance. |
| Native acceptance, typed readback, pin/recovery/benchmark helpers | Reuse existing acceptance infrastructure and bounded diagnostics | The optional exact-source wrapper pins six files, freshly compiles three modules and retains request/result/runtime/six-table metadata around the unchanged nine-case harness. Readback/repin queries are bounded and parameterized; historical pins are unchanged. |
| CI and bundles | Validate source; separately authorize a saved-plan update to the bound job | Pinned first-party actions, secret scans, dependency scans, synthetic tests, guarded manual main-branch workflow. No job starts are implied by a deployment success. |

### Lineage and business grain

The exact source schema is `john_snow_labs_adverse_drug_and_product_reaction.drug_and_product_reaction`. The ADR allowlist feeds `adr_reference_snapshots` → accepted/quarantined ADR Silver → executive metrics, product reference summary, product/reaction association multiplicity, frequency mix and source-flag mix. Chemical annotations feed `chemical_annotations_snapshots` → `chemical_evidence_current` → annotation/verification/ambiguity summaries. Narrative classifications feed `narrative_labels_snapshots` → `narrative_labels_current` → relation-category/ambiguity summaries. Free patient remarks, raw evidence sentences, comments and judgment narratives are excluded from ingestion allowlists.

The current definitions comprise **18 project tables across four schemas**: three Bronze, four Silver, seven Gold generation tables, one publication manifest, and three Ops tables (`ingestion_log`, `quality_check_log`, `refresh_state`). Retained unversioned Gold marts are additional historical assets, not new current outputs. There are no project ML models, streaming checkpoints, Genie spaces, Apps, external services or continuously running streaming pipelines in this repository. The synthetic path uses its separate fixed namespace or a fresh acceptance namespace and does not substitute for provider acceptance.

Full snapshots preserve row multiplicities; no primary event key or source CDC feed is assumed. Source comparison checks field-contract fingerprints and retained payload hashes, with bounded salted aggregate integrity signals around staging. Those signals are not a provider transaction ID and cannot prove the share stayed immutable across separate reads. Silver mutable-current tables are intermediate; authorized consumers must pin a validated Gold release for cross-mart consistency. The full lineage, physical names, cell explanations and mart definitions remain in [ARCHITECTURE](docs/ARCHITECTURE.md), [DATA_DICTIONARY](docs/DATA_DICTIONARY.md), and [CELL_BY_CELL](docs/CELL_BY_CELL.md).

## Confirmed findings and corrections

All line references below identify the baseline commit unless explicitly labeled corrected. Repository for every finding: `ChandraLKaikala/JohnSnowDatabricks`.

### DS360-001 — Standalone SQL and dashboards bypassed the provider hold — P1

| Required field | Evidence |
| --- | --- |
| Exact locations | `sql/read_only_source_validation.sql:3–13`; `sql/post_deployment_validation.sql:11–149`; `sql/read_pinned_gold_release.sql:3–101`; `dashboards/jsl_source_explorer.json:7,16,25`; `dashboards/gold_explorer.lvdash.json:7,16,25,34,43,52,61`. No notebook cell applies. |
| Existing behavior | Executable provider and derived-data queries required only technical SQL access. The independent notebook grant was unset, but it was never consulted by these standalone entry points. |
| Evidence | Five new entry-point assertions failed on baseline. Inspection found direct restricted table relations and no executable denial. No restricted data was opened to reproduce this defect. |
| Root cause | Notebook/job authorization had been assumed to cover independently executed SQL and dashboard datasets. Comment-only cautions did not enforce the hold. |
| Technical impact | Opening a repository query or importing a template could run licensed-data queries outside the grant gate. |
| Business impact | Could process or expose restricted outputs without the required documented permission and operator approval; current live exposure is unverified. |
| Correction | Preserve original queries as fully commented templates. Default SQL uses `raise_error`; dashboard stubs keep typed field names and raise in `WHERE`, without any table relation or provider catalog default. Metadata-only inventory remains available. |
| Regression | `tests/test_authorization_entrypoints.py`: three SQL and two dashboard static checks plus saved-default execution of every dataset, including aggregate projection, with no provider/owned tables. Existing query-definition/field/widget checks and generated-view SQL tests remain. |
| Deployment implications | Repository correction only. Dashboards are excluded from bundle sync; no live query, publication, sharing, credentials or pinned release was modified. Any live remediation needs separate approval. |
| Rollback implications | Do not restore executable provider examples while the hold remains. Prefer a forward correction of the denial/field contract; preserve original queries and history. |
| Final status | Corrected locally; local guard/contract evidence passes in the final validation record. Native warehouse rendering and live access verification are BLOCKED. |

### DS360-002 — Gold executive freshness could be published without reconciliation — P1

| Required field | Evidence |
| --- | --- |
| Exact locations | `src/03_gold_analytics.py:54` emits `latest_snapshot_at`; `src/04_quality_gate.py:282–291` omitted it from recomputation. Quality physical cell 6 (code step 3); Gold physical cell 4 (code step 2). |
| Existing behavior | The quality gate compared row/distinct/flag metrics while silently excluding the source-freshness timestamp as well as the intentional `computed_at` exclusion. |
| Evidence | Generated candidate rows with `latest_snapshot_at=NULL` and with year-2000 timestamps both completed the baseline gate, which printed 33 passing checks. Both new regression cases failed with `DID NOT RAISE`. |
| Root cause | Executive aggregate reconciliation did not include all business fields produced by Gold. |
| Technical impact | A malformed candidate with false snapshot freshness could become the authoritative release despite a passing quality gate. |
| Business impact | Consumers could receive misleading source-freshness evidence while counts appeared trustworthy. |
| Correction | Add `max(snapshot_at)` under the existing `latest_snapshot_at` alias to the independent executive recomputation. No extra Spark action, output schema change or transformation-version change was required. |
| Regression | Two generated Spark cases assert the quality exception, one failed Ops check and an absent active head for malformed candidates. Existing passing-publication scenarios continue to exercise correct timestamps. |
| Deployment implications | Quality source changes only. Existing retained releases are not rewritten or revalidated automatically. An approved code deployment must preserve the bound job and the closed provider gate. |
| Rollback implications | Prefer correcting freshness evidence and restaging a new authorized generation. Never force-activate a failed candidate or overwrite historical generations to make the check pass. |
| Final status | Corrected locally; both new regressions pass. Native Databricks publication remains BLOCKED. |

### DS360-003 — Quickstart omitted existing deployment binding preflight — P2

| Required field | Evidence |
| --- | --- |
| Exact locations | `README.md:67–68`; `docs/DEPLOYMENT_GUIDE.md:40,53`. No notebook cell applies. |
| Existing behavior | A new clone was instructed to deploy directly through the editor or CLI without first verifying the adopted job/state. A separate CI/CD runbook contained the required adoption checks. |
| Evidence / root cause | The primary setup path and the detailed adoption runbook disagreed. A fresh identity or root has independent deployment state. This is a confirmed documentation omission, not evidence that a duplicate resource was actually created. |
| Technical impact | Following only the quickstart could deploy from unbound state and create another resource. |
| Business impact | Duplicate schedules or disconnected release ownership could undermine reliability and consume shared quota. |
| Correction | Make owner identity, workspace root, `dev` summary binding to `1006176148395277`, preserved schedule and reviewed saved plan explicit prerequisites before any approved apply. |
| Regression / verification | Manual complete documentation diff review; existing binding, plan, schedule and workflow contract tests remain unchanged and pass in the recorded validation. No artificial prose-matching test was added. |
| Deployment implications | No configuration or resource-ID changes. Authenticated plan and binding readback remain blocked here. |
| Rollback implications | Keep the preflight even when reverting an unrelated change; no data migration or workspace rollback is involved. |
| Final status | Corrected in the primary setup paths; live binding remains BLOCKED. |

### DS360-004 — Current documentation and presentation contradicted source — P3

| Required field | Evidence |
| --- | --- |
| Exact locations | `docs/CELL_BY_CELL.md:11,73,123,172`; `docs/DEPLOYMENT_GUIDE.md:54,105–106`; `docs/TROUBLESHOOTING.md:23,30`; `README.md:47`; `docs/ARCHITECTURE.md:18–47`; `PRESENTATION.md:35–47,128–135`; `dashboards/jsl_source_explorer.json:729` (baseline; line 736 in the independent review). No notebook cell applies; these are explanation files/dashboard text. |
| Existing behavior | Guide counted seven notebooks, described newest raw Bronze selection and Gold overwrite, implied unconditional VACUUM, excluded generation tables from maintenance, used stale test pins/counts, and suggested provider-backed demos during the hold. |
| Evidence / root cause | Direct comparison with Git inventory, committed-poll resolution, append-only Gold writer, actual maintenance allowlist/gates, and pinned CI dependencies showed stale descriptions after earlier changes. Historical reports also lacked a prominent current-scope notice. Independent review found the source-dashboard status still labelled historical catalog readability as undated VERIFIED. |
| Technical impact | Operators could misunderstand recovery, retention, physical object inventory and reproducible local setup. |
| Business impact | Inaccurate interviews/demos and unsafe expectations about provider access or publication. |
| Correction | Align current guides and Mermaid diagrams with eight notebooks/58 cells, immutable staging and atomic control, conditional maintenance, 18 current table definitions and actual dependency pins. Use a generated-data demo and label historical evidence explicitly, including the November 4, 2026 source-dashboard project observation that was not reverified here. |
| Regression / verification | Complete documentation diff and local-link/format checks; source/table/job contracts independently checked. Historical claims were retained as dated records, not promoted to fresh verification. [Independent review](docs/audit/2026-12-14/independent_review.json) reran 19 focused cases; final dashboard contracts and artifact checks cover the wording follow-up. |
| Deployment implications | Documentation only; no resource, schedule, table, pin or dependency change. |
| Rollback implications | Revert individual prose changes if necessary while retaining accurate provider and binding prerequisites. |
| Final status | Corrected; actual live object counts and visual rendering remain BLOCKED. |

### DS360-005 — Ambiguous runtime identity evidence could authorize processing — P1

| Required field | Evidence |
| --- | --- |
| Exact location | `src/marketplace_authorization.py:53–57` at follow-up base `069d73730ce99802005e31239b00670a113594ab`; corrected lines 53–69. No notebook cell applies. |
| Existing behavior | Header lookup selected the first workspace ID; ordinary JSON decoding selected the last duplicate principal ID. Neither rejected contradictory or repeated identity evidence. |
| Evidence | Four generated cases with duplicate `id` keys or duplicate `X-Databricks-Org-Id` headers authorized a fixture grant before correction. The unambiguous nested SCIM-shaped control passed. No HTTP request or provider read occurred. |
| Root cause | General-purpose first/last-value parsing was used at an authorization trust boundary. |
| Technical impact | With an otherwise valid grant and explicit operator choice, malformed server-identity evidence could be treated as a unique approved identity. |
| Business impact / severity | P1 because the identity decision protects licensed processing. This is a confirmed guard defect, not evidence of live exploitation; the checked-in grant is still `None` and live identity behavior remains unverified. |
| Correction | Require exactly one workspace-ID header and reject duplicate JSON object keys before identity comparison. Existing malformed-response exceptions still return `False` through the authorization gate. |
| Regression | Five cases in `test_runtime_identity_requires_unambiguous_body_and_workspace_headers`; the valid nested object remains accepted and all four ambiguous variants are denied. Existing grant/date/operation/operator and scheduled short-circuit cases also pass. |
| Deployment implications | Source change only. No endpoint, grant, operator default, task graph, schedule, permission or bundle binding changes. Native identity compatibility remains a separate approved check. |
| Rollback implications | Keep processing disabled while diagnosing an unexpected response. Correct the response or reviewed guard forward; do not restore first/last-value acceptance to bypass failed identity evidence. |
| Final status | Corrected at `0b5e03eda2ed2dcd8ad4fbeac8a6fcd7071b15f3`; targeted generated checks pass. Current independent/CI evidence is recorded separately; native acceptance is BLOCKED. |

### DS360-006 — Acceptance-module read failures omitted the structured failure report — P2

| Required field | Evidence |
| --- | --- |
| Exact location | `synthetic/native_acceptance.py:48–60` at follow-up base `069d73730ce99802005e31239b00670a113594ab`; corrected report initialization at 48–59 and first-case preflight at 83–88. No notebook cell applies. |
| Existing behavior | Source-file digests were read while constructing the report, outside the existing case failure handler. An unreadable or missing module raised a raw IO exception with no partial report. |
| Evidence | Generated `PermissionError` on the first module and `FileNotFoundError` on the second bypassed the documented `NativeAcceptanceFailure` handler. Both attempts made zero SQL calls. |
| Root cause | Evidence collection occurred before the reporting boundary existed. |
| Technical impact | Operators following the documented handler could not retain the selected revision/runtime reference, completed digests or structured failed-case status for that preflight failure. |
| Business impact / severity | P2 acceptance reproducibility and diagnosis defect. It did not enable writes, publish a generation or falsely pass a native run. |
| Correction | Initialize the report first and collect digests inside the existing initial case, before namespace construction or SQL. Retain each completed digest; wrap failure through the established report/cause path. Preserve all nine native case names. |
| Regression | Two cases in `test_native_acceptance_digest_read_failure_retains_report_before_sql` verify failed status, case/error type, timestamps, zero schemas/SQL calls, partial hashes, serializable safe evidence and the original chained cause. |
| Deployment implications | Manual synthetic harness only; excluded from bundle sync. No native resource execution, cleanup, provider access or protocol/schema change. |
| Rollback implications | Keep the failed report, fix file access or select the reviewed checkout in a fresh Python context, then rerun only after native execution approval. A preflight failure created no namespace to clean up. |
| Final status | Corrected at `0b5e03eda2ed2dcd8ad4fbeac8a6fcd7071b15f3`; targeted offline checks pass. Module source-file hashes do not automatically prove cached code, the supplied Git SHA or runtime package versions. Native acceptance is BLOCKED. |

## Issue-112 reconciliation — current source corrections

The reopened review starts from `a5714d8f3705a5320f4043178ed7fa7098d92c89`, not from an unverified old checkout.
[The row ledger](docs/audit/2026-12-14/issue-requirements.json) covers all **47**
DrugSafety rows (32 active and 15 historically moved) with source/test line
references, file digests, historical-claim qualifications and next actions.
D34 diagnostic and D50 filter source already exist; their old closed-PR labels
were not treated as missing functionality. Provider approval, native Delta,
simultaneous network concurrency, sharing, reader cutover, retention and cost
measurements retain explicit blockers. No requirement row is automatically
counted as a defect. Source correction commit: `3e49ea4087889f7de5baf267c6c365a1662e87f7`.

### DS360-007 — Release guard omitted declared serverless environment specifications — P2

| Required field | Evidence |
| --- | --- |
| Exact location | `.github/databricks_release_check.py`, corrected `check_job_entrypoints`/environment comparison at lines 240–289; associated `.github/test_databricks_release_check.py`. No notebook cell. |
| Existing implementation / root cause | Task `environment_key` was compared, but the referenced `environments[].spec` and unique declaration/reference integrity were omitted. |
| Evidence | The actual generated saved-plan and live-readback guard entrypoints accepted changed runtime/dependencies and missing/duplicate declarations. Parent-owned before/after receipts are embedded in the current evidence section. |
| Technical impact | Verification could certify an environment different from the reviewed target under the same key. Current Drug tasks have no explicit environment declaration, so observed native drift is not claimed. |
| Business impact | A future environment declaration could invalidate reproducibility or dependency assumptions without the intended release check. |
| Correction | Compare complete canonical environment declarations and validate unique keys and references for saved plans and readback; accept the existing implicit-environment path. |
| Regression | Three added named helper regressions; all 36 Drug release-helper cases pass. Generated valid controls still pass and changed/ambiguous payloads fail closed. |
| Deployment implications | Guard-only correction; no runtime, dependency, task, binding or schedule definition changed. No deployment was performed. |
| Rollback implications | Preserve the drift evidence and correct the actual target/plan; do not bypass the comparison or deploy an unreviewed spec. No data rollback is needed. |
| Final verification | Corrected and generated-helper verified; independent review/new-tree CI are recorded separately; native access remains blocked. |

### DS360-008 — Native request/result verification ignored execution scope — P2

| Required field | Evidence |
| --- | --- |
| Exact location | Baseline `synthetic/native_evidence.py:343–386,408–414`; corrected `verify_completed_report` and `verify_recorded_pair`; `tests/test_native_evidence.py`. No notebook cell. |
| Existing implementation / root cause | The CLI matched six identity/reference fields but omitted fixed resource scope, source-file agreement, provider exclusion, execution choice and the request's preexecution state. |
| Evidence | Five generated CLI probes returned `passed_evidence_structure_and_source_binding` for contradictory requests. Seventeen added negative regressions failed on the baseline. No native request was sent. |
| Technical impact | An inconsistent or already-executed request could be paired with a complete-looking result and receive an offline structure-verification success. |
| Business impact | Reviewers could rely on incomplete approval-scope provenance. This is an evidence-integrity defect, not a demonstrated runtime authorization bypass. |
| Correction | Require the fixed generated-only result scope and exact immutable request metadata. Require a reserved request with zero SQL/imports and no runtime, table or harness results. Canonical JSON comparison distinguishes booleans/numbers and missing fields. |
| Regression | The 17 new cases and all prior wrapper cases pass; a real wrapper-generated request/result pair is also verified using explicit runtime/harness doubles. The positive fixture now mirrors a preexecution request. |
| Deployment implications | Native tooling remains opt-in and excluded from scheduled bundle sync. Prepare a fresh manifest for the exact corrected revision before any separately approved native attempt. |
| Rollback implications | Preserve retained request/result evidence. Diagnose invalid pairs and use a fresh approved attempt; never edit old evidence to satisfy the verifier. |
| Final verification | Corrected; 59 wrapper cases and the final 184-case affected selection pass. Native execution and run-record corroboration remain blocked. |

### DS360-009 — Malformed typed changes could be reused as unchanged success — P2

| Required field | Evidence |
| --- | --- |
| Exact location | Baseline `synthetic/delta_publication.py:43–54,543–552`; corrected `_validate_typed_changes` and `manifest_payload`; `tests/test_native_recovery_age_guards.py`. No notebook cell. Related tracker row D60. |
| Existing implementation / root cause | Manifest reads validated generation identities, while unchanged reuse checked only that `change_details` was a list. Its elements/counts were not validated. |
| Evidence | Four generated SQL-callback probes accepted a string row, incomplete row, unknown kind or boolean count and emitted an unchanged-success receipt UPDATE. Ten negative regression cases fail on the baseline; a valid legacy/empty control passes. No native SQL ran in those probes. |
| Technical impact | Malformed synthetic display/change evidence could persist as an accepted active publication even when source generations were valid. |
| Business impact | Change panels could omit or misstate reference changes and an unchanged success could obscure damaged retained evidence. No current workspace corruption is asserted. |
| Correction | Validate every non-null typed-detail array during manifest parsing: existing kinds/fields, string/null values, revision-only observations and positive BIGINT counts. Reject malformed evidence before publication writes. |
| Regression | Ten malformed cases plus a positive case covering all generated scenarios and absent/null/empty legacy variants pass. Four original probes now reject after the first read; valid empty reuse still succeeds. Existing migration, rollback, change-summary and publication tests remain. |
| Deployment implications | No table/schema migration or scheduled provider change. A malformed historical synthetic manifest will now fail closed and require diagnosis. |
| Rollback implications | Preserve all history and active state. Do not rewrite records, fabricate missing changes or reset a pointer to bypass the guard. Any native repair remains separately approved. |
| Final verification | Corrected within the 184-case affected result; native Delta/retained-history acceptance remains blocked. |

### DS360-010 — Malformed schedule objects aborted the read-only status report — P2

| Required field | Evidence |
| --- | --- |
| Exact location | `.github/databricks_schedule_status.py:19–24,104–107`; regression `.github/test_databricks_schedule_status.py:146–154`. No notebook cell. Related shared legacy row `OPS-SCHEDULE-TYPES`. |
| Existing implementation | Cron/timezone member types were checked, but both schedule helpers called `.get()` before validating the enclosing object. |
| Evidence | Six generated null/scalar/list values raised `AttributeError` on the prior helper. The same values now produce an unknown-schedule result; no native metadata was accessed. |
| Root cause | Container-shape validation was missing outside the existing member validation. |
| Technical impact | A malformed or missing schedule could suppress the entire operational report, including independently observed run failures. |
| Business impact / severity | P2 reliability of operational evidence. No actual schedule failure or false live success is asserted. |
| Correction | `latest_daily_tick` returns no tick and `summarize` returns `SCHEDULE_NOT_EVALUATED` for non-dictionaries, retaining observed run history. |
| Regression | One new named method tests six malformed shapes; all 14 Drug schedule-helper cases pass. The independent reviewer exercised nine extra probes against byte-identical shared functions, including paused/valid controls and prior failure/manual-success history. |
| Deployment implications | Read-only local reporter change; no cron, timezone, job, task, deployment binding or workspace resource is modified. |
| Rollback implications | Preserve historical run evidence and diagnose the invalid metadata. A code rollback needs no data/state rollback and must not fabricate a schedule evaluation. |
| Final verification | Corrected, focused tests and equivalent-function independent review pass. New full-tree CI is pending; current native schedule readback remains blocked. |

### DS360-011 — Nonfinite numbers bypassed synthetic evidence validation — P2

| Required field | Evidence |
| --- | --- |
| Exact reproduction revision and locations | Feature `6837c961e23a1dfa5e5fc19f14dd8db8a97e0aa6`: `synthetic/native_evidence.py` functions `read_json`, `verify_completed_report`, `verify_recorded_pair`; `synthetic/delta_publication.py::strict_object`. No notebook cell applies. |
| Existing behavior / root cause | `parse_constant` rejected literal NaN/Infinity but never saw valid JSON exponent tokens `1e999` and `-1e999`, which overflow Python floats. Direct dictionary verification inspected selected fields without checking finite JSON throughout the retained evidence. |
| Reproduction | Thirteen generated negative cases failed before the correction: two CLI results were accepted despite nested overflow, nine direct verifier cases accepted nested positive/negative infinity or NaN, and two malformed retained manifests reached an attempted receipt INSERT. Six large finite-value controls passed. Root independently reproduced both parser and direct-call paths. |
| Impact | Offline acceptance could report structurally valid source-bound evidence containing nonfinite metadata, and retained-manifest checks could proceed toward a write before rejecting it. No native execution, provider exposure or current live-data corruption is inferred. |
| Correction | Add finite `parse_float` hooks to both existing parsers. Reuse the existing `allow_nan=False` canonical serializer at public report and request verification boundaries. Preserve duplicate-key rejection, literal-NaN denial and finite `±1e308`. |
| Regression / status | All 115 cases in the three affected test files pass; 19 new cases include 13 negative reproductions and six finite controls. Independent diff review and a separate 19-case rerun pass. Final exact-head CI/merge remain separate gates. |
| Deployment / rollback | Generated-only opt-in tools, with no resource or schema change. Preserve malformed receipts for diagnosis instead of stripping fields or overwriting history. Both native manifest source digests change; prepare a fresh exact-source manifest after the final commit. Native acceptance and any recovery mutation remain separately authorized. |

## Compatibility, security, performance and boundaries

Current official [Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) describe serverless-only quota-limited operation, five concurrent job tasks per account, one pipeline of each supported type, one 2X-Small warehouse, and up to three Apps with time limits. This project defines one sequential seven-task job, no new warehouse, pipeline or App. The configured maximum is one active job run. The inactive `free` target is paused and defaults to a catalog rejected by the provider notebooks. These source properties do not prove spare quota or correct deployed bindings.

The Free Edition documentation lists SCIM/SSO administration as unsupported. The authorization gate uses the current-user workspace SCIM `Me` identity endpoint. Account provisioning and current-user metadata are different operations; support for the latter is not established by a historical closed-gate run, which can return before identity lookup. Require an authorized identity-only native test and an official supported identity route before enabling a real grant. Keep identity verification strict; do not weaken or bypass the gate.

The SQL denial uses the documented [`raise_error` function](https://docs.databricks.com/aws/en/sql/language-manual/functions/raise_error). Local Spark verifies generated transformation and query behavior; native Databricks serverless/Unity Catalog/Delta semantics remain a separate gate. Dashboard publisher credentials can change which identity supplies data access; [official sharing guidance](https://docs.databricks.com/aws/en/dashboards/share/share) is relevant to the still-blocked live review. No live credentials or sharing settings were changed.

Full reachable-history Gitleaks and resolved-dependency checks are recorded in the validation evidence. A transient localhost TLS test key detected during a working-directory scan was generated inside `TemporaryDirectory` by `.github/test_databricks_cli_installer.py:55–63`, never tracked, and removed by test cleanup. No secret value was printed. Zero scanner findings is limited to scanned revisions and advisory data; it is not a guarantee about inaccessible workspace secrets or unreachable Git objects.

Performance review found intentionally bounded driver collections, selective downstream rebuilds, no prohibited caching/classic Spark APIs, no continuously running compute and metadata-gated compaction. Full snapshot polling and exact quality comparisons still perform repeated scans. No native plans, execution timings or quota data were available to justify speculative join, partition or maintenance changes. The added freshness aggregate shares the existing aggregate action. Historical timing records are not current measurements.

## Suspicions, optional improvements and blockers

| Classification | Item and resolution |
| --- | --- |
| BLOCKED | Current job ID, midnight schedule, task graph, deployed file digests, bindings, privileges, dashboard state and resource use: Databricks connector disabled by administrator; CLI cannot configure default credentials. Restore approved read-only access and gather metadata before deployment approval. |
| BLOCKED | Native publication/concurrency/time-travel acceptance: reuse `synthetic/native_acceptance.py` in a fresh authorized synthetic namespace; record exact commit, module digests, actual runtime, Delta versions and failure report. Local mocks and Delta-RS do not satisfy this. |
| BLOCKED | Provider processing, reader access, copying/retention and live dashboards: no reviewed grant configured. Do not access provider records to test authorization. |
| BLOCKED | Full GitHub protection/environment details: branch reported protected, but protection-detail API returned 403. No policy change was attempted. |
| KNOWN LIMIT | Manual competing writers and provider cross-source consistency are not protected by a global lock or upstream transaction. Existing job concurrency and pinned release control do not establish those guarantees. |
| OPTIONAL | Saved-plan guard permits additional nonprotected resources by design and tests this behavior. No current manifest creates such resources; exact future resource admission is optional hardening, not a confirmed defect in this release. |
| OPTIONAL | Measured native query/state/storage tuning and stronger provider snapshot semantics require authorized runtime evidence. No new services, models or frameworks were introduced. |

See [FINAL_ACCEPTANCE_REPORT.md](FINAL_ACCEPTANCE_REPORT.md) for the requirement matrix, [DEPLOYMENT_SAFETY_CHECKLIST.md](DEPLOYMENT_SAFETY_CHECKLIST.md) for prerequisites, and [ROLLBACK_PLAN.md](ROLLBACK_PLAN.md) for non-destructive recovery. Independent review evidence is recorded separately from this primary review; completion never implies clinical validity or zero defects.

## Remaining-work verification — December 14, 2026

Owner-account merge PR130 produced main `7ebc23e2d78f710a692347b6fe6723cc3c7affac`, byte-identical to the independently reviewed tree. All four original corrections remain FIXED AND VERIFIED in repository/generated-test scope; the earlier merged-main CI49260744607 passed and skipped deployment. The earlier acceptance checkpoint `069d73730ce99802005e31239b00670a113594ab` changed evidence/instructions only. The later continuation adds DS360-005/006 above; older CI does not certify that new source. Native and live-permission acceptance remain BLOCKED. See [VALIDATION_REPORT.md](VALIDATION_REPORT.md) for exact counts and the authorization discrepancy.

## Exact-source native evidence completion — December 14, 2026

The additive wrapper in `synthetic/native_evidence.py`, source/test commit
`5d22370daf35b70d6bfeb524093fc8b1c7abe70a`, closes the requested evidence-automation
work without changing the existing nine native cases, provider grant, resources
or scheduled workload. It pins a clean Git checkout and six source files,
verifies SHA-256 and Git blob identities, rejects cached target imports,
collects runtime and six-table Delta metadata, and retains separate immutable
request/result files with partial failure evidence. Default preflight is
SQL-free. This is requested acceptance tooling, not an additional baseline
finding; at that earlier checkpoint the register contained six corrected findings.

Local generated validation passed 114 cases and 37 unittest subtests, including
42 new cases. Exact-checkout manifest preparation and a default preflight also
passed with zero SQL calls. Positive completion tests use explicit runtime and
harness doubles; they do not execute native Delta cases. Full new-head CI and
independent review are recorded separately when available. Native execution,
current workspace identity, actual resource permissions and run-record
corroboration remain blocked. Use the concrete [native evidence runbook](docs/SYNTHETIC_PUBLICATION.md)
and retain a trusted manifest digest; the wrapper/interpreter and supplied
runtime reference still require external trust.

### Reviewed source and owner-merge provenance

The owner account merged prior [PR132](https://github.com/ChandraLKaikala/JohnSnowDatabricks/pull/132)
at 12:55:36 UTC into `cce8e184de1934620e40b8c2f63e5f19e4a9bfc0`. Audit agents did not merge.
The new review branch is `audit/2026-12-14-drugsafety-native-evidence`. The wrapper was locally tested at
`5d22370daf35b70d6bfeb524093fc8b1c7abe70a`; its content-identical local source commit on the new main is
`4ef0ef27a245f47ecc6c78dff66018603281ca55` and canonical GitHub source commit is `3d85b3c73cab5781473e35f98fc635b02b2c2987`.
All three source trees equal `f508b3b4260f7c4d2b823efcbbb82ebe7967fa7c`. Original branches and commits remain
preserved; only source commit metadata/parentage differs. Final review-branch
CI is a separate pending gate at this artifact checkpoint.

The previous guard head `8c963432e7cde95083544711b443bf95769a9c00`
passed [CI49285756571](https://github.com/ChandraLKaikala/JohnSnowDatabricks/actions/runs/49285756571)
with 377 cases; deployment was skipped. Its synthetic PR merge checkout tree
matched that reviewed head exactly. That historical result does not certify
the newly added wrapper. A separate root reviewer read both new files and
reran all 42 new cases successfully; the digest-bound independent receipt is
embedded in [the existing evidence file](docs/audit/2026-12-14/evidence.json).
No native Databricks execution is implied by either result.

## Additional historical-ID reconciliation

The existing row ledger now separates 42 `JSD-*` annex rows from the 47 D requirements and two older-ledger IDs (`GH-JOHN-107`, `CI-JSON-EXPONENT`). These schemes overlap and do not add findings. The six undefined pending IDs are JSD-008/009/017/032/033/036; their original requirements or reproductions are needed. JSD-012 retains conservative full downstream repair after a content-quality failure. JSD-026 remains partial: executive zero/missing/ambiguous checks and seven-mart preactivation quality exist, but a universal retained historical consumer cardinality contract does not. No current corruption is inferred. Current GitHub setting/branch observations for JSD-041/042 are dated separately and do not certify Databricks state.
