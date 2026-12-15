# DrugSafety360 deployment safety checklist — December 14, 2026

**No deployment is authorized by this audit result.** The branch contains reviewable source changes. All configuration identifiers below are source/historical evidence; actual binding, deployed content, live schedules and permissions require approved read-only access.

## Preserve the existing deployment

| Asset or setting | Required value / current evidence |
| --- | --- |
| Repository / reviewed baseline | `ChandraLKaikala/JohnSnowDatabricks`, `main@68830aa68cc8557dd8c056cb66dc3c21d608c6e1` |
| Bundle / active target | `drugsafety360_jsl` / adopted `dev` |
| Bound resource key / job ID | `jobs.drugsafety360_refresh` / `1006176148395277`; pinned in `.github/databricks_release_check.py`, documented by dated GitHub/workspace evidence |
| Schedule | `0 0 0 * * ?`, `America/Chicago`, `UNPAUSED` — local midnight; UTC occurrence changes with daylight saving |
| Graph | Seven tasks: authorization, condition, Bronze, Silver, Gold, Quality, Maintenance |
| Execution bounds | `max_concurrent_runs=1`, queue enabled, job timeout 8,100 seconds; configured retry path 7,380 seconds plus 720-second allowance |
| Provider state | `PROVIDER_GRANT=None`; operator parameter `marketplace_use_authorized=false`; expected authorization-only run with five provider tasks skipped |
| Alternate `free` | Remains inactive/paused, isolated bundle root; catalog default `drugsafety360_experiment_disabled` is rejected by provider notebooks |
| Workspace identity | Historical host `https://dbc-11dcf304-ed66.cloud.databricks.com`; deployment must use the existing owner identity and state, not a new clone's unbound state |
| Root path | `/Workspace/Users/${workspace.current_user.userName}/.bundle/${bundle.name}/${bundle.target}`; Git checkout is separate |
| Owned schemas | `workspace.drugsafety360_bronze`, `_silver`, `_gold`, `_ops`; no separate quality schema |
| Gold Explorer draft | Historical ID `01f1f3e1d8ee14bbb157e3c80cb0634b`; keep unpublished and preserve existing legacy data/generations |
| Synthetic draft | Historical ID `01f1f45f3f491192bf56fb72e4a69fc8`; checked-in release `7603b299d05040db916ce9ada1c76e5e` remains unchanged |
| Bundle scope | Dashboards and `synthetic/**` are excluded from file sync; no dashboard, pipeline, warehouse or App resource is managed by this bundle |
| Streaming | No checkpoint-owned stream in this repository; no checkpoint change requested or performed |

## Required gates before an approved release

- [ ] Restore authorized workspace access. The plugin directory reports administrator disablement and CLI validation cannot configure default credentials. An advertised dashboard-list call returned one CareFlow metadata summary despite that directory state; further live reads are paused for administrator clarification. No provider data was queried. Do not use another project's credentials or bypass the block.
- [ ] Record exact reviewed Git SHA and deployed notebook/module SHA-256 digests. Check the correction diff and the required CI result for that SHA.
- [ ] Use existing owner identity; read `bundle summary -t dev` and verify the existing bound job ID and root. If unbound, stop; establish ownership and follow the adoption runbook only with separate binding approval.
- [ ] Obtain an authenticated saved plan for `dev`. Confirm in-place update, no creation/replacement/deletion of existing protected assets, exact seven-task graph, resource IDs, schedule, parameters and single-writer settings. No active alternate target.
- [ ] Keep the grant unset and operator false. Merging/deploying a quality fix does not authorize provider use.
- [ ] Preserve all historical Bronze snapshots, Gold generations/receipts, legacy dashboard tables and synthetic pins. No migration, retention reduction, table deletion or checkpoint reset is needed by these changes.
- [ ] Run the existing native acceptance matrix only in a fresh authorized synthetic namespace and fresh Python context from the reviewed checkout. Capture exact source SHA, module source-file hashes, actual runtime reference/version, Delta versions and each case result. File hashes alone do not attest to cached Python code. It leaves generated evidence for inspection.
- [ ] Review live dashboard data access and publisher/viewer/warehouse permissions without opening restricted rows. Any query enablement, credential/sharing change or publication needs separate approval. Keep Gold Explorer unpublished.
- [ ] Coordinate release and workload timing with CareFlow360 and Retail AI against the shared Free Edition quota. Repository concurrency groups do not serialize work across repositories.
- [ ] Obtain explicit approval for the concrete saved plan, then apply through the existing guarded workflow. Read back IDs, source revisions, schedule and authorization-only behavior; a CI success alone is insufficient.

## Identity compatibility prerequisite

The Free Edition documentation lists SCIM/SSO administration as unsupported. The authorization gate uses the current-user workspace SCIM `Me` identity endpoint. Account provisioning and current-user metadata are different operations; support for the latter is not established by a historical closed-gate run, which can return before identity lookup. Require an authorized identity-only native test and an official supported identity route before enabling a real grant. Keep identity verification strict; do not weaken or bypass the gate.

## Migration and access implications

The original DS360-002 quality correction added a comparison without changing stored columns or transformation fingerprints. The later A45 completion adds only an optional `quality_rule_revision` string to newly appended Ops quality results through the existing `mergeSchema` path. It requires a separately approved deployment and provider-authorized execution before taking effect; this review performs no live schema change. Historical rows remain unmodified, and existing named-column readers accept either schema. Standalone SQL and provider dashboard templates are disabled source artifacts; restoring executable queries is a separate future reviewed change. Metadata-only inventory remains usable. No new package, service, paid compute, model or infrastructure was introduced.

Offline CLI 1.30.0 JSON-schema validation of composed `dev` and `free` targets passed. Authenticated `bundle validate -t dev -o json` exited 1 for missing credentials; no deployment plan or live binding readback was obtained. See [VALIDATION_REPORT.md](VALIDATION_REPORT.md) and [ROLLBACK_PLAN.md](ROLLBACK_PLAN.md).

## Concrete native acceptance scope awaiting authorization

Reuse `synthetic/native_acceptance.py::run_native_acceptance`; do not rebuild it. The current source creates three fresh `workspace.drugsafety360_synthetic_acceptance_<uuid>` schemas, each with `source_generations` and `publication_state`, and exercises nine named cases. It reads generated fixtures only, intentionally damages two disposable candidates, retains all evidence and performs no cleanup, production write or dashboard publication. This scope needs explicit resource-creation/execution approval and an authorized runtime before it is run.

Before execution, record the selected full Git SHA and verify the three harness/module digests against that checkout. Record actual Python, Spark and Databricks runtime versions, actual job/notebook reference and the resulting Delta version evidence. The stale-writer fixture controls commit interleaving; it is not a simultaneous load test. Existing provider authorization remains closed throughout. The earlier main run49260744607 passed and skipped deployment; no authenticated saved deployment plan is available.

## Continued guard correction prerequisites

Source revision `0b5e03eda2ed2dcd8ad4fbeac8a6fcd7071b15f3` rejects duplicate runtime identity headers/JSON keys and retains native module-read failure reports before SQL. It does not configure a grant, change any resource or make the current-user endpoint natively verified. The harness retains its nine cases and three synthetic namespaces; if digest collection fails first, its failed report has zero schemas and only completed hashes. Obtain fresh CI for the corrected source and independent review evidence before any separately approved native run or deployment. Before any merge, confirm main-push deployment is disabled or separately approval-gated; a prior skipped deployment is not proof of the next push's behavior.

At the prior PR131 checkpoint, the review branch was `audit/2026-12-14-drugsafety-identity-guards` from main `ed8e0849da0c7c75935ce8616e65dd954e6f5484`. Its source commit `c7636e83bbbcece3b45e5a4bc03cfb3febc930b3` is content-identical to the targeted-tested correction. Main-push CI49284472601 was still running at readback, so no deployment outcome is asserted for it. Verify current workflow variables and protected environment gates before any further merge; retained older skipped jobs do not authorize deployment.

## Exact-source wrapper execution prerequisite

DS360-011 changes the wrapper and Delta-publisher parsing boundaries. Previously prepared manifests remain historical and must not be reused for the corrected source. The finite-number correction creates no schema or resource and does not authorize native execution. Preserve rejected evidence and prepare the exact final-commit manifest before the SQL-free preflight.

Use the additive `synthetic/native_evidence.py` wrapper around the unchanged
nine-case harness as documented in [the native evidence runbook](docs/SYNTHETIC_PUBLICATION.md).
Prepare its manifest from the exact clean approved published checkout and keep
the digest independently. Default preflight does not issue SQL. Native opt-in
requires a fresh Python context, actual run/notebook reference, explicit approval
reference, and a fresh evidence subdirectory under an approved existing folder.
The scope remains three generated schemas/six Delta tables; table details and
history must also be readable. No provider access or live job modification is
needed. The wrapper grants no permissions and cannot bypass administrator
disablement. Preserve request/result evidence and separately corroborate the
runtime reference. All earlier schedule/binding/merge/deployment gates remain.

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

## Current issue-reconciliation release boundary

The new source review starts from `a5714d8f3705a5320f4043178ed7fa7098d92c89` on `audit/2026-12-14-drugsafety-issue-reconciliation`, correction `3e49ea4087889f7de5baf267c6c365a1662e87f7`.
DS360-007 checks a complete declared job environment, including unique keys and
references, in plans/readback; current Drug job settings declare no such
environment. DS360-008/009 affect opt-in synthetic evidence/publication only.
No job, task, runtime/dependency specification, resource binding, schema, grant,
clock schedule or dashboard pin is changed. Full new-tree CI, independent review
and a fresh native source manifest remain separate gates. Verify that main-push
deployment is disabled or independently approval-gated **before** merging;
otherwise obtain separate approval for the exact bound deployment plan first.
The administrator-disabled Databricks connection is not bypassed.

The additional schedule-reporter correction only handles malformed read-only metadata. It cannot establish current schedule success or change a schedule. JSD-026 still requires a specified historical-consumer/cardinality migration contract before any new persisted metadata or reader cutover; six undefined annex IDs need original descriptions. Neither requirement reconciliation nor a current GitHub setting supplies native authorization.
