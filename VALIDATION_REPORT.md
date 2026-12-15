# DrugSafety360 validation report — December 14, 2026

## DS360-011 finite-evidence follow-up

Reproduction base: PR135 feature `6837c961e23a1dfa5e5fc19f14dd8db8a97e0aa6`. The existing completion branch is retained. The `completion_finite_json` section of [evidence.json](docs/audit/2026-12-14/evidence.json) records source/test hashes, exact commands, XML hashes and test identities. No successful full workflow was repeated for diagnosis.

| Executed selection | Outcome |
| --- | --- |
| New CLI/direct-verifier/retained-manifest and finite-value selection, before correction | **13 expected failures, 6 passed**, 77 deselected; 1.35 seconds. Both exponent signs and direct positive/negative infinity/NaN were incorrectly accepted; finite controls passed. |
| `tests/test_native_evidence.py`, `tests/test_native_recovery_age_guards.py`, `tests/test_native_activation_audit_contracts.py`, after correction | **115 passed**, zero failed/errors/skipped; 6.69 seconds. Includes all 19 new cases, duplicate-key and literal-NaN safeguards, and existing evidence/recovery guards. |
| Independent root baseline probes, source review and new-case rerun | Both overflow signs reproduced independently; diff accepted; **19 passed**, 77 deselected, zero failed/skipped. These repeats are not added to the distinct total. |

The local Python 3.12.16 / pytest 9.0.3 environment was reused. These are generated Python/CLI fixtures with no native SQL or provider reads. Existing `±1e308` controls remain valid; no unrelated metric/cardinality policy was introduced. Both `synthetic/native_evidence.py` and `synthetic/delta_publication.py` changed, so previously prepared manifests cannot certify this head. Prepare a new exact-source manifest and SQL-free preflight after the final feature commit, then verify full exact-head CI and post-merge main independently. Native execution remains blocked by administrator access and separate execution approval.

## Completion delta — A45 quality-policy evidence

Reviewed base: merged `main@4c3cdf370f99935de3cef03cdf9c5f1e0b39f782`. The completion branch is `completion/2026-12-14-drugsafety-quality-provenance`. Local tests exercised the working-tree source and test hashes recorded in the `completion_quality_rule_revision` section of [evidence.json](docs/audit/2026-12-14/evidence.json); a final commit is established by the subsequent feature-branch CI, not invented from these precommit checks. The source change adds only a policy-revision constant and one appended log field.

| Executed selection | Result | Scope |
| --- | --- | --- |
| `python -m pytest tests/test_contract.py -k quality_rule_revision -q`, before implementation | 2 expected failures, 18 deselected | Establishes the missing requested quality-policy identity; no new output-defect count. |
| `python -m pytest tests/test_contract.py -q`, after implementation | 20 passed, zero failed/skipped | Includes canonical-AST revision equality, semantic-gate mutation detection, comment/self-value stability and preserved source/bundle/privacy contracts. |
| Five selected cases in `test_spark_pipeline.py` and `test_post_deployment_validation.py` | 5 passed, zero failed/errors/skipped; 101.334 seconds | Actual generated-data Spark transformations: 33 failed-attempt checks retained across a successful 33-check retry, historical NULL policy identity, healthy checks, both existing executive-timestamp regressions and pinned reader compatibility with either schema. |
| Independent root review and `tests/test_contract.py` rerun | 20 passed, zero failed/skipped | Separate source/test/documentation review; repeats are not added to the distinct total. |

The affected result is **25 distinct passing local cases**, with three new test identities and no subtests. Python 3.12.16, pytest 9.0.3, PyYAML 6.0.3, PySpark 3.5.8 and OpenJDK 21.0.13.1 ran on Linux; CI uses its configured Python 3.11/Java 17 environment separately. `SPARK_LOCAL_IP=127.0.0.1` was set. The Spark harness executes real expressions and saved SQL over generated fixtures, while replacing catalog writes/publication effects in memory. It does not establish native Delta schema evolution, provider authorization, Databricks runtime compatibility or live deployment.

The A45-only checkpoint left all six native-wrapper source files unchanged. DS360-011 subsequently changes two of those files as recorded above. The earlier fresh manifest/preflight at the merged base verified six SHA-256/Git blob identities and issued zero SQL calls; it cannot substitute for a manifest pinned to the final approved commit. Regenerate that manifest after the final merge. All nine native acceptance cases remain unexecuted for this completion. Required feature-branch CI, post-merge CI and any approved native/deployment evidence are separate gates; no successful older run is relabelled as a new revision's acceptance.

## Result and environment

**The latest native-evidence completion passes 114 affected cases and 37 unittest subtests; native execution remains blocked.** The earlier guard correction passed 65 targeted cases; its exact published-tree CI is preserved separately. The historical audit result below comprised 370 distinct passing cases and 179 passing subtests after the documented two-case environment rerun. That original full `tests` invocation exited **1** with 294 passed and two setup errors; the exact two cases then passed after creating the missing temporary-directory parent. This is not presented as a single uninterrupted green suite or as execution of the later guard correction. Native Databricks acceptance, authenticated bundle validation, deployed-source reconciliation and live permissions remain **BLOCKED**.

Originally tested correction: `45ed97cb262ff532f1fae04e56187812838fb103`. Remote equivalent: `882154f1ac45ecbabfccdbcf70967d2a4d56a866`. Both have Git tree `3a13a97790cb9b57121e080ddb3655c9f4faa151`; different commit metadata did not change tested source. Baseline: `68830aa68cc8557dd8c056cb66dc3c21d608c6e1`. The later documentation checkpoint `069d73730ce99802005e31239b00670a113594ab` preceded source correction `0b5e03eda2ed2dcd8ad4fbeac8a6fcd7071b15f3`; the new tests and boundaries are recorded in the final section below.

| Environment | Observed value |
| --- | --- |
| OS | Linux 6.18.64 x86_64, glibc 2.41 |
| Local Python | 3.12.16 |
| Main test interpreter | `/workspace/scratch/643f3d67d927/audit-venv/bin/python` |
| Test packages | pytest 9.0.3, PyYAML 6.0.3, PySpark 3.5.8 |
| Local JVM | OpenJDK 21.0.13.1; this differs from Java 17 in repository CI |
| CI configuration | Python 3.11, Java 17; new-branch CI results must be checked separately |
| Spark network | `SPARK_LOCAL_IP=127.0.0.1`; generated local sessions only |
| Storage | In-memory table-write/publication adapter for pipeline tests; local SQLite and separate local Delta-RS fixture storage |
| Native credentials/runtime | None available; Databricks connector disabled by administrator |
| CLI | Checksum-verified Databricks 1.30.0; composed schema validation only, authenticated validation blocked |

Exact commands, timestamps, result counts, test identities and source/module/log hashes are retained in [evidence.json](docs/audit/2026-12-14/evidence.json). Original detailed local stdout/JUnit files remain in `.git/audit-evidence` for this checkout; the committed summary preserves the reproducible commands and sanitized failure evidence without duplicating generated logs in every report.

## Commands and outcomes

All commands ran from `/workspace/scratch/643f3d67d927/JohnSnowDatabricks`. Below, `PY` means the exact main interpreter above; the evidence JSON expands it. `OUT` means `.git/audit-evidence`. The main tests include actual Spark SQL execution and cannot accurately be called a purely non-Spark suite.

| ID | Exact operation (with declared path abbreviations) | Exit | Primary cases / subtests | Interpretation |
| --- | --- | ---: | --- | --- |
| V01 | `PY -m pytest tests --ignore=tests/test_spark_pipeline.py -q --junitxml=OUT/baseline_non_spark.xml` | 1 | 201 passed, 7 failed, 7 setup errors; 37 passing subtests | Runner hostname resolved to an unavailable address; Spark raised `java.net.BindException: Cannot assign requested address`. No repository defect inferred. |
| V02 | Same command with `SPARK_LOCAL_IP=127.0.0.1`, output `baseline_non_spark_loopback.xml` | 0 | 215 passed; 37 passing subtests; 84.56 s | All selected baseline tests pass with a valid local interface. |
| V03 | `PY -m pytest .github --ignore=.github/test_delta_release_acceptance.py -q --junitxml=OUT/baseline_github.xml` | 0 | 70 passed; 142 passing subtests; 7.92 s | Workflow/plan/identity/schedule/retry/checksum/evidence contracts. These files are unchanged in the correction. |
| V04 | `SPARK_LOCAL_IP=127.0.0.1 PY -m pytest tests/test_authorization_entrypoints.py tests/test_spark_pipeline.py::test_quality_rejects_wrong_executive_snapshot_freshness -q --basetemp=.git/audit-tmp/reproduction --junitxml=OUT/new_regressions_before.xml` | 1 | 7 expected failures; 79.66 s | Baseline reproduces five unguarded entry points and two falsely accepted snapshot timestamps. Generated data only. |
| V05 | `SPARK_LOCAL_IP=127.0.0.1 PY -m pytest tests/test_authorization_entrypoints.py tests/test_dashboard_contract.py tests/test_post_deployment_validation.py tests/test_spark_pipeline.py::test_quality_rejects_wrong_executive_snapshot_freshness -q --basetemp=.git/audit-tmp/regression --junitxml=OUT/new_regressions_after.xml` | 1 | 17 passed, 1 failed; 80.87 s | Corrected behavior passed. One old contract read only `queryLines[0]`; fixed to inspect all lines while retaining its original source/privacy assertions. |
| V06 | `SPARK_LOCAL_IP=127.0.0.1 PY -m pytest tests -q --basetemp=.git/audit-tmp/full --junitxml=OUT/full_corrected.xml` | 1 | 294 passed, 2 setup errors; 37 passing subtests; 488.70 s | Initial temporary parent did not exist. All other 294 cases passed, including the full pipeline, source denial, freshness and retained-query regressions. |
| V07 | `PY -m pytest tests/test_native_activation_audit_contracts.py::test_pin_rejects_duplicate_json_and_symlink tests/test_native_activation_audit_contracts.py::test_pin_detects_concurrent_file_change -q --basetemp=.git/audit-tmp/temp-diagnosis` | 1 | 2 setup errors; 0.11 s | Isolated diagnosis confirmed missing `.git/audit-tmp` parent, not a code failure. |
| V08 | `mkdir -p .git/audit-tmp`; repeat V07 with `--junitxml=OUT/temp_fixture_retry.xml` | 0 | 2 passed; 0.09 s | Exact affected cases pass; no source/test suppression or behavior change. |
| V09 | `/workspace/scratch/643f3d67d927/delta-audit-venv/bin/python .github/test_delta_release_acceptance.py` | 0 | 4 passed; 0.506 s | Root agent executed actual local Delta-RS clean install/additive migration/incompatible writer/restore/partial-publication fixtures. Not project-native acceptance. |

Across the original V01–V09 executions there were 829 primary test-case invocations: 803 passed, 15 failed and 11 setup errors, plus 253 passing subtests. These historical totals include expected baseline reproductions, runner failures and reruns. The **distinct final** result is 296 main + 70 unchanged CI-helper + 4 Delta-RS = **370 passing cases**, with 37 + 142 = **179 passing subtests**. No native test is counted in that total. JUnit suite `tests` includes subtests while `<testcase>` entries identify primary cases; the two totals are deliberately separated.

## What the tests establish

Generated Spark executes notebook transformations in intended order and exercises all-source failures, duplicate multiplicity, unchanged and changed snapshots, selected schema drift, quarantine, late uncommitted snapshots, exact poll/run handoff, partial Bronze recovery, selective refresh and corrupt refresh plans. Quality tests independently cover normalized payloads, hashes, lineage, wrong groups/counts and all seven Gold marts. Added freshness tests verify both failed audit evidence and a head that does not activate.

Publication tests cover local SQLite and mocked native control flows: missing/duplicate/corrupt generations, stale writers, retained readers, lost acknowledgements, exact receipt identity, rollback and age-preview guards. Native SQL/Delta transaction and time-travel behavior remains unverified. Generated-view SQL tests preserve the original pinned-reader and orphan queries after removing their comment wrapper and replacing all owned fully qualified names with isolated temporary views. Executable default dashboard queries are tested both directly and under `COUNT(*)`, so a projected aggregate cannot silently remove the denial while resolving licensed data.

## Static, security and platform evidence

- All tracked Python files are parsed/compiled without execution; JSON is parsed strictly, YAML parsed and shell scripts checked with `bash -n`. Local Markdown targets are checked after all artifacts exist. Counts and results are recorded in the evidence JSON.
- Existing compatibility contracts inspect prohibited classic Spark/caching/streaming/retention patterns and bounds around driver reads. No separate lint configuration exists; formatting preferences were not used to rewrite working code.
- Root's checksum-verified Gitleaks 8.30.1 reachable-history scan returned zero findings. Its concurrent working-directory scan found one generated localhost TLS fixture key; `.github/test_databricks_cli_installer.py:55–63` created it in `TemporaryDirectory`, and cleanup left zero PEM files. It was never tracked or treated as a leaked credential. Final tracked-tree scan is recorded in evidence.
- pip-audit 2.10.1 scanned the 45 resolved main-test packages and six hash-locked Delta packages with zero known vulnerabilities and no skipped packages. That result is limited to those versions and available advisories; it does not inspect managed Databricks runtime packages.
- CLI 1.30.0's unmodified bundle JSON schema accepted the composed base/include/target configurations for `dev` and `free`. Root's authenticated `databricks bundle validate -t dev -o json` exited 1 with `default auth: cannot configure default credentials`. No binding/plan/deployment result is claimed.
- Historical GitHub runs [49036456259](https://github.com/ChandraLKaikala/JohnSnowDatabricks/actions/runs/49036456259) and [49037187930](https://github.com/ChandraLKaikala/JohnSnowDatabricks/actions/runs/49037187930) are baseline-commit evidence. Their success does not establish native workload execution or acceptance of the correction branch. Root records the new review branch/PR separately.

## Blocked or not tested

Native Databricks runtime/Delta versions, real source schema/counts, live checkpoints (none defined here), deployed notebook revisions, effective UC grants, dashboard access/sharing/rendering, existing job binding/schedule, actual usage, and provider snapshot consistency cannot be verified with available credentials. Do not open provider data to test denial. The existing generated-only native acceptance runner must retain exact commit/module/runtime/Delta/failure evidence in fresh authorized namespaces; it was not executed here.

Free Edition's SCIM administration restriction does not prove that the documented [current-user identity endpoint](https://docs.databricks.com/api/scim/v1/me) is unavailable. A closed grant short-circuits before identity lookup, so a historical successful gate is not evidence that the current-user route works. Perform an authorized read-only identity-only check before enabling a real grant, retaining fail-closed identity matching. No speculative identity API migration was made.

Independent review and the initial PR CI are recorded below. This audit neither hides intermediate failures nor treats green local tests as proof of clinical or production readiness.

## Independent review and initial PR CI

A separate Retail reviewer inspected the corrected implementation, retained SQL/query definitions, surrounding tests and protected configuration at local report commit `64121a6a8be0cf064a33ae0e4887a10dfeacb55f`. The reviewer found no introduced executable defect and identified one undated historical dashboard label. That wording is now corrected under DS360-004; no dataset query or publication state changed. The [independent receipt](docs/audit/2026-12-14/independent_review.json) preserves the reviewed file hashes, complete command, 19 test identities and result hashes. The focused run exited 0: **19 passed, zero failures/errors/skips**, in 82.590 seconds. These cases are repeats within the 370-case inventory, not additional distinct coverage.

GitHub [run 49255582520](https://github.com/ChandraLKaikala/JohnSnowDatabricks/actions/runs/49255582520) succeeded for remote report commit `9a87e4336191213d3a82f66a0b0959449640fabb` on [PR 130](https://github.com/ChandraLKaikala/JohnSnowDatabricks/pull/130). Its content-equivalent local commit is `64121a6a8be0cf064a33ae0e4887a10dfeacb55f`. This is CI evidence for that exact head, with deployment gated off. The later report/label head `9c69bd8693de63865d7dad2623f7ecd70b112235` subsequently passed run 49258611573. Native Databricks execution remains BLOCKED.

The wording follow-up ran `PY -m pytest tests/test_dashboard_contract.py -q --junitxml=OUT/final_dashboard_contracts.xml`: exit 0, **6 passed in 0.02 seconds**. Artifact checks passed for all 55 Python, 6 JSON, 3 YAML and 3 shell files, with local Markdown targets resolved. Exact counts and result hashes are in the evidence JSON. Including the independent 19-case run and this six-case rerun gives **854 recorded primary invocations: 828 passed, 15 failed and 11 setup errors**; the distinct final inventory remains 370 passing cases, with 179 additional passing subtests.

## Remaining-work verification — December 14, 2026

The owner account merged PR #130 at 10:03:05 UTC into `7ebc23e2d78f710a692347b6fe6723cc3c7affac`. Its tree `ae93572f97e2e3a30ad2f2577c0f5cefef9dbe9d` is byte-identical to the independently reviewed original audit tree. At the earlier documentation checkpoint, no later executable change was found. The audit agents did not perform that merge.

Current-main [GitHub run 49260744607](https://github.com/ChandraLKaikala/JohnSnowDatabricks/actions/runs/49260744607) passed: 221 source/generated cases plus 75 local Spark cases, 70 helper cases and four Delta-RS cases. Deployment job 151559948291 was explicitly skipped. These are CI/local-runtime results, not native Databricks acceptance. The earlier documentation follow-up preserved source, the seven-task graph, provider grant, resource IDs, schedules, publication protocol and pinned generations. The subsequent source changes are recorded separately below.

The earlier documentation/evidence checkpoint `069d73730ce99802005e31239b00670a113594ab` uses `audit/2026-12-14-drugsafety-acceptance`. Its published equivalent `2b463e3152a5f0717cc0f42454a1d9543a02e5ac` passed GitHub run 49264713382; the synthetic PR merge checkout had the identical tree. That evidence predates the two new guard corrections below. Previously corrected findings DS360-001 through DS360-004 remain **FIXED AND VERIFIED within repository/generated-test scope**. Native publication, current identity, live grants and bound deployment acceptance remain **BLOCKED**.

The native harness was not executed because it creates isolated workspace schemas/tables and requires an authorized runtime plus separate execution approval. Its nine-case scope and exact module digests are retained in `docs/audit/2026-12-14/evidence.json`. No native runtime or Delta table version is fabricated. Existing package/advisory results concern unchanged dependency manifests; they do not substitute for testing changed source.

## Continued guard verification — December 14, 2026

Base: `069d73730ce99802005e31239b00670a113594ab`. Tested source: `0b5e03eda2ed2dcd8ad4fbeac8a6fcd7071b15f3`, tree `738d58815474d46ccff3dd9e1430d7c89e500f42`. This focused pass reproduced DS360-005/006 without any network, provider access or Spark/Databricks execution. It changed two implementation files and two existing test files, adding seven cases in two named functions. The existing nine native acceptance cases, job graph, source contracts, grant defaults and dependencies are unchanged.

All commands ran from this repository with `PY=/workspace/scratch/643f3d67d927/audit-venv/bin/python` and `E=/workspace/scratch/643f3d67d927/audit_evidence`. The existing Python 3.12.16/pytest 9.0.3 environment was reused. The committed evidence JSON expands these paths and retains source/test hashes, failure classifications and JUnit digests.

| Exact command using the declared abbreviations | Exit | Result / scope |
| --- | ---: | --- |
| `PY -m pytest -q tests/test_provider_and_pin_safety.py tests/test_synthetic_change_detail.py -k 'unambiguous_body or digest_read_failure' --junitxml=E/drug-continue-regressions-before.xml` | 1 | 6 failed, 1 passed, 40 deselected; 0.18 s. Four ambiguous identities incorrectly authorized and two module IO errors escaped without a report. The valid-response control passed. |
| `PY -m pytest -q tests/test_provider_and_pin_safety.py tests/test_synthetic_change_detail.py --junitxml=E/drug-continue-regressions-after.xml` | 0 | 47 passed; 0.73 s. Generated HTTP doubles, SQLite fixtures and mocked SQL only; no live request or native acceptance. |
| `PY -m pytest -q tests/test_contract.py --junitxml=E/drug-continue-protected-contracts.xml` | 0 | 18 passed; 0.23 s. Existing resource, schedule, default grant and task-graph contracts preserved. |

The final primary targeted set has **65 distinct passing cases**, zero failures/errors/skips. Including the intentional before-fix reproduction, the primary continuation recorded **72 executions: 66 passed and 6 failed**, with zero errors/skips. These are separate from the historical full-suite totals and are not a fresh full-suite result. No assertion was removed or weakened. A fresh complete GitHub run must bind the published correction before its CI acceptance is claimed; the consolidated record holds that later result.

An independent root reviewer inspected all four changed source/test scopes at `0b5e03eda2ed2dcd8ad4fbeac8a6fcd7071b15f3` and repeated the seven new cases with the same `-k` selection, exit 0: seven passed, 40 deselected, no failures or skips. Its complete receipt and exact four file hashes are embedded in the existing evidence JSON. These repeats add no distinct cases. Including that independent run gives **79 continuation executions: 73 passed and 6 intentional before-fix failures**, zero errors/skips. No native request, provider read, Spark workload or workspace resource was used in either review.

Module-read failures now retain the supplied commit/runtime reference, failed case/error type, timestamps and any completed file hashes, with zero schemas and zero SQL calls. The original cause remains chained; arbitrary exception messages are omitted from report JSON. Invalid input commit/runtime parameters still raise `ValueError` before work. The source-file digests neither prove cached Python bytecode identity nor discover the Git checkout or runtime packages: the native guide requires a fresh context and explicit comparison to the chosen revision. No further confirmed module/readback defect was established by this focused pass; actual Delta readbacks remain untested and blocked.

### Owner merge and unchanged-source branch transfer

The owner account merged the earlier [PR131](https://github.com/ChandraLKaikala/JohnSnowDatabricks/pull/131) at 12:18:23 UTC into `ed8e0849da0c7c75935ce8616e65dd954e6f5484`. `git rev-parse origin/main origin/main^{tree}` returned that commit and tree `18d349022656150fec2f6982dba1a9c871deccd2`, identical to the prior tested documentation checkpoint. The existing correction and report commits were cherry-picked, without rebasing or rewriting history, onto `audit/2026-12-14-drugsafety-identity-guards`. New source commit `c7636e83bbbcece3b45e5a4bc03cfb3febc930b3` has the same tree `738d58815474d46ccff3dd9e1430d7c89e500f42` as locally tested `0b5e03eda2ed2dcd8ad4fbeac8a6fcd7071b15f3`; report checkpoint `8de3f54d26c45a19a2c558f1933d9260337c5966` has the same tree as `700fc28545b4477e12111d34f61132c0f4d7f698`. All four source/test hashes and independent review evidence remain applicable.

[Main-push run49284472601](https://github.com/ChandraLKaikala/JohnSnowDatabricks/actions/runs/49284472601) was in progress at readback, and deployment outcome was not yet observed. That run concerns the owner-merged earlier checkpoint, not these new guard changes. Fresh review-branch CI remains pending. The audit agents did not perform the merge, a deployment or a workspace action.

## Native-evidence wrapper local acceptance

Source/test commit `5d22370daf35b70d6bfeb524093fc8b1c7abe70a`, tree
`f508b3b4260f7c4d2b823efcbbb82ebe7967fa7c`, adds only the wrapper and its tests.
The same Python 3.12.16/pytest 9.0.3 environment was reused. No Spark driver,
Databricks call, provider query, workspace resource, dependency installation or
native nine-case run was used. The affected final result is **114 passed,
37 passing unittest subtests, zero failures/errors/skips** in 3.69 seconds.
There are 42 new parametrized cases in the wrapper test file.

```bash
/workspace/scratch/643f3d67d927/audit-venv/bin/python -m pytest -q \
  tests/test_native_evidence.py tests/test_synthetic_change_detail.py \
  tests/test_provider_and_pin_safety.py tests/test_contract.py \
  tests/test_serverless_compatibility.py \
  --basetemp=/workspace/scratch/643f3d67d927/audit_evidence/drug-native-evidence-reviewed-fixtures \
  --junitxml=/workspace/scratch/643f3d67d927/audit_evidence/drug-native-evidence-reviewed.xml
```

Earlier developmental runs passed 29 cases, then 111 cases plus 37 subtests
before the three independent-review/request-retention additions. They are
separate executions, not extra distinct coverage or final-source certification.
The final new files pass Python 3.11 grammar parsing and Git whitespace checks.
The evidence JSON retains exact commands, hashes and all run counts.

The tests construct actual temporary Git commits; verify disk/SHA-256/Git blob
identity; reject source/manifest drift, symlinks, cached modules and wrong
package origins; demonstrate stale `.pyc` bypass; retain earlier imports after
a later compile failure; and deny SQL if request persistence fails. They also
exercise original-harness permission failure, safe missing-Delta evidence,
result-write failure, metadata mismatch, source changes after execution and
strict offline request/result verification. Positive wrapper completion uses
explicit harness/runtime doubles and is not native proof.

The real clean source checkout also ran `python -m synthetic.native_evidence
prepare` with its exact source SHA and then `run_reviewed_acceptance(None, ... )`
with the printed digest. Both exited 0; preflight recorded zero SQL calls and
`native_execution_requested=false`. The six-file manifest digest is
`8b3abd554c712ef10b56a7cce260836b58ee5ee825b1cbf06eddd72144efe9fd`.
This local source pin must be regenerated for an approved published SHA if its
commit metadata differs. The wrapper and interpreter remain trusted bootstrap;
the actual notebook/job reference needs independent authorized corroboration.

No new baseline finding is assigned for this requested acceptance automation.
Native permissions/runtime remain blocked, and a new full CI result must bind
the published artifact tree separately from previous passing runs.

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

## Current issue-reconciliation validation

Base: `a5714d8f3705a5320f4043178ed7fa7098d92c89` (published tree `2246dc84968a561d8823bb70ccfd45c5bb05e52e`).
Source correction: `3e49ea4087889f7de5baf267c6c365a1662e87f7`; branch `audit/2026-12-14-drugsafety-issue-reconciliation`.
The existing Python 3.12.16 / pytest 9.0.3 / PySpark 3.5.8 environment was reused.
No packages or workflow runtime versions changed. Commands, case IDs, source
hashes, XML/log digests and before/after callback evidence are retained in the
`issue_reconciliation` section of [evidence.json](docs/audit/2026-12-14/evidence.json).
The path abbreviations below are `PY=/workspace/scratch/643f3d67d927/audit-venv/bin/python`
and `E=/workspace/scratch/643f3d67d927/audit_evidence`; all pytest commands ran
from the Drug repository and redirect both streams to the named `.log` file.

| Selection / command | Exit | Outcome |
| --- | ---: | --- |
| `PY -m pytest -q tests/test_native_evidence.py -k 'mismatched_or_executed_request or fixed_generated_scope' --basetemp=E/issue-drug-before-fixtures --junitxml=E/issue-drug-before.xml` | 1 | 17 expected baseline failures; DS360-008 reproduced. |
| `PY -m pytest -q tests/test_native_evidence.py --basetemp=E/issue-drug-after-fixtures --junitxml=E/issue-drug-after.xml` | 0 | 59 passed, zero failed/skipped. |
| `PY -m pytest -q tests/test_native_recovery_age_guards.py -k 'typed_change' --basetemp=E/issue-drug-typed-before-fixtures --junitxml=E/issue-drug-typed-before.xml` | 1 | 10 expected baseline failures and one valid-control pass; DS360-009 reproduced. |
| `PY -m pytest -q tests/test_native_recovery_age_guards.py tests/test_synthetic_publication.py tests/test_synthetic_rollback_evidence.py tests/test_native_activation_audit_contracts.py tests/test_synthetic_change_detail.py tests/test_native_evidence.py --basetemp=E/issue-drug-targeted-fixtures --junitxml=E/issue-drug-targeted.xml` | 1 | 183 passed; one existing Spark rollback case failed before test logic with `java.net.BindException`. |
| `SPARK_LOCAL_IP=127.0.0.1 PY -m pytest -q tests/test_synthetic_rollback_evidence.py::test_rollback_rejects_damaged_receipt_and_manifest_before_attempt --basetemp=E/issue-drug-spark-rerun-fixtures --junitxml=E/issue-drug-spark-rerun.xml` | 0 | The exact affected case passed without any source/assertion change for that environment failure. |
| `PYTHONPATH=.github PY -m unittest discover -s .github -p test_databricks_release_check.py -v` | 0 | Parent-owned release helper: 36 passed, zero failed/skipped. |
| `PYTHONPATH=.github PY -m unittest discover -s .github -p test_databricks_schedule_status.py -v` | 0 | Parent-owned schedule helper: 14 passed, zero failed/skipped; six generated malformed-object probes also pass. |

The **distinct final affected result is 184 +36 +14 =234 passing cases**. The earlier
59-case wrapper execution overlaps the 184 and is not added again. These are
focused validations, not a fresh full repository suite. The old exact-tree CI
419-case result remains historical; the new full CI must match the final
published source tree. Source wrapper completion still uses explicit metadata/
harness doubles. Local Spark executes the rollback evidence SELECT over
generated views; it does not execute native Delta publication.

The preliminary D60 probe had a fixture-selection `IndexError` and the ledger
builder rejected stale symbol names before generating its output; both were
corrected and preserved as tooling notes, not product-test defects. Source
changes did not alter the provider gate/default, nine native case names,
bundle/job files, Gold publication protocol, refresh fingerprints or pins.
New exact-source native preparation follows the frozen published revision;
Databricks execution remains administrator-blocked and separately approved.

### Earlier issue source checkpoint and independent review

Locally tested source `21b29cfa550df6346787f6ee046cecd42b70788d` and canonical GitHub source `241e0e74fd85d670ef349a34b547ab66d169a2c2` share tree `a6c49d58bbdf7aaef264b40778891c120fa66687`; parent main is `a5714d8f3705a5320f4043178ed7fa7098d92c89`. Only commit metadata differs. The independent root reviewer read both new guard changes and repeated 18 request/scope/positive-CLI cases successfully. A separate Care reviewer verified the byte-identical environment helper and 13 generated probes. These independent repeats are not added to the 220 distinct focused cases. Full final-artifact CI remains pending at this repository checkpoint.

### Final source successor and annex scope

Canonical source `3e49ea4087889f7de5baf267c6c365a1662e87f7` and local `21c9389f6f09532b2e42438f42cb1aa9bb2fa9b5` share tree `e0eaf9c9af786f0ed7ecfde5dc4172229c67bbd3`. This successor adds DS360-010 to the earlier source checkpoint and inherits the historical artifact files; the final audit artifacts are committed afterward. The two schedule functions and added regression method are byte-identical to the independently reviewed shared helper; its nine direct probes pass and are not added to the 234 distinct focused cases. The current final tree still requires its own complete CI.

The annex builder initially rejected an incorrect test-symbol reference; the exact existing symbol was then used and all anchors resolved. Its first exit 1 and corrected exit 0 are evidence-assembly outcomes, not product-test cases. All 42 JSD rows and two legacy IDs are separately classified; no additional product suite or native run was repeated for that reconciliation.
