# DrugSafety360 validation report — December 14, 2026

## Result and environment

**370 distinct final test cases pass, with 179 additional passing subtests, after the documented two-case environment rerun.** There are no remaining local test failures or pytest skips. The full `tests` invocation itself exited **1** with 294 passed and two setup errors; the exact two cases then passed after creating the missing temporary-directory parent. This is not presented as a single uninterrupted green suite. Native Databricks acceptance, authenticated bundle validation, deployed-source reconciliation and live permissions remain **BLOCKED**.

Locally tested correction: `45ed97cb262ff532f1fae04e56187812838fb103`. Remote equivalent: `882154f1ac45ecbabfccdbcf70967d2a4d56a866`. Both have Git tree `3a13a97790cb9b57121e080ddb3655c9f4faa151`; different commit metadata did not change tested source. Baseline: `68830aa68cc8557dd8c056cb66dc3c21d608c6e1`. Later changes in this branch are audit reports and source-qualification prose only; final artifact validation is recorded separately.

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

The owner account merged PR #130 at 10:03:05 UTC into `7ebc23e2d78f710a692347b6fe6723cc3c7affac`. Its tree `ae93572f97e2e3a30ad2f2577c0f5cefef9dbe9d` is byte-identical to the independently reviewed final audit tree. No later executable change was found. The audit agents did not perform that merge.

Current-main [GitHub run 49260744607](https://github.com/ChandraLKaikala/JohnSnowDatabricks/actions/runs/49260744607) passed: 221 source/generated cases plus 75 local Spark cases, 70 helper cases and four Delta-RS cases. Deployment job 151559948291 was explicitly skipped. These are CI/local-runtime results, not native Databricks acceptance. The source, seven-task graph, provider grant, resource IDs, schedules, publication protocol and pinned generations remain unchanged in this follow-up.

This documentation/evidence follow-up uses `audit/2026-12-14-drugsafety-acceptance`. Its exact final commit and CI result are recorded by the consolidated completion report. No additional source regression or reason to repeat the completed historical audit was found. Previously corrected findings DS360-001 through DS360-004 are **FIXED AND VERIFIED within repository/generated-test scope**. Native publication, current identity, live grants and bound deployment acceptance remain **BLOCKED**.

The native harness was not executed because it creates isolated workspace schemas/tables and requires an authorized runtime plus separate execution approval. Its nine-case scope and exact module digests are retained in `docs/audit/2026-12-14/evidence.json`. No native runtime or Delta table version is fabricated. Existing local package/advisory results remain applicable because executable files and dependency manifests did not change.
