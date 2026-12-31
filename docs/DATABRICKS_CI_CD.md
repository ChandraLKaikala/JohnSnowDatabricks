# Deploy to Databricks Free Edition from GitHub

## Credential scan

CI retries the pinned Gitleaks download up to twice for transient HTTP failures,
timeouts or refused connections. A failed download or checksum mismatch blocks
validation. Both Git history and the current checkout must pass the scan.

## Current release entry point — December 10, 2026

Repository pushes and pull requests validate source. On `main`, manually
run **DrugSafety360 validation** with `operation=status`, `operation=plan`, or
`operation=deploy`. Deployment is an explicit choice. It applies a guarded
saved plan against the adopted `dev` target and verifies the live binding.
It checks the enabled daily schedule, authorization branch, and disabled provider-processing default before apply and in live readback.
The workflow does not start the job.

The shared coordinator remains a staged rollout. The checked-in project marker
allows the native GitHub workflow and excludes this project from coordinated
deployment. See [coordinated releases and acceptance evidence](PORTFOLIO_RELEASES.md).

Historical deployment evidence:

The [workflow run for commit `fd50046`](https://github.com/ChandraLKaikala/JohnSnowDatabricks/actions/runs/48482219256) validated and deployed the paused job definition using the `databricks-free` environment. That release predates the current schedule, which runs only an authorization check while the provider hold is active.


## One-time setup

1. The bundle requires Databricks CLI 1.32.0 or later for local validation.
   Match CI exactly (1.32.0) and generate a fresh version 3 plan. Do not
   reuse or edit older plans. The guard rejects identity changes flagged by
   `changes_id` on a resource or individual field, even on an update.
   Authenticate to the Free Edition workspace as the
   user who owns the current deployment. The bundle state and workspace paths
   are scoped to that identity. Use the same identity in GitHub Actions.
2. Check the existing resource ownership and run the adoption checks below.
   Review the full plan before enabling CI, especially notebook paths, catalog, schema, and job schedules. Bind only resources that
   are not already managed under the intended target and workspace root.
3. In GitHub, create the `databricks-free` environment and restrict deployments
   to `main`. Add two environment secrets. Set `DATABRICKS_HOST` to the
   workspace URL and `DATABRICKS_TOKEN` to the Databricks personal access
   token for the deployment identity.
4. Use a manual `plan` and review the bound target before selecting `deploy`.
   Pushes never deploy this project.

## Public source refresh

The publisher uses one two-minute polling budget per statement after submission and caps each poll request timeout to the remaining time. If polling stops before SQL reaches a terminal state, it requests cancellation and the workflow fails. Cancellation can race a commit. Before replaying a failed publication, inspect the logged statement ID and the latest snapshot or history receipt.

The snapshot and history stages are attempted independently. A failed source or write stays visible as a failed workflow after both paths are attempted. Publication still requires the exact current main commit and its successful validation. The refresh allows up to fifteen minutes of polling delays for the exact main push run or its required job to appear and pass. A completed run without the required job, failed or ambiguous evidence, or an advanced main branch blocks publication. The workflow has a 35-minute overall limit.

**Refresh public source data** runs Mondays at 12:47 UTC. To run it on demand, select the
workflow in GitHub Actions and dispatch it from `main`. It uses the existing
`databricks-free` environment and honors the repository variable
`DATABRICKS_DEPLOY_LOCKED`. Set that variable to `true` to pause new writes.

The runner installs a hash-pinned DuckDB wheel from PyPI in a temporary Python
environment. It fetches and validates the bounded snapshot and stages the history
Parquet in temporary runner storage without Databricks credentials. The job has
a 20-minute deadline. Before publication, it requires a successful
`validate` job on the latest push validation attempt for the exact
current `main` commit. If validation is pending or `main` advances, dispatch
the workflow from the current `main` after validation passes. The final step
uses the environment credentials to publish the snapshot first and the history
second to the dedicated Databricks volume. A history publication failure fails
the run and can leave the snapshot updated. Check the publish step before
re-running from the validated `main` commit.

## Free Edition and release checks

The saved-plan guard and live read-back compare each protected job task's
notebook and source, environment, or bound pipeline and refresh setting with
the resolved target. Matching job IDs and task names cannot certify the
correct executable targets on their own.

The installer retries transient download errors at most twice using the official
Databricks CLI release and a bounded time budget. The same pinned checksum
must pass before extraction. A checksum mismatch stops installation.

The workflow checks reachable Git history and the checkout for credentials
with a checksum-pinned scanner. The deployment also verifies the
Databricks CLI release checksum before it receives workspace credentials. Credential values, findings, and reports
stay out of GitHub Actions logs and artifacts. A detected match stops the
workflow for local redacted review. The dependency audit checks the resolved
test packages against public advisories.

The notebook contract tests reject classic Spark access, unsupported
streaming and caching calls, DBFS root dependencies, retention safety
bypasses, and additional SQL warehouse creation. Reported driver collections
and cross joins need a code review of their actual input bounds. An
authenticated preview checks environment dependencies, protected resource
bindings, and live bundle plan actions using the deployed target. The workflow
summary records the exact commit, bundle target, operation, and completion
time.

The static driver-read check treats a literal DataFrame limit as a row bound
when it follows the last operation that could add rows. A join, union,
generator expression, or unknown transform after a limit needs review before
collecting its results. Plain column-name projections and filters preserve the
limit for this check.

## Job runtime limits

The protected task check verifies notebook base parameters in the saved plan and
the live Jobs response. The protected schedule, execution dependencies,
queue, concurrency, retries and timeouts are compared before applying the
plan and after deployment. Differences stop validation without logging parameter
values. Databricks may omit an empty parameter map.

The job deadline now covers the configured critical retry path plus at least ten
minutes of orchestration allowance. Explicit retry policies and disabled notebook
auto-optimization prevent unbudgeted serverless retries. See the exact per-project
budgets and limits in [the shared release contract](PORTFOLIO_RELEASES.md#timeout-and-retry-budgets).
Task timeout and retry settings are checked against live readback; finite deadlines
can still be reached under queue or compute delays.

## Delta migration acceptance

The static compatibility suite lists SQL CROSS JOIN review candidates with
file and line locations. Review the cardinality and input bounds for each
candidate. Intentional, bounded joins remain supported.

CI uses temporary generated Delta tables to verify a clean install, repeat
setup, an additive column, a legacy reader projection, an incompatible
writer rejection, version restore, and recovery from a partial publication.
Capture the Delta version and verify the existing readers and writers before
an incompatible production change. Approve the migration with a tested
recovery path for the affected tables. Pause or coordinate affected writers
before a state-changing restore. Reverting the Git commit only rolls back
source files and resource settings.

Use a dedicated GitHub environment with an explicit `main` branch rule.
Give its deployment identity access to the bound bundle state and resources
it manages. The Jobs API authentication check proves access to the workspace.
Review effective workspace roles and grants separately.

Release checks reject nonfinite saved JSON numbers, including exponent overflow.

## Read the scheduled run status

The status report uses the two-hour observation window after the expected daily tick. A periodic run that starts later remains visible in history without certifying the expected slot.

On `main`, run the workflow with `operation=status` to inspect scheduled
job history with read-only Jobs API requests and skips the release test suite. The read-only status path remains available while deployments are locked. It
checks the latest supported daily slot in the schedule’s configured time zone,
allows two hours for delay, and reports a bounded window of up to 25 runs over
eight days. The report keeps manual successes distinct from periodic runs and
retains the last observed periodic failure after later successes. A paused
schedule reports its configured state.
A full history window whose oldest run starts at or after the expected slot
reports `HISTORY_LIMIT_REACHED` when a periodic run was not observed. Other runs
at that same timestamp could be outside the window. Malformed cron or timezone
metadata reports `SCHEDULE_NOT_EVALUATED`.

This check reports scheduling activity. The project’s data quality checks
verify whether the published data is current.

## Plan and recovery

Run the workflow on `main` with **operation** set to `plan` for an
authenticated preview. The workflow checks the workspace URL, makes a
read-only Jobs API request, and prints the allowed resource actions. HTTP
errors are reported by status code. The response body and temporary plan
files stay off the workflow log. Select the manual `deploy` operation to apply a fresh
reviewed plan for the exact validated source commit and verify the live bindings.

| Change | How to verify |
| --- | --- |
| Install | Validate the target and identify the existing workspace resources. A preview can show creation of new keys after all protected keys are bound. |
| Migrate schema | Test the data migration on generated data. Check that the deployment preview proposes an in-place update for each affected bound resource. |
| Repair ownership | Check the live workspace resource `id` and follow this guide’s adoption procedure before retrying. |
| Roll back source | Revert the source commit on `main`, review the preview, then deploy and verify the original bindings. Use the project’s data recovery procedures for persisted Delta state. |


CI checks Free Edition compute settings before applying the saved plan. It
stops if an existing workspace ID changes or the plan contains an unexpected
action. New resource keys can be created. After
deployment, read-only smoke checks confirm the existing bundle bindings and
the live job schedule.

Set this repository's Actions variable `DATABRICKS_DEPLOY_LOCKED=true` to
block new plans and applies. Source validation and read-only status remain
available. A lock cannot stop an in-flight process. Wait for or investigate an
interrupted release before resuming. Repository-local plan and deploy invocations
serialize without cancelling an in-flight release.

To inspect a blocked deployment, run `databricks bundle plan` with the same
target and identity. To roll back a source or configuration change, revert
the Git commit on `main` and inspect the resulting plan.

The bundle deploys notebook source to its own workspace root. Databricks Git folders are independent checkouts and must be pulled separately. Pick the existing Workspace Gold Explorer draft in the Git folder for dashboard checks. Bundle sync excludes both dashboard definitions.

Gold Explorer uses UTF-8 JSON with two-space indentation and a final newline.
Keep each SQL or text line in its own array element, including its line ending
when present. Run `python -m pytest tests/test_dashboard_contract.py` to check
the format before syncing a Git folder. If an export differs, compare the
joined SQL and text as well as every other JSON field before accepting a
formatting change. Preserve the disabled queries and provider approval checks.


## Verify the existing DrugSafety360 deployment

CI reuses target `dev` and its existing workspace root. Run
`databricks bundle summary -t dev` and check that `drugsafety360_refresh`
maps to job `1006176148395277`. If it is unbound and no other bundle owns that
job, adopt it with
`databricks bundle deployment bind drugsafety360_refresh 1006176148395277 -t dev`.
Then run `databricks bundle plan -t dev`. The adopted `dev` job checks the provider gate at midnight America/Chicago. A closed gate produces a successful check and skipped processing tasks. Synthetic CI uses generated data. See [Marketplace usage and retention](MARKETPLACE_USAGE.md). The [December 12 scheduled run](https://dbc-11dcf304-ed66.cloud.databricks.com/jobs/1006176148395277/runs/780486882579276) succeeded and excluded all five provider tasks. The [guarded d8a1d5c apply](https://github.com/ChandraLKaikala/JohnSnowDatabricks/actions/runs/48956470785) subsequently verified the bound job and its schedule.

The workflow access check requires the currently reviewed first-party action families as well as full commit pins, and inspects all expression strings for secret-context references, including case variations and indirect expressions. Any new action family requires an explicit reviewed allowlist change. Only the protected release step may receive the two expected Databricks secret expressions.
The read-only schedule check reports `HISTORY_NOT_EVALUATED` when the bounded history contains duplicate run IDs, future timestamps, malformed required metadata, or exceeds the requested limit. It does not certify success or a missed schedule from ambiguous evidence.
The saved-plan check independently rejects any mutating action on classic clusters or SQL warehouses, including updates to an existing warehouse. A compatible configuration alone is not enough to authorize an unexpected compute mutation.
The release checkout is explicitly bound to the triggering commit SHA. The workflow contract rejects alternative repositories, credentials, checkout paths, duplicate checkouts, and shallow history during validation. This keeps the recorded release commit aligned with the source actually used for the deployment plan.
The protected project's single-writer contract is now checked both in the resolved bundle and in read-only live job settings after deployment. An omitted, invalid or greater-than-one `max_concurrent_runs` fails verification; a serialized writer is required for the existing recovery and publication protocols.
The CI compatibility check rejects SQL `CACHE TABLE`, `UNCACHE TABLE`, and `CLEAR CACHE`, including notebook SQL cells. It also rejects the corresponding Spark Catalog cache methods. Keep intermediates in supported execution paths such as bounded DataFrame transformations or a managed Delta table when reuse requires materialization.

The resolved serverless environment check rejects duplicate environment identifiers before they can shadow one another, and rejects repeated normalized package names in each dependency list. Conflicting pins are not left to pip resolution order.
The protected job must declare a positive job deadline and a positive deadline for every unique task. The resolved target is checked before planning; the live readback must have exactly the planned task keys, deadlines and timeout-retry flags. Added, duplicate, missing, or unbounded tasks cannot pass the readback.
Read-only resource verification confirms the identity returned by the Jobs, Pipelines or Apps API, not merely the ID supplied to the CLI. Malformed JSON, duplicate JSON keys, mismatched IDs and absent configuration metadata fail closed without printing the raw response.
The static retention safety check reconstructs literal SQL fragments in interpolated and concatenated SQL calls. A dynamic table identifier does not conceal a short or dynamically specified VACUUM retention interval. This is a source-pattern check, not a proof of every runtime SQL path.
The Free Edition source guard also covers literal dynamic access to classic Spark attributes, classic-module subimports, and explicit GPU transfers such as `model.cuda()` or `model.to('cuda')`. CPU transfers and ordinary attribute inspection remain allowed. Static checks cannot certify arbitrary runtime reflection.
Saved release evidence is parsed as strict UTF-8 JSON with unique keys and finite JSON constants. Ambiguous, malformed, non-object, or larger-than-16-MiB release files stop verification without logging their contents. The limit is an explicit conservative bound for these small Free Edition projects.
## Live job execution contract

The post-deployment read-only smoke check compares the bound job with the
resolved bundle configuration: exact unique task keys, dependency edges,
run conditions, job and task timeouts, explicit retry counts, timeout retry
policy, queue enablement, and maximum concurrent runs. A mismatch fails the
release check rather than reporting success. The provider authorization
flag defaults to false, and the daily schedule stays enabled. Deployment checks the authorization test and every downstream dependency. These checks
do not start any job, prove account-wide quota availability, or replace a full
Databricks workflow acceptance run. Offline regression tests are in
`.github/test_databricks_release_check.py`.

Schedule reporting accepts only history for the requested job. A run counts as
successful after Databricks reports both termination and success.

The read-only status report shows the latest successful scheduled run separately
from successful runs across all triggers, so a manual run cannot establish fresh
scheduled output. If two periodic runs for the latest slot have the same start
time, the report retains observed success and failure IDs and marks the slot's
ordering as ambiguous. Dataset freshness is a separate check.

## Verify the serverless environment specification

The saved-plan guard and post-deployment readback compare job environment specifications as well as task `environment_key` references. A matching key alone does not prove that the runtime version or dependencies match the reviewed bundle. Changed or missing environment declarations, duplicate keys, altered dependencies, and conflicting runtime aliases stop verification. This guard performs no deployment or runtime mutation.

The comparison accepts reordered declarations and pinned pip dependencies, omitted versus empty dependency lists, and the documented legacy `client` alias when it agrees with `environment_version`. Java dependency order is retained. Jobs that use notebook environments without an explicit job environment keep that behavior. The guard compares all specification fields; it does not attest the installed packages or the contents of a referenced custom base-environment file. Those require separate native evidence. See the official [Jobs environment schema](https://docs.databricks.com/api/jobs/v2/get-job) and [serverless environment configuration](https://docs.databricks.com/aws/en/compute/serverless/dependencies).

Generated regression tests exercise changed specifications through saved update, saved skip and readback paths. No live settings, dependency pins, resource bindings or schedules are changed by this correction.

The read-only schedule reporter treats an absent or malformed schedule object as `SCHEDULE_NOT_EVALUATED`, while retaining independently observed prior run failures. Invalid metadata never establishes a missed schedule or successful execution, and the reporter does not change schedules.

The required repository check exercises the public history Parquet contract with its hash-pinned DuckDB dependency on Python 3.12. A wheel installation or import failure fails this check.

The release artifact stores SHA-256 digests of the resolved configuration and
validated saved plan for plan and deploy operations. A successful deploy
readback also records the summary digest. The workflow uploads the stage
statuses and digests without copying those input documents. Resuming an
attempt checks exact identity, valid stage chronology and known fields before
using its evidence, and cannot replace a previously recorded input digest.

The read-only schedule diagnostic uses a single UTC cutoff for its bounded Jobs history. It reports tied periodic timestamps as ambiguous, and a terminated run without a result as unavailable rather than as a failed execution.

Jobs history with duplicate JSON fields, unsupported trigger and status values,
or contradictory run timestamps cannot establish a missing or successful schedule.
A terminal `SUCCESS_WITH_FAILURES` remains visible as `SUCCEEDED_WITH_FAILURES`
without serving as evidence of a fully successful scheduled run.

Deployment evidence accepts successful stages only after their prerequisites and
checks their recorded order when resuming. A status-only check may record source
validation as skipped before its read-only authentication. The summary command
accepts an existing evidence file and no mutation arguments.

Saved plans and live job readback compare all inherited job parameter defaults
and full pipeline task options. Protected jobs reject classic compute overrides,
task libraries outside the reviewed serverless environment and Git source routing.

The saved deployment plan must use the supported integer schema version and object-shaped entries. The guard checks both the current binding and any explicitly proposed identity before an in-place update.

The credential check validates one bounded Jobs API response. Error-shaped payloads, ambiguous JSON, and malformed job identities cannot certify authentication.

The required `validate` job runs for feature pull requests targeting `main` and again on the resulting push to `main`. Open a draft PR for early branch validation. Feature pushes do not start a duplicate run on top of the PR validation.

The public refresh checks the push run and attempt again just before credentialed publication. If GitHub starts a rerun during validation, publication waits for evidence from the new attempt within the existing time budget.

For the bound DrugSafety job, the status report distinguishes the current Marketplace authorization default from execution success. An authorization-only success is not evidence of refreshed licensed data.

Protected job readback requires typed concurrency and queue settings, unique task dependencies, and unambiguous parameters before it can certify the live configuration.

## Schedule evidence and task budgets

Use an observation timestamp with an explicit timezone. The schedule report requests the previous 192 elapsed hours in UTC, including across daylight saving changes. It rejects responses outside that interval or over the 25-run limit. A skipped or repeated local clock slot cannot establish a unique expected trigger. Runs tied for the latest start time cannot identify a single latest run in that category.

The retry budget covers this repository’s serverless notebook and condition tasks. Each task must have one unambiguous task type. Condition tasks have no compute budget and any explicit timeout or retry count must be integer zero. Review the cost model before introducing a different task type.

## Protected job and release records

The saved plan and bundle summary must identify each protected job under one resource name. A second job entry claiming the same ID stops verification. The release check compares configured execution identity, additional triggers, continuous execution, disabled tasks and per-event email and webhook destinations across the reviewed configuration, saved plan and live readback. Empty notification blocks and an omitted disabled flag match the service defaults. The API’s derived user name is separate from an explicitly configured `run_as` setting.

The live reader rejects error responses and partial pages. The authentication probe also requires any returned job ID to fit a positive signed 64-bit integer. Condition tasks accept an absent deadline or integer zero. A terminal run whose duration exceeds its elapsed interval cannot establish a successful schedule.

For a passing plan, record both configuration and plan digests. For passing core readback, record the summary digest. These requirements apply when resuming an existing release record too. Local validation cannot certify workspace authentication, and a status check cannot certify a plan. Repeat the corresponding reviewed operation if an artifact lacks the required input hashes.
