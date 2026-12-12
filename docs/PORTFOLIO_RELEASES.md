# Coordinated releases and acceptance evidence

## Current GitHub release paths

Dispatch each project's own workflow on `main`. Start with `operation=plan`
to verify the bundle target and review proposed actions. An authorized
`operation=deploy` validates the exact main commit, saves and checks a fresh
plan, applies it, then reads the bound resources back. These operations do not
start a Databricks job or Lakeflow update.

| Project | Workflow | Bound target | Required source validation |
| --- | --- | --- | --- |
| Retail AI | [Retail AI validation](https://github.com/ChandraLKaikala/retail-ai-free-edition/actions/workflows/static-checks.yml) | `free` | `validate` |
| CareFlow360 | [CareFlow360 repository checks](https://github.com/ChandraLKaikala/Careflow360/actions/workflows/careflow360-static-checks.yml) | `ci` | `static-validation` |
| DrugSafety360 | [DrugSafety360 validation](../.github/workflows/static-checks.yml) | `dev` | `validate` |

Each release uses its repository's existing `databricks-free` environment,
restricted to `main`. DrugSafety applies only by manual dispatch. The CareFlow
and Retail workflows also support automatic main-push deployment when their
own repository-level `DATABRICKS_DEPLOY_ENABLED` variable is `true`. Each
repository's `DATABRICKS_DEPLOY_LOCKED` switch blocks new guarded plans and
applies. It leaves read-only status available and does not stop an in-flight
apply.

Retail's previous coordinator proposal has not been adopted. The DrugSafety
marker at [`.github/portfolio-target.json`](../.github/portfolio-target.json)
permits the native workflow to apply. A future shared coordinator needs a
reviewed cutover of all participating repositories, an authenticated preview
for each bound target, and a verified common deployment lock before any
coordinated apply.

## Shared workspace coordination

GitHub concurrency groups apply within one repository. Each workflow
serializes its own apply operations. Across repositories, review the state of
the other releases and coordinate one apply at a time. Manual CLI releases,
Databricks schedules, and notebook execution have their own execution controls.
CareFlow's scheduled job triggers its existing Lakeflow pipeline. Retail's
managed Lakeflow update is on demand, so check the CareFlow pipeline before
starting Retail's optional update.

Retail's optional App deploy is an explicitly requested phase of the Retail
workflow after core apply and resource readback. Its GitHub summary reports
core and App outcomes independently. An App failure can make the workflow
fail after a successful core apply and readback. Inspect both stages before
deciding whether to retry.

## Timeout and retry budgets

Use the bundle source and live Jobs settings for each project's configured
deadlines. DrugSafety's [budget calculator](../.github/job_budget.py) checks
the longest dependency path using every configured task attempt:

```sh
python .github/job_budget.py resources/job.yml
```

A task costs `timeout + max_retries * max(timeout, ceil(min_retry_interval_millis / 1000))`.
The retry interval is measured from the previous attempt's start. An error
can be retried even when `retry_on_timeout=false`. The current adopted
DrugSafety job has an 8,100-second deadline, a 7,380-second configured retry
path, and 720 seconds of allowance. This is a configuration budget. Actual
durations also depend on queue and compute availability.

## Commit-specific evidence and schedule checks

The DrugSafety workflow retains a sanitized JSON evidence artifact for 30 days.
The artifact records the exact source SHA, bundle target, GitHub run and
attempt, timestamps and stage outcomes. Raw plan files, configuration bodies,
credentials and provider records are kept out of the artifact.
[Release evidence writer](../.github/release_evidence.py)

Use `operation=status` in each existing workflow to inspect bounded Jobs
history, periodic triggers, and the latest observed successful run. For
DrugSafety, the adopted job's daily midnight America/Chicago schedule runs
with the Marketplace authorization gate closed. Verify the successful gate
and excluded processing tasks in the existing run. A successful Jobs record
does not establish output freshness, a new ML release, or authorization to use
provider data. Use the [DrugSafety deployment runbook](DATABRICKS_CI_CD.md),
[generated-only acceptance](SYNTHETIC_PUBLICATION.md), and
[Marketplace usage](MARKETPLACE_USAGE.md) for those separate checks.

## Platform references

- [GitHub concurrency scope and pending-run behavior](https://docs.github.com/en/actions/reference/workflows-and-actions/workflow-syntax#concurrency)
- [Databricks task retry/timeout settings](https://docs.databricks.com/aws/en/jobs/configure-task)
- [Databricks bundle task fields and automatic retry controls](https://docs.databricks.com/aws/en/dev-tools/bundles/job-task-types)
- [Databricks serverless auto-optimization](https://docs.databricks.com/aws/en/jobs/run-serverless-jobs)
