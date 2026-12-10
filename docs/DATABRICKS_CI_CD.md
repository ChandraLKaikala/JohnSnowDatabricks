# Deploy to Databricks Free Edition from GitHub

`databricks.yml` defines bundle targets and includes the resource YAML in
`resources/`. The five serverless Job tasks are versioned with their notebooks. GitHub Actions runs the repository tests on pull requests and on
`main`. A manual run on `main` validates the bundle, plans the changes, and
applies that exact plan after the tests pass. Deployments triggered by pushes
to `main` require a separate repository opt-in. The deployment uses serverless
compute. Deployment and job execution are separate actions.

The [workflow run for commit `fd50046`](https://github.com/ChandraLKaikala/JohnSnowDatabricks/actions/runs/48482219256) validated and deployed the paused job definition using the `databricks-free` environment. Live Marketplace processing is paused pending documented authorization.

## One-time setup

1. Use Databricks CLI 1.30.0. Authenticate to the Free Edition workspace as the
   user who owns the current deployment. The bundle state and workspace paths
   are scoped to that identity. Use the same identity in GitHub Actions.
2. Check the existing resource ownership and run the adoption checks below.
   Review the full plan before enabling CI, especially notebook paths, catalog, schema, and job schedules. Bind only resources that
   are not already managed under the intended target and workspace root.
3. In GitHub, create the `databricks-free` environment and restrict deployments
   to `main`. Add two environment secrets. Set `DATABRICKS_HOST` to the
   workspace URL and `DATABRICKS_TOKEN` to the Databricks personal access
   token for the deployment identity.
4. Manually run **DrugSafety360 validation** on `main` to verify the first
   deployment. To deploy automatically on subsequent pushes to `main`, set
   the repository Actions variable `DATABRICKS_DEPLOY_ENABLED` to `true`.

## Plan and recovery

CI checks Free Edition compute settings before applying the saved plan. It
stops if an existing workspace ID changes or the plan contains an unexpected
action. New resource keys can be created. After
deployment, read-only smoke checks confirm the existing bundle bindings and
the live job schedule.

Set the repository Actions variable `DATABRICKS_DEPLOY_LOCKED=true` to block
both manual dispatch deployments and automatic push deployments. Repository
validation still runs. Cancel any deployment workflow already queued or
running and check its Databricks state before resuming deployments. Clear the
lock to allow deployment again. Keep `DATABRICKS_DEPLOY_ENABLED=true` only
when pushes to `main` should deploy automatically.

To inspect a blocked deployment, run `databricks bundle plan` with the same
target and identity. To roll back a source or configuration change, revert
the Git commit on `main` and inspect the resulting plan.

The bundle deploys notebook source to its own workspace root. Databricks Git folders are independent checkouts and must be pulled separately. Pick the existing Workspace Gold Explorer draft in the Git folder for dashboard checks. Bundle sync excludes both dashboard definitions.


## Verify the existing DrugSafety360 deployment

CI reuses target `dev` and its existing workspace root. Run
`databricks bundle summary -t dev` and check that `drugsafety360_refresh`
maps to job `1006176148395277`. If it is unbound and no other bundle owns that
job, adopt it with
`databricks bundle deployment bind drugsafety360_refresh 1006176148395277 -t dev`.
Then run `databricks bundle plan -t dev`. The deployed `dev` schedule remains paused at daily midnight America/Chicago pending documented authorization. Deployment and synthetic CI are available while Marketplace execution is disabled. See [Marketplace usage and retention](MARKETPLACE_USAGE.md). On December 9, 2026 (Central time), the latest verified run was a manual success. Once re-enabled, check the Runs page for a **Scheduled** run to validate the trigger. [Run 72150245555678](https://dbc-11dcf304-ed66.cloud.databricks.com/jobs/1006176148395277/runs/72150245555678)
