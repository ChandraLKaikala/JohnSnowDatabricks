# Repository guidance

Update the affected Markdown in the same change as any update to notebooks or SQL, bundle targets or schedules, dashboards, data contracts, or CI deployment behavior. Use `README.md` for current project state and the relevant guide under `docs/` for operational details. Update the cell walkthrough when a notebook's execution steps change.

Date live verification claims and identify the run or resource inspected. Distinguish manual and scheduled runs, a dashboard draft and a published dashboard, and CI validation and live deployment. Preserve older evidence as history.

## Implementation and validation

- Use the existing Databricks Free Edition workspace and serverless compute. Verify platform-dependent choices against the current [Free Edition limitations](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) and feature-specific documentation.
- Reproduce confirmed defects, implement focused changes, and add behavioral regression tests. Run the applicable local checks and inspect the entire diff. Keep credentials and private inputs out of tests, logs, documentation, and commits.
- Work on a feature branch and open a pull request against current `main`. Require the GitHub Actions `validate` job to pass on the latest pull request revision with the current base. Resolve conversations and any required check failures before merging through GitHub. Direct pushes to `main`, force pushes, administrative or automation bypasses, and suppressed mandatory checks are prohibited.
- After merging, check `validate` on the exact new `main` commit. Delete a merged branch once no further work depends on it. A skipped optional deployment has a different meaning from skipped required validation.
- Use verified revisions and reviewed bundle plans for deployments. Preserve resource bindings, protected jobs, models, dashboards, checkpoints, and live data. Use isolated synthetic inputs for disruptive recovery checks and preserve Marketplace authorization and retention gates.
- Record evidence for local tests, pull request and main CI, applied deployments, and runtime checks as separate stages. Keep unavailable evidence and external blockers explicit. Record cross-project audit findings in the [consolidated tracker](https://github.com/ChandraLKaikala/Careflow360/issues/112).
