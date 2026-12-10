# Run the generated-data publication check

The local command generates reference records internally and publishes them to a SQLite file you choose. It does not accept source files or use Databricks credentials. This keeps all generated artifacts outside Unity Catalog while the Marketplace schedule is paused. The existing Databricks Job and its unpublished Gold Explorer remain on their current authorized surface and do not use the local publication state. See [Marketplace usage and retention](MARKETPLACE_USAGE.md).

From the repository root, choose a fresh local directory for the database and optional HTML dashboard. For example, on Linux or macOS:

```sh
output="$(mktemp -d)"
python -m synthetic.publication --database "$output/reference.sqlite" --scenario baseline
python -m synthetic.publication --database "$output/reference.sqlite" --scenario label-change --dashboard "$output/change-explorer.html"
python -m synthetic.publication --database "$output/reference.sqlite" --scenario label-change
```

The first run builds all seven marts. The changed fixture rebuilds only ADR Silver and Gold, records one added and one removed product/reaction association, and reports label and terminology changes. The final run leaves the active publication unchanged and records a new source check. The `chemical-change` scenario independently checks chemical-only recomputation from a baseline. Open the generated HTML to view the active manifest, source and schema checks, snapshot reconciliation, and quality history.

A source fingerprint preserves row multiplicity. Each source has a transformation version. A change to either rebuilds that source's output only. Every candidate is reconciled against its Silver rows and the grouped Gold outputs before activation. Readers pin one publication manifest and ignore staged artifacts. The tests inject a partial-write failure and then rerun the same input. They also verify that a second reader continues to see the last successful publication until validation completes.

## Deployment limits

This is a runnable synthetic reference implementation of the publication and recovery contract. It uses SQLite atomic transactions and small generated data sets. The automated Spark tests separately exercise the actual Databricks notebook transformations. Live Delta publication, source contracts, access controls, production dashboard switching, and physical retention need implementation and verification in the workspace after the applicable authorization is documented. The bundle explicitly excludes the local runner from synchronization. The command does not publish a Databricks dashboard or benchmark Databricks compute.
