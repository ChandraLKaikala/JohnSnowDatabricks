# Run the generated-data publication check

The local command generates reference records internally and publishes them to a SQLite file you choose. It does not accept source files or use Databricks credentials. This keeps all generated artifacts outside Unity Catalog while the Marketplace schedule is paused. The scheduled job and Gold Explorer draft do not read the local publication state. See [Marketplace usage and retention](MARKETPLACE_USAGE.md).

From the repository root, choose a fresh local directory for the database and optional HTML dashboard. For example, on Linux or macOS:

```sh
output="$(mktemp -d)"
python -m synthetic.publication --database "$output/reference.sqlite" --scenario baseline
python -m synthetic.publication --database "$output/reference.sqlite" --scenario label-change --dashboard "$output/change-explorer.html"
python -m synthetic.publication --database "$output/reference.sqlite" --scenario label-change
```

The first run builds all seven marts. The changed fixture rebuilds only ADR Silver and Gold, records one added and one removed product/reaction association, and reports label and terminology changes. The final run leaves the active publication unchanged and records a new source check. The `chemical-change` scenario independently checks chemical-only recomputation from a baseline. Open the generated HTML to view the active manifest, source and schema checks, snapshot reconciliation, and quality history.

A source fingerprint preserves row multiplicity. Each source has a transformation version. A change to either rebuilds that source's output only. Every candidate is reconciled against its Silver rows and the grouped Gold outputs before activation. Readers pin one publication manifest and ignore staged artifacts. The tests inject a partial-write failure and then rerun the same input. They also verify that a second reader continues to see the last successful publication until validation completes.

## Run the isolated Databricks Delta version

Open a Python notebook from the root of the repository’s Databricks Git folder
and connect to serverless compute. The code writes two managed Delta tables in
`workspace.drugsafety360_synthetic`. The first run needs permission to create
the schema and tables. It reuses the same built-in fixtures and reconciliation
checks as the local runner. Run the publisher manually.

```python
from synthetic.delta_publication import DeltaPublication

publisher = DeltaPublication(lambda statement: spark.sql(statement).collect())
publisher.initialize()
publisher.publish("baseline")
publisher.publish("label-change")
publisher.active_manifest()
```

The active pointer changes in one conditional Delta update after the
candidate generations pass validation. A repeated scenario reuses its
existing manifest. An ADR-only change reuses the chemical and narrative
generations, and the report retains the previous publication ID. Failed
candidates and individual attempt outcomes remain available for diagnosis.
The active manifest determines which immutable generations readers see.

On generated data, pass `fail_before_activation=True` when the next scenario
differs from the active one to exercise recovery. The injected error occurs
after candidate writes. Read `active_manifest()` and `active_gold()` again to
verify the previous manifest and all seven marts. Repeat the new scenario
without failure injection to complete the publication.

The [Synthetic Change Intelligence draft](../synthetic/change_intelligence.lvdash.json)
contains queries for active label and terminology changes and recent
publication attempts. It reads only the synthetic Delta schema. Import the
definition as a separate dashboard draft if you need it in the workspace.
Bundle sync excludes both the generated runner and the draft definition.

## Deployment limits

The generated sources accept no external input, and the native runner writes
only to the fixed synthetic namespace. The current production Gold Explorer
draft reads its existing Gold tables. Production Marketplace execution and
management of production retention continue to require the documented
authorization in [Marketplace usage and retention](MARKETPLACE_USAGE.md).
