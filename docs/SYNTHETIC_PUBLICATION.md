# Run the generated-data publication check

The local command generates reference records internally and publishes them to a SQLite file you choose. It does not accept source files or use Databricks credentials. This keeps all generated artifacts outside Unity Catalog independently of the Marketplace schedule. The scheduled job and Gold Explorer draft do not read the local publication state. See [Marketplace usage and retention](MARKETPLACE_USAGE.md).

From the repository root, choose a fresh local directory for the database and optional HTML dashboard. For example, on Linux or macOS:

```sh
output="$(mktemp -d)"
python -m synthetic.publication --database "$output/reference.sqlite" --scenario baseline
python -m synthetic.publication --database "$output/reference.sqlite" --scenario label-change --dashboard "$output/change-explorer.html"
python -m synthetic.publication --database "$output/reference.sqlite" --scenario label-change
```

The first run builds all seven marts. The changed fixture rebuilds only ADR Silver and Gold, records one added and one removed product/reaction association, and reports label and terminology changes. The final run leaves the active publication unchanged and records a new source check. The `chemical-change` scenario independently checks chemical-only recomputation from a baseline. Open the generated HTML to view the active manifest, source and schema checks, snapshot reconciliation, and quality history.

To exercise comparisons across all three generated sources, publish
`all-source-baseline` followed by `all-source-change`. Both publication
paths record added and removed row occurrences independently for ADR,
chemical and narrative data. Revised groups use exact normalized record
combinations. The identity fields are product/substance/reaction for ADR,
chemical/disease for chemical annotations and explicit fixture annotation
IDs for named narrative examples. Older narrative rows without those IDs
still report additions or removals without guessing which records were
modified. Revision groups and added or removed occurrences measure
different properties and should not be added together.

The local HTML report includes exact product and active-substance filters
for ADR change detail. Choose values in the report or set its initial
selection with `--product 'Example A' --substance 'Compound A' --dashboard
path.html`. The source totals describe the full pinned publication. The
existing Databricks draft and its release ID are unchanged by the local
filter.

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

The conditional Delta merge commits the validated manifest, active pointer,
and published attempt together against the expected previous pointer. Source
generations are staged immutably and validated by content identifier; all
seven marts are checked before activation, including reused generations. If
a commit acknowledgement is lost, the attempt receipt determines whether
publication succeeded. An unconfirmed receipt remains visible for diagnosis.
A repeat validates and reuses the existing manifest. An ADR-only change
reuses the chemical and narrative generations.

On generated data, pass `fail_before_activation=True` when the next scenario
differs from the active one to exercise recovery. The injected error occurs
after candidate generation writes and before the atomic merge. Read `active_manifest()` and `active_gold()` again to
verify the previous manifest and all seven marts. Repeat the new scenario
without failure injection to complete the publication.

The [Synthetic Change Intelligence draft](../synthetic/change_intelligence.lvdash.json)
contains typed rows for added, removed, and revised associations with
before/after value counts, plus queries for recent publication attempts. It reads only the synthetic Delta schema. Import the
definition as a separate dashboard draft if you need it in the workspace.
Bundle sync excludes both the generated runner and the draft definition.

The checked-in draft pins the same validated synthetic release across all
three datasets. The attempts chart and last successful source check stop at
the pinned release's committed receipt. The last observed source snapshot
change compares the three source fingerprints in successive successfully
published observations through that same boundary. A first observation has no
previous snapshot for comparison. An ambiguous or incomplete observation
breaks the comparison, and a rollback does not count as a new source check.
Activation remains a separate timestamp. To move the draft, run
`python -m synthetic.dashboard_pin --publication-id <validated-synthetic-id> --warehouse-id <existing-warehouse-id>`
from the repository root with the authenticated Databricks CLI and read
access to the synthetic publication table. The utility uses a parameterized
read-only SQL query on that existing warehouse to verify one matching
manifest and exactly one successful publication receipt before replacing the local
definition. Missing, failed, ambiguous or inaccessible releases leave the
file unchanged. Review all three updated predicates in the same Git change.
The three dataset reads require one matching manifest and one successful receipt.
Duplicate or mismatched publication evidence produces no dashboard dataset rows.

The version-controlled definition includes **Product** and **Active substance**
filters bound only to the pinned change-detail dataset. Clearing both filters
restores the full association detail. The publication and attempt summaries
still describe the full pinned release. The local SQL regression checks the
saved queries against generated Spark views. Applying the definition and
testing interactive controls in the existing Workspace draft are separate steps.

During recovery, replaying an older active manifest adds typed detail from its
recorded association changes while reusing the validated generations. A missing
or null typed field can be migrated when the old summary exists. If the summary
is absent or incomplete, the replay records a failed attempt and leaves the
previous release active. A missing generation is reconstructed only
when the exact fixture's content identifier matches the retained reference
before any generation write. A damaged generation
or duplicate pointer raises an explicit error. Use `publisher.rollback(manifest_id)`
to restore a previously published, revalidated synthetic release. The new
manifest records the target and preserves publication history.

If the pointer is unreadable, use the [read-only diagnostic](SYNTHETIC_POINTER_RECOVERY.md)
to validate an exact retained synthetic release before deciding how to recover.

`publisher.abandon_stale_attempts(age_minutes=60, limit=25)` marks stale open
receipts without changing the active pointer. `publisher.unreferenced_generations()`
is a read-only preview across retained manifests. For a bounded local replay,
run `python -m synthetic.benchmark --copies 2000` (8,000 generated inputs per
scenario). See [checklist evidence](REQUIREMENTS_VERIFICATION.md) for limits.

## Workspace verification

On December 10, 2026 (Central time), the isolated Databricks Delta replay at GitHub commit `f7ce761` used only the two tables in `workspace.drugsafety360_synthetic`. An injected failure after staging left baseline manifest `2ea3037dec234c9395876bcd9840cf68` and all seven marts readable. A retry activated `7fa71007abdf4773b489869a84647f80`, rebuilt ADR only, and reused the chemical and narrative generations. A repeat returned unchanged, and the generation row count stayed stable throughout the replay.

Both saved queries in the matching workspace draft ran on the selected SQL warehouse. The active publication showed one added, one removed, and one revised association. The history query showed four published, two failed, and two unchanged attempts at verification time. The draft remains unpublished. Workspace ACL and Unity Catalog grant metadata were inspected without changes. Query access was verified for the current identity only. [Synthetic Change Intelligence draft](https://dbc-11dcf304-ed66.cloud.databricks.com/sql/dashboardsv3/01f1f45f3f491192bf56fb72e4a69fc8?o=7474657016054534)

## Deployment limits

The generated sources accept no external input, and the native runner writes
only to the fixed synthetic namespace. The current production Gold Explorer
draft reads its existing Gold tables. Production Marketplace execution and
management of production retention continue to require the documented
authorization in [Marketplace usage and retention](MARKETPLACE_USAGE.md).

The synthetic generation preview is read-only. Initialization creates an empty active pointer only when both the publication state and generation tables are empty. A missing or empty pointer with publication history, malformed generation maps, duplicate manifests, and active releases without exactly one successful publication receipt fail closed. Physical deletion requires separate evidence for age and concurrent-writer retention safeguards.

The release-pin verifier retains one statement identity and attempts cancellation after a lost polling response, timeout or inconsistent statement ID. Truncated or multi-chunk verification results cannot authorize a draft change.
Generated fixtures reject unknown scenario names rather than silently choosing the baseline. Canonical JSON refuses nonfinite numeric values; existing valid fixture fingerprints are unchanged.
For repeatable local timing evidence, use `python -m synthetic.benchmark --copies 1000 --repeats 3`. Each repetition starts an independent in-memory SQLite publication and reports initial, unchanged-baseline, changed and unchanged-changed phases with median/min/max and sample timings. At most five repetitions and 5,000 combined copies are accepted; these are local timings, not Databricks DBU measurements.

### Typed Gold queries
From the repository root, run `python -m synthetic.typed_gold_readback --help`
to list the seven synthetic Gold marts. For example, run
`python -m synthetic.typed_gold_readback executive_metrics` to print an
analytical SQL query for the metrics mart. On an existing SQL warehouse, bind
the `publication_id` string parameter to the reviewed release ID. The query
requires one manifest, one successful receipt, and one matching generation
for the relevant source. Counts are `BIGINT`, flags are `BOOLEAN`, and missing
text dimensions stay `NULL`. Missing or ambiguous release evidence yields no
rows. Malformed typed data can fail the query. Use the receipt verifier or
native recovery runbook when diagnosing empty results or invalid data.

The query reads the fixed synthetic schema with an explicit release ID.
Publication pointer changes cannot move that selection. Local Spark tests
reconcile all seven typed outputs with the generated fixture outputs.

To measure repeated readback on a selected Spark runtime, use an explicitly
reviewed release whose seven marts all contain rows:

```python
from synthetic.readback_benchmark import benchmark_readback

report = benchmark_readback(
    lambda query, parameters: spark.sql(query, args=parameters).collect(),
    reviewed_release_id,
    runtime_reference=f"spark:{spark.version}",
    repeats=3,
)
```

The read-only benchmark returns one aggregate signature per mart and sample.
It reports row counts, two deterministic checksums and wall-clock timings, and
rejects a changed, empty or unavailable result. The timing includes result
delivery and may include runtime warmup or caching. An existing SQL warehouse
adapter can supply the same named parameter and use a `warehouse:<id>` reference.
These measurements cover reads of generated data. They do not measure provider
runtime, physical maintenance, or Databricks consumption units.

### Consistent release-pin updates

The pin utility rejects non-string release identifiers, mixed existing
release predicates, and missing or ambiguous predicates. It validates every
dataset before changing any in-memory query, so a later invalid dataset
cannot partially repin an earlier one. Existing on-disk atomic replacement
and read-only warehouse verification remain unchanged. The regression tests
use the checked-in synthetic definition, not provider data.
The local synthetic publisher now validates the previous published Gold and generation references before staging either changed or unchanged data. If the prior publication is inconsistent, it records a failed observation and leaves the existing pointer and generations untouched rather than generating potentially misleading change evidence. This is generated-data recovery behavior, not provider-data authorization.
The synthetic dashboard repin verification requires the SQL Statement Execution API's complete inline result manifest: one row, one chunk, no truncation and no next-chunk pointer. A syntactically valid count row without complete manifest evidence cannot change the dashboard draft. See the [Databricks SQL statement execution contract](https://docs.databricks.com/api/statement-execution/v1/execute-statement).
The local synthetic benchmark now verifies the expected publication transitions: initial all-source build, unchanged reuse, ADR-only rebuild, then unchanged reuse again. A phase with the wrong generation set, publication status or manifest transition fails rather than recording misleading performance samples. Repeated measurements must also use identical input counts and scenario labels. No Marketplace data or Databricks compute is used by these tests.
### Local synthetic input and generation identity guards

The SQLite reference publisher requires the exact three-source mapping,
nonempty string transformation versions, materialized row sequences, object
rows, and nonempty string field names. Reader and writer share strict manifest
map parsing (including duplicate-key rejection). A missing or cross-source
baseline generation cannot be silently reused or replaced. These seven
regression checks concern the local generated-data reference implementation;
they do not certify a native Delta publication or enable marketplace data.

## Expanded generated change scenarios

Use `duplicate-change`, `quality-change`, or `schema-change` after `baseline`
in a fresh local database or isolated synthetic publisher. Duplicate changes
preserve one additional occurrence for each source. Quality changes exercise
two quarantined ADR rows and one missing terminology code; these remain
structural checks on generated reference records. Schema changes add a
fixture revision field and distinguish absent values from explicit nulls.

Every newly changed publication records `changes.source_change_details` for
ADR, chemical and generated narrative sources. Row additions and removals
carry exact normalized records and integer multiplicities. Matched identity
groups carry exact before/after field values and counts; a change in the
joint field combinations remains visible even when marginal counts match.
Narrative rows without an explicit generated annotation ID report occurrence
changes only. Do not add field-detail counts, revised-group counts, and row
occurrences together: they describe different aspects of the same change.
The local HTML report includes this evidence and escapes generated values.
Earlier manifests remain immutable, so an unchanged rerun does not backfill
new detail into an old publication. The existing dashboard draft is not
repinned or expanded by this change.

## Execute the native publication failure matrix

`synthetic/native_acceptance.py` exercises `DeltaPublication` itself. The
existing `.github/test_delta_release_acceptance.py` checks local Delta storage
with generic fixture tables; it does not execute this publisher's SQL or
prove Databricks runtime acceptance.

After explicit approval to create and execute isolated synthetic resources, choose the exact Git commit to validate, start a fresh Python context and open a notebook from that checkout,
and run the following with the selected Databricks runtime. Replace both
placeholders with the actual 40-character lowercase Git SHA and the actual
job-run or notebook/runtime reference. Confirm the module source-file hashes in
the report match the files at that SHA before accepting the evidence.

```python
import json
from synthetic.native_acceptance import NativeAcceptanceFailure, run_native_acceptance

try:
    report = run_native_acceptance(
        lambda statement: spark.sql(statement).collect(),
        commit_sha="<40-character-lowercase-git-sha>",
        runtime_reference="<actual-databricks-job-run-or-notebook-reference>",
    )
except NativeAcceptanceFailure as error:
    print(json.dumps(error.report, indent=2))
    raise
else:
    print(json.dumps(report, indent=2))
```

The runner creates fresh `workspace.drugsafety360_synthetic_acceptance_<uuid>`
namespaces, each containing its own `source_generations` and
`publication_state` tables. It accepts no provider source or arbitrary target
schema. It does not operate on the shared synthetic dashboard namespace or
any provider-data tables. Retain the JSON report as evidence for that exact
commit and runtime. A failure retains the partial report and stops later
cases; an empty or failed report never establishes acceptance.

The matrix verifies initial reconciliation of all seven marts, reader
visibility after staged failure, reuse on retry and idempotent rerun, exact
receipt recovery after a lost activation acknowledgement, a stale writer
whose competitor commits before activation, and audited rollback of all
marts. Separate disposable namespaces exercise duplicate-pointer rejection
and immutable-generation corruption. The stale-writer case controls the
interleaving at the SQL boundary; it is not a load test of simultaneous
network requests. A final case records the active manifest and exact Delta
versions for the healthy namespace.

These checks deliberately leave their generated tables, including the
corrupt disposable namespaces, available for inspection. The runner does
not execute `DROP`, `DELETE`, `VACUUM`, or dashboard publication. Any later
cleanup is a separate reviewed action. No live execution of this new matrix
is claimed by the code change; successful local tests validate its guards
and generated transformations only. The Marketplace authorization gate remains in force independently of this synthetic work.

### December 14 acceptance checkpoint

The reviewed harness contains nine cases and creates three independent schemas with two Delta tables each. Record actual Python/Spark/Databricks runtime versions alongside `runtime_reference`; a job URL alone does not identify package versions. Verify hashes of `native_acceptance.py`, `delta_publication.py` and `publication.py` against the chosen Git checkout before execution. The report embeds the latter two module source-file hashes and the healthy namespace's exact final Delta versions. Those file hashes do not prove which code was previously cached in a long-lived Python process; use the fresh context and verify the checkout explicitly. Preserve the complete report and failure evidence; additional damaged-namespace history can be inspected only under the same approved synthetic scope.

The earlier merged-main GitHub run 49260744607 passed generated/local Spark checks and skipped deployment. It does not satisfy these nine native cases. No native Databricks execution or permission change was performed by the audit agents.

The initial case now records module hashes within its existing failure-report boundary and before any namespace or SQL operation. A missing or unreadable module raises `NativeAcceptanceFailure` with failed status, the selected commit/runtime reference, completed hashes, error type and an empty schema list; the original exception remains chained. The report does not copy arbitrary exception messages or source paths. This is generated local failure-path evidence only, and the nine native cases still require approved execution.
