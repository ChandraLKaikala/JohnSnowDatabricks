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

## Local publication and report integrity

Local SQLite publications record a digest for each generation, including its source, fingerprint, transform version, Silver partitions and Gold output. Readers also reconcile routing, typed source fields, quality counts and transform versions. Older manifests without digests remain readable with those consistency checks. A digest stored in the same database helps detect accidental changes and cannot authenticate the database.

The CLI checks the staged observation against the proposed schemas and drift details. It verifies newly inserted generations immediately and compares all generations used for the calculation again under the SQLite write lock. If a generation or observation changes during validation, inspect the retained records before retrying. An empty source gaining its first observed fields now appears in the drift report. A fresh database has no comparison baseline.

Choose an existing parent directory and a regular file path for the optional HTML report. The CLI rejects symbolic links, database files and the selected database’s journal, shared-memory and write-ahead log paths. The report uses the same Unicode case folding for initial and interactive filters. Case-equivalent labels share one menu entry while the detail rows retain their original spelling.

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
Active reads and activation require exactly one `active` row with ID
`slot` and a null payload. For a populated slot, the reader checks the
manifest's own release ID and requires one published attempt with a valid
ID and matching scenario. The activation merge rechecks both manifest
keys, the unique published receipt and scenario agreement in its own
snapshot. A proposed release ID cannot already have a manifest or a
published receipt. An empty slot can bootstrap only in the absence of
both forms of publication history. Failed or unfinished attempts alone
do not block initialization. If these checks fail, inspect the control
table using the read-only diagnosis below before attempting repair.

The `active_gold()` reader, rollback target check and read-only recovery
diagnosis verify the source fingerprint and transformation version against
the generated scenario. Each also reconciles Silver and Gold to that scenario.
This catches a valid generation from the same source but a different release
whose input differs. A retained manifest without a `contracts` field can still
pass these checks. When present, the field must cover all three sources and
match their fingerprints and versions. No generations are rewritten by a read.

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
the pinned release's committed receipt. A successful check requires a
unique attempt ID and a scenario matching the manifest of a uniquely
published release. An orphan receipt or misattributed repair cannot
advance the freshness clock. A historical publication with a missing or
mismatched commit time also invalidates later repairs and no-op checks for
that release. The last observed source snapshot
change compares the three source fingerprints in successive successfully
published observations through that same boundary. A first observation has no
previous snapshot for comparison. Only 64-character lowercase hexadecimal
fingerprints participate. Missing detail arrays produce null association
counts even on SQL engines configured to return -1 for `size(NULL)`.
An ambiguous or incomplete observation
breaks the comparison, and a rollback does not count as a new source check.
Activation remains a separate timestamp. To move the draft, run
`python -m synthetic.dashboard_pin --publication-id <validated-synthetic-id> --warehouse-id <existing-warehouse-id>`
from the repository root with the authenticated Databricks CLI and read
access to the synthetic publication table. The utility uses a parameterized
read-only SQL query on that existing warehouse to verify one matching
manifest and exactly one successful publication receipt before replacing the local
definition. Missing, failed, ambiguous or inaccessible releases leave the
file unchanged. Review all three updated predicates in the same Git change.
Each dataset and the pin utility require one manifest whose row key and stored
manifest ID both match the selected release. A second row claiming either
identity blocks the read. They require one timestamped published attempt with
a 32-character lowercase hexadecimal ID. Both records must name the same
supported synthetic scenario and share the same nonfuture commit timestamp.
Each saved query rechecks these facts on every read, even after a successful
pin. Duplicate or mismatched publication evidence produces no
dashboard dataset rows. The CLI only rewrites the local file. Check the
existing workspace draft and its warehouse separately before deploying
reviewed query changes. Preserve its release pin, sharing and publication state.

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
is a read-only preview across retained manifests. It rechecks the active slot
in the inventory query. An empty slot is valid only before the first publication.
Every retained release requires one manifest and one
published receipt with a matching scenario and commit instant. Duplicate
top-level fields can conceal generation references and invalidate the release.
If the active selection changes or historical evidence is incomplete, inspect
the retained control table before repeating the preview. Preserve all data.

With `minimum_age_hours` set to 24 through 168, the preview also checks the
[retained Delta snapshot](NATIVE_RECOVERY_AGE_GUARDS.md) for matching
payloads and blocks unfinished or ambiguous attempts. Idle tables use the
latest version only when its commit predates or equals the server cutoff.
A concurrent generation commit invalidates the result.
An age-qualified result cannot authorize deletion. Keep
the single-writer maintenance window and obtain a separate retention decision.

For a bounded local replay,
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

The release-pin verifier retains one statement identity and attempts cancellation after a lost polling response, timeout, inconsistent statement ID, or
unrecognized response status. Truncated or multi-chunk verification results cannot authorize a draft change.
Generated fixtures reject unknown scenario names rather than silently choosing the baseline. Canonical JSON refuses nonfinite numeric values; existing valid fixture fingerprints are unchanged.
For repeatable local timing evidence, use `python -m synthetic.benchmark --copies 1000 --repeats 3`. Each repetition starts an independent in-memory SQLite publication and reports initial, unchanged-baseline, changed and unchanged-changed phases with median/min/max and sample timings. At most five repetitions and 5,000 combined copies are accepted; these are local timings, not Databricks DBU measurements.

### Typed Gold queries
From the repository root, run `python -m synthetic.typed_gold_readback --help`
to list the seven synthetic Gold marts. For example, run
`python -m synthetic.typed_gold_readback executive_metrics` to print an
analytical SQL query for the metrics mart. On an existing SQL warehouse, bind
the `publication_id` string parameter to the reviewed release ID. The query
requires the same unique manifest and timestamped receipt evidence as the
dashboard, plus one matching generation for the relevant source. Counts are `BIGINT`, flags are `BOOLEAN`, and missing
text dimensions stay `NULL`. Missing or ambiguous release evidence yields no
rows. An explicit empty mart array is a valid empty result. A missing or null
mart array, null rows, or missing or negative count fields fail the read. Use the receipt verifier or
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

The local publication benchmark times the publisher call and then checks
the active manifest, actual generation changes and source fingerprints.
Both benchmarks reject nonfinite or negative elapsed times.

The read-only benchmark expects one aggregate signature per mart and sample.
Return a list or tuple containing one three-field list, tuple or Spark Row.
The executive metrics mart must contain exactly one row.
It reports row counts, two deterministic checksums and wall-clock timings, and
rejects a changed, empty, malformed or out-of-range result. The timing includes result
delivery and may include runtime warmup or caching. An existing SQL warehouse
adapter can supply the same named parameter and use a `warehouse:<id>` reference.
These measurements cover reads of generated data. They do not measure provider
runtime, physical maintenance, or Databricks consumption units.

### Consistent release-pin updates

Repinning preserves the Databricks Git folder format with one element per SQL line in `queryLines`.
The version 2 table widgets bind fields and display labels. Changing their
rendering leaves the reviewed query lines and release ID intact. A competing
`query` body alongside `queryLines` blocks a repin. The verifier rejects
success accompanied by an error, mismatched single-chunk byte counts and
reported column names or types inconsistent with the four SQL counts.

The pin utility rejects non-string release identifiers, mixed existing
release predicates, and missing or ambiguous predicates. It also compares each query with a checksum of the reviewed SQL so comments or extra conditions cannot impersonate the release binding. A deliberate dataset query change requires updating the reviewed checksum and checking the dashboard tests. It validates every
dataset before changing any in-memory query, so a later invalid dataset
cannot partially repin an earlier one. Existing on-disk atomic replacement
and read-only warehouse verification remain unchanged. The regression tests
use the checked-in synthetic definition, not provider data.
Repinning also requires a reviewed scenario and equal, nonfuture commit timestamps
on the manifest and its successful receipt. The warehouse response stays in a
single, bounded JSON array row.

Rollback applies the same paired commit-clock check and validates both the
target generations and the current baseline before calculating reverse changes.
Repeating a rollback to the current release also verifies that the baseline
manifest stayed unchanged. A lost-acknowledgement recovery accepts only a
historical receipt committed at the same instant as its manifest.

Typed readback checks paired commit time and a reviewed scenario before decoding
Gold output. The executive metrics mart requires exactly one row. Other marts
may return a valid empty array where their contract allows it.

The offline native report verifier checks the reviewed source-manifest fields,
all file descriptors, and the named harness and stage before recognizing
evidence. It rejects future or noncanonical UTC acceptance timestamps.

The local SQLite publisher validates retained schema lineage before staging.
Both changed and unchanged paths compare the complete baseline manifest under
the activation transaction. Readers reject malformed generation IDs before
looking up Gold output.
The local synthetic publisher now validates the previous published Gold and generation references before staging either changed or unchanged data. If the prior publication is inconsistent, it records a failed observation and leaves the existing pointer and generations untouched rather than generating potentially misleading change evidence. This is generated-data recovery behavior, not provider-data authorization.
The synthetic dashboard repin tool checks the local definition and existing release predicates before submitting SQL. Malformed, oversized or nonfinite JSON stops locally. Verification requires a canonical statement ID, the same ID after polling, and a complete inline result: one row in the first chunk, with no truncation, external links or next-chunk pointer. Where chunk index, row offset and row count are present they must agree with the manifest. A syntactically valid count row without complete evidence cannot change the dashboard draft. See the [Databricks SQL statement execution contract](https://docs.databricks.com/api/statement-execution/v1/execute-statement).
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

### Verify local change history

SQLite stores the preceding manifest ID on each new publication. The reader
compares it with the previous activation in insertion order, so activations in
the same second stay ordered. It reconstructs association edits, row totals,
frequency distributions, source summaries and exact details from both sets of
Silver records. The first publication uses an empty baseline. Whitespace-only
identity components leave rows unpaired. Field comparisons use the encoded
values, so changing an optional field from `true` to `1` is a field edit.

Keep the preceding release and its generations with the selected release.
Older manifests use insertion order alone. Older records predating both
digests and exact field detail can still be read without backfilling detail.
If retained evidence disagrees with the generated records, preserve the
database for inspection and replay the scenarios in a separate database.
Before committing, SQLite checks the final observation and generation rows,
the selected manifest and the preceding activation under the writer lock.

## Execute the native publication failure matrix

The existing `synthetic/native_acceptance.py` still exercises `DeltaPublication`
through the same nine cases. The additive `synthetic/native_evidence.py` wrapper
prepares exact-source evidence, performs a SQL-free preflight, and retains a
separate request and result for an explicitly approved native run. It adds no
dependency and is excluded from the scheduled bundle with `synthetic/**`.
Local Delta-RS tests and generated wrapper tests do not execute these nine
Databricks cases or certify native publication.

### 1. Prepare the exact reviewed source without Databricks

From a clean checkout at the full approved Git commit, prepare a new manifest:

```bash
python -m synthetic.native_evidence prepare \
  --commit <full-lowercase-approved-git-sha> \
  --repository-root <absolute-checkout-root> \
  --output <new-manifest-file.json>
```

The command requires the selected commit to equal HEAD and the tracked worktree
to be clean. It verifies the Git blobs and disk bytes of the package initializer,
`publication.py`, `delta_publication.py`, `native_acceptance.py`, the wrapper,
and `src/marketplace_authorization.py`. It records the commit/tree, SHA-256,
Git blob ID and byte length, and checks that `PROVIDER_GRANT` is literally `None`.
Keep the printed manifest digest independently with the approved request. Do
not replace it with a digest computed from an untrusted native copy. If a
content-equivalent publication has a different commit SHA, prepare a manifest
from that exact published checkout before approving it.

Copy the selected source and manifest into the approved environment without
changing the package layout. A native Git checkout is not required: the
externally selected manifest binds the six source files. It does not attest to
all other files in an exported tree or to the Python interpreter/host. In a
fresh Python context, run the default preflight, which performs no SQL and
creates no evidence directory or workspace resource:

```python
from synthetic.native_evidence import read_json, run_reviewed_acceptance

manifest = read_json("<approved-manifest-file.json>")
preflight = run_reviewed_acceptance(
    None, manifest,
    expected_manifest_sha256="<independently-retained-manifest-sha256>",
)
assert preflight["status"] == "preflight_passed_execution_not_requested"
assert preflight["sql_calls"] == 0
```

### 2. Obtain approval for the concrete native scope

Execution needs an authorized existing Databricks Spark session, an actual
notebook/job reference, a recorded approval reference, and a new evidence
subdirectory in an explicitly approved existing user-owned filesystem folder.
The parent folder must already exist. No credentials are loaded or permissions,
compute, deployment bindings or schedules changed by this wrapper. An approval
reference is a record of separate authorization; it cannot bypass an access hold.

The approved scope must permit use of catalog `workspace`, creation of three
fresh `drugsafety360_synthetic_acceptance_<32-hex-uuid>` schemas, and creation,
readback and modification of their `source_generations` and `publication_state`
Delta tables. The same scope must allow table detail/history metadata. It does
not need provider-table access, provider grants, job modification, existing
checkpoint access or dashboard publication. Two disposable namespaces are
intentionally corrupted by the matrix and retained. There is no cleanup.

Do not execute while access is administrator-disabled or before this resource
creation and test execution receive separate approval. The audit performed no
native Databricks execution and no provider read.

### 3. Execute and retain evidence after approval

In the same fresh context, before manually importing any of the three acceptance
target modules, run:

```python
from synthetic.native_evidence import NativeEvidenceFailure

try:
    result = run_reviewed_acceptance(
        spark, manifest,
        expected_manifest_sha256="<independently-retained-manifest-sha256>",
        runtime_reference="<actual-approved-job-run-or-notebook-reference>",
        execute=True,
        approval_reference="<recorded-native-execution-approval>",
        evidence_directory="<approved-existing-parent>/<new-run-directory>",
    )
except NativeEvidenceFailure as error:
    # A result file is retained when possible; error.report is the safe fallback
    # if evidence storage also failed. Preserve it without relabeling it passed.
    failed_report = error.report
    raise
```

The wrapper refuses a preexisting output directory before touching it. It
persists an exclusive `request.json` before imports or SQL. It rejects cached
acceptance targets or another package origin, then compiles the three modules
from verified source bytes without loading `.pyc` files. Each completed import
is recorded even if a later import fails. It collects actual Python and Spark
versions plus Databricks [`current_version()`](https://docs.databricks.com/aws/en/sql/language-manual/functions/current_version)
metadata before invoking the unchanged harness. The actual run/notebook
reference remains operator-supplied and must be compared with the authorized
run record independently. The wrapper and interpreter are trusted bootstrap;
this is not signed host attestation.

The nine cases validate initial reconciliation of all seven marts, visibility
after staged failure, retry reuse and idempotency, lost-acknowledgement receipt
recovery, stale-writer fencing, audited rollback, duplicate-pointer rejection,
corrupt-generation rejection and final healthy-table Delta versions. The stale
writer is a controlled SQL-boundary interleaving, not simultaneous network load.

After the harness returns or reports failure, the wrapper reads only its
reported acceptance namespaces. It retains physical table UUIDs, Delta
versions and protocol versions for all six tables when available. Missing
metadata is explicit; a passing result requires all six records and healthy
versions matching the harness's final snapshot. Source files are checked again
before a passing result. Failures retain the partial harness/import/runtime
records and exception class without copying arbitrary exception messages.
A namespace may not exist yet after an early failure; its metadata is marked
unavailable. A result-write failure raises with an in-memory failed report.
`request.json` alone, a missing result or failed/partial evidence never meets
acceptance. Leave generated tables and evidence unchanged for diagnosis; no
`DROP`, `DELETE`, `VACUUM`, automatic retry or dashboard publication is performed.
A retry requires a fresh Python context and a new evidence directory.

### 4. Verify retained evidence offline

```bash
python -m synthetic.native_evidence verify-report \
  --manifest <approved-manifest-file.json> \
  --manifest-sha256 <independently-retained-manifest-sha256> \
  --directory <retained-run-directory>
```

This verifies the request/result pair, pinned source identities, exact nine-case
results, ordered verified imports, runtime metadata and six unique Delta table
identities. Both records must agree on the fixed generated-only resource scope,
source files, provider exclusion, execution choice and recorded references.
The retained request must be the preexecution record: no SQL calls, imports,
runtime/table results or harness result. Missing or mismatched scope and a
request that already contains execution results are refused. UTC timestamps must
order the request, harness, and individual case results. Case evidence must tie
the baseline to both failure recovery and rollback, reconcile staged and reused
generation counts, identify the two separate damaged namespaces, and tie the
last readback to the restored manifest. Contradictory failure fields or missing
SQL metadata calls fail verification. Its success means
`passed_evidence_structure_and_source_binding`;
compare the authorized native run record before accepting runtime execution.
JSON is not proof of an authentic host. No native acceptance is claimed from
an offline structural fixture.

Evidence must contain finite JSON numbers throughout, including nested case
metadata. File parsing rejects exponent overflow (`1e999`, `-1e999`) as well
as literal NaN/Infinity. Direct dictionary verification applies the same
finite-JSON boundary; finite values such as `1e308` remain valid. Retained
synthetic manifest parsing also rejects nonfinite numbers before any publication
write. Preserve rejected artifacts for diagnosis instead of deleting fields or
rewriting retained evidence to obtain a pass. This correction changes two files
in the native source manifest, so prepare a fresh manifest from the final
approved commit before preflight or any separately approved execution.

The lower-level `run_native_acceptance` remains available with its historical
interface. It records two module source-file hashes and healthy-table Delta
versions, but its supplied Git/runtime reference and cached-code identity still
require manual verification when used without this wrapper. Its first-case
failure boundary preserves completed file hashes and a safe partial report
before any SQL if source-file reading fails. It rejects invalid runtime references
before SQL and verifies positive staging counts, valid Delta versions and the
final active release against the rollback case. All nine case names are unchanged.

### Retained typed change evidence

Synthetic manifest reads validate every non-null `change_details` array before
publication or rollback can write. Records must use the existing added/removed/
revised display fields, typed string/null values and positive BIGINT counts;
association additions/removals cannot carry revision observations. Malformed
records are rejected rather than logged as a successful unchanged publication.
Absent or null legacy details retain the guarded migration path, and a valid
empty typed array remains eligible for unchanged reuse. This validation does
not repair or overwrite a retained manifest. A failed historical record needs
diagnosis and a separately reviewed recovery decision.

### December 14 acceptance checkpoint

The wrapper source/test commit is `5d22370daf35b70d6bfeb524093fc8b1c7abe70a`.
The affected generated set passed 114 cases and 37 unittest subtests, including
42 new wrapper cases. A manifest and SQL-free preflight were also executed
against that exact clean checkout, with zero SQL calls. These are local tests:
positive wrapper completion uses explicit runtime/harness report doubles, and
the real harness failure test injects a local permission failure. Native
execution and external runtime/run-record corroboration remain blocked. See
[the validation report](../VALIDATION_REPORT.md) for exact commands and evidence.

The canonical GitHub source commit `3d85b3c73cab5781473e35f98fc635b02b2c2987` and local source
`4ef0ef27a245f47ecc6c78dff66018603281ca55` have the exact same tree as that tested commit. After owner
PR132 merge, this work continues on `audit/2026-12-14-drugsafety-native-evidence`. A separate reviewer
read the new files and repeated all 42 new cases successfully. Prepare the
future approved native manifest from its selected exact published commit,
not by substituting a different commit label into the local manifest.

The local SQLite publisher requires an open staged observation before preparing
generations. It checks that the observation transitions exactly once in the
same transaction that changes reader visibility. Stored Silver and Gold JSON
must have unique properties and finite numeric values. An optional HTML
report cannot alias the SQLite database, and successful rendering replaces
the previous report atomically.

The native generated-data inventory validates candidate IDs and row limits
even without an age qualifier. A historical manifest with a missing, mismatched, or malformed release identity blocks the preview. Noncanonical stale receipt or previous-release
identities stop cleanup before any receipt update. These checks use generated
data and do not change Marketplace access.

Reviewed native source files are byte-bounded and checked against their Git sizes before loading. Runtime versions and Delta protocol evidence must fit the recorded types and ranges. Generated records preserve the declared types in core fields, and the local dashboard rejects nonfinite or duplicate retained evidence.

## Release consistency checks

The synthetic Delta reader requires a timestamped pointer and a successful receipt recorded at the same instant as its manifest. The pointer cannot predate that release or lie in the future. Activation checks the predecessor's receipt and manifest timestamps again, along with the slot and started attempt, in the MERGE source. If the evidence changes, inspect the [recovery report](SYNTHETIC_POINTER_RECOVERY.md) before retrying.

For changed inputs, the publisher verifies the replaced generation against the previous fixture before computing differences. For unchanged inputs, it rereads the entire baseline manifest before recording the result. Legacy conversion validates the generated detail rows before activation. Retained rows must agree with their recorded changes when both are present. Each association can be added, removed or revised. Revisions must name a supported field and describe different before and after counts without duplicate values.

The typed SQL reader checks uniqueness of grouping keys, requires positive counts for populated groups, and bounds component counts by each row total. Empty grouped marts and nullable substances remain supported. ADR product and reaction keys must be populated where projected. The benchmark rejects sums outside the range possible for the observed number of signed 64-bit hashes.

Before replacing the dashboard file, the pin utility checks the formatted byte size, requires an unambiguous CLI response by the deadline, and reconciles any reported chunk and column metadata with the single four-count verification row.

For native acceptance v1, both the failed staging case and the successful retry must report exactly four generations. The three baseline sources and one changed ADR generation account for all four. Each of the six Delta tables must have advanced beyond its empty creation version. The report's source descriptors must also preserve the reviewed integer byte counts. These checks detect inconsistent reports and cannot independently attest to execution.
