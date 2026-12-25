# Native recovery and age evidence

Before opening a rollback attempt, the native synthetic runner verifies that the retained manifest identifies itself and that its only successful receipt has a valid attempt ID, a timestamp and the same generated scenario. Generated Spark exercised the exact historical SELECT. Malformed evidence cannot open an attempt, and a complete target still restores seven validated marts. Databricks-native rollback verification of this revision remains pending.

Active and rollback manifests reject duplicate JSON keys and malformed generation maps. Immutable generation rows require all five string fields. A stale-receipt page is validated before any receipt mutation, and changed-source comparison rejects a cross-source historical generation.

Non-null typed change-detail arrays also require valid added/removed/revised
records and positive BIGINT observation counts. Invalid rows fail during the
manifest read, before a new attempt or publication write. Valid empty arrays
and legacy absent/null arrays retain their existing reuse/migration behavior.
Generated regressions cover malformed rows and all built-in scenarios; this
does not establish native Delta acceptance or authorize historical repair.

The synthetic-only read-only preview accepts `minimum_age_hours=24..168`. It requires exactly one current generation and one time-travel generation with identical source, fingerprint, transform version and Silver/Gold payloads. It excludes every retained manifest reference and blocks on an open attempt, a missing or unfamiliar attempt status, or an invalid retained generation map. Missing time-travel evidence fails closed. Local Spark tests run the eligibility SQL with independent generated current and historical snapshots. Native Databricks time travel is pending acceptance. [Delta time travel syntax](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-qry-select-table-reference)

The preview reads the latest generation-table commit with
`DESCRIBE HISTORY ... LIMIT 1` and freezes the cutoff from the SQL server
clock. If the latest commit is at or before that cutoff, the preview reads
its exact `VERSION AS OF`. This avoids asking Delta for a timestamp newer
than an idle table's last commit. For a more recent commit it uses
`TIMESTAMP AS OF` at the frozen cutoff. An unavailable historical snapshot
stops the query. After either read, the latest version and commit instant must
still match, including for an empty result.

An exact historical match shows the same row existed at the requested age. An identical deletion and reinsertion can still reproduce that evidence. The preview issues no deletion, acquires no lock, and requires a separate reviewed retention and maintenance decision before any cleanup.
