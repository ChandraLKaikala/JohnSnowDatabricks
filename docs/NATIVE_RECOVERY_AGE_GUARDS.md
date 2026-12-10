# Native recovery and age evidence

Active and rollback manifests reject duplicate JSON keys and malformed generation maps. Immutable generation rows require all five string fields. A stale-receipt page is validated before any receipt mutation, and changed-source comparison rejects a cross-source historical generation.

The synthetic-only read-only preview accepts `minimum_age_hours=24..168`. It requires exactly one current generation and one time-travel generation with identical source, fingerprint, transform version and Silver/Gold payloads. It excludes every retained manifest reference and blocks on an open attempt, a missing or unfamiliar attempt status, or an invalid retained generation map. Missing time-travel evidence fails closed. Local Spark tests run the eligibility SQL with independent generated current and historical snapshots. Native Databricks time travel is pending acceptance. [Delta time travel syntax](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-qry-select-table-reference)

An exact historical match shows the same row existed at the requested age. An identical deletion and reinsertion can still reproduce that evidence. The preview issues no deletion, acquires no lock, and requires a separate reviewed retention and maintenance decision before any cleanup.
