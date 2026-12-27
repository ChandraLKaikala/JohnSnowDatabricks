# FDA drug label history

The history loader queries FDA-indexed human prescription and over-the-counter drug labeling documents by Structured Product Labeling effective date. It covers January 1, 2010 through the Sunday ending the most recently completed week in UTC. The current FDA index contains few records with early effective dates and does not provide a complete archive of previous label versions. The number of indexed labels can change as the FDA updates its index. Use openFDA for document analysis and follow the FDA’s guidance on medical use. [FDA Drug Labeling API](https://open.fda.gov/apis/drug/label/) · [FDA terms of service](https://open.fda.gov/terms/)

For each calendar year or partial year, the loader queries an annual breakdown by exact product type and daily counts for each matching type. Each date range has at most 366 daily buckets. The loader requires each daily sum to match the FDA’s aggregate for the same type and range and checks that the reported source index date is consistent across responses. It records an index-derived zero for every in-scope date and product type with no matching document. Zero means the FDA returned no matching records for that date and type in the queried index. A historical partition becomes a zero-filled interval only if the FDA supplies its complete, unambiguous no-matches response or a reconciled set of count buckets. The requests retrieve count buckets only. Through 2026 the loader makes at most 51 requests per run, within the FDA’s keyless limits of 240 requests per minute and 1,000 per day per IP address. [FDA query syntax](https://open.fda.gov/apis/query-syntax/) · [FDA API rate limits](https://open.fda.gov/apis/authentication/)

`workspace.drugsafety360_public_history.observations` is keyed by effective date and exact FDA product type. The publisher records the FDA index update date in `source_last_updated` and the Databricks write time in `ingested_at` when a key is first published or its count changes. These dates describe that row’s last stored change. An unchanged replay preserves the existing values. Use the refresh run history to check the last successful validation of the full date range.

```sql
SELECT year(effective_date) AS effective_year,
       product_type,
       sum(indexed_label_records) AS indexed_label_records
FROM workspace.drugsafety360_public_history.observations
GROUP BY year(effective_date), product_type
ORDER BY effective_year, product_type
```

The manual December 20, 2026 public API extraction and local Parquet readback reconciled 87,178 indexed counts across both product types. It covered January 1, 2010 through December 13, 2026 and yielded 12,382 unique day/type rows, including 4,584 with positive counts and 7,798 with zero. The FDA reported that it updated its index on December 18, 2026. This verification exercised the public endpoint and local DuckDB build.

The refresh stages the current snapshot and history in separate GitHub Actions steps. Each input can publish only after its own fetch succeeds and the triggering main revision passes validation. If a fetch fails, the other input can still publish, and the workflow reports failure for the incomplete refresh.

Before merging, the publisher checks the exact Parquet types and date-plus-product key in staging. It verifies the daily coverage for both products, at least one positive count, one nonfuture source update date, and full per-product totals that fit the dashboard's signed 64-bit sums. The fetch and publish stages each enforce the total bound. A newer stored FDA index date, duplicate match or stored key outside the incoming history stops publication before the observations table is modified. Both history dashboard queries aggregate the whole table. Preflight and readback therefore include unmatched destination rows, even those with null keys. If this check fails, inspect the extra keys and the incoming date range before retrying. The publisher does not remove those rows. The Delta update condition also prevents old index evidence from replacing newer row counts. The post-merge readback checks the committed counts, revision, digest and timestamps. An ingestion timestamp before midnight UTC on the recorded FDA index date fails readback. An unchanged replay keeps valid row provenance.

Before the Delta merge, the publisher verifies the stored history digest and revision formats, index date and ingestion timestamp. If a row needs replacement but its stored write is as recent as or newer than the incoming extraction start, the batch fails before the merge. Each matched update rechecks the write timestamp and source index date. A valid identical retry can still reconcile after a lost acknowledgement.

Use one serialized publisher. These checks do not lock the table. If a competing write is reported, stop independent writers, review the staged batch and destination, then fetch a fresh batch. Investigate malformed stored provenance separately before retrying. An index update that changes no rows leaves no newer date in the table. The comparison against stored dates cannot detect a regression from such an unchanged poll. Consult the workflow run history when checking poll timing.

The history publisher accepts only a managed Delta observations table. It validates the protected main revision before fetching. Its bounded receipt carries the revision, Parquet digest and canonical UTC fetch timestamp. Publication calculates coverage from that fetch date even if the UTC week changes between the two steps. A stale or future receipt, invalid run attempt, or invalid column contract stops before any warehouse request.

GitHub Actions carries a separate SHA-256 digest of the receipt from the history fetch step. Publication verifies this digest before parsing the receipt. Replacing both the scratch receipt and the Parquet file cannot pass this check with the original step output. These checks assume a trusted Actions runner and workflow.

The uploader rechecks the batch digest through the same open file handle it uploads. The staging path uses a canonical positive GitHub run ID and attempt.

The fetch step rejects occupied staging paths, including dangling symbolic links. The publisher reads regular receipt and Parquet files only. During the final digest check it copies the bounded Parquet bytes into a private temporary file and streams that file to the upload request. A concurrent change to shared runner scratch can no longer alter the request body after verification. Allow temporary disk space for a second copy of the batch, up to 200 MiB.
