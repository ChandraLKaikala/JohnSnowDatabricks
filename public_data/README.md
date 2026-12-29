# Public FDA drug label observations

DrugSafety360 uses the U.S. Food and Drug Administration’s openFDA Drug Labeling API to track indexed human prescription and over-the-counter drug label documents by their Structured Product Labeling effective date. The public query requires no API key or Marketplace grant. [FDA endpoint documentation](https://open.fda.gov/apis/drug/label/) · [API terms](https://open.fda.gov/terms/) · [Data license](https://open.fda.gov/license/)

The refresh queries the 12 most recent completed Monday–Sunday weeks in UTC. One request retrieves FDA’s counts by effective date. A second request samples up to five of the most recent matching documents, checks that the FDA index update date agrees across requests, and verifies the first-page metadata, the human product type of each sampled document, and the exact number of sampled documents per effective date implied by the daily counts. The FDA result total must also equal the sum of those counts. The sample retains the effective date, document ID, set ID, version, and two section-presence flags. The stored rows exclude label text, brand names, and patient data. A refresh that cannot validate the two responses fails.

Gold sums the FDA’s daily counts by effective week. `indexed_label_records` counts documents found in the FDA index at refresh time. `effective_days` counts dates with at least one matching indexed document. Weeks without matching dates have no row. The requested window (`coverage_start`, `coverage_end`), FDA’s index update date (`source_last_updated`), and the pipeline observation time (`observed_at`) describe different aspects of freshness. The dashboard’s **Snapshot first seen** timestamp belongs to the current stored window. A successful unchanged replay leaves it intact. Check the [Actions run history](https://github.com/ChandraLKaikala/JohnSnowDatabricks/actions/workflows/public-source-ingestion.yml) for the last refresh attempt. If Gold is empty, mixes window or observation identities, repeats a week or lacks valid counts, both dashboard queries return no rows. Treat missing output as unavailable evidence and inspect Gold before use. Counts may change when the FDA updates its index. Dates in the current partial week and future effective dates fall outside the requested window. The five metadata examples are kept in Silver, and the weekly counts use the FDA’s aggregate response.

These counts describe labeling documents. The source cannot establish adverse event rates, causality, product utilization, or treatment recommendations. openFDA advises against using the API to make medical care decisions. [FDA usage guidance](https://open.fda.gov/apis/drug/label/)

The [refresh workflow](../.github/workflows/public-source-ingestion.yml) runs the [public refresh script](refresh.py). The December 20, 2026 public API check covered September 21 through December 13, 2026. The FDA reported an index update date of December 18 and 10,955 matching documents across 84 date buckets. The response included five metadata examples. This check was a manual API and local transformation check.

## Refresh and recovery

The [public refresh](../.github/workflows/public-source-ingestion.yml) runs Mondays at 12:47 UTC and supports a manual dispatch on a validated main commit. GitHub fetches an allowlisted public endpoint without Databricks credentials. The protected publish step binds the validated records as SQL parameters on the existing Free Edition serverless warehouse. This avoids reliance on outbound internet access from Databricks. Refreshes depend on upstream availability, Actions scheduling and compute quotas.

A successful refresh adds one content-identified window to the managed Delta table `workspace.drugsafety360_public.snapshots` if the content differs from the current window. The three views in that schema expose only the latest accepted window. Bronze expands the records, Silver applies types and Gold supplies the [dashboard draft](fda_labels.lvdash.json). Open it in the synchronized Databricks Git folder and select the existing serverless warehouse. The draft stays private to existing authorized viewers.

The refresh checks all three projections before inserting and reads back the payload digest and row counts afterward. The bootstrap requires the existing snapshot object to be a managed Delta table and the three projections to be views with the expected definition markers and reviewed SQL. Warehouse readback rejects displaced statement IDs, missing row or chunk counts, external results, unknown statement states, and inconsistent inline rows or column counts. The API may acknowledge a write without row metadata or return a zero-column schema with no column list. The publisher accepts these acknowledgements only for explicitly write-only statements. The workflow still checks the committed results through independent reads. Public JSON parsing rejects numbers that overflow to infinity. An unchanged replay keeps the previous observation time and originating commit. The readback validates that metadata and rejects competing records at the latest observation time before reporting success. On a failed readback, inspect the warehouse statement and latest snapshot before retrying the workflow. The job serializes publishers. Do not run concurrent independent writers. The deployment lock also prevents new scheduled refreshes. To recover an older definition or window, review the retained snapshot and restore the selected contract through a tested PR. No automatic purge or migration of existing objects runs here.

The fetch step records the SHA-256 digest of the exact staged JSON as an Actions output. The publish step compares the bytes it reads with that output. It rejects a missing or mismatched digest, including changes that still pass the field checks. A snapshot must have a canonical UTC observation time. Gold must cover exactly the number of distinct ISO weeks with daily evidence. On replay, the stored observation cannot predate the index update or claim another commit for the same fetch instant.

The publish step independently rechecks the staged JSON before accessing the
warehouse. Only the reviewed count and label metadata fields are accepted. It
reconciles exact business keys, dates, one FDA index update, and the bounded
label samples with the corresponding daily counts. An older FDA index cannot
replace the currently exposed index. The published receipt also verifies the
stored FDA source name and endpoint against the reviewed source contract.

```sql
SELECT observed_at, source_name, snapshot_id, source_revision
FROM workspace.drugsafety360_public.snapshots
ORDER BY observed_at DESC LIMIT 5
```

### SQL result integrity

The refresh reads at most 20 inline JSON rows per verification query. It rejects inconsistent column positions, row widths and chunk metadata before using results as publication evidence. A successful empty query can return zero chunks.

The HTTP reader checks any supplied content length against the actual response bytes, including a no-match response used to populate a year with zero counts. The manifest total, manifest chunk size and inline result byte count must agree whenever present. Negative and noninteger byte counts are rejected. An openFDA error invalidates the response even if results are also present. The SQL publisher rejects a successful status accompanied by an error or received after the polling deadline. A late acknowledgement may still correspond to a committed write. Inspect the statement before retrying.

Snapshot readback limits Gold to the twelve requested weeks and requires the originating observation to fall after the final covered Sunday in UTC. The staging reader accepts regular files and rejects symbolic links. See [public history](HISTORY.md) for the Parquet upload checks.

### Table widget compatibility

The dashboard files use the Databricks AI/BI version 2 table specification. Each column binds its query field and display label. Review the [Databricks Labs Lakeview model](https://github.com/databrickslabs/lsql/blob/main/src/databricks/labs/lsql/lakeview/model.py) before adding legacy rendering options. After sync, check table rendering separately from SQL results and published dashboard access.

Keep each text widget line in its own JSON array entry, including blank lines. Databricks splits embedded newlines on export, which can otherwise block Git folder updates even when the displayed text matches.

Preserve the exported page key order as well. Databricks writes layout before pageType and layoutVersion. Git compares the serialized bytes even when two definitions parse to identical JSON.

Open `fda_labels` for both the **Current** and **History** tabs. The standalone `fda_label_history` dashboard retains its existing links. Both history views use the same archive queries.
