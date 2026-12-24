# Physical maintenance and source preflight

Maintenance now inventories the actual immutable Gold generation tables, not the logical consumer names. The notebook and manual read-only SQL agree on all 14 physical tables; the publication manifest and Ops audit logs are intentionally excluded. Exact owned names, distinct inventory entries, explicit booleans, timezone-aware maintenance windows, integer file/byte metadata, internally consistent empty-table metadata and stable Delta table IDs are required. Spark session configuration occurs only after the provider hold and maintenance window checks. Recheck table identity and compaction thresholds before mutations; this does not provide an atomic cross-table writer lock.

If two inventory entries report the same [Delta table ID](https://docs.databricks.com/aws/en/delta/table-details), maintenance stops before the first OPTIMIZE or VACUUM. Review the registered names and locations with the read-only [maintenance inventory](../sql/maintenance.sql). Resolve the discrepancy before retrying. Do not drop either table or delete any generation to resolve an identity conflict.

Preflight validates all declared source identifiers and field contracts before opening tables, rejects ambiguous case-insensitive column names, and rejects impossible count evidence. The provider grant remains unset. The daily authorization check skips provider processing and maintenance. Compaction still needs provider authorization and live acceptance; VACUUM additionally requires explicit consumer-retention approval.

The notebook accepts the literal widget values `true` and `false` only.
A physical file inventory must pair zero files with zero bytes or a positive
file count with positive bytes. Optional exact row counts also recheck the
table identity before scanning.

Compaction and vacuum are counted as complete only after their Spark command results finish. The vacuum action does not collect deleted file paths on the driver.
