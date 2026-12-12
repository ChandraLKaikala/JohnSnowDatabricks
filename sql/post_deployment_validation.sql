-- Read-only checks after an authorized Bronze, Silver, Gold and Quality run.
-- Counts describe reference and annotation records. Run sections individually.

SHOW TABLES IN workspace.drugsafety360_bronze;
SHOW TABLES IN workspace.drugsafety360_silver;
SHOW TABLES IN workspace.drugsafety360_gold;
SHOW TABLES IN workspace.drugsafety360_ops;

-- Retained dashboard baseline. Run only if this legacy table exists.
-- It stays frozen until an authorized consumer cutover.
SELECT 'retained_legacy' AS gold_source, reference_rows
FROM workspace.drugsafety360_gold.executive_metrics;

-- Inspect the actual Bronze poll and technical check history.
SELECT *
FROM workspace.drugsafety360_ops.ingestion_log
ORDER BY checked_at DESC LIMIT 30;

SELECT check_name, observed, passed, run_at
FROM workspace.drugsafety360_ops.quality_check_log
ORDER BY run_at DESC LIMIT 50;

-- One inventory across all three Bronze snapshot histories. A snapshot is
-- committed only for the source named in an eligible three-source poll.
-- A legacy row can lack poll_complete because its original schema predated
-- the column. Spark resolves the JSON property to NULL in either case.
WITH poll_rows AS (
    SELECT log.poll_run_id, log.source_name, log.snapshot_id,
           COALESCE(GET_JSON_OBJECT(TO_JSON(STRUCT(log.*)), '$.poll_complete') = 'true', TRUE)
           AND COALESCE(
               log.status = 'succeeded'
               AND log.source_name IN ('adr_reference', 'chemical_annotations', 'narrative_labels')
               AND log.snapshot_id IS NOT NULL AND LENGTH(TRIM(log.snapshot_id)) > 0
               AND log.source_rows > 0 AND log.checked_at IS NOT NULL,
               FALSE
           ) AS eligible_row
    FROM workspace.drugsafety360_ops.ingestion_log AS log
    WHERE log.poll_run_id IS NOT NULL
), completed_polls AS (
    SELECT poll_run_id
    FROM poll_rows
    GROUP BY poll_run_id
    HAVING COUNT(*) = 3 AND COUNT(DISTINCT source_name) = 3 AND EVERY(eligible_row)
), committed AS (
    SELECT log.source_name, log.snapshot_id
    FROM poll_rows AS log
    LEFT SEMI JOIN completed_polls AS poll ON log.poll_run_id = poll.poll_run_id
), snapshots AS (
    SELECT 'adr_reference' AS source_name, _snapshot_id FROM workspace.drugsafety360_bronze.adr_reference_snapshots
    UNION ALL
    SELECT 'chemical_annotations', _snapshot_id FROM workspace.drugsafety360_bronze.chemical_annotations_snapshots
    UNION ALL
    SELECT 'narrative_labels', _snapshot_id FROM workspace.drugsafety360_bronze.narrative_labels_snapshots
)
SELECT snapshots.source_name, snapshots._snapshot_id, COUNT(*) AS orphan_rows
FROM snapshots
WHERE NOT EXISTS (
    SELECT 1 FROM committed
    WHERE committed.source_name = snapshots.source_name AND committed.snapshot_id = snapshots._snapshot_id
)
GROUP BY snapshots.source_name, snapshots._snapshot_id
ORDER BY snapshots.source_name, snapshots._snapshot_id;

-- Versioned publication. Run only once the first authorized release exists.
-- Read the active release once and enter it as :publication_id below, or
-- select a specific historical ID for a Gold-only inspection. The six
-- grouped-content checks and executive checks came from the release's own
-- committed Silver poll, so a newer mutable Silver table cannot skew them.
WITH active AS (
    SELECT min(release_id) AS release_id, min(sequence) AS sequence,
           min(generations) AS generations, min(poll_id) AS poll_id, min(published_at) AS published_at
    FROM workspace.drugsafety360_gold.publication_manifest
    WHERE kind = 'active' AND id = 'slot'
    HAVING count(*) = 1
), matched AS (
    SELECT min(receipt.release_id) AS release_id, min(receipt.sequence) AS sequence,
           min(receipt.generations) AS generations, min(receipt.poll_id) AS poll_id,
           min(receipt.published_at) AS published_at
    FROM active JOIN workspace.drugsafety360_gold.publication_manifest AS receipt
      ON receipt.kind = 'release' AND receipt.id = active.release_id
    HAVING count(*) = 1 AND count_if(receipt.release_id = active.release_id
        AND receipt.sequence = active.sequence AND receipt.generations = active.generations
        AND receipt.poll_id = active.poll_id AND receipt.published_at = active.published_at) = 1
)
SELECT release_id AS publication_id, sequence, poll_id, published_at
FROM matched
WHERE length(release_id) = 32 AND release_id RLIKE '^[0-9a-f]{32}$'
      AND sequence > 0 AND length(trim(poll_id)) > 0 AND published_at IS NOT NULL
      AND array_sort(json_object_keys(generations)) = array(
        'chemical_evidence_summary', 'executive_metrics', 'frequency_mix',
        'narrative_label_summary', 'product_reaction_associations',
        'product_reference_summary', 'source_flags_mix'
    )
      AND forall(map_values(from_json(generations, 'MAP<STRING,STRING>')),
                 id -> length(id) = 32 AND id RLIKE '^[0-9a-f]{32}$');

WITH release AS (
    SELECT MIN(release_id) AS publication_id, MIN(poll_id) AS poll_id, MIN(published_at) AS published_at
    FROM workspace.drugsafety360_gold.publication_manifest
    WHERE kind = 'release' AND id = :publication_id
    HAVING COUNT(*) = 1 AND COUNT_IF(release_id = :publication_id
        AND length(release_id) = 32 AND release_id RLIKE '^[0-9a-f]{32}$'
        AND sequence > 0 AND length(trim(poll_id)) > 0 AND published_at IS NOT NULL
        AND array_sort(json_object_keys(generations)) = array(
            'chemical_evidence_summary', 'executive_metrics', 'frequency_mix',
            'narrative_label_summary', 'product_reaction_associations',
            'product_reference_summary', 'source_flags_mix'
        )
        AND forall(map_values(from_json(generations, 'MAP<STRING,STRING>')),
                   id -> length(id) = 32 AND id RLIKE '^[0-9a-f]{32}$')) = 1
), latest_checks AS (
    SELECT log.check_name, log.observed, log.passed
    FROM workspace.drugsafety360_ops.quality_check_log AS log
    JOIN release ON log.candidate_release_id = release.publication_id AND log.poll_id = release.poll_id
    WHERE log.run_at = (
        SELECT MAX(candidate.run_at)
        FROM workspace.drugsafety360_ops.quality_check_log AS candidate
        JOIN release AS pinned ON candidate.candidate_release_id = pinned.publication_id
                              AND candidate.poll_id = pinned.poll_id
        WHERE candidate.run_at <= pinned.published_at
    )
), expected_checks(mart, check_name) AS (
    VALUES
        ('executive_metrics', 'single_executive_metrics_row'),
        ('executive_metrics', 'gold_executive_matches_silver'),
        ('executive_metrics', 'gold_executive_metrics_content'),
        ('product_reference_summary', 'gold_product_reference_summary_matches_silver'),
        ('product_reaction_associations', 'gold_product_reaction_associations_matches_silver'),
        ('frequency_mix', 'gold_frequency_mix_matches_silver'),
        ('source_flags_mix', 'gold_source_flags_mix_matches_silver'),
        ('chemical_evidence_summary', 'gold_chemical_evidence_summary_matches_silver'),
        ('narrative_label_summary', 'gold_narrative_label_summary_matches_silver')
)
SELECT release.publication_id, release.poll_id, expected.mart,
       COUNT(*) AS expected_checks,
       COUNT_IF(actual.evidence_rows = 1) AS unique_checks,
       COUNT_IF(actual.evidence_rows = 1 AND actual.passed_rows = 1) = COUNT(*) AS all_checks_passed
FROM release CROSS JOIN expected_checks AS expected
LEFT JOIN (
    SELECT check_name, COUNT(*) AS evidence_rows,
           COUNT_IF(passed AND observed = CASE WHEN check_name = 'single_executive_metrics_row' THEN 1 ELSE 0 END)
           AS passed_rows
    FROM latest_checks
    GROUP BY check_name
) AS actual ON actual.check_name = expected.check_name
GROUP BY release.publication_id, release.poll_id, expected.mart
ORDER BY expected.mart;

-- Inspect typed versioned Gold rows with sql/read_pinned_gold_release.sql.
