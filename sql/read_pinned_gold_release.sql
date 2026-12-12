-- After an authorized release only. Resolve the active ID once, then pass
-- the same publication_id explicitly to every dashboard dataset or notebook query.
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

-- Executive metrics has exactly one validated row, even when it counts zero
-- references. Missing or ambiguous generation data returns status and null
-- metrics. No row means publication identity or receipt validation failed.
WITH candidate AS (
    SELECT min(release_id) AS release_id, min(sequence) AS sequence,
           min(generations) AS generations, min(poll_id) AS poll_id, min(published_at) AS published_at
    FROM workspace.drugsafety360_gold.publication_manifest
    WHERE kind = 'release' AND id = :publication_id
    HAVING count(*) = 1
), release AS (
    SELECT release_id, generations, poll_id, published_at
    FROM candidate
    WHERE release_id = :publication_id AND length(release_id) = 32 AND release_id RLIKE '^[0-9a-f]{32}$'
      AND sequence > 0 AND length(trim(poll_id)) > 0 AND published_at IS NOT NULL
      AND array_sort(json_object_keys(generations)) = array(
        'chemical_evidence_summary', 'executive_metrics', 'frequency_mix',
        'narrative_label_summary', 'product_reaction_associations',
        'product_reference_summary', 'source_flags_mix'
    )
      AND forall(map_values(from_json(generations, 'MAP<STRING,STRING>')),
                 id -> length(id) = 32 AND id RLIKE '^[0-9a-f]{32}$')
), counted AS (
    SELECT release.release_id, get_json_object(release.generations, '$.executive_metrics') AS generation_id,
           count(mart._publication_generation_id) AS row_count,
           first(struct(mart.reference_rows, mart.distinct_products, mart.distinct_substances,
                        mart.distinct_reaction_terms, mart.distinct_meddra_pt_codes, mart.class_warning_rows,
                        mart.clinical_trial_tagged_rows, mart.postmarketing_tagged_rows, mart.computed_at)) AS metrics
    FROM release
    LEFT JOIN workspace.drugsafety360_gold.executive_metrics_generations AS mart
      ON mart._publication_generation_id = get_json_object(release.generations, '$.executive_metrics')
    GROUP BY release.release_id, release.generations
), verified AS (
    SELECT release_id AS publication_id, generation_id,
           CASE row_count WHEN 0 THEN 'GENERATION_MISSING' WHEN 1 THEN 'VERIFIED'
                          ELSE 'GENERATION_AMBIGUOUS' END AS generation_status,
           CASE WHEN row_count = 1 THEN metrics END AS metrics
    FROM counted
)
SELECT publication_id, generation_id, generation_status, metrics.*
FROM verified;

-- Authorized quality review for the same activated release. Ignore later
-- unchanged polls and candidate successes without an immutable release receipt.
WITH candidate AS (
    SELECT min(release_id) AS release_id, min(sequence) AS sequence,
           min(generations) AS generations, min(poll_id) AS poll_id, min(published_at) AS published_at
    FROM workspace.drugsafety360_gold.publication_manifest
    WHERE kind = 'release' AND id = :publication_id
    HAVING count(*) = 1
), release AS (
    SELECT release_id, generations, poll_id, published_at
    FROM candidate
    WHERE release_id = :publication_id AND length(release_id) = 32 AND release_id RLIKE '^[0-9a-f]{32}$'
      AND sequence > 0 AND length(trim(poll_id)) > 0 AND published_at IS NOT NULL
      AND array_sort(json_object_keys(generations)) = array(
        'chemical_evidence_summary', 'executive_metrics', 'frequency_mix',
        'narrative_label_summary', 'product_reaction_associations',
        'product_reference_summary', 'source_flags_mix'
    )
      AND forall(map_values(from_json(generations, 'MAP<STRING,STRING>')),
                 id -> length(id) = 32 AND id RLIKE '^[0-9a-f]{32}$')
), checks AS (
    SELECT log.*, max(log.run_at) OVER () AS latest_validation_at
    FROM release JOIN workspace.drugsafety360_ops.quality_check_log AS log
      ON log.candidate_release_id = release.release_id AND log.poll_id = release.poll_id
    WHERE log.run_at <= release.published_at
)
SELECT poll_id, check_name, observed, passed, run_at
FROM checks
WHERE run_at = latest_validation_at
ORDER BY check_name;
