-- After an authorized release only. Read the ID once, then pass the same
-- publication_id explicitly to each dashboard dataset or notebook query.
SELECT release_id AS publication_id, sequence, poll_id, published_at
FROM workspace.drugsafety360_gold.publication_manifest
WHERE kind = 'active' AND id = 'slot';

-- Example typed mart query. Change both the table suffix and JSON member
-- when configuring another mart. A release ID is never implicitly refreshed.
SELECT generation.* EXCEPT (_publication_generation_id)
FROM workspace.drugsafety360_gold.executive_metrics_generations AS generation
JOIN workspace.drugsafety360_gold.publication_manifest AS release
  ON generation._publication_generation_id =
     get_json_object(release.generations, '$.executive_metrics')
WHERE release.kind = 'release' AND release.id = :publication_id;


-- Authorized quality review for the same pinned release. Subsequent
-- unchanged polls can contribute additional checks to that release.
SELECT poll_id, check_name, observed, passed, run_at
FROM workspace.drugsafety360_ops.quality_check_log
WHERE candidate_release_id = :publication_id
ORDER BY run_at DESC, check_name;
