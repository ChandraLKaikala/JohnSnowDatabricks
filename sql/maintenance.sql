-- DrugSafety360 — read-only Delta maintenance inventory.
-- No executable OPTIMIZE, VACUUM or DELETE. Provider authorization and
-- explicit consumer retention review are required before any mutation.
-- Run only against the adopted owned tables, never the provider catalog.
-- The authorized scheduled notebook is the maintenance entry point.

DESCRIBE DETAIL workspace.drugsafety360_bronze.adr_reference_snapshots;
DESCRIBE DETAIL workspace.drugsafety360_bronze.chemical_annotations_snapshots;
DESCRIBE DETAIL workspace.drugsafety360_bronze.narrative_labels_snapshots;
DESCRIBE DETAIL workspace.drugsafety360_silver.adr_reference_current;
DESCRIBE DETAIL workspace.drugsafety360_silver.adr_reference_quarantine;
DESCRIBE DETAIL workspace.drugsafety360_silver.chemical_evidence_current;
DESCRIBE DETAIL workspace.drugsafety360_silver.narrative_labels_current;
DESCRIBE DETAIL workspace.drugsafety360_gold.executive_metrics_generations;
DESCRIBE DETAIL workspace.drugsafety360_gold.product_reference_summary_generations;
DESCRIBE DETAIL workspace.drugsafety360_gold.product_reaction_associations_generations;
DESCRIBE DETAIL workspace.drugsafety360_gold.frequency_mix_generations;
DESCRIBE DETAIL workspace.drugsafety360_gold.source_flags_mix_generations;
DESCRIBE DETAIL workspace.drugsafety360_gold.chemical_evidence_summary_generations;
DESCRIBE DETAIL workspace.drugsafety360_gold.narrative_label_summary_generations;
