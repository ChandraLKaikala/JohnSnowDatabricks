-- DrugSafety360 — Delta maintenance (manual use)
-- Compact and clean up every owned Bronze, Silver and Gold table in
-- workspace.drugsafety360_*, retaining 7 days of history. Housekeeping
-- only: no rows, schemas, snapshot IDs or quality results change. Never run
-- against the Marketplace source catalog or any other project's tables.
-- Provider authorization is mandatory. Verify all pinned readers, rollback windows and
-- concurrent writers before any VACUUM; the notebook skips physical cleanup by default.
-- Run after a successful Bronze -> Silver -> Gold -> Quality job run, or run
-- src/05_maintenance.py as the job's maintenance task instead.

OPTIMIZE workspace.drugsafety360_bronze.adr_reference_snapshots;
VACUUM workspace.drugsafety360_bronze.adr_reference_snapshots RETAIN 168 HOURS;
OPTIMIZE workspace.drugsafety360_bronze.chemical_annotations_snapshots;
VACUUM workspace.drugsafety360_bronze.chemical_annotations_snapshots RETAIN 168 HOURS;
OPTIMIZE workspace.drugsafety360_bronze.narrative_labels_snapshots;
VACUUM workspace.drugsafety360_bronze.narrative_labels_snapshots RETAIN 168 HOURS;

OPTIMIZE workspace.drugsafety360_silver.adr_reference_current;
VACUUM workspace.drugsafety360_silver.adr_reference_current RETAIN 168 HOURS;
OPTIMIZE workspace.drugsafety360_silver.adr_reference_quarantine;
VACUUM workspace.drugsafety360_silver.adr_reference_quarantine RETAIN 168 HOURS;
OPTIMIZE workspace.drugsafety360_silver.chemical_evidence_current;
VACUUM workspace.drugsafety360_silver.chemical_evidence_current RETAIN 168 HOURS;
OPTIMIZE workspace.drugsafety360_silver.narrative_labels_current;
VACUUM workspace.drugsafety360_silver.narrative_labels_current RETAIN 168 HOURS;

OPTIMIZE workspace.drugsafety360_gold.executive_metrics;
VACUUM workspace.drugsafety360_gold.executive_metrics RETAIN 168 HOURS;
OPTIMIZE workspace.drugsafety360_gold.product_reference_summary;
VACUUM workspace.drugsafety360_gold.product_reference_summary RETAIN 168 HOURS;
OPTIMIZE workspace.drugsafety360_gold.product_reaction_associations;
VACUUM workspace.drugsafety360_gold.product_reaction_associations RETAIN 168 HOURS;
OPTIMIZE workspace.drugsafety360_gold.frequency_mix;
VACUUM workspace.drugsafety360_gold.frequency_mix RETAIN 168 HOURS;
OPTIMIZE workspace.drugsafety360_gold.source_flags_mix;
VACUUM workspace.drugsafety360_gold.source_flags_mix RETAIN 168 HOURS;
OPTIMIZE workspace.drugsafety360_gold.chemical_evidence_summary;
VACUUM workspace.drugsafety360_gold.chemical_evidence_summary RETAIN 168 HOURS;
OPTIMIZE workspace.drugsafety360_gold.narrative_label_summary;
VACUUM workspace.drugsafety360_gold.narrative_label_summary RETAIN 168 HOURS;
