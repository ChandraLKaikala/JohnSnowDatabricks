"""Generate a read-only, release-pinned typed Gold query for generated fixtures."""

import argparse

from synthetic.publication import MARTS, SCENARIOS

MART_SCHEMAS = {
    "executive_metrics": (
        "reference_rows BIGINT, distinct_product BIGINT, distinct_substance BIGINT, "
        "distinct_reaction BIGINT, distinct_pt BIGINT, warning_rows BIGINT, "
        "trial_rows BIGINT, postmarketing_rows BIGINT"
    ),
    "product_reference_summary": (
        "product STRING, substance STRING, reference_rows BIGINT, "
        "unique_reactions BIGINT, unique_pt BIGINT"
    ),
    "product_reaction_associations": (
        "product STRING, substance STRING, reaction STRING, term STRING, "
        "pt STRING, soc STRING, reference_rows BIGINT"
    ),
    "frequency_mix": "frequency STRING, reference_rows BIGINT",
    "source_flags_mix": "warning BOOLEAN, trial BOOLEAN, postmarketing BOOLEAN, reference_rows BIGINT",
    "chemical_evidence_summary": (
        "annotated STRING, verified STRING, ambiguous BOOLEAN, "
        "annotation_rows BIGINT, chemicals BIGINT, diseases BIGINT"
    ),
    "narrative_label_summary": "relation STRING, description STRING, ambiguous BOOLEAN, annotation_rows BIGINT",
}
SOURCE_BY_MART = {mart: source for source, marts in MARTS.items() for mart in marts}


def mart_query(mart):
    """Return one SELECT bound to a named publication_id string parameter."""
    if type(mart) is not str or mart not in MART_SCHEMAS:
        raise ValueError("Select one of the seven synthetic Gold marts.")
    source = SOURCE_BY_MART[mart]
    expected_sources = ", ".join(f"'{name}'" for name in sorted(MARTS))
    schema = MART_SCHEMAS[mart]
    count_columns = [item.removesuffix(" BIGINT") for item in schema.split(", ") if item.endswith(" BIGINT")]
    total = "reference_rows" if source == "adr" else "annotation_rows"
    invalid = [f"row.{field} IS NULL OR row.{field} < 0" for field in count_columns]
    invalid.extend(f"row.{field} > row.{total}" for field in count_columns if field != total)
    # Each non-executive row comes from one nonempty group of Silver rows.
    keys = [item.split()[0] for item in schema.split(", ") if not item.endswith(" BIGINT")]
    if keys:
        invalid.append(f"row.{total} = 0")
        for key in keys:
            if key in ("product", "reaction"):
                invalid.append(f"row.{key} IS NULL OR length(trim(row.{key})) = 0")
    invalid_row = " OR ".join(invalid)
    scenarios = ", ".join(f"'{name}'" for name in SCENARIOS)
    if keys:
        group_key = ", ".join(f"entry.{key}" for key in keys)
        mart_shape = f"size(array_distinct(transform(mart_rows, entry -> struct({group_key})))) <> size(mart_rows)"
    else:
        mart_shape = "size(mart_rows) <> 1"
    return f"""WITH release AS (
    SELECT first(payload) AS payload, first(recorded_at) AS recorded_at
    FROM workspace.drugsafety360_synthetic.publication_state
    WHERE kind = 'manifest' AND (id = :publication_id OR manifest_id = :publication_id)
      AND length(:publication_id) = 32 AND :publication_id RLIKE '^[0-9a-f]{{32}}$'
    HAVING count(*) = 1 AND count_if(id = :publication_id AND manifest_id = id
        AND recorded_at IS NOT NULL AND recorded_at <= current_timestamp()) = 1
), receipt AS (
    SELECT first(get_json_object(payload, '$.scenario')) AS scenario, first(recorded_at) AS recorded_at
    FROM workspace.drugsafety360_synthetic.publication_state
    WHERE kind = 'attempt' AND manifest_id = :publication_id
      AND get_json_object(payload, '$.status') = 'published'
    HAVING count(*) = 1 AND count_if(recorded_at IS NOT NULL AND length(id) = 32
        AND id RLIKE '^[0-9a-f]{{32}}$') = 1
), manifest AS (
    SELECT from_json(get_json_object(release.payload, '$.generations'),
                     'MAP<STRING,STRING>', map('mode','FAILFAST')) AS generations
    FROM release CROSS JOIN receipt
    WHERE receipt.scenario = get_json_object(release.payload, '$.scenario')
      AND receipt.scenario IN ({scenarios})
      AND receipt.recorded_at = release.recorded_at
), projected AS (
    SELECT first(generation.source) AS source, first(generation.gold_rows) AS gold_rows
    FROM manifest
    JOIN workspace.drugsafety360_synthetic.source_generations AS generation
      ON generation.id = element_at(manifest.generations, '{source}')
    WHERE array_sort(map_keys(manifest.generations)) = array({expected_sources})
      AND size(array_distinct(map_values(manifest.generations))) = {len(MARTS)}
      AND forall(map_values(manifest.generations), id -> length(id) = 64 AND id RLIKE '^[0-9a-f]{{64}}$')
    HAVING count(*) = 1
), decoded AS (
    SELECT from_json(get_json_object(gold_rows, '$.{mart}'),
                     'ARRAY<STRUCT<{schema}>>', map('mode','FAILFAST')) AS mart_rows
    FROM projected
    WHERE source = '{source}'
)
SELECT inline(CASE WHEN mart_rows IS NULL OR {mart_shape}
                       OR exists(mart_rows, row -> row IS NULL OR {invalid_row})
                   THEN raise_error('Invalid synthetic Gold mart evidence')
                   ELSE mart_rows END)
FROM decoded
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mart", choices=sorted(MART_SCHEMAS))
    print(mart_query(parser.parse_args().mart), end="")


if __name__ == "__main__":
    main()
