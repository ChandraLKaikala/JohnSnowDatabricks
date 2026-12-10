"""Update the reviewed synthetic dashboard definition to pin one release."""

import argparse
import json
from pathlib import Path
import re

DASHBOARD = Path(__file__).with_name("change_intelligence.lvdash.json")
RELEASE_MARKER = re.compile(r"\bmanifest\.id = '[0-9a-f]{32}'")
PINNED_DATASETS = {"publication", "attempts", "change_details"}


def pin_definition(definition, release_id):
    if not re.fullmatch("[0-9a-f]{32}", release_id):
        raise ValueError("Provide the 32-character lowercase hex ID of one validated synthetic publication.")
    datasets = definition["datasets"]
    if {dataset["name"] for dataset in datasets} != PINNED_DATASETS or len(datasets) != len(PINNED_DATASETS):
        raise ValueError("Expected exactly the three synthetic release datasets.")

    for dataset in datasets:
        query = "".join(dataset["queryLines"])
        pinned, count = RELEASE_MARKER.subn(f"manifest.id = '{release_id}'", query)
        if count != 1:
            raise ValueError(f"Expected one historical release predicate in {dataset['name']}.")
        dataset["queryLines"] = [pinned]
    return definition


def verify_publication(release_id, execute):
    """Require exactly one manifest and one published attempt in the synthetic table."""
    if not re.fullmatch("[0-9a-f]{32}", release_id):
        raise ValueError("Invalid synthetic publication ID.")
    statement = f"""
        SELECT COUNT_IF(kind = 'manifest' AND id = '{release_id}') AS manifest_count,
               COUNT_IF(kind = 'attempt' AND manifest_id = '{release_id}'
                        AND get_json_object(payload, '$.status') = 'published') AS receipt_count
        FROM workspace.drugsafety360_synthetic.publication_state
        WHERE (kind = 'manifest' AND id = '{release_id}')
           OR (kind = 'attempt' AND manifest_id = '{release_id}')
    """
    rows = execute(statement)
    if rows is None or len(rows) != 1 or len(rows[0]) != 2:
        raise RuntimeError("Synthetic release verification returned an unexpected result.")
    if tuple(str(value) for value in rows[0]) != ("1", "1"):
        raise RuntimeError("Synthetic release requires exactly one manifest and published receipt.")


def write_verified_definition(path, release_id, execute):
    current = json.loads(path.read_text(encoding="utf-8"))
    updated = pin_definition(current, release_id)
    verify_publication(release_id, execute)
    path.write_text(json.dumps(updated, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")


def warehouse_executor(warehouse_id):
    """Use only the explicitly selected existing warehouse, never provision resources."""
    if not re.fullmatch("[A-Za-z0-9_-]{1,128}", warehouse_id):
        raise ValueError("Invalid existing warehouse ID.")
    from databricks.sdk import WorkspaceClient
    from databricks.sdk.service.sql import ExecuteStatementRequestOnWaitTimeout

    client = WorkspaceClient()

    def execute(statement):
        response = client.statement_execution.execute_statement(
            warehouse_id=warehouse_id,
            statement=statement,
            wait_timeout="50s",
            on_wait_timeout=ExecuteStatementRequestOnWaitTimeout.CANCEL,
        )
        state = getattr(response.status.state, "value", response.status.state)
        if state != "SUCCEEDED" or response.result is None:
            raise RuntimeError("Synthetic release verification did not succeed.")
        return response.result.data_array
    return execute


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--publication-id", required=True)
    parser.add_argument("--warehouse-id", required=True, help="Existing SQL warehouse ID")
    arguments = parser.parse_args()
    write_verified_definition(DASHBOARD, arguments.publication_id,
                              warehouse_executor(arguments.warehouse_id))
