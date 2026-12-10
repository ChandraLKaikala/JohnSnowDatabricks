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


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--publication-id", required=True)
    arguments = parser.parse_args()
    current = json.loads(DASHBOARD.read_text(encoding="utf-8"))
    updated = pin_definition(current, arguments.publication_id)
    DASHBOARD.write_text(json.dumps(updated, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
