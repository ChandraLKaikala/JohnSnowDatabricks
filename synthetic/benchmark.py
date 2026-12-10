"""Measure isolated generated-data publication with a bounded local workload."""

import argparse
from contextlib import closing
import json
from time import perf_counter

from synthetic.publication import connect, fixture, publish


def benchmark(copies):
    if type(copies) is not int or not 1 <= copies <= 2000:
        raise ValueError("Select between 1 and 2000 copies of the generated fixture.")
    results = []
    with closing(connect(":memory:")) as db:
        for scenario in ("baseline", "baseline", "label-change", "label-change"):
            generated = {name: rows * copies for name, rows in fixture(scenario).items()}
            start = perf_counter()
            result = publish(db, generated)
            results.append({
                "scenario": scenario,
                "input_records": sum(map(len, generated.values())),
                "recomputed": result["recomputed"],
                "publication_seconds": round(perf_counter() - start, 6),
            })
    return results


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--copies", type=int, default=1000)
    print(json.dumps(benchmark(parser.parse_args().copies), indent=2))
