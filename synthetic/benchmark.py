"""Measure isolated generated-data publication with a bounded local workload."""

import argparse
from contextlib import closing
import json
from statistics import median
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


def repeated_benchmark(copies, repeats):
    if type(repeats) is not int or not 2 <= repeats <= 5:
        raise ValueError("Select two through five independent benchmark repetitions.")
    if type(copies) is not int or not 1 <= copies <= 2000 or copies * repeats > 5000:
        raise ValueError("Combined benchmark copies must not exceed 5000.")
    runs = [benchmark(copies) for _ in range(repeats)]
    phases = ("initial", "unchanged_baseline", "changed", "unchanged_changed")
    summary = []
    for index, phase in enumerate(phases):
        samples = [run[index] for run in runs]
        durations = [row["publication_seconds"] for row in samples]
        if any(row["recomputed"] != samples[0]["recomputed"] for row in samples):
            raise RuntimeError("Synthetic benchmark recomputation behavior changed between repetitions.")
        summary.append({"phase":phase,"input_records":samples[0]["input_records"],
                        "recomputed":samples[0]["recomputed"],"repetitions":repeats,
                        "median_seconds":median(durations),"min_seconds":min(durations),
                        "max_seconds":max(durations),"samples_seconds":durations})
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--copies", type=int, default=1000)
    parser.add_argument("--repeats", type=int, default=1)
    args = parser.parse_args()
    result = benchmark(args.copies) if args.repeats == 1 else repeated_benchmark(args.copies, args.repeats)
    print(json.dumps(result, indent=2))
