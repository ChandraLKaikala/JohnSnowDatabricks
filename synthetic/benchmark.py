"""Measure isolated generated-data publication with a bounded local workload."""

import argparse
from contextlib import closing
import json
import math
from statistics import median
from time import perf_counter

from synthetic.publication import (
    MARTS, active_manifest, connect, fingerprint, fixture, generation, generation_map, publish,
)


def benchmark(copies):
    if type(copies) is not int or not 1 <= copies <= 2000:
        raise ValueError("Select between 1 and 2000 copies of the generated fixture.")
    results = []
    expected = (("baseline", set(MARTS), True),
                ("baseline", set(), False),
                ("label-change", {"adr"}, True),
                ("label-change", set(), False))
    last_manifest = None
    last_ids = {}
    with closing(connect(":memory:")) as db:
        for scenario, expected_recomputed, expected_publication in expected:
            generated = {name: rows * copies for name, rows in fixture(scenario).items()}
            fingerprints = {source: fingerprint(rows) for source, rows in generated.items()}
            start = perf_counter()
            result = publish(db, generated)
            elapsed = perf_counter() - start
            if not math.isfinite(elapsed) or elapsed < 0:
                raise RuntimeError("Invalid synthetic publication timing.")
            active = active_manifest(db)
            ids = generation_map(active) if active else {}
            actual_rebuilds = {source for source, key in ids.items() if last_ids.get(source) != key}
            manifest = result.get("manifest")
            rebuilt = result.get("recomputed")
            if (not isinstance(manifest, str) or not manifest or not active or manifest != active["id"]
                    or actual_rebuilds != expected_recomputed
                    or any(not (candidate := generation(db, key)) or candidate["source"] != source
                           or candidate["fingerprint"] != fingerprints[source] for source, key in ids.items())
                    or not isinstance(rebuilt, list) or len(rebuilt) != len(set(rebuilt))
                    or set(rebuilt) != expected_recomputed
                    or result.get("published") is not expected_publication
                    or (manifest != last_manifest) is not expected_publication):
                raise RuntimeError("Synthetic benchmark publication violated its expected phase contract.")
            last_manifest = manifest
            last_ids = ids
            results.append({
                "scenario": scenario,
                "input_records": sum(map(len, generated.values())),
                "recomputed": result["recomputed"],
                "publication_seconds": round(elapsed, 6),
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
        if any(row["recomputed"] != samples[0]["recomputed"]
               or row["input_records"] != samples[0]["input_records"]
               or row["scenario"] != samples[0]["scenario"] for row in samples):
            raise RuntimeError("Synthetic benchmark workload or recomputation changed between repetitions.")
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
