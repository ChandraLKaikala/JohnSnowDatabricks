"""Measure release-pinned synthetic Gold reads without persisting data."""

from decimal import Decimal
import math
import re
from statistics import median
from time import perf_counter

from synthetic.dashboard_pin import validate_release_id
from synthetic.typed_gold_readback import MART_SCHEMAS, mart_query


def signature_query(mart):
    """Return at most one aggregate row per measured mart."""
    return f"""SELECT
    count(*) AS row_count,
    sum(CAST(xxhash64(payload) AS DECIMAL(38,0))) AS hash_sum,
    bit_xor(xxhash64('drugsafety_readback', payload)) AS hash_xor
FROM (
    SELECT to_json(struct(detail.*), map('ignoreNullFields', 'false')) AS payload
    FROM ({mart_query(mart).strip()}) AS detail
) fingerprints
"""


def signature(rows):
    if (not isinstance(rows, (list, tuple)) or len(rows) != 1
            or not isinstance(rows[0], (list, tuple)) or len(rows[0]) != 3):
        raise RuntimeError("Expected one synthetic readback signature row.")
    values = []
    for value in rows[0]:
        if type(value) not in (int, str, Decimal) or not re.fullmatch(r"(?:0|-?[1-9][0-9]{0,37})", str(value)):
            raise RuntimeError("Incomplete or invalid synthetic readback signature.")
        values.append(int(value))
    if values[0] > 2**63 - 1 or not -2**63 <= values[2] <= 2**63 - 1:
        raise RuntimeError("Synthetic readback signature exceeds its BIGINT range.")
    if values[0] <= 0:
        raise RuntimeError("Benchmark requires a release with nonempty validated synthetic marts.")
    if not -(2**63) * values[0] <= values[1] <= (2**63 - 1) * values[0]:
        raise RuntimeError("Synthetic readback signature sum is impossible for the reported row count.")
    return tuple(values)


def benchmark_readback(run_sql, release_id, *, runtime_reference, repeats=3):
    """Collect two to five comparable samples per mart on a caller-selected runtime."""
    validate_release_id(release_id)
    if type(repeats) is not int or not 2 <= repeats <= 5:
        raise ValueError("Select two through five readback repetitions.")
    if not isinstance(runtime_reference, str) or not re.fullmatch(
        r"(?:warehouse|spark):[A-Za-z0-9_.-]{1,100}", runtime_reference
    ):
        raise ValueError("Supply a warehouse:<id> or spark:<runtime> reference.")

    signatures = {}
    queries = {mart: signature_query(mart) for mart in MART_SCHEMAS}
    timings = {mart: [] for mart in queries}
    for _ in range(repeats):
        for mart, query in queries.items():
            start = perf_counter()
            rows = run_sql(query, {"publication_id": release_id})
            elapsed = perf_counter() - start
            if not math.isfinite(elapsed) or elapsed < 0:
                raise RuntimeError("Invalid synthetic readback timing.")
            observed = signature(rows)
            if mart == "executive_metrics" and observed[0] != 1:
                raise RuntimeError("Expected one synthetic executive metrics row.")
            if signatures.setdefault(mart, observed) != observed:
                raise RuntimeError(f"Synthetic readback results changed between samples for {mart}.")
            timings[mart].append(round(elapsed, 6))
    return {
        "release_id": release_id,
        "runtime_reference": runtime_reference,
        "repetitions": repeats,
        "marts": {
            mart: {
                "row_count": signatures[mart][0],
                "hash_sum": str(signatures[mart][1]),
                "hash_xor": str(signatures[mart][2]),
                "median_seconds": median(samples),
                "min_seconds": min(samples),
                "max_seconds": max(samples),
                "samples_seconds": samples,
            }
            for mart, samples in timings.items()
        },
    }
