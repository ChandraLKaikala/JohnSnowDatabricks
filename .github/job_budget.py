"""Bound configured task attempts along a DAG; never infer runtime acceptance."""

import argparse
from collections import deque
import json
import re
from pathlib import Path

HEADROOM_SECONDS = 600


def nonnegative(value, field, *, positive=False):
    if type(value) is not int or value < (1 if positive else 0):
        raise ValueError(f"{field} must be a finite {'positive' if positive else 'nonnegative'} integer")
    return value


def execution_budget(job):
    """Return the longest configured retry path plus fixed orchestration headroom.

    Retry intervals run from attempt start, so a task costs timeout + retries *
    max(timeout, interval). A failure just before timeout can still be retried
    even with retry_on_timeout=false. Unknown graph shapes fail closed.
    """
    if not isinstance(job, dict):
        raise ValueError("Expected a job object")
    deadline = nonnegative(job.get("timeout_seconds"), "job timeout", positive=True)
    tasks = job.get("tasks")
    if not isinstance(tasks, list) or not tasks:
        raise ValueError("Expected a nonempty task graph")
    if len(tasks) > 1000:
        raise ValueError("Jobs support at most 1000 task definitions")
    indexed, costs, dependencies = {}, {}, {}
    for task in tasks:
        if not isinstance(task, dict):
            raise ValueError("Invalid task")
        key = task.get("task_key")
        if not isinstance(key, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,100}", key) or key in indexed:
            raise ValueError("Invalid or duplicate task key")
        if any(field in task for field in ("for_each_task", "run_job_task")):
            raise ValueError("Nested or conditional task budgets require a separate reviewed bound")
        task_types = [field for field in task if isinstance(field, str) and field.endswith("_task")]
        if (len(task_types) != 1 or task_types[0] not in ("condition_task", "notebook_task")
                or not isinstance(task[task_types[0]], dict)):
            raise ValueError("Expected exactly one job task type")
        conditional = task_types[0] == "condition_task"
        if conditional and (
            any(nonnegative(task.get(field, 0), field) != 0
                for field in ("timeout_seconds", "max_retries", "min_retry_interval_millis"))
            or task.get("retry_on_timeout", False) is not False
        ):
            raise ValueError("A condition task must be a non-compute branch without retries")
        timeout = 0 if conditional else nonnegative(task.get("timeout_seconds"), f"{key} timeout", positive=True)
        retries = nonnegative(task.get("max_retries", 0 if conditional else None), f"{key} max_retries")
        interval_ms = nonnegative(task.get("min_retry_interval_millis", 0), f"{key} retry interval")
        if type(task.get("retry_on_timeout", False if conditional else None)) is not bool:
            raise ValueError("Every task needs an explicit timeout retry policy")
        if "notebook_task" in task and task.get("disable_auto_optimization") is not True:
            raise ValueError("Serverless automatic retries must be disabled to bound notebook attempts")
        parents = task.get("depends_on", [])
        if not isinstance(parents, list):
            raise ValueError("Expected a task dependency list")
        dependencies[key] = []
        for dependency in parents:
            if (not isinstance(dependency, dict) or set(dependency) - {"task_key", "outcome"}
                    or not isinstance(dependency.get("task_key"), str)
                    or ("outcome" in dependency and dependency["outcome"] not in ("true", "false"))):
                raise ValueError("Invalid task dependency")
            dependencies[key].append(dependency["task_key"])
        if len(set(dependencies[key])) != len(dependencies[key]):
            raise ValueError("Duplicate task dependency")
        indexed[key] = task
        costs[key] = timeout + retries * max(timeout, (interval_ms + 999) // 1000)
    if any(dep not in indexed for parents in dependencies.values() for dep in parents):
        raise ValueError("Unknown task dependency")
    for task in tasks:
        for dependency in task.get("depends_on", []):
            if ("outcome" in dependency) != ("condition_task" in indexed[dependency["task_key"]]):
                raise ValueError("A condition dependency requires an explicit branch outcome")
    children = {key: [] for key in indexed}
    pending = {}
    for key, parents in dependencies.items():
        pending[key] = len(parents)
        for parent in parents:
            children[parent].append(key)
    ready = deque(key for key, count in pending.items() if count == 0)
    totals = dict(costs)
    visited = 0
    while ready:
        key = ready.popleft()
        visited += 1
        for child in children[key]:
            totals[child] = max(totals[child], totals[key] + costs[child])
            pending[child] -= 1
            if pending[child] == 0:
                ready.append(child)
    if visited != len(indexed):
        raise ValueError("Task dependency cycle")

    critical = max(totals.values())
    required = critical + HEADROOM_SECONDS
    if deadline < required:
        raise ValueError(f"Job timeout {deadline}s is below retry path {critical}s + {HEADROOM_SECONDS}s headroom")
    return {"configured_timeout_seconds": deadline, "critical_path_seconds": critical,
            "headroom_seconds": deadline - critical, "task_attempt_budgets": costs}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("resource_files", nargs="+")
    args = parser.parse_args()
    import yaml
    results = {}
    for path in args.resource_files:
        resource = yaml.safe_load(Path(path).read_text())
        for name, job in resource.get("resources", {}).get("jobs", {}).items():
            if name in results:
                raise ValueError("Duplicate job across resource files")
            results[name] = execution_budget(job)
    if not results:
        raise ValueError("No jobs found")
    print(json.dumps(results, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
