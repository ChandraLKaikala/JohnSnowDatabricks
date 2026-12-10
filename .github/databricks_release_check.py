"""Validate the Free Edition bundle plan and verify the deployed resource bindings."""

import json
import os
import re
import subprocess
import sys
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener


# The live resources adopted by the GitHub Actions target.
PROTECTED_RESOURCES = {
    "jobs.drugsafety360_refresh": ("job_id", "1006176148395277"),
}


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def check_authentication():
    host = os.environ.get("DATABRICKS_HOST", "").rstrip("/")
    token = os.environ.get("DATABRICKS_TOKEN")
    if host != "https://dbc-11dcf304-ed66.cloud.databricks.com":
        sys.exit("DATABRICKS_HOST must identify the workspace that owns the protected resources.")
    if not token:
        sys.exit("Set DATABRICKS_TOKEN in the databricks-free GitHub environment.")
    request = Request(
        host + "/api/2.1/jobs/list?limit=1",
        headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
    )
    try:
        with build_opener(NoRedirect()).open(request, timeout=15) as response:
            if response.status != 200 or not isinstance(json.load(response), dict):
                sys.exit("Databricks Jobs API returned an unexpected authentication response.")
    except HTTPError as error:
        sys.exit(f"Databricks Jobs API authentication probe failed with HTTP {error.code}.")
    except (URLError, OSError, ValueError):
        sys.exit("Databricks Jobs API authentication probe failed to return valid JSON.")
    print("Read-only Databricks Jobs API authentication verified.")


def check_compatibility(config):
    resources = config["resources"]
    if any(resources.get(key) for key in ("warehouses", "sql_warehouses")):
        sys.exit("This Free Edition bundle reuses its existing SQL warehouse.")
    if resources.get("clusters"):
        sys.exit("This Free Edition bundle cannot provision classic clusters.")

    compute_keys = {"existing_cluster_id", "new_cluster", "job_cluster_key", "cluster_id"}
    for key, job in resources["jobs"].items():
        tasks = job["tasks"]
        loop_tasks = [task["for_each_task"]["task"] for task in tasks if "for_each_task" in task]
        if job.get("job_clusters") or any(
            compute_keys.intersection(task) for task in (*tasks, *loop_tasks)
        ):
            sys.exit(f"Free Edition job must use serverless compute: {key}")
        environments = {item["environment_key"]: item["spec"] for item in job.get("environments", [])}
        for task in (*tasks, *loop_tasks):
            if task.get("environment_key") and task["environment_key"] not in environments:
                sys.exit(f"Undefined serverless task environment: {key}")
        for environment, spec in environments.items():
            if any(not re.fullmatch(r"[A-Za-z0-9_.-]+(?:\[[^\]]+\])?==[A-Za-z0-9_.!+-]+", item)
                   for item in spec.get("dependencies", [])):
                sys.exit(f"Unpinned serverless environment dependency: {key}/{environment}")

    for key, pipeline in resources.get("pipelines", {}).items():
        if (
            pipeline.get("serverless") is not True
            or pipeline.get("continuous") is not False
            or pipeline.get("clusters")
        ):
            sys.exit(f"Free Edition pipeline must be triggered and serverless: {key}")


def check_plan(plan):
    entries = plan.get("plan")
    if plan.get("plan_version") != 2 or plan.get("cli_version") != "1.30.0":
        sys.exit("Unexpected Databricks deployment plan format or CLI version.")
    if not isinstance(entries, dict) or not entries:
        sys.exit("Databricks returned an empty or invalid deployment plan.")

    for resource, (identity_key, identity) in PROTECTED_RESOURCES.items():
        entry = entries.get(f"resources.{resource}", {})
        actual = (entry.get("remote_state") or {}).get(identity_key)
        if str(actual) != identity:
            sys.exit(f"Expected deployed resource binding is missing or changed: {resource}")
        if entry.get("action") not in {"skip", "update"}:
            sys.exit(f"Expected deployed resource requires separate review: {resource}")

    for resource, entry in sorted(entries.items()):
        action = entry.get("action")
        if action == "create" and resource.startswith(("resources.warehouses.", "resources.sql_warehouses.")):
            sys.exit(f"Additional SQL warehouse requires review: {resource}")
        if action not in {"skip", "create", "update"}:
            sys.exit(f"Review required for deployment action on {resource}.")
        if action != "skip":
            print(f"{action} {resource}")


def databricks_get(kind, identity):
    identity_fields = {"jobs": "job_id", "pipelines": "pipeline_id", "apps": "name"}
    if kind not in identity_fields:
        sys.exit("Unknown protected resource type.")
    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("Duplicate response key")
            result[key] = value
        return result
    try:
        result = subprocess.run(
            ["databricks", kind, "get", identity, "-o", "json"],
            check=True,
            capture_output=True,
            text=True,
            timeout=30,
        )
        data = json.loads(result.stdout, object_pairs_hook=unique_object)
    except (subprocess.SubprocessError, OSError, ValueError):
        sys.exit(f"Read-only Databricks smoke check failed for {kind} {identity}.")
    if (not isinstance(data, dict) or type(data.get(identity_fields[kind])) not in (str, int)
            or str(data[identity_fields[kind]]) != str(identity)):
        sys.exit(f"Read-only Databricks response did not confirm the requested {kind} identity.")
    required = {"jobs": "settings", "pipelines": "spec"}.get(kind)
    if required and not isinstance(data.get(required), dict):
        sys.exit(f"Read-only Databricks response lacks valid {kind} configuration.")
    return data


def check_job_timeouts(live, expected, resource):
    job_timeout = expected.get("timeout_seconds", 0)
    if live.get("timeout_seconds", 0) != job_timeout:
        sys.exit(f"Live job timeout differs from the deployment target: {resource}")
    live_tasks = {task["task_key"]: task for task in live["tasks"]}
    for task in expected["tasks"]:
        key = task["task_key"]
        actual = live_tasks.get(key)
        if actual is None or actual.get("timeout_seconds", 0) != task.get("timeout_seconds", 0):
            sys.exit(f"Live task timeout differs from the deployment target: {resource}/{key}")
        if actual.get("retry_on_timeout", False) != task.get("retry_on_timeout", False):
            sys.exit(f"Live timeout retry policy differs from the deployment target: {resource}/{key}")


def smoke_check(summary, config):
    resources = summary["resources"]
    for resource, (_, identity) in PROTECTED_RESOURCES.items():
        kind, key = resource.split(".", 1)
        if str(resources.get(kind, {}).get(key, {}).get("id")) != identity:
            sys.exit(f"Post-deployment bundle binding changed: {resource}")
        if kind == "jobs":
            live = databricks_get(kind, identity)
            settings = live["settings"]
            target = config["resources"]["jobs"][key]
            check_job_timeouts(settings, target, resource)
            live_schedule = settings.get("schedule", {})
            target_schedule = target["schedule"]
            fields = ("pause_status", "quartz_cron_expression", "timezone_id")
            if any(live_schedule.get(field) != target_schedule[field] for field in fields):
                sys.exit(f"Live job schedule differs from the deployment target: {resource}")
        if kind == "pipelines":
            live = databricks_get(kind, identity)["spec"]
            if live.get("serverless") is not True or live.get("continuous") is not False:
                sys.exit(f"Live pipeline is not triggered and serverless: {resource}")
        print(f"Verified {resource}")


if __name__ == "__main__":
    phase, *arguments = sys.argv[1:]
    if phase == "auth":
        check_authentication()
        sys.exit(0)
    path, *rest = arguments
    with Path(path).open(encoding="utf-8") as document:
        data = json.load(document)
    if phase == "plan":
        check_compatibility(data)
        with Path(rest[0]).open(encoding="utf-8") as document:
            check_plan(json.load(document))
    elif phase == "smoke":
        with Path(rest[0]).open(encoding="utf-8") as document:
            smoke_check(data, json.load(document))
    else:
        sys.exit(f"Unknown deployment check: {phase}")
