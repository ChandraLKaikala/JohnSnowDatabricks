"""Validate the Free Edition bundle plan and verify the deployed resource bindings."""

import json
import math
import os
import re
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from job_budget import execution_budget
from urllib.error import HTTPError, URLError
from urllib.request import HTTPRedirectHandler, Request, build_opener


# The live resources adopted by the GitHub Actions target.
PROTECTED_RESOURCES = {
    "jobs.drugsafety360_refresh": ("job_id", "1006176148395277"),
}
CLASSIC_COMPUTE_KEYS = {"existing_cluster_id", "new_cluster", "job_cluster_key", "cluster_id"}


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
            limit = 1024 * 1024
            raw = response.read(limit + 1)
            if response.status != 200 or len(raw) > limit:
                sys.exit("Databricks Jobs API returned an unexpected authentication response.")
            evidence = parse_release_evidence(raw.decode("utf-8"))
            jobs = evidence.get("jobs")
            if (not isinstance(jobs, list) or len(jobs) > 1
                    or any(not isinstance(job, dict) or type(job.get("job_id")) is not int
                           or not 0 < job["job_id"] < 2**63 for job in jobs)
                    or ("has_more" in evidence and type(evidence["has_more"]) is not bool)
                    or "error_code" in evidence or evidence.get("error") is not None):
                sys.exit("Databricks Jobs API returned an unexpected authentication response.")
    except HTTPError as error:
        sys.exit(f"Databricks Jobs API authentication probe failed with HTTP {error.code}.")
    except (URLError, OSError, ValueError):
        sys.exit("Databricks Jobs API authentication probe failed to return valid JSON.")
    print("Read-only Databricks Jobs API authentication verified.")


def check_single_writer(settings, resource):
    runs = settings.get("max_concurrent_runs")
    if type(runs) is not int or runs != 1:
        sys.exit(f"Protected project job must retain exactly one concurrent run: {resource}")


def check_compatibility(config):
    resources = config["resources"]
    if any(resources.get(key) for key in ("warehouses", "sql_warehouses")):
        sys.exit("This Free Edition bundle reuses its existing SQL warehouse.")
    if resources.get("clusters"):
        sys.exit("This Free Edition bundle cannot provision classic clusters.")

    for key, job in resources["jobs"].items():
        if f"jobs.{key}" in PROTECTED_RESOURCES:
            check_single_writer(job, f"jobs.{key}")
            check_job_timeouts(job, job, f"jobs.{key}")
            try:
                execution_budget(job)
            except ValueError as error:
                sys.exit(f"Invalid execution budget for jobs.{key}: {error}")
        tasks = job.get("tasks")
        if not isinstance(tasks, list) or not tasks or any(not isinstance(task, dict) for task in tasks):
            sys.exit(f"Invalid serverless task declaration: {key}")
        loop_tasks = []
        for task in tasks:
            if "for_each_task" not in task:
                continue
            container = task["for_each_task"]
            child = container.get("task") if isinstance(container, dict) else None
            if not isinstance(child, dict) or "for_each_task" in child:
                sys.exit(f"Unsupported nested for_each serverless task declaration: {key}")
            loop_tasks.append(child)
        if job.get("job_clusters") or any(
            CLASSIC_COMPUTE_KEYS.intersection(task) for task in (*tasks, *loop_tasks)
        ):
            sys.exit(f"Free Edition job must use serverless compute: {key}")
        environments = {}
        raw_environments = job.get("environments", [])
        if not isinstance(raw_environments, list):
            sys.exit(f"Invalid serverless environment declaration: {key}")
        for item in raw_environments:
            environment = item.get("environment_key") if isinstance(item, dict) else None
            if (not isinstance(environment, str) or not environment or environment != environment.strip()
                    or environment in environments or not isinstance(item.get("spec"), dict)):
                sys.exit(f"Invalid or duplicate serverless environment declaration: {key}")
            environments[environment] = item["spec"]
        for task in (*tasks, *loop_tasks):
            if "environment_key" in task:
                environment = task["environment_key"]
                if type(environment) is not str or environment not in environments:
                    sys.exit(f"Undefined serverless task environment: {key}")
        for environment, spec in environments.items():
            dependencies = spec.get("dependencies", [])
            if not isinstance(dependencies, list):
                sys.exit(f"Invalid serverless environment dependency list: {key}/{environment}")
            seen = set()
            for item in dependencies:
                if not isinstance(item, str) or not re.fullmatch(
                    r"[A-Za-z0-9_.-]+(?:\[[^\]]+\])?==[A-Za-z0-9_.!+-]+", item
                ):
                    sys.exit(f"Unpinned serverless environment dependency: {key}/{environment}")
                package = re.sub(r"[-_.]+", "-", item.split("==", 1)[0].split("[", 1)[0]).lower()
                if package in seen:
                    sys.exit(f"Duplicate serverless environment dependency: {key}/{environment}")
                seen.add(package)

    for key, pipeline in resources.get("pipelines", {}).items():
        if (
            pipeline.get("serverless") is not True
            or pipeline.get("continuous") is not False
            or pipeline.get("clusters")
        ):
            sys.exit(f"Free Edition pipeline must be triggered and serverless: {key}")


def check_plan(plan):
    entries = plan.get("plan")
    if type(plan.get("plan_version")) is not int or plan["plan_version"] != 3 or plan.get("cli_version") != "1.32.0":
        sys.exit("Unexpected Databricks deployment plan format or CLI version.")
    if not isinstance(entries, dict) or not entries:
        sys.exit("Databricks returned an empty or invalid deployment plan.")

    for resource, entry in entries.items():
        if not isinstance(entry, dict):
            sys.exit(f"Invalid Databricks deployment plan entry: {resource}")
        # Plan v3 replaces update_id with flags on resources and field changes.
        # Only an absent flag or JSON false is safe (0 compares equal to False).
        if entry.get("changes_id", False) is not False:
            sys.exit(f"Review required for deployment changes_id on {resource}.")
        changes = entry.get("changes", {})
        if not isinstance(changes, dict):
            sys.exit(f"Invalid deployment changes on {resource}.")
        for change in changes.values():
            if not isinstance(change, dict) or change.get("action") not in (
                "skip", "update", "create", "recreate", "delete"
            ):
                sys.exit(f"Invalid deployment change descriptor on {resource}.")
            if change.get("changes_id", False) is not False:
                sys.exit(f"Review required for field changes_id on {resource}.")
        for state_name in ("remote_state", "new_state"):
            state = entry.get(state_name)
            if state is not None and not isinstance(state, dict):
                sys.exit(f"Invalid Databricks deployment plan state: {resource}")

    for resource, (identity_key, identity) in PROTECTED_RESOURCES.items():
        # Another logical resource of the same kind must not compete for
        # the adopted identity, even if its own action looks harmless.
        kind = resource.split(".", 1)[0]
        for other, candidate in entries.items():
            if other == f"resources.{resource}" or not other.startswith(f"resources.{kind}."):
                continue
            for state in (candidate.get("remote_state"), (candidate.get("new_state") or {}).get("value")):
                if isinstance(state, dict) and str(state.get(identity_key)) == identity:
                    sys.exit(f"Conflicting protected resource binding for {resource} and {other}")
        entry = entries.get(f"resources.{resource}", {})
        actual = (entry.get("remote_state") or {}).get(identity_key)
        if type(actual) not in (str, int) or str(actual) != identity:
            sys.exit(f"Expected deployed resource binding is missing or changed: {resource}")
        action = entry.get("action")
        if action not in ("skip", "update"):
            sys.exit(f"Expected deployed resource requires separate review: {resource}")
        if action == "update":
            proposed = (entry.get("new_state") or {}).get("value")
            if isinstance(proposed, dict) and identity_key in proposed:
                proposed_identity = proposed[identity_key]
                if type(proposed_identity) not in (str, int) or str(proposed_identity) != identity:
                    sys.exit(f"Proposed deployment changes the protected resource binding: {resource}")

    for resource, entry in sorted(entries.items()):
        action = entry.get("action")
        if action != "skip" and resource.startswith(("resources.warehouses.", "resources.sql_warehouses.")):
            sys.exit(f"Additional SQL warehouse or warehouse mutation requires review: {resource}")
        if action != "skip" and resource.startswith("resources.clusters."):
            sys.exit(f"Classic compute mutation is not allowed in Free Edition: {resource}")
        if action not in ("skip", "create", "update"):
            sys.exit(f"Review required for deployment action on {resource}.")
        if action != "skip":
            print(f"{action} {resource}")


def databricks_get(kind, identity):
    identity_fields = {"jobs": "job_id", "pipelines": "pipeline_id", "apps": "name"}
    if kind not in identity_fields:
        sys.exit("Unknown protected resource type.")
    try:
        result = subprocess.run(
            ["databricks", kind, "get", identity, "-o", "json"],
            check=True,
            capture_output=True,
            text=True,
            timeout=30,
        )
        data = parse_release_evidence(result.stdout)
    except (subprocess.SubprocessError, OSError, ValueError):
        sys.exit(f"Read-only Databricks smoke check failed for {kind} {identity}.")
    if (not isinstance(data, dict) or type(data.get(identity_fields[kind])) not in (str, int)
            or str(data[identity_fields[kind]]) != str(identity)):
        sys.exit(f"Read-only Databricks response did not confirm the requested {kind} identity.")
    if ("error_code" in data or data.get("error") is not None
            or data.get("has_more", False) is not False
            or any(data.get(token) not in (None, "") for token in ("next_page_token", "prev_page_token"))):
        sys.exit(f"Databricks returned a failed or incomplete {kind} readback.")
    required = {"jobs": "settings", "pipelines": "spec"}.get(kind)
    if required and not isinstance(data.get(required), dict):
        sys.exit(f"Read-only Databricks response lacks valid {kind} configuration.")
    return data


def check_job_timeouts(live, expected, resource):
    """Verify the bound job execution contract after deployment."""
    def positive_timeout(settings):
        value = settings.get("timeout_seconds")
        return type(value) is int and value > 0
    if (not positive_timeout(expected) or not positive_timeout(live)
            or live["timeout_seconds"] != expected["timeout_seconds"]):
        sys.exit(f"Invalid or changed job timeout: {resource}")
    if "max_concurrent_runs" in expected and (
            type(expected["max_concurrent_runs"]) is not int or expected["max_concurrent_runs"] < 1
            or type(live.get("max_concurrent_runs")) is not int
            or live["max_concurrent_runs"] != expected["max_concurrent_runs"]):
        sys.exit(f"Live job concurrency differs from the deployment target: {resource}")
    target_queue, live_queue = expected.get("queue", {}), live.get("queue", {})
    if (type(target_queue) is not dict or type(live_queue) is not dict
            or ("enabled" in target_queue and
                (type(target_queue["enabled"]) is not bool or live_queue.get("enabled") is not target_queue["enabled"]))):
        sys.exit(f"Live job queue differs from the deployment target: {resource}")

    def task_map(settings):
        tasks = settings.get("tasks")
        if not isinstance(tasks, list) or not tasks:
            sys.exit(f"Missing task timeout metadata: {resource}")
        result = {}
        for task in tasks:
            if not isinstance(task, dict):
                sys.exit(f"Invalid task timeout metadata: {resource}")
            key = task.get("task_key")
            if (not isinstance(key, str) or not key.strip() or key in result
                    or ("condition_task" not in task and not positive_timeout(task))
                    or ("condition_task" in task and (type(task.get("timeout_seconds", 0)) is not int
                                                      or task.get("timeout_seconds", 0) != 0))
                    or type(task.get("retry_on_timeout", False)) is not bool):
                sys.exit(f"Invalid or duplicate task timeout metadata: {resource}")
            result[key] = task
        return result
    planned, actual = task_map(expected), task_map(live)
    if set(planned) != set(actual):
        sys.exit(f"Live task timeout set differs from the deployment target: {resource}")
    for task in expected["tasks"]:
        actual_task = next(item for item in live["tasks"] if item["task_key"] == task["task_key"])
        expected_retries, actual_retries = task.get("max_retries", 0), actual_task.get("max_retries", 0)
        if (type(expected_retries) is not int or expected_retries < 0
                or type(actual_retries) is not int or actual_retries < 0
                or actual_retries != expected_retries):
            sys.exit(f"Live task retry count differs from the deployment target: {resource}/{task['task_key']}")
    # Compare explicit retry ceilings as well as per-attempt deadlines.
    for target_task in expected["tasks"]:
        live_task = next(item for item in live["tasks"] if item["task_key"] == target_task["task_key"])
        for field, default in (("disable_auto_optimization", False), ("min_retry_interval_millis", 0)):
            target_value = target_task.get(field, default)
            if (field == "min_retry_interval_millis" or field in target_task) and (
                    type(live_task.get(field, default)) is not type(target_value)
                    or live_task.get(field, default) != target_value):
                sys.exit(f"Live retry budget policy differs from the deployment target: {resource}/{target_task['task_key']}")

    def dependencies(task):
        rows = task.get("depends_on", [])
        if (not isinstance(rows, list)
                or any(not isinstance(item, dict) or set(item) - {"task_key", "outcome"}
                       or type(item.get("task_key")) is not str or item["task_key"] not in planned
                       or item.get("outcome") not in (None, "true", "false")
                       for item in rows)
                or len({item["task_key"] for item in rows}) != len(rows)):
            sys.exit(f"Invalid live task dependency metadata: {resource}")
        return sorted((item["task_key"], item.get("outcome") or "") for item in rows)

    for key, task in planned.items():
        observed = actual[key]
        if (dependencies(observed) != dependencies(task)
                or observed.get("run_if", "ALL_SUCCESS") != task.get("run_if", "ALL_SUCCESS")):
            sys.exit(f"Live task dependencies differ from the deployment target: {resource}/{key}")
        if observed.get("timeout_seconds", 0) != task.get("timeout_seconds", 0):
            sys.exit(f"Live task timeout differs from the deployment target: {resource}/{key}")
        if observed.get("retry_on_timeout", False) != task.get("retry_on_timeout", False):
            sys.exit(f"Live timeout retry policy differs from the deployment target: {resource}/{key}")
        if "max_retries" in task and observed.get("max_retries", 0) != task["max_retries"]:
            sys.exit(f"Live task retry count differs from the deployment target: {resource}/{key}")
    # The provider job's explicit authorization flag is part of its safety contract.
    def parameters(settings):
        rows = settings.get("parameters", [])
        if (not isinstance(rows, list)
                or any(not isinstance(row, dict) or type(row.get("name")) is not str
                       or not row["name"] or row["name"] != row["name"].strip()
                       or type(row.get("default")) is not str for row in rows)
                or len({row["name"] for row in rows}) != len(rows)):
            sys.exit(f"Invalid job parameter evidence: {resource}")
        return {row["name"]: row.get("default") for row in rows}

    target_parameters, live_parameters = parameters(expected), parameters(live)
    flag = "marketplace_use_authorized"
    if flag in target_parameters and (target_parameters[flag] != "false" or live_parameters.get(flag) != "false"):
        sys.exit(f"Provider authorization must default to false: {resource}")
    if live_parameters != target_parameters:
        sys.exit(f"Live job parameter defaults differ from the deployment target: {resource}")


def check_job_environments(observed, expected, resource, *, saved_plan=False):
    """Compare the actual environment specification, not just its task reference."""
    label = "Saved plan" if saved_plan else "Live job"

    def mismatch():
        sys.exit(f"{label} task entry point differs (serverless environment) from the bundle target: {resource}")

    def index(job):
        declarations = job.get("environments", [])
        if not isinstance(declarations, list):
            mismatch()
        indexed = {}
        for declaration in declarations:
            if not isinstance(declaration, dict):
                mismatch()
            key = declaration.get("environment_key")
            spec = declaration.get("spec")
            if (not isinstance(key, str) or not key.strip() or key in indexed
                    or not isinstance(spec, dict)):
                mismatch()
            normalized = dict(spec)
            for field in ("dependencies", "java_dependencies"):
                values = normalized.get(field, [])
                if (not isinstance(values, list)
                        or any(not isinstance(value, str) or not value.strip() for value in values)
                        or len(values) != len(set(values))):
                    mismatch()
                # The supported pinned pip requirements are order-independent.
                # Java classpath order is retained.
                normalized[field] = sorted(values) if field == "dependencies" else list(values)
            client = normalized.pop("client", None)
            if client is not None:
                if (not isinstance(client, str) or not client
                        or normalized.get("environment_version", client) != client):
                    mismatch()
                normalized["environment_version"] = client
            for field in ("environment_version", "base_environment"):
                if field in normalized and (not isinstance(normalized[field], str) or not normalized[field]):
                    mismatch()
            indexed[key] = normalized
        for task in job.get("tasks", []):
            key = task.get("environment_key")
            if key is not None and (not isinstance(key, str) or key not in indexed):
                mismatch()
        return indexed

    if index(observed) != index(expected):
        mismatch()


def check_job_entrypoints(observed, expected, resource, *, saved_plan=False):
    """The same task keys can point to different executable targets."""
    label = "Saved plan" if saved_plan else "Live job"

    def mismatch(task_key=None):
        location = f"{resource}/{task_key}" if task_key else resource
        sys.exit(f"{label} task entry point differs from the bundle target: {location}")

    def index_tasks(job):
        if not isinstance(job, dict) or not isinstance(job.get("tasks"), list) or not job["tasks"]:
            mismatch()
        tasks = {}
        for task in job["tasks"]:
            key = task.get("task_key") if isinstance(task, dict) else None
            if not isinstance(key, str) or not key or key in tasks:
                mismatch()
            tasks[key] = task
        return tasks

    def resolve_pipeline(pipeline_id, task_key):
        if not isinstance(pipeline_id, str) or not pipeline_id:
            mismatch(task_key)
        if pipeline_id.startswith("${"):
            match = re.fullmatch(r"\$\{resources\.(pipelines\.[A-Za-z0-9_-]+)\.id\}", pipeline_id)
            binding = PROTECTED_RESOURCES.get(match[1]) if match else None
            if not binding or binding[0] != "pipeline_id":
                mismatch(task_key)
            return binding[1]
        return pipeline_id

    def recipients(settings):
        # Jobs returns empty notification blocks even when none are configured.
        # Compare destinations by event, independent of recipient order.
        result = {}
        for channel in ("email_notifications", "webhook_notifications"):
            events = settings.get(channel, {})
            if not isinstance(events, dict):
                mismatch()
            for event, values in events.items():
                if not event.startswith("on_"):
                    continue
                if not isinstance(values, list):
                    mismatch()
                ids = [item.get("id") if channel == "webhook_notifications" and isinstance(item, dict)
                       else item if channel == "email_notifications" else None for item in values]
                if any(type(item) is not str or not item.strip() for item in ids):
                    mismatch()
                if ids:
                    result[channel, event] = sorted(ids)
        return result

    target_tasks, actual_tasks = index_tasks(expected), index_tasks(observed)
    # Compare configured run_as, not the service-derived run_as_user_name.
    if (any(observed.get(field) != expected.get(field) for field in ("run_as", "trigger", "continuous"))
            or recipients(observed) != recipients(expected)):
        mismatch()
    if target_tasks.keys() != actual_tasks.keys():
        mismatch()
    if any(job.get("job_clusters") or job.get("git_source") for job in (expected, observed)):
        mismatch()
    check_job_environments(observed, expected, resource, saved_plan=saved_plan)
    for key, target in target_tasks.items():
        actual = actual_tasks[key]
        if any(CLASSIC_COMPUTE_KEYS.intersection(task) or task.get("libraries") for task in (target, actual)):
            mismatch(key)
        if (type(target.get("disabled", False)) is not bool
                or actual.get("disabled", False) is not target.get("disabled", False)
                or recipients(actual) != recipients(target)):
            mismatch(key)
        kinds = {name for name in target if name.endswith("_task")}
        actual_kinds = {name for name in actual if name.endswith("_task")}
        if kinds != actual_kinds or len(kinds) != 1 or target.get("environment_key") != actual.get("environment_key"):
            mismatch(key)
        kind, = kinds
        target_entry, actual_entry = target[kind], actual[kind]
        if not isinstance(target_entry, dict) or not isinstance(actual_entry, dict):
            mismatch(key)
        if kind == "notebook_task":
            path = target_entry.get("notebook_path")
            target_parameters = target_entry.get("base_parameters", {})
            actual_parameters = actual_entry.get("base_parameters", {})
            if (not isinstance(path, str) or not path or path != actual_entry.get("notebook_path")
                    or target_entry.get("source", "WORKSPACE") != actual_entry.get("source", "WORKSPACE")
                    or not isinstance(target_parameters, dict) or not isinstance(actual_parameters, dict)
                    or target_parameters != actual_parameters):
                mismatch(key)
        elif kind == "condition_task":
            if target_entry != actual_entry:
                mismatch(key)
        elif kind == "pipeline_task":
            target_id = resolve_pipeline(target_entry.get("pipeline_id"), key)
            actual_id = actual_entry.get("pipeline_id")
            if saved_plan:
                actual_id = resolve_pipeline(actual_id, key)
            target_options = {**target_entry, "pipeline_id": target_id,
                              "full_refresh": target_entry.get("full_refresh", False)}
            actual_options = {**actual_entry, "pipeline_id": actual_id,
                              "full_refresh": actual_entry.get("full_refresh", False)}
            if (type(target_options["full_refresh"]) is not bool or type(actual_options["full_refresh"]) is not bool
                    or actual_options != target_options):
                mismatch(key)
        else:
            mismatch(key)


def check_job_schedule(observed, expected, resource):
    actual_schedule = observed.get("schedule")
    target_schedule = expected.get("schedule")
    fields = ("pause_status", "quartz_cron_expression", "timezone_id")
    if (not isinstance(actual_schedule, dict) or not isinstance(target_schedule, dict)
            or any(not isinstance(target_schedule.get(field), str)
                   or not target_schedule[field]
                   or actual_schedule.get(field) != target_schedule[field] for field in fields)):
        sys.exit(f"Protected job schedule differs from the deployment target: {resource}")


def check_saved_job_entrypoints(plan, config):
    for resource in PROTECTED_RESOURCES:
        kind, key = resource.split(".", 1)
        if kind != "jobs":
            continue
        entry = plan["plan"][f"resources.{resource}"]
        observed = (entry.get("new_state") or {}).get("value") if entry["action"] == "update" else entry.get("remote_state")
        target = config["resources"]["jobs"][key]
        check_job_entrypoints(observed, target, resource, saved_plan=True)
        check_job_schedule(observed, target, resource)
        check_job_timeouts(observed, target, resource)
        if "marketplace_use_authorized" in {p.get("name") for p in target.get("parameters", [])}:
            check_scheduled_authorization(target)
            check_scheduled_authorization(observed)


def smoke_check(summary, config):
    resources = summary["resources"]
    for resource, (_, identity) in PROTECTED_RESOURCES.items():
        kind, key = resource.split(".", 1)
        group = resources.get(kind)
        if (not isinstance(group, dict)
                or [name for name, item in group.items()
                    if isinstance(item, dict) and str(item.get("id")) == identity] != [key]):
            sys.exit(f"Post-deployment bundle binding changed or is ambiguous: {resource}")
        if kind == "jobs":
            live = databricks_get(kind, identity)
            check_single_writer(live["settings"], resource)
            settings = live["settings"]
            target = config["resources"]["jobs"][key]
            check_job_timeouts(settings, target, resource)
            check_job_entrypoints(settings, target, resource)
            check_scheduled_authorization(settings)
            check_job_schedule(settings, target, resource)
        if kind == "pipelines":
            live = databricks_get(kind, identity)["spec"]
            if live.get("serverless") is not True or live.get("continuous") is not False:
                sys.exit(f"Live pipeline is not triggered and serverless: {resource}")
        print(f"Verified {resource}")


def parse_release_evidence(raw):
    def unique_object(pairs):
        result = {}
        for key, value in pairs:
            if key in result:
                raise ValueError("Duplicate JSON key")
            result[key] = value
        return result
    def reject_constant(_):
        raise ValueError("Nonfinite JSON value")

    def finite_float(value):
        number = float(value)
        if not math.isfinite(number):
            raise ValueError("Nonfinite JSON value")
        return number

    result = json.loads(raw, object_pairs_hook=unique_object,
                        parse_constant=reject_constant, parse_float=finite_float)
    if not isinstance(result, dict):
        raise ValueError("Release evidence must be a JSON object")
    return result


def load_release_json(path, *, max_bytes=16 * 1024 * 1024):
    """Treat the saved plan, resolved configuration and summary as evidence."""
    try:
        with Path(path).open("rb") as document:
            raw = document.read(max_bytes + 1)
        if len(raw) > max_bytes:
            raise ValueError("Oversized release evidence")
        return parse_release_evidence(raw.decode("utf-8"))
    except (OSError, UnicodeError, ValueError):
        sys.exit("Invalid or oversized Databricks release JSON evidence.")


def check_direct_deployment(marker, config):
    expected = {
        "schema_version": 1,
        "coordinator_repository": "ChandraLKaikala/retail-ai-free-edition",
        "coordinator_workflow": ".github/workflows/portfolio-release.yml",
        "project": "johnsnow",
        "target": "dev",
        "direct_deployment": True,
    }
    if (marker != expected or type(marker.get("schema_version")) is not int
            or marker.get("direct_deployment") is not True):
        sys.exit("This repository has not authorized direct deployment for the bound dev target.")

    check_scheduled_authorization(config.get("resources", {}).get("jobs", {}).get("drugsafety360_refresh", {}))


def check_scheduled_authorization(job):
    """Keep the adopted schedule running while closing every provider task behind the gate."""
    authorization = [parameter.get("default") for parameter in job.get("parameters", [])
                     if parameter.get("name") == "marketplace_use_authorized"]
    if job.get("schedule", {}).get("pause_status") != "UNPAUSED" or authorization != ["false"]:
        sys.exit("The adopted schedule must be enabled with provider processing disabled by default.")

    tasks = job.get("tasks", [])
    keys = [task.get("task_key") for task in tasks]
    dependencies = {
        "check_marketplace_authorization": [],
        "marketplace_processing_allowed": [{"task_key": "check_marketplace_authorization"}],
        "bronze_ingest": [{"task_key": "marketplace_processing_allowed", "outcome": "true"}],
        "silver_standardize": [{"task_key": "bronze_ingest"}],
        "gold_analytics": [{"task_key": "silver_standardize"}],
        "quality_gate": [{"task_key": "gold_analytics"}],
        "maintenance": [{"task_key": "quality_gate"}],
    }
    if len(keys) != len(dependencies) or set(keys) != set(dependencies):
        sys.exit("Expected the exact authorization-gated provider task graph.")
    indexed = {task["task_key"]: task for task in tasks}
    for key, expected in dependencies.items():
        actual = indexed[key]
        if actual.get("depends_on", []) != expected or actual.get("run_if", "ALL_SUCCESS") != "ALL_SUCCESS":
            sys.exit(f"Unsafe provider task dependency: {key}")

    check = indexed["check_marketplace_authorization"].get("notebook_task", {})
    guard_path = check.get("notebook_path", "")
    expected_path = "src/00_check_marketplace_authorization"
    if (not isinstance(guard_path, str)
            or not guard_path.removesuffix(".py").endswith("/" + expected_path)
            or check.get("source", "WORKSPACE") != "WORKSPACE"):
        sys.exit("Expected the dedicated authorization-only notebook.")
    if indexed["marketplace_processing_allowed"].get("condition_task") != {
        "op": "EQUAL_TO",
        "left": "{{tasks.check_marketplace_authorization.values.authorized}}",
        "right": "true",
    }:
        sys.exit("Expected the provider task branch to require positive authorization.")


if __name__ == "__main__":
    phase, *arguments = sys.argv[1:]
    if phase == "auth":
        check_authentication()
        sys.exit(0)
    path, *rest = arguments
    data = load_release_json(path)
    if phase == "direct":
        check_direct_deployment(data, load_release_json(rest[0]))
    elif phase == "plan":
        check_compatibility(data)
        plan = load_release_json(rest[0])
        check_plan(plan)
        check_saved_job_entrypoints(plan, data)
    elif phase == "smoke":
        smoke_check(data, load_release_json(rest[0]))
    else:
        sys.exit(f"Unknown deployment check: {phase}")
