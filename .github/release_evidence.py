"""Write allowlisted, commit-specific acceptance stages without saving secrets."""

import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import tempfile

REPOSITORIES = {
    "ChandraLKaikala/retail-ai-free-edition": "free",
    "ChandraLKaikala/Careflow360": "ci",
    "ChandraLKaikala/JohnSnowDatabricks": "dev",
}
STAGES = ("source_validation", "workspace_authentication", "plan", "core_deployment", "core_readback",
          "optional_app", "workload_execution", "model_acceptance")
STATUSES = {"not_run", "passed", "failed", "skipped"}
OPERATIONS = {"status", "plan", "deploy", "app", "local_validation"}
INPUT_NAMES = {"configuration", "plan", "summary"}
PREVIOUS_STAGE = {"workspace_authentication": "source_validation", "plan": "workspace_authentication",
                  "core_deployment": "plan", "core_readback": "core_deployment",
                  "optional_app": "core_readback"}
MAX_RECORD_BYTES = 65_536
MAX_INPUT_BYTES = 16 * 1024 * 1024


def _utc_timestamp(value):
    try:
        if not isinstance(value, str) or not re.fullmatch(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?(?:\+00:00|Z)", value
        ):
            raise ValueError("Invalid UTC release evidence timestamp")
        instant = datetime.fromisoformat(value)
        if instant.utcoffset() == timedelta(0):
            return instant
    except (TypeError, ValueError):
        pass
    raise ValueError("Invalid UTC release evidence timestamp")


def _pairs(pairs):
    fields = {}
    for key, value in pairs:
        if key in fields:
            raise ValueError("Duplicate release evidence field")
        fields[key] = value
    return fields


def _check_stage(operation, stage, status):
    if stage not in STAGES or status not in STATUSES:
        raise ValueError("Unknown evidence stage or status")
    if stage in {"workload_execution", "model_acceptance"} and status == "passed":
        raise ValueError("Runtime acceptance requires its separate run-specific evidence validator")
    if status == "passed" and (
            (operation == "local_validation" and stage == "workspace_authentication")
            or (operation in {"status", "local_validation"} and stage == "plan")):
        raise ValueError("Requested operation does not perform this workspace stage")
    if operation in {"status", "plan", "local_validation"} and stage in {
        "core_deployment", "core_readback", "optional_app"
    } and status == "passed":
        raise ValueError("Read-only evidence cannot certify deployment")


def _check_predecessor(record, stage, observed_at):
    predecessor = PREVIOUS_STAGE.get(stage)
    if predecessor is None:
        return
    earlier = record["stages"][predecessor]
    allowed = {"passed"}
    if stage == "workspace_authentication" and record["operation"] == "status":
        allowed.add("skipped")
    if earlier["status"] not in allowed:
        raise ValueError("Required release stage prerequisite has not succeeded")
    if _utc_timestamp(earlier["observed_at"]) > _utc_timestamp(observed_at):
        raise ValueError("Invalid release stage prerequisite chronology")
    required = {"plan": ("configuration", "plan"), "core_readback": ("summary",)}
    for name in required.get(stage, ()):
        digests = record.get("input_sha256")
        if (type(digests) is not dict or type(digests.get(name)) is not str
                or not re.fullmatch(r"[0-9a-f]{64}", digests[name])):
            raise ValueError(f"Passing {stage} requires the {name} input digest")


def load_record(path, fresh):
    with Path(path).open("rb") as stream:
        raw = stream.read(MAX_RECORD_BYTES + 1)
    if len(raw) > MAX_RECORD_BYTES:
        raise ValueError("Release evidence is too large")
    record = json.loads(raw, object_pairs_hook=_pairs)
    mutable = {"observed_at", "stages", "input_sha256"}
    if (type(record) is not dict or set(record) != set(fresh)
            or type(record["schema_version"]) is not int
            or any(record[key] != fresh[key] for key in set(fresh) - mutable)):
        raise ValueError("Cannot reuse evidence for another commit, target, operation, or run attempt")
    started = _utc_timestamp(record["observed_at"])
    upper_bound = _utc_timestamp(fresh["observed_at"])
    if started > upper_bound:
        raise ValueError("Invalid recorded release start chronology")
    stages = record["stages"]
    if type(stages) is not dict or set(stages) != set(STAGES):
        raise ValueError("Unexpected release evidence stages")
    for name, stage in stages.items():
        if type(stage) is not dict or type(stage.get("status")) is not str:
            raise ValueError("Invalid recorded release stage")
        status = stage["status"]
        _check_stage(fresh["operation"], name, status)
        expected = {"status"} if status == "not_run" else {"status", "observed_at"}
        if set(stage) != expected or (status != "not_run" and
                                      not started <= _utc_timestamp(stage["observed_at"]) <= upper_bound):
            raise ValueError("Invalid recorded release stage fields or chronology")
    for name, stage in stages.items():
        if stage["status"] == "passed":
            _check_predecessor(record, name, stage["observed_at"])
    digests = record["input_sha256"]
    if (type(digests) is not dict or set(digests) - INPUT_NAMES
            or any(type(value) is not str or not re.fullmatch(r"[0-9a-f]{64}", value)
                   for value in digests.values())):
        raise ValueError("Invalid recorded release input digest")
    return record


def new_record(repository, commit_sha, target, operation, *, run_id=None, attempt=None):
    if (type(repository) is not str or repository not in REPOSITORIES or REPOSITORIES[repository] != target
            or type(commit_sha) is not str or not re.fullmatch(r"[0-9a-f]{40}", commit_sha)):
        raise ValueError("Evidence requires a known repository/target and full commit SHA")
    if operation not in OPERATIONS:
        raise ValueError("Invalid evidence operation")
    if (run_id is None) != (attempt is None):
        raise ValueError("Workflow run and attempt must be supplied together")
    for value in (run_id, attempt):
        if value is not None and (type(value) not in (str, int) or not re.fullmatch(r"[1-9][0-9]{0,19}", str(value))):
            raise ValueError("Invalid workflow execution identity")
    return {"schema_version": 1, "repository": repository, "commit_sha": commit_sha,
            "target": target, "operation": operation,
            "github_run_id": str(run_id) if run_id is not None else None,
            "github_run_attempt": str(attempt) if attempt is not None else None,
            "observed_at": datetime.now(timezone.utc).isoformat(),
            "stages": {stage: {"status": "not_run"} for stage in STAGES},
            "input_sha256": {}}


def record_stage(record, stage, status):
    _check_stage(record["operation"], stage, status)
    previous = record["stages"][stage]["status"]
    if previous != "not_run" and previous != status:
        raise ValueError("A terminal stage cannot be rewritten; use a new run attempt")
    if previous == "not_run" and status != "not_run":
        observed_at = datetime.now(timezone.utc).isoformat()
        if status == "passed":
            _check_predecessor(record, stage, observed_at)
        record["stages"][stage] = {"status": status, "observed_at": observed_at}
    return record


def add_digest(record, name, path):
    if name not in INPUT_NAMES:
        raise ValueError("Only reviewed release input hashes may be recorded")
    with Path(path).open("rb") as stream:
        raw = stream.read(MAX_INPUT_BYTES + 1)
    if len(raw) > MAX_INPUT_BYTES:
        raise ValueError("Release input is too large")
    digest = hashlib.sha256(raw).hexdigest()
    if record["input_sha256"].setdefault(name, digest) != digest:
        raise ValueError("Release input hash changed within the same attempt")


def save_record(record, path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, name = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    temporary = Path(name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            stream.write(json.dumps(record, indent=2, sort_keys=True, allow_nan=False) + "\n")
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path")
    parser.add_argument("--repository", required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--target", required=True)
    parser.add_argument("--operation", required=True)
    parser.add_argument("--stage", choices=STAGES)
    parser.add_argument("--status", choices=sorted(STATUSES))
    parser.add_argument("--summary", action="store_true")
    parser.add_argument("--input-digest", nargs=2, action="append", default=[], metavar=("NAME", "PATH"))
    args = parser.parse_args()
    if args.summary and (args.stage or args.status or args.input_digest):
        raise ValueError("Release evidence summary is read-only")
    fresh = new_record(args.repository, args.commit, args.target, args.operation,
                       run_id=os.environ.get("GITHUB_RUN_ID"), attempt=os.environ.get("GITHUB_RUN_ATTEMPT"))
    path = Path(args.path)
    if args.summary and not path.exists():
        raise ValueError("Summary requires an existing record")
    record = load_record(path, fresh) if path.exists() else fresh
    for name, source in args.input_digest:
        add_digest(record, name, source)
    if bool(args.stage) != bool(args.status):
        raise ValueError("Stage and status must be supplied together")
    if args.stage:
        record_stage(record, args.stage, args.status)
    if not args.summary:
        save_record(record, path)
    if args.summary:
        print("### Release acceptance stages\n")
        print(f"Source `{record['repository']}@{record['commit_sha']}`; target `{record['target']}`.\n")
        print("| Stage | Result |\n| --- | --- |")
        for stage in STAGES:
            print(f"| {stage} | {record['stages'][stage]['status']} |")


if __name__ == "__main__":
    main()
