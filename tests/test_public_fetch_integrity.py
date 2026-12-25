"""Exercise publication boundaries without Databricks or FDA network access."""
from datetime import datetime, timezone
import hashlib
import json
from unittest.mock import patch

import pytest

from public_data import publish_history, refresh

SHA = "c" * 40


@pytest.fixture
def runner(monkeypatch, tmp_path):
    for key, value in {"RUNNER_TEMP": str(tmp_path), "GITHUB_OUTPUT": str(tmp_path / "outputs"),
                       "GITHUB_SHA": SHA, "GITHUB_REF": "refs/heads/main", "GITHUB_ACTIONS": "true"}.items():
        monkeypatch.setenv(key, value)
    return tmp_path


@pytest.mark.parametrize("module,filename,variable", [
    (refresh, "public-window.json", "FDA_SNAPSHOT_DIGEST"),
    (publish_history, "public-history.json", "FDA_HISTORY_DIGEST"),
])
def test_protected_fetch_commits_exact_publication_input(runner, monkeypatch, module, filename, variable):
    staged = runner / filename
    start, end = refresh.source.coverage_dates(datetime.now(timezone.utc).date())
    base = {"coverage_start": start.isoformat(), "coverage_end": end.isoformat(),
            "effective_date": end.isoformat(), "source_last_updated": end.isoformat()}
    label = "aaaaaaaa-1234-4321-9abc-aaaaaaaaaaaa"
    rows = [
        {**base, "record_type": "effective_day", "record_key": f"day:{end}", "indexed_label_records": 1},
        {**base, "record_type": "label_sample", "record_key": f"label:{label}", "label_id": label,
         "label_set_id": "bbbbbbbb-9876-6789-abcd-bbbbbbbbbbbb", "label_version": 1,
         "adverse_reactions_present": False, "boxed_warning_present": False},
    ]
    with patch.object(refresh.source, "feed", return_value=rows), patch.object(
        publish_history.history, "build", side_effect=lambda path, day: path.write_bytes(b"PAR1fixturePAR1")
    ):
        module.main("fetch")
    data = staged.read_bytes()
    digest = hashlib.sha256(data).hexdigest()
    with patch.object(module, "publish") as write:
        for invalid in ("", "F" * 64, "1" * 64, digest + "\n"):
            monkeypatch.setenv(variable, invalid)
            with pytest.raises(ValueError, match="fetch digest"):
                module.main("publish")
        monkeypatch.setenv(variable, digest)
        # Simulate coherent replacements that would pass the old internal consistency checks.
        if module is refresh:
            changed = json.loads(data)
            changed[1][1]["boxed_warning_present"] = True
            refresh.source.validate_staged_rows(changed[1], datetime.fromisoformat(changed[0]).date())
        else:
            changed = json.loads(data)
            replacement = b"PAR1changedPAR1"
            staged.with_suffix(".parquet").write_bytes(replacement)
            changed["digest"] = hashlib.sha256(replacement).hexdigest()
        staged.write_text(json.dumps(changed))
        with pytest.raises(ValueError, match="fetch digest"):
            module.main("publish")
        write.assert_not_called()
        staged.write_bytes(data)
        if module is publish_history:
            staged.with_suffix(".parquet").write_bytes(b"PAR1fixturePAR1")
        module.main("publish")
        write.assert_called_once()
    assert (runner / "outputs").read_text() == f"receipt_sha256={digest}\n"


@pytest.mark.parametrize("bad", ["date", "space", "basic", "boolean"])
def test_snapshot_observation_must_be_runner_utc(bad):
    now = datetime.now(timezone.utc).isoformat()
    observed = {"date": now[:10], "space": now.replace("T", " "), "basic": now.replace("-", ""),
                "boolean": False}[bad]
    with patch.object(refresh, "statement") as sql, pytest.raises(ValueError, match="fetch timestamp"):
        refresh.publish([{"source_last_updated": "2025-01-01"}], observed, SHA)
    sql.assert_not_called()


def test_matching_payload_cannot_claim_an_impossible_origin():
    now = datetime.now(timezone.utc).isoformat()
    rows = [{"source_last_updated": "2025-01-01"}]
    key = refresh.digest(refresh.pack(rows))
    ok = [["1", "1", "1", "true"]]
    for stamp, revision in [("2024-12-31T23:59:59Z", SHA), (now, "a" * 40), ("2025-02-01", SHA)]:
        proof = [[key, key, revision, stamp, refresh.source.SOURCE_NAME, refresh.source.SOURCE_URL]]
        with patch.object(refresh, "install"), patch.object(refresh, "statement",
                side_effect=[ok, [], ok, proof]), pytest.raises(ValueError, match="originating"):
            refresh.publish(rows, now, SHA)


def test_distinct_effective_weeks_must_reconcile_before_install():
    rows = [{"record_type": "effective_day", "effective_date": stamp, "indexed_label_records": 1,
             "source_last_updated": "2025-01-01"} for stamp in ("2024-12-29", "2024-12-30")]
    with patch.object(refresh, "install") as install, patch.object(refresh, "statement",
            return_value=[["2", "2", "1", "true"]]), pytest.raises(ValueError, match="weeks"):
        refresh.publish(rows, datetime.now(timezone.utc).isoformat(), SHA)
    install.assert_not_called()
