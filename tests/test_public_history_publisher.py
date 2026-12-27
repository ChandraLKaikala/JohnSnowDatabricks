"""Regression tests for replay-safe public history writes."""
import json
import os
import tempfile
import unittest
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from public_data import publish_history as publisher


OBSERVED = datetime.now(timezone.utc).isoformat()


class HistoryPublicationTest(unittest.TestCase):
    def test_fetch_receipt_and_parquet_use_the_same_observation_date(self):
        fetched = datetime(2026, 1, 4, 23, 59, tzinfo=timezone.utc)
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {
            "RUNNER_TEMP": directory, "GITHUB_SHA": "a" * 40, "GITHUB_REF": "refs/heads/main",
            "GITHUB_OUTPUT": str(Path(directory) / "fetch.outputs"),
        }), patch.object(publisher, "datetime", wraps=datetime) as clock:
            def build(path, day):
                self.assertEqual(day, fetched.date())
                path.write_bytes(b"PAR1fixturePAR1")
                clock.now.return_value = fetched + timedelta(minutes=5)

            clock.now.return_value = fetched
            with patch.object(publisher.history, "build", side_effect=build):
                publisher.main("fetch")
            path = Path(directory) / "public-history.parquet"
            self.assertEqual(json.loads(path.with_suffix(".json").read_text()), {
                "revision": "a" * 40, "digest": publisher.file_digest(path), "observed_at": fetched.isoformat(),
            })

    def test_publish_uses_fetch_day_when_the_utc_week_changes(self):
        fetched = datetime(2026, 1, 4, 23, 59, tzinfo=timezone.utc)
        publishing = fetched + timedelta(minutes=5)
        expected_rows = "11682"  # 2010-01-01 through 2025-12-28, two product types.
        marker = publisher.MARKER
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "batch.parquet"
            path.write_bytes(b"PAR1fixturePAR1")
            with (
                patch.object(publisher, "datetime", wraps=datetime) as clock,
                patch.object(publisher.refresh, "statement", side_effect=[
                    [], [[marker]], [], [[marker, "MANAGED"]], [[marker, "DELTA", "MANAGED"]],
                    [[expected_rows, expected_rows, "25", "0", "1", "2026-01-04", "1", "7"]],
                    [[expected_rows, expected_rows, "2026-01-04", "0"]], [], [[expected_rows, expected_rows, "0"]],
                ]) as sql,
                patch.object(publisher, "files_request"),
                patch.dict(os.environ, {"GITHUB_RUN_ID": "42", "GITHUB_RUN_ATTEMPT": "1"}),
            ):
                clock.now.return_value = publishing
                publisher.publish(path, "a" * 40, publisher.file_digest(path), fetched.isoformat())
            self.assertEqual(sql.call_args_list[5].args[1], {
                "coverage_start": "2010-01-01", "coverage_end": "2025-12-28", "today": "2026-01-04",
            })

    def test_stale_future_and_non_utc_artifacts_do_not_access_workspace(self):
        now = datetime.now(timezone.utc)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "batch.parquet"
            path.write_bytes(b"PAR1fixturePAR1")
            digest = publisher.file_digest(path)
            with (
                patch.object(publisher.refresh, "statement") as sql,
                patch.object(publisher, "files_request") as files,
                patch.dict(os.environ, {"GITHUB_RUN_ID": "42", "GITHUB_RUN_ATTEMPT": "1"}),
            ):
                for malformed in ((now - timedelta(minutes=31)).isoformat(), (now + timedelta(minutes=1)).isoformat(),
                                  now.replace(tzinfo=None).isoformat(), now.isoformat().replace("T", " "), None):
                    with self.subTest(malformed=malformed), self.assertRaises(ValueError):
                        publisher.publish(path, "a" * 40, digest, malformed)
                sql.assert_not_called()
                files.assert_not_called()

    def test_merge_uses_stable_key_and_changes_only(self):
        columns = ("source_key", "price", "source_last_updated")
        with patch.object(publisher, "history", SimpleNamespace(METADATA_COLUMNS=("source_last_updated",))):
            sql = publisher.merge_sql("isolated.observations", "source_rows", columns, "source_key")
        self.assertIn("ON dst.source_key = src.source_key", sql)
        self.assertIn("dst.source_last_updated <= src.source_last_updated", sql)
        self.assertIn("AND (NOT (dst.price <=> src.price)) THEN UPDATE", sql)
        self.assertNotIn("dst.source_last_updated <=>", sql)
        self.assertIn("WHEN NOT MATCHED THEN INSERT", sql)
        self.assertNotIn("NOT MATCHED BY SOURCE", sql)

    def test_incomplete_parquet_is_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            file = Path(directory) / "batch.parquet"
            file.write_bytes(b"PAR1 payload")
            with self.assertRaisesRegex(ValueError, "Incomplete"):
                publisher.file_digest(file)

    def test_mismatched_revision_is_rejected_before_network(self):
        with tempfile.TemporaryDirectory() as directory, patch.object(publisher.refresh, "statement") as sql:
            file = Path(directory) / "batch.parquet"
            with self.assertRaises(ValueError):
                publisher.publish(file, "invalid", "missing", OBSERVED)
            sql.assert_not_called()

    def test_existing_keys_are_checked_before_the_merge(self):
        marker = publisher.MARKER
        for matches, can_merge in (
            ([["3", "2", None, "0"]], False),
            ([["2", "2", None]], False),
            ([["2", "2", None, "1"]], False),
            ([["2", "2", None, None]], False),
            ([["2", "2", None, "0"]], True),
        ):
            with self.subTest(matches=matches), tempfile.TemporaryDirectory() as directory:
                responses = [
                    [], [[marker]], [], [[marker, "MANAGED"]], [[marker, "DELTA", "MANAGED"]],
                    [["2", "2", "5", "0", "1", "2025-01-01", "1", "7"]], matches, [], [["2", "2", "0"]],
                ]
                batch = Path(directory) / "batch.parquet"
                batch.write_bytes(b"PAR1fixturePAR1")
                digest = publisher.file_digest(batch)
                with (
                    patch.object(publisher.refresh, "statement", side_effect=responses) as sql,
                    patch.object(publisher, "files_request") as files,
                    patch.object(publisher.history, "coverage_dates", return_value=(date(2025, 1, 1),) * 2),
                    patch.dict(os.environ, {"GITHUB_RUN_ID": "42", "GITHUB_RUN_ATTEMPT": "1"}),
                ):
                    if can_merge:
                        publisher.publish(batch, "a" * 40, digest, OBSERVED)
                    else:
                        with self.assertRaisesRegex(ValueError, "invalid provenance" if len(matches[0]) == 4
                                                    and matches[0][-1] != "0" else "duplicate existing history keys"):
                            publisher.publish(batch, "a" * 40, digest, OBSERVED)
                queries = [call.args[0] for call in sql.call_args_list]
                self.assertEqual(sql.call_args_list[6].args[1]["observed"], OBSERVED)
                if can_merge:
                    self.assertEqual(sql.call_args_list[7].args[1]["observed"], OBSERVED)
                self.assertIn("FULL OUTER JOIN", queries[6])
                self.assertTrue(queries[6].startswith("SELECT count(*)"))
                self.assertEqual(sum("MERGE INTO" in query for query in queries), int(can_merge))
                self.assertEqual(
                    [call.args[0] for call in files.call_args_list],
                    ["PUT", "DELETE"] if can_merge else ["PUT"],
                )

    def test_magic_only_is_not_a_parquet_artifact(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "batch.parquet"
            for data in (b"PAR1", b"PAR1PAR1"):
                path.write_bytes(data)
                with self.assertRaises(ValueError):
                    publisher.file_digest(path)

    def test_invalid_attempt_and_metadata_stop_before_workspace_changes(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "batch.parquet"
            path.write_bytes(b"PAR1fixturePAR1")
            digest = publisher.file_digest(path)
            with (
                patch.object(publisher.refresh, "statement") as sql,
                patch.dict(os.environ, {"GITHUB_RUN_ID": "invalid", "GITHUB_RUN_ATTEMPT": "1"}),
            ):
                with self.assertRaisesRegex(ValueError, "run attempt"):
                    publisher.publish(path, "a" * 40, digest, OBSERVED)
                with patch.object(publisher.history, "METADATA_COLUMNS", ("missing",), create=True):
                    with self.assertRaisesRegex(ValueError, "metadata contract"):
                        publisher.publish(path, "a" * 40, digest, OBSERVED)
                sql.assert_not_called()

    def test_external_delta_cannot_be_adopted_using_only_a_marker(self):
        marker = publisher.MARKER
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "batch.parquet"
            path.write_bytes(b"PAR1fixturePAR1")
            digest = publisher.file_digest(path)
            with (
                patch.object(publisher.refresh, "statement", side_effect=[
                    [], [[marker]], [], [[marker, "MANAGED"]], [[marker, "DELTA", "EXTERNAL"]],
                ]),
                patch.object(publisher, "files_request") as files,
                patch.dict(os.environ, {"GITHUB_RUN_ID": "42", "GITHUB_RUN_ATTEMPT": "1"}),
            ):
                with self.assertRaisesRegex(ValueError, "Unrecognized public history table"):
                    publisher.publish(path, "a" * 40, digest, OBSERVED)
                files.assert_not_called()

    def test_manifest_rejects_duplicate_unknown_and_oversized_fields(self):
        revision = "a" * 40
        digest = "b" * 64
        valid = f'{{"revision": "{revision}", "digest": "{digest}", "observed_at": "{OBSERVED}"}}'
        invalid = (
            valid.replace('"digest"', '"revision": "wrong", "digest"'),
            valid.replace('"digest"', '"unknown": 1, "digest"'),
            valid + " " * 513,
        )
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.dict(os.environ, {"RUNNER_TEMP": directory, "GITHUB_SHA": revision,
                                    "GITHUB_REF": "refs/heads/main"}),
            patch.object(publisher, "publish") as publish,
        ):
            receipt = Path(directory) / "public-history.json"
            for contents in invalid:
                receipt.write_text(contents)
                os.environ["FDA_HISTORY_DIGEST"] = publisher.refresh.digest(contents)
                with self.assertRaises(ValueError):
                    publisher.main("publish")
            publish.assert_not_called()
            receipt.write_text(valid)
            os.environ["FDA_HISTORY_DIGEST"] = publisher.refresh.digest(valid)
            publisher.main("publish")
            publish.assert_called_once_with(receipt.with_suffix(".parquet"), revision, digest, OBSERVED)

    def test_bad_workflow_revision_rejects_fetch_before_upstream_requests(self):
        with (
            tempfile.TemporaryDirectory() as directory,
            patch.dict(os.environ, {"RUNNER_TEMP": directory, "GITHUB_SHA": "unversioned",
                                    "GITHUB_REF": "refs/heads/main"}),
            patch.object(publisher.history, "build") as build,
        ):
            with self.assertRaisesRegex(ValueError, "revision or branch"):
                publisher.main("fetch")
            build.assert_not_called()

    def test_foreign_workspace_is_rejected_before_upload(self):
        with patch.dict(os.environ, {"DATABRICKS_HOST": "https://example.invalid", "DATABRICKS_TOKEN": "test"}):
            with self.assertRaisesRegex(ValueError, "authorized workspace"):
                publisher.files_request("PUT", "/Volumes/example/project/staging/a.parquet", Path("not-opened"))

    def test_history_attempt_rejects_noncanonical_workflow_identity(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "batch.parquet"
            path.write_bytes(b"PAR1fixturePAR1")
            digest = publisher.file_digest(path)
            for id, attempt in (("0", "1"), ("01", "1"), ("42", "0"), ("42", "01")):
                with self.subTest(id=id, attempt=attempt), patch.dict(os.environ, {
                    "GITHUB_RUN_ID": id, "GITHUB_RUN_ATTEMPT": attempt,
                }), patch.object(publisher.refresh, "statement", return_value=[]) as sql:
                    with self.assertRaisesRegex(ValueError, "run attempt"):
                        publisher.publish(path, "a" * 40, digest, OBSERVED)
                    sql.assert_not_called()

    def test_upload_rechecks_exact_parquet_digest_before_network(self):
        with tempfile.TemporaryDirectory() as directory, patch.dict(os.environ, {
            "DATABRICKS_HOST": publisher.refresh.WORKSPACE, "DATABRICKS_TOKEN": "test",
        }), patch.object(publisher, "build_opener") as opener:
            path = Path(directory) / "batch.parquet"
            path.write_bytes(b"PAR1fixturePAR1")
            digest = publisher.file_digest(path)
            path.write_bytes(b"PAR1changedPAR1")
            with self.assertRaisesRegex(ValueError, "digest"):
                publisher.files_request("PUT", "/Volumes/fixture", path, expected_digest=digest)
            opener.return_value.open.assert_not_called()

    def test_history_content_receipt_preflight_is_required_before_delta_merge(self):
        marker = publisher.MARKER
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "batch.parquet"
            path.write_bytes(b"PAR1fixturePAR1")
            digest = publisher.file_digest(path)
            with (
                patch.object(publisher.refresh, "statement", side_effect=[
                    [], [[marker]], [], [[marker, "MANAGED"]], [[marker, "DELTA", "MANAGED"]],
                    [["1", "1", "8", "1", "1"]],
                ]) as sql,
                patch.object(publisher, "files_request"),
                patch.dict(os.environ, {"GITHUB_RUN_ID": "42", "GITHUB_RUN_ATTEMPT": "1"}),
            ):
                with self.assertRaisesRegex(ValueError, "evidence"):
                    publisher.publish(path, "a" * 40, digest, OBSERVED)
                self.assertTrue(all("MERGE INTO" not in call.args[0] for call in sql.call_args_list))

    def test_staged_history_only_merges_complete_nonfuture_single_index_batches(self):
        start = date(2025, 1, 1)
        for evidence in (["1", "1", "5", "0", "1", "2025-01-01", "1", "7"],
                         ["2", "2", "5", "1", "1", "2025-01-01", "1", "7"],
                         ["2", "2", "5", "0", "2", "2025-01-01", "1", "7"],
                         ["2", "2", "5", "0", "0", "2025-01-01", "1", "7"],
                         ["2", "2", "5", "0", "1", "2025-01-01", "0", "0"],
                         ["2", "2", "5", "0", "1", "2025-01-01", "2", str(2**63)]):
            with self.subTest(evidence=evidence), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "batch.parquet"
                path.write_bytes(b"PAR1fixturePAR1")
                with patch.object(publisher.refresh, "statement", side_effect=[
                    [], [[publisher.MARKER]], [], [[publisher.MARKER, "MANAGED"]], [],
                    [evidence],
                ]) as sql, patch.object(publisher, "files_request"), patch.object(
                    publisher.history, "coverage_dates", return_value=(start, start),
                ), patch.dict(os.environ, {"GITHUB_RUN_ID": "42", "GITHUB_RUN_ATTEMPT": "1"}):
                    with self.assertRaisesRegex(ValueError, "batch has"):
                        publisher.publish(path, "a" * 40, publisher.file_digest(path), OBSERVED)
                proof, params = sql.call_args.args
                self.assertIn("effective_date NOT BETWEEN", proof)
                self.assertIn("source_last_updated > CAST(:today AS DATE)", proof)
                self.assertEqual((params["coverage_start"], params["coverage_end"]), (start.isoformat(),) * 2)

    def test_an_older_fda_index_cannot_overwrite_newer_stored_evidence(self):
        start = date(2025, 1, 1)
        marker = publisher.MARKER
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "batch.parquet"
            path.write_bytes(b"PAR1fixturePAR1")
            with (
                patch.object(publisher.refresh, "statement", side_effect=[
                    [], [[marker]], [], [[marker, "MANAGED"]], [[marker, "DELTA", "MANAGED"]],
                    [["2", "2", "5", "0", "1", "2025-01-01", "1", "7"]], [["2", "2", "2025-01-02", "0"]],
                ]) as sql,
                patch.object(publisher, "files_request"),
                patch.object(publisher.history, "coverage_dates", return_value=(start, start)),
                patch.dict(os.environ, {"GITHUB_RUN_ID": "42", "GITHUB_RUN_ATTEMPT": "1"}),
            ):
                with self.assertRaisesRegex(ValueError, "older than the stored FDA index date"):
                    publisher.publish(path, "a" * 40, publisher.file_digest(path), OBSERVED)
            self.assertFalse(any("MERGE INTO" in call.args[0] for call in sql.call_args_list))

    def test_bad_stored_provenance_cannot_certify_history_readback(self):
        start = date(2025, 1, 1)
        marker = publisher.MARKER
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "batch.parquet"
            path.write_bytes(b"PAR1fixturePAR1")
            with (
                patch.object(publisher.refresh, "statement", side_effect=[
                    [], [[marker]], [], [[marker, "MANAGED"]], [[marker, "DELTA", "MANAGED"]],
                    [["2", "2", "5", "0", "1", "2025-01-01", "1", "7"]], [["2", "2", "2025-01-01", "0"]],
                    [], [["2", "2", "1"]],
                ]) as sql,
                patch.object(publisher, "files_request") as files,
                patch.object(publisher.history, "coverage_dates", return_value=(start, start)),
                patch.dict(os.environ, {"GITHUB_RUN_ID": "42", "GITHUB_RUN_ATTEMPT": "1"}),
            ):
                with self.assertRaisesRegex(ValueError, "readback found differences"):
                    publisher.publish(path, "a" * 40, publisher.file_digest(path), OBSERVED)
            self.assertEqual([call.args[0] for call in files.call_args_list], ["PUT"])
            check = sql.call_args.args[0]
            self.assertIn("dst.source_revision IS NULL", check)
            self.assertIn("dst.history_id IS NULL", check)
            self.assertIn("dst.ingested_at > current_timestamp()", check)
