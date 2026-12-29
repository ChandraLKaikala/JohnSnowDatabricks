"""Publication tests use generated rows and a simulated SQL transport, with no secrets."""
import json
import os
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import MagicMock, patch

from public_data import refresh as runner

SHA = "c" * 40
INDEX_DATE = "2025-01-01"
ROWS = [{"code": value, "source_last_updated": INDEX_DATE} for value in ("a", "b")]
OK = [["2", "2", "2", "true"]]


class PublicWindowTests(unittest.TestCase):
    def test_no_unreviewed_network_target(self):
        with patch.object(runner, "request_json") as send:
            for url in ("http://" + runner.source.HOST, "https://user@" + runner.source.HOST,
                        "https://" + runner.source.HOST + ".invalid"):
                with self.assertRaises(ValueError):
                    runner.fetch(url)
            with patch.dict(os.environ, {"DATABRICKS_HOST": "https://example.invalid"}):
                with self.assertRaises(ValueError):
                    runner.statement("SELECT 1")
            send.assert_not_called()

    def test_http_json_reports_ambiguous_payloads(self):
        response = MagicMock()
        response.status = 200
        with patch.object(runner, "build_opener") as opener:
            opener.return_value.open.return_value.__enter__.return_value = response
            for body in (b'{"meta":{"skip":1,"skip":0}}', b'{"value":NaN}', b'{"value":Infinity}'):
                response.read.return_value = body
                with self.assertRaises(ValueError):
                    runner.request_json(object(), 100)

    def test_staged_snapshot_is_bounded_before_parsing(self):
        with TemporaryDirectory() as directory, patch.dict(os.environ, {
            "RUNNER_TEMP": directory, "GITHUB_SHA": SHA, "GITHUB_REF": "refs/heads/main",
        }), patch.object(runner, "publish") as publish:
            path = Path(directory) / "public-window.json"
            path.write_bytes(b" " * (2 * runner.MAX_SIZE))
            with self.assertRaisesRegex(ValueError, "oversized"):
                runner.main("publish")
            path.write_text(json.dumps({"observed": "invalid", "rows": ROWS, "revision": SHA}))
            os.environ["FDA_SNAPSHOT_DIGEST"] = runner.digest(path.read_text())
            with self.assertRaisesRegex(ValueError, "staged window"):
                runner.main("publish")
            publish.assert_not_called()

    def test_reordering_does_not_issue_another_snapshot(self):
        self.assertEqual(runner.pack(ROWS), runner.pack(ROWS[::-1]))
        self.assertNotEqual(runner.pack(ROWS), runner.pack(ROWS[:1]))
        for rows in [[], [None], [{}], ROWS * 2, [{"n": float("nan")}], ROWS * runner.MAX_ROWS]:
            with self.assertRaises(ValueError):
                runner.pack(rows)

    def test_incomplete_or_stale_candidate_is_never_installed(self):
        now = datetime.now(timezone.utc)
        with patch.object(runner, "install") as install, patch.object(runner, "statement") as sql:
            for offset in (-31, 4):
                with self.assertRaises(ValueError):
                    runner.publish(ROWS, (now + timedelta(minutes=offset)).isoformat(), SHA)
            sql.assert_not_called()
            for invalid in ([], [["2", "1", "1", "true"]], [["2", "2", "0", "true"]],
                            [["2", "2", "2", "false"]], OK * 2):
                sql.return_value = invalid
                with self.assertRaises(ValueError):
                    runner.publish(ROWS, now.isoformat(), SHA)
            install.assert_not_called()

    def test_foreign_objects_stop_bootstrap(self):
        for existing in (([], [["another project"]]), ([], [[runner.MARKER]], [["gold", None, "VIEW", "UNKNOWN_DATA_SOURCE_FORMAT"]])):
            with patch.object(runner, "statement", side_effect=existing) as sql:
                with self.assertRaises(ValueError):
                    runner.install()
                self.assertEqual(sql.call_count, len(existing))

    def test_matching_comments_do_not_certify_foreign_or_conflicting_objects(self):
        defs = runner.definitions(runner.SCHEMA + ".")
        tags = {name: runner.MARKER + " " + runner.digest(query) for name, query in defs.items()}
        for objects in (
            [["snapshots", runner.MARKER, "VIEW", "UNKNOWN_DATA_SOURCE_FORMAT"]],
            [["snapshots", runner.MARKER, "EXTERNAL", "DELTA"]],
            [["snapshots", runner.MARKER, "MANAGED", "PARQUET"]],
            [["bronze", tags["bronze"], "MANAGED", "DELTA"]],
            [["bronze", tags["bronze"], "VIEW", "UNKNOWN_DATA_SOURCE_FORMAT"]] * 2,
        ):
            with self.subTest(objects=objects), patch.object(
                runner, "statement", side_effect=[[], [[runner.MARKER]], objects],
            ) as sql:
                with self.assertRaisesRegex(ValueError, "Unrecognized|Conflicting"):
                    runner.install()
                self.assertEqual(sql.call_count, 3)

    def test_matching_existing_types_do_not_trigger_bootstrap_writes(self):
        defs = runner.definitions(runner.SCHEMA + ".")
        objects = [["snapshots", runner.MARKER, "MANAGED", "DELTA"]]
        objects += [[name, runner.MARKER + " " + runner.digest(sql), "VIEW", "UNKNOWN_DATA_SOURCE_FORMAT"]
                    for name, sql in defs.items()]
        views = [[name, definition.strip()] for name, definition in defs.items()]
        with patch.object(runner, "statement", side_effect=[[], [[runner.MARKER]], objects, views]) as sql:
            runner.install()
        self.assertEqual(sql.call_count, 4)

    def test_public_view_comment_cannot_certify_a_changed_definition(self):
        definitions = runner.definitions(runner.SCHEMA + ".")
        definition = definitions["gold"]
        objects = [["snapshots", runner.MARKER, "MANAGED", "DELTA"],
                   ["gold", runner.MARKER + " " + runner.digest(definition), "VIEW", "UNKNOWN_DATA_SOURCE_FORMAT"]]
        for evidence in ([], [["gold", None]], [["gold", "SELECT 0"]], [["gold", definition]] * 2):
            with self.subTest(evidence=evidence), patch.object(
                    runner, "statement", side_effect=[[], [[runner.MARKER]], objects, evidence],
            ) as sql:
                with self.assertRaisesRegex(ValueError, "view definition"):
                    runner.install()
                self.assertEqual(sql.call_count, 4)

    def test_source_changed_after_count_verification_does_not_satisfy_reconciliation(self):
        observed = datetime.now(timezone.utc).isoformat()
        rows = [{"code": "fixture", "source_last_updated": INDEX_DATE}]
        result = [["1", "1", "1", "true"]]
        identity = runner.digest(runner.pack(rows))
        conflicting = [[identity, identity, SHA, observed, runner.source.SOURCE_NAME, runner.source.SOURCE_URL]] * 2
        with patch.object(runner, "install"), patch.object(
            runner, "statement", side_effect=[result, [], result, conflicting],
        ) as sql:
            with self.assertRaisesRegex(ValueError, "readback"):
                runner.publish(rows, observed, SHA)
        self.assertRegex(sql.call_args.args[0], r"(?is)LIMIT\s+2")

    def test_sql_bindings_and_post_commit_reconciliation(self):
        now = datetime.now(timezone.utc).isoformat()
        rows = [{"value": "'; SELECT 9 --", "source_last_updated": INDEX_DATE}]
        expected = [["1", "1", "1", "true"]]
        snapshot = runner.digest(runner.pack(rows))
        for observed in (snapshot, "incorrect"):
            proof = [[snapshot, observed, SHA, now, runner.source.SOURCE_NAME, runner.source.SOURCE_URL]]
            with patch.object(runner, "install"), patch.object(runner, "statement",
                    side_effect=[expected, [], expected, proof]) as sql:
                if observed == snapshot:
                    runner.publish(rows, now, SHA)
                else:
                    with self.assertRaises(ValueError):
                        runner.publish(rows, now, SHA)
                insert, parameters = sql.call_args_list[1].args
                self.assertNotIn("SELECT 9", insert)
                self.assertEqual(parameters["id"], snapshot)
                self.assertEqual(json.loads(json.loads(parameters["payload"])[0]), rows[0])

    def test_dashboard_sources_are_local_public_views(self):
        paths = [path for path in Path(runner.__file__).parent.glob("*.lvdash.json")
                 if not path.name.endswith("_history.lvdash.json")]
        self.assertEqual(len(paths), 1)
        dashboard = json.loads(paths[0].read_text())
        datasets = {item["name"]: item for item in dashboard["datasets"]}
        referenced = set()
        for page in dashboard["pages"]:
            source = {"Current": runner.SCHEMA + ".gold",
                      "History": runner.SCHEMA + "_history.observations"}[page["displayName"]]
            for entry in page["layout"]:
                for widget_query in entry["widget"].get("queries", []):
                    name = widget_query["query"]["datasetName"]
                    referenced.add(name)
                    query = "".join(datasets[name]["queryLines"]).replace("`", "")
                    self.assertIn(source, query)
                    self.assertTrue(query.startswith(("SELECT ", "WITH ")))
        self.assertEqual(referenced, set(datasets))

    def test_workflow_fetch_rejects_foreign_revision_before_upstream_calls(self):
        with TemporaryDirectory() as directory, patch.dict(os.environ, {
            "RUNNER_TEMP": directory, "GITHUB_SHA": "wrong", "GITHUB_REF": "refs/heads/main",
        }), patch.object(runner.source, "feed") as upstream:
            with self.assertRaisesRegex(ValueError, "revision or branch"):
                runner.main("fetch")
            upstream.assert_not_called()

    def test_matching_payload_does_not_certify_invalid_snapshot_provenance(self):
        now = datetime.now(timezone.utc).isoformat()
        rows = [{"code": "fixture", "source_last_updated": INDEX_DATE}]
        expected = [["1", "1", "1", "true"]]
        key = runner.digest(runner.pack(rows))
        for receipt in (
            [key, key],
            [key, key, "not-a-revision", now, runner.source.SOURCE_NAME, runner.source.SOURCE_URL],
            [key, key, SHA, "not-a-timestamp", runner.source.SOURCE_NAME, runner.source.SOURCE_URL],
            [key, key, SHA, now, "Unknown origin", runner.source.SOURCE_URL],
            [key, key, SHA, now, runner.source.SOURCE_NAME, "https://example.invalid"],
        ):
            with self.subTest(receipt=receipt), patch.object(runner, "install"), patch.object(
                runner, "statement", side_effect=[expected, [], expected, [receipt]],
            ):
                with self.assertRaisesRegex(ValueError, "readback"):
                    runner.publish(rows, now, SHA)

    def test_snapshot_projection_requires_canonical_count(self):
        for invalid in ("01", "+1", " 1", "1\n", True):
            with self.subTest(invalid=invalid), self.assertRaises(ValueError):
                runner.verify([["1", "1", invalid, "true"]], 1)

    def test_public_source_transport_accepts_only_the_reviewed_openfda_path(self):
        with patch.object(runner, "request_json") as send:
            for path in ("/", "/download", "/drug/label.json%2f", "//drug/label.json"):
                with self.assertRaisesRegex(ValueError, "endpoint"):
                    runner.fetch("https://" + runner.source.HOST + path)
            send.assert_not_called()

    def test_snapshot_requires_bounded_daily_total_before_publication(self):
        rows = [{"record_type": "effective_day", "indexed_label_records": 2**63 - 1},
                {"record_type": "effective_day", "indexed_label_records": 1}]
        with patch.object(runner, "statement") as sql:
            with self.assertRaisesRegex(ValueError, "signed 64-bit"):
                runner.publish(rows, datetime.now(timezone.utc).isoformat(), SHA)
            sql.assert_not_called()

    def test_new_snapshot_cannot_supersede_a_newer_fda_index(self):
        observed = datetime.now(timezone.utc).isoformat()
        rows = [{"source_last_updated": "2025-01-01"}]
        result = [["1", "1", "1", "true"]]
        with patch.object(runner, "install"), patch.object(
            runner, "statement", side_effect=[result, [], result, []],
        ) as sql:
            with self.assertRaisesRegex(ValueError, "readback"):
                runner.publish(rows, observed, SHA)
        query, params = sql.call_args_list[1].args
        self.assertIn("source_last_updated > CAST(:index_date AS DATE)", query)
        self.assertEqual(params["index_date"], "2025-01-01")
