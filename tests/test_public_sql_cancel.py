"""Public SQL publisher requests cancellation when it loses terminal status."""
import os
import unittest
from unittest.mock import MagicMock, patch

from public_data import refresh


ID = "12345678-1234-1234-1234-123456789abc"


class PublicSqlCancelTests(unittest.TestCase):
    def test_cancel_only_when_terminal_state_is_unknown(self):
        for phase in ("RUNNING", "LOST", "SUCCEEDED", "FAILED"):
            with self.subTest(phase=phase), patch.dict(os.environ, {
                "DATABRICKS_HOST": refresh.WORKSPACE, "DATABRICKS_TOKEN": "fixture",
            }), patch.object(refresh.time, "sleep"), patch.object(
                refresh.time, "monotonic", side_effect=iter(range(0, 300, 3)),
            ), patch.object(refresh, "build_opener") as opener:
                request = opener.return_value.open
                response = MagicMock()
                request.return_value = response
                def reply(req, limit, *, timeout):
                    if phase == "LOST" and req.get_method() == "GET":
                        raise OSError("poll interrupted")
                    return {
                        "statement_id": ID, "status": {"state": "RUNNING" if phase == "LOST" else phase},
                        "manifest": {"truncated": False, "format": "JSON_ARRAY",
                                     "total_chunk_count": 0, "total_row_count": 0},
                        "result": {},
                    }
                with patch.object(refresh, "request_json", side_effect=reply):
                    if phase == "SUCCEEDED":
                        self.assertEqual(refresh.statement("SELECT 1 WHERE FALSE"), [])
                    else:
                        with self.assertRaises(OSError if phase == "LOST" else RuntimeError):
                            refresh.statement("SELECT 1")
                if phase in {"RUNNING", "LOST"}:
                    request.assert_called_once()
                    args, kwargs = request.call_args
                    self.assertEqual(args[0].get_method(), "POST")
                    self.assertTrue(args[0].full_url.endswith(f"/{ID}/cancel"))
                    self.assertEqual(kwargs["timeout"], 10)
                else:
                    request.assert_not_called()

    def test_slow_pending_responses_share_one_polling_budget(self):
        import socket

        clock = 100.0
        gaps = []

        def sleep(seconds):
            nonlocal clock
            clock += seconds

        def reply(req, limit, *, timeout=40):
            nonlocal clock
            result = {"statement_id": ID, "status": {"state": "RUNNING"}}
            if req.get_method() == "GET":
                gaps.append(timeout)
                latency = 38
                clock += min(timeout, latency)
                if timeout < latency:
                    raise socket.timeout("poll request reached its budget")
            return result

        with patch.dict(os.environ, {
            "DATABRICKS_HOST": refresh.WORKSPACE, "DATABRICKS_TOKEN": "fixture",
        }), patch.object(refresh.time, "sleep", side_effect=sleep), patch.object(
            refresh.time, "monotonic", side_effect=lambda: clock,
        ), patch.object(refresh, "request_json", side_effect=reply), patch.object(
            refresh, "build_opener",
        ) as opener:
            with self.assertRaises(socket.timeout):
                refresh.statement("SELECT 1")
        self.assertEqual(gaps, [40, 40, 35])
        self.assertEqual(clock, 220)
        self.assertTrue(opener.return_value.open.call_args.args[0].full_url.endswith(f"/{ID}/cancel"))


    def test_poll_response_cannot_replace_the_original_statement(self):
        replies = [
            {"statement_id": ID, "status": {"state": "RUNNING"}},
            {"statement_id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", "status": {"state": "SUCCEEDED"}},
        ]
        with patch.dict(os.environ, {
            "DATABRICKS_HOST": refresh.WORKSPACE, "DATABRICKS_TOKEN": "fixture",
        }), patch.object(refresh.time, "sleep"), patch.object(
            refresh, "request_json", side_effect=replies,
        ), patch.object(refresh, "build_opener") as opener:
            with self.assertRaisesRegex(RuntimeError, "statement identity changed"):
                refresh.statement("SELECT 1")
            self.assertTrue(opener.return_value.open.call_args.args[0].full_url.endswith(f"/{ID}/cancel"))

    def test_rejects_partial_or_inconsistent_inline_results(self):
        cases = (
            ({"truncated": False}, {"next_chunk_index": 1, "data_array": [["1"]]}),
            ({"total_chunk_count": 2}, {"data_array": [["1"]]}),
            ({"total_row_count": 2}, {"data_array": [["1"]]}),
            ({"total_row_count": 1}, {}),
            ({"total_row_count": 1}, {"data_array": {"not": "rows"}}),
        )
        with patch.dict(os.environ, {
            "DATABRICKS_HOST": refresh.WORKSPACE, "DATABRICKS_TOKEN": "fixture",
        }):
            for manifest, result in cases:
                with self.subTest(manifest=manifest, result=result), patch.object(
                    refresh, "request_json", return_value={
                        "statement_id": ID, "status": {"state": "SUCCEEDED"},
                        "manifest": manifest, "result": result,
                    },
                ):
                    with self.assertRaisesRegex(RuntimeError, "incomplete"):
                        refresh.statement("SELECT 1")

    def test_statement_identifier_requires_canonical_uuid_shape(self):
        reply = {"statement_id": "-" * 36, "status": {"state": "SUCCEEDED"}}
        with patch.dict(os.environ, {
            "DATABRICKS_HOST": refresh.WORKSPACE, "DATABRICKS_TOKEN": "fixture",
        }), patch.object(refresh, "request_json", return_value=reply):
            with self.assertRaisesRegex(ValueError, "statement ID"):
                refresh.statement("SELECT 1")


    def test_success_with_missing_result_metadata_does_not_certify_query(self):
        response = {"statement_id": ID, "status": {"state": "SUCCEEDED"}}
        with patch.dict(os.environ, {
            "DATABRICKS_HOST": refresh.WORKSPACE, "DATABRICKS_TOKEN": "fixture",
        }), patch.object(refresh, "request_json", return_value=response):
            with self.assertRaisesRegex(RuntimeError, "incomplete"):
                refresh.statement("SELECT 1")
            self.assertEqual(refresh.statement("INSERT INTO fixture SELECT 1", require_rows=False), [])

    def test_inline_result_byte_count_must_match_manifest(self):
        for size in (7, 8, True, -1, "7"):
            response = {
                "statement_id": ID, "status": {"state": "SUCCEEDED"},
                "manifest": {
                    "truncated": False, "total_row_count": 1, "total_chunk_count": 1,
                    "total_byte_count": 7, "chunks": [
                        {"chunk_index": 0, "row_offset": 0, "row_count": 1, "byte_count": 7}
                    ],
                },
                "result": {"data_array": [["one"]], "byte_count": size},
            }
            with self.subTest(size=size), patch.dict(os.environ, {
                "DATABRICKS_HOST": refresh.WORKSPACE, "DATABRICKS_TOKEN": "fixture",
            }), patch.object(refresh, "request_json", return_value=response):
                if size == 7:
                    self.assertEqual(refresh.statement("SELECT 'one'"), [["one"]])
                else:
                    with self.assertRaisesRegex(RuntimeError, "byte counts"):
                        refresh.statement("SELECT 'one'")

    def test_rejects_result_shape_format_and_external_representations(self):
        for changed_manifest, changed_chunk in (
            ({"format": "CSV"}, {}),
            ({"truncated": 0}, {}),
            ({"total_row_count": True}, {}),
            ({"total_row_count": 21}, {"data_array": [["x"] for _ in range(21)], "row_count": 21}),
            ({"total_chunk_count": True}, {}),
            ({}, {"external_links": [{"external_link": "https://fixture.invalid"}]}),
            ({}, {"row_count": 0}),
            ({}, {"row_offset": 1}),
            ({}, {"chunk_index": 1}),

        ):
            with self.subTest(manifest=changed_manifest, result=changed_chunk), patch.dict(os.environ, {
                "DATABRICKS_HOST": refresh.WORKSPACE, "DATABRICKS_TOKEN": "fixture",
            }), patch.object(refresh, "request_json", return_value={
                "statement_id": ID, "status": {"state": "SUCCEEDED"},
                "manifest": {"truncated": False, "total_row_count": 1, "total_chunk_count": 1, **changed_manifest},
                "result": {"data_array": [["1"]], **changed_chunk},
            }):
                with self.assertRaisesRegex(RuntimeError, "incomplete"):
                    refresh.statement("SELECT 1")

    def test_nonfinite_openfda_json_overflow_is_rejected(self):
        for quantum in (b"1e999", b"-1e999", b"NaN", b"Infinity"):
            with self.subTest(value=quantum):
                with self.assertRaisesRegex(ValueError, "non-finite"):
                    refresh.parse_json(b'{"data":[{"metric":' + quantum + b'}]}')
        self.assertEqual(refresh.parse_json(b'{"x": 1e308}')["x"], 1e308)

    def test_validated_read_rejects_missing_final_status_and_requests_cancel(self):
        replies = (
            {"statement_id": ID, "status": {"state": "RUNNING"}},
            {"statement_id": ID, "status": {"state": "unreviewed string"}},
        )
        with patch.dict(os.environ, {
            "DATABRICKS_HOST": refresh.WORKSPACE, "DATABRICKS_TOKEN": "fixture",
        }), patch.object(refresh.time, "sleep"), patch.object(
            refresh, "request_json", side_effect=replies,
        ), patch.object(refresh, "build_opener") as opener:
            with self.assertRaisesRegex(RuntimeError, "invalid statement status") as err:
                refresh.statement("SELECT 1")
            self.assertNotIn("unreviewed", str(err.exception))
            self.assertTrue(opener.return_value.open.call_args.args[0].full_url.endswith(f"/{ID}/cancel"))

    def test_zero_column_acknowledgement_requires_write_only_mode(self):
        receipt = {
            "statement_id": ID, "status": {"state": "SUCCEEDED"},
            "manifest": {"format": "JSON_ARRAY", "schema": {"column_count": 0},
                         "total_chunk_count": 0, "total_row_count": 0, "truncated": False},
            "result": {},
        }
        with patch.dict(os.environ, {
            "DATABRICKS_HOST": refresh.WORKSPACE, "DATABRICKS_TOKEN": "fixture",
        }), patch.object(refresh, "request_json", return_value=receipt):
            self.assertEqual(refresh.statement("CREATE SCHEMA IF NOT EXISTS fixture", require_rows=False), [])
            with self.assertRaisesRegex(RuntimeError, "schema is incomplete"):
                refresh.statement("SELECT 1")
            for schema in ({"column_count": True}, {"column_count": 1},
                           {"column_count": 0, "columns": None}):
                with self.subTest(schema=schema), self.assertRaisesRegex(RuntimeError, "schema is incomplete"):
                    receipt["manifest"]["schema"] = schema
                    refresh.statement("CREATE SCHEMA IF NOT EXISTS fixture", require_rows=False)

    def test_result_metadata_column_count_and_rows_must_reconcile(self):
        fixtures = [
            ({"column_count": 2, "columns": [{"name": "x"}]}, [["1"]]),
            ({"column_count": 1, "columns": [{"name": "x"}]}, [["1", "2"]]),
            ({"column_count": 1, "columns": [{"name": "x"}]}, [[{}]]),
        ]
        for schema, rows in fixtures:
            with self.subTest(schema=schema, rows=rows), patch.dict(os.environ, {
                "DATABRICKS_HOST": refresh.WORKSPACE, "DATABRICKS_TOKEN": "fixture",
            }), patch.object(refresh, "request_json", return_value={
                "statement_id": ID, "status": {"state": "SUCCEEDED"},
                "manifest": {"truncated": False, "total_row_count": 1, "total_chunk_count": 1, "schema": schema},
                "result": {"data_array": rows},
            }):
                with self.assertRaisesRegex(RuntimeError, "incomplete"):
                    refresh.statement("SELECT 1")
