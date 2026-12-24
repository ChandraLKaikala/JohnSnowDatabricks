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
                    return {"statement_id": ID, "status": {
                        "state": "RUNNING" if phase == "LOST" else phase,
                    }}
                with patch.object(refresh, "request_json", side_effect=reply):
                    if phase == "SUCCEEDED":
                        self.assertEqual(refresh.statement("SELECT 1"), [])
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
