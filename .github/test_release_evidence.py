import json
from pathlib import Path
import tempfile
import unittest

from release_evidence import main, new_record, record_stage, add_digest, load_record, save_record
from unittest.mock import patch


class EvidenceTests(unittest.TestCase):
    def record(self, operation="deploy"):
        return new_record("ChandraLKaikala/retail-ai-free-edition", "a" * 40, "free", operation,
                          run_id=12, attempt=1)

    def test_unexecuted_stages_are_not_claimed(self):
        result = self.record()
        record_stage(result, "core_deployment", "passed")
        self.assertEqual(result["stages"]["model_acceptance"]["status"], "not_run")
        self.assertEqual(result["stages"]["optional_app"]["status"], "not_run")

    def test_plan_cannot_claim_a_deployment_and_deploy_cannot_claim_model_acceptance(self):
        for operation, stage in (("plan", "core_deployment"), ("status", "optional_app"),
                                 ("deploy", "model_acceptance"), ("deploy", "workload_execution")):
            with self.subTest(operation=operation, stage=stage), self.assertRaises(ValueError):
                record_stage(self.record(operation), stage, "passed")

    def test_failed_stage_cannot_be_rewritten(self):
        result = self.record()
        record_stage(result, "core_readback", "failed")
        with self.assertRaisesRegex(ValueError, "terminal"):
            record_stage(result, "core_readback", "passed")

    def test_hashes_do_not_copy_release_inputs(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "plan.json"
            output = Path(directory) / "evidence.json"
            source.write_text('{"private_input":"not-for-artifact"}')
            record = self.record()
            add_digest(record, "plan", source)
            save_record(record, output)
            self.assertNotIn("not-for-artifact", output.read_text())
            self.assertEqual(len(record["input_sha256"]["plan"]), 64)

    def test_rejects_ambiguous_identity(self):
        for repository, sha, target in (("unknown", "a" * 40, "free"),
                                        ("ChandraLKaikala/retail-ai-free-edition", "main", "free"),
                                        ("ChandraLKaikala/retail-ai-free-edition", "a" * 40, "dev")):
            with self.assertRaises(ValueError):
                new_record(repository, sha, target, "deploy")


    def test_workflow_run_requires_paired_and_bounded_attempt_identity(self):
        for run_id, attempt in ((None, 1), (12, None), ("9" * 21, 1), (True, 1)):
            with self.subTest(run_id=run_id, attempt=attempt), self.assertRaises(ValueError):
                new_record("ChandraLKaikala/JohnSnowDatabricks", "a" * 40, "dev", "deploy",
                           run_id=run_id, attempt=attempt)

    def test_identical_stage_repeat_preserves_original_evidence_time(self):
        result = self.record()
        record_stage(result, "plan", "passed")
        result["stages"]["plan"]["observed_at"] = "2026-01-01T00:00:00+00:00"
        record_stage(result, "plan", "passed")
        self.assertEqual(result["stages"]["plan"]["observed_at"], "2026-01-01T00:00:00+00:00")

    def test_duplicate_record_and_oversized_record_are_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "evidence.json"
            record = self.record()
            path.write_text(json.dumps(record).replace("{", '{"repository":"unreviewed",', 1))
            with self.assertRaisesRegex(ValueError, "Duplicate"):
                load_record(path, record)
            with patch("release_evidence.MAX_RECORD_BYTES", 8):
                with self.assertRaisesRegex(ValueError, "too large"):
                    load_record(path, record)

    def test_invalid_resumed_stage_digest_chronology_and_fields_fail_closed(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "evidence.json"
            fresh = self.record("plan")
            for invalid, error in [
                ({"stages": {}}, "evidence stages"),
                ({"debug": "should not enter the output"}, "Cannot reuse"),
                ({"input_sha256": {"plan": "not-a-hash"}}, "input digest"),
                ({"input_sha256": {"unreviewed": "b" * 64}}, "input digest"),
                ({"observed_at": "2026-01-01T00:00:00"}, "timestamp"),
                ({"stages": {**fresh["stages"], "core_deployment":
                    {"status": "passed", "observed_at": fresh["observed_at"]}}}, "Read-only"),
                ({"stages": {**fresh["stages"], "plan":
                    {"status": "passed", "observed_at": "2000-01-01T00:00:00+00:00"}}}, "chronology"),
            ]:
                with self.subTest(invalid=invalid):
                    path.write_text(json.dumps({**fresh, **invalid}))
                    with self.assertRaisesRegex(ValueError, error):
                        load_record(path, fresh)

    def test_input_digest_is_bounded_and_cannot_be_replaced_within_attempt(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "plan.json"
            path.write_text("first")
            record = self.record()
            add_digest(record, "plan", path)
            original = record["input_sha256"]["plan"]
            path.write_text("second")
            with self.assertRaisesRegex(ValueError, "changed"):
                add_digest(record, "plan", path)
            self.assertEqual(record["input_sha256"]["plan"], original)
            with patch("release_evidence.MAX_INPUT_BYTES", 1):
                with self.assertRaisesRegex(ValueError, "too large"):
                    add_digest(record, "plan", path)

    def test_existing_temporary_name_is_left_alone(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "evidence.json"
            existing = output.with_suffix(".json.tmp")
            existing.write_text("another operation owns this")
            save_record(self.record(), output)
            self.assertTrue(output.is_file())
            self.assertEqual(existing.read_text(), "another operation owns this")



    def test_existing_future_timestamp_cannot_attest_evidence(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "evidence.json"
            record = self.record()
            record["observed_at"] = "2999-01-01T00:00:00+00:00"
            path.write_text(json.dumps(record))
            with self.assertRaisesRegex(ValueError, "chronology"):
                load_record(path, self.record())

    def test_summary_requires_existing_record_instead_of_creating_one(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "missing.json"
            with patch("sys.argv", [
                "release_evidence.py", str(output), "--repository", "ChandraLKaikala/JohnSnowDatabricks",
                "--commit", "a" * 40, "--target", "dev", "--operation", "deploy", "--summary",
            ]), self.assertRaisesRegex(ValueError, "existing record"):
                main()
            self.assertFalse(output.exists())


if __name__ == "__main__":
    unittest.main()
