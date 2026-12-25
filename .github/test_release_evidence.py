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

    def test_unknown_repository_cannot_match_an_absent_target(self):
        with self.assertRaises(ValueError):
            new_record("unknown", "a" * 40, None, "status")

    def test_inapplicable_workspace_stages_cannot_pass(self):
        local = self.record("local_validation")
        record_stage(local, "source_validation", "passed")
        with self.assertRaises(ValueError):
            record_stage(local, "workspace_authentication", "passed")
        status = self.record("status")
        record_stage(status, "source_validation", "skipped")
        record_stage(status, "workspace_authentication", "passed")
        with self.assertRaises(ValueError):
            record_stage(status, "plan", "passed")

    def test_passing_plan_and_readback_need_their_reviewed_input_digests(self):
        result = self.record()
        record_stage(result, "source_validation", "passed")
        record_stage(result, "workspace_authentication", "passed")
        for name in ("configuration", "plan"):
            with self.assertRaisesRegex(ValueError, "digest"):
                record_stage(result, "plan", "passed")
            result["input_sha256"][name] = "a" * 64
        record_stage(result, "plan", "passed")
        record_stage(result, "core_deployment", "passed")
        with self.assertRaisesRegex(ValueError, "digest"):
            record_stage(result, "core_readback", "passed")
        result["input_sha256"]["summary"] = "b" * 64
        record_stage(result, "core_readback", "passed")
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "record.json"
            save_record(result, path)
            self.assertEqual(load_record(path, self.record()), result)
            for missing in ("configuration", "plan", "summary"):
                altered = json.loads(json.dumps(result))
                del altered["input_sha256"][missing]
                path.write_text(json.dumps(altered))
                with self.subTest(missing=missing), self.assertRaisesRegex(ValueError, "digest"):
                    load_record(path, self.record())

    def test_unexecuted_stages_are_not_claimed(self):
        result = self.record()
        result["input_sha256"] = {"configuration": "a" * 64, "plan": "b" * 64}
        for stage in ("source_validation", "workspace_authentication", "plan"):
            record_stage(result, stage, "passed")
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
        result["input_sha256"] = {"configuration": "a" * 64, "plan": "b" * 64}
        record_stage(result, "source_validation", "passed")
        record_stage(result, "workspace_authentication", "passed")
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

    def test_release_stage_cannot_claim_success_before_prerequisites(self):
        result = self.record()
        for stage in ("workspace_authentication", "plan", "core_deployment", "core_readback", "optional_app"):
            with self.subTest(stage=stage), self.assertRaisesRegex(ValueError, "prerequisite"):
                record_stage(result, stage, "passed")
        self.assertTrue(all(stage == {"status": "not_run"} for stage in result["stages"].values()))
        record_stage(result, "source_validation", "failed")
        with self.assertRaisesRegex(ValueError, "prerequisite"):
            record_stage(result, "workspace_authentication", "passed")

    def test_resumed_stage_cannot_precede_prerequisite(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "evidence.json"
            record = self.record()
            record["observed_at"] = "2026-01-01T00:00:00+00:00"
            record["stages"]["source_validation"] = {
                "status": "passed", "observed_at": "2026-01-03T00:00:00+00:00",
            }
            record["stages"]["workspace_authentication"] = {
                "status": "passed", "observed_at": "2026-01-02T00:00:00+00:00",
            }
            save_record(record, path)
            with self.assertRaisesRegex(ValueError, "prerequisite chronology"):
                load_record(path, self.record())

    def test_combining_summary_and_mutation_is_rejected_without_writing(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "evidence.json"
            save_record(self.record(), path)
            original = path.read_bytes()
            with patch.dict("os.environ", {"GITHUB_RUN_ID": "12", "GITHUB_RUN_ATTEMPT": "1"}):
                with patch("sys.argv", [
                    "release_evidence.py", str(path), "--repository", "ChandraLKaikala/retail-ai-free-edition",
                    "--commit", "a" * 40, "--target", "free", "--operation", "deploy",
                    "--summary", "--stage", "source_validation", "--status", "passed",
                ]), self.assertRaisesRegex(ValueError, "read-only"):
                    main()
            self.assertEqual(path.read_bytes(), original)

    def test_resumed_evidence_requires_the_canonical_timestamp_shape(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "evidence.json"
            record = self.record()
            record["observed_at"] = "20260101T000000Z"
            save_record(record, path)
            with self.assertRaisesRegex(ValueError, "timestamp"):
                load_record(path, self.record())


if __name__ == "__main__":
    unittest.main()
