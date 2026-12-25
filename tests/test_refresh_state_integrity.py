"""Exercise fail-closed refresh evidence without accessing Marketplace data."""

from pathlib import Path
import sys
from types import SimpleNamespace
from unittest.mock import Mock

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import gold_publication as gold
import refresh_state as state


@pytest.mark.parametrize("number", ["NaN", "Infinity", "-Infinity", "1e999"])
def test_refresh_state_rejects_nonfinite_plan_fields(number):
    with pytest.raises(RuntimeError, match="Invalid refresh state plan"):
        state.parse_state({"status": "started", "poll_id": "poll",
                           "plan": '{"poll_id":"poll","diagnostic":' + number + '}'})


@pytest.mark.parametrize("status,plan", [
    ("unexpected", {"poll_id": "poll"}), ("started", {"poll_id": " "}),
    ("started", {"poll_id": "poll", "diagnostic": float("inf")}),
])
def test_invalid_refresh_events_fail_before_spark_access(status, plan):
    spark = Mock()
    with pytest.raises((ValueError, RuntimeError)):
        state.record_state(spark, "workspace.drugsafety360_ops", status, plan)
    assert not spark.mock_calls


@pytest.mark.parametrize("field,invalid", [("snapshots", []), ("versions", []), ("versions", {"adr_reference": []})])
def test_invalid_successful_plan_metadata_fails_before_reuse(monkeypatch, field, invalid):
    monkeypatch.setattr(state, "silver_needs_repair", lambda *_: False)
    monkeypatch.setattr(state, "build_gold_plan", lambda *_: pytest.fail("Invalid evidence reached Gold planning"))
    snapshots = {key: f"{key}-snapshot" for key in state.SILVER_MARTS}
    plan = {"snapshots": snapshots, "versions": state.TRANSFORM_VERSIONS, field: invalid}
    with pytest.raises(RuntimeError, match="prior refresh lineage"):
        state.refresh_plan(None, "workspace", "current", snapshots, ("succeeded", plan))


def test_unknown_changed_source_is_not_discarded_by_gold_planning(monkeypatch):
    monkeypatch.setattr(gold, "read_head", lambda *_: pytest.fail("Invalid source reached warehouse"))
    with pytest.raises(ValueError, match="Unknown Gold source"):
        gold.build_gold_plan(None, "workspace.drugsafety360_gold", ("unknown",))


@pytest.mark.parametrize("result", [True, 2.5, "02", " 2", "2.0", None])
def test_gold_activation_requires_an_exact_mutation_count(result):
    def execute(sql):
        return SimpleNamespace(collect=lambda: [] if sql.lstrip().startswith("CREATE TABLE") else [[result]])

    plan = {
        "gold_release_id": "a" * 32, "gold_expected_head": None, "gold_expected_sequence": 0,
        "poll_id": "poll", "gold_generations": dict.fromkeys(gold.MART_NAMES, "a" * 32),
    }
    with pytest.raises(RuntimeError, match="mutation acknowledgement"):
        gold.atomic_merge(SimpleNamespace(sql=execute), "workspace.drugsafety360_gold", plan)


def test_gold_writer_rejects_reserved_generation_column_before_overwrite():
    frame = Mock(columns=[gold.GENERATION_FIELD.upper(), "measure"])
    target = "a" * 32
    plan = {"gold_release_id": target, "gold_generations": {"executive_metrics": target}}
    with pytest.raises(ValueError, match="reserved generation column"):
        gold.stage_mart(None, "workspace.drugsafety360_gold", plan, "executive_metrics", frame)
    frame.withColumn.assert_not_called()


@pytest.mark.parametrize("sequence", [2**63 - 1, 2**63, True])
def test_new_gold_activation_checks_sequence_capacity_before_sql(sequence):
    from src import gold_publication

    engine = Mock()
    with pytest.raises((ValueError, RuntimeError), match="sequence"):
        gold_publication.atomic_merge(engine, "fixture", {"gold_expected_sequence": sequence})
    engine.sql.assert_not_called()


def test_gold_plan_cannot_accept_exhausted_sequence_for_required_new_publication(monkeypatch):
    from src import gold_publication

    head = {"release_id": "a" * 32, "sequence": 2**63 - 1,
            "generations": dict.fromkeys(gold_publication.MART_NAMES, "a" * 32)}
    monkeypatch.setattr(gold_publication, "read_head", lambda *_: head)
    spark = Mock()
    spark.catalog.tableExists.return_value = True
    assert gold_publication.build_gold_plan(spark, "fixture", [])["gold"] == []
    with pytest.raises(RuntimeError, match="sequence"):
        gold_publication.build_gold_plan(spark, "fixture", ["adr_reference"])


@pytest.mark.parametrize("handoff", [("123 ", "aee26e90-1eea-4a51-948b-30fa23e4a89c"),
                                    ("123", " aee26e90-1eea-4a51-948b-30fa23e4a89c"),
                                    (123, "aee26e90-1eea-4a51-948b-30fa23e4a89c")])
def test_scheduled_widgets_do_not_normalize_malformed_identity(handoff):
    widgets = Mock()
    widgets.get.side_effect = handoff
    with pytest.raises(RuntimeError, match="exact committed Bronze poll"):
        state.scheduled_handoff(SimpleNamespace(widgets=widgets))


@pytest.mark.parametrize("document", ['{"poll_id":"poll","job_run_id":null}',
                                      '{"poll_id":"poll","job_run_id":" 123 "}',
                                      '{"poll_id":"poll","job_run_id":true}'])
def test_refresh_state_rejects_malformed_explicit_writer_identity(document):
    with pytest.raises(RuntimeError, match="writer identity"):
        state.parse_state({"status": "started", "poll_id": "poll", "plan": document})


def test_refresh_state_plan_json_has_a_byte_bound_before_parsing(monkeypatch):
    monkeypatch.setattr(state, "MAX_PLAN_BYTES", 50, raising=False)
    with pytest.raises(RuntimeError, match="byte budget"):
        state.parse_state({"status": "started", "poll_id": "poll",
                           "plan": '{"poll_id":"poll","extra":"' + 'x' * 50 + '"}'})


@pytest.mark.parametrize("selected", ["adr_reference", ["adr_reference", "adr_reference"], None])
def test_malformed_or_duplicate_gold_selections_do_not_touch_catalog(selected, monkeypatch):
    monkeypatch.setattr(gold, "read_head", lambda *_: pytest.fail("Invalid selection reached warehouse"))
    with pytest.raises(ValueError, match="Gold source"):
        gold.build_gold_plan(None, "fixture", selected)
