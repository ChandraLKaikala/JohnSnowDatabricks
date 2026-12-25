"""Generated-only tests for version cutover, recovery and change intelligence."""

from contextlib import closing
import json
from pathlib import Path
import re

import pytest

from synthetic import delta_publication, publication


@pytest.fixture
def db(tmp_path):
    with closing(publication.connect(tmp_path / "synthetic.sqlite")) as connection:
        yield connection


def test_selective_recomputation_and_transform_version(db):
    baseline = publication.publish(db, publication.fixture("baseline"))
    assert set(baseline["recomputed"]) == set(publication.MARTS)
    assert len(publication.published_gold(db)) == 7
    assert publication.publish(db, publication.fixture("baseline")) == {
        "manifest": baseline["manifest"], "recomputed": [], "published": False
    }
    old_ids = json.loads(publication.active_manifest(db)["generations"])
    version_only = publication.publish(db, publication.fixture("baseline"),
                                       {**publication.VERSIONS, "narrative": "2"})
    assert version_only["recomputed"] == ["narrative"]
    new_ids = json.loads(publication.active_manifest(db)["generations"])
    assert old_ids["adr"] == new_ids["adr"]
    assert old_ids["chemical"] == new_ids["chemical"]
    assert old_ids["narrative"] != new_ids["narrative"]


def test_partial_write_preserves_last_good_and_retries_unchanged_input(db, monkeypatch):
    base = publication.publish(db, publication.fixture("baseline"))
    original = publication.published_gold(db)
    source = publication.fixture("label-change")
    validation = publication.validate

    def interrupt(source_name, rows, candidate):
        if source_name == "adr":
            cells = dict(candidate)
            gold = json.loads(cells["gold_rows"])
            gold["frequency_mix"] = []
            cells["gold_rows"] = publication.encode(gold)
            return validation(source_name, rows, cells)
        return validation(source_name, rows, candidate)

    monkeypatch.setattr(publication, "validate", interrupt)
    with pytest.raises(ValueError, match="Gold content reconciliation failed"):
        publication.publish(db, source)
    assert publication.active_manifest(db)["id"] == base["manifest"]
    assert publication.published_gold(db) == original
    assert db.execute("SELECT count(*) FROM generations").fetchone()[0] == 4
    assert db.execute("SELECT status FROM observations ORDER BY rowid DESC LIMIT 1").fetchone()[0] == "failed"

    monkeypatch.setattr(publication, "validate", validation)
    recovered = publication.publish(db, source)
    assert recovered["recomputed"] == ["adr"]
    assert recovered["manifest"] != base["manifest"]
    assert publication.published_gold(db)["frequency_mix"] != original["frequency_mix"]
    assert "Publication quality history" in publication.render_dashboard(db)


def test_label_changes_schema_drift_and_snapshot_reconciliation(db):
    initial = publication.fixture("baseline")
    publication.publish(db, initial)
    changed = publication.fixture("label-change")
    changed["chemical"][0]["example_field"] = 12
    changed["adr"].append(changed["adr"][0].copy())
    publication.publish(db, changed)
    manifest = publication.active_manifest(db)
    changes = json.loads(manifest["changes"])
    assert changes["added_associations"] == [["Example B", "Compound B", "Reaction C"]]
    assert changes["removed_associations"] == [["Example B", "Compound B", "Reaction B"]]
    first = changes["label_or_terminology_changes"][0]
    assert first["association"] == ["Example A", "Compound A", "Reaction A"]
    assert {"term", "frequency"} <= set(first["fields"])
    assert first["values"]["term"] == {
        "before": [["Preferred A", 1]], "after": [["Preferred A, revised", 2]]
    }

    assert changes["schema_drift"]["chemical"]["added"] == ["example_field"]
    assert changes["current_reference_rows"] == 3
    assert (changes["baseline_reference_rows"] + changes["added_reference_rows"]
            - changes["removed_reference_rows"] == changes["current_reference_rows"])


def test_schema_removal_fails_and_leaves_published_baseline(db):
    baseline = publication.publish(db, publication.fixture("baseline"))
    missing = publication.fixture("baseline")
    for row in missing["adr"]:
        del row["reaction"]
    with pytest.raises(KeyError, match="reaction"):
        publication.publish(db, missing)
    assert publication.active_manifest(db)["id"] == baseline["manifest"]
    observed = db.execute("SELECT status,detail FROM observations ORDER BY rowid DESC LIMIT 1").fetchone()
    assert observed["status"] == "failed"
    assert json.loads(observed["detail"])["schema_drift"]["adr"]["removed"] == ["reaction"]


def test_reader_observes_previous_manifest_during_staging(db, tmp_path, monkeypatch):
    baseline = publication.publish(db, publication.fixture("baseline"))
    original = publication.published_gold(db)
    validation = publication.validate

    def inspect_while_staged(source, rows, candidate):
        with closing(publication.connect(tmp_path / "synthetic.sqlite")) as reader:
            assert publication.active_manifest(reader)["id"] == baseline["manifest"]
            assert publication.published_gold(reader) == original
        return validation(source, rows, candidate)

    monkeypatch.setattr(publication, "validate", inspect_while_staged)
    published = publication.publish(db, publication.fixture("chemical-change"))
    assert published["recomputed"] == ["chemical"]
    assert publication.active_manifest(db)["id"] == published["manifest"]
    assert len(publication.published_gold(db)["chemical_evidence_summary"]) == 2



def test_native_publication_rejects_external_scenarios():
    executed = []
    publisher = delta_publication.DeltaPublication(executed.append)
    with pytest.raises(ValueError, match="built-in synthetic"):
        publisher.publish("workspace.provider_table")
    assert executed == []


def test_native_dashboard_reads_only_synthetic_publication_state():
    definition = Path(delta_publication.__file__).with_name("change_intelligence.lvdash.json")
    datasets = json.loads(definition.read_text(encoding="utf-8"))["datasets"]
    for dataset in datasets:
        assert (dataset["catalog"], dataset["schema"]) == ("workspace", "drugsafety360_synthetic")
        query = " ".join(dataset["queryLines"])
        assert set(re.findall(r"\bworkspace\.[a-z0-9_.]+", query)) == {delta_publication.STATE}
    pins = []
    for dataset in datasets:
        query = "".join(dataset["queryLines"])
        [pin] = re.findall(r"manifest\.id = '([0-9a-f]{32})'", query)
        assert "receipt.manifest_id = manifest.id" in query
        assert "active.manifest_id" not in query
        pins.append(pin)
    assert len(set(pins)) == 1


def test_typed_changes_preserve_null_values_and_integer_multiplicity():
    prior = publication.fixture("baseline")["adr"]
    current = publication.fixture("label-change")["adr"]
    current.append(current[0].copy())
    changes = publication.typed_changes(publication.change_summary(prior, current))
    assert {row["kind"] for row in changes} == {"added", "removed", "revised"}
    term = next(row for row in changes if row["field"] == "term")
    assert term["after"] == [{"value": "Preferred A, revised", "count": 2}]
    prior[0]["frequency"] = None
    changes = publication.typed_changes(publication.change_summary(prior, current))
    frequency = next(row for row in changes if row["field"] == "frequency")
    assert frequency["before"] == [{"value": None, "count": 1}]


def test_atomic_delta_merge_requires_the_expected_pointer_and_attempt():
    statements = []

    def submit(sql):
        statements.append(sql)
        return [[3]]

    publisher = delta_publication.DeltaPublication(submit)
    publisher.activate("attempt", "old", "new", {"checks": {}}, {})
    [statement] = statements
    assert f"MERGE INTO {delta_publication.STATE}" in statement
    assert "manifest_id <=>" in statement
    assert "get_json_object(payload, '$.status')='started'" in statement
    assert "WHEN MATCHED THEN UPDATE" in statement
    assert "WHEN NOT MATCHED THEN INSERT" in statement


def test_ambiguous_delta_response_reconciles_success_without_false_failure(monkeypatch):
    publisher = delta_publication.DeltaPublication(lambda _: [])
    candidates = {}
    receipt = {"status": "started", "manifest_id": None}

    def stage(source, rows):
        silver = publication.normalize(source, rows)
        candidates[source] = {
            "source": source, "fingerprint": publication.fingerprint(rows),
            "transform_version": publication.VERSIONS[source],
            "silver_rows": publication.encode(silver),
            "gold_rows": publication.encode(publication.build_marts(source, silver)),
        }
        return source

    def commit_then_disconnect(attempt, prior_id, manifest_id, manifest, report):
        assert prior_id is None
        assert len(manifest["checks"]) == 3
        assert sum(item["gold_marts_validated"] for item in manifest["checks"].values()) == 7
        assert manifest["change_details"]
        receipt.update(status="published", manifest_id=manifest_id)
        publisher.run_sql = lambda _: [[manifest_id, publication.encode(manifest), attempt,
                                         publication.encode({**report, "status": "published"})]]
        raise TimeoutError("lost acknowledgement")

    def finish(_, status, manifest_id, report):
        if receipt["status"] == "started":
            receipt.update(status=status, manifest_id=manifest_id)

    monkeypatch.setattr(publisher, "active_manifest", lambda: (None, {}))
    monkeypatch.setattr(publisher, "stage", stage)
    monkeypatch.setattr(publisher, "generation", candidates.__getitem__)
    monkeypatch.setattr(publisher, "activate", commit_then_disconnect)
    monkeypatch.setattr(publisher, "finish_attempt", finish)
    monkeypatch.setattr(publisher, "attempt_result", lambda _: (receipt["status"], receipt["manifest_id"]))
    assert publisher.publish("baseline") == ("published", receipt["manifest_id"])
    assert receipt["status"] == "published"


def test_correlated_label_changes_are_visible_with_identical_marginal_counts():
    baseline = publication.fixture("baseline")["adr"][0]
    old = [baseline, {**baseline, "term": "Preferred alternative", "frequency": "Rare"}]
    new = [{**baseline, "frequency": "Rare"}, {**baseline, "term": "Preferred alternative"}]
    result = publication.change_summary(old, new)
    assert not result["added_associations"] and not result["removed_associations"]
    [change] = result["label_or_terminology_changes"]
    assert change["fields"] == ["label_combination"]
    assert change["values"]["label_combination"]["before"] != change["values"]["label_combination"]["after"]
    assert result["added_reference_rows"] == result["removed_reference_rows"] == 2


@pytest.mark.parametrize("results,error", [
    ([["one", "{}"], ["two", "{}"]], "Conflicting"),
    ([["slot", None, "unreachable", None, None, None, None]], "missing manifest"),
])
def test_native_active_manifest_rejects_ambiguous_or_damaged_pointer(results, error):
    publisher = delta_publication.DeltaPublication(lambda _: results)
    with pytest.raises(RuntimeError, match=error):
        publisher.active_manifest()


def test_native_generation_distinguishes_missing_from_integrity_failure():
    publisher = delta_publication.DeltaPublication(lambda _: [])
    with pytest.raises(delta_publication.MissingGeneration):
        publisher.generation("missing")
    publisher.run_sql = lambda _: [["adr", "altered", "1", "{}", "{}"]]
    with pytest.raises(RuntimeError, match="content identifier"):
        publisher.generation("damaged")


@pytest.mark.parametrize("corrupt_identity", [False, True])
def test_missing_generation_repair_checks_expected_identity_before_merge(monkeypatch, corrupt_identity):
    fixtures = publication.fixture("baseline")
    candidates, generations = {}, {}
    for source, rows in fixtures.items():
        silver = publication.normalize(source, rows)
        candidate = dict(
            source=source, fingerprint=publication.fingerprint(rows), transform_version=publication.VERSIONS[source],
            silver_rows=publication.encode(silver),
            gold_rows=publication.encode(publication.build_marts(source, silver)),
        )
        generation_id = publication.fingerprint([candidate])
        generations[source] = generation_id
        candidates[generation_id] = candidate
    adr_id = generations["adr"]
    requested = "a" * 64 if corrupt_identity else adr_id
    manifest = {
        "generations": {**generations, "adr": requested}, "change_details": [],
        "contracts": {source: (publication.fingerprint(rows), publication.VERSIONS[source])
                      for source, rows in fixtures.items()},
    }
    statements = []
    publisher = delta_publication.DeltaPublication(statements.append)

    def generation(generation_id):
        if generation_id == requested and not statements:
            raise delta_publication.MissingGeneration("Generated fixture generation is missing.")
        return candidates[generation_id]

    monkeypatch.setattr(publisher, "active_manifest", lambda: ("b" * 32, manifest))
    monkeypatch.setattr(publisher, "generation", generation)
    monkeypatch.setattr(publisher, "start_attempt", lambda *_: None)
    monkeypatch.setattr(publisher, "finish_attempt", lambda *_: 1)

    if corrupt_identity:
        with pytest.raises(RuntimeError, match="Cannot reconstruct the missing generation"):
            publisher.publish("baseline")
        assert not statements
    else:
        assert publisher.publish("baseline") == ("repaired", "b" * 32)
        [statement] = statements
        assert "MERGE INTO " + publisher.generations_table in statement
        assert delta_publication.literal(adr_id) in statement


def test_stale_receipt_cleanup_is_bounded_and_preserves_a_racing_commit(monkeypatch):
    first, racing, old = "1" * 32, "2" * 32, "a" * 32
    pending = [[first, old, '{"status":"started"}'], [racing, old, '{"status":"started"}']]
    statements = []

    def read(sql):
        statements.append(sql)
        return pending

    publisher = delta_publication.DeltaPublication(read)
    monkeypatch.setattr(publisher, "active_manifest", lambda: ("last-good", {}))
    calls = []

    def finish(attempt, status, prior_id, report):
        calls.append((attempt, status, prior_id, report["active_id_at_reconciliation"]))
        return int(attempt == first)

    monkeypatch.setattr(publisher, "finish_attempt", finish)
    assert publisher.abandon_stale_attempts(age_minutes=50, limit=2) == [first]
    [sql] = statements
    assert "timestampadd(MINUTE, -50, current_timestamp())" in sql and "LIMIT 2" in sql
    assert calls == [
        (first, "abandoned", old, "last-good"),
        (racing, "abandoned", old, "last-good"),
    ]
    with pytest.raises(ValueError, match="receipt age"):
        publisher.abandon_stale_attempts(age_minutes=1)


@pytest.mark.parametrize("recorded_case", [
    "missing_details", "null_details", "already_typed", "invalid_details",
    "missing_changes", "empty_changes", "incomplete_changes", "bad_legacy_product",
])
def test_legacy_unchanged_manifest_uses_only_recorded_change_evidence(monkeypatch, recorded_case):
    publisher = delta_publication.DeltaPublication(lambda _: [])
    fixtures = publication.fixture("label-change")
    changes = publication.change_summary(publication.fixture("baseline")["adr"], fixtures["adr"])
    old = {
        "scenario": "label-change",
        "generations": {source: source for source in fixtures},
        "contracts": {source: (publication.fingerprint(rows), publication.VERSIONS[source])
                      for source, rows in fixtures.items()},
        "changes": changes,
    }
    activated = []
    finished = []

    if recorded_case == "null_details":
        old["change_details"] = None
    elif recorded_case == "already_typed":
        old["change_details"] = []
    elif recorded_case == "invalid_details":
        old["change_details"] = "invalid"
    elif recorded_case == "bad_legacy_product":
        changes["added_associations"].append([None, "ingredient", "reaction"])
    elif recorded_case == "missing_changes":
        del old["changes"]
    elif recorded_case == "empty_changes":
        old["changes"] = {}
    elif recorded_case == "incomplete_changes":
        old["changes"] = {"added_associations": [["example", "ingredient", "reaction"]]}

    def generation(source):
        rows = fixtures[source]
        silver = publication.normalize(source, rows)
        return {
            "source": source, "fingerprint": publication.fingerprint(rows),
            "transform_version": publication.VERSIONS[source],
            "silver_rows": publication.encode(silver),
            "gold_rows": publication.encode(publication.build_marts(source, silver)),
        }

    monkeypatch.setattr(publisher, "active_manifest", lambda: ("legacy", old))
    monkeypatch.setattr(publisher, "generation", generation)
    monkeypatch.setattr(publisher, "stage", lambda *_: pytest.fail("Migration must reuse generations."))
    monkeypatch.setattr(publisher, "activate", lambda *args: activated.append(args))
    def finish(_, status, manifest_id, report):
        finished.append((status, manifest_id))
        return 1

    monkeypatch.setattr(publisher, "finish_attempt", finish)
    if recorded_case == "already_typed":
        assert publisher.publish("label-change") == ("unchanged", "legacy")
        assert finished == [("unchanged", "legacy")] and not activated
        return
    if recorded_case in {"invalid_details", "missing_changes", "empty_changes", "incomplete_changes", "bad_legacy_product"}:
        with pytest.raises(RuntimeError, match="change evidence"):
            publisher.publish("label-change")
        assert finished == [("failed", "legacy")] and not activated
        return
    assert publisher.publish("label-change")[0] == "published"
    [(_, prior, _, manifest, report)] = activated
    assert prior == "legacy" and report["migrated_from"] == "legacy"
    assert manifest["generations"] == old["generations"]
    assert manifest["change_details"] == publication.typed_changes(changes)


def test_rollback_rejects_unpublished_manifest_without_writing(monkeypatch):
    statements = []
    def select(sql):
        statements.append(sql)
        return []

    publisher = delta_publication.DeltaPublication(select)
    monkeypatch.setattr(publisher, "active_manifest", lambda: ("current", {}))
    with pytest.raises(RuntimeError, match="previously published"):
        publisher.rollback("d" * 32)
    [statement] = statements
    assert statement.strip().startswith("SELECT")
    assert "get_json_object(attempt.payload, '$.status')='published'" in statement


def test_canonical_fingerprint_keeps_types_and_unicode_distinct():
    from datetime import date
    from decimal import Decimal

    first = {"accent": "é", "date": date(2026, 12, 10), "decimal": Decimal("10.02"), "null": None}
    reordered = dict(reversed(list(first.items())))
    assert publication.fingerprint([first]) == publication.fingerprint([reordered])
    for key, alternative in (
        ("accent", "e\u0301"), ("date", "2026-12-10"), ("decimal", "10.02"), ("null", ""),
    ):
        assert publication.fingerprint([first]) != publication.fingerprint([{**first, key: alternative}])


def test_quarantine_reconciles_alternate_reasons_and_missing_codes():
    rows = publication.fixture("baseline")["adr"]
    rows[0]["pt"] = None
    rows.append({**rows[1], "product": " ", "reaction": " "})
    silver = publication.normalize("adr", rows)
    candidate = {
        "silver_rows": publication.encode(silver),
        "gold_rows": publication.encode(publication.build_marts("adr", silver)),
    }
    result = publication.validate("adr", rows, candidate)
    assert result["source_rows"] == result["current_rows"] + result["quarantined_rows"] == 3
    assert result["missing_terminology_rows"] == 1
    assert result["quarantine_reasons"] == {"missing_product": 1, "missing_reaction": 1}


def test_synthetic_dashboard_repins_every_dataset_to_one_reviewed_release():
    from synthetic.dashboard_pin import DASHBOARD, PINNED_DATASETS, pin_definition

    definition = json.loads(DASHBOARD.read_text(encoding="utf-8"))
    assert {dataset["name"] for dataset in definition["datasets"]} == PINNED_DATASETS
    new_id = "ab" * 16
    repinned = pin_definition(definition, new_id)
    assert all(f"manifest.id = '{new_id}'" in "".join(dataset["queryLines"])
               for dataset in repinned["datasets"])
    with pytest.raises(ValueError, match="lowercase hex"):
        pin_definition(definition, "publication-from-provider-data")


def test_exact_per_source_changes_and_stable_annotation_id(db):
    publication.publish(db, publication.fixture("all-source-baseline"))
    second = publication.publish(db, publication.fixture("all-source-change"))
    assert second["recomputed"] == ["adr", "chemical", "narrative"]
    changes = json.loads(publication.active_manifest(db)["changes"])["source_changes"]
    assert {source: (delta["added_rows"], delta["removed_rows"]) for source, delta in changes.items()} == {
        "adr": (2, 2), "chemical": (2, 1), "narrative": (1, 1),
    }
    assert changes["chemical"]["revised_groups"] == [{
        "key": {"chemical": "C1", "disease": "D1"},
        "before_count": 1, "after_count": 1, "change": "values",
    }]
    assert changes["narrative"]["revised_groups"] == [{
        "key": {"annotation_id": "fixture-annotation-1"},
        "before_count": 1, "after_count": 1, "change": "values",
    }]
    for delta in changes.values():
        assert delta["before_rows"] + delta["added_rows"] - delta["removed_rows"] == delta["after_rows"]


def test_legacy_narrative_does_not_infer_modifications_without_identity():
    before = publication.fixture("baseline")["narrative"]
    after = [{**before[0], "description": "Revised without identity"}]
    delta = publication.record_changes("narrative", before, after)
    assert (delta["added_rows"], delta["removed_rows"], delta["revised_groups"]) == (1, 1, [])
    assert delta["before_rows_without_identity"] == delta["after_rows_without_identity"] == 1


def test_duplicate_only_change_is_not_classified_as_revised_values():
    before = publication.fixture("baseline")["chemical"]
    after = [*before, before[0].copy()]
    delta = publication.record_changes("chemical", before, after)
    [change] = delta["revised_groups"]
    assert change["change"] == "multiplicity"
    assert (delta["added_rows"], delta["removed_rows"]) == (1, 0)


def test_sqlite_unchanged_publication_revalidates_corrupt_active_mart(db):
    baseline = publication.publish(db, publication.fixture("baseline"))
    active = publication.active_manifest(db)
    adr_id = json.loads(active["generations"])["adr"]
    adr = publication.generation(db, adr_id)
    gold = json.loads(adr["gold_rows"])
    gold["frequency_mix"] = []
    with db:
        db.execute("UPDATE generations SET gold_rows=? WHERE id=?", (publication.encode(gold), adr_id))
    with pytest.raises(ValueError, match="Previous synthetic publication is inconsistent"):
        publication.publish(db, publication.fixture("baseline"))
    assert publication.active_manifest(db)["id"] == baseline["manifest"]


def test_local_dashboard_filters_only_adr_details_and_escapes_embedded_data(db):
    publication.publish(db, publication.fixture("all-source-baseline"))
    changed = publication.fixture("all-source-change")
    changed["adr"][0]["term"] = "</script><img src=x onerror=alert(1)>"
    publication.publish(db, changed)
    dashboard = publication.render_dashboard(db, product="example a", substance="compound a")
    assert 'value="Example A" selected' in dashboard
    assert 'value="Compound A" selected' in dashboard
    assert 'id="adr-count" aria-live="polite">2 matching changes' in dashboard
    assert "<img src=x onerror=alert(1)>" not in dashboard
    assert "Source changes" in dashboard


def test_delta_publication_keeps_exact_source_changes_with_the_validated_receipt(monkeypatch):
    publisher = delta_publication.DeltaPublication(lambda _: [])
    candidates = {}
    active = (None, {})

    def stage(source, rows):
        silver = publication.normalize(source, rows)
        candidate = {
            "source": source, "fingerprint": publication.fingerprint(rows),
            "transform_version": publication.VERSIONS[source],
            "silver_rows": publication.encode(silver),
            "gold_rows": publication.encode(publication.build_marts(source, silver)),
        }
        identifier = publication.fingerprint([candidate])
        candidates[identifier] = candidate
        return identifier

    def commit(_, expected_head, manifest_id, manifest, report):
        nonlocal active
        assert active[0] == expected_head
        assert all(source in manifest["checks"] for source in publication.MARTS)
        active = manifest_id, manifest
        return "published", manifest_id

    monkeypatch.setattr(publisher, "active_manifest", lambda: active)
    monkeypatch.setattr(publisher, "stage", stage)
    monkeypatch.setattr(publisher, "generation", candidates.__getitem__)
    monkeypatch.setattr(publisher, "commit_publication", commit)
    monkeypatch.setattr(publisher, "finish_attempt", lambda *_: 1)
    assert publisher.publish("all-source-baseline")[0] == "published"
    assert publisher.publish("all-source-change")[0] == "published"
    observed = active[1]["changes"]["source_changes"]
    baseline = publication.fixture("all-source-baseline")
    changed = publication.fixture("all-source-change")
    for source in publication.MARTS:
        assert observed[source] == publication.record_changes(
            source, publication.normalize(source, baseline[source])["current"],
            publication.normalize(source, changed[source])["current"],
        )
    assert publisher.publish("all-source-change") == ("unchanged", active[0])


@pytest.mark.parametrize(
    "response, expected",
    [
        ({"status": {"state": "SUCCEEDED"}, "result": {"data_array": [["0", "0", "0", "0"]]}},
         "exactly one recorded manifest"),
        ({"status": {"state": "SUCCEEDED"}, "result": {"data_array": [["1", "0", "1", "0"]]}},
         "no successful publication receipt"),
        ({"status": {"state": "SUCCEEDED"}, "result": {"data_array": [["2", "1", "2", "1"]]}},
         "exactly one recorded manifest"),
        ({"status": {"state": "SUCCEEDED"}, "result": {"data_array": [["1", "2", "1", "2"]]}},
         "exactly one successful receipt"),
        ({"status": {"state": "SUCCEEDED"}, "result": {"data_array": None}},
         "Unexpected response"),
        ({"status": {"state": "SUCCEEDED"}, "result": {"data_array": [[True, 1, 1, 1]]}},
         "Invalid counts"),
        ({"status": {"state": "FAILED"}}, "verification did not succeed"),
        ({"status": {"state": "SUCCEEDED"}, "result": {"data_array": [[]]}},
         "Unexpected response"),
    ],
)
def test_pinning_unverified_release_preserves_file(tmp_path, monkeypatch, response, expected):
    from synthetic import dashboard_pin

    target = tmp_path / "report.lvdash.json"
    original = dashboard_pin.DASHBOARD.read_bytes()
    target.write_bytes(original)
    calls = []

    def respond(*args):
        calls.append(args)
        if response.get("status", {}).get("state") == "SUCCEEDED":
            return {"statement_id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
                    "manifest": {"truncated": False, "total_row_count": 1, "total_chunk_count": 1}, **response}
        return {"statement_id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa", **response}

    monkeypatch.setattr(dashboard_pin, "cli_api", respond)
    release = "ab" * 16
    with pytest.raises((ValueError, RuntimeError), match=expected):
        dashboard_pin.pin_dashboard(target, "fixture-warehouse", release)
    assert target.read_bytes() == original
    [(_, endpoint, request)] = calls
    assert endpoint == "/api/2.0/sql/statements"
    assert request["warehouse_id"] == "fixture-warehouse"
    assert request["statement"].lstrip().startswith("SELECT")
    assert request["parameters"] == [{"name": "publication_id", "value": release, "type": "STRING"}]
    assert "'published'" in request["statement"]


def test_pinning_waits_for_verified_receipt_and_rewrites_all_datasets(tmp_path, monkeypatch):
    from synthetic import dashboard_pin

    target = tmp_path / "report.lvdash.json"
    old = dashboard_pin.DASHBOARD.read_bytes()
    target.write_bytes(old)
    target.chmod(0o640)
    calls = []
    statement_id = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"

    def respond(method, endpoint, body=None):
        calls.append((method, endpoint))
        assert target.read_bytes() == old
        if method == "post":
            return {"statement_id": statement_id, "status": {"state": "PENDING"}}
        return {"statement_id": statement_id, "status": {"state": "SUCCEEDED"},
                "manifest": {"truncated": False, "total_row_count": 1, "total_chunk_count": 1},
                "result": {"data_array": [["1", "1", "1", "1"]]}}

    monkeypatch.setattr(dashboard_pin, "cli_api", respond)
    monkeypatch.setattr(dashboard_pin.time, "sleep", lambda _: None)
    release = "ba" * 16
    dashboard_pin.pin_dashboard(target, "fixture-warehouse", release)
    output = json.loads(target.read_text())
    assert all(f"manifest.id = '{release}'" in "".join(d["queryLines"]) for d in output["datasets"])
    assert calls == [("post", "/api/2.0/sql/statements"),
                     ("get", f"/api/2.0/sql/statements/{statement_id}")]
    assert target.stat().st_mode & 0o777 == 0o640
    assert list(tmp_path.iterdir()) == [target]

def test_dashboard_pin_cancels_unfinished_statement_after_poll_error(monkeypatch, tmp_path):
    from synthetic import dashboard_pin
    target = tmp_path / "draft.json"
    original = dashboard_pin.DASHBOARD.read_bytes()
    target.write_bytes(original)
    calls = []
    identifier = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
    def api(method, endpoint, body=None):
        calls.append((method, endpoint))
        if method == "get":
            raise RuntimeError("poll fixture failure")
        return {"statement_id": identifier, "status": {"state": "RUNNING"}}
    monkeypatch.setattr(dashboard_pin, "cli_api", api)
    monkeypatch.setattr(dashboard_pin.time, "sleep", lambda _: None)
    with pytest.raises(RuntimeError, match="poll fixture"):
        dashboard_pin.pin_dashboard(target, "warehouse", "b"*32)
    assert calls[-1] == ("post", f"{dashboard_pin.STATEMENTS}/{identifier}/cancel")
    assert target.read_bytes() == original

def test_dashboard_pin_rejects_partial_verification_result(monkeypatch):
    from synthetic import dashboard_pin
    monkeypatch.setattr(dashboard_pin, "cli_api", lambda *a: {
        "statement_id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
        "status":{"state":"SUCCEEDED"}, "manifest":{"truncated":True},
        "result":{"data_array":[["1","1"]]}
    })
    with pytest.raises(RuntimeError, match="incomplete"):
        dashboard_pin.verify_published_release("warehouse", "a"*32)

@pytest.mark.parametrize("invalid", [float("nan"), float("inf"), -float("inf")])
def test_synthetic_serialization_refuses_nonfinite_values(invalid):
    with pytest.raises(ValueError):
        publication.fingerprint([{"value": invalid}])

def test_synthetic_fixture_rejects_unknown_scenario_instead_of_silent_baseline():
    with pytest.raises(ValueError, match="built-in synthetic"):
        publication.fixture("misspelled-baseline")
    assert publication.encode({"x": 1, "y": None}) == '{"x":1,"y":null}'

def test_repeated_synthetic_benchmark_reports_comparable_phases_and_bounds():
    from synthetic.benchmark import repeated_benchmark
    results = repeated_benchmark(2, 2)
    assert [row["phase"] for row in results] == ["initial","unchanged_baseline","changed","unchanged_changed"]
    assert all(row["repetitions"] == len(row["samples_seconds"]) == 2 for row in results)
    assert results[1]["recomputed"] == results[3]["recomputed"] == []
    assert results[2]["recomputed"] == ["adr"]
    assert all(row["min_seconds"] <= row["median_seconds"] <= row["max_seconds"] for row in results)
    with pytest.raises(ValueError):
        repeated_benchmark(2000, 5)

def test_dashboard_renders_adr_associations_without_active_substance(db):
    source = publication.fixture("baseline")
    source["adr"][0]["substance"] = None
    publication.publish(db, source)
    page = publication.render_dashboard(db)
    assert '"substance": null' in page
    assert 'typeof row.substance === "string"' in page
    filtered = publication.render_dashboard(db, substance="no matching substance")
    assert '0 matching changes' in filtered

def test_local_reader_rejects_missing_pointer_with_retained_history(db):
    publication.publish(db, publication.fixture("baseline"))
    with db:
        db.execute("DELETE FROM active")
    with pytest.raises(RuntimeError, match="pointer is missing"):
        publication.published_gold(db)


def test_local_reader_rejects_cross_source_generation(db):
    publication.publish(db, publication.fixture("baseline"))
    manifest = dict(publication.active_manifest(db))
    ids = json.loads(manifest["generations"])
    ids["adr"], ids["chemical"] = ids["chemical"], ids["adr"]
    manifest["generations"] = json.dumps(ids)
    with pytest.raises(RuntimeError, match="mismatched synthetic generation"):
        publication.published_gold(db, manifest)

def test_source_schema_distinguishes_partial_absence_from_null():
    complete = [{"a": 1, "b": None}, {"a": 2, "b": "x"}]
    partial = [{"a": 1, "b": None}, {"a": 2, "b": "x"}, {"a": 3}]
    assert publication.source_schema(complete)["b"] == ["NoneType", "str"]
    assert publication.source_schema(partial)["b"] == ["<missing>", "NoneType", "str"]
    assert publication.source_schema(partial)["a"] == ["int"]

def test_native_gold_reader_rejects_cross_source_generation(monkeypatch):
    publisher = delta_publication.DeltaPublication(lambda _: [])
    monkeypatch.setattr(publisher, "active_manifest", lambda: ("manifest", {"scenario": "baseline", "generations": {"adr": "wrong"}}))
    monkeypatch.setattr(publisher, "generation", lambda _: {"source": "chemical"})
    with pytest.raises(RuntimeError, match="another source"):
        publisher.active_gold()

def test_native_rollback_rejects_duplicate_successful_receipts(monkeypatch):
    calls = []
    def query(sql):
        calls.append(sql)
        return [["{}"], ["{}"]]
    publisher = delta_publication.DeltaPublication(query)
    monkeypatch.setattr(publisher, "active_manifest", lambda: ("current", {}))
    with pytest.raises(RuntimeError, match="previously published synthetic manifest"):
        publisher.rollback("c" * 32)
    assert len(calls) == 1 and "JOIN" in calls[0] and "LIMIT 2" in calls[0]

def test_dashboard_limits_publication_history_without_deleting_evidence(db):
    publication.publish(db, publication.fixture("baseline"))
    active = publication.active_manifest(db)
    with db:
        for index in range(25):
            db.execute("INSERT INTO manifests(id,generations,checks,changes) VALUES(?,?,?,?)",
                       (f"history-entry-{index:02}", active["generations"], active["checks"], active["changes"]))
    page = publication.render_dashboard(db)
    assert "Publication quality history (latest 20)" in page
    assert "history-entry-24" in page and "history-entry-05" in page
    assert "history-entry-04" not in page
    assert db.execute("SELECT count(*) FROM manifests").fetchone()[0] == 26

def test_native_rollback_records_actual_reverse_changes(monkeypatch):
    baseline = publication.fixture("baseline")
    newer = publication.fixture("label-change")
    candidates = {}
    def make_manifest(scenario, sources):
        versions = {}
        for name, rows in sources.items():
            silver = publication.normalize(name, rows)
            candidate = {"source": name, "fingerprint": publication.fingerprint(rows),
                         "transform_version": publication.VERSIONS[name],
                         "silver_rows": publication.encode(silver),
                         "gold_rows": publication.encode(publication.build_marts(name, silver))}
            version = publication.fingerprint([candidate])
            candidates[version] = candidate
            versions[name] = version
        return {"scenario": scenario, "generations": versions,
                "schemas": {name: publication.source_schema(rows) for name, rows in sources.items()}}
    old = make_manifest("baseline", baseline)
    new = make_manifest("label-change", newer)
    receipt = '{"status":"published","scenario":"baseline"}'
    stamp = "2026-12-10T00:00:00Z"
    old_id = "d" * 32
    publisher = delta_publication.DeltaPublication(lambda _: [[old_id, json.dumps(old), "a" * 32, old_id, receipt, stamp]])
    monkeypatch.setattr(publisher, "active_manifest", lambda: ("new", new))
    monkeypatch.setattr(publisher, "generation", candidates.__getitem__)
    monkeypatch.setattr(publisher, "start_attempt", lambda *args: None)
    captured = []
    monkeypatch.setattr(publisher, "commit_publication",
                        lambda attempt, prior, identity, manifest, report: captured.append(manifest))
    publisher.rollback(old_id)
    [manifest] = captured
    assert ("Example B", "Compound B", "Reaction B") in manifest["changes"]["added_associations"]
    assert ("Example B", "Compound B", "Reaction C") in manifest["changes"]["removed_associations"]
    assert manifest["change_details"]
    assert set(manifest["changes"]["source_changes"]) == set(publication.MARTS)


def test_rollback_rejects_noncanonical_target_before_touching_workspace():
    calls = []
    publisher = delta_publication.DeltaPublication(calls.append)
    for target in ("noncanonical", None, "A" * 32):
        with pytest.raises(ValueError, match="canonical synthetic release ID"):
            publisher.rollback(target)
    assert not calls


def test_rollback_validates_previous_generation_before_recording_changes(monkeypatch):
    publisher = delta_publication.DeltaPublication(lambda _: [])
    target_id, previous_id = "a" * 32, "b" * 32
    generations = {source: str(index) * 64 for index, source in enumerate(publication.MARTS, 1)}
    manifest = {"scenario": "baseline", "generations": generations}
    receipt = publication.encode({"status": "published", "scenario": "baseline"})
    publisher.run_sql = lambda _: [[target_id, publication.encode(manifest), "c" * 32,
                                    target_id, receipt, "2026-01-01T00:00:00Z"]]
    monkeypatch.setattr(publisher, "active_manifest", lambda: (previous_id, manifest))
    monkeypatch.setattr(publisher, "start_attempt", lambda *_: pytest.fail("Invalid baseline started an attempt"))
    monkeypatch.setattr(publisher, "generation", lambda _: pytest.fail("Rollback bypassed verified generation"))
    def expected_validation(manifest, source, records, context):
        if context == "Rollback baseline":
            raise RuntimeError("Invalid baseline generation")
        silver = publication.normalize(source, records)
        return {"silver_rows": publication.encode(silver)}, {}
    monkeypatch.setattr(publisher, "verified_generation", expected_validation)
    with pytest.raises(RuntimeError, match="Invalid baseline generation"):
        publisher.rollback(target_id)

def test_changed_local_publication_blocks_corrupt_previous_generation_before_staging(db):
    baseline = publication.publish(db, publication.fixture("baseline"))
    ids = json.loads(publication.active_manifest(db)["generations"])
    old = publication.generation(db, ids["adr"])
    gold = json.loads(old["gold_rows"])
    gold["frequency_mix"] = []
    with db:
        db.execute("UPDATE generations SET gold_rows=? WHERE id=?",
                   (publication.encode(gold), ids["adr"]))
    original_count = db.execute("SELECT COUNT(*) FROM generations").fetchone()[0]
    with pytest.raises(ValueError, match="Previous synthetic publication is inconsistent"):
        publication.publish(db, publication.fixture("label-change"))
    assert publication.active_manifest(db)["id"] == baseline["manifest"]
    assert db.execute("SELECT COUNT(*) FROM generations").fetchone()[0] == original_count
    assert db.execute("SELECT status FROM observations ORDER BY rowid DESC LIMIT 1").fetchone()[0] == "failed"


def test_sqlite_schema_history_rejects_duplicate_lineage_keys_before_staging(db):
    publication.publish(db, publication.fixture("baseline"))
    observations = db.execute("SELECT COUNT(*) FROM observations").fetchone()[0]
    db.execute("UPDATE observations SET schemas=? WHERE status='published'",
               ('{"adr":{},"adr":{},"chemical":{},"narrative":{}}',))
    with pytest.raises(RuntimeError, match="schema lineage"):
        publication.publish(db, publication.fixture("label-change"))
    assert db.execute("SELECT COUNT(*) FROM observations").fetchone()[0] == observations


@pytest.mark.parametrize("scenario", ["baseline", "label-change"])
def test_sqlite_activation_rejects_a_changed_baseline_payload_with_same_id(db, monkeypatch, scenario):
    initial = publication.publish(db, publication.fixture("baseline"))
    validator = publication.validate
    changed = False
    def alter_after_validation(*args):
        nonlocal changed
        result = validator(*args)
        if not changed:
            changed = True
            with db:
                db.execute("UPDATE manifests SET changes=? WHERE id=?", ('{"value":"changed"}', initial["manifest"]))
        return result
    monkeypatch.setattr(publication, "validate", alter_after_validation)
    with pytest.raises(RuntimeError, match="baseline changed"):
        publication.publish(db, publication.fixture(scenario))
    assert publication.active_manifest(db)["id"] == initial["manifest"]


def test_sqlite_reader_rejects_invalid_generation_identifier_before_lookup(db, monkeypatch):
    publication.publish(db, publication.fixture("baseline"))
    manifest = dict(publication.active_manifest(db))
    identifiers = json.loads(manifest["generations"])
    manifest["generations"] = publication.encode({**identifiers, "adr": "malformed-legacy-id"})
    monkeypatch.setattr(publication, "generation", lambda *_: pytest.fail("Malformed generation reached lookup."))
    with pytest.raises(RuntimeError, match="generation map"):
        publication.published_gold(db, manifest)
@pytest.mark.parametrize("manifest,extra", [
    (None, {}),
    ({"truncated": False, "total_row_count": 2, "total_chunk_count": 1}, {}),
    ({"truncated": False, "total_row_count": 1, "total_chunk_count": 2}, {}),
    ({"total_row_count": 1, "total_chunk_count": 1}, {}),
    ({"truncated": False, "total_row_count": True, "total_chunk_count": 1}, {}),
    ({"truncated": False, "total_row_count": 1, "total_chunk_count": 1}, {"next_chunk_internal_link": "/another"}),
])
def test_pin_result_envelope_rejects_ambiguous_receipt_evidence(monkeypatch, manifest, extra):
    from synthetic import dashboard_pin
    monkeypatch.setattr(dashboard_pin, "cli_api", lambda *a: {
        "statement_id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
        "status": {"state": "SUCCEEDED"}, "manifest": manifest,
        "result": {"data_array": [["1", "1"]], **extra},
    })
    with pytest.raises(RuntimeError, match="incomplete"):
        dashboard_pin.verify_published_release("warehouse", "a"*32)
def test_synthetic_benchmark_refuses_unexpected_phase_behavior(monkeypatch):
    from synthetic import benchmark as module
    real_publish = module.publish
    def wrong_rebuild(db, rows):
        result = real_publish(db, rows)
        if result["published"] is False:
            return {**result, "recomputed": ["adr"]}
        return result
    monkeypatch.setattr(module, "publish", wrong_rebuild)
    with pytest.raises(RuntimeError, match="expected phase contract"):
        module.benchmark(1)

def test_repeated_benchmark_refuses_different_input_workloads(monkeypatch):
    from synthetic import benchmark as module
    first = module.benchmark(1)
    second = [dict(row) for row in first]
    second[1]["input_records"] += 1
    responses = iter((first, second))
    monkeypatch.setattr(module, "benchmark", lambda _: next(responses))
    with pytest.raises(RuntimeError, match="workload or recomputation"):
        module.repeated_benchmark(1, 2)


@pytest.mark.parametrize("case", [
    "valid", "legacy", "wrong_scenario", "wrong_version", "wrong_contract",
    "partial_contracts", "null_contracts", "wrong_silver",
])
def test_native_active_gold_binds_content_to_declared_scenario(case):
    """Use real content digests, including when an intact generation is misattributed."""
    sources = publication.fixture("baseline")
    contracts, ids, rows, expected = {}, {}, {}, {}
    for source, records in sources.items():
        contracts[source] = [publication.fingerprint(records), publication.VERSIONS[source]]
        altered = source == "adr"
        if altered and case == "wrong_scenario":
            records = publication.fixture("label-change")[source]
        silver = publication.normalize(source, records)
        if altered and case == "wrong_silver":
            silver = publication.normalize(source, publication.fixture("label-change")[source])
        marts = publication.build_marts(source, silver)
        expected.update(marts)
        candidate = dict(
            source=source, fingerprint=publication.fingerprint(records),
            transform_version="stale" if altered and case == "wrong_version" else publication.VERSIONS[source],
            silver_rows=publication.encode(silver), gold_rows=publication.encode(marts),
        )
        ids[source] = publication.fingerprint([candidate])
        rows[ids[source]] = tuple(candidate.values())

    manifest = {"scenario": "baseline", "generations": ids}
    if case != "legacy":
        manifest["contracts"] = contracts
    if case == "wrong_contract":
        contracts["adr"][0] = "f" * 64
    if case == "partial_contracts":
        del contracts["chemical"]
    if case == "null_contracts":
        manifest["contracts"] = None

    def read(sql):
        assert sql.lstrip().startswith("SELECT ")
        if delta_publication.STATE in sql:
            receipt = '{"status":"published","scenario":"baseline"}'
            return [("slot", None, "a" * 32, "a" * 32, publication.encode(manifest), "b" * 32, receipt)]
        assert delta_publication.GENERATIONS in sql
        return [row for key, row in rows.items() if delta_publication.literal(key) in sql]

    reader = delta_publication.DeltaPublication(read)
    if case in ("valid", "legacy"):
        assert len(expected) == 7
        assert reader.active_gold() == expected
    else:
        with pytest.raises(RuntimeError, match="contract|inconsistent"):
            reader.active_gold()


@pytest.mark.parametrize("change,match", [
    ({"statement_id": "a" * 32}, "statement ID"),
    ({"chunk_index": 1}, "incomplete"),
    ({"row_offset": 1}, "incomplete"),
    ({"row_count": True}, "incomplete"),
    ({"external_links": [{"external_link": "unreviewed"}]}, "incomplete"),
    ({"data_array": [["01", "1", "1", "1"]]}, "Invalid counts"),
    ({"data_array": [["1", 2**63, "1", "1"]]}, "Invalid counts"),
])
def test_pin_rejects_invalid_identity_or_inline_result_metadata(monkeypatch, change, match):
    from synthetic import dashboard_pin

    response = {
        "statement_id": "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa",
        "status": {"state": "SUCCEEDED"},
        "manifest": {"truncated": False, "total_row_count": 1, "total_chunk_count": 1},
        "result": {"data_array": [["1"] * 4]},
    }
    if "statement_id" in change:
        response.update(change)
    else:
        response["result"].update(change)
    monkeypatch.setattr(dashboard_pin, "cli_api", lambda *args: response)
    with pytest.raises(RuntimeError, match=match):
        dashboard_pin.verify_published_release("warehouse", "a" * 32)


def test_pin_requires_explicit_poll_identity_and_only_cancels_original(monkeypatch):
    from synthetic import dashboard_pin

    identifier = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
    calls = []

    def response(method, path, body=None):
        calls.append((method, path))
        if path == dashboard_pin.STATEMENTS:
            return {"statement_id": identifier, "status": {"state": "RUNNING"}}
        if method == "get":
            return {"status": {"state": "SUCCEEDED"}}
        return {}

    monkeypatch.setattr(dashboard_pin, "cli_api", response)
    monkeypatch.setattr(dashboard_pin.time, "sleep", lambda _: None)
    with pytest.raises(RuntimeError, match="identity changed"):
        dashboard_pin.verify_published_release("warehouse", "a" * 32)
    assert calls[-1] == ("post", f"{dashboard_pin.STATEMENTS}/{identifier}/cancel")


@pytest.mark.parametrize("input_type", ["too_large", "nonfinite", "sparse_symlink"])
def test_pin_rejects_bad_local_input_before_sql(monkeypatch, tmp_path, input_type):
    from synthetic import dashboard_pin

    target = tmp_path / "draft.json"
    if input_type == "too_large":
        monkeypatch.setattr(dashboard_pin, "DASHBOARD_BYTES", 4)
        target.write_bytes(b"12345")
        match = "too large"
    elif input_type == "nonfinite":
        target.write_text(dashboard_pin.DASHBOARD.read_text().replace("{", '{"nonfinite": NaN,', 1))
        match = "Nonfinite"
    else:
        target.symlink_to(dashboard_pin.DASHBOARD)
        match = "ordinary file"

    def unexpected(*_):
        raise AssertionError("Invalid local input should not run SQL")

    monkeypatch.setattr(dashboard_pin, "verify_published_release", unexpected)
    with pytest.raises(ValueError, match=match):
        dashboard_pin.pin_dashboard(target, "warehouse", "a" * 32)


@pytest.mark.parametrize("status", [None, ["RUNNING"], {"state": ["RUNNING"]}, {"state": "sensitive untrusted token"}])
def test_dashboard_poll_rejects_invalid_status_without_leaking_it_and_cancels(monkeypatch, status):
    from synthetic import dashboard_pin

    calls = []
    statement_id = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"

    def api(method, endpoint, body=None):
        calls.append((method, endpoint))
        if method == "post" and endpoint == dashboard_pin.STATEMENTS:
            return {"statement_id": statement_id, "status": {"state": "RUNNING"}}
        return {"statement_id": statement_id, "status": status}

    monkeypatch.setattr(dashboard_pin, "cli_api", api)
    monkeypatch.setattr(dashboard_pin.time, "sleep", lambda _: None)
    with pytest.raises(RuntimeError, match="invalid statement status") as error:
        dashboard_pin.verify_published_release("warehouse", "a" * 32)
    assert "sensitive" not in str(error.value)
    assert calls[-1] == ("post", f"{dashboard_pin.STATEMENTS}/{statement_id}/cancel")
