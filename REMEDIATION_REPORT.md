# DrugSafety360 remediation report — December 14, 2026

Baseline: `68830aa68cc8557dd8c056cb66dc3c21d608c6e1`. Correction commit: `45ed97cb262ff532f1fae04e56187812838fb103`. Branch: `audit/2026-12-14-drugsafety360`.

| Finding | Root cause / before | Correction / after | Meaningful verification |
| --- | --- | --- | --- |
| DS360-001, P1 | Notebook grant did not protect three standalone SQL files and two dashboard definitions. | Preserve original queries as fully commented examples; executable defaults raise before resolving data tables. Keep typed dashboard columns and metadata-only inspection. | Five baseline assertions failed; exact default SQL and ten dashboard datasets tested with no provider/owned tables, including aggregate projection. Original query allowlists, widget bindings and generated pinned-reader/orphan SQL checks retained. |
| DS360-002, P1 | Executive recomputation omitted the source snapshot timestamp. | Include `max(snapshot_at)` under the published alias in the existing aggregation. | Both NULL and wrong-date candidates passed the old gate; after correction both log a failed check and do not publish a head. |
| DS360-003, P2 | Quickstart direct deployment skipped existing-state preflight described elsewhere. | Require owner/root/target and bound job verification, schedule-preserving plan and separate deployment approval in the main setup path. | Full prose diff review plus existing deployment contract suite; authenticated readback remains blocked. |
| DS360-004, P3 | Current guides drifted after publication/maintenance changes. | Correct notebook count, Bronze manifest selection, immutable Gold writes, maintenance gates/physical inventory, local pins, table counts and generated demo. Date historical evidence, including the source-dashboard installed-catalog observation found during independent review. | Git/source reconciliation, independent 19-case rerun, final dashboard contracts, complete text diff and local-link checks. |

The functional change in the quality notebook is one additional aggregate expression. No data schema, mart grain, source mapping, snapshot identity, transformation fingerprint, release protocol, or dependency was changed. Existing generations and pinned readers remain intact. Every original provider query definition remains recoverable and reviewed in a comment block; generated-view tests explicitly replace owned table names before execution and assert that no `workspace.` relation remains.

Affected implementation files are `src/04_quality_gate.py`, the three data-query SQL templates, and the two provider dashboard definitions. New tests are `tests/test_authorization_entrypoints.py` and its strict commented-template helper; existing dashboard, pinned-query and Spark tests were extended. Documentation changes are listed by the Git diff and linked finding records in [FULL_REPOSITORY_AUDIT.md](FULL_REPOSITORY_AUDIT.md).

No workspace mutation, deployment, grant, revocation, dashboard publication, retention command, historical rewrite, checkpoint reset or default-branch merge was part of these corrections. Root published the content-equivalent correction to the isolated remote review branch; its SHA is recorded in the validation report. The SQL templates intentionally cannot be enabled by an operator widget alone: a reviewed query change must follow applicable permission and explicit approval. Native query rendering and the actual live artifacts require separate acceptance.

Validation, including intermediate failures and environment corrections, is reported in [VALIDATION_REPORT.md](VALIDATION_REPORT.md). No existing test was removed, suppressed or weakened to obtain a green result. The previous single-query-line assertion was adapted to inspect the retained original definition; new tests independently enforce and execute the disabled default. All analytical allowlists and widget contract assertions remain.

## Remaining-work verification — December 14, 2026

All four corrected implementations are unchanged after owner-account merge PR130 into `7ebc23e2d78f710a692347b6fe6723cc3c7affac`. This follow-up corrects merge/CI observations and makes the existing native acceptance resource/evidence scope explicit; it adds no runtime correction or migration. Current-main CI passed with deployment skipped. See [VALIDATION_REPORT.md](VALIDATION_REPORT.md).
