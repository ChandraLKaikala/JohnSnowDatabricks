# DrugSafety360 remediation report — December 14, 2026

## Continued source correction — DS360-011

The focused follow-up against PR135 feature `6837c961e23a1dfa5e5fc19f14dd8db8a97e0aa6` reproduced one additional P2 parser/evidence defect. JSON exponent overflow was accepted by two synthetic parsers, and direct report verification could accept nonfinite dictionary values. Both parsers now use finite float conversion; the public verification functions also require the existing finite canonical JSON contract. This is one defect across related file and direct-call paths, separate from the already-corrected release-plan parser. DS360-001 through DS360-010 remain preserved.

Thirteen negative cases failed before correction while six finite controls passed. The final affected suite passes 115 distinct cases, and independent source review plus 19 repeated cases passed. No case-cardinality rules, provider grant, resource settings, publication protocol or historical data were changed. Both affected native source digests require a newly prepared exact-source manifest after the final commit. Full feature-branch CI and merge remain pending for this follow-up.

## Completion delta — A45 quality-policy evidence

From merged `main@4c3cdf370f99935de3cef03cdf9c5f1e0b39f782`, branch `completion/2026-12-14-drugsafety-quality-provenance` completes the explicitly requested rule-version contract. Existing Gold receipts identify a release/poll/generation but do not distinguish repeated quality evaluations made with different quality policies. The quality notebook now appends its canonical executable-AST SHA-256 as `quality_rule_revision`, and CI requires the declared revision to match the executed policy. The 33 existing checks, fail-before-activation behavior, transformation fingerprints and provider gates are unchanged.

This additive optional metadata requires no historical rewrite. The local behavioral regression preserves the legacy NULL revision, all failed-attempt rows and a subsequent successful retry; the saved pinned reader returns the same result with either schema. Two new policy-identity tests failed before the addition, then the 25-case affected selection passed. Independent source review and 20 repeated contract cases passed separately. This is requested contract completion, not another confirmed defect; the separate follow-up DS360-011 is recorded above. See [validation](VALIDATION_REPORT.md) and [deployment boundary](DEPLOYMENT_SAFETY_CHECKLIST.md). No deployment or native schema mutation occurred.

Baseline: `68830aa68cc8557dd8c056cb66dc3c21d608c6e1`. Correction commit: `45ed97cb262ff532f1fae04e56187812838fb103`. Branch: `audit/2026-12-14-drugsafety360`.

| Finding | Root cause / before | Correction / after | Meaningful verification |
| --- | --- | --- | --- |
| DS360-001, P1 | Notebook grant did not protect three standalone SQL files and two dashboard definitions. | Preserve original queries as fully commented examples; executable defaults raise before resolving data tables. Keep typed dashboard columns and metadata-only inspection. | Five baseline assertions failed; exact default SQL and ten dashboard datasets tested with no provider/owned tables, including aggregate projection. Original query allowlists, widget bindings and generated pinned-reader/orphan SQL checks retained. |
| DS360-002, P1 | Executive recomputation omitted the source snapshot timestamp. | Include `max(snapshot_at)` under the published alias in the existing aggregation. | Both NULL and wrong-date candidates passed the old gate; after correction both log a failed check and do not publish a head. |
| DS360-003, P2 | Quickstart direct deployment skipped existing-state preflight described elsewhere. | Require owner/root/target and bound job verification, schedule-preserving plan and separate deployment approval in the main setup path. | Full prose diff review plus existing deployment contract suite; authenticated readback remains blocked. |
| DS360-004, P3 | Current guides drifted after publication/maintenance changes. | Correct notebook count, Bronze manifest selection, immutable Gold writes, maintenance gates/physical inventory, local pins, table counts and generated demo. Date historical evidence, including the source-dashboard installed-catalog observation found during independent review. | Git/source reconciliation, independent 19-case rerun, final dashboard contracts, complete text diff and local-link checks. |
| DS360-005, P1 | Header/JSON parsers silently selected among duplicate workspace/principal identities. | Reject repeated workspace headers and duplicate JSON object keys; valid unambiguous responses retain their existing behavior. | Four previously authorized ambiguous generated responses now deny; one valid nested response and existing grant/entry-point cases pass. No live exploit or provider access is inferred. |
| DS360-006, P2 | Module-file IO occurred before the native acceptance report/failure handler existed. | Read source-file digests inside the existing first case before any SQL; retain completed digests and a structured failure with its chained cause. | First-module permission failure and second-module missing-file failure retain JSON-safe evidence with zero schemas/SQL calls. All nine native case names remain unchanged. |
| DS360-007, P2 | Task environment key matched but referenced runtime/dependency specification was ignored. | Compare complete unique declarations/references in saved-plan and readback guards; retain implicit environment support. | 36 release-helper cases pass; no actual Drug runtime drift claimed. |
| DS360-008, P2 | Offline request/result comparison omitted source/scope/provider and preexecution-state bindings. | Validate fixed result scope and require a matching reserved request with zero execution evidence. | 17 baseline failures become passing negative regressions; all 59 wrapper cases pass. |
| DS360-009, P2 | Typed change details were accepted based only on outer list type. | Reject malformed typed rows/counts during manifest reading before publication writes; preserve valid empty/legacy behavior. | 10 baseline failures and valid control; corrected generated probes and affected publication/rollback cases pass. |
| DS360-010, P2 | Schedule member validation assumed the enclosing payload was a dictionary. | Return an unevaluated schedule for malformed shapes while retaining observed run failures. | All 14 schedule-helper cases and independent equivalent-function probes pass; no live setting change. |
| DS360-011, P2 | JSON `parse_constant` omitted exponent overflow, and direct verifier dictionaries bypassed full finite-JSON validation. | Reject nonfinite float conversion in both synthetic parsers and apply existing canonical finite-JSON checks at public report/request verification boundaries. | 13 baseline failures and six finite controls; 115 affected cases pass, including all 19 new cases; independent review/repeat pass. No native acceptance is claimed. |

The original functional change in the quality notebook was one additional aggregate expression. No data schema, mart grain, source mapping, snapshot identity, transformation fingerprint, release protocol, or dependency was changed. Existing generations and pinned readers remain intact. Every original provider query definition remains recoverable and reviewed in a comment block; generated-view tests explicitly replace owned table names before execution and assert that no `workspace.` relation remains.

The original implementation corrections affected `src/04_quality_gate.py`, the three data-query SQL templates, and the two provider dashboard definitions. New tests were `tests/test_authorization_entrypoints.py` and its strict commented-template helper; existing dashboard, pinned-query and Spark tests were extended. Continued guard changes are described below. Documentation changes are listed by the Git diff and linked finding records in [FULL_REPOSITORY_AUDIT.md](FULL_REPOSITORY_AUDIT.md).

No workspace mutation, deployment, grant, revocation, dashboard publication, retention command, historical rewrite, checkpoint reset or default-branch merge was part of these corrections. Root published the content-equivalent correction to the isolated remote review branch; its SHA is recorded in the validation report. The SQL templates intentionally cannot be enabled by an operator widget alone: a reviewed query change must follow applicable permission and explicit approval. Native query rendering and the actual live artifacts require separate acceptance.

Validation, including intermediate failures and environment corrections, is reported in [VALIDATION_REPORT.md](VALIDATION_REPORT.md). No existing test was removed, suppressed or weakened to obtain a green result. The previous single-query-line assertion was adapted to inspect the retained original definition; new tests independently enforce and execute the disabled default. All analytical allowlists and widget contract assertions remain.

## Remaining-work verification — December 14, 2026

All four original corrected implementations are unchanged after owner-account merge PR130 into `7ebc23e2d78f710a692347b6fe6723cc3c7affac`. The earlier documentation checkpoint `069d73730ce99802005e31239b00670a113594ab` corrected merge/CI observations and made the native resource/evidence scope explicit without a runtime change.

The subsequent source correction `0b5e03eda2ed2dcd8ad4fbeac8a6fcd7071b15f3` originally on `audit/2026-12-14-drugsafety-acceptance` implements DS360-005/006 in `src/marketplace_authorization.py` and `synthetic/native_acceptance.py`. Two existing test files gain seven cases across two named functions. The two affected files pass 47 cases and the existing protected contracts pass 18 more; native execution remains blocked. Provider defaults, publication behavior, resource files and dependencies remain unchanged. Full CI for the published correction must be checked separately from the earlier passing runs. See [VALIDATION_REPORT.md](VALIDATION_REPORT.md).

The owner subsequently merged the prior PR131 into `ed8e0849da0c7c75935ce8616e65dd954e6f5484` at 12:18:23 UTC. Its tree matches the earlier reviewed documentation checkpoint. The two source/report commits were cherry-picked onto the fresh branch `audit/2026-12-14-drugsafety-identity-guards`; source commit `c7636e83bbbcece3b45e5a4bc03cfb3febc930b3` has exactly the tested `0b5e03e` Git tree. No source change or new test result is implied by this branch transfer. Main-push CI49284472601 was in progress; deployment was not yet observed.

## Exact-source native evidence completion — December 14, 2026

The additive wrapper in `synthetic/native_evidence.py`, source/test commit
`5d22370daf35b70d6bfeb524093fc8b1c7abe70a`, closes the requested evidence-automation
work without changing the existing nine native cases, provider grant, resources
or scheduled workload. It pins a clean Git checkout and six source files,
verifies SHA-256 and Git blob identities, rejects cached target imports,
collects runtime and six-table Delta metadata, and retains separate immutable
request/result files with partial failure evidence. Default preflight is
SQL-free. This is requested acceptance tooling, not an additional baseline
finding; the register remains six corrected findings.

Local generated validation passed 114 cases and 37 unittest subtests, including
42 new cases. Exact-checkout manifest preparation and a default preflight also
passed with zero SQL calls. Positive completion tests use explicit runtime and
harness doubles; they do not execute native Delta cases. Full new-head CI and
independent review are recorded separately when available. Native execution,
current workspace identity, actual resource permissions and run-record
corroboration remain blocked. Use the concrete [native evidence runbook](docs/SYNTHETIC_PUBLICATION.md)
and retain a trusted manifest digest; the wrapper/interpreter and supplied
runtime reference still require external trust.

### Reviewed source and owner-merge provenance

After the owner merged PR132, this work uses
`audit/2026-12-14-drugsafety-native-evidence` from main
`cce8e184de1934620e40b8c2f63e5f19e4a9bfc0`. Canonical source
`3d85b3c73cab5781473e35f98fc635b02b2c2987` has the exact tested
`5d22370daf35b70d6bfeb524093fc8b1c7abe70a` tree. Original history is preserved.
The independent 42-case repeat passed; final new-tree CI remains pending at
this checkpoint. See [validation evidence](VALIDATION_REPORT.md) for exact
parentage, historical 377-case CI and execution limits. Audit agents did not
merge, deploy or perform native execution.

## Current issue reconciliation

The current branch is `audit/2026-12-14-drugsafety-issue-reconciliation` from main `a5714d8f3705a5320f4043178ed7fa7098d92c89`; source correction is
`3e49ea4087889f7de5baf267c6c365a1662e87f7`. It retains all earlier fixes and adds only the four guard/evidence
changes above. The [requirement and historical-ID ledger](docs/audit/2026-12-14/issue-requirements.json)
distinguishes source implementation from native/approval gates and historical
tracker claims. No requirement count is presented as a defect count. The final
affected selection passes 184 distinct cases, including the exact Spark case
rerun after a runner bind-address failure; 36 release-helper and 14 schedule-helper cases are separate.
Current full CI, source-manifest preparation and independent review are separate
recorded gates. No native execution or live mutation occurred.

The separately namespaced 42-row historical annex and two additional legacy IDs are now reconciled in the same compact ledger. No duplicate correction was applied for the already implemented catalog/multiplicity/fingerprint or exponent-overflow protections. Six undefined descriptions and the partial historical consumer cardinality contract remain explicit. This reconciliation does not turn those records into new defects or native acceptance.
