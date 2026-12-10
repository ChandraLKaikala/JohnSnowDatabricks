# DrugSafety360 checklist evidence

## Provider authorization

| IDs | Evidence and remaining work |
| --- | --- |
| D08, D59 | Both targets pause the existing daily trigger and default the operator flag to false. The independent grant check rejects absent, expired, not-yet-effective, and mismatched grants, even if the operator sets the flag to true. |
| D09 | The installed listing and workspace are identified in the release control. The provider has not answered the written request. Exact agreement/version, effective dates, allowed retention, and disclosure terms remain unverified. |
| D10, D48 | Synthetic code accepts generated fixture scenarios and uses only the reserved synthetic schema. The draft uses only that schema. Association changes represent historical reference records and cannot establish incidence, causality or patient risk. |
| D24, D25 | The production bundle now has typed Gold generation staging and a single validated manifest transaction. A generated-data warehouse rehearsal activated two releases, retained the first for a pinned reader, and rejected a stale writer. Existing provider tables and readers stay frozen through the hold. The first provider-backed release, licensed retention, dashboard switching and live provider validation remain pending the applicable grant. |
| D52 | The synthetic draft and all queries were verified with the current identity, without publishing or granting access. Viewer role and warehouse sharing require separate verification before publication. |

## Recovery and validation

| IDs | Evidence and remaining work |
| --- | --- |
| D11, D12, D19 | Gold checks the Bronze job hand-off against the Silver intent. Silver and quality bound manifest collection and require exactly one record per expected source. Quality excludes failed or structurally incomplete polls when counting abandoned Bronze records. Bronze candidate retries and job-context fallback still warrant additional recovery tests. |
| D13 | A generated Spark test changes same-size rows at write time. The Bronze stage detects the bounded fingerprint mismatch and logs the staged ID with an incomplete poll, leaving it unavailable downstream. The source now also verifies selected Bronze payloads against their own retained hashes and expected source lineage before reuse or commit. Generated tests cover altered payloads with unchanged hash metadata. Provider snapshot pinning and real provider behavior remain unverified. |
| D15, D16, D32 | Bronze records a canonical fingerprint for the selected columns and halts on type or nullability changes before any snapshot write. Unselected additions are ignored. A generated Spark test verifies type-change rejection. Synthetic release hashes distinguish dates, decimals, Unicode and nulls; licensed-source behavior remains unverified. |
| D17, D29, D31, D33 | CI enforces source/layer transformation fingerprints. Synthetic Delta validates all seven marts, including reused candidates; a warehouse test previously recovered a successful commit after an injected lost acknowledgement. |
| D18 | New refresh state appends carry a single-writer sequence and reject duplicate head sequences. Older entries lacking a sequence retain the prior timestamp fallback. Sequence and tie handling are tested with generated Spark frames; provider execution remains paused. |
| D20, D21, D27 | Synthetic recovery reconstructs a missing generation from the exact fixture and transform contract, and rejects corrupted or duplicate generation IDs. A damaged generation is not rewritten. Licensed partial downstream recovery still rebuilds conservatively. |
| D28, D34 | Synthetic rollback requires one previously published manifest and revalidates its immutable generations before activating a new pointer. Duplicate pointers, missing manifests and production release history without an active pointer fail closed. Automated duplicate-pointer repair remains deferred. |
| D30, D38 | The Delta merge checks the expected pointer and open receipt. On December 10, 2026, two synthetic publishers raced from the same prior pointer on the existing warehouse. Exactly one won; an independent reader still saw the prior active pointer and all seven marts while both staged. The label-change publication was restored at manifest `7603b299d05040db916ce9ada1c76e5e`. |
| D35 | Bounded preview identifies generations unreferenced by every retained manifest. The preview fails closed on malformed or duplicate retained manifest identities rather than silently treating their generations as unused. Physical deletion is deferred until age and retention safeguards are available. |
| D36 | Dashboard intelligence uses typed SQL projections. The read-only Gold query helper projects all seven marts from one approved synthetic release as typed Spark SQL relations, without creating tables or views. Local Spark verifies those queries. Immutable generations remain compact serialized Delta rows. A Databricks-native replay of the query helper is pending. |
| D55, D60, D61 | Tests cover synthetic legacy manifest migration without new generations, bounded stale receipt reconciliation and failure recovery. The existing warehouse replay also rolled back seven validated marts, migrated the legacy manifest, and closed one stale receipt without moving the active pointer. |
| D26 | All three synthetic draft datasets pin one reviewed release ID and require its successful publication receipt. The operational history is bounded to that release. A warehouse replay kept the three result sets identical while the active synthetic pointer changed. The repin utility independently verifies one synthetic manifest and a successful receipt with read-only SQL before changing the local definition. The provider dashboard stays on its legacy data; applying the documented release pin to that dashboard still requires the provider grant. |

## Synthetic intelligence and performance

| IDs | Evidence and remaining work |
| --- | --- |
| D37, D54 | The local generated runner accepts up to 8,000 input rows. A separate isolated SQL warehouse test staged 8,400 generated records across seven typed Delta tables in 6.12 seconds and activated the first pointer in 4.28 seconds. One generated mart took 0.71 seconds for file metadata, 1.83 seconds for compaction, and 4.56 seconds for VACUUM dry run. These are single-run wall-clock samples on the existing warehouse, with no provider data. The ephemeral test schema was removed. |
| D54 | The repeated typed readback benchmark times all seven synthetic marts from one reviewed release and rejects changed row counts or checksums. Generated local Spark tests exercise the exact SELECT statements. Latest Databricks-native readback and maintenance measurements remain pending. |
| D39, D40 | Generated scenarios include terminology changes and duplicate/multiplicity tests. The isolated native workflow runs manually on the existing warehouse. |
| D41, D53 | The synthetic draft separates activation time from the last successful source check and surfaces publication identity and quality checks. |
| D42, D45, D46, D58 | Synthetic change metrics count duplicate additions/removals and detect correlated label combinations even when each field distribution is unchanged. Quality retains missing terminology counts and overlapping quarantine reasons. Frequency distributions are included in change metadata. |
| D43, D44, D49, D50 | Both generated publication paths record exact added and removed row occurrences per source, and classify matched ADR, chemical and generated narrative identity groups as value or multiplicity changes. Legacy narrative rows without a key remain unpaired. The local HTML report filters ADR detail by product and active substance. The existing Databricks draft remains pinned with its prior ADR detail queries; native filters and any approved provider expansion remain open. |

### Bronze-to-Silver hash multiplicity acceptance
The quality gate compares committed Bronze record hashes against Silver provenance in both directions, including ADR quarantine and duplicate multiplicities. A same-count substitution or missing hash blocks activation. Synthetic integration test added; workspace execution remains pending. This checks provenance hashes, not arbitrary changes to normalized payload fields that preserve those hashes.
Native Gold control validation also requires an active pointer to have one matching immutable release receipt (same release identity, sequence, source poll and generation map). Malformed or duplicate JSON keys fail closed. This protects against inconsistent control-table metadata before planning a new release.
Refresh-state readers validate the status, serialized plan object, and agreement between the ledger poll ID and the embedded plan poll ID. Nonpositive sequenced heads are rejected. A corrupted record cannot be treated as a usable refresh intent or reused success.
### Nullable synthetic ADR filters
The local HTML explorer retains associations with missing active substance in the unfiltered view, omits missing values from named filter options, and handles null values in Python and browser filtering. Synthetic regression coverage added; no provider data used.
### SQLite read integrity
Local synthetic readers reject missing active pointers with retained history, incomplete or reused generation maps, cross-source generations, and mismatched Gold content. This is independent of native Delta manifest receipts; no provider or workspace access is needed.
### Rollback change evidence
A synthetic rollback records actual reverse differences against the immediately preceding active generations, including all three source summaries and typed ADR changes. It no longer publishes an empty change report for a rollback that changes source data. Synthetic mock regression added.

### Screenshot requirements: provider and runtime blockers

- Provider grant: not obtained or inferred. Checked-in grant remains unset and both schedules remain paused. Provider snapshot consistency and authorized logical retention require actual written terms and runtime acceptance.
- Manual SQL is now inspection-only (14 owned tables). The alternate free target defaults to a catalog rejected by the provider notebooks; the adopted dev catalog remains unchanged. Overrides and direct notebook execution still need release review.
- Quality independently projects the expected normalized Bronze payload, compares both directions with exact row multiplicity including quarantine reason, and checks the retained hashes separately. Hash comparison uses one Spark action. This source change needs isolated generated-data Spark acceptance; no provider execution is claimed.
- Still open: native Delta recovery acceptance, age-aware cleanup and approved logical retention, dashboard native filters, and provider-specific snapshot/retry evidence. No deletion or provider processing is authorized by this change.

Two generated Spark integration cases now exercise a second-source write interruption followed by a successful fresh poll and full reconciliation, and a Silver normalized-field mutation that deliberately leaves the source hash unchanged. These are test cases, not provider acceptance results; run the marked integration suite in an isolated environment before certifying the requirements.
A resumed refresh plan must contain exactly the three source snapshot identities, unique valid Silver/Gold source memberships, and a complete Gold generation map. Every Silver rebuild requires its Gold rebuild; a new generation must belong exactly to the selected Gold sources. Invalid or ambiguous control metadata now blocks Gold and quality before mutation. Legacy state can still be read for diagnosis and replanned. Generated offline tests cover malformed plans; live provider execution remains prohibited pending authorization.

Legacy refresh-state recovery (D18) now reads at most two ordered rows and rejects a tied full ordering key or missing head timestamp, including migrated histories with null event sequences. Sequenced records remain preferred. Synthetic regression tests exercise both schemas; deployment and live validation remain pending.

Gold publication recovery (D29/D33) now binds both reused active releases and existing commit receipts to the planned sequence. A new receipt must equal the expected predecessor sequence plus one; matching identifiers and mart generations alone are insufficient. Synthetic regression coverage verifies wrong-sequence rejection without rewriting a retained receipt. Live activation has not been executed.

Bronze operational provenance (D19) now uses the documented Jobs `{{job.run_id}}` dynamic value reference through a notebook parameter instead of the private REPL context module. An authorized interactive execution may leave the ID empty. Scheduled execution rejects invalid IDs and fails if the committed poll task value cannot be published; the committed log remains available for recovery. No provider authorization, job schedule, warehouse, or resource identity changes. Workspace validation remains pending.
