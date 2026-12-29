# PR #1 review corrections — Jyothsna Sree (Missions A, B and G)

This follow-up addresses the 16 findings in the original Sourcery review. It does not alter the seven source files, manifest checksums, teammate outputs, or the individual contribution evidence from the earlier Windows run. Human review and a fresh Windows run remain required before resolving conversations or merging.

| Finding | Correction and verification |
|---|---|
| Restricted patient data is published | Reject policy allowlists overlapping immutable or configured restricted columns before touching the export; restrict to known safe columns. Test preserves prior safe file on denial. |
| Spreadsheet formulas execute | Neutralize formula prefixes (including leading whitespace and control characters) on reporting CSV cells only. Test checks several prefixes; raw/Bronze are unchanged. |
| Verifier reads outside repository | Exact expected basenames, resolved path containment, regular-file checks and 64 MiB cap. Manifest traversal test. |
| Invalid CDC events reach consumers | Shared validation for entity, operation, business key, full-row INSERT/UPDATE, key-only DELETE and types; reject mismatches before publication. |
| Malformed CDC inputs evade quarantine | Strict JSON handling rejects non-finite values, invalid operation types and malformed envelopes with SCHEMA_DRIFT; original staged bytes are quarantined and no batch advances. |
| Committed batches lose artifacts after crashes | Flush/fsync file, POSIX directory fsync after rename and new directory creation; Windows uses MoveFileExW write-through. Test asserts directory sync occurs after rename on POSIX. This reduces risk but is not a claim of tested power-loss recovery. |
| Verification checks the wrong state | CLI verify passes the selected config through to the verifier. Alternate SQLite path test. |
| Invalid business keys reach Bronze | Non-blank business keys and disk-backed unique constraint; duplicate/blank snapshot quarantined before commit. |
| Returning rows are omitted from Bronze | Compare against immediate previous snapshot, not cumulative historical fingerprints. Upgrade legacy index from latest verified raw; A→B→A tested. |
| Repeated snapshots exhaust storage | Preflight free-space reserve and explicit, opt-in raw retention maintenance; latest raw and all Bronze retained, retirement visibly recorded. Test only deletes old raw in an isolated fixture. |
| Large extracts exhaust process memory | Stream source/hash/CSV/Bronze writes and use SQLite temporary snapshot index; JSON events decode incrementally, per-event bound and source limit. 25,000-row fixture without Path.read_bytes. |
| Historical verification slows ingestion | Latest batch and new artifact verification on normal run; explicit verify audits retained history. Older corruption test is detected by full audit. |
| Concurrent ingestion runs fail | Portable repository-wide cooperative lock queues ingestion/verify/retention before SQLite processing; original concurrent-process test passes. |
| Invalid retry delay aborts run | Reject negative, nonnumeric, boolean, nonfinite and excessive retry delays at config load. |
| CDC validation accepts malformed events | Dataset verifier uses the same CDC event contract even when checksum and count match. Test tampers event and updates manifest hash. |
| Runtime artifacts are not ignored | Idempotent helper appends targeted rules to existing .gitignore without replacing team rules. Test verifies preservation and repeated invocation. |

## Operational limits and decisions

- The local Python adapter is not a deployed Azure service. Governance remains a policy simulation, not OS access control. The dataset fixtures are synthetic. Real healthcare data requires enforced storage and identity permissions.
- Source extracts are limited to 64 MiB per file, CDC events to about 2 MiB in decoded characters, and CSV uses Python's bounded field parser. Raw/CSV/CDC streaming avoids full-file row lists in ingestion; the baseline verifier is intended for the fixed small source pack, and metadata export still materializes the operational ledger. Larger production workloads should use a streaming/partitioned store and paginated operational logs.
- Cooperative processes on one local filesystem share an advisory lock. Uncooperative processes or multiple hosts require a separate coordination mechanism. Windows lock and write-through branches need the user's actual Windows regression run. Abrupt power loss was not physically simulated.
- Retention defaults to preserving all original raw snapshots. Reserve is 64 MiB plus conservative batch space. Before a disk fills, an operator can back up historical raw snapshots externally, then run the explicit retention command below. It deletes old local raw copies, is never automatic, and preserves their recorded hashes/retirement markers, the latest raw per source, and all Bronze. Verification reports retired files as not locally verifiable. Do not use retention during this PR validation; no deletion is necessary.
- Spreadsheet text neutralization is for the reporting export, not an authorization boundary or a guarantee for third-party tools that rewrite/reopen CSV. Raw and Bronze contents remain exact source values.
- Latest raw is used to migrate prior cumulative fingerprints on the first changed CSV snapshot. Do not reset existing SQLite or delete Bronze; if historic downstream consumers already missed a reversion before upgrade, reconcile them separately.

Optional maintenance after external backup and only with team approval:
```cmd
python ingestion/carebridge_ingestion.py prune-raw --keep-raw 10 --confirm-prune
```

## Reference execution

Linux reference test environment, not Windows or GitHub CI. Baseline: 52,531 records, seven batches, all source checksums intact, 0 new records on unchanged replay. Existing earlier checkpoint verified with the corrected code: 52,531 aggregate Bronze records, replay 0. Original 10 tests + 14 added review tests = 24 passing tests. POSIX directory fsync test skips on Windows; Windows uses a different write-through implementation. Explicit failure scenarios within tests are expected and checked. See `docs/review_evidence/pr1_reference_tests.txt` and `docs/review_evidence/pr1_reference_validation.txt`.

After applying: run source verifier, ingestion verify, incremental, recovery drills, governance, and unittest discovery on the actual laptop. Commit only the reviewed source/config/docs and screenshots, then push to the existing branch. Keep the PR open for Sourcery's next review and Usha's integration decision.
