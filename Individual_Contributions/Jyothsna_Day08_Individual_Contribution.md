# Day 08 — CareBridge Azure Lakehouse
**Gunda Jyothsna Sree** | Data Ingestion & Cloud Infrastructure Engineer | Missions A, B & G

## Work completed in the implementation
- Generated deterministic synthetic datasets: 5,000 patients, 16,000 appointments, 12,000 visits, 10,000 bills, 9,500 payments, 20 clinics and 11 CDC envelopes (52,531 total input records); verified source SHA-256, keys and financial arithmetic.
- Designed ADLS Gen2 landing/raw, Bronze, Silver, Gold and restricted quarantine zones. Implemented original-byte archival and batch-partitioned Bronze extracts, checksummed metadata and reproducible local ADF equivalent.
- Configured seven sources, full and snapshot-diff incremental loads, append-only CDC extraction, transactional watermark and row-fingerprint state, committed batch ledger, retry and success/failure logging. Demonstrated no-op replay.
- Implemented isolated watermark failure and schema drift recovery drills: failure committed zero rows, recovery ingested 4 changed/new rows (2 late/tied), replay ingested zero, schema rename was quarantined and corrected replay did not duplicate records.
- Designed Entra ID, managed identities, RBAC/ACL, Unity Catalog and Key Vault mapping; simulated role denial to raw/Bronze and allowlisted a 5,000-row baseline patient projection without full_name and date_of_birth.
- Created Azure architecture diagram, integration contract, documentation and regression tests.

## Reference execution results
Local Linux reference full: 52,531 Bronze records across seven committed sources, all raw/Bronze checksums verified; unchanged incremental: 0 additional rows. Ten automated regression tests passed, including concurrent execution, retry, CDC prefix checks, manifest mismatch, corrupted artifact fail-closed, recovery, config onboarding and governance. Windows execution verified successfully: 52,531 Bronze records, seven verified batches, zero additional rows on replay, all recovery drills passed, governance simulation passed and all 10 regression tests passed in 2.824 seconds. Team integration and the final review are separate.

## Scope and limits
Only synthetic data. Azure deployment is a design mapped to local Python/SQLite/filesystem; real RBAC, Entra, ADF, ADLS and Key Vault are not deployed. Bronze source-formatted records are consumed by team Mission C/D for Delta Lake and CDC/SCD2; Mission E/F own quality gates and reporting. Local role policy is only a simulation. Fingerprint extraction scans changed source snapshots and is not source-side predicate pushdown. Downstream consumption must use committed batch metadata.

## Learning
Hands-on metadata-driven ingestion, ADLS Gen2 architecture, watermark recovery, idempotency, source lineage, schema drift quarantine, governance, role separation, audit trails, automated regression tests and Git collaboration.
