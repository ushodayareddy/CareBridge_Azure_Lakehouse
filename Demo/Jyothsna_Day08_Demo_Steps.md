# Actual Windows evidence / demo checklist
Run in the repository root. Capture the following as your actual screenshots (PNG/JPG/WebP format matching the real file; no extension-only conversion). Use the team Screenshots folder for your own contribution.

1. 01_repository_branch: `git branch` (jyothsna-ingestion-governance).
2. 02_dataset_validation: `python data_generation/verify_carebridge.py`.
3. 03_dataset_push: successful Git push.
4. 04_full_ingestion: `python ingestion/carebridge_ingestion.py full` (first run 52,531).
5. 05_bronze_verification: `python ingestion/carebridge_ingestion.py verify` (7 committed batches).
6. 06_incremental_replay: `python ingestion/carebridge_ingestion.py incremental` (0 rows).
7. 07_watermark_failure_recovery: `python ingestion/carebridge_drills.py` (expected injected FAIL then PASS recovery).
8. 08_schema_drift_recovery: same drill results, final PASS and quarantine.
9. 09_governance: `python security/carebridge_governance.py` (5,000 safe rows, denied raw/Bronze, allowed reporting).
10. 10_regression_tests: `python -m unittest discover -s tests -p test_jyothsna_ingestion.py -v` (10 tests OK).
11. 11_architecture: open docs/Jyothsna_CareBridge_Architecture.png.
12. 12_review_push: staged exact contribution files then push to personal branch.

Demo narration: "I generated and validated seven synthetic sources. The config defines seven source adapters and the ADLS path convention. Initial full loads produce 52,531 records; unchanged replay produces zero. Original bytes and selected Bronze records are stored separately; the transactional ledger commits a watermark only after valid publication. In an isolated test, a premature external checkpoint and failed write recover four records without skipping tied or late rows. Schema drift is quarantined and corrected replay stays idempotent. Analytics is denied raw/Bronze access by the local policy simulation and receives an allowlisted projection. Azure identity, storage, monitoring and pipeline mapping are documented; real cloud resources are not deployed."
