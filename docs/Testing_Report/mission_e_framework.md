# Mission E data quality framework

## Scope and integration state

The Python implementation validates batch-scoped source rows, returns accepted rows and rejected-record references, reconciles batch-scoped target rows, and returns a publication decision. It does not write Delta tables or publish Gold. The team must confirm the Silver/quarantine interfaces, Gold grain and approved status values before production integration. The fixtures under `tests/fixtures/mission_e/` are synthetic test inputs only and are not project datasets.

Python 3.10 or later is required. The framework uses only the standard library. It runs in memory and is intended for small exports and interface testing. For large Delta tables, the lakehouse engineer should implement equivalent distributed checks and persist the agreed results in the existing quarantine and metadata stores.

## Rules

The source columns follow the supplied challenge contract in `quality/contracts.py`. Required fields are explicit there. Optional fields such as payment reference are not rejected when absent. Source CSVs must contain all required headers.

| Dataset | Critical checks |
| --- | --- |
| Patients | Required ID and business fields, duplicate ID, valid birth and registration dates and update timestamp, no future values, birth no later than registration |
| Clinics | Required ID, name, city, region and active flag, duplicate ID |
| Appointments | Required fields, duplicate ID, valid appointment and update timestamps, update not in future, accepted patient and clinic references, approved status |
| Visits | Required fields, duplicate ID, valid nonfuture visit timestamp, accepted appointment, patient and clinic references, patient and clinic match appointment, approved status |
| Billing | Required fields, duplicate ID, valid nonfuture bill date and update timestamp, accepted visit reference, finite nonnegative amounts, discount no greater than gross, net equals gross minus discount, approved status |
| Payments | Required fields, duplicate ID, valid nonfuture payment timestamp, accepted bill reference, finite nonnegative payment amount, approved status |

The default financial tolerance is zero. API callers can set a nonnegative `financial_tolerance` in both validation and reconciliation if the team documents a rounding policy. The CLI uses zero. Monetary calculations use `Decimal`.

ISO dates use `YYYY-MM-DD`. Timestamps require seconds and accept `T` or a space, optional fractional seconds, and `Z` or a numeric offset. Naive timestamps are interpreted as UTC. An appointment may be scheduled in the future. Mixed timestamp representations within a dataset column produce warnings. When a timezone-aware watermark is supplied, records with an update or event time before it receive a late-arrival warning. Late records remain accepted unless another rule rejects them. Clinics have no event time in the supplied contract.

Status allowlists are case-sensitive and supplied by the team. A missing allowlist for appointments, visits, billing or payments creates a critical configuration issue and blocks publication. The `TEST_` values in the fixture are exclusively test values. The active flag is required, but its allowed representation needs team confirmation.

Duplicate detection treats the first occurrence of a key in a batch as the candidate and rejects later occurrences. CDC versions must be resolved upstream using the team’s approved ordering and operation rules before applying this current-record contract. Historical SCD rows need a version-aware contract and are not validated as current records here.

## Rejections and references

Each rejected row receives a manifest entry with its dataset, batch, key, source file, one-based data-record number, reason, severity and timestamp. Multiple critical issues for a row are combined. The source remains unchanged. The manifest deliberately excludes row payloads and patient names and birth dates. Preserve the source file and its ordering so the manifest can locate the row. Treat manifests and identifiers as restricted operational data. The API also returns accepted and source rows in memory for the caller to route into approved stores.

For incremental batches, `reference_datasets` may provide trusted current Silver records for existing parents. Each reference needs its business key, and appointment references also need `patient_id` and `clinic_id`. Reference keys must be unique. Newly accepted batch records supersede the reference lookup for the same key. These reference records do not count toward the batch. The caller must supply an appropriate, consistent snapshot.

## Reconciliation and publication

For each dataset, the report records source, target, accepted, rejected, duplicate and late counts. Duplicate and late counts are subsets, so they are never subtracted a second time. The expected target count is accepted count minus explicitly documented filtered keys. API callers may pass `documented_filters` as a mapping of dataset to `{key: reason}`. Reconciliation compares the target key multiset with expected keys. Billing additionally compares gross, discount and net totals and per-key values. Source minus target differences are retained even when explained by rejected or filtered rows. Unparseable billing amounts make financial reconciliation fail.

All six source datasets and target datasets are required. Any critical validation issue, missing or failed reconciliation, or reconciliation from another validation run blocks publication. Warnings alone do not block. A fresh validation ID prevents reuse of a decision from an earlier run of the same batch. The gate returns a decision and reasons. The Gold owner must enforce `publish_allowed` before writing Gold and persist the decision with the batch and validation IDs. The target must represent the same batch and current-record grain as the source contract. Aggregate Gold tables need an agreed adapter or a corresponding detail-level comparison.

## Run the synthetic tests

From the repository root in PowerShell:

```powershell
python -m unittest discover -s tests -v
python -m quality.run_batch --source tests/fixtures/mission_e --target tests/fixtures/mission_e --batch TEST_BATCH --statuses tests/fixtures/mission_e/statuses.json --as-of 2025-02-01T00:00:00Z --output ../mission_e_test_run
python tests/run_mission_e_scenarios.py --output ../mission_e_scenarios
```

The second command compares the fixture with itself to exercise the runner only. Use a new output directory for each run. Exit code 0 means pass, 2 means blocked, and other nonzero codes indicate execution failure. The output contains `report.json`, `rejections.jsonl` and `scorecards.csv`. Optional `--watermark` and `--references` arguments enable late detection and trusted parent lookups. An existing output directory is never overwritten.

The scenario runner exercises a baseline, an invalid billing correction, a corrected rerun, a missing target export and a recovered export. It preserves each scenario’s synthetic inputs and outputs. The recorded local results are in `mission_e_synthetic_run.json` and `mission_e_test_results.txt`. These tests exercise the quality interface and simulate a missing publication input. They do not execute or verify a Delta MERGE, Gold publication, or a live pipeline restart.

For actual integration, export six source CSVs using the supplied source contract and six target CSVs named by dataset. Target CSVs need the business key and, for billing, all three amount columns. They need no patient names or dates of birth. A `batch_id` column, when present, is checked against `--batch`. Supply approved statuses in the same JSON shape as the fixture. Reference CSVs use target-style headers and appointment references additionally require patient and clinic IDs. The CLI does not infer batch membership from filenames.

## API integration

```python
from quality import validate_batch, reconcile_batch, evaluate_gate, scorecards

validation = validate_batch(source_rows, batch_id, status_values=approved_statuses,
                            source_files=source_files, reference_datasets=silver_snapshot)
reconciliation = reconcile_batch(validation, target_rows)
decision = evaluate_gate(validation, reconciliation)
cards = scorecards(validation, reconciliation, decision)
if decision.publish_allowed:
    # The Gold owner may continue publication here.
    pass
```

`source_rows` and `target_rows` map dataset names to iterable mappings. Supply all six names, including empty lists for datasets with no rows in the batch. `validation.datasets[name].accepted_rows` contains accepted data. `validation.rejected_records()` returns manifest entries. `cards` contains dataset rows and a weighted batch summary. Agree on status values, source event time, batch scope, quarantine storage, Gold grain and write semantics with the team before enabling publication. The framework does not itself provide transactional writes or an idempotent Silver/Gold merge.
