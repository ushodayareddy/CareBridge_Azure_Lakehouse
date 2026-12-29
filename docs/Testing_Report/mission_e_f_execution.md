# Mission E and F execution record

## Source validation

`quality/run_source_validation.py` reads the supplied ZIP without modifying it. The six CSVs were validated for keys, required fields, timestamps, references, status and financial arithmetic. Results are in `mission_e_source_baseline/scorecards.csv`, `report.json`, `rejections.jsonl` and `scorecard_summary.txt`. All 52,520 source rows were accepted. The rejection manifest is empty because the baseline had no rejected rows.

The status allowlists reflect observed baseline values and still require team approval. No watermark was supplied, so late detection is not configured. Clinics have no event timestamp. Source-to-Silver/Gold reconciliation and the publication decision remain `PENDING_TARGET`. No shared pipeline was modified.

```powershell
$archive = "$env:USERPROFILE\Downloads\Day08_CareBridge_Synthetic_Datasets.zip"
python -m quality.run_source_validation --archive $archive --batch JYOSTHNA_SOURCE_BASELINE --output ../new_source_validation_run
```

Pass `--watermark 2026-12-01T00:00:00Z` only when that watermark is appropriate for the batch. Use a new output directory for every run. Rejection entries reference the original ZIP member and one-based data-record number. No original rows are deleted or modified.

## Tests and limitations

The isolated recovery tests model a corrected bill delivered twice and a partial publication followed by keyed retry. They verify gate behavior, counts and billing differences. They do not run Delta MERGE or restart a shared pipeline. See `mission_e_recovery_test_results.txt` and `mission_e_f_test_results.txt`.

The six baseline SELECTs passed an in-memory SQLite portability check against the source projection. `mission_f_portable_query_results.json` records result counts and control checks. SQL amounts in that harness are integer minor units.

The local MySQL database was subsequently created and loaded. All six queries executed successfully. `mission_f_mysql_query_results.txt` contains actual MySQL results and `mission_f_mysql_verification.json` records verified source counts, billing totals and the privacy-safe patient projection. A repeat load returned `EXISTING_VERIFIED`.

An isolated MySQL temporary-table probe applied the source billing correction to `B000001`. Net changed from 2,849.40 to 2,699.40 while successful payments remained 2,849.40, producing `OVERPAID`. A duplicate delivery changed zero rows and the probe retained one bill. The baseline tables were unchanged. The first schema attempt failed on a cross-column check, which was corrected before resuming the empty partial schema. See `sql/mission_f/README.md` for commands.

The historical lookup needs Ushodaya’s SCD Type 2 output. The source CDC file contains a billing correction and duplicate deliveries, but the baseline SQL loader does not apply those events. Final Gold revenue and corrected-rerun verification remain pending.

Run the test suite with `python -m unittest discover -s tests -v`.
