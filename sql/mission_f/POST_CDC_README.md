# Post-CDC Silver serving and validation

This integration uses the eight synthetic Silver exports from Ushodaya's
`ushodaya-lakehouse-cdc` branch. The local MySQL tables use the `silver_`
prefix. Existing baseline tables and the preliminary Power BI work are left
unchanged. These are Silver results, not final Gold results.

## Reproduce

From the repository root, on the Shreya branch, retrieve the exports if absent.
The restore writes only the requested export directory into the working tree.

```powershell
git fetch origin
git restore --source=origin/ushodaya-lakehouse-cdc -- outputs/post_cdc_silver/
python -m pip install -r requirements.txt
python -m quality.post_cdc_validation --report docs/Testing_Report/new_validation.json
python sql/mission_f/load_post_cdc.py --prompt-password --report docs/Testing_Report/new_load.json
python sql/mission_f/verify_post_cdc.py --prompt-password --report docs/Testing_Report/new_queries.json
python -m unittest discover -s tests -v
```

Report paths must not already exist. MySQL 8.0.16 or later is required. The
loader verifies the complete contents on repeat delivery and refuses a
different batch or conflicting data. MySQL credentials are supplied at the
prompt or through the existing connection environment variables. Do not
commit credentials or the teammate-owned export files.

The validation and verification commands also accept an upstream CDC report
through `--cdc-report`. Verification additionally accepts `--cdc-log` for
the category balances. Retrieve these upstream artifacts into a local scratch
directory using `git show origin/ushodaya-lakehouse-cdc:outputs/actual_cdc_validation.json`
and `git show origin/ushodaya-lakehouse-cdc:Evidence/Ushodaya/16_Actual_CDC_Integration.log`.
Pass the saved file paths to the respective options. The committed comparison
reports record the independently checked figures for this run.

## Controls and interpretation

- The validator checks the exact export columns, required values, key
  uniqueness, date/time parsing, applicable future dates, references,
  appointment/visit consistency, monetary equations and billing/payment
  classifications. Historical rows for deleted patients are retained.
- The historical lookup uses UTC half-open intervals
  `effective_from <= as_of < effective_to`, with a null end for open
  intervals. The current snapshot is checked against open history rows.
  The example parameters in query 7 select a real synthetic historical
  version from the supplied export.
- Revenue is calculated from the corrected one-row-per-bill snapshot.
  Collection totals include only successful payments. A negative balance
  means an overpayment. The clinic scorecard aggregates each fact separately
  to prevent join multiplication.
- The reporting schema excludes patient names and dates of birth.
  Gold reconciliation remains pending until actual Gold outputs are supplied.
  Power BI development is paused.

## Results for this run

The JSON reports in `docs/Testing_Report/post_cdc_*.json` contain the
per-dataset checks, load and repeat-load verification, query samples, SCD2
checks and upstream comparisons. The seven SQL files are in
`sql/mission_f/queries/post_cdc/`. Query 7 uses patient history because the
provided historical export is patient history. The SQL verification script
executes the full results, including queries whose Workbench display may
limit rows.

| Dataset | Rows |
| --- | ---: |
| clinics | 20 |
| patients | 5,001 |
| appointments | 16,000 |
| visits | 12,000 |
| billing | 10,000 |
| payments | 9,500 |
| patient_history | 5,006 |
| billing_reconciliation | 10,000 |

Corrected net revenue was 71,123,382.00 and successful payments were
63,029,526.73. The 150.00 correction on B000001 leaves a 150.00 overpayment.
The reported financial comparisons matched. Gold-level reconciliation and
dashboard updates remain pending.
