# Day 08 — Shreya’s individual contribution

## Assigned work

I worked on Mission E, data quality gates and reconciliation, and Mission F,
SQL serving and business analytics. The local MySQL database
`CareBridge_Analytics_DB` serves as the hackathon’s documented equivalent to
Azure SQL. The team’s Gold publication remains a separate integration step.

## Implementation and team contribution

- Implemented reusable validation for required fields, keys, timestamps,
  references, financial equations and status values. The batch framework
  records issues, rejected records, scorecards and gate decisions.
- Added source-to-target accounting and isolated correction and partial-failure
  recovery tests. Validation results and execution evidence are under
  `docs/Testing_Report/` and `Screenshots/Shreya/`.
- Integrated the eight supplied post-CDC Silver exports into separate MySQL
  `silver_` tables. The loader checks the batch fingerprint and complete
  stored rows on repeat import. Patient names and dates of birth are excluded
  from the reporting schema.
- Executed seven SQL queries covering appointments, performance, revenue,
  collections, visit frequency, clinic operations and historical patient
  lookup. The historical lookup uses the supplied half-open SCD2 intervals.
- Compared the loaded financial results with Ushodaya’s reported controls.
  Corrected net revenue was 71,123,382.00, successful collections were
  63,029,526.73 and the net balance was 8,093,855.27. Bill B000001 retained
  a 150.00 overpayment after the correction.

## Validation and evidence

All eight Silver datasets passed validation. The repeat load returned
`EXISTING_VERIFIED`, and all seven queries ran successfully. SCD2 checks found
no invalid or overlapping intervals, duplicate current keys or mismatched
current records. The financial comparisons matched the reported figures.

See `sql/mission_f/POST_CDC_README.md` for reproduction steps and
`docs/Testing_Report/post_cdc_mysql_comparisons.json` for query results and
control comparisons. The implementation was included in merged PR #2.

## Challenges and lessons

The corrected bill required replacing the revenue value in the reporting
snapshot while preserving the original successful payment. Comparing at bill
level made the overpayment visible without counting the correction as another
bill. Historical rows for deleted patients also required separate treatment
from the current patient snapshot. These checks reinforced the importance of
explicit interval boundaries and independently aggregated fact tables.

## Final Gold integration

- Replayed the six source datasets and CDC events in memory and compared
  reporting-safe fields with the post-CDC Silver exports. All six matched.
- Independently reconstructed all seven Gold tables from Silver at their
  published grain. All rows matched and all 18 reported checks passed.
- Loaded separate `gold_` tables into MySQL, preserving the Silver tables.
  A second import verified the same rows without inserting duplicates.
- Executed all seven Gold queries. The billing results contained 8,499 fully
  paid, 300 partially paid, 201 overpaid and 1,000 unpaid bills. Six changed
  history boundaries passed the half-open interval lookup checks.
- Reconciled net revenue of INR 71,123,382.00, collections of INR 63,029,526.73
  and net balance of INR 8,093,855.27. The reported and calculated figures agree.
- Prepared a separate four-page Gold Power BI project using the verified
  reporting data. The Silver project remains a backup. Desktop verification
  and PBIX export require a successful model refresh.

## Evidence and reproduction

See `docs/Testing_Report/GOLD_INTEGRATION.md` and the accompanying JSON
reports for the comparison method, execution commands and results. The Gold
SQL files are in `sql/mission_f/queries/gold/`. The demonstration script is in
`Demo/Shreya_Day08_Demo_Script.md`.

## Challenges and learning

Gold uses aggregated appointment and revenue grains, while Silver retains the
underlying records. I compared complete reconstructed rows instead of treating
the row counts as directly comparable. The historical dimension also retains
closed versions for deleted patients. Separating current patient frequency
from history prevented incorrect current-row assumptions. A first Power BI
refresh ran out of memory, so the Gold project was changed to read separate
CSV snapshots of the verified data. Desktop refresh and export remain subject
to available memory and the local GoldFolder parameter.
