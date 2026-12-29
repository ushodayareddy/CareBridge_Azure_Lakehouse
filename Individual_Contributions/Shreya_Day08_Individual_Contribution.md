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

## Remaining integration

Final Gold reconciliation is pending until Ushodaya supplies the published
Gold outputs. The Silver-based dashboard is being prepared separately and is
not included in the completed implementation PR. Its Power BI Desktop
verification and screenshots remain pending.
