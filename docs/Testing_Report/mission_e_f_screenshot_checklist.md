# Shreya’s screenshot checklist

The inspection, source scorecard and SQLite portability summary have screenshots. MySQL results are recorded in text and JSON. Dedicated MySQL screenshots and live pipeline evidence remain pending.

| No. | Evidence | Screenshot state |
| ---: | --- | --- |
| 1 | Dataset inspection and row counts | Captured in `Screenshots/Shreya/Mission_E/dataset_inspection.jpg` |
| 2 | Null validation | Source validation executed; dedicated screenshot pending |
| 3 | Duplicate detection | Source validation executed; dedicated screenshot pending |
| 4 | Timestamp validation | Source validation executed; dedicated screenshot pending |
| 5 | Referential integrity | Source validation executed; dedicated screenshot pending |
| 6 | Financial validation | Source validation executed; dedicated screenshot pending |
| 7 | Accepted and rejected records | Baseline has no rejected records; isolated tests cover rejection |
| 8 | Source-to-target reconciliation | Silver and Gold comparisons executed; see Gold integration report |
| 9 | Critical quality gate failure | Pending execution screenshot |
| 10 | Successful quality gate | Gold checks passed; dedicated screenshot pending |
| 11 | Dataset quality scorecard | Captured in `Screenshots/Shreya/Mission_E/source_quality_scorecard.jpg` |
| 12 | Corrected batch rerun | Post-CDC repeat import verified; see MySQL report |
| 13 | MySQL database creation | Executed; screenshot pending |
| 14 | Table creation and relationships | Executed; screenshot pending |
| 15 | Dataset import | Verified; screenshot pending |
| 16 | Daily appointments query | MySQL executed; screenshot pending |
| 17 | Appointment performance query | MySQL executed; screenshot pending |
| 18 | Monthly revenue query | MySQL executed; screenshot pending |
| 19 | Payment reconciliation query | MySQL executed; screenshot pending |
| 20 | Patient visit frequency query | MySQL executed; screenshot pending |
| 21 | Clinic scorecard query | MySQL executed; screenshot pending |
| 22 | Historical dimension lookup | Executed; existing screenshot `Screenshots/Shreya/Mission_F/business_07_historical_lookup.png` covers Silver. Gold result is in `gold_mysql_verification.json`; new screenshot pending. |
| 23 | Power BI clinic performance | Gold PBIP prepared; Desktop verification and screenshot pending |
| 24 | Power BI revenue analytics | Gold PBIP prepared; Desktop verification and screenshot pending |
| 25 | Power BI data quality | Gold PBIP prepared; Desktop verification and screenshot pending |
| 26 | Power BI operational scorecard | Gold PBIP prepared; Desktop verification and screenshot pending |

The SQL portability summary is captured in `Screenshots/Shreya/Mission_F/sql_portability_checks.jpg`. It documents SQLite execution. A separate MySQL correction probe and isolated partial-publication tests have executed. Capture their results in `Screenshots/Shreya/Failure_Testing/`. A live shared pipeline recovery remains pending. Use the MySQL Workbench result grid for SQL evidence and the Power BI Desktop report pages for dashboard evidence. Avoid credentials and patient names or birth dates in every capture.

Verify the individual branch on GitHub after pushing the screenshot.

## Gold run ce3d782ff6b2

All seven Gold tables, 18 upstream checks, MySQL queries and SCD2 boundaries
were verified. New Gold execution screenshots remain pending because the
desktop capture returned a black screen. Existing screenshots are preserved.
See `GOLD_INTEGRATION.md` for the reports and Power BI refresh steps.
