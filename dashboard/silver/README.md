# CareBridge Silver dashboard

The four-page report uses a privacy-safe, aggregated snapshot exported from
the verified `silver_` tables in `CareBridge_Analytics_DB`. It is a point-in-time
Power BI import, not a live MySQL connection. The snapshot contains no patient
names, dates of birth or patient identifiers. The original preliminary project
in `dashboard/` remains unchanged.

## Pages

- Clinic Performance uses appointment dates, clinic, city and booking channel.
- Revenue & Payments uses corrected bills and successful payments. Revenue uses
  bill dates and collections use payment dates, both in UTC. The classification
  chart uses the verified bill-level reconciliation.
- Data Quality & Reconciliation shows the passing Silver validation results and
  comparisons with the upstream reported financial controls. These are not
  Gold reconciliation results.
- Clinic Operational Scorecard combines independently aggregated appointments,
  visits, bills and successful payments.

## Refresh

Run from the repository root after the Silver load and validation reports have
been refreshed and verified. The exporter requires a new output path and reads
the password from the prompt or the existing MySQL connection environment.

```powershell
python dashboard/export_silver_snapshot.py --prompt-password --output dashboard/silver/data/new_silver.csv
```

Review the new export and its validation controls before replacing the
dashboard-owned snapshot. Then run `python dashboard/build_silver_report.py`
to rebuild the PBIP. Open `dashboard/silver/CareBridge_Silver.pbip` in Power BI
Desktop and save a new PBIX using File > Save As. The embedded snapshot lets the
report open without storing MySQL credentials.

Final Gold reconciliation and any Gold-based dashboard refresh remain pending
until Ushodaya supplies the published Gold outputs.
