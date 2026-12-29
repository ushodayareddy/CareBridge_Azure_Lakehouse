# CareBridge Gold Analytics

The Streamlit dashboard is a lightweight alternative to the Power BI Gold project, whose refresh exceeded available memory. The Silver and Gold PBIP projects remain in place.

## Run locally

From the repository root, using Python 3.11–3.13:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r dashboard/requirements-streamlit.txt
.\.venv\Scripts\python.exe -m streamlit run dashboard/streamlit_app.py
```

Open the local URL printed by Streamlit. On macOS or Linux use `.venv/bin/python` in place of `.\.venv\Scripts\python.exe`. No database credentials are required.

## Sources and scope

The app reads the existing reporting-safe CSV snapshot in `dashboard/gold/data/` and the independent validation report in `docs/Testing_Report/gold_independent_validation.json`. It reads only the columns needed for each visual, caches the narrow projections, and represents monetary amounts as integer paise. It does not load patient names, birth dates or patient identifiers into the UI. Gold run and batch provenance are documented in the validation report.

Clinic and city filters apply to the clinic, revenue and operational pages. The date selector on Clinic Performance applies to the daily trend only. The quality page describes the full snapshot. Patient visit frequency has no clinic key and is shown for all clinics. Net balance is signed and includes overpayments. The report displays recorded validation results and does not rerun upstream validation on each page view.

## Verify

```powershell
python -m unittest discover -s tests -p test_streamlit_gold.py -v
```

The tests compare the displayed financial totals, counts, categories and filters with the Gold files and independent report, and exercise all four Streamlit pages. The dashboard is a local snapshot. Update the snapshot and matching validation report together when a new Gold run is published, then rerun the tests.

Genuine page screenshots, when captured, are kept in `Screenshots/Shreya/Gold/`.

To capture fresh evidence from the running app, install Playwright and Google Chrome, then run the following in a second terminal. Existing evidence is never overwritten by the capture script.

```powershell
python -m pip install "playwright>=1.50,<2"
python dashboard/capture_streamlit_evidence.py
```
