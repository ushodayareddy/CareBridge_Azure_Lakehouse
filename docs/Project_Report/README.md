# CareBridge | Healthcare lakehouse
**Day 08 · 29 December 2026 · Team project report**

CareBridge needs to track visits and revenue across 20 clinics even when corrections arrive late. The team processed 52,531 synthetic records and published seven reporting tables. The local pipeline completed all ten stages in 121.1 seconds.

## What changed after processing

Bill B000001 illustrates why revenue and collections need separate measures. The clinic collected ₹2,849.40. A later correction reduced the bill to ₹2,699.40. The same correction arrived twice. Applying it once reduced total net revenue by ₹150 and identified a ₹150 overpayment.

| Measure | Result |
|---|---:|
| Net revenue before correction | ₹7,11,23,532.00 |
| Corrected net revenue | ₹7,11,23,382.00 |
| Successful collections | ₹6,30,29,526.73 |
| Amount due on unpaid and partially paid bills | ₹81,14,005.27 |
| Excess payments | ₹20,150.00 |
| Net balance after credits | ₹80,93,855.27 |

The net balance offsets credits against amounts due. For collection follow-up, use individual unpaid and partially paid bills.

## Team and architecture

| Owner | Responsibility |
|---|---|
| Jyothsna Sree | Missions A, B and G. Source generation, ingestion, recovery and access controls |
| Ushodaya Namala | Missions C and D. Delta processing, history, team integration and Gold publication |
| Shreya | Missions E and F. Independent validation, reconciliation and MySQL analytics |

[Architecture diagram](../Jyothsna_CareBridge_Architecture.png) · [Ingestion design](../Jyothsna_Missions_ABG_README.md) · [Individual contributions](../../Individual_Contributions/)

The team modelled ADLS Gen2 with local folders, ADF with Python and SQLite, and Databricks processing with local PySpark and Delta Lake. MySQL serves as the separate SQL reporting environment. Access controls are simulated. All records are synthetic.

1. **Ingest.** Verify the source manifest, run full ingestion, verify stored artifacts and check for incremental changes. SQLite tracks committed batches. Spark reads the verified Landing snapshot directly. The current workflow does not automatically consume new ledger extracts.
2. **Transform.** Bronze retains source rows and batch metadata. Silver validates six base datasets, checks references and separates rejects and duplicate keys. All 52,520 base rows passed. The remaining 11 events enter change processing.
3. **Reconstruct history.** Nine unique events remain after removing two duplicate deliveries. Sequence order preserves the late Chennai update for P00001 before Mumbai and Pune. Historical queries include the start timestamp and exclude the end timestamp. The baseline starts at the recorded update time. One soft deletion leaves 5,001 active patients and 5,006 historical versions.
4. **Publish.** The reporting export excludes names and dates of birth. Independent validation checks eight CSVs. Gold publication checks counts and finances before writing a new run folder. The publication report is updated after all table writes succeed.

## Reporting outputs

[Gold CSVs for ce3d782ff6b2](../../outputs/gold_csv/ce3d782ff6b2/) · [Validation report](../../outputs/gold_validation.json)

| Output | Rows | Interpretation |
|---|---:|---|
| Daily appointments | 5,819 | Groups by date, clinic, city and channel |
| Appointment performance | 20 | Rates use all bookings as the denominator |
| Monthly revenue | 60 | Clinic and month totals |
| Billing reconciliation | 10,000 | One row per bill |
| Patient visit frequency | 5,001 | One row per active patient |
| Clinic scorecard | 20 | Appointments, visits and financial measures |
| Patient history | 5,006 | Time-bounded city versions |

Of 16,000 bookings, 12,000 were completed, 1,800 cancelled, 1,200 recorded as no-shows and 1,000 scheduled. The completion rate was 75% across all bookings.

## Reproduction and limits

Follow the [repository setup](../../README.md), then run `python -u main.py` from the root. The recorded pipeline run was `20261229_145744_cce59d`. Subsequent runs generate new identifiers. The ten stages end at local Gold publication. MySQL loading and dashboard refresh are separate. Expected counts and financial assertions are specific to this training snapshot.

[Consolidated tests and recovery evidence](../Testing_Report/Day08_Consolidated_Testing.md)
