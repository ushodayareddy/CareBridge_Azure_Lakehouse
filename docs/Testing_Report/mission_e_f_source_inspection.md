# Mission E and F source inspection

**Result:** All seven source files are present. The six CSVs contain **52,520** records with zero missing values, duplicate rows, duplicate primary keys or broken checked references. The CDC stream contains **11** events, including two exact duplicate deliveries and one stale delivery. These findings describe the source snapshot only.

## Location and method

The source archive is `%USERPROFILE%\Downloads\Day08_CareBridge_Synthetic_Datasets.zip`. Its `data/landing/` directory contains all seven files. The project working tree contained only the earlier synthetic test fixtures, not the supplied source files. The archive was read directly without extraction or modification. No scripts from the archive were executed.

The inspection independently counted records, checked every column for blanks, checked full-row and primary-key duplicates, parsed dates and numeric amounts, checked references and billing arithmetic, and compared file hashes and counts with the supplied manifest. All seven hashes and counts matched. A source-only run of the Mission E validator used the observed status values for inspection. It reported no issues. No Silver or Gold target was available for reconciliation.

## Files and inferred types

All paths below are relative to `data/landing/` inside the archive. CSV identifiers are text. Dates use `YYYY-MM-DD` and timestamps use UTC ISO 8601 with `Z`.

| File | Rows | Columns and observed types |
| --- | ---: | --- |
| `patients.csv` | 5,000 | Text `patient_id`, `full_name`, `city`, `source_system`; date `date_of_birth`, `registration_date`; timestamp `updated_at` |
| `appointments.csv` | 16,000 | Text `appointment_id`, `patient_id`, `clinic_id`, `appointment_status`, `booking_channel`; timestamp `appointment_datetime`, `updated_at` |
| `visits.csv` | 12,000 | Text `visit_id`, `appointment_id`, `patient_id`, `clinic_id`, `visit_type`, `visit_status`; timestamp `visit_datetime` |
| `billing.csv` | 10,000 | Text `bill_id`, `visit_id`, `bill_status`; date `bill_date`; decimal `gross_amount`, `discount_amount`, `net_amount`; timestamp `updated_at` |
| `payments.csv` | 9,500 | Text `payment_id`, `bill_id`, `payment_status`, `payment_reference`; timestamp `payment_datetime`; decimal `payment_amount` |
| `clinics.csv` | 20 | Text `clinic_id`, `clinic_name`, `city`, `region`; integer `active_flag` |
| `cdc_changes.json` | 11 | JSON array with string `entity`, `business_key`, `operation`, `event_timestamp`; integer `source_sequence`; object `payload` |

## Validation results

Each CSV had zero blank fields, duplicate full rows and excess primary-key occurrences. All seven reference checks passed, including appointments to patients and clinics, visits to appointments, patients and clinics, billing to visits, and payments to billing. Visit patient and clinic values also matched their appointments.

All checked date and timestamp values parsed. The source-only validator found no logically invalid future dates under its rules at inspection time. There were 1,000 future appointments, all `SCHEDULED`. No bill date preceded its visit date and no payment date preceded its bill date.

| Status field | Observed values and counts |
| --- | --- |
| Appointment | `COMPLETED` 12,000, `CANCELLED` 1,800, `NO_SHOW` 1,200, `SCHEDULED` 1,000 |
| Visit | `COMPLETED` 12,000 |
| Bill | `ISSUED` 10,000 |
| Payment | `SUCCESS` 9,000, `FAILED` 300, `PENDING` 200 |

All clinic active flags were `1`. Booking channels were `ONLINE` 3,987, `PARTNER` 3,976, `PHONE` 4,077 and `WALK_IN` 3,960. Observed statuses require team confirmation before adoption as the production allowlist.

Billing totals were gross 76,922,959.00, discount 5,799,427.00 and net 71,123,532.00. There were no invalid or negative billing amounts, discounts exceeding gross, or net calculation mismatches. Payment amounts were numeric and nonnegative. Only `SUCCESS` payments total 63,029,526.73 in the source snapshot. Comparing successful payments with bill net amounts yields 8,500 fully paid, 300 partially paid, 200 overpaid and 1,000 unpaid bills. The source does not specify a currency.

CDC contains 8 updates, 2 inserts and 1 delete across patients, clinics and billing. There were two exact duplicate deliveries, one stale delivery after a newer sequence, and no conflicting same-sequence events or malformed key/payload checks. All event timestamps parsed. The unique billing correction for `B000001` changes net from 2,849.40 to 2,699.40, a decrease of 150.00. Its arithmetic is valid. Applying it once would change net revenue by that amount. These events require sequence-aware processing; they are not duplicate baseline rows.

## Suitability and remaining work

The source is suitable for Mission E source validation and for preparing Mission F baseline reporting. The CDC stream is suitable for testing duplicate, stale and corrected-event handling. Final source-to-target reconciliation and a production Gold gate require actual batch-scoped Silver/Gold outputs and agreed status and quarantine contracts. Historical lookup requires the team’s SCD Type 2 output. No target data, MySQL import, SQL query execution, Power BI dashboard or shared pipeline recovery was verified in this inspection.

Keep the original archive and source files unchanged. Use only synthetic data and exclude patient names and birth dates from general reporting. The supplied handoff describes the intended source contract. Its claims were checked against the archive where indicated above.
