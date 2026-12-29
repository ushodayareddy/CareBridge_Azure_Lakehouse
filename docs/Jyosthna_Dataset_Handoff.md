# CareBridge synthetic source handoff — Day 08

Use `data/landing/` as the shared source location in the existing repository. This bundle adds only dataset-generation, input and metadata/documentation files. It does not replace the team README, processing, SQL, quality, or other members' work.

## Reproduce and verify
Run from the repository root with Python 3.10+ (standard library only):
```cmd
python data_generation/generate_carebridge.py
python data_generation/verify_carebridge.py
```
Generation overwrites these seven synthetic source files; coordinate before regenerating. The seed is 20261229. SHA-256, record counts and finance controls are in `metadata/jyosthna_source_manifest.json`. Preserve the source bytes; use the provided Git attributes to avoid newline conversion. Do not use real patient data.

## Contract
All CSV headers exactly match the assignment; UTC timestamps are ISO 8601 with Z suffix, dates are YYYY-MM-DD, amounts have two decimal places and clinic active_flag is 1/0. CSV files use UTF-8 and LF. CDC is a JSON array (Spark: multiline=true), events in delivery order. Baseline is a clean snapshot; deliberate anomalies are identified in the CDC fixture rather than silently polluting the baseline. The CDC file is applied AFTER loading the six baseline CSVs. Treat baseline sequence as 0, sequence ordering per entity/business_key. Entity names are plural and correspond to CSV stems; keys are strings. Update payloads are full rows, delete payloads contain only the key.

| Source | Rows | Primary key |
|---|---:|---|
| patients.csv | 5,000 | patient_id |
| appointments.csv | 16,000 | appointment_id |
| visits.csv | 12,000 | visit_id |
| billing.csv | 10,000 | bill_id |
| payments.csv | 9,500 | payment_id |
| clinics.csv | 20 | clinic_id |
| cdc_changes.json | 11 | entity + business_key + source_sequence (duplicates deliberately present) |

Baseline comprises 52,520 CSV rows; CDC adds 11 event envelopes, including 2 exact duplicate deliveries and one stale event. Appointments: 12,000 COMPLETED, 1,800 CANCELLED, 1,200 NO_SHOW, 1,000 SCHEDULED. All visits are completed. Bill status ISSUED. Payments SUCCESS (9,000), FAILED (300), PENDING (200). Only SUCCESS contributes to settled payment totals. 8,500 bills paid exactly, 300 partially paid, 200 overpaid, 1,000 with no successful payment (500 no payment row; 500 failed/pending). Baseline gross 76,922,959.00; discount 5,799,427.00; net 71,123,532.00. CDC B000001 correction reduces net by 150.00 to 71,123,382.00 if applied once; payment remains unchanged (overpayment +150). It is deliberately duplicated. No currency specified in the challenge; amounts are synthetic monetary units.

CDC delivery: P00001 UPDATE sequence 1001, duplicate, stale 1000, newer 1002; P05001 INSERT/UPDATE/DELETE sequences 1003–1005; P05002 INSERT 1006; C001 UPDATE 1007; B000001 UPDATE 1008 and duplicate. Per-key sequences must not be overwritten by stale updates, duplicates must not create history or duplicate revenue, and a deleted record may be represented by closed SCD history/tombstone. P00001 ends in Pune, P05001 not current, P05002 current. For an ingestion demonstration, CDC uses its event stream, while updated_at on patient, appointment and bill can support extraction windows. A later incremental snapshot should be supplied separately; never edit the original datasets to fake a failure.

Full_name and date_of_birth remain in restricted raw synthetic patient records only; exclude both from normal analytics-facing outputs. No real healthcare data or credentials are included. Azure resources are not deployed by this dataset bundle.
