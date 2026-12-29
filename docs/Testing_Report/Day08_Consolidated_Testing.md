# CareBridge | Consolidated testing report
**29 December 2026 · Run 20261229_145744_cce59d · Gold ce3d782ff6b2**

All ten orchestration stages completed in 121.1 seconds. The 165 checks below count assertions across separate component demonstrations and batch validations. They include related checks repeated at different layers. The ten stage statuses and teammate regression suites are reported separately.

## Check inventory

Numbers refer to the filename prefixes in [Ushodaya’s evidence folder](../../Evidence/Ushodaya/).

| Evidence | Scope | Passed |
|---|---|---:|
| 01 | Spark and Delta read, write and history | 5 |
| 03 | Schema registry and column changes | 5 |
| 04 | Cleaning, invalid dates and deduplication | 9 |
| 05 | Quarantine and replay | 14 |
| 06 | Incremental merge and stale updates | 12 |
| 07 | CDC insert, update, delete and replay | 15 |
| 08 | Historical versions and boundary lookup | 16 |
| 09 | Financial correction and time travel | 15 |
| 16 | Actual batch CDC and reconciliation | 20 |
| 18 | Controlled schema evolution | 12 |
| 19 | Join plans and equivalence | 12 |
| 20 | Delta Change Data Feed | 12 |
| 22 | Gold reconciliation | 18 |
| **Total** | | **165** |

## Failure and recovery evidence

| Incident | Expected behaviour and observed evidence |
|---|---|
| Watermark inconsistency | Jyothsna reports a failed write and damaged watermark projection in an isolated drill. Recovery processed four changed or new rows, including two tied or late rows. Replay added zero. See [drill instructions](../Jyothsna_Missions_ABG_README.md). |
| Duplicate CDC delivery | Replays of P00001 sequence 1001 and B000001 sequence 1008 were removed. Eleven deliveries yielded nine unique events. The separate history replay test preserved all five fixture versions. |
| Out-of-order update | P00001 sequence 1000 arrived after 1001. Chennai remained in history and Pune remained current at 1002. |
| Schema drift | The isolated clinic test blocked an unapproved column, then accepted clinic_type as a string. Two existing rows retained null values. A missing column and incompatible type were blocked. |
| Partial execution | The first run was interrupted at stage 7. A full restart completed all ten stages. This demonstrates restart from stage 1. Resume from a stage 7 checkpoint was not demonstrated. |
| Financial mismatch | A repeated correction reduced B000001 once by ₹150. The resulting balance was −₹150. |

## Independent reconciliation

The eight post-CDC exports passed independent Silver validation. Gold reconciled 8,499 fully paid, 300 partially paid, 1,000 unpaid and 201 overpaid bills. Corrected revenue of ₹7,11,23,382.00 less ₹6,30,29,526.73 in successful payments equals ₹80,93,855.27.

[Silver checks](../../outputs/integrated_quality_01.json) · [Gold checks](../../outputs/gold_validation.json) · [Pipeline report](../../outputs/pipeline_runs/20261229_145744_cce59d/pipeline_report.json) · [SQL evidence](post_cdc_mysql_comparisons.json)

## Performance and limits

Across six alternating local runs after warm-up, cached joins of 16,000 appointments and 20 clinics returned identical records. The median fell from 68.1 ms for sort merge to 54.1 ms for broadcast, a 20.56% reduction. This measures the join and aggregation on local[2]. It does not estimate Azure runtime.

[Benchmark evidence](../../outputs/performance_report.json)

The recorded Gold run passed its gate. A separate deliberately blocked integrated Gold run and a downstream MySQL refresh against this exact Gold run are unverified. The Spark Bronze reader consumes the Landing snapshot independently of the ingestion ledger.
