# Day 08 – Individual Contribution Report

## Student Information

| Field | Details |
|---|---|
| Name | Ushodaya Namala |
| Role | Team Leader and Lakehouse Data Engineer |
| Project | CareBridge Healthcare Azure Lakehouse |
| Assigned Missions | Mission C and Mission D |
| Date | 29 December 2026 |
| GitHub Branch | ushodaya-lakehouse-cdc |

## 1. Responsibilities

I was responsible for implementing the lakehouse processing
layer, incremental data integration, historical analytics,
financial reconciliation, team coordination and final
pipeline automation.

## 2. Technologies Used

- Python 3.11.18
- Apache Spark 4.0.1
- Delta Lake 4.0.0
- OpenJDK 21
- Pandas
- PyArrow
- Pytest
- Git and GitHub
- macOS Terminal

## 3. Mission C – Lakehouse Processing

I configured PySpark and Delta Lake and implemented
schema management, column standardisation, timestamp
conversion and financial data type handling.

I implemented deterministic deduplication using Spark
window functions and business keys.

I developed quarantine processing to retain invalid
records with rejection reasons, batch identifiers,
source information and processing timestamps.

I implemented Bronze and Silver Delta tables and
validated relationships between patients, clinics,
appointments, visits, billing and payments.

### Processing Results

| Metric | Result |
|---|---:|
| Source datasets | 7 |
| Bronze records | 52,531 |
| Silver baseline records | 52,520 |
| Baseline rejected records | 0 |
| Baseline duplicate keys | 0 |
| Reconciliation difference | 0 |

The remaining 11 Bronze records were CDC events
processed separately.

## 4. Mission D – Incremental Processing

I implemented Delta MERGE operations supporting
inserts and updates with source sequence protection.

I implemented Change Data Capture supporting INSERT,
UPDATE and DELETE operations, duplicate event detection,
soft deletion and out-of-order event handling.

I implemented Slowly Changing Dimension Type 2
using effective dates and current flags.

### CDC Results

| Metric | Result |
|---|---:|
| Incoming events | 11 |
| Unique events | 9 |
| Duplicate deliveries | 2 |
| Active patients | 5,001 |
| Soft-deleted patients | 1 |
| Patient historical versions | 5,006 |

## 5. Financial Reconciliation

I implemented late billing correction processing and
verified that repeated corrections do not double-count
revenue.

Bill B000001 was corrected from INR 2,849.40 to
INR 2,699.40, identifying an excess payment of INR 150.

| Metric | Amount INR |
|---|---:|
| Original revenue | 71,123,532.00 |
| Corrected revenue | 71,123,382.00 |
| Successful collections | 63,029,526.73 |
| Net balance | 8,093,855.27 |

## 6. Advanced Features

- Delta Lake time travel
- Delta Change Data Feed demonstration
- Controlled schema evolution
- Broadcast join optimisation
- Execution plan analysis
- Duplicate replay testing
- Historical dimension lookup

I compared Sort Merge Join and Broadcast Hash Join
using 16,000 appointments and 20 clinics.

Across six benchmark executions, the median runtime
decreased from 0.0681 seconds to 0.0541 seconds,
achieving a measured reduction of 20.56 percent on
the local execution environment.

## 7. Gold Analytics

I implemented seven quality-gated Gold analytics tables.

1. Daily appointments
2. Appointment performance
3. Monthly revenue
4. Billing and payment reconciliation
5. Patient visit frequency
6. Clinic operational scorecard
7. Historical patient dimension

I integrated the independent post-CDC quality validation
framework before Gold publication.

## 8. Team Leadership and Integration

I created the GitHub repository and common folder
structure, allocated responsibilities, coordinated
dataset handoffs and integrated team contributions.

I resolved the Git ignore configuration conflict
and combined ingestion, transformation, validation
and analytics modules.

I provided privacy-filtered Silver exports and
validated Gold outputs for downstream analytics.

## 9. Pipeline Automation

I developed main.py to coordinate ten processing
stages with execution logs, runtime measurements,
failure handling and JSON reporting.

| Metric | Result |
|---|---:|
| Planned stages | 10 |
| Successful stages | 10 |
| Failed stages | 0 |
| Execution duration | 121.1 seconds |
| Gold tables | 7 |

Pipeline Run ID: 20261229_145744_cce59d

Gold Run ID: ce3d782ff6b2

## 10. Challenges and Solutions

| Challenge | Solution |
|---|---|
| Java runtime unavailable | Configured OpenJDK and JAVA_HOME |
| Missing Python modules | Created and verified required modules |
| Duplicate CDC events | Deduplicated using event business keys and sequence |
| Out-of-order updates | Applied source sequence ordering |
| Late billing correction | Applied corrected values and reconciled payments |
| Git merge conflict | Resolved overlapping ignore rules |
| Main program syntax error | Recovered and compiled the Python program |
| Interrupted pipeline | Restarted the complete workflow successfully |

## 11. Testing

My implementation completed 165 component and
integration validation checks, followed by successful
execution of all ten automated pipeline stages.

## 12. Execution Scope

The solution uses a local equivalent of the proposed
Azure architecture. PySpark processing uses the verified
Landing snapshot. The ingestion ledger and Delta
processing are coordinated as separate stages.
MySQL serving is executed separately.

## 13. Evidence

- Evidence/Ushodaya/
- Screenshots/Ushodaya/
- outputs/actual_cdc_validation.json
- outputs/performance_report.json
- outputs/gold_validation.json
- outputs/latest_pipeline_report.json

## 14. Conclusion

I successfully implemented and integrated the core
CareBridge lakehouse processing workflow, including
incremental changes, historical tracking, data quality,
financial reconciliation and automated Gold publication.
