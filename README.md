# CareBridge Healthcare Azure Lakehouse

## Day 08 – Cloud Data Engineering Hackathon

Enterprise Lakehouse, Incremental Integration and Historical Analytics

## Project Overview

CareBridge is a synthetic healthcare data engineering project
that integrates patient, clinic, appointment, visit, billing
and payment information into a quality-controlled lakehouse.

The platform supports incremental changes, historical
dimension tracking, data quality validation, financial
reconciliation and business analytics.

## Team Members

| Member | Role | Missions |
|---|---|---|
| Ushodaya Namala | Team Leader and Lakehouse Engineer | C and D |
| Jyothsna Sree | Ingestion and Governance Engineer | A, B and G |
| Shreya | Data Quality and SQL Analytics Engineer | E and F |

## Architecture

![CareBridge Architecture](docs/Jyothsna_CareBridge_Architecture.png)

## Technology Stack

| Azure Design | Local Implementation |
|---|---|
| ADLS Gen2 | Hierarchical filesystem |
| Azure Data Factory | Metadata-driven Python ingestion |
| Azure Databricks | Local PySpark |
| Delta Lake | Delta Spark |
| Azure SQL Database | MySQL |
| Azure Monitor | Python logs and JSON reports |
| Entra ID and RBAC | Simulated role-based controls |

The implementation uses synthetic healthcare data and
reproducible local equivalents of the proposed Azure services.

## Source Datasets

| Dataset | Records |
|---|---:|
| Patients | 5,000 |
| Appointments | 16,000 |
| Visits | 12,000 |
| Billing | 10,000 |
| Payments | 9,500 |
| Clinics | 20 |
| CDC events | 11 |
| Total | 52,531 |

## Lakehouse Layers

### Bronze

- Original source records
- Ingestion metadata
- Source checksums
- Batch identifiers
- Replay protection

### Silver

- Schema validation
- Data standardisation
- Deterministic deduplication
- Referential integrity
- Quarantine processing
- CDC integration
- SCD Type 2 history

### Gold

- Daily appointments
- Appointment performance
- Monthly revenue
- Billing reconciliation
- Patient visit frequency
- Clinic operational scorecard
- Patient history

## Key Features

- Metadata-driven ingestion
- Full and incremental loading
- Watermark management
- Delta MERGE
- Change Data Capture
- Slowly Changing Dimension Type 2
- Controlled schema evolution
- Delta time travel
- Change Data Feed
- Broadcast join optimisation
- Quality-gated Gold publication
- Privacy-filtered analytics exports
- Automated execution reporting

## Installation

### Prerequisites

- Python 3.11
- Java 21
- Git
- MySQL 8 for separate SQL serving

### Clone Repository

```bash
git clone https://github.com/ushodayareddy/CareBridge_Azure_Lakehouse.git
cd CareBridge_Azure_Lakehouse
```

### Create Virtual Environment

```bash
python3.11 -m venv .venv
source .venv/bin/activate
```

### Install Dependencies

```bash
python -m pip install -r requirements.txt
python -m pip check
```

Ensure JAVA_HOME points to the installed Java runtime.
The initial Spark execution may require internet access
to retrieve Delta Lake JVM dependencies.

## Run the Integrated Pipeline

```bash
python -u main.py
```

## Automated Pipeline Stages

1. Source dataset verification
2. Metadata-driven full ingestion
3. Ingestion integrity verification
4. Incremental ingestion
5. Bronze Delta processing
6. Silver transformation
7. CDC and SCD Type 2 integration
8. Post-CDC Silver export
9. Independent quality validation
10. Gold analytics publication

## Verified Execution Results

| Metric | Result |
|---|---:|
| Bronze records | 52,531 |
| Silver baseline records | 52,520 |
| Active patients | 5,001 |
| Historical patient versions | 5,006 |
| Unique CDC events | 9 |
| Duplicate CDC deliveries | 2 |
| Gold tables | 7 |
| Successful pipeline stages | 10/10 |
| Pipeline duration | 121.1 seconds |
| Local Spark benchmark runtime reduction | 20.56% |

## Financial Results

| Metric | Amount INR |
|---|---:|
| Original revenue | 71,123,532.00 |
| Corrected revenue | 71,123,382.00 |
| Successful collections | 63,029,526.73 |
| Net balance | 8,093,855.27 |

## Payment Classification

| Category | Bills |
|---|---:|
| Fully paid | 8,499 |
| Partially paid | 300 |
| Unpaid | 1,000 |
| Overpaid | 201 |

## Testing and Recovery

The project includes validation of duplicate deliveries,
out-of-order changes, watermark recovery, schema drift,
interrupted execution and billing corrections.

Ushodaya's component and integration demonstrations
recorded 165 successful checks.

## Interactive Analytics Dashboard

The [CareBridge Gold Streamlit dashboard](dashboard/STREAMLIT_GOLD.md) provides four interactive reporting pages using the verified Gold snapshot. Setup and test instructions are in the linked guide.

### Dashboard Pages

- Clinic Performance
- Revenue and Payments
- Data Quality and Reconciliation
- Clinic Operational Scorecard

### Launch Dashboard

    python -m pip install -r dashboard/requirements-streamlit.txt
    python -m streamlit run dashboard/streamlit_app.py

### Dashboard Validation

| Validation | Result |
|---|---|
| Dashboard pages | 4 |
| Automated dashboard tests | 6/6 PASS |
| Gold validation checks | 18/18 PASS |
| Gold run ID | ce3d782ff6b2 |

## Project Resources

- [Architecture Diagram](docs/Jyothsna_CareBridge_Architecture.png)
- [Ingestion and Governance](docs/Jyothsna_Missions_ABG_README.md)
- [Project Report](docs/Project_Report/)
- [Testing Reports](docs/Testing_Report/)
- [Individual Contributions](Individual_Contributions/)
- [Execution Evidence](Evidence/)
- [Screenshots](Screenshots/)
- [Demonstration](Demo/)
- [Source Datasets](data/landing/)
- [Post-CDC Silver Outputs](outputs/post_cdc_silver/)
- [Gold Outputs](outputs/gold_csv/ce3d782ff6b2/)
- [Gold Validation](outputs/gold_validation.json)
- [Pipeline Execution Report](outputs/latest_pipeline_report.json)

## Implementation Scope

The project was executed locally using synthetic datasets.

The ingestion module maintains an independent transactional
ledger. The current Spark Bronze stage reads the verified
Landing snapshot directly. Full consumption of incremental
ledger extracts remains an integration enhancement.

MySQL serving is a separate workflow documented under
sql/mission_f/.

The benchmark results reflect the local training environment.

## Security and Privacy

- Synthetic data only
- Sensitive patient attributes excluded from reporting exports
- Simulated access restrictions
- No database passwords or account keys committed
- Separate ingestion, transformation and analytics roles
- Audit and recovery evidence

This educational implementation is not a production
healthcare compliance certification.

## Team

CareBridge Data Engineering Team

Day 08 – Azure Data Engineering Hackathon
