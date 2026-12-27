# MeterGuard - Streaming API Usage Metering & Billing Integrity Platform

MeterGuard is a data engineering project that simulates an end-to-end API usage metering, data processing, customer billing, and billing reconciliation platform inspired by AWS cloud architecture.

It demonstrates how raw API usage events can be ingested, validated, processed through Bronze, Silver, and Gold layers, transformed into analytics-ready datasets, and used to generate customer invoices with automated integrity checks.

**Current implementation:** Local development environment using Python, PySpark, DuckDB, SQLite, FastAPI, and Streamlit. AWS services are represented through local implementations and are not deployed to AWS.

---

## 1. Business Problem

API-based businesses need reliable systems to measure customer usage and generate accurate invoices.

Common challenges include:

- Processing large volumes of API usage events.
- Handling duplicate and invalid events.
- Maintaining clean and trustworthy data.
- Calculating customer usage and subscription charges.
- Detecting missing or incorrect invoices.
- Reconciling billing records against source usage data.
- Providing business teams with usage and revenue analytics.

MeterGuard addresses these challenges through a modular data engineering pipeline and automated billing workflow.

## 2. Key Features

- Synthetic API usage data generation.
- Batch-based streaming ingestion simulation.
- Event validation and duplicate detection.
- Bronze, Silver, and Gold data processing.
- PySpark-based transformations.
- Parquet-based analytical datasets.
- DuckDB analytical warehouse.
- Customer usage metering.
- Automated invoice generation.
- SQLite-based invoice persistence.
- Idempotent billing execution.
- Billing integrity reconciliation.
- Local Step Functions-style workflow orchestration.
- Local SQS-style message queue.
- Local SNS-style notification service.
- EventBridge-inspired local scheduler.
- FastAPI REST API.
- Streamlit analytics dashboard.
- Automated unit tests and Ruff code-quality checks.

## 3. Architecture

```mermaid
flowchart TD
    A["Synthetic API Usage Data"] --> B["Streaming Ingestion"]
    B --> C["Event Validation"]
    C --> D["Bronze Layer"]
    C --> Q["Quarantine: Invalid and Duplicate Events"]
    D --> E["Silver Processing - PySpark"]
    E --> F["Silver Parquet Data"]
    F --> G["Gold Processing - PySpark"]
    G --> H["Gold Analytics and Billing Datasets"]
    H --> I["DuckDB Analytical Warehouse"]
    I --> J["Customer Usage Metering"]
    I --> K["Invoice Generation"]
    K --> L["SQLite Invoice Database"]
    L --> M["Billing Reconciliation"]
    M --> N["Billing Workflow"]
    N --> O["Local Queue and Notifications"]
    N --> P["Local Scheduler"]
    I --> R["Streamlit Dashboard"]
    I --> S["FastAPI REST API"]
```

### AWS-inspired service mapping

| AWS concept | MeterGuard local implementation |
|---|---|
| Kinesis Data Streams | Python-based streaming ingestion |
| Kinesis Data Firehose | Local JSONL batch delivery |
| Amazon S3 | Local filesystem data lake |
| AWS Glue / Glue Streaming | PySpark processing |
| Amazon Redshift | DuckDB analytical warehouse |
| Amazon DynamoDB | SQLite-backed persistence |
| AWS Lambda | Python Lambda-style handlers |
| AWS Step Functions | Python billing workflow |
| Amazon SQS | SQLite-backed message queue |
| Amazon SNS | SQLite-backed notification service |
| Amazon EventBridge | Local interval-based scheduler |
| Amazon CloudWatch | Python logging and audit reports |
| AWS IAM | Configuration and example permission concepts |

These are architectural equivalents for local development, not actual AWS service integrations.

## 4. Technology Stack

| Category | Technologies |
|---|---|
| Programming | Python 3.11 |
| Data processing | PySpark 3.5.7 |
| Data analysis | Pandas, NumPy |
| Storage format | Parquet, JSONL |
| Data warehouse | DuckDB 1.1.3 |
| Database | SQLite |
| API development | FastAPI, Uvicorn |
| Dashboard | Streamlit, Plotly |
| Cloud SDK | Boto3 |
| Configuration | Python dotenv |
| Testing | Pytest, HTTPX |
| Code quality | Ruff |

## 5. Data Pipeline

### Synthetic data generation

The project generates synthetic datasets containing:

| Dataset | Records |
|---|---:|
| Customers | 1,000 |
| Subscription plans | 20 |
| API endpoints | 50 |
| Valid usage events | 100,000 |
| Duplicate event records | 1,000 |
| Invalid event records | 500 |
| Total event records | 101,500 |

### Bronze layer

- Receives validated usage events.
- Processes records in batches of 1,000.
- Identifies duplicate event IDs.
- Separates invalid and duplicate records.
- Maintains ingestion audit information.

### Silver layer

- Processes Bronze records using PySpark.
- Standardizes and validates data.
- Checks customer and endpoint references.
- Removes duplicate records.
- Writes clean data in Parquet format.
- Separates invalid records into quarantine.

### Gold layer

Creates six analytics-ready datasets:

| Dataset | Records |
|---|---:|
| Customer usage summary | 915 |
| Daily usage metrics | 31 |
| Endpoint performance | 50 |
| Customer billing | 915 |
| Plan revenue summary | 20 |
| Billing reconciliation | 1 |

## 6. Billing and Integrity

MeterGuard generates customer invoices using analytical billing data stored in DuckDB.

### Billing features

- Generates invoices for active billing records.
- Stores invoices in SQLite.
- Prevents duplicate invoices using a unique customer and billing-period constraint.
- Supports repeatable billing execution.
- Tracks invoice generation results.

### Billing reconciliation

The reconciliation engine compares source billing data against generated invoices.

It checks:

- Missing invoices.
- Duplicate invoices.
- Invoice amount mismatches.
- Usage mismatches.
- Unexpected invoices.
- Source revenue versus invoice revenue.

**Latest verified reconciliation result: PASS**

| Metric | Result |
|---|---:|
| Source customers | 915 |
| Generated invoices | 915 |
| Missing invoices | 0 |
| Duplicate invoices | 0 |
| Amount mismatches | 0 |
| Usage mismatches | 0 |
| Revenue difference | Rs. 0 |

### Billing policy

The current synthetic billing model:

- Counts API calls for billing.
- Tracks weighted usage units separately for operational analytics.
- Applies one monthly subscription fee per active customer.
- Calculates overage using excess calls above the included plan allowance.
- Rounds overage up to the next 1,000 excess calls.
- Does not prorate subscription fees for the simulated event window.

The generated usage remains below the minimum included allowance, so zero overage revenue is expected in the current dataset.

## 7. Sample Project Results

Latest verified local execution:

| KPI | Result |
|---|---:|
| Customers with usage | 915 |
| API calls processed | 100,000 |
| Weighted usage units | 219,593 |
| API endpoints | 50 |
| Subscription plans | 20 |
| Total invoice revenue | Rs. 996,004 |
| Overage revenue | Rs. 0 |
| Billing reconciliation | PASS |

The synthetic event window covers November 20 to December 20, 2026. These figures represent generated demonstration data, not real customer transactions.

## 8. Dashboard

The Streamlit dashboard provides:

- Total customers.
- API calls and weighted usage units.
- Total invoice revenue.
- Overage revenue.
- Daily API usage trends.
- Endpoint performance and error rates.
- Subscription plan revenue.
- Customer billing information.
- Customer search and filtering.
- Billing reconciliation status.

Start the dashboard:

```powershell
streamlit run src/dashboard/app.py
```

Open:

http://localhost:8501

## 9. REST API

MeterGuard exposes analytical data through FastAPI.

Available endpoints:

| Endpoint | Description |
|---|---|
| `/` | API information |
| `/health` | Application and database health |
| `/api/metrics` | Overall project metrics |
| `/api/customers` | Customer analytics |
| `/api/billing` | Billing records |
| `/api/endpoints` | Endpoint performance |
| `/api/reconciliation` | Billing integrity results |
| `/api/daily-usage` | Daily usage metrics |
| `/api/plans` | Subscription plan analytics |

Start the API:

```powershell
uvicorn src.api.main:app --host 0.0.0.0 --port 8000
```

API documentation:

http://localhost:8000/docs

Health check:

http://localhost:8000/health

## 10. Project Structure

```text
MeterGuard/
|-- config/
|   |-- settings.py
|-- data/
|   |-- raw/
|   |-- bronze/
|   |-- silver/
|   |-- gold/
|   |-- quarantine/
|   |-- audit/
|   |-- billing/
|   |-- messaging/
|   |-- scheduler/
|   |-- warehouse/
|-- scripts/
|   |-- generate_synthetic_data.py
|   |-- run_streaming_ingestion.py
|   |-- build_warehouse.py
|   |-- run_billing.py
|   |-- run_scheduler.py
|   |-- verify_environment.py
|-- src/
|   |-- api/
|   |-- billing/
|   |-- common/
|   |-- dashboard/
|   |-- integrity/
|   |-- lambda_handlers/
|   |-- messaging/
|   |-- metering/
|   |-- monitoring/
|   |-- orchestration/
|   |-- processing/
|   |-- scheduling/
|   |-- storage/
|   |-- streaming/
|   |-- warehouse/
|-- tests/
|   |-- unit/
|   |-- integration/
|   |-- end_to_end/
|-- .env.example
|-- .gitignore
|-- requirements.txt
|-- README.md
```

The monitoring and storage directories are reserved for future extensions. Dedicated integration and end-to-end test suites are also planned.

## 11. Installation and Setup

### Prerequisites

- Python 3.11
- pip
- Git
- Windows PowerShell or Linux/WSL

### Clone the repository

```bash
git clone https://github.com/YOUR_USERNAME/MeterGuard.git
cd MeterGuard
```

Replace `YOUR_USERNAME` with your GitHub username.

### Create a virtual environment

Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

Linux / WSL:

```bash
python3 -m venv .venv
source .venv/bin/activate
```

### Install dependencies

```bash
python -m pip install --upgrade pip
pip install -r requirements.txt
```

### Configure environment variables

```powershell
Copy-Item .env.example .env
```

Update `.env` if you want to change local configuration.

The application uses `.env` and `.env.example` for configurable paths, application settings, streaming batch size, billing currency, and logging level.

### Verify the environment

```powershell
python scripts/verify_environment.py
```

## 12. Running the Pipeline

Run the following commands from the project root.

### Step 1: Generate synthetic data

```powershell
python scripts/generate_synthetic_data.py
```

### Step 2: Run streaming ingestion

```powershell
python scripts/run_streaming_ingestion.py
```

### Step 3: Process Silver data

```powershell
python -m src.processing.silver_processor
```

### Step 4: Build Gold datasets

```powershell
python -m src.processing.gold_processor
```

### Step 5: Build the DuckDB warehouse

```powershell
python scripts/build_warehouse.py
```

### Step 6: Generate invoices

```powershell
python scripts/run_billing.py
```

### Step 7: Run billing reconciliation

```powershell
python -m src.integrity.billing_reconciler
```

### Step 8: Run the orchestrated billing workflow

```powershell
python -m src.orchestration.billing_workflow
```

### Step 9: Run the local scheduler

```powershell
python scripts/run_scheduler.py
```

### Step 10: Start the dashboard or API

```powershell
streamlit run src/dashboard/app.py
```

Or:

```powershell
uvicorn src.api.main:app --host 0.0.0.0 --port 8000
```

The dashboard and API can be started in separate terminals.

## 13. Testing and Code Quality

Run the complete test suite:

```powershell
python -m pytest tests -v
```

Run code quality checks:

```powershell
ruff check config src scripts tests
```

Compile Python modules:

```powershell
python -m compileall -q config src scripts
```

Latest verified development status:

- 31 unit tests passed.
- Ruff checks passed.
- Billing idempotency verified.
- Billing reconciliation passed.
- Scheduler execution and failure handling tested.
- Queue and notification integration tested.

These results describe the latest completed validation; rerun the commands after making changes.

## 14. Limitations and Future Enhancements

Potential next development steps:

- Deploy ingestion using Amazon Kinesis.
- Implement real S3-based data lake storage.
- Integrate AWS Glue and Amazon Redshift.
- Implement actual Lambda functions and Step Functions.
- Replace local queue and notification simulations with SQS and SNS.
- Add real EventBridge scheduling.
- Add CloudWatch monitoring and alerting.
- Implement production IAM policies and secrets management.
- Expand integration and end-to-end test coverage.
- Add deployment automation and CI/CD.

## 15. Important Implementation Note

MeterGuard is currently a local, AWS-inspired implementation designed to demonstrate data engineering concepts without requiring an AWS account or paid cloud resources.

The local queue, notification service, scheduler, event ingestion, and workflow orchestration simulate selected cloud-service behaviors. They should not be interpreted as production AWS integrations.



## Project Screenshots

### 1. Dashboard Overview
![Dashboard Overview](screenshots/01-dashboard-overview.png)

### 2. Usage Analytics
![Usage Analytics](screenshots/02-usage-analytics.png)

### 3. Plan Revenue Analytics
![Plan Revenue Analytics](screenshots/03-plan-revenue-analytics.png)

### 4. Customer Billing
![Customer Billing](screenshots/04-customer-billing.png)

### 5. Billing Reconciliation
![Billing Reconciliation](screenshots/05-billing-reconciliation.png)

### 6. REST API Documentation
![REST API Documentation](screenshots/06-api-documentation.png)


---

## Author

**Sushanth Gundati**

GitHub: https://github.com/sushanthg2205

LinkedIn: https://www.linkedin.com/in/sushanth-reddy114703276/

**Project:** MeterGuard - Streaming API Usage Metering and Billing Integrity Platform
