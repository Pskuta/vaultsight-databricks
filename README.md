# VaultSight

> Near-real-time fraud detection on Databricks, built on a Bronze → Silver → Gold medallion architecture.

![Databricks](https://img.shields.io/badge/Databricks-FF3621?logo=databricks&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta_Lake-00ADD8)
![Apache Spark](https://img.shields.io/badge/Apache_Spark-E25A1C?logo=apachespark&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![SQL](https://img.shields.io/badge/SQL-4479A1)

## Overview

VaultSight monitors card transactions as they arrive and flags suspicious activity within minutes. It combines three inputs: a streaming transaction feed (Confluent Kafka), a streaming fraud watchlist (JSON files) and batch customer master data (PostgreSQL hosted on Neon). From these it raises two types of alerts: matches against a fraud watchlist, and transactions above a customer-specific limit. Alerts are sent by email and shown in a dashboard.

## Architecture

![VaultSight architecture](docs/architecture.png)

Data flow:

1. **Sources**: transactions from Confluent Kafka, the fraud watchlist as JSON files in a Unity Catalog volume, customers from PostgreSQL hosted on [Neon](https://neon.com/).
2. **Ingestion**: Kafka is read with Spark Structured Streaming, JSON files with Auto Loader (`cloudFiles`), PostgreSQL with Lakeflow Connect.
3. **Processing**: Lakeflow Spark Declarative Pipelines (`pyspark.pipelines`) move data from Bronze to Silver to Gold. All tables are Delta tables.
4. **Consumption**: Gold alert tables feed the email notifiers, and Gold aggregates feed the dashboard.
5. **Orchestration and governance**: Lakeflow Jobs and Unity Catalog.

## Tech Stack

| Component | Technology | Role |
|---|---|---|
| Streaming source | [Confluent Kafka](https://www.confluent.io/) (SASL_SSL, API key) | Transaction events |
| File source | JSON files in a UC volume + Auto Loader | Fraud watchlist |
| Batch source | PostgreSQL on [Neon](https://neon.com/) + Lakeflow Connect | Customer master data |
| Processing | Lakeflow Spark Declarative Pipelines (PySpark) | Bronze/Silver/Gold tables, data-quality expectations |
| Storage | Delta Lake | Table format for all layers |
| Orchestration | Lakeflow Jobs | Scheduling |
| Governance | Unity Catalog | Catalog `vaultsight`, schemas, secret scope |
| Alerting | Python `smtplib` (Gmail SMTP) | Customer email notifications |
| Reporting | Databricks dashboard | Financial and fraud monitoring |
| Test data | Python, `confluent-kafka`, `faker`, `pandas`, `numpy` | Listed in `requirements.txt` and `.env.example` |

## Data Layers

All tables live in the Unity Catalog catalog `vaultsight`.

| Layer | Table | Description |
|---|---|---|
| Bronze | `vaultsight.bronze.transactions` | Raw Kafka records (key, value, topic, partition, offset, timestamp) plus ingestion timestamp |
| Bronze | `vaultsight.bronze.fraud_watchlist` | Raw watchlist JSON via Auto Loader, with `_rescued_data` and source file path |
| Bronze | `vaultsight.bronze.customers` | Customer data from PostgreSQL via Lakeflow Connect (read by Silver) |
| Silver | `vaultsight.silver.transactions` | JSON parsed into a typed schema. Rows with null `transaction_id`, `customer_id`, `merchant_id` or `card_number` are dropped. `amount > 0` is tracked as an expectation. |
| Silver | `vaultsight.silver.fraud_watchlist` | Upper-cased IDs, risk level and action; `effective_from` parsed to a timestamp |
| Silver | `vaultsight.silver.customers` | Selected customer attributes (limit, card, email, risk score). Rows with null `customer_id` are dropped. |
| Gold | `vaultsight.gold.fraud_card_alert` | Transactions matching the fraud watchlist |
| Gold | `vaultsight.gold.high_value_transactions_alert` | Transactions above the customer's `transaction_limit` |
| Gold | `vaultsight.gold.transaction_count_by_minute` | Transactions per 1-minute tumbling window |
| Gold | `vaultsight.gold.transaction_count_by_minute_sliding_window` | Transactions per 5-minute window, sliding every 1 minute |

## Pipelines & Scheduling

| Name | Type | Frequency | Description |
|---|---|---|---|
| Streaming pipelines (`databricks/vaultsight_streaming`) | Streaming | Continuous | Kafka and watchlist ingestion, Silver cleaning, Gold alerts and aggregates, email sinks |
| `vaultsight_customer_ingestion_source_to_silver` | Batch | Every 1 day | PostgreSQL customers to `silver.customers` (`databricks/vaultsight_customers_silver_ingestion`) |
| Dashboard refresh | Scheduled | Every 1 minute | Refreshes the monitoring dashboard |

The streaming pipeline graph in Databricks:

![Streaming pipeline graph](docs/pipeline_graph.png)

The graph shows two ingestion paths (`transactions`, `fraud_watchlist`), each with a Bronze and a Silver streaming table (5 expectations on Silver `transactions`). Silver feeds `fraud_card_alert`, `transaction_count_by_minute` (plus its sliding-window variant), and `high_value_transactions_alert`. The two alert tables write to ForEachBatch email sinks.

## Fraud Detection

Two rules are implemented, both in the Gold layer.

**1. Fraud watchlist match** (`fraud_card_alert`)
- Stream-stream inner join of `silver.transactions` and `silver.fraud_watchlist` on `card_number = entity_id`. Both sides use a 5-minute watermark (on `transaction_timestamp` and `effective_from`).
- Stream-static left join with `silver.customers` on `customer_id` to add name and email.
- Every match produces an alert with `alert_type = FRAUD_WATCHLIST_MATCH`. It carries the watchlist `risk_level`, `action`, `reason_code` and reporting source.

**2. High-value transaction** (`high_value_transactions_alert`)
- Stream-static left join of `silver.transactions` with `silver.customers`.
- An alert is raised when `amount > transaction_limit`.

The Gold aggregates (`transaction_count_by_minute*`) provide throughput metrics for the dashboard.

## Governance & Security

- Unity Catalog catalog `vaultsight` with schemas `source` (volume `fraud_watchlist/source_data`), `bronze`, `silver` and `gold`.
- Credentials are read from the Databricks secret scope `vaultsight-scope`. It holds `kafka_connection_details` (JSON with `bootstrap_servers`, `api_key`, `api_secret`, `topic`) and `gmail_api_key`. `databricks/01_Setup_Secret_Scope.ipynb` sets up the scope.
- Alert emails mask card numbers to the last four digits.
- `.env` is for local tooling only. Use `.env.example` as a template.

## Repository Structure

```text
.
├── .env.example                      # Placeholder config for the local data generator
├── requirements.txt                  # Python dependencies for local tooling
├── docs/
│   ├── architecture.png              # Architecture diagram
│   ├── pipeline_graph.png            # Streaming pipeline graph (Databricks UI)
│   └── fraud_alert_email*.png, high_value_transaction_alert_email.png  # Sample alert emails
├── dashboard/                        # PDF exports of the Financial & Fraud dashboard
├── sql/
│   ├── customers_historic.sql        # PostgreSQL historical customer load
│   └── customers_incremental.sql     # PostgreSQL inserts/updates for incremental testing
└── databricks/
    ├── 01_Setup_Secret_Scope.ipynb   # Creates the secret scope
    ├── fraud_watchlist_file_generator/
    │   ├── fraud_watchlist_generator.ipynb  # Generates watchlist data
    │   └── fraud_watchlist.csv
    ├── vaultsight_customers_silver_ingestion/
    │   └── silver/customers_silver.py       # Customers Silver table
    └── vaultsight_streaming/
        ├── bronze/   # transactions_bronze.py, fraud_watchlist_bronze.py
        ├── silver/   # transactions_silver.py, fraud_watchlist_silver.py
        ├── gold/     # fraud_card_alert, high_value_transactions_alert, transaction_count_by_minute (+ sliding window)
        └── alert/    # fraud_card_alert_email_notifier.py, high_value_transaction_email_notifier.py
```

## Getting Started

**Prerequisites**
- Databricks workspace with Unity Catalog, Lakeflow Spark Declarative Pipelines, Lakeflow Connect and Lakeflow Jobs
- Confluent Kafka cluster (API key/secret), a Neon PostgreSQL database, Gmail app password for alert emails

**Setup**

1. Create the catalog `vaultsight` with schemas `source`, `bronze`, `silver` and `gold`. Create the volume `vaultsight.source.fraud_watchlist` with a `source_data` folder.
2. Run `databricks/01_Setup_Secret_Scope.ipynb` to create `vaultsight-scope`, then add your secrets (placeholders only):

```json
{
  "bootstrap_servers": "<host>:9092",
  "api_key": "<KAFKA_API_KEY>",
  "api_secret": "<KAFKA_API_SECRET>",
  "topic": "<TOPIC_NAME>"
}
```

3. Create the PostgreSQL `customers` table in your Neon database and load `sql/customers_historic.sql`. Configure Lakeflow Connect with the Neon connection details to land it in `vaultsight.bronze.customers`.
4. Create a pipeline from `databricks/vaultsight_customers_silver_ingestion` and schedule it as `vaultsight_customer_ingestion_source_to_silver` in Lakeflow Jobs (daily).
5. Generate watchlist files with `databricks/fraud_watchlist_file_generator/fraud_watchlist_generator.ipynb` and place them in the volume.
6. Create a continuous pipeline from `databricks/vaultsight_streaming` and start it.
7. For local test tooling, run `cp .env.example .env` (copies the config template to a private .env file), fill in the values, then run `pip install -r requirements.txt` (installs the required Python packages).

## Monitoring & Alerts

- **Email alerts**: the notifiers in `alert/` read the Gold alert tables as streams and send one HTML email per alert through a `foreach_batch_sink`.
- **Dashboard**: *VaultSight Financial & Fraud Dashboard*, refreshed every minute. PDF exports are in `dashboard/`.

## Emails

Example notifications sent by the email sinks.

**Fraud watchlist alert** (`fraud_card_alert_email_notifier.py`)

![Fraud alert email: details](docs/fraud_alert_email.png)

![Fraud alert email: required actions and watchlist info](docs/fraud_alert_email_2.png)

**High-value transaction alert** (`high_value_transaction_email_notifier.py`)

![High-value transaction alert email](docs/high_value_transaction_alert_email.png)

## Dashboard

PDF exports of the *VaultSight Financial & Fraud Dashboard* (refreshed every 1 minute):

- [Dashboard export, 2026-12-15 11:53](dashboard/VaultSight%20Financial%20%26%20Fraud%20Dashboard%202026-12-15%2011_53.pdf)
- [Dashboard export, 2026-12-15 11:54](dashboard/VaultSight%20Financial%20%26%20Fraud%20Dashboard%202026-12-15%2011_54.pdf)
