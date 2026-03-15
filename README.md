# 🏦 Fintech AML Detection Pipeline

### Medallion Architecture · Apache Airflow · Snowflake · Docker

![Python](https://img.shields.io/badge/Python-3.8_%28Airflow%29-3776AB?style=flat-square&logo=python&logoColor=white)
![Airflow](https://img.shields.io/badge/Apache_Airflow-2.8.0-017CEE?style=flat-square&logo=apacheairflow&logoColor=white)
![Snowflake](https://img.shields.io/badge/Snowflake-Gold_Layer-29B5E8?style=flat-square&logo=snowflake&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat-square&logo=docker&logoColor=white)
![pre-commit](https://img.shields.io/badge/pre--commit-enabled-FAB040?style=flat-square&logo=pre-commit&logoColor=black)
![PEP8](https://img.shields.io/badge/code%20style-black-000000?style=flat-square)

**Student:** `Gaurav` · **Roll:** `MBUST_GAURAV_025MDS06` · **Snowflake DB:** `MBUST_GAURAV_025MDS06` · **Warehouse:** `COMPUTE_WH`

---

## 📋 Table of Contents

1. [Project Overview](#-project-overview)
2. [System Architecture](#-system-architecture)
3. [Pipeline DAGs](#-pipeline-dags)
4. [Medallion Layers](#-medallion-layers)
5. [Star Schema — ER Diagram](#-star-schema--er-diagram)
6. [Data Dictionary](#-data-dictionary)
7. [Setup Guide](#-setup-guide)
8. [Observability & Reporting](#-observability--reporting)
9. [Snowflake Data Share](#-snowflake-data-share)
10. [Troubleshooting](#-troubleshooting)

---

## 🎯 Project Overview

An end-to-end Data Engineering pipeline implementing the **Medallion Architecture** (Bronze → Silver → Gold) using **Apache Airflow** (Dockerized) for orchestration and **Snowflake** as the cloud data warehouse.

The pipeline ingests the **IBM Transactions for Anti-Money Laundering (AML)** dataset from Kaggle, cleans and models it into a Star Schema, and surfaces fraud analytics via a Snowsight Dashboard.

| Layer | Schema | Description |
|---|---|---|
| **Bronze** | `BRONZE` | Raw ingestion — all 11 CSV columns stored as VARCHAR, immutable |
| **Silver** | `SILVER` | Cleaned, typed, deduplicated staging tables with derived columns |
| **Gold** | `GOLD` | Star Schema — Fact + Dimension tables optimised for analytics |

**Dataset:** IBM AML — 11 columns · bank-to-bank financial transfers · `Is Laundering` label (0/1)

---

## 🏗️ System Architecture

> High-level flow from source data to Snowflake analytics layer.

```
┌─────────────────────────────────────────────────────────────────┐
│                     LOCAL MACHINE / DOCKER                       │
│                                                                  │
│   ┌──────────────────┐      ┌──────────────────────────────┐    │
│   │  IBM AML CSV     │─────▶│   Apache Airflow             │    │
│   │  (data/ folder)  │      │   (Docker Compose)           │    │
│   └──────────────────┘      │                              │    │
│                             │  ┌─────────┐  ┌──────────┐  │    │
│                             │  │Scheduler│  │Webserver │  │    │
│                             │  └────┬────┘  └──────────┘  │    │
│                             └───────┼──────────────────────┘    │
└─────────────────────────────────────┼───────────────────────────┘
                                      │ SnowflakeHook
                                      ▼
┌─────────────────────────────────────────────────────────────────┐
│                    SNOWFLAKE — MBUST_GAURAV_025MDS06             │
│                                                                  │
│  ┌─────────────┐    ┌─────────────┐    ┌──────────────────────┐ │
│  │   BRONZE    │───▶│   SILVER    │───▶│        GOLD          │ │
│  │             │    │             │    │                      │ │
│  │ RAW_        │    │ STG_        │    │ FACT_TRANSACTIONS    │ │
│  │ TRANSACTIONS│    │ TRANSACTIONS│    │ DIM_ACCOUNT (SCD2)   │ │
│  │             │    │ STG_ACCOUNTS│    │ DIM_BANK             │ │
│  │             │    │ STG_BANKS   │    │ DIM_PAYMENT_FORMAT   │ │
│  │             │    │             │    │ DIM_DATE (Marketplace│ │
│  └─────────────┘    └─────────────┘    └──────────┬───────────┘ │
│                                                    │             │
│                                          ┌─────────▼──────────┐ │
│                                          │ Snowsight Dashboard│ │
│                                          └────────────────────┘ │
└─────────────────────────────────────────────────────────────────┘
        │ Email Alert (on failure)       │ Snowflake Alert (on success)
        ▼                                ▼
  Gmail (SMTP)                    gaurav.manandhar@mbust.edu.np
```

| Component | Technology | Role |
|---|---|---|
| Data Source | IBM AML CSV (Kaggle) | 11-column bank transaction dataset |
| Orchestration | Apache Airflow 2.8.0 (Docker) | Schedules and runs 3 modular DAGs |
| Connection | `SnowflakeHook` | Airflow → Snowflake via `snowflake_default` |
| Bronze Layer | Snowflake VARCHAR tables | Raw immutable data — no casting |
| Silver Layer | Snowflake typed tables | Cleaned, cast, deduplicated + derived columns |
| Gold Layer | Snowflake Star Schema | Analytics-ready with SCD Type 2 |
| Failure Alert | Airflow → Gmail SMTP | Immediate email on any task failure |
| Success Report | Snowflake Alert → `SYSTEM$SEND_EMAIL` | Daily AML summary to stakeholder |
| Data Share | Snowflake Secure Share | Gold layer shared with instructor |

---

## 🔄 Pipeline DAGs

Three decoupled DAGs run daily in sequence:

```
dag_01_extract_load_bronze
        │
        │  Reads CSV → inserts 11 raw columns into BRONZE
        │  Pushes row count via XCom
        ▼
dag_02_bronze_to_silver
        │
        ├──▶ stage_transactions   (cast types, derive is_currency_changed)
        │
        └──▶ stage_accounts  ──┐  (run in parallel after transactions)
             stage_banks     ──┘
        ▼
dag_03_silver_to_gold
        │
        ├──▶ load_dim_bank          ──┐
        ├──▶ load_dim_payment_format──┤  (all 3 dimensions in parallel)
        ├──▶ load_dim_account_scd2  ──┘
        │
        └──▶ load_fact_transactions  (runs after ALL dimensions complete)
```

| DAG | File | What it does |
|---|---|---|
| `dag_01_extract_load_bronze` | `dags/dag_01_extract_load_bronze.py` | Reads IBM AML CSV → inserts all rows into `BRONZE.RAW_TRANSACTIONS` with `_batch_date` tag |
| `dag_02_bronze_to_silver` | `dags/dag_02_bronze_to_silver.py` | Casts VARCHARs to correct types, derives `is_currency_changed`, deduplicates |
| `dag_03_silver_to_gold` | `dags/dag_03_silver_to_gold.py` | Loads DIM tables (SCD Type 2 for `DIM_ACCOUNT`), then populates `FACT_TRANSACTIONS` |

### Idempotency

Every SQL insert uses `_batch_date = '{{ ds }}'` filtering + `NOT IN` / `MERGE` guards.
Re-running any DAG for the same date produces **identical row counts** — no duplicates.

---

## 🥉🥈🥇 Medallion Layers

### Bronze — Raw Ingestion

- Data stored **exactly as it arrives** from the IBM AML CSV — all columns are `VARCHAR`
- No transformation, no casting — complete immutability
- Every row tagged with `_batch_date` (Airflow `{{ ds }}`) and `_ingested_at` timestamp
- Table: `RAW_TRANSACTIONS` (13 columns: 11 source + 2 audit)

### Silver — Cleaned & Typed

- `TRY_TO_TIMESTAMP`, `TRY_TO_NUMBER` casts applied safely (bad rows become `NULL`, not errors)
- **Derived column:** `is_currency_changed = TRUE` when `payment_currency ≠ receiving_currency` — a key AML signal
- Deduplication via `DISTINCT` + `NOT IN` guard
- Tables: `STG_TRANSACTIONS` · `STG_ACCOUNTS` · `STG_BANKS`

### Gold — Star Schema

- Dimensional model with 1 Fact + 4 Dimensions
- **SCD Type 2** on `DIM_ACCOUNT` — tracks when an account moves to a different bank
- All Fact-to-Dimension joins use surrogate keys (`_key` columns)
- Tables: `FACT_TRANSACTIONS` · `DIM_ACCOUNT` · `DIM_BANK` · `DIM_PAYMENT_FORMAT` · `DIM_DATE`

---

## 📊 Star Schema — ER Diagram

> Visual representation of the Gold layer Star Schema.
> *(Replace this section with your draw.io exported image: `![ER Diagram](er_diagram.png)`)*

```
                    ┌─────────────────────────────┐
                    │       DIM_DATE              │
                    │  (Snowflake Marketplace)    │
                    │  date_key  PK               │
                    └──────────────┬──────────────┘
                                   │ date_key
                                   │
┌──────────────────┐               │               ┌──────────────────────┐
│   DIM_ACCOUNT    │               │               │    DIM_BANK          │
│  (SCD Type 2)    │               │               │                      │
│  account_key PK  │               │               │  bank_key  PK        │
│  account_id      │               │               │  bank_id             │
│  bank_id         │               │               │  bank_name           │
│  effective_from  │               │               │  region              │
│  effective_to    │               │               └──────────┬───────────┘
│  is_current      │               │                          │
└────────┬─────────┘               │               ┌──────────┴──────────────────────┐
         │ from/to_account_key     │               │      FACT_TRANSACTIONS          │
         └─────────────────────────┼──────────────▶│                                 │
                                   │               │  transaction_key   PK           │
                                   └──────────────▶│  from_account_key  FK           │
                                                   │  to_account_key    FK           │
┌─────────────────────┐            ┌──────────────▶│  from_bank_key     FK           │
│  DIM_PAYMENT_FORMAT │            │               │  to_bank_key       FK           │
│                     │            │               │  format_key        FK           │
│  format_key   PK    │────────────┘               │  date_key          FK           │
│  payment_format     │                            │  amount_paid                    │
│  format_category    │                            │  amount_received                │
│  risk_level         │                            │  is_currency_changed            │
└─────────────────────┘                            │  is_laundering                  │
                                                   └─────────────────────────────────┘
```

### Table Relationships

| Dimension | FK in FACT_TRANSACTIONS | Join Condition | Cardinality |
|---|---|---|---|
| `DIM_ACCOUNT` | `from_account_key` / `to_account_key` | `a.account_id = t.from_account AND a.is_current = TRUE` | 1 : N |
| `DIM_BANK` | `from_bank_key` / `to_bank_key` | `b.bank_id = t.from_bank` | 1 : N |
| `DIM_PAYMENT_FORMAT` | `format_key` | `p.payment_format = t.payment_format` | 1 : N |
| `DIM_DATE` | `date_key` | `d.date_key = TO_NUMBER(TO_CHAR(t.transaction_ts,'YYYYMMDD'))` | 1 : N |

> **Note:** `DIM_ACCOUNT` is joined **twice** in `FACT_TRANSACTIONS` — once as `from_account_key` (sender) and once as `to_account_key` (receiver). Always filter `is_current = TRUE` to get the active record.

---

## 📖 Data Dictionary

### FACT_TRANSACTIONS — `MBUST_GAURAV_025MDS06.GOLD.FACT_TRANSACTIONS`

> Central fact table. One row per transaction. Surrogate key `transaction_key` is the PK.

| Column | Data Type | Key | Description |
|---|---|---|---|
| `transaction_key` | NUMBER | 🔑 PK · AI | Surrogate key — Snowflake AUTOINCREMENT |
| `from_account_key` | NUMBER | 🔗 FK | → `DIM_ACCOUNT.account_key` (sender, `is_current = TRUE`) |
| `to_account_key` | NUMBER | 🔗 FK | → `DIM_ACCOUNT.account_key` (receiver, `is_current = TRUE`) |
| `from_bank_key` | NUMBER | 🔗 FK | → `DIM_BANK.bank_key` (sending bank) |
| `to_bank_key` | NUMBER | 🔗 FK | → `DIM_BANK.bank_key` (receiving bank) |
| `format_key` | NUMBER | 🔗 FK | → `DIM_PAYMENT_FORMAT.format_key` |
| `date_key` | NUMBER | 🔗 FK | → `DIM_DATE.date_key` (YYYYMMDD format) |
| `amount_paid` | NUMBER(18,2) | | Amount sent by the sender |
| `payment_currency` | VARCHAR(10) | | Currency used to pay (e.g. `USD`) |
| `amount_received` | NUMBER(18,2) | | Amount received by the receiver |
| `receiving_currency` | VARCHAR(10) | | Currency received (e.g. `EUR`) |
| `is_currency_changed` | BOOLEAN | | `TRUE` when payment ≠ receiving currency — AML signal |
| `is_laundering` | BOOLEAN | | `TRUE` = flagged as money laundering |
| `created_at` | TIMESTAMP | | Auto-set to `CURRENT_TIMESTAMP` on insert |

---

### DIM_ACCOUNT — `MBUST_GAURAV_025MDS06.GOLD.DIM_ACCOUNT`

> **SCD Type 2** — full history of account changes. When an account moves to a different `bank_id`, the old row is expired (`is_current = FALSE`, `effective_to` set) and a new row inserted.

| Column | Data Type | Key | Description |
|---|---|---|---|
| `account_key` | NUMBER | 🔑 PK · AI | Surrogate key — unique per account version |
| `account_id` | VARCHAR | NN | Natural key from source CSV |
| `bank_id` | NUMBER | | Which bank currently holds this account — **tracked by SCD2** |
| `account_type` | VARCHAR | D: `INDIVIDUAL` | Account classification |
| `effective_from` | DATE | NN | Date this version became active |
| `effective_to` | DATE | | `NULL` if currently active record |
| `is_current` | BOOLEAN | D: `TRUE` | `TRUE` = latest active version — always filter on this |

---

### DIM_BANK — `MBUST_GAURAV_025MDS06.GOLD.DIM_BANK`

> Type 1 — MERGE upsert, latest value only, no history.

| Column | Data Type | Key | Description |
|---|---|---|---|
| `bank_key` | NUMBER | 🔑 PK · AI | Surrogate key |
| `bank_id` | NUMBER | NN · UNIQUE | Natural key from source (e.g. `1042`) |
| `bank_name` | VARCHAR | | Generated label — e.g. `Bank_1042` |
| `region` | VARCHAR | | Geographic region (derived) |

---

### DIM_PAYMENT_FORMAT — `MBUST_GAURAV_025MDS06.GOLD.DIM_PAYMENT_FORMAT`

> Lookup table for payment method types with risk classification.

| Column | Data Type | Key | Description |
|---|---|---|---|
| `format_key` | NUMBER | 🔑 PK · AI | Surrogate key |
| `payment_format` | VARCHAR | NN · UNIQUE | Payment method — e.g. `Wire`, `Cheque`, `ACH` |
| `format_category` | VARCHAR | | `Electronic` / `Paper` / `Card` / `Other` |
| `risk_level` | VARCHAR | | `High` (Wire, Cash) / `Medium` (Cheque) / `Low` (Card) |

---

### DIM_DATE — Snowflake Marketplace

> Installed from Snowflake Marketplace. One row per calendar date. `date_key` uses `YYYYMMDD` integer format matching `FACT_TRANSACTIONS.date_key`.

| Column | Data Type | Key | Description |
|---|---|---|---|
| `date_key` | NUMBER | 🔑 PK | YYYYMMDD integer — e.g. `20260315` |
| `full_date` | DATE | | Full calendar date |
| `day_of_week` | VARCHAR | | e.g. `Sunday` |
| `month_name` | VARCHAR | | e.g. `March` |
| `quarter` | NUMBER | | 1 – 4 |
| `year` | NUMBER | | e.g. `2026` |

---

## ⚙️ Setup Guide

### Prerequisites

| Tool | Version | Link |
|---|---|---|
| Docker Desktop | v4.0+ | [docker.com/get-docker](https://www.docker.com/get-docker) |
| Git | Any | [git-scm.com](https://git-scm.com) |
| Python | 3.10+ (for pre-commit locally) | [python.org](https://python.org) |
| Snowflake Account | Free trial or paid | [app.snowflake.com](https://app.snowflake.com) |
| Gmail (2FA enabled) | For SMTP failure alerts | [myaccount.google.com](https://myaccount.google.com) |
| Kaggle Account | To download IBM AML dataset | [kaggle.com](https://kaggle.com) |

---

### Step 1 — Clone the Repository

```bash
git clone https://github.com/gauravmanandhar/mbustdecp.git
cd fintech-aml-pipeline
```

---

### Step 2 — Download the IBM AML Dataset

1. Go to [https://www.kaggle.com/datasets/ealtman2019/ibm-transactions-for-anti-money-laundering-aml](https://www.kaggle.com/datasets/ealtman2019/ibm-transactions-for-anti-money-laundering-aml)
2. Download `HI-Small_Trans.csv`
3. Place it inside the `data/` folder:

```
fintech-aml-pipeline/
└── data/
    └── HI-Small_Trans.csv   ← place here
```

---

### Step 3 — Configure the `.env` File

Create a `.env` file in the project root. **Never commit this to Git.**

```env
# Airflow UID — Linux/Mac: echo -e "AIRFLOW_UID=$(id -u)"; Windows: use 50000
AIRFLOW_UID=50000

# Snowflake credentials
SNOWFLAKE_ACCOUNT=your_account.snowflakecomputing.com
SNOWFLAKE_USER=your_snowflake_username
SNOWFLAKE_PASSWORD=your_snowflake_password
SNOWFLAKE_DATABASE=MBUST_GAURAV_025MDS06
SNOWFLAKE_WAREHOUSE=COMPUTE_WH

# Gmail App Password (not your real password)
# Generate at: myaccount.google.com/apppasswords
SMTP_USER=your_email@gmail.com
SMTP_PASSWORD=your_16_char_app_password
```

> ⚠️ `.env` is already listed in `.gitignore` — your credentials will never be pushed to GitHub.

---

### Step 4 — Run Snowflake SQL Files

Log in to Snowflake as `ACCOUNTADMIN` and run the SQL files in this order:

```sql
-- 1. Create database and schemas
sql/bronze/create_bronze_tables.sql

-- 2. Create Silver staging tables
sql/silver/create_silver_tables.sql

-- 3. Create Gold Star Schema tables
sql/gold/create_gold_tables.sql

-- 4. Set up Snowflake Alert for daily success report
sql/observability/create_alert.sql
```

> ⚠️ Update your email address in `create_alert.sql` before running Step 4.

---

### Step 5 — Install pre-commit Hooks (Local Machine)

```bash
pip install pre-commit
pre-commit install
pre-commit run --all-files    # should pass with no errors
```

---

### Step 6 — Start Airflow with Docker

```bash
# Build the custom image (run once, or after changing requirements.txt)
docker compose build

# Initialise Airflow DB and create admin user (run once on first setup)
docker compose up airflow-init

# Start all services in the background
docker compose up -d

```

Open **http://localhost:8080** → login with `admin` / `admin`

---

### Step 7 — Verify Snowflake Connection

The `snowflake_default` connection is created automatically during `airflow-init` from your `SNOWFLAKE_*` env vars (stored in the Airflow DB, not as a URI). This avoids issues with special characters in passwords.

To verify: **Admin → Connections** — you should see `snowflake_default` listed.

If you change Snowflake credentials in `.env` later, re-create the connection by running:
`docker compose up -d --force-recreate airflow-init` (wait ~30s for init to finish).

> ⚠️ No passwords are hardcoded in any Python DAG file. All credentials come from `.env` via Docker.

---

### Step 8 — Trigger the DAGs & Verify

In Airflow UI:

1. Enable `dag_01_extract_load_bronze` → click ▶ **Trigger DAG**
2. After it succeeds, enable and trigger `dag_02_bronze_to_silver`
3. After it succeeds, enable and trigger `dag_03_silver_to_gold`

Verify in Snowflake:

```sql
-- Bronze: raw rows loaded
SELECT COUNT(*) FROM MBUST_GAURAV_025MDS06.BRONZE.RAW_TRANSACTIONS;

-- Silver: cleaned rows
SELECT COUNT(*) FROM MBUST_GAURAV_025MDS06.SILVER.STG_TRANSACTIONS;

-- Gold: fact table populated
SELECT COUNT(*) FROM MBUST_GAURAV_025MDS06.GOLD.FACT_TRANSACTIONS;

-- Gold: active account records only
SELECT COUNT(*) FROM MBUST_GAURAV_025MDS06.GOLD.DIM_ACCOUNT
WHERE is_current = TRUE;

-- SCD Type 2: view full account history
SELECT account_id, bank_id, effective_from, effective_to, is_current
FROM MBUST_GAURAV_025MDS06.GOLD.DIM_ACCOUNT
ORDER BY account_id, effective_from;

-- Idempotency check: re-trigger same DAGs — counts should not increase
```

---

## 📡 Observability & Reporting

### Failure Alerts

Configured in `default_args` — fires on **any task failure immediately:**

```python
default_args = {
    "email": ["your_email@gmail.com"],
    "email_on_failure": True,
    "email_on_retry": False,
}
```

- **Sent by:** Airflow via Gmail SMTP (port 587, STARTTLS)
- **Content:** DAG name · task name · timestamp · link to task logs

### Daily Success Report

After a successful `dag_03_silver_to_gold` run, the Snowflake Alert fires:

- **Sent by:** Snowflake `SYSTEM$SEND_EMAIL`
- **Schedule:** Daily at 09:00 UTC
- **Content:** Total transactions · laundering cases detected · cross-currency transaction count

```sql
-- Snowflake Alert (created in sql/observability/create_alert.sql)
CREATE OR REPLACE ALERT MBUST_GAURAV_025MDS06.GOLD.DAILY_AML_REPORT
    WAREHOUSE = COMPUTE_WH
    SCHEDULE  = 'USING CRON 0 9 * * * UTC'
    IF (EXISTS (
        SELECT 1 FROM MBUST_GAURAV_025MDS06.GOLD.FACT_TRANSACTIONS
        WHERE created_at::DATE = CURRENT_DATE
    ))
    THEN
        CALL SYSTEM$SEND_EMAIL(...);

-- Must be RESUMED after creation
ALTER ALERT MBUST_GAURAV_025MDS06.GOLD.DAILY_AML_REPORT RESUME;
```

| Event | Trigger | Sent by | Recipients |
|---|---|---|---|
| Any task fails | Immediately | Airflow → Gmail | Student only |
| All 3 DAGs pass | After DAG 3 completes | Snowflake Alert | Student + Instructor |

---

## 📁 Repository Structure

```
fintech-aml-pipeline/
├── dags/
│   ├── dag_01_extract_load_bronze.py    # CSV → Bronze
│   ├── dag_02_bronze_to_silver.py       # Bronze → Silver (clean & cast)
│   └── dag_03_silver_to_gold.py         # Silver → Gold (Star Schema + SCD2)
├── sql/
│   ├── bronze/
│   │   └── create_bronze_tables.sql
│   ├── silver/
│   │   └── create_silver_tables.sql
│   ├── gold/
│   │   └── create_gold_tables.sql
│   ├── observability/
│   │   └── create_alert.sql
│   └── sharing/
│       └── create_share.sql
├── data/
│   └── HI-Small_Trans.csv               # IBM AML dataset (not committed)
├── logs/                                 # Auto-created by Docker
├── plugins/                              # Auto-created by Docker
├── Dockerfile                            # Extends apache/airflow:2.8.0
├── docker-compose.yaml                   # Defines all Airflow services
├── requirements.txt                      # Extra Python packages for Docker
├── .env                                  # Secrets — NOT committed to Git
├── .gitignore
├── .pre-commit-config.yaml               # black + flake8 + check-yaml
└── README.md
```

---

**MBUST_GAURAV_025MDS06 · Snowflake · Apache Airflow · Docker · IBM AML Dataset**

*Capstone Data Engineering Project — Fintech: Anti-Money Laundering Detection*
