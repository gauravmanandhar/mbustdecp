-- ============================================================
-- Bronze Layer: Raw Ingestion Tables
-- Database: MBUST_GAURAV_025MDS06
-- Schema:   BRONZE
-- ============================================================

-- Step 1: Create Database and Schemas
CREATE DATABASE IF NOT EXISTS MBUST_GAURAV_025MDS06;

CREATE SCHEMA IF NOT EXISTS MBUST_GAURAV_025MDS06.BRONZE;
CREATE SCHEMA IF NOT EXISTS MBUST_GAURAV_025MDS06.SILVER;
CREATE SCHEMA IF NOT EXISTS MBUST_GAURAV_025MDS06.GOLD;

-- Step 2: Create Bronze RAW_TRANSACTIONS Table
-- Column names map 1-to-1 with IBM AML CSV headers:
--   Timestamp              → timestamp_raw
--   From Bank              → from_bank
--   From Account           → from_account   (sender)
--   To Bank                → to_bank
--   Account.1              → to_account     (receiver)
--   Amount Paid            → amount_paid
--   Payment Currency       → payment_currency
--   Amount Received        → amount_received
--   Receiving Currency     → receiving_currency
--   Payment Format         → payment_format
--   Is Laundering          → is_laundering

CREATE TABLE IF NOT EXISTS MBUST_GAURAV_025MDS06.BRONZE.RAW_TRANSACTIONS (
    raw_id             NUMBER AUTOINCREMENT PRIMARY KEY,
    timestamp_raw      VARCHAR,
    from_bank          VARCHAR,
    from_account       VARCHAR,
    to_bank            VARCHAR,
    to_account         VARCHAR,
    amount_paid        VARCHAR,
    payment_currency   VARCHAR,
    amount_received    VARCHAR,
    receiving_currency VARCHAR,
    payment_format     VARCHAR,
    is_laundering      VARCHAR,
    -- Audit columns
    _ingested_at       TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    _batch_date        VARCHAR -- Airflow execution date {{ ds }}
);
