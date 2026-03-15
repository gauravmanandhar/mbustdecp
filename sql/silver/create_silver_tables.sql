-- ============================================================
-- Silver Layer: Cleaned & Typed Staging Tables
-- Database: MBUST_GAURAV_025MDS06
-- Schema:   SILVER
-- Purpose:  Store cleaned, type-cast, and deduplicated data.
--           Includes derived column is_currency_changed.
-- Run this file ONCE before triggering DAG 2.
-- ============================================================

-- STG_TRANSACTIONS: One row per transaction, properly typed
CREATE TABLE IF NOT EXISTS MBUST_GAURAV_025MDS06.SILVER.STG_TRANSACTIONS (
    stg_id              NUMBER AUTOINCREMENT PRIMARY KEY,
    transaction_ts      TIMESTAMP      NOT NULL,   -- cast from timestamp_raw
    from_bank           NUMBER         NOT NULL,   -- cast from VARCHAR
    from_account        VARCHAR        NOT NULL,
    to_bank             NUMBER         NOT NULL,
    to_account          VARCHAR        NOT NULL,
    amount_paid         NUMBER(18, 2)  NOT NULL,
    payment_currency    VARCHAR(10),
    amount_received     NUMBER(18, 2)  NOT NULL,
    receiving_currency  VARCHAR(10),
    payment_format      VARCHAR(50),
    is_laundering       BOOLEAN,                   -- cast from '0'/'1'
    -- Derived AML signal: TRUE when sender/receiver use different currencies
    is_currency_changed BOOLEAN,
    _batch_date         DATE,
    _processed_at       TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- STG_ACCOUNTS: Unique account + bank combinations
CREATE TABLE IF NOT EXISTS MBUST_GAURAV_025MDS06.SILVER.STG_ACCOUNTS (
    account_id    VARCHAR   NOT NULL,
    bank_id       NUMBER    NOT NULL,
    account_type  VARCHAR   DEFAULT 'INDIVIDUAL',
    _processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

-- STG_BANKS: Unique bank IDs with generated names
CREATE TABLE IF NOT EXISTS MBUST_GAURAV_025MDS06.SILVER.STG_BANKS (
    bank_id       NUMBER    NOT NULL UNIQUE,
    bank_name     VARCHAR,
    _processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
