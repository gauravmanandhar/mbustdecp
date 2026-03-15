-- ============================================================
-- Gold Layer: Star Schema Tables
-- Database: MBUST_GAURAV_025MDS06
-- Schema:   GOLD
-- ============================================================

-- ── 1. DIM_BANK ───────────────────────────────────────────────
-- Simple dimension — MERGE upsert, no history tracking.
CREATE TABLE IF NOT EXISTS MBUST_GAURAV_025MDS06.GOLD.DIM_BANK (
    bank_key   NUMBER AUTOINCREMENT PRIMARY KEY,
    bank_id    NUMBER        NOT NULL UNIQUE,
    bank_name  VARCHAR,
    region     VARCHAR
);

-- ── 2. DIM_ACCOUNT (SCD Type 2) ───────────────────────────────
-- Tracks historical changes when an account moves to a different bank.
-- Always filter: is_current = TRUE to get the active record.
-- Surrogate key account_key is unique per account VERSION (not per account).
CREATE TABLE IF NOT EXISTS MBUST_GAURAV_025MDS06.GOLD.DIM_ACCOUNT (
    account_key    NUMBER AUTOINCREMENT PRIMARY KEY, 
    account_id     VARCHAR        NOT NULL,
    bank_id        NUMBER,
    account_type   VARCHAR        DEFAULT 'INDIVIDUAL',
    -- SCD Type 2 tracking columns:
    effective_from DATE           NOT NULL, 
    effective_to   DATE,    
    is_current     BOOLEAN        DEFAULT TRUE 
);

-- ── 3. DIM_PAYMENT_FORMAT ─────────────────────────────────────
-- Lookup table for payment method types with risk classification.
CREATE TABLE IF NOT EXISTS MBUST_GAURAV_025MDS06.GOLD.DIM_PAYMENT_FORMAT (
    format_key      NUMBER AUTOINCREMENT PRIMARY KEY,
    payment_format  VARCHAR        NOT NULL UNIQUE,   -- e.g. 'Wire', 'Cheque'
    format_category VARCHAR,                           -- 'Electronic', 'Paper', 'Card'
    risk_level      VARCHAR                            -- 'High', 'Medium', 'Low'
);

-- ── 4. FACT_TRANSACTIONS ──────────────────────────────────────
-- Central fact table. One row per transaction.
-- DIM_ACCOUNT is joined TWICE (from_account_key + to_account_key).
-- date_key uses YYYYMMDD integer format for Marketplace DIM_DATE join.
CREATE TABLE IF NOT EXISTS MBUST_GAURAV_025MDS06.GOLD.FACT_TRANSACTIONS (
    transaction_key      NUMBER AUTOINCREMENT PRIMARY KEY,
    from_account_key     NUMBER         NOT NULL,  -- FK → DIM_ACCOUNT (sender)
    to_account_key       NUMBER         NOT NULL,  -- FK → DIM_ACCOUNT (receiver)
    from_bank_key        NUMBER         NOT NULL,  -- FK → DIM_BANK (sending bank)
    to_bank_key          NUMBER         NOT NULL,  -- FK → DIM_BANK (receiving bank)
    format_key           NUMBER         NOT NULL,  -- FK → DIM_PAYMENT_FORMAT
    date_key             NUMBER         NOT NULL,  -- FK → DIM_DATE (Marketplace, YYYYMMDD)
    amount_paid          NUMBER(18, 2),
    payment_currency     VARCHAR(10),
    amount_received      NUMBER(18, 2),
    receiving_currency   VARCHAR(10),
    is_currency_changed  BOOLEAN,                  -- TRUE when currencies differ (AML signal)
    is_laundering        BOOLEAN,                  -- TRUE = flagged as money laundering
    created_at           TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
