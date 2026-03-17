from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator

default_args = {
    "owner": "GAURAV_MDS06",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email": ["gaurav.manandhar@mbust.edu.np"],  # 🔴 update this
    "email_on_failure": True,
    "email_on_retry": False,
}

with DAG(
    dag_id="dag_02_bronze_to_silver",
    default_args=default_args,
    description="BRONZE → SILVER: cast, clean, deduplicate",
    schedule_interval="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["silver", "staging", "aml"],
) as dag:

    stage_transactions = SnowflakeOperator(
        task_id="stage_transactions",
        snowflake_conn_id="snowflake_default",
        sql="""
            INSERT INTO MBUST_GAURAV_025MDS06.SILVER.STG_TRANSACTIONS (
                transaction_ts,
                from_bank,
                from_account,
                to_bank,
                to_account,
                amount_paid,
                payment_currency,
                amount_received,
                receiving_currency,
                payment_format,
                is_laundering,
                is_currency_changed,
                _batch_date
            )
            SELECT DISTINCT
                TRY_TO_TIMESTAMP(timestamp_raw)              AS transaction_ts,
                TRY_TO_NUMBER(from_bank)                     AS from_bank,
                UPPER(TRIM(from_account))                    AS from_account,
                TRY_TO_NUMBER(to_bank)                       AS to_bank,
                UPPER(TRIM(to_account))                      AS to_account,
                TRY_TO_NUMBER(amount_paid, 18, 2)            AS amount_paid,
                UPPER(TRIM(payment_currency))                AS payment_currency,
                TRY_TO_NUMBER(amount_received, 18, 2)        AS amount_received,
                UPPER(TRIM(receiving_currency))              AS receiving_currency,
                INITCAP(TRIM(payment_format))                AS payment_format,
                CASE
                    WHEN is_laundering = '1' THEN TRUE
                    ELSE FALSE
                END                                          AS is_laundering,
                -- Derived AML signal: cross-currency transactions
                CASE
                    WHEN UPPER(TRIM(payment_currency))
                         <> UPPER(TRIM(receiving_currency))
                    THEN TRUE
                    ELSE FALSE
                END                                          AS is_currency_changed,
                TRY_TO_DATE(_batch_date)                     AS _batch_date
            FROM MBUST_GAURAV_025MDS06.BRONZE.RAW_TRANSACTIONS
            WHERE _batch_date = '{{ ds }}'
              AND timestamp_raw NOT IN (
                  SELECT transaction_ts::VARCHAR
                  FROM MBUST_GAURAV_025MDS06.SILVER.STG_TRANSACTIONS
              )
              -- Ensure NOT NULL columns get no NULLs (avoid IntegrityError)
              AND TRY_TO_TIMESTAMP(timestamp_raw) IS NOT NULL
              AND TRY_TO_NUMBER(from_bank) IS NOT NULL
              AND COALESCE(TRIM(from_account), '') <> ''
              AND TRY_TO_NUMBER(to_bank) IS NOT NULL
              AND COALESCE(TRIM(to_account), '') <> ''
              AND TRY_TO_NUMBER(amount_paid, 18, 2) IS NOT NULL
              AND TRY_TO_NUMBER(amount_received, 18, 2) IS NOT NULL;
        """,
    )

    stage_accounts = SnowflakeOperator(
        task_id="stage_accounts",
        snowflake_conn_id="snowflake_default",
        sql="""
            INSERT INTO MBUST_GAURAV_025MDS06.SILVER.STG_ACCOUNTS
                (account_id, bank_id)
            SELECT DISTINCT
                UPPER(TRIM(from_account)) AS account_id,
                TRY_TO_NUMBER(from_bank)  AS bank_id
            FROM MBUST_GAURAV_025MDS06.BRONZE.RAW_TRANSACTIONS
            WHERE _batch_date = '{{ ds }}'
              AND UPPER(TRIM(from_account)) NOT IN (
                  SELECT account_id FROM MBUST_GAURAV_025MDS06.SILVER.STG_ACCOUNTS
              )
            UNION
            SELECT DISTINCT
                UPPER(TRIM(to_account))  AS account_id,
                TRY_TO_NUMBER(to_bank)   AS bank_id
            FROM MBUST_GAURAV_025MDS06.BRONZE.RAW_TRANSACTIONS
            WHERE _batch_date = '{{ ds }}'
              AND UPPER(TRIM(to_account)) NOT IN (
                  SELECT account_id FROM MBUST_GAURAV_025MDS06.SILVER.STG_ACCOUNTS
              );
        """,
    )

    stage_banks = SnowflakeOperator(
        task_id="stage_banks",
        snowflake_conn_id="snowflake_default",
        sql="""
            INSERT INTO MBUST_GAURAV_025MDS06.SILVER.STG_BANKS
                (bank_id, bank_name)
            SELECT DISTINCT
                TRY_TO_NUMBER(from_bank)        AS bank_id,
                CONCAT('Bank_', from_bank)       AS bank_name
            FROM MBUST_GAURAV_025MDS06.BRONZE.RAW_TRANSACTIONS
            WHERE _batch_date = '{{ ds }}'
              AND TRY_TO_NUMBER(from_bank) NOT IN (
                  SELECT bank_id FROM MBUST_GAURAV_025MDS06.SILVER.STG_BANKS
              )
            UNION
            SELECT DISTINCT
                TRY_TO_NUMBER(to_bank)           AS bank_id,
                CONCAT('Bank_', to_bank)          AS bank_name
            FROM MBUST_GAURAV_025MDS06.BRONZE.RAW_TRANSACTIONS
            WHERE _batch_date = '{{ ds }}'
              AND TRY_TO_NUMBER(to_bank) NOT IN (
                  SELECT bank_id FROM MBUST_GAURAV_025MDS06.SILVER.STG_BANKS
              );
        """,
    )
    
    stage_transactions >> [stage_accounts, stage_banks]
