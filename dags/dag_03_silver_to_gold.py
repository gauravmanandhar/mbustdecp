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
    dag_id="dag_03_silver_to_gold",
    default_args=default_args,
    description="SILVER → GOLD: Star Schema + SCD Type 2",
    schedule_interval="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["gold", "star-schema", "scd2", "aml"],
) as dag:

    load_dim_bank = SnowflakeOperator(
        task_id="load_dim_bank",
        snowflake_conn_id="snowflake_default",
        sql="""
            MERGE INTO MBUST_GAURAV_025MDS06.GOLD.DIM_BANK AS target
            USING MBUST_GAURAV_025MDS06.SILVER.STG_BANKS AS source
            ON target.bank_id = source.bank_id
            WHEN MATCHED THEN UPDATE SET
                target.bank_name = source.bank_name
            WHEN NOT MATCHED THEN INSERT (bank_id, bank_name)
            VALUES (source.bank_id, source.bank_name);
        """,
    )

    load_dim_format = SnowflakeOperator(
        task_id="load_dim_payment_format",
        snowflake_conn_id="snowflake_default",
        sql="""
            MERGE INTO MBUST_GAURAV_025MDS06.GOLD.DIM_PAYMENT_FORMAT AS target
            USING (
                SELECT DISTINCT
                    payment_format,
                    CASE payment_format
                        WHEN 'Wire'        THEN 'Electronic'
                        WHEN 'ACH'         THEN 'Electronic'
                        WHEN 'Cheque'      THEN 'Paper'
                        WHEN 'Credit Card' THEN 'Card'
                        WHEN 'Debit Card'  THEN 'Card'
                        WHEN 'Cash'        THEN 'Physical'
                        ELSE 'Other'
                    END AS format_category,
                    CASE payment_format
                        WHEN 'Wire'  THEN 'High'
                        WHEN 'Cash'  THEN 'High'
                        WHEN 'Cheque' THEN 'Medium'
                        ELSE 'Low'
                    END AS risk_level
                FROM MBUST_GAURAV_025MDS06.SILVER.STG_TRANSACTIONS
            ) AS source
            ON target.payment_format = source.payment_format
            WHEN NOT MATCHED THEN INSERT (
                payment_format, format_category, risk_level
            ) VALUES (
                source.payment_format,
                source.format_category,
                source.risk_level
            );
        """,
    )

    load_dim_account = SnowflakeOperator(
        task_id="load_dim_account_scd2",
        snowflake_conn_id="snowflake_default",
        sql="""
            -- STEP 1: Expire records where bank_id has changed
            UPDATE MBUST_GAURAV_025MDS06.GOLD.DIM_ACCOUNT AS t
            SET
                t.effective_to = DATEADD(day, -1, CURRENT_DATE),
                t.is_current   = FALSE
            WHERE t.is_current = TRUE
              AND EXISTS (
                  SELECT 1
                  FROM MBUST_GAURAV_025MDS06.SILVER.STG_ACCOUNTS AS s
                  WHERE s.account_id = t.account_id
                    AND s.bank_id   <> t.bank_id
              );

            -- STEP 2: Insert new accounts and re-insert changed ones
            INSERT INTO MBUST_GAURAV_025MDS06.GOLD.DIM_ACCOUNT (
                account_id,
                bank_id,
                account_type,
                effective_from,
                effective_to,
                is_current
            )
            SELECT
                s.account_id,
                s.bank_id,
                s.account_type,
                CURRENT_DATE AS effective_from,
                NULL         AS effective_to,
                TRUE         AS is_current
            FROM MBUST_GAURAV_025MDS06.SILVER.STG_ACCOUNTS AS s
            WHERE NOT EXISTS (
                SELECT 1
                FROM MBUST_GAURAV_025MDS06.GOLD.DIM_ACCOUNT AS t
                WHERE t.account_id = s.account_id
                  AND t.bank_id    = s.bank_id
                  AND t.is_current = TRUE
            );
        """,
    )

    load_fact_transactions = SnowflakeOperator(
        task_id="load_fact_transactions",
        snowflake_conn_id="snowflake_default",
        sql="""
            INSERT INTO MBUST_GAURAV_025MDS06.GOLD.FACT_TRANSACTIONS (
                from_account_key,
                to_account_key,
                from_bank_key,
                to_bank_key,
                format_key,
                date_key,
                amount_paid,
                payment_currency,
                amount_received,
                receiving_currency,
                is_currency_changed,
                is_laundering
            )
            SELECT
                fa.account_key  AS from_account_key,
                ta.account_key  AS to_account_key,
                fb.bank_key     AS from_bank_key,
                tb.bank_key     AS to_bank_key,
                pf.format_key   AS format_key,
                -- Date key as YYYYMMDD integer (links to Marketplace DIM_DATE)
                TO_NUMBER(TO_CHAR(t.transaction_ts, 'YYYYMMDD')) AS date_key,
                t.amount_paid,
                t.payment_currency,
                t.amount_received,
                t.receiving_currency,
                t.is_currency_changed,
                t.is_laundering
            FROM MBUST_GAURAV_025MDS06.SILVER.STG_TRANSACTIONS AS t
            -- Sender account (current record only)
            JOIN MBUST_GAURAV_025MDS06.GOLD.DIM_ACCOUNT AS fa
                ON fa.account_id = t.from_account
               AND fa.is_current = TRUE
            -- Receiver account (current record only)
            JOIN MBUST_GAURAV_025MDS06.GOLD.DIM_ACCOUNT AS ta
                ON ta.account_id = t.to_account
               AND ta.is_current = TRUE
            -- Sending bank
            JOIN MBUST_GAURAV_025MDS06.GOLD.DIM_BANK AS fb
                ON fb.bank_id = t.from_bank
            -- Receiving bank
            JOIN MBUST_GAURAV_025MDS06.GOLD.DIM_BANK AS tb
                ON tb.bank_id = t.to_bank
            -- Payment format
            JOIN MBUST_GAURAV_025MDS06.GOLD.DIM_PAYMENT_FORMAT AS pf
                ON pf.payment_format = t.payment_format
            -- Idempotency: only load today's batch, skip already loaded
            WHERE t._batch_date = '{{ ds }}'
              AND t.transaction_ts::VARCHAR NOT IN (
                  SELECT transaction_ts::VARCHAR
                  FROM MBUST_GAURAV_025MDS06.GOLD.FACT_TRANSACTIONS
              );
        """,
    )

    [load_dim_bank, load_dim_format, load_dim_account] >> load_fact_transactions
