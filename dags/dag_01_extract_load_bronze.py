from datetime import datetime, timedelta
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
CSV_PATH = "/opt/airflow/data/HI-Small_Trans.csv"

default_args = {
    "owner": "GAURAV_MDS06",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email": ["gaurav.manandhar@mbust.edu.np"],  # 🔴 update this
    "email_on_failure": True,
    "email_on_retry": False,
}

def extract_and_load_bronze(**context) -> None:
    batch_date = context["ds"]
    ti = context["ti"]
    df = pd.read_csv(CSV_PATH)
    df.columns = [
        "timestamp_raw",
        "from_bank",
        "from_account",
        "to_bank",
        "to_account",
        "amount_paid",
        "payment_currency",
        "amount_received",
        "receiving_currency",
        "payment_format",
        "is_laundering",
    ]

    hook = SnowflakeHook(snowflake_conn_id="snowflake_default")
    conn = hook.get_conn()
    cur = conn.cursor()

    insert_sql = """
        INSERT INTO MBUST_GAURAV_025MDS06.BRONZE.RAW_TRANSACTIONS (
            timestamp_raw, from_bank, from_account,
            to_bank, to_account, amount_paid,
            payment_currency, amount_received,
            receiving_currency, payment_format,
            is_laundering, _batch_date
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    """

    inserted = 0
    for _, row in df.iterrows():
        cur.execute(
            insert_sql,
            (
                str(row["timestamp_raw"]),
                str(row["from_bank"]),
                str(row["from_account"]),
                str(row["to_bank"]),
                str(row["to_account"]),
                str(row["amount_paid"]),
                str(row["payment_currency"]),
                str(row["amount_received"]),
                str(row["receiving_currency"]),
                str(row["payment_format"]),
                str(row["is_laundering"]),
                batch_date,
            ),
        )
        inserted += 1

    conn.commit()
    cur.close()
    conn.close()
 
    ti.xcom_push(key="bronze_row_count", value=inserted)
    print(f"✅ Bronze loaded: {inserted} rows for batch_date={batch_date}")


# Create DAG
with DAG(
    dag_id="dag_01_extract_load_bronze",
    default_args=default_args,
    description="IBM AML CSV → BRONZE.RAW_TRANSACTIONS",
    schedule_interval="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False
) as dag:

    extract_and_load_bronze_task = PythonOperator(
        task_id="extract_and_load_bronze",
        python_callable=extract_and_load_bronze,
        provide_context=True,
    )
