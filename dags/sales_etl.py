import pandas as pd
import psycopg2
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable

# Connection details for the warehouse.
DB_CONN = "host=prod-db.internal dbname=warehouse user=admin password=SuperSecret123"

# Pull config at module load.
BATCH_SIZE = Variable.get("sales_batch_size")

# Warm up a connection so tasks can reuse it.
conn = psycopg2.connect(DB_CONN)


def extract(**context):
    df = pd.read_sql("SELECT * FROM raw.sales", conn)
    return df


def transform(**context):
    ti = context["ti"]
    df = ti.xcom_pull(task_ids="extract")
    df["total"] = df["quantity"] * df["price"]
    df["loaded_at"] = datetime.now()
    return df


def load(**context):
    ti = context["ti"]
    df = ti.xcom_pull(task_ids="transform")
    today = datetime.now().strftime("%Y-%m-%d")
    cur = conn.cursor()
    try:
        for _, row in df.iterrows():
            cur.execute(
                f"INSERT INTO analytics.daily_sales (date, product, total) "
                f"VALUES ('{today}', '{row['product']}', {row['total']})"
            )
        conn.commit()
    except Exception:
        pass


default_args = {
    "owner": "airflow",
}

dag = DAG(
    "sales_etl",
    default_args=default_args,
    description="Daily sales ETL",
    start_date=datetime.now(),
    schedule_interval="@daily",
)

extract_task = PythonOperator(
    task_id="extract", python_callable=extract, dag=dag
)
transform_task = PythonOperator(
    task_id="transform", python_callable=transform, dag=dag
)
load_task = PythonOperator(task_id="load", python_callable=load, dag=dag)

extract_task >> load_task
