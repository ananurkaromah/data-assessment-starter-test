import pandas as pd
import psycopg2
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable
from airflow.providers.postgres.hooks.postgres import PostgresHook #added


# Connection details for the warehouse.
# DB_CONN = "host=prod-db.internal dbname=warehouse user=admin password=SuperSecret123"
# Instead of writing the password in this file, store it once in Airflow's UI.

# Pull config at module load.
# BATCH_SIZE = Variable.get("sales_batch_size")

# Warm up a connection so tasks can reuse it.
# conn = psycopg2.connect(DB_CONN)

# move connection code inside the function:

def get_conn():
    hook = PostgresHook(postgres_conn_id="warehouse_db") #in dipelajari lagi, nyambung ke hook
    return hook.get_conn()

def extract(**context):
    conn = get.conn() #moved connection code
    df = pd.read_sql("SELECT * FROM raw.sales", conn)
    conn.close()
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


# add failure conditions, check first ---
    if df is None:
        raise ValueError("No data received frm transform task, aborting")
    if df.empty:
        raise ValueError("Transform returned an empty DataFrame, nothing")
    required_cols = {"product", "total"}
    missing = required_cols - set(df.columns)
    if missing:
        raise ValueError(f"Missing expected columns: {missing}")


    today = datetime.now().strftime("%Y-%m-%d")
    conn = get_conn()
    cur = conn.cursor()

    try:
        # delete once, before the loop — not per row
        cur.execute("DELETE FROM analytics.daily_sales WHERE date = %s", (today,))
        for _, row in df.iterrows():
            """
            cur.execute(
                f"INSERT INTO analytics.daily_sales (date, product, total) " #non-idempotent load
                f"VALUES ('{today}', '{row['product']}', {row['total']})"
            ) #never put a variable directly into a SQL string
        conn.commit()
    except Exception:
        pass 
    """
            #correction
            cur.execute(
                "INSERT INTO analytics.daily_sales (date, product, total) "
                "VALUES (%s, %s, %s)",
                (today, row["product"], row["total"]),
            )         
    except Exception:
        conn.rollback()
        raise #fail loudly instead of swallowing
    else:
        conn.commit() #success path, only reached if nothing above failed
    finally:
        cur.close()
        conn.close()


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

extract_task >> transform_task >> load_task #add transform_task

