# Code Review: `sales_etl`
The DAG has several issues that affect correctness, reliability, and security. I focused on the problems that would most impact a production pipeline before considering performance optimizations.

| No | Issues | Priority | Why it matters? | Fix |
|----|--------|----------|-----------------|-----|
| **1** | **Hardcoded database credentials** ![alt text](image/1_credentials.PNG) | **Blocker** | Security risk | Instead of writing the password in the file, store it once in Airflow's UI. |
| **2** | **Connecting to the DB at the top of the file** ![alt text](image/2_connection_to_db.PNG) | **Blocker** | Run at module import time, this opens a new DB connection repeatedly and will crash DAG parsing entirely if the DB is briefly unreachable. | Move connection code inside the function. |
| **3** | **SQL injection** ![alt text](image/3_sql_injection.PNG) | **Blocker** | Using f-strings for SQL queries will blends executable instructions with untrusted data. | Use `%s` as a placeholder, psycopg2 escapes the value, so nothing malicious in the data can alter the query. |
| **4** | **Non-idempotent load** ![alt text](<image/4_non-idempotent load.PNG>) | **Blocker** | If the task is retried or rerun, duplicate records can be inserted into the target table. | Delete then insert for that day before loading. |
| **5** | `except Exception: pass` **hides failures** ![alt text](image/5_df_load_hide_failure.PNG) | **Blocker** | Hides failures, making report success even when data was not loaded. This can silently corrupt downstream reporting. | Raise instead of pass|
| **6** | **Missing `transform_task` in the task dependency** ![alt text](image/6_missing_dependency.PNG)| **Blocker** | The pipeline skips the transformation step, so data is loaded without being processed and data is never produced. | Update the dependency to add `transform_task`. |
| **7** | **Using `datetime.now()` instead of Airflow's execution date** ![alt text](image/7_system_time.PNG)| **Should-fix** | Backfill will load historical data using today`s date instead of the intended excecution date and can also cause unstable scheduling because it changes every time the DAG parse. | Use Airflow's logical execution date (`ds`) for processing data and set a fixed start_date. |
| **8** | **The extract query reads the entire table** ![alt text](image/8_read_entire_table.PNG) | **Should-fix** | Reading the full table on every run instead of just the data for that excecution date. This inefficient and will increases processing time. | Filter the query using DAG`s logical excecution date. |
| **9** | **Missing logging** | **Nice-to-have** | Without logging, it is difficult to monitor record counts or troubleshoot failures from the Airflow UI. | Add informative log messages during extraction, transformation, and loading. |
---

## Backfilling 90 Days Safely

To safely backfill 90 days, each DAG run should process only the data for its own logical execution date instead of using `datetime.now()`. The extraction step should filter records by the execution date, and the load process should be idempotent so rerunning a task does not create duplicate records. Using a fixed start_date also ensures Airflow schedules historical runs correctly. During large backfills, limiting concurrency helps reduce pressure on the warehouse while allowing the backfill to complete reliably.