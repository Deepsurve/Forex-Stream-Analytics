from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime
import csv
import sqlite3
import logging

# ---------------- EXTRACT ----------------
def extract(ti):
    data = []
    with open('/home/talentum/Desktop/airflow-tutorial/sales.csv', 'r') as f:
        reader = csv.DictReader(f)
        for row in reader:
            row["amount"] = int(row["amount"])
            data.append(row)

    ti.xcom_push(key="data", value=data)

# ---------------- TRANSFORM ----------------
def transform(ti):
    data = ti.xcom_pull(key="data", task_ids="extract")

    transformed = []

    for row in data:
        try:
            product = row["product"]
            amount = int(row["amount"])

            if amount < 0:
                logging.warning(f"Invalid amount skipped: {row}")
                continue

            transformed.append({
                "product": product,
                "amount": amount * 2
            })

        except Exception as e:
            logging.error(f"Bad row skipped: {row} | {e}")

    ti.xcom_push(key="data", value=transformed)

# ---------------- LOAD ----------------------
def load(ti):
    data = ti.xcom_pull(key="data", task_ids="transform")

    conn = sqlite3.connect('/home/talentum/Desktop/airflow-tutorial/sales.db')
    cursor = conn.cursor()

    cursor.execute("""
        CREATE TABLE IF NOT EXISTS sales (
            product TEXT,
            amount INTEGER
        )
    """)

    for row in data:
        cursor.execute(
            "INSERT INTO sales (product, amount) VALUES (?, ?)",
            (row["product"], row["amount"])
        )

    conn.commit()
    conn.close()

    print("Data stored in database.")

# ---------------- DAG ----------------
with DAG(
    dag_id="etl_dag",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    catchup=False,
) as dag:

    t1 = PythonOperator(task_id="extract", python_callable=extract)
    t2 = PythonOperator(task_id="transform", python_callable=transform)
    t3 = PythonOperator(task_id="load", python_callable=load)

    t1 >> t2 >> t3

