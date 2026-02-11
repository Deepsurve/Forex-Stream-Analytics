from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime


def hello():
    print("Hello from Airflow PythonOperator")


default_args = {
    "owner": "airflow",
    "start_date": datetime(2024, 1, 1),
}

with DAG(
    dag_id="python_dag",
    default_args=default_args,
    schedule_interval="@once",
    catchup=False,
) as dag:

    task1 = PythonOperator(
        task_id="hello_task",
        python_callable=hello,
    )

