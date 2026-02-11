from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="third_dag",
    start_date=datetime(2024, 1, 1),
    schedule_interval="*/1 * * * *",  # every minute
    catchup=False,
) as dag:

    task1 = BashOperator(
        task_id="print_time",
        bash_command="date"
    )

