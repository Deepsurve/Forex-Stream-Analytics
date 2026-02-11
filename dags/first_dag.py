from airflow import DAG
from airflow.operators.bash_operator import BashOperator
from datetime import datetime

default_args = {
    'start_date': datetime(2026, 2, 7)
}

dag = DAG(
    'first_dag',
    default_args=default_args,
    schedule_interval='@once'
)

task1 = BashOperator(
    task_id='print_date',
    bash_command='date',
    dag=dag
)

