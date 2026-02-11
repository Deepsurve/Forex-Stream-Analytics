from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="pipeline_dag",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
) as dag:

    start = BashOperator(
        task_id="start",
        bash_command="echo Starting pipeline"
    )

    process = BashOperator(
        task_id="process",
        bash_command="echo Processing data"
    )

    end = BashOperator(
        task_id="end",
        bash_command="echo Pipeline finished"
    )

    start >> process >> end

