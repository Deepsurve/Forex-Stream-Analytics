from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

default_args = {
    'owner': 'airflow',
    'start_date': datetime(2024, 1, 1),
}

dag = DAG(
    'forex_pipeline',
    default_args=default_args,
    schedule_interval='@once',
    catchup=False
)

run_producer = BashOperator(
    task_id='run_forex_producer',
    bash_command='python3 ~/kafka/forex_producer.py',
    dag=dag
)

run_spark = BashOperator(
    task_id='run_spark_stream',
    bash_command='spark-submit ~/spark/forex_consumer.py',
    dag=dag
)

run_producer >> run_spark

