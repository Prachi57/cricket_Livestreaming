from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 1, 1),
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG('cricket_etl', default_args=default_args, schedule_interval='@daily', catchup=False) as dag:
    batch_ingest = BashOperator(
        task_id='batch_ingest',
        bash_command='spark-submit /opt/airflow/dags/../batch/ingest_historical.py --input_dir /opt/airflow/dags/../sample_data --jdbc_url jdbc:postgresql://postgres:5432/cricket_dw --jdbc_user postgres --jdbc_pass postgres'
    )

    # CDC and streaming are long-running; orchestrator typically ensures they are running
    check_streaming = BashOperator(
        task_id='start_streaming_hint',
        bash_command='echo "Start CDC and streaming Spark jobs separately (long-running)"'
    )

    batch_ingest >> check_streaming
