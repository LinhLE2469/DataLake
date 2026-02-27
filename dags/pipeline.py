from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='data_lake_pipeline',
    default_args=default_args,
    description='Pipeline ETL pour le traitement des données',
    start_date=datetime(2025, 1, 1),
    schedule=timedelta(days=1),
    catchup=False,
) as dag:

    # extract: load raw data into staging
    extract_task = BashOperator(
        task_id='extract',
        bash_command='python /opt/airflow/scripts/load_to_staging.py',
    )

    # transform: process staging -> curated
    transform_task = BashOperator(
        task_id='transform',
        bash_command='python /opt/airflow/scripts/staging_to_curated.py',
    )

    # load: final checks / load to downstream systems
    load_task = BashOperator(
        task_id='load',
        bash_command='python /opt/airflow/scripts/test_connections.py',
    )

    extract_task >> transform_task >> load_task
