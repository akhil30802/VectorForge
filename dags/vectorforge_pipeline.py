import os
from datetime import timedelta
import pendulum
import logging
from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator

"""
VectorForge Orchestration DAG
-----------------------------
This DAG represents the daily scheduled workflow for VectorForge.
1. It ingests new data into Redpanda.
2. It waits for the Redpanda queue to populate.
3. It triggers the PySpark batch job to process and embed chunks into ChromaDB.
"""

# Hardcode IST time zone for the DAG
ist = pendulum.timezone("Asia/Kolkata")

# Dynamically resolve the absolute path to the VectorForge root directory
PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

default_args = {
    'owner': 'data_engineering',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    'vectorforge_daily_pipeline',
    default_args=default_args,
    description='Daily ingestion and embedding pipeline for VectorForge financial data',
    schedule='@daily',
    # Airflow best practice: Always use a static datetime for start_date to prevent DAG version bloat
    start_date=pendulum.datetime(2026, 4, 8, tz=ist),
    catchup=False,
    tags=['finance', 'rag', 'pyspark'],
) as dag:

    # 1. Ingestion Task
    run_ingestion = BashOperator(
        task_id='run_api_ingestion',
        bash_command=f'cd "{PROJECT_ROOT}" && .venv/bin/python -m src.vectorforge.ingestion.run_ingestion',
    )

    # 2. PySpark Processing Task
    run_spark_processing = BashOperator(
        task_id='run_pyspark_batch_embed',
        bash_command=f'cd "{PROJECT_ROOT}" && .venv/bin/python -m src.vectorforge.processing.spark_jobs.batch_embed',
    )

    # Define the execution DAG order
    run_ingestion >> run_spark_processing
