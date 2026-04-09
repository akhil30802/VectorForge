from datetime import datetime, timedelta
import logging
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.sensors.bash import BashSensor

"""
VectorForge Orchestration DAG
-----------------------------
This DAG represents the daily scheduled workflow for VectorForge.
1. It ingests new data into Redpanda.
2. It waits for the Redpanda queue to populate.
3. It triggers the PySpark batch job to process and embed chunks into ChromaDB.
"""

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
    schedule_interval='@daily',
    start_date=datetime(2023, 1, 1),
    catchup=False,
    tags=['finance', 'rag', 'pyspark'],
) as dag:

    # 1. Ingestion Task
    # Triggers the Python ingestion module to pull from APIs and push to Redpanda
    run_ingestion = BashOperator(
        task_id='run_api_ingestion',
        bash_command='cd /opt/airflow/dags/VectorForge && python -m src.vectorforge.ingestion.run_ingestion',
        # In a real deployed environment, the paths would be synced into the Airflow container
    )

    # 2. PySpark Processing Task
    # Consumes Redpanda Data, Cleans, Chunks, Embeds, and Upserts to ChromaDB
    run_spark_processing = BashOperator(
        task_id='run_pyspark_batch_embed',
        bash_command='cd /opt/airflow/dags/VectorForge && python -m src.vectorforge.processing.spark_jobs.batch_embed',
        # Usually, this might be a SparkSubmitOperator in production submitting to a YARN/K8s cluster
    )

    # Define the execution DAG order
    run_ingestion >> run_spark_processing
