from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime

PROJECT_ID = "project-df0c2149-ac36-4b97-90d"
BRONZE_DATASET = "food_delivery_dataset"
SILVER_DATASET = "silver_data"
GOLD_DATASET = "gold_data"
LOCATION = "US"

default_args = {
    "retries": 1,
}

with DAG(
    dag_id="clickstream_silver_gold_pipeline_v2",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    template_searchpath=["/home/airflow/gcs/dags/sql"],
    tags=["clickstream", "silver", "gold"],
) as dag:

    start = EmptyOperator(task_id="start")

    silver_layer = BigQueryInsertJobOperator(
        task_id="run_silver_layer",
        configuration={
            "query": {
                "query": "{% include 'silver_layer.sql' %}",
                "useLegacySql": False,
                "priority": "BATCH",
            }
        },
        location=LOCATION,
        params={
            "project_id": PROJECT_ID,
            "bronze_dataset": BRONZE_DATASET,
            "silver_dataset": SILVER_DATASET,
        },
    )

    gold_layer = BigQueryInsertJobOperator(
        task_id="run_gold_layer",
        configuration={
            "query": {
                "query": "{% include 'gold_layer.sql' %}",
                "useLegacySql": False,
                "priority": "BATCH",
            }
        },
        location=LOCATION,
        params={
            "project_id": PROJECT_ID,
            "silver_dataset": SILVER_DATASET,
            "gold_dataset": GOLD_DATASET,
        },
    )

    end = EmptyOperator(task_id="end")

    start >> silver_layer >> gold_layer >> end