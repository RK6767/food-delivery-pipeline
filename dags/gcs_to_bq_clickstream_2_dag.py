from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from datetime import datetime

# ==============================
# CONFIGURATION
# ==============================

PROJECT_ID = "project-df0c2149-ac36-4b97-90d"
DATASET_ID = "food_delivery_dataset"
TABLE_ID = "bronze_table"

BUCKET_NAME = "food_delivery1"
SOURCE_PREFIX = "orders/"
ARCHIVE_PREFIX = "archive/"

# ==============================
# CHECK IF FILES EXIST
# ==============================

def check_for_files():
    hook = GCSHook()
    files = hook.list(bucket_name=BUCKET_NAME, prefix=SOURCE_PREFIX)

    if not files:
        print("No files found in source folder.")
        return False

    print(f"Found {len(files)} files.")
    return True

# ==============================
# MOVE FILES TO ARCHIVE
# ==============================

def move_files_to_archive():
    hook = GCSHook()
    files = hook.list(bucket_name=BUCKET_NAME, prefix=SOURCE_PREFIX)

    if not files:
        print("No files to move.")
        return

    for file in files:
        destination_object = file.replace(SOURCE_PREFIX, ARCHIVE_PREFIX)

        hook.copy(
            source_bucket=BUCKET_NAME,
            source_object=file,
            destination_bucket=BUCKET_NAME,
            destination_object=destination_object
        )

        hook.delete(
            bucket_name=BUCKET_NAME,
            object_name=file
        )

    print("Files moved to archive successfully.")

# ==============================
# DAG DEFINITION
# ==============================

with DAG(
    dag_id="clickstream_gcs_to_bigquery_bronze",
    start_date=datetime(2024, 1, 1),
    schedule_interval="@hourly",
    catchup=False,
    default_args={"retries": 1},
    tags=["clickstream", "bronze"],
) as dag:

    check_files = ShortCircuitOperator(
        task_id="check_for_files",
        python_callable=check_for_files,
    )

    load_to_bq = GCSToBigQueryOperator(
        task_id="load_to_bigquery",
        bucket=BUCKET_NAME,
        source_objects=[f"{SOURCE_PREFIX}*.json"],
        destination_project_dataset_table=f"{PROJECT_ID}.{DATASET_ID}.{TABLE_ID}",
        source_format="NEWLINE_DELIMITED_JSON",
        write_disposition="WRITE_APPEND",
        create_disposition="CREATE_IF_NEEDED",
        autodetect=True,
    )

    archive_files = PythonOperator(
        task_id="move_files_to_archive",
        python_callable=move_files_to_archive,
    )

    trigger_silver_gold = TriggerDagRunOperator(
        task_id="trigger_silver_gold_pipeline",
        trigger_dag_id="clickstream_silver_gold_pipeline_v2",
        wait_for_completion=False,
    )

    check_files >> load_to_bq >> archive_files >> trigger_silver_gold