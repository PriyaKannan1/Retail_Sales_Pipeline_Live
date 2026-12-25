"""Two Airflow workflows for the retail pipeline.

retail_historical_load  (run by hand once)
    UCI website -> Cloud Storage -> Dataproc Serverless -> BigQuery -> dbt
retail_live_pipeline    (every 15 minutes)
    till simulator -> Cloud Storage -> BigQuery -> row check -> dbt
"""
import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryCheckOperator,
    BigQueryInsertJobOperator,
)
from airflow.providers.google.cloud.operators.cloud_run import CloudRunExecuteJobOperator
from airflow.providers.google.cloud.operators.dataproc import DataprocCreateBatchOperator

PROJECT = os.environ.get("RETAIL_PROJECT", "banking-data-pipeline-517923")
REGION = os.environ.get("RETAIL_REGION", "us-central1")
BUCKET = os.environ.get("RETAIL_BUCKET", "retail-sales-raw-517923")
BQ_LOCATION = os.environ.get("RETAIL_BQ_LOCATION", "US")
SERVICE_ACCOUNT = os.environ.get(
    "RETAIL_SA", f"retail-live-sa@{PROJECT}.iam.gserviceaccount.com"
)

DEFAULTS = {"retries": 1, "retry_delay": timedelta(minutes=2)}


def cloud_run(task_id, job, **env):
    """Run a Cloud Run job and wait for it; a failed job fails the task."""
    overrides = None
    if env:
        overrides = {
            "container_overrides": [
                {"env": [{"name": k, "value": v} for k, v in env.items()]}
            ]
        }
    return CloudRunExecuteJobOperator(
        task_id=task_id,
        project_id=PROJECT,
        region=REGION,
        job_name=job,
        overrides=overrides,
    )


with DAG(
    dag_id="retail_historical_load",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULTS,
    is_paused_upon_creation=False,
) as historical:
    fetch = cloud_run("download_dataset_to_gcs", "retail-fetch")

    spark_load = DataprocCreateBatchOperator(
        task_id="dataproc_load_to_bigquery",
        project_id=PROJECT,
        region=REGION,
        batch_id="retail-hist-{{ ts_nodash | lower }}-{{ ti.try_number }}",
        batch={
            "pyspark_batch": {
                "main_python_file_uri": f"gs://{BUCKET}/scripts/retail_sales_bigquery_load.py"
            },
            "environment_config": {
                "execution_config": {"service_account": SERVICE_ACCOUNT}
            },
        },
    )

    rebuild = cloud_run("dbt_build_and_test", "retail-dbt", FULL_REFRESH="true")

    fetch >> spark_load >> rebuild


with DAG(
    dag_id="retail_live_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule="*/15 * * * *",
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULTS,
    is_paused_upon_creation=True,
) as live:
    till = cloud_run("till_sends_sales_to_gcs", "retail-till", BATCH_ID="{{ ts_nodash }}")

    load = BigQueryInsertJobOperator(
        task_id="load_gcs_file_to_bigquery",
        project_id=PROJECT,
        location=BQ_LOCATION,
        configuration={
            "load": {
                "sourceUris": [f"gs://{BUCKET}/live_landing/{{{{ ts_nodash }}}}.json"],
                "destinationTable": {
                    "projectId": PROJECT,
                    "datasetId": "retail_raw",
                    "tableId": "live_transactions",
                },
                "sourceFormat": "NEWLINE_DELIMITED_JSON",
                "createDisposition": "CREATE_NEVER",
                "writeDisposition": "WRITE_APPEND",
            }
        },
    )

    # The file name ends in ".json", which Airflow would otherwise try to open
    # as a local template file. Only fill in {{ ... }} inside the text.
    load.template_ext = ()

    check = BigQueryCheckOperator(
        task_id="check_new_rows_arrived",
        location=BQ_LOCATION,
        use_legacy_sql=False,
        sql=f"""
            SELECT COUNT(*) > 0
            FROM `{PROJECT}.retail_raw.live_transactions`
            WHERE batch_id = '{{{{ ts_nodash }}}}'
        """,
    )

    transform = cloud_run("dbt_build_and_test", "retail-dbt")

    till >> load >> check >> transform
