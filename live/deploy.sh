#!/usr/bin/env bash
# Run in Google Cloud Shell, from the repository root:  bash live/deploy.sh
set -euo pipefail
export CLOUDSDK_CORE_DISABLE_PROMPTS=1

PROJECT_ID="${PROJECT_ID:-banking-data-pipeline-517923}"
REGION="${REGION:-us-central1}"
BUCKET="${BUCKET:-retail-sales-raw-517923}"
COMPOSER_ENV="${COMPOSER_ENV:-retail-composer}"
SA_NAME="retail-live-sa"
SA="${SA_NAME}@${PROJECT_ID}.iam.gserviceaccount.com"

gcloud config set project "$PROJECT_ID"
PROJECT_NUMBER=$(gcloud projects describe "$PROJECT_ID" --format='value(projectNumber)')
BQ_LOCATION=$(bq show --format=prettyjson "${PROJECT_ID}:retail_raw" \
  | python3 -c 'import json,sys; print(json.load(sys.stdin)["location"])')
echo "BigQuery location: $BQ_LOCATION   Region: $REGION"

echo "== 1. Enable services"
gcloud services enable run.googleapis.com cloudbuild.googleapis.com \
  artifactregistry.googleapis.com bigquery.googleapis.com \
  composer.googleapis.com dataproc.googleapis.com compute.googleapis.com

echo "== 2. Service account and permissions"
gcloud iam service-accounts describe "$SA" >/dev/null 2>&1 \
  || { gcloud iam service-accounts create "$SA_NAME"; sleep 20; }
grant() {
  gcloud projects add-iam-policy-binding "$PROJECT_ID" \
    --member="serviceAccount:$1" --role="$2" --condition=None >/dev/null
}
for role in roles/composer.worker roles/bigquery.jobUser roles/bigquery.dataEditor \
            roles/run.developer roles/dataproc.editor roles/dataproc.worker; do
  grant "$SA" "$role"
done
gcloud iam service-accounts add-iam-policy-binding "$SA" \
  --member="serviceAccount:$SA" --role=roles/iam.serviceAccountUser >/dev/null
gcloud storage buckets add-iam-policy-binding "gs://$BUCKET" \
  --member="serviceAccount:$SA" --role=roles/storage.objectAdmin >/dev/null
grant "${PROJECT_NUMBER}-compute@developer.gserviceaccount.com" roles/run.builder
grant "service-${PROJECT_NUMBER}@cloudcomposer-accounts.iam.gserviceaccount.com" \
  roles/composer.ServiceAgentV2Ext

echo "== 3. Live raw table and Spark script"
bq query --location="$BQ_LOCATION" --use_legacy_sql=false < live/live_table.sql
gcloud storage cp retail_sales_bigquery_load.py "gs://$BUCKET/scripts/"
# Dataproc Serverless needs this on the subnet it runs in
gcloud compute networks subnets update default --region "$REGION" \
  --enable-private-ip-google-access

echo "== 4. Cloud Run jobs"
deploy_job() {  # name, folder, memory, env vars
  gcloud run jobs deploy "$1" --source "$2" --region "$REGION" --service-account "$SA" \
    --max-retries 0 --memory "$3" --cpu 2 --task-timeout 1800 --set-env-vars "$4"
}
deploy_job retail-fetch live/fetch_dataset 4Gi "BUCKET=$BUCKET"
deploy_job retail-till live/till_simulator 1Gi "PROJECT_ID=$PROJECT_ID,BUCKET=$BUCKET"

BUILD_DIR=$(mktemp -d)
cp live/dbt_runner/Dockerfile live/dbt_runner/profiles.yml live/dbt_runner/run_dbt.sh "$BUILD_DIR"/
cp -r retail_sales_dbt "$BUILD_DIR"/
rm -rf "$BUILD_DIR"/retail_sales_dbt/{target,logs,dbt_packages}
deploy_job retail-dbt "$BUILD_DIR" 1Gi \
  "PROJECT_ID=$PROJECT_ID,BQ_LOCATION=$BQ_LOCATION,FULL_REFRESH=false"

echo "== 5. Airflow (Cloud Composer). Creating it can take around half an hour."
gcloud composer environments describe "$COMPOSER_ENV" --location "$REGION" >/dev/null 2>&1 \
  || gcloud composer environments create "$COMPOSER_ENV" --location "$REGION" \
       --image-version composer-3-airflow-2 --environment-size small \
       --service-account "$SA" \
       --env-variables "RETAIL_PROJECT=$PROJECT_ID,RETAIL_REGION=$REGION,RETAIL_BUCKET=$BUCKET,RETAIL_BQ_LOCATION=$BQ_LOCATION,RETAIL_SA=$SA"

echo "== 6. Upload the workflows"
gcloud composer environments storage dags import --environment "$COMPOSER_ENV" \
  --location "$REGION" --source dags/retail_pipelines.py

echo "Airflow web page:"
gcloud composer environments describe "$COMPOSER_ENV" --location "$REGION" \
  --format='value(config.airflowUri)'
