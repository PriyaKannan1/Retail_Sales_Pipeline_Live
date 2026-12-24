#!/bin/sh
set -e
EXTRA=""
if [ "$FULL_REFRESH" = "true" ]; then EXTRA="--full-refresh"; fi
# "dbt build" runs the models and the tests; a failed test fails the job.
dbt build $EXTRA --project-dir retail_sales_dbt --profiles-dir profiles
