FROM python:3.12-slim
WORKDIR /app
RUN pip install --no-cache-dir dbt-bigquery==1.12.5
COPY retail_sales_dbt ./retail_sales_dbt
COPY profiles.yml ./profiles/profiles.yml
COPY run_dbt.sh .
CMD ["sh", "run_dbt.sh"]
