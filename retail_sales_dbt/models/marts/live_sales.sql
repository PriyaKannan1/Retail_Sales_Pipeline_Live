{{ config(materialized='view') }}

-- A view, so Power BI sees new sales without waiting for the next dbt run.
SELECT
    line_id,
    invoice_id,
    product_id,
    product_description,
    customer_id,
    country,
    quantity,
    unit_price,
    total_amount,
    invoice_date,
    ingested_at

FROM {{ ref('stg_retail_sales') }}

WHERE data_source = 'LIVE'
  AND quantity > 0
  AND unit_price > 0
  AND UPPER(invoice_id) NOT LIKE 'C%'
