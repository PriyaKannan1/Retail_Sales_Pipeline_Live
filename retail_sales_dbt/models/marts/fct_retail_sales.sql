{{ config(
    materialized='incremental',
    incremental_strategy='merge',
    unique_key='line_id',
    partition_by={'field': 'sales_date', 'data_type': 'date'},
    cluster_by=['data_source']
) }}

SELECT
    line_id,
    data_source,
    ingested_at,
    invoice_id,
    product_id,
    product_description,
    customer_id,
    invoice_date,
    DATE(invoice_date) AS sales_date,
    country,
    quantity,
    unit_price,
    total_amount,

    CASE
        WHEN invoice_id IS NULL
            OR quantity IS NULL
            OR unit_price IS NULL
            OR unit_price <= 0
            OR quantity = 0
            THEN 'INVALID'
        WHEN UPPER(invoice_id) LIKE 'C%'
            THEN 'CANCELLED'
        WHEN quantity < 0
            THEN 'RETURN'
        ELSE 'SALE'
    END AS transaction_type,

    CASE
        WHEN customer_id IS NULL
            THEN 'UNKNOWN'
        ELSE 'IDENTIFIED'
    END AS customer_status

FROM {{ ref('stg_retail_sales') }}

{% if is_incremental() %}
-- Only look at recent live rows. The 24 hour overlap catches late messages,
-- and the merge on line_id stops them being counted twice.
WHERE data_source = 'LIVE'
  AND ingested_at >= (
      SELECT COALESCE(
          TIMESTAMP_SUB(MAX(ingested_at), INTERVAL 24 HOUR),
          TIMESTAMP '1970-01-01'
      )
      FROM {{ this }}
  )
{% endif %}
