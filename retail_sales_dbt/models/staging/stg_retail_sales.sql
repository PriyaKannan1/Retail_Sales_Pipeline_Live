{{ config(materialized='view') }}

WITH historical AS (

    SELECT
        CAST(NULL AS STRING) AS line_id,
        'HISTORICAL' AS data_source,
        CAST(NULL AS TIMESTAMP) AS ingested_at,
        TRIM(CAST(Invoice AS STRING)) AS invoice_id,
        TRIM(CAST(StockCode AS STRING)) AS product_id,
        TRIM(Description) AS product_description,
        CAST(Quantity AS INT64) AS quantity,
        CAST(InvoiceDate AS TIMESTAMP) AS invoice_date,
        CAST(Price AS NUMERIC) AS unit_price,
        CAST(CustomerID AS INT64) AS customer_id,
        TRIM(Country) AS country
    FROM {{ source('retail_raw', 'raw_retail_sales') }}

),

live AS (

    SELECT
        event_id AS line_id,
        'LIVE' AS data_source,
        publish_time AS ingested_at,
        TRIM(Invoice) AS invoice_id,
        TRIM(StockCode) AS product_id,
        TRIM(Description) AS product_description,
        Quantity AS quantity,
        InvoiceDate AS invoice_date,
        CAST(Price AS NUMERIC) AS unit_price,
        CustomerID AS customer_id,
        TRIM(Country) AS country
    FROM {{ source('retail_raw', 'live_transactions') }}
    WHERE TRUE
    -- A file could be loaded twice on a retry, so keep one copy of each line
    QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY publish_time) = 1

),

combined AS (

    SELECT * FROM historical
    UNION ALL
    SELECT * FROM live

)

SELECT
    *,
    quantity * unit_price AS total_amount
FROM combined
