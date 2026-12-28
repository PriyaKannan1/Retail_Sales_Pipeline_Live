
# Retail Sales Intelligence – End-to-End Data Engineering Pipeline

## 1. Project Overview

This project is an end-to-end retail sales pipeline on Google Cloud. Apache Airflow (Cloud Composer) runs it with no manual file uploads.

It has two workflows:

| Workflow | When it runs | What it does |
|---|---|---|
| `retail_historical_load` | On demand | Downloads the Online Retail II dataset (Dec 2009 to Dec 2011), stores it in Cloud Storage, loads it with Dataproc Serverless, then runs dbt |
| `retail_live_pipeline` | Every 15 minutes | A till simulator writes new sales to Cloud Storage, Airflow loads them into BigQuery, checks that rows arrived, then runs dbt |

**Note:** the live sales are simulated. They use real products and countries from the historical dataset to imitate a store system.

## 2. Business Objectives

- Build a scalable cloud-based data pipeline.
- Extract and ingest historical retail transaction data.
- Identify and handle data quality issues.
- Transform raw data into structured analytical models.
- Classify sales, returns, cancellations, and invalid transactions.
- Develop daily, country-level, and product-level sales aggregations.
- Implement automated data quality tests.
- Validate data accuracy through SQL reconciliation.
- Deliver an interactive dashboard for business decision-making.

## 3. Technology Stack

| Technology | Purpose |
|---|---|
| Python | Data extraction and preprocessing |
| Pandas | Excel and CSV data processing |
| PySpark | Distributed data processing |
| Apache Airflow (Cloud Composer) | Workflow orchestration |
| Cloud Run jobs | Dataset download, till simulator, dbt runs |
| Google Cloud Storage | Raw data storage |
| Google Cloud Dataproc | Serverless Spark processing |
| Google BigQuery | Cloud data warehouse |
| dbt | Data transformation, modeling, testing and documentation |
| SQL | Data analysis and reconciliation |
| Power BI | Business intelligence and visualization |
| DAX | Business KPI calculations |
| Visual Studio Code | Development environment |

## 4. End-to-End Architecture

```mermaid
flowchart TD
    subgraph H["retail_historical_load"]
        U["UCI website"] --> F["Cloud Run: download and convert"] --> G1["Cloud Storage"]
        G1 --> S["Dataproc Serverless / PySpark"] --> R1["BigQuery raw table"]
    end
    subgraph L["retail_live_pipeline"]
        T["Cloud Run: till simulator"] --> G2["Cloud Storage: live_landing/"]
        G2 --> R2["BigQuery live table"] --> C["Row check"]
    end
    R1 --> D["dbt: staging, fact, aggregates, tests"]
    C --> D
    D --> P["Power BI (DirectQuery)"]
```

Setup, run and cost instructions are in [LIVE_PIPELINE.md](LIVE_PIPELINE.md).

## 5. Dataset

**Source:** Online Retail II Dataset — UCI Machine Learning Repository

**Dataset URL:** https://archive.ics.uci.edu/dataset/502/online+retail+ii

**Dataset Citation:** Chen, D. (2012). Online Retail II [Dataset]. UCI Machine Learning Repository. https://doi.org/10.24432/C5CG6D

**License:** [Creative Commons Attribution 4.0 International (CC BY 4.0)](https://creativecommons.org/licenses/by/4.0/)

The original dataset was converted into CSV format, processed, transformed, and aggregated for this data engineering and analytics project.

### Dataset Download

The Airflow workflow `retail_historical_load` downloads the dataset from UCI, converts it to CSV and uploads it to Cloud Storage. The data files are not stored in GitHub.

Data includes:

- Invoice identifiers
- Product identifiers
- Product descriptions
- Transaction quantities
- Invoice dates
- Unit prices
- Customer identifiers
- Countries

Dataset statistics:

- Raw transaction records: 1,067,371
- Valid sales transaction lines: 1,041,670
- Reporting period: December 1, 2009 to December 9, 2011
- Raw CSV file size: approximately 95.9 MB

## 6. Data Extraction and Ingestion

The dataset is downloaded and converted automatically by a Cloud Run job started by Airflow.

The job converts the Excel file to CSV and writes it to Google Cloud Storage.

Cloud Storage bucket:

retail-sales-raw-517923

Dataproc Serverless then runs `retail_sales_bigquery_load.py` to load the CSV into BigQuery. Simulated live sales are written to `live_landing/` and loaded by Airflow.

## 7. BigQuery Data Warehouse

The warehouse is organized into two primary datasets.

### Raw Layer: retail_raw

- raw_retail_sales

The raw layer stores the ingested transactional data and provides the source for downstream transformations.

### Analytics Layer: retail_analytics

- stg_retail_sales
- fct_retail_sales
- live_sales
- agg_daily_sales
- agg_country_sales
- agg_product_sales

The analytics layer provides structured datasets for reporting, validation, and business intelligence.

## 8. dbt Data Transformation and Modeling

### Staging Model

stg_retail_sales

Responsibilities:

- Standardize column names.
- Convert fields into appropriate data types.
- Prepare transaction dates.
- Calculate transaction amounts.
- Prepare data for downstream analytical processing.

### Fact Model

fct_retail_sales

Responsibilities:

- Maintain transaction-level analytical records.
- Classify transaction types.
- Distinguish valid sales from returns, cancellations, and invalid transactions.
- Support customer and sales analysis.

### Aggregation Models

agg_daily_sales:

- Daily sales performance.
- Daily transaction volumes.
- Daily units sold.

agg_country_sales:

- Country-level sales performance.
- Geographic sales distribution.
- Country-level transaction volumes.

agg_product_sales:

- Product-level sales performance.
- Product sales rankings.
- Product-level transaction volumes.

## 9. Data Quality and Automated Testing

Data quality checks were implemented using dbt generic and singular tests.

Generic tests include:

- Not-null validation.
- Uniqueness validation.
- Accepted-value validation where configured.

Custom singular tests:

- assert_total_amount.sql
- assert_transaction_classification.sql
- assert_sales_reconciliation.sql

These tests validate transaction amount calculations, transaction classification logic, and reconciliation between fact and aggregation models.

### Test Execution Results

| Metric | Result |
|---|---:|
| Generic tests | 19 |
| Custom singular tests | 3 |
| Total tests | 22 |
| Passed | 22 |
| Warnings | 0 |
| Errors | 0 |
| Skipped | 0 |

All 22 dbt data tests passed in the original historical build. The automated version adds tests for the `data_source` and `line_id` columns.

## 10. Data Reconciliation and Validation

The figures in this section and section 12 were validated on the historical data only. Filter `data_source = 'HISTORICAL'` to compare against them.

SQL validation queries were developed in BigQuery to verify data accuracy and consistency across the pipeline.

Validation activities include:

- Source-to-target row count reconciliation.
- Data quality assessment.
- Detailed data profiling.
- Transaction amount validation.
- Return and cancellation classification.
- Customer status validation.
- Daily sales aggregation reconciliation.
- Country sales aggregation reconciliation.
- Product sales aggregation reconciliation.
- Power BI KPI reconciliation.
- Filtered dashboard KPI validation.

### Aggregation Reconciliation Results

| Data Layer | Transaction Lines | Units Sold | Total Sales (GBP) |
|---|---:|---:|---:|
| Fact Table | 1,041,670 | 11,420,305 | 20,972,594.568 |
| Daily Aggregation | 1,041,670 | 11,420,305 | 20,972,594.568 |
| Country Aggregation | 1,041,670 | 11,420,305 | 20,972,594.568 |
| Product Aggregation | 1,041,670 | 11,420,305 | 20,972,594.568 |

All three aggregation models reconciled successfully against the valid sales records in the fact table.

## 11. Data Lineage and Documentation

dbt documentation was generated to visualize dependencies between source tables, staging models, fact models, aggregation models, and custom tests.

Commands:

    dbt docs generate
    dbt docs serve

The lineage graph provides visibility into model dependencies and supports troubleshooting, maintainability, and impact analysis.

## 12. Power BI Dashboard

Dashboard: Retail Sales Intelligence Dashboard

Page: Executive Overview

Power BI was connected to BigQuery using DirectQuery.

Dashboard features:

- Six business KPI cards.
- Daily sales trend visualization.
- Top 10 countries by sales.
- Top 10 products by sales.
- Interactive date range slicer.
- Interactive country slicer.
- Cross-visual interactions.

### Business KPIs

| KPI | Validated Result |
|---|---:|
| Total Sales | GBP 20,972,594.57 |
| Total Units Sold | 11,420,305 |
| Total Transaction Lines | 1,041,670 |
| Total Orders | 40,077 |
| Unique Customers | 5,878 |
| Average Order Value | GBP 523.31 |

All six dashboard KPIs matched the corresponding BigQuery SQL validation results at the displayed precision.

### Filtered KPI Validation

Country: Germany

Date Range: January 1, 2011 to December 9, 2011

| KPI | Validated Result |
|---|---:|
| Total Sales | GBP 213,626.00 |
| Total Units Sold | 112,384 |
| Total Transaction Lines | 8,528 |
| Total Orders | 427 |
| Unique Customers | 93 |
| Average Order Value | GBP 500.30 |

The filtered dashboard results matched the corresponding BigQuery validation query at the displayed precision.

## 13. Key Business Insights

- The United Kingdom is the largest contributing market by sales.
- Sales activity demonstrates noticeable peaks during certain periods of the year.
- Revenue is concentrated among several high-performing product categories and transaction descriptions.
- Country-level analysis enables comparison of geographic sales performance.
- Interactive filtering allows business users to investigate specific markets and reporting periods.

## 14. Project Structure

    dags/retail_pipelines.py       Airflow workflows
    live/deploy.sh                 Cloud setup script
    live/fetch_dataset/            Downloads the dataset to Cloud Storage
    live/till_simulator/           Creates simulated sales
    live/dbt_runner/               Runs dbt on Cloud Run
    live/live_table.sql            Live raw table definition
    retail_sales_dbt/              dbt models and tests
    retail_sales_bigquery_load.py  PySpark load job used by Airflow
    extract_data.py                Original local extraction (exploration)
    transform_data.py              Original local profiling and cleaning (exploration)
    retail_sales_ingestion.py      Original Spark read test
    Screenshots/

## 15. Pipeline Execution

1. Run `bash live/deploy.sh` in Google Cloud Shell.
2. In Airflow, trigger `retail_historical_load` once.
3. Switch on `retail_live_pipeline`.
4. Connect Power BI to the `retail_analytics` dataset.

See [LIVE_PIPELINE.md](LIVE_PIPELINE.md) for details.

## 16. Limitations and Future Enhancements

- Live sales are simulated, not from a real store system.
- Live data arrives in 15-minute batches, not as a stream.
- The cloud pipeline does not remove duplicate rows from the source data. `transform_data.py` does this locally only, so sales totals include duplicates.
- Top product results include non-product lines such as "Manual" and postage charges.
- Future work: deduplication in dbt, failure alerts, CI/CD and incremental aggregate models.

The sales KPIs cover transactions classified as valid sales, not net revenue after returns.

## 17. Conclusion

This project demonstrates the implementation of an end-to-end cloud data engineering and business intelligence solution, covering data extraction, distributed processing, cloud storage, data warehousing, SQL transformations, automated testing, data reconciliation, lineage documentation, and interactive reporting.

The solution processed more than one million raw transaction records, successfully passed 22 automated data quality tests, reconciled analytical aggregations, and delivered validated business KPIs through Power BI.

## Power BI Report Access

The `Retail_Sales_Intelligence.pbix` file contains the interactive retail sales dashboard developed using Power BI Desktop.

The report connects to Google BigQuery using DirectQuery mode. Accessing live data requires appropriate Google Cloud authentication and permissions to the underlying BigQuery datasets.

For reviewers without Google Cloud access, dashboard screenshots and SQL reconciliation results are provided in the `Screenshots` folder to demonstrate the reporting functionality and validated business metrics.

No authentication credentials are included in the project submission.

## Author

Priyadharshini Kannan

Retail Sales Intelligence – Data Engineering and Analytics Project
