# Automated ingestion with Airflow

No file is uploaded by hand. Airflow (Cloud Composer) runs two workflows.

**Data note:** the live sales are *simulated*. A Cloud Run job imitates a store till,
using real products and countries from the historical dataset. The transfers are
real and automatic (machine to machine).

```mermaid
flowchart TD
    subgraph H["Workflow 1: retail_historical_load (on demand)"]
        U["UCI website"] --> F["Cloud Run: download and convert"] --> G1["Cloud Storage"]
        G1 --> S["Dataproc Serverless (PySpark)"] --> R1["BigQuery raw table"]
    end
    subgraph L["Workflow 2: retail_live_pipeline (every 15 min)"]
        T["Cloud Run: till simulator"] --> G2["Cloud Storage: live_landing/"]
        G2 --> R2["BigQuery live table"] --> C["Row check"]
    end
    R1 --> D["dbt build and tests"]
    C --> D
    D --> P["Power BI (DirectQuery)"]
```

## 1. Create the new project (your old one stays as it is)
1. Extract `Retail_Sales_Pipeline_Live.zip` to a new place.
2. On github.com create a new **public**, empty repository named `Retail_Sales_Pipeline_Live`
   (no README).
3. Open the new folder in VS Code and run in the terminal:

       git init
       git add -A
       git commit -m "Retail sales pipeline with Airflow and automated ingestion"
       git branch -M main
       git remote add origin https://github.com/PriyaKannan1/Retail_Sales_Pipeline_Live.git
       git push -u origin main

## 2. Deploy (in the browser, nothing to install)
Open https://console.cloud.google.com , select your project, open **Cloud Shell**:

    git clone https://github.com/PriyaKannan1/Retail_Sales_Pipeline_Live.git
    cd Retail_Sales_Pipeline_Live
    bash live/deploy.sh

Billing must be active. If it stops with an error, send Claude the last 30 lines.
It is safe to run again. Keep the Cloud Shell tab open while it runs.

If you already ran the earlier version of this script, delete the two old schedules:

    gcloud scheduler jobs delete retail-till-every-5-min --location us-central1
    gcloud scheduler jobs delete retail-dbt-every-15-min --location us-central1

## 3. Run the workflows
Open the Airflow web page (link printed at the end; also under Composer in the console).
New workflows can take a few minutes to appear.

1. **retail_historical_load**: click the play (trigger) button. Wait until all three
   boxes are green. This downloads the dataset and reloads the historical table.
2. **retail_live_pipeline**: switch it on. It then runs every 15 minutes by itself.

The historical workflow replaces `raw_retail_sales.csv` and the raw table with a fresh
copy of the same source data. Check that your total sales figure is unchanged afterwards.
Pause the live workflow if you ever run the historical one again.

## 4. Check the results
In Cloud Storage, new files appear in `live_landing/`. In BigQuery:

    SELECT data_source, COUNT(*) AS line_count
    FROM `banking-data-pipeline-517923.retail_analytics.fct_retail_sales`
    GROUP BY data_source;

## 5. Power BI
1. Click **Refresh** so the new `data_source` column appears.
2. On *Executive Overview*, add a page filter: `data_source` is `HISTORICAL`.
3. Get Data > Google BigQuery > `retail_analytics.live_sales` (DirectQuery).
4. New page **Live Sales**: cards for total sales (sum of `total_amount`), orders
   (distinct `invoice_id`) and latest `ingested_at`; sales by `invoice_date`; sales by
   `country`.
5. Format page > **Page refresh** > On, every 1 minute. Times are in UTC.

## 6. Control cost
Composer is charged for as long as the environment exists, even when idle.
Take your screenshots, and after the presentation delete it:

    gcloud composer environments delete retail-composer --location us-central1

Running `bash live/deploy.sh` creates it again. Its own storage bucket is left behind;
delete that in Cloud Storage if you no longer need it. Set a budget alert under
Billing > Budgets & alerts.

## 7. Demo (about 5 minutes)
1. Show the historical workflow's green run: no manual upload.
2. Show the live workflow graph, then trigger it.
3. Show the new file in `live_landing/`.
4. When the run is green, show the Live Sales page.
5. Open the dbt task and point out the Cloud Run job's test results.

## Questions you may get
- **Is this real data?** The history is a real public dataset. The live sales are
  simulated. A real till system would write files to the same folder in the same format.
- **How is it machine to machine?** The download job and the till write to Cloud Storage
  themselves, and Airflow starts every step.
- **Is it real time?** No, it is micro-batch: new sales every 15 minutes.
- **What if a step fails?** Airflow retries once, stops the later steps and shows the
  failed task in red.
- **What about duplicates in live data?** Staging keeps one row per `event_id`.
