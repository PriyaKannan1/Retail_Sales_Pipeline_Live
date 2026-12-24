"""Simulated store till.

Each run creates a few new invoices from real products in the historical data
and drops them as one file into Cloud Storage, one JSON line per invoice line. The data is SIMULATED:
it imitates a point-of-sale system sending sales machine to machine.
"""
import json
import os
import random
import uuid
from datetime import datetime, timezone

PRODUCT_SQL = """
SELECT CAST(StockCode AS STRING) AS stock_code,
       ANY_VALUE(Description) AS description,
       APPROX_QUANTILES(Price, 2)[OFFSET(1)] AS price
FROM `{project}.retail_raw.raw_retail_sales`
WHERE REGEXP_CONTAINS(CAST(StockCode AS STRING), r'^[0-9]{{5}}')
  AND Price > 0 AND Quantity > 0 AND Description IS NOT NULL
GROUP BY stock_code
ORDER BY COUNT(*) DESC
LIMIT 500
"""

COUNTRY_SQL = """
SELECT Country AS country, COUNT(*) AS line_count
FROM `{project}.retail_raw.raw_retail_sales`
GROUP BY country
"""


def build_invoice(products, countries, weights, now):
    """Return the message lines for one invoice."""
    cancelled = random.random() < 0.03
    number = str(uuid.uuid4().int)[:10]
    invoice = ("C" if cancelled else "L") + number
    country = random.choices(countries, weights=weights)[0]
    # Some shoppers are anonymous, as in the historical data.
    customer_id = None if random.random() < 0.2 else random.randint(12346, 18287)

    lines = []
    for product in random.sample(products, min(random.randint(1, 8), len(products))):
        quantity = random.randint(1, 12)
        lines.append({
            "event_id": str(uuid.uuid4()),
            "Invoice": invoice,
            "StockCode": product["stock_code"],
            "Description": product["description"],
            "Quantity": -quantity if cancelled else quantity,
            "InvoiceDate": now.strftime("%Y-%m-%d %H:%M:%S"),
            "Price": round(float(product["price"]), 2),
            "CustomerID": customer_id,
            "Country": country,
        })
    return lines


def main():
    from google.cloud import bigquery, storage

    project = os.environ["PROJECT_ID"]
    bucket = os.environ["BUCKET"]
    # Airflow passes the batch id, so it knows which file to load
    batch_id = os.environ.get("BATCH_ID") or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    invoice_count = int(os.environ.get("INVOICES_PER_RUN", "30"))

    bq = bigquery.Client(project=project)
    products = [dict(r) for r in bq.query(PRODUCT_SQL.format(project=project)).result()]
    country_rows = list(bq.query(COUNTRY_SQL.format(project=project)).result())
    if not products or not country_rows:
        raise RuntimeError("No products or countries found in the raw table.")
    countries = [r["country"] for r in country_rows]
    weights = [r["line_count"] for r in country_rows]

    now = datetime.now(timezone.utc)

    lines = []
    for _ in range(invoice_count):
        lines.extend(build_invoice(products, countries, weights, now))
    for line in lines:
        line["batch_id"] = batch_id
        line["publish_time"] = now.strftime("%Y-%m-%d %H:%M:%S.%f")

    path = f"live_landing/{batch_id}.json"
    body = "\n".join(json.dumps(line) for line in lines)
    storage.Client(project=project).bucket(bucket).blob(path).upload_from_string(body)

    print(f"Wrote {len(lines)} lines to gs://{bucket}/{path}")


if __name__ == "__main__":
    main()
