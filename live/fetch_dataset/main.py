"""Fetch the Online Retail II dataset from UCI and put it in Cloud Storage.

This replaces the manual upload: one system downloads from another, combines both
worksheets into one CSV and writes it to Cloud Storage.
"""
import io
import os
import tempfile
import zipfile

import pandas as pd
import requests

DEFAULT_URL = "https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip"


def excel_to_csv(zip_bytes, csv_path):
    """Combine both worksheets of the workbook inside the zip into one CSV."""
    with zipfile.ZipFile(io.BytesIO(zip_bytes)) as archive:
        name = next(n for n in archive.namelist() if n.endswith(".xlsx"))
        sheets = pd.read_excel(io.BytesIO(archive.read(name)), sheet_name=None)
    combined = pd.concat(sheets.values(), ignore_index=True)
    combined.to_csv(csv_path, index=False)
    return len(combined)


def main():
    from google.cloud import storage

    bucket = os.environ["BUCKET"]
    url = os.environ.get("SOURCE_URL", DEFAULT_URL)

    response = requests.get(url, timeout=600)
    response.raise_for_status()

    with tempfile.TemporaryDirectory() as folder:
        csv_path = os.path.join(folder, "raw_retail_sales.csv")
        rows = excel_to_csv(response.content, csv_path)
        # Never overwrite the good file with a partial download
        if rows < 1_000_000:
            raise RuntimeError(f"Expected over 1,000,000 rows, got {rows}")
        storage.Client().bucket(bucket).blob("raw_retail_sales.csv").upload_from_filename(csv_path)

    print(f"Uploaded {rows} rows to gs://{bucket}/raw_retail_sales.csv")


if __name__ == "__main__":
    main()
