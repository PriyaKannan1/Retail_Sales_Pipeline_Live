CREATE TABLE IF NOT EXISTS `retail_raw.live_transactions` (
  event_id STRING,
  Invoice STRING,
  StockCode STRING,
  Description STRING,
  Quantity INT64,
  InvoiceDate TIMESTAMP,
  Price FLOAT64,
  CustomerID INT64,
  Country STRING,
  batch_id STRING,
  publish_time TIMESTAMP
)
PARTITION BY DATE(publish_time);

ALTER TABLE `retail_raw.live_transactions` ADD COLUMN IF NOT EXISTS batch_id STRING;
