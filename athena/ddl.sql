
CREATE DATABASE IF NOT EXISTS banking_dq;

-- Adjust S3 locations
CREATE EXTERNAL TABLE IF NOT EXISTS banking_dq.transactions_curated (
  transaction_id string,
  account_id string,
  customer_id string,
  txn_timestamp string,
  amount double,
  currency string,
  merchant_category string,
  status string
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
WITH SERDEPROPERTIES ('serialization.format' = ',', 'field.delim' = ',')
LOCATION 's3://your-bucket/curated/transactions/';

CREATE EXTERNAL TABLE IF NOT EXISTS banking_dq.transactions_quarantine (
  transaction_id string,
  account_id string,
  customer_id string,
  txn_timestamp string,
  amount double,
  currency string,
  merchant_category string,
  status string
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.lazy.LazySimpleSerDe'
WITH SERDEPROPERTIES ('serialization.format' = ',', 'field.delim' = ',')
LOCATION 's3://your-bucket/quarantine/transactions/';
