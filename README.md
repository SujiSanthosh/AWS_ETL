
# Banking ETL Data Validation + Step Functions Orchestration (Tutorial)

This repo shows:
1) A PySpark-based Data Validation framework (nulls, duplicates, FK checks, business rules)
2) Step Functions orchestrating a Glue ETL job and a Lambda that gates promotion based on DQ thresholds
3) Athena DDL to query curated/quarantine

## Local Run (no AWS required)
```
spark-submit glue_job/dq_etl_job.py   --transactions_path data/input/transactions.csv   --customers_path data/reference/customers.csv   --accounts_path data/reference/accounts.csv   --output_curated_path output/curated/transactions   --output_quarantine_path output/quarantine/transactions   --metrics_output_path output/metrics/transactions_metrics
```
Outputs go to `output/`.

## AWS Wiring
- Create Glue job `banking-dq-etl` with the script `glue_job/dq_etl_job.py`.
- Use S3 prefixes for curated/quarantine/metrics.
- Deploy Lambda `evaluate-dq-metrics` (code in `lambda/evaluate_metrics.py`) with IAM permissions to read metrics file.
- Create Step Functions from `step_functions/state_machine.json`. Replace ARNs and topic.

## Business Rules implemented
- amount > 0
- currency in (INR, USD, EUR, GBP)
- merchant_category in known list
- status in (SUCCESS, PENDING, FAILED)
