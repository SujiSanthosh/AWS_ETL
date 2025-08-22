
# PySpark Glue Job for Data Validation + ETL
# Run locally with spark-submit (see README)
import sys, json, argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.window import Window
from datetime import datetime

def load_csv(spark, path):
    return spark.read.option("header","true").option("inferSchema","true").csv(path)

def compute_null_violations(df, columns):
    total = df.count()
    null_rows = None
    metrics = {}
    for c in columns:
        bad = df.filter(F.col(c).isNull() | (F.col(c) == ""))
        cnt = bad.count()
        metrics[f"null_count__{c}"] = cnt
        null_rows = bad if null_rows is None else null_rows.unionByName(bad)
    null_rows = null_rows.dropDuplicates() if null_rows is not None else df.limit(0)
    metrics["null_rate_overall"] = sum(v for k,v in metrics.items() if k.startswith("null_count__"))/max(total,1)
    return metrics, null_rows

def compute_duplicates(df, keys):
    w = Window.partitionBy(*keys).orderBy(F.lit(1))
    dup_df = df.withColumn("_rn", F.row_number().over(w)).filter(F.col("_rn") > 1).drop("_rn")
    dup_count = dup_df.count()
    rate = dup_count / max(df.count(),1)
    return {"duplicate_count": dup_count, "duplicate_rate": rate}, dup_df

def check_fk(txn_df, ref_df, left_col, right_col, label):
    viol = txn_df.join(ref_df.select(right_col).dropDuplicates(),
                       txn_df[left_col] == ref_df[right_col], "left_anti")
    cnt = viol.count()
    rate = cnt / max(txn_df.count(),1)
    return {f"fk_violation_count__{label}": cnt, f"fk_violation_rate__{label}": rate}, viol

def apply_business_rules(df):
    rules = {
        "amount_positive": F.col("amount") > 0,
        "currency_allowed": F.col("currency").isin("INR","USD","EUR","GBP"),
        "merchant_category_known": F.col("merchant_category").isin("GROCERY","RESTAURANT","ELECTRONICS","PHARMACY","TRAVEL"),
        "status_valid": F.col("status").isin("SUCCESS","PENDING","FAILED")
    }
    total = df.count()
    viol = None
    metrics = {}
    for name, cond in rules.items():
        bad = df.filter(~cond)
        cnt = bad.count()
        metrics[f"br_violation_count__{name}"] = cnt
        viol = bad if viol is None else viol.unionByName(bad)
    viol = viol.dropDuplicates() if viol is not None else df.limit(0)
    metrics["br_violation_rate_overall"] = sum(v for k,v in metrics.items() if k.startswith("br_violation_count__"))/max(total,1)
    return metrics, viol

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--transactions_path", required=True)
    p.add_argument("--customers_path", required=True)
    p.add_argument("--accounts_path", required=True)
    p.add_argument("--output_curated_path", required=True)
    p.add_argument("--output_quarantine_path", required=True)
    p.add_argument("--metrics_output_path", required=True)
    args = p.parse_args()

    spark = SparkSession.builder.appName("BankingDQETL").getOrCreate()

    txn = load_csv(spark, args.transactions_path)
    customers = load_csv(spark, args.customers_path)
    accounts = load_csv(spark, args.accounts_path)

    null_m, null_rows = compute_null_violations(txn, ["transaction_id","account_id","customer_id","txn_timestamp","amount","currency","status"])
    dup_m, dup_rows = compute_duplicates(txn, ["transaction_id","txn_timestamp"])
    fk_m1, fk_rows1 = check_fk(txn, accounts, "account_id", "account_id", "txn_account_fk")
    fk_m2, fk_rows2 = check_fk(txn, customers, "customer_id", "customer_id", "txn_customer_fk")
    fk_m = {**fk_m1, **fk_m2}
    fk_rows = fk_rows1.unionByName(fk_rows2).dropDuplicates()
    br_m, br_rows = apply_business_rules(txn)

    quarantine = null_rows.unionByName(dup_rows).unionByName(fk_rows).unionByName(br_rows).dropDuplicates()
    curated = txn.join(quarantine.select("transaction_id","txn_timestamp").dropDuplicates(), ["transaction_id","txn_timestamp"], "left_anti")

    curated.coalesce(1).write.mode("overwrite").option("header","true").csv(args.output_curated_path)
    quarantine.coalesce(1).write.mode("overwrite").option("header","true").csv(args.output_quarantine_path)

    metrics = {
        "timestamp": datetime.utcnow().isoformat()+"Z",
        "null_metrics": null_m,
        "duplicate_metrics": dup_m,
        "fk_metrics": fk_m,
        "business_rule_metrics": br_m
    }
    spark.createDataFrame([json.dumps(metrics)], "string").toDF("json").coalesce(1).write.mode("overwrite").text(args.metrics_output_path)
    spark.stop()

if __name__ == "__main__":
    main()
