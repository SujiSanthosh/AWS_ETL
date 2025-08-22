
import json, boto3

s3 = boto3.client("s3")

def _load_metrics(bucket, key):
    obj = s3.get_object(Bucket=bucket, Key=key)
    line = obj["Body"].read().decode("utf-8").strip().splitlines()[0]
    return json.loads(line)

def handler(event, context):
    thresholds = event.get("thresholds", {
        "max_null_rate": 0.02,
        "max_duplicate_rate": 0.005,
        "max_fk_violation_rate": 0.001,
        "max_business_rule_violation_rate": 0.01
    })
    bucket = event["metrics_s3_bucket"]
    key = event["metrics_s3_key"]
    metrics = _load_metrics(bucket, key)

    null_rate = metrics["null_metrics"].get("null_rate_overall", 0.0)
    dup_rate = metrics["duplicate_metrics"].get("duplicate_rate", 0.0)
    fk_rates = [v for k,v in metrics["fk_metrics"].items() if k.startswith("fk_violation_rate__")]
    fk_rate = max(fk_rates) if fk_rates else 0.0
    br_rate = metrics["business_rule_metrics"].get("br_violation_rate_overall", 0.0)

    dq_passed = (null_rate <= thresholds["max_null_rate"] and
                 dup_rate <= thresholds["max_duplicate_rate"] and
                 fk_rate <= thresholds["max_fk_violation_rate"] and
                 br_rate <= thresholds["max_business_rule_violation_rate"])

    return {"dq_passed": dq_passed, "observed": {"null_rate": null_rate, "duplicate_rate": dup_rate, "fk_rate_max": fk_rate, "br_rate": br_rate}}
