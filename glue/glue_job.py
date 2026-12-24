"""
AWS Glue job "claims-fraud-etl" (Glue 5.0: Spark 3.5, Python 3.11).

Runs the SAME transformations as run_local.py (package src/fraud_pipeline, shipped to Glue
as fraud_pipeline.zip through --extra-py-files).

Job parameters
  --RAW_PATH        s3://<bucket>/raw/<batch_id>/      4 input CSVs (labels optional)
  --CURATED_PATH    s3://<bucket>/curated/             Parquet, partitioned by batch_id (Athena)
  --REPORTING_PATH  s3://<bucket>/reporting/           single-file CSVs per batch (Power BI)
  --BATCH_ID        e.g. 2026-11-19
"""
import json
import sys
from urllib.parse import urlparse

import boto3
from awsglue.context import GlueContext
from awsglue.job import Job
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from pyspark.sql import functions as F

from fraud_pipeline.pipeline import run

args = getResolvedOptions(sys.argv, ["JOB_NAME", "RAW_PATH", "CURATED_PATH", "REPORTING_PATH", "BATCH_ID"])
sc = SparkContext.getOrCreate()
glue_context = GlueContext(sc)
spark = glue_context.spark_session
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")   # rerun a batch safely
job = Job(glue_context)
job.init(args["JOB_NAME"], args)

batch = args["BATCH_ID"]
curated = args["CURATED_PATH"].rstrip("/")
reporting = args["REPORTING_PATH"].rstrip("/")

outputs, thresholds = run(spark, args["RAW_PATH"])

# 1) Curated zone: Parquet partitioned by batch, crawlable by Glue / queryable in Athena
for name, df in outputs.items():
    if name == "flagged_claims":
        continue
    (df.withColumn("batch_id", F.lit(batch))
       .write.mode("overwrite").partitionBy("batch_id").parquet(f"{curated}/{name}/"))

# 2) Reporting zone: one CSV per table per batch, the files Power BI imports
for name in ["provider_risk_scores", "rule_performance", "tier_summary", "monthly_summary", "flagged_claims"]:
    (outputs[name].coalesce(1)
       .write.mode("overwrite").option("header", "true").csv(f"{reporting}/{batch}/{name}/"))

# 3) Run summary, read by the notification Lambda
tiers = [r.asDict() for r in outputs["tier_summary"].collect()]
summary = {"batch_id": batch, "provider_thresholds": thresholds,
           "claims_processed": outputs["claim_flags"].count(),
           "claims_flagged": outputs["claim_flags"].filter("any_rule = 1").count(),
           "tiers": tiers}
loc = urlparse(f"{reporting}/{batch}/run_summary.json")
boto3.client("s3").put_object(Bucket=loc.netloc, Key=loc.path.lstrip("/"),
                              Body=json.dumps(summary, default=str).encode("utf-8"))

job.commit()
