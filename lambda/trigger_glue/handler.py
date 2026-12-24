"""
Lambda: start the Glue job when a claims batch lands in S3.

Trigger: S3 ObjectCreated on keys matching raw/<batch_id>/_READY (upload the 4 CSVs
first, then an empty _READY marker, so the job never starts on a half-uploaded batch).
Env vars: GLUE_JOB_NAME, CURATED_PATH, REPORTING_PATH
"""
import json
import os
import urllib.parse

import boto3

REQUIRED = {"Train_Beneficiarydata.csv", "Train_Inpatientdata.csv", "Train_Outpatientdata.csv"}
s3 = boto3.client("s3")
glue = boto3.client("glue")


def handler(event, context):
    started = []
    for record in event.get("Records", []):
        bucket = record["s3"]["bucket"]["name"]
        key = urllib.parse.unquote_plus(record["s3"]["object"]["key"])
        if not key.endswith("/_READY"):
            continue
        prefix = key[: -len("_READY")]                       # raw/<batch_id>/
        batch_id = prefix.rstrip("/").split("/")[-1]

        listed = s3.list_objects_v2(Bucket=bucket, Prefix=prefix).get("Contents", [])
        present = {obj["Key"].rsplit("/", 1)[-1] for obj in listed}
        missing = REQUIRED - present
        if missing:
            print(json.dumps({"batch_id": batch_id, "status": "skipped", "missing": sorted(missing)}))
            continue

        run = glue.start_job_run(
            JobName=os.environ["GLUE_JOB_NAME"],
            Arguments={
                "--RAW_PATH": f"s3://{bucket}/{prefix}",
                "--CURATED_PATH": os.environ["CURATED_PATH"],
                "--REPORTING_PATH": os.environ["REPORTING_PATH"],
                "--BATCH_ID": batch_id,
            },
        )
        started.append({"batch_id": batch_id, "job_run_id": run["JobRunId"]})
        print(json.dumps({"batch_id": batch_id, "status": "started", "job_run_id": run["JobRunId"]}))
    return {"started": started}
