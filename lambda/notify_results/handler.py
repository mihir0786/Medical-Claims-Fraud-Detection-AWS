"""
Lambda: email a short summary when the Glue job finishes.

Trigger: EventBridge rule on "Glue Job State Change" for the fraud job.
Env vars: SNS_TOPIC_ARN
"""
import json
import os
from urllib.parse import urlparse

import boto3

glue = boto3.client("glue")
s3 = boto3.client("s3")
sns = boto3.client("sns")


def handler(event, context):
    detail = event["detail"]
    job, run_id, state = detail["jobName"], detail["jobRunId"], detail["state"]
    args = glue.get_job_run(JobName=job, RunId=run_id)["JobRun"].get("Arguments", {})
    batch = args.get("--BATCH_ID", "unknown")
    lines = [f"Glue job {job} run {run_id} finished: {state}", f"Batch: {batch}"]

    if state == "SUCCEEDED":
        loc = urlparse(f"{args['--REPORTING_PATH'].rstrip('/')}/{batch}/run_summary.json")
        summary = json.loads(s3.get_object(Bucket=loc.netloc, Key=loc.path.lstrip("/"))["Body"].read())
        lines.append(f"Claims processed: {summary['claims_processed']:,}; flagged: {summary['claims_flagged']:,}")
        for t in summary["tiers"]:
            lines.append(f"{t['risk_tier']:<7} providers: {t['providers']:>5,}  "
                         f"reimbursed: ${t['total_reimbursed']:,.0f}")
    else:
        lines.append(detail.get("message", "See CloudWatch logs for the job run."))

    sns.publish(TopicArn=os.environ["SNS_TOPIC_ARN"],
                Subject=f"Claims fraud pipeline {state}: batch {batch}"[:100],
                Message="\n".join(lines))
    return {"state": state, "batch_id": batch}
