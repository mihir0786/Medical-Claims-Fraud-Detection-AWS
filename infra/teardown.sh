#!/usr/bin/env bash
# Delete everything deploy.sh created (empties the bucket first). Irreversible.
set -euo pipefail
REGION="${AWS_REGION:-us-east-2}"
export AWS_REGION="$REGION" AWS_DEFAULT_REGION="$REGION" AWS_PAGER=""
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
BUCKET="${BUCKET:-claims-fraud-${ACCOUNT}-${REGION}}"
JOB="claims-fraud-etl"
if [[ "${CONFIRM_DELETE_BUCKET:-}" != "$BUCKET" ]]; then
  echo "Refusing cleanup: set CONFIRM_DELETE_BUCKET to the exact dedicated demo bucket." >&2
  exit 1
fi
aws s3api head-bucket --bucket "$BUCKET" --expected-bucket-owner "$ACCOUNT"
# Block new S3-triggered invocations before checking run state.
aws s3api put-bucket-notification-configuration --bucket "$BUCKET" --notification-configuration '{}'
active=$(aws glue get-job-runs --job-name "$JOB" --query "length(JobRuns[?contains(['STARTING','RUNNING','STOPPING','WAITING'], JobRunState)])" --output text)
if [[ "$active" != "0" ]]; then
  echo "Active Glue runs remain; inspect and stop or let them finish before cleanup." >&2; exit 1
fi
crawler=$(aws glue get-crawler --name "$JOB-curated" --query Crawler.State --output text)
if [[ "$crawler" != "READY" ]]; then
  echo "Crawler still active; wait until READY before cleanup." >&2; exit 1
fi
aws events remove-targets --rule "$JOB-finished" --ids notify
aws events delete-rule --name "$JOB-finished"
aws lambda delete-function --function-name "$JOB-trigger"
aws lambda delete-function --function-name "$JOB-notify"
aws glue delete-crawler --name "$JOB-curated"
aws glue delete-database --name claims_fraud
aws glue delete-job --job-name "$JOB"
aws sns delete-topic --topic-arn "arn:aws:sns:$REGION:$ACCOUNT:claims-fraud-alerts"
for role in "$JOB-glue-role" "$JOB-lambda-role"; do
  for p in $(aws iam list-role-policies --role-name "$role" --query PolicyNames --output text); do
    aws iam delete-role-policy --role-name "$role" --policy-name "$p"; done
  for a in $(aws iam list-attached-role-policies --role-name "$role" --query 'AttachedPolicies[].PolicyArn' --output text); do
    aws iam detach-role-policy --role-name "$role" --policy-arn "$a"; done
  aws iam delete-role --role-name "$role"
done
aws s3 rm "s3://$BUCKET" --recursive
aws s3api delete-bucket --bucket "$BUCKET"
echo "Core resources removed. Review CloudWatch log groups and billing separately."
