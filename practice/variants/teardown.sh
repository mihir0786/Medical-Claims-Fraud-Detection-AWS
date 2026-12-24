#!/usr/bin/env bash
# Delete everything deploy.sh created (empties the bucket first). Irreversible.
set -uo pipefail
REGION="${AWS_REGION:-us-east-1}"
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
BUCKET="${BUCKET:-claims-fraud-${ACCOUNT}-${REGION}}"
JOB="claims-fraud-etl"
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
echo "Teardown complete."
