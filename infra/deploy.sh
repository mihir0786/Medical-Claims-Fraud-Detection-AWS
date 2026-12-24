#!/usr/bin/env bash
# Deploy the claims fraud pipeline to AWS with the AWS CLI (v2).
# Creates: S3 bucket, Glue job, 2 Lambdas, S3 trigger, SNS topic + EventBridge rule, IAM roles.
# Cost: see current AWS pricing. Glue, S3, crawler, logs and other services may incur charges.
# Run teardown.sh when finished. Review every command before running it in your account.
set -euo pipefail

REGION="${AWS_REGION:-us-east-2}"
export AWS_REGION="$REGION" AWS_DEFAULT_REGION="$REGION" AWS_PAGER=""
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
BUCKET="${BUCKET:-claims-fraud-${ACCOUNT}-${REGION}}"
JOB="claims-fraud-etl"
TOPIC="claims-fraud-alerts"
ALERT_EMAIL="${ALERT_EMAIL:?set ALERT_EMAIL=you@example.com}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DIST="$ROOT/dist"; mkdir -p "$DIST"
fill() { sed -e "s/__BUCKET__/$BUCKET/g" -e "s/__REGION__/$REGION/g" -e "s/__ACCOUNT__/$ACCOUNT/g" \
             -e "s/__JOB__/$JOB/g" -e "s/__TOPIC__/$TOPIC/g" "$1"; }

# This is a fresh demo deployment, not an update of existing infrastructure.
# Check common name collisions before creating any resources.
command -v zip >/dev/null || { echo "zip is required" >&2; exit 1; }
if aws s3api head-bucket --bucket "$BUCKET" 2>/dev/null; then
  echo "Bucket already exists; aborting fresh deployment: $BUCKET" >&2; exit 1
fi
for r in "$JOB-glue-role" "$JOB-lambda-role"; do
  if aws iam get-role --role-name "$r" >/dev/null 2>&1; then
    echo "Role already exists: $r" >&2; exit 1
  fi
done
if aws glue get-job --job-name "$JOB" >/dev/null 2>&1 ||
   aws glue get-crawler --name "$JOB-curated" >/dev/null 2>&1 ||
   aws glue get-database --name claims_fraud >/dev/null 2>&1 ||
   aws lambda get-function --function-name "$JOB-trigger" >/dev/null 2>&1 ||
   aws lambda get-function --function-name "$JOB-notify" >/dev/null 2>&1 ||
   aws events describe-rule --name "$JOB-finished" >/dev/null 2>&1 ||
   aws sns get-topic-attributes --topic-arn "arn:aws:sns:$REGION:$ACCOUNT:$TOPIC" >/dev/null 2>&1; then
  echo "A project resource already exists. Inspect it; do not overwrite or blindly tear down." >&2; exit 1
fi

echo "== 1. S3 bucket (zones: raw/, curated/, reporting/, code/)"
if [ "$REGION" = "us-east-1" ]; then aws s3api create-bucket --bucket "$BUCKET" >/dev/null
else aws s3api create-bucket --bucket "$BUCKET" --create-bucket-configuration LocationConstraint="$REGION" >/dev/null; fi
aws s3api put-public-access-block --bucket "$BUCKET" --public-access-block-configuration \
  BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true
aws s3api put-bucket-encryption --bucket "$BUCKET" --server-side-encryption-configuration \
  '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"}}]}'

echo "== 2. Package and upload Glue code"
(cd "$ROOT/src" && rm -f "$DIST/fraud_pipeline.zip" && zip -qr "$DIST/fraud_pipeline.zip" fraud_pipeline -x "*__pycache__*")
aws s3 cp "$ROOT/glue/glue_job.py" "s3://$BUCKET/code/glue_job.py"
aws s3 cp "$DIST/fraud_pipeline.zip" "s3://$BUCKET/code/fraud_pipeline.zip"

echo "== 3. IAM role for Glue"
aws iam create-role --role-name "$JOB-glue-role" --assume-role-policy-document file://"$ROOT/infra/iam/glue-trust.json" >/dev/null
aws iam attach-role-policy --role-name "$JOB-glue-role" --policy-arn arn:aws:iam::aws:policy/service-role/AWSGlueServiceRole
aws iam put-role-policy --role-name "$JOB-glue-role" --policy-name s3-access \
  --policy-document "$(fill "$ROOT/infra/iam/glue-s3-policy.json")"
sleep 10   # let IAM propagate

echo "== 4. Glue job"
aws glue create-job --name "$JOB" \
  --role "arn:aws:iam::$ACCOUNT:role/$JOB-glue-role" \
  --glue-version "5.0" --worker-type G.1X --number-of-workers 2 --timeout 30 \
  --execution-property MaxConcurrentRuns=1 --max-retries 0 \
  --command "Name=glueetl,ScriptLocation=s3://$BUCKET/code/glue_job.py,PythonVersion=3" \
  --default-arguments "{\"--extra-py-files\":\"s3://$BUCKET/code/fraud_pipeline.zip\",
    \"--CURATED_PATH\":\"s3://$BUCKET/curated/\",\"--REPORTING_PATH\":\"s3://$BUCKET/reporting/\",
    \"--TempDir\":\"s3://$BUCKET/tmp/\",\"--enable-metrics\":\"true\",\"--job-language\":\"python\"}" >/dev/null

echo "== 5. SNS topic for alerts"
TOPIC_ARN=$(aws sns create-topic --name "$TOPIC" --query TopicArn --output text)
aws sns subscribe --topic-arn "$TOPIC_ARN" --protocol email --notification-endpoint "$ALERT_EMAIL" >/dev/null
echo "   confirm the subscription email sent to $ALERT_EMAIL"

echo "== 6. IAM role + Lambda functions"
aws iam create-role --role-name "$JOB-lambda-role" --assume-role-policy-document file://"$ROOT/infra/iam/lambda-trust.json" >/dev/null
aws iam attach-role-policy --role-name "$JOB-lambda-role" --policy-arn arn:aws:iam::aws:policy/service-role/AWSLambdaBasicExecutionRole
aws iam put-role-policy --role-name "$JOB-lambda-role" --policy-name pipeline-access \
  --policy-document "$(fill "$ROOT/infra/iam/lambda-policy.json")"
sleep 10
LAMBDA_ROLE="arn:aws:iam::$ACCOUNT:role/$JOB-lambda-role"
for fn in trigger_glue notify_results; do
  (cd "$ROOT/lambda/$fn" && rm -f "$DIST/$fn.zip" && zip -q "$DIST/$fn.zip" handler.py)
done
aws lambda create-function --function-name "$JOB-trigger" --runtime python3.12 --handler handler.handler \
  --role "$LAMBDA_ROLE" --timeout 30 --zip-file "fileb://$DIST/trigger_glue.zip" \
  --environment "Variables={GLUE_JOB_NAME=$JOB,CURATED_PATH=s3://$BUCKET/curated/,REPORTING_PATH=s3://$BUCKET/reporting/}" >/dev/null
aws lambda create-function --function-name "$JOB-notify" --runtime python3.12 --handler handler.handler \
  --role "$LAMBDA_ROLE" --timeout 30 --zip-file "fileb://$DIST/notify_results.zip" \
  --environment "Variables={SNS_TOPIC_ARN=$TOPIC_ARN}" >/dev/null
aws lambda wait function-active-v2 --function-name "$JOB-trigger"
aws lambda wait function-active-v2 --function-name "$JOB-notify"

echo "== 7. S3 -> trigger Lambda (on raw/<batch>/_READY)"
aws lambda add-permission --function-name "$JOB-trigger" --statement-id s3-invoke \
  --action lambda:InvokeFunction --principal s3.amazonaws.com \
  --source-arn "arn:aws:s3:::$BUCKET" --source-account "$ACCOUNT" >/dev/null
TRIGGER_ARN=$(aws lambda get-function --function-name "$JOB-trigger" --query Configuration.FunctionArn --output text)
aws s3api put-bucket-notification-configuration --bucket "$BUCKET" --notification-configuration "{
  \"LambdaFunctionConfigurations\": [{\"LambdaFunctionArn\": \"$TRIGGER_ARN\", \"Events\": [\"s3:ObjectCreated:*\"],
    \"Filter\": {\"Key\": {\"FilterRules\": [{\"Name\": \"prefix\", \"Value\": \"raw/\"},
                                            {\"Name\": \"suffix\", \"Value\": \"_READY\"}]}}}]}"

echo "== 8. EventBridge: Glue job state change -> notify Lambda"
RULE_ARN=$(aws events put-rule --name "$JOB-finished" --query RuleArn --output text --event-pattern "{
  \"source\": [\"aws.glue\"], \"detail-type\": [\"Glue Job State Change\"],
  \"detail\": {\"jobName\": [\"$JOB\"], \"state\": [\"SUCCEEDED\", \"FAILED\", \"TIMEOUT\"]}}")
NOTIFY_ARN=$(aws lambda get-function --function-name "$JOB-notify" --query Configuration.FunctionArn --output text)
aws lambda add-permission --function-name "$JOB-notify" --statement-id events-invoke \
  --action lambda:InvokeFunction --principal events.amazonaws.com --source-arn "$RULE_ARN" >/dev/null
aws events put-targets --rule "$JOB-finished" --targets "Id=notify,Arn=$NOTIFY_ARN" >/dev/null

echo "== 9. Glue Data Catalog database + crawler for Athena (run the crawler after the first job)"
aws glue create-database --database-input Name=claims_fraud >/dev/null
aws glue create-crawler --name "$JOB-curated" --role "arn:aws:iam::$ACCOUNT:role/$JOB-glue-role" \
  --database-name claims_fraud --targets "{\"S3Targets\":[{\"Path\":\"s3://$BUCKET/curated/claim_flags/\"},{\"Path\":\"s3://$BUCKET/curated/provider_risk_scores/\"},{\"Path\":\"s3://$BUCKET/curated/rule_performance/\"},{\"Path\":\"s3://$BUCKET/curated/tier_summary/\"},{\"Path\":\"s3://$BUCKET/curated/monthly_summary/\"}]}" >/dev/null

cat << MSG

Deployed. To process a batch:
  BATCH=\$(date +%F)
  aws s3 cp $ROOT/data/raw/ s3://$BUCKET/raw/\$BATCH/ --recursive
  touch /tmp/claims_READY
  aws s3 cp /tmp/claims_READY s3://$BUCKET/raw/\$BATCH/_READY   # starts the pipeline
Watch:   aws glue get-job-runs --job-name $JOB --max-items 1
Results: s3://$BUCKET/reporting/\$BATCH/  (Power BI)  and  s3://$BUCKET/curated/  (Athena)
MSG
