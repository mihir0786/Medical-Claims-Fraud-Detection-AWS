# Replicate safely: VS Code then AWS Ohio

## 1. Local environment
Use a folder without spaces/parentheses, e.g. C:\Users\Owner\Projects\medical-claims-fraud-detection. Install Python 3.11, a JDK 17; set JAVA_HOME to JDK root and include its bin in PATH. Restart VS Code and select the .venv interpreter. In PowerShell:
```powershell
python --version
java -version
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m pip install setuptools
python test_spark.py
python part2_etl.py
```
If execution policy blocks activation, use `Set-ExecutionPolicy -Scope Process RemoteSigned` for the current terminal only, if permitted. Alternatively call .venv/Scripts/python.exe. Both archived smoke scripts only test Spark; the full pipeline is next.

## 2. Use existing data (skip generator)
Merge private companion archive; verify four files in data/raw/. Use explicit new output directory to preserve original snapshots:
```powershell
python run_local.py --out outputs/reproduced
python part4_detailed_analysis.py --input outputs/reproduced/curated/provider_risk_scores.csv --output outputs/learning/reproduced_part4
python part5_statistical_evaluation.py --providers outputs/reproduced/curated/provider_risk_scores.csv --monthly outputs/reproduced/curated/monthly_summary.csv --out outputs/learning/reproduced_part5
```
The original chart script reads outputs/curated and writes outputs/figures; only run it when intentionally replacing reference chart files. Original ZIP did not contain a full claim_flags Parquet export or local flagged_claims CSV; reproduction generates them. The 0.001 approximate quantile tolerance can change boundary scores.

## 3. AWS (Ohio, us-east-2)
Use AWS CloudShell or another bash shell with authenticated AWS CLI v2, zip and authorization. Configure account, region and alert email yourself. **Do not rerun this fresh-deployment script against your existing resources.** Use dedicated demo resources only, review cost and security settings, and do not use real PHI. The script creates resources; no resources are changed by this packaging exercise.
```bash
export AWS_REGION=us-east-2 AWS_DEFAULT_REGION=us-east-2 AWS_PAGER=""
aws sts get-caller-identity
export ALERT_EMAIL=your-confirmed-email@example.com
export ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
export BUCKET="claims-fraud-${ACCOUNT}-${AWS_REGION}"
export BATCH=$(date +%F)
# Fresh sandbox only, after reviewing infra/deploy.sh and all policies:
bash infra/deploy.sh
```
Confirm SNS email subscription in mailbox. Upload approved data and a single ready marker; this can start billable processing.
```bash
aws s3 cp data/raw/ "s3://$BUCKET/raw/$BATCH/" --recursive --exclude "*" --include "Train*.csv"
touch /tmp/claims_READY
aws s3 cp /tmp/claims_READY "s3://$BUCKET/raw/$BATCH/_READY"
aws glue get-job-runs --job-name claims-fraud-etl --max-items 5
```
If running manually, wait for any automatic run to finish and pass parameters:
```bash
aws glue start-job-run --job-name claims-fraud-etl --arguments "{\"--RAW_PATH\":\"s3://$BUCKET/raw/$BATCH/\",\"--BATCH_ID\":\"$BATCH\",\"--CURATED_PATH\":\"s3://$BUCKET/curated/\",\"--REPORTING_PATH\":\"s3://$BUCKET/reporting/\"}"
```
The archived base IAM policy lacked the top-level curated_$folder$ marker permission seen in the failed run; packaged demo policy adds narrowly scoped marker keys and retains the old version under practice/variants. Exact policy applied in console was not exported; this is a proposed reproduction correction, not verified by a new deployment.

## 4. Catalog and query
After SUCCEEDED, inspect S3. Run crawler once:
```bash
aws glue start-crawler --name claims-fraud-etl-curated
aws glue get-crawler --name claims-fraud-etl-curated --query Crawler.State
```
Check five tables in claims_fraud, then Athena in Ohio. Set its output location to s3://$BUCKET/athena-results/ if required. Execute `sql/athena_analysis.sql` one statement at a time, replacing batch date. Filter by batch to control scans and prevent mixing snapshots. Download query results separately if needed. The SQL file is a reconstruction rather than verbatim saved query history.

## 5. Reporting and cleanup
Download the reporting prefix; it contains part CSVs and _SUCCESS objects. Use the five renamed CSVs and JSON (already exported in private companion). Follow the Power BI guide if building a dashboard; none is supplied. Verify Glue jobs/crawlers are idle, stop any interactive sessions, and consider disabling notifications/schedules for a pause; S3 and logs may still incur storage cost. Only execute teardown after saving all data and evidence, verifying exact target resources and reviewing the deletion script. Never run it merely to inspect. No teardown was performed for this package.
