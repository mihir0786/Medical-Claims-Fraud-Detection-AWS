# Actual AWS console screenshots
Batch 2026-12-19; screenshots collected December 22, 2026. Ohio (us-east-2). Opaque masks protect personal information and account identifiers. Status and content remain unaltered.

| File | Evidence | Interpretation |
|---|---|---|
| [01_s3_bucket](01_s3_bucket.png) | Bucket zones | Raw, curated, code, reporting, Athena results |
| [02_s3_raw](02_s3_raw.png) | Four CSVs and _READY | Batch persisted and marker present |
| [03_s3_curated](03_s3_curated.png) | Curated table folders | Parquet output locations; folder marker visible |
| [04_s3_reporting](04_s3_reporting.png) | Five reporting tables + JSON | Batch reporting artifacts |
| [05_glue_configuration](05_glue_configuration.png) | Spark, Glue 5.0, Python 3, G.1X | Managed compute configuration |
| [06_glue_runs](06_glue_runs.png) | Succeeded 2m30s, 2 DPUs; two prior failures | Verified successful processing, learning history |
| [07_glue_crawler](07_glue_crawler.png) | Completed 39 s, 5 table + 5 partition changes | Catalog discovery completed |
| [08_glue_catalog](08_glue_catalog.png) | claims_fraud with five tables | SQL-ready metadata |
| [09_lambda_trigger](09_lambda_trigger.png) | S3 attached to Lambda | Ingestion trigger configured |
| [10_eventbridge_rule](10_eventbridge_rule.png) | Enabled job state rule | SUCCEEDED, FAILED, TIMEOUT pattern configured |
| [11_sns_subscription](11_sns_subscription.png) | Email subscription confirmed | Notification recipient confirmed, not proof of delivery |
| [12_athena_query_history](12_athena_query_history.png) | Ten recent queries completed | SQL query execution evidence; result CSVs not captured |

The successful run and reports substantiate processing. The visible Lambda, EventBridge and SNS configuration do not by themselves prove a specific automatic invocation or email delivery. Power BI is a future build step.
