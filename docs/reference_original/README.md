# Medical Claims Fraud Detection on AWS

An AWS pipeline (S3 → Lambda → Glue/PySpark → S3 → Power BI) that screens **558,464 Medicare-style
claims** with **16 documented fraud-risk rules**, scores all 5,392 providers from 0 to 100, and ranks them
for investigation. Upcoding, duplicate submissions, billing after death, overlapping stays, split billing
and physician networks are all covered, and every flag lists the rules that fired.

![Architecture](outputs/figures/architecture.png)

## Results (synthetic data, Kaggle schema)
| | |
|---|---|
| Claims flagged | 32,094 (5.7%), $80.4M of $499.6M |
| High-risk tier | 276 providers, **95.3% precision**, 0.27% false-positive rate |
| Fraud caught (High + Medium) | **77%** of labelled-fraud providers |
| Weak rules found | R11 (17% precision) and P05 (28%): retire under the governance policy |

![Rule precision](outputs/figures/rule_precision.png)

Full write-up: **[REPORT.md](REPORT.md)** · Business rules: **[docs/BRD.md](docs/BRD.md)** ·
Dashboards: **[powerbi/POWER_BI_GUIDE.md](powerbi/POWER_BI_GUIDE.md)**

## Quick start
```bash
pip install -r requirements.txt          # PySpark 3.5; Spark needs Java (17 recommended)
python scripts/generate_data.py          # synthetic data in data/raw/ (or drop in the Kaggle CSVs)
python run_local.py                      # same code the Glue job runs; writes outputs/
python scripts/make_charts.py
```
Deploy to AWS: `ALERT_EMAIL=you@example.com bash infra/deploy.sh`, upload a batch to
`s3://<bucket>/raw/<batch_id>/`, then an empty `_READY` file. Remove everything with `infra/teardown.sh`.

## Repository
```
scripts/generate_data.py        synthetic claims with planted fraud schemes (Kaggle columns)
src/fraud_pipeline/             config.py (rules), transform.py (PySpark), pipeline.py
run_local.py                    local Spark runner
glue/glue_job.py                AWS Glue entry point
lambda/trigger_glue/            S3 _READY event -> start Glue job
lambda/notify_results/          Glue finished -> SNS email
infra/                          deploy.sh, teardown.sh, IAM policies
docs/BRD.md                     business requirements: 16 rules, scoring, workflow
powerbi/POWER_BI_GUIDE.md       data model, 17 DAX measures, 4 pages
outputs/                        curated tables, Power BI CSVs, figures
```

Data note: synthetic claims modeled on the Kaggle "Healthcare Provider Fraud Detection Analysis" dataset.
Planted patterns make rule precision optimistic; see REPORT.md section 9.
