# Medical Claims Fraud Detection on AWS
### A hands-on learning project | Mihir Bagadia

I built this project to learn how an analyst can turn healthcare billing data into a transparent investigation queue, first using Python and PySpark in VS Code, then running the same transformation logic on AWS. This repository preserves my learning files, original reference material, troubleshooting notes and actual cloud evidence rather than presenting a production-ready system.

![Reference pipeline architecture](outputs/figures/architecture.png)

## What business question did I answer?
Which providers should an insurer investigate first, what billing patterns explain their risk, and how much reimbursement is associated with those patterns when investigation capacity is limited?

### Observed AWS batch: 2026-12-19 (Ohio, us-east-2)

| Metric | Result |
|---|---:|
| Claims processed | 558,464 |
| Providers scored | 5,392 |
| Total reimbursement | $499,570,320 |
| Claims flagged by any of 11 claim rules | 32,094 (5.75%) |
| Reimbursement on flagged claims | $80,404,700 (16.09%) |
| High-risk queue | 276 providers (5.12% of providers) |
| High-risk provider precision / recall | 95.29% / 53.13% |
| High + Medium precision / recall | 82.47% / 76.97% |
| Successful Glue run | 2 min 30 sec, 2 DPUs (console) |

These are **synthetic Medicare-style reference data and retrospective provider-label metrics**, not confirmed claim fraud, savings, or clinical decisions. The generator was not run during my learning replication: I reused the supplied CSVs. See [detailed report](REPORT.md) for limitations and evidence boundaries.

![AWS Glue run history (redacted)](docs/aws_evidence/06_glue_runs.png)

## Learning journey
1. Understand the four CSVs, business requirements and provider labels.
2. Build local Spark environment, standardize 558K claims, join beneficiary attributes and reconcile records.
3. Apply 11 interpretable claim flags using peer benchmarks, windows and date checks.
4. Aggregate providers, apply five provider rules, compute weighted risk scores and rank the review queue.
5. Evaluate thresholds, ROC/PR, rule governance, exposure and review capacity.
6. Deploy to AWS Ohio, learn IAM and parameters through failed runs, validate a successful Glue batch, catalog data and query it in Athena. Configure event and email components; their automated end-to-end delivery has not been independently proven.

## Repository map
| Path | Purpose |
|---|---|
| `part2_etl.py`, `test_spark.py` | Original local practice snapshots (both Spark smoke tests in supplied ZIP) |
| `part4_detailed_analysis.py`, `part5_statistical_evaluation.py` | Recovered original analysis exercises |
| `practice/` | Original script variants and learning notes, including missing-file caveats |
| `src/fraud_pipeline/` | Shared config, transform and orchestration |
| `run_local.py`, `scripts/` | Local full runner, optional generator, original chart generator |
| `glue/`, `lambda/`, `infra/` | Cloud job, triggers, notifications and IAM/CLI scripts |
| `sql/athena_analysis.sql` | Reconstructed investigation queries based on query history |
| `outputs/curated/`, `outputs/powerbi/` | Original local reference summary exports |
| `outputs/aws/2026-12-19/` | Actual cloud aggregate exports and run summary |
| `outputs/analysis/` | Fresh aggregate analyses run against cloud export using recovered practice scripts |
| `outputs/figures/` | Five original reference charts |
| `docs/aws_evidence/` | Twelve redacted AWS screenshots |
| `docs/BRD.md`, `REPORT.md`, `docs/REPRODUCE.md` | Business rules, detailed learning report and setup |
| `powerbi/POWER_BI_GUIDE.md` | Planned Power BI build guide, not an implemented PBIX |

## Getting started (Windows / VS Code)
Restore the companion private data ZIP into this repo's parent directory first, or obtain appropriate authorized data in the same schema. The two archives merge into the same `medical-claims-fraud-detection/` folder. Do not publish the private archive or raw/detail files.

```powershell
python --version
java -version
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m pip install setuptools
python test_spark.py
python run_local.py --out outputs/reproduced
```

Use Python 3.11 and JDK 17 for alignment with Glue 5.0. The optional `scripts/generate_data.py` is deliberately not part of this reproduction path. See [setup and AWS instructions](docs/REPRODUCE.md) and [practice history](practice/README.md).

## Reports and evidence
- [Detailed report: method, business decisions, evaluation, AWS evidence](REPORT.md)
- [Full printable 21-page PDF report](docs/Medical_Claims_Fraud_Detection_AWS_Learning_Report.pdf)
- [Business requirements document](docs/BRD.md)
- [AWS screenshots index](docs/aws_evidence/README.md)
- [Source and data lineage](docs/DATA_LINEAGE.md)
- [Power BI guide](powerbi/POWER_BI_GUIDE.md)

Do not use the score as a fraud conviction or deny payment automatically. This project is a learning demonstration, not a validated insurance decision system. Original historical documentation is retained in `docs/reference_original/`; the current report supersedes its older deployment statements.
