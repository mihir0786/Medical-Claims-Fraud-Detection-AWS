# Medical Claims Fraud Detection on AWS

**An end-to-end data analytics, business analysis and cloud data engineering learning project**  
**Author:** Mihir Bagadia | **Stack:** Python · PySpark · SQL · AWS S3 · AWS Glue · Lambda · Athena · EventBridge · SNS

Healthcare insurers receive large volumes of medical claims, but investigation teams have limited time to review suspicious billing. This project explores how an explainable, rules-based approach can transform raw healthcare data into a prioritized provider investigation queue. I started with local analysis in VS Code, implemented claim and provider risk rules using PySpark, evaluated their performance, and deployed the shared pipeline to AWS in US East (Ohio).

The objective is not to declare a claim or provider fraudulent. It is to identify patterns that merit investigation, estimate associated financial exposure, and give investigators a transparent reason to review a case.

**Project snapshot:** 558,464 claims | 5,392 providers | 16 risk rules | $499.57M total reimbursement | 95.29% High-risk precision against synthetic provider labels.

[Detailed project report](REPORT.md) · [21-page PDF report](docs/Medical_Claims_Fraud_Detection_AWS_Learning_Report.pdf) · [Business requirements](docs/BRD.md) · [AWS deployment evidence](docs/aws_evidence/README.md)

---

## 1. End-to-End Project Workflow

The local and AWS pipelines share the same business rules and transformation code. The workflow progresses from data ingestion to investigation-ready results, rather than ending with an isolated statistical model.

```mermaid
flowchart TD
    A["Four source CSVs<br/>Beneficiary, Inpatient, Outpatient, Provider Labels"]
    A --> B["Local development<br/>VS Code + Python + PySpark"]
    B --> C["Standardize and enrich claims<br/>Union schemas + beneficiary join"]
    C --> D["Validate data<br/>Counts, unique IDs, reimbursement"]
    D --> E["Claim-level screening<br/>11 explainable rules"]
    E --> F["Provider feature engineering<br/>Aggregate counts, ratios and exposure"]
    F --> G["Provider-level screening<br/>5 peer-comparison rules"]
    G --> H["Weighted risk score<br/>0–100, High / Medium / Low"]
    H --> I["Provider labels added for evaluation<br/>Precision, recall, FPR, ROC / PR"]
    I --> J["Business analysis<br/>Review queue, rule performance, exposure"]
    B --> K["Deploy shared pipeline to AWS"]
    K --> L["Amazon S3 raw zone<br/>Upload batch + _READY marker"]
    L --> M["Lambda trigger configured<br/>Check required files"]
    M --> N["AWS Glue 5.0<br/>Run shared PySpark transformations"]
    N --> O["S3 curated zone<br/>Partitioned Parquet tables"]
    N --> P["S3 reporting zone<br/>CSV exports and JSON summary"]
    O --> Q["Glue Crawler and Data Catalog"]
    Q --> R["Amazon Athena<br/>SQL analysis and validation"]
    P --> S["Business reporting<br/>Power BI design guide"]
    N -. "Terminal state event" .-> T["EventBridge + notification Lambda"]
    T -. "Configured email path" .-> U["Amazon SNS"]
    R --> J
    S --> J
```

The diagram shows both the tested analytical workflow and the intended AWS orchestration. S3, Glue processing, curated outputs, the crawler/catalog and Athena execution are demonstrated. The Lambda trigger, EventBridge and SNS subscription are configured; a complete automated invocation and email delivery were not independently verified. Power BI is a planned reporting layer, not a finished dashboard.

![AWS reference architecture](outputs/figures/architecture.png)

### Workflow by project phase

| Phase | What I implemented or studied | Main outcome |
|---|---|---|
| 1. Business requirements & data understanding | Identify stakeholders, data grain, keys, targets and fraud-risk patterns | [BRD](docs/BRD.md) and a defined investigation problem |
| 2. Data engineering | Standardize inpatient and outpatient claims, join beneficiary information and reconcile records | 558,464 enriched claims ready for screening |
| 3. Claim-level analysis | Apply eleven rules using dates, peer benchmarks and Spark windows | Claim flags with reason codes |
| 4. Provider-level analysis | Aggregate claims, calculate five provider indicators, qualify claim-rule patterns and score providers | Ranked High, Medium and Low risk queues |
| 5. Statistical evaluation | Measure precision, recall, false positives, score thresholds, rule overlap and sensitivity | Business recommendations with measurable trade-offs |
| 6. AWS deployment | Run managed Spark, store results on S3, discover tables and query with Athena | Actual successful AWS run and documented deployment learning |

---

**Quick navigation:** [Business problem](#2-business-problem-questions-and-requirements) · [Dataset](#3-dataset-overview) · [Methodology](#4-methodology-etl-validation-and-feature-engineering) · [Claim rules](#5-claim-level-fraud-risk-rules-11) · [Provider rules](#6-provider-level-fraud-risk-rules-5) · [Scoring](#7-risk-scoring-and-investigation-prioritization) · [Results](#8-results-and-statistical-evaluation) · [Business analysis](#9-business-analysis-and-potential-impact) · [AWS](#10-aws-deployment-and-cloud-evidence) · [Reproduction](#11-repository-structure-and-reproduction) · [Limitations](#12-limitations-next-steps-and-learning-outcomes)

## 2. Business Problem, Questions and Requirements

### The business problem

A payment-integrity team cannot investigate every provider or every claim. Reviewing at random can waste resources; reviewing only expensive claims can miss recurring lower-cost anomalies. A useful system needs to balance investigation workload, detection coverage, financial exposure and explainability.

### Key business questions

| Business question | Analysis performed | Decision supported |
|---|---|---|
| How much of the claims portfolio shows unusual billing patterns? | Claim flags, amounts and flagged claim rate | Estimate the size of the potential review workload |
| Which providers should be investigated first? | Weighted provider score and reimbursement-based ranking | Prioritize cases when investigator capacity is limited |
| Are inpatient and outpatient claims different in their risk patterns? | Compare claim counts, flag rates and reimbursement by type | Focus review resources on high-value categories |
| Which rules perform well and which create unnecessary investigations? | Provider-label precision, recall, lift and false-positive rate by rule | Retain, refine or reweight rules |
| How many positive reference providers can the team identify with a fixed review budget? | Top-N queue simulation and threshold analysis | Choose a practical review capacity |
| Does financial exposure change across service months? | Monthly flagged dollars, claims and flag rates | Monitor trends and investigate unusual changes |
| Can the result be reproduced and delivered through a cloud pipeline? | Local data reconciliation, AWS processing, Data Catalog and Athena | Build a traceable, repeatable analytical process |

### Stakeholders

- **Special Investigations Unit (SIU):** prioritized providers, flagged claims and rule explanations.
- **SIU managers:** queue sizing, investigation yield and false-positive burden.
- **Finance and payment integrity:** associated reimbursement, exposure by claim type and tier, monthly trends.
- **Data engineering and compliance:** repeatability, data quality, versioned rules, access control and auditability.

The [Business Requirements Document](docs/BRD.md) defines acceptance targets of at least 80% High-tier precision, at most 1% High-tier false-positive rate and at least 70% combined High + Medium recall. It also defines explainability and processing timeliness requirements.

---

## 3. Dataset Overview

The project uses **four fully synthetic Medicare-style CSV files** modeled on the schema of the Healthcare Provider Fraud Detection Analysis dataset. The original supplied files were used during the local and AWS exercises; a subsequent isolated verification regenerated all four files using seed 42 and matched the originals byte-for-byte. No real patient records are required.

| Dataset | Rows | Grain | Purpose |
|---|---:|---|---|
| `Train_Beneficiarydata.csv` | 138,000 | One beneficiary | Demographics, dates of birth/death, Part A/B coverage and chronic conditions |
| `Train_Inpatientdata.csv` | 40,647 | One inpatient claim | Hospital admission/discharge, DRG, diagnoses, physicians and reimbursement |
| `Train_Outpatientdata.csv` | 517,817 | One outpatient claim | Dates, primary diagnosis, physicians and reimbursement |
| `Train.csv` | 5,392 | One provider | Binary simulated `PotentialFraud` label for evaluation only |

**Combined claim count:** 40,647 inpatient + 517,817 outpatient = 558,464 claims.

**Provider label distribution:** 495 reference-positive providers (9.18%) and 4,897 reference-negative providers (90.82%). The labels are at provider grain; they are not ground-truth labels for individual claims.

### Data relationships

```mermaid
erDiagram
    BENEFICIARY ||--o{ INPATIENT_CLAIM : BeneID
    BENEFICIARY ||--o{ OUTPATIENT_CLAIM : BeneID
    PROVIDER ||--o{ INPATIENT_CLAIM : Provider
    PROVIDER ||--o{ OUTPATIENT_CLAIM : Provider
    PROVIDER ||--|| PROVIDER_LABEL : Provider
```

This is a conceptual relationship diagram: the provider entity is derived from the claims, and its label comes from Train.csv. Inpatient and outpatient data are standardized and unioned into one claim table. Beneficiary data enriches each claim through a left join, preserving claims that have missing beneficiary information. Provider features are then aggregated and scores produced; labels are joined **after scoring**, for evaluation.

### Data availability and reproducibility

Place the verified reference CSVs in [data/raw/](data/raw/). If the exact files have been added to your clone, use them directly. If not, restore the original synthetic inputs or use:

```bash
python scripts/generate_data.py --seed 42
```

This optional generator produces synthetic claims, providers, beneficiary attributes and simulated billing schemes; it is not mandatory when the CSVs are already present. Never rerun it over inputs you wish to preserve. The exact originals were verified using the generator's default scale (1.0) and seed (42). The earlier data-lineage notes and raw-directory instructions reflect the initial, unverified provenance assessment; the subsequent byte-for-byte check supersedes that assessment for these four files only. The claim service dates primarily represent 2009; the observed AWS processing batch date (2026-12-19) is not the period of medical service. A few spillover records appear in January 2010.

---

## 4. Methodology: ETL, Validation and Feature Engineering

### A. Extract, transform and enrich

The inpatient and outpatient files contain different columns. An inpatient claim can include diagnosis-related group (DRG), admission and discharge dates, while an outpatient claim usually does not.

1. Read the four input CSVs; normalize blanks and `NA` to null.
2. Select a consistent claim schema, cast dates, reimbursement and deductible values, and count diagnosis/procedure codes.
3. Add a claim-type indicator and combine the two claim tables using union by column name.
4. Join beneficiary attributes on the beneficiary ID.
5. Derive age at claim start, length of stay, claim duration, chronic-condition count and service month.
6. Reconcile input and output counts, unique claim IDs and reimbursement before risk analysis.

The local practice session verified **558,464 input claims, 558,464 processed claims, 558,464 unique claim IDs and $499,570,320 reimbursement**. The standardized table had 17 columns; the beneficiary-enriched table had 28 columns.

### B. Peer benchmarks and analytical features

A single monetary threshold would incorrectly compare inexpensive outpatient visits with complex hospital stays. I used peer groups to make the comparison more meaningful.

- **Inpatient:** compare reimbursement with the median for the same DRG.
- **Outpatient:** compare reimbursement with the median for the same primary diagnosis.
- **Small cohorts:** require at least 20 inpatient DRG peers or 30 outpatient diagnosis peers before selected price-related rules can fire.
- **Percentiles:** identify short, expensive stays and the highest reimbursement or provider-volume outliers.
- **Window functions:** identify repeat claim keys, overlapping stays and multiple outpatient claims on the same day.
- **Provider features:** total claims, unique beneficiaries, flagged share, reimbursement, physician counts, average length of stay, diagnosis-code count, average peer-cost ratio and shared physician activity.

The peer-cost ratio is calculated as claim reimbursement divided by its peer median. Its average per provider is used as a coarse case-mix cost index. This controls for broad differences in billing categories, but it is not a full clinical severity adjustment.

### Why these methods?

| Technique | Why used | Trade-off |
|---|---|---|
| PySpark DataFrames and windows | Shared local/cloud processing, joins, aggregation and temporal logic | Pandas or SQL would be simpler for a smaller one-off analysis |
| Median and percentile benchmarks | Less sensitive to unusually large claims than an average alone | Peer cohort composition can bias benchmarks |
| Minimum count and percentage conditions | Avoid converting one isolated anomaly into a repeated-provider pattern | Small or rare providers may be missed |
| Explainable weighted rules | Investigators can trace each score to specific evidence | Weights and thresholds are judgment-based |
| Retrospective label evaluation | Quantify investigation yield and misses without needing a trained model | Synthetic labels do not demonstrate real-world generalization |
| AWS Glue + S3 + Athena | Practice managed Spark, durable data zones and on-demand SQL | Cloud setup adds cost, IAM and monitoring requirements |

---

## 5. Claim-Level Fraud-Risk Rules (11)

A claim-level rule flags a billing pattern on an individual claim. A claim can activate multiple rules, and any-rule flagging counts it only once. To contribute to a **provider** risk score, a claim rule must satisfy both the minimum number of hits and the minimum share of that provider's total claims.

All rule definitions, thresholds and weights are implemented in [config.py](src/fraud_pipeline/config.py) and [transform.py](src/fraud_pipeline/transform.py).

| ID | Rule | Operational detection logic | Min hits | Min share | Weight |
|---|---|---|---:|---:|---:|
| R01 | Duplicate submission | Same beneficiary, provider, claim type, dates, primary diagnosis and amount; flag repeated copies after the first | 3 | 1% | 15 |
| R02 | Service after death | Claim start date is later than beneficiary's recorded date of death | 2 | 0% | 25 |
| R03 | Overlapping inpatient stays | Admission occurs before the maximum discharge of a previous stay for the same beneficiary; exclude exact repeat claims | 2 | 2% | 15 |
| R04 | Inpatient cost anomaly (upcoding proxy) | Reimbursement exceeds 2× the same DRG median; DRG has at least 20 claims | 2 | 5% | 15 |
| R05 | Outpatient cost anomaly (upcoding proxy) | Reimbursement exceeds 3× the primary diagnosis median and is at least $500; diagnosis has at least 30 claims | 3 | 2% | 10 |
| R06 | Short stay, high cost | Length of stay is at most one day, amount at or above the DRG 90th percentile, at least 20 DRG peers | 2 | 3% | 10 |
| R07 | Missing attending physician | Attending physician field is missing | 3 | 1% | 5 |
| R08 | Impossible or inverted dates | Claim ends before it starts, discharge precedes admission, or claim starts before beneficiary's birth | 2 | 0% | 5 |
| R09 | Same-day split billing | At least three outpatient claims for same beneficiary, provider and start date | 6 | 2% | 10 |
| R10 | Extreme amount | Reimbursement exceeds the 99.5th percentile within its claim type | 3 | 0.5% | 5 |
| R11 | Outside coverage proxy | Inpatient with zero Part A coverage months or outpatient with zero Part B coverage months | 2 | 0% | 5 |

**Example — the DRG 90th percentile:** if the 90th-percentile reimbursement for a DRG is $12,000, a one-day inpatient stay reimbursed at $12,500 is eligible for R06 when the peer-count minimum is met. The percentile means about 90% of peer amounts are at or below the benchmark; it does **not** mean a 90% probability of fraud.

**Why both count and share?** A provider with 1,000 claims and 3 duplicates has a duplicate rate of 0.3%. It meets R01's minimum count but not 1% minimum share, so R01 does not add 15 points to its provider score. The underlying claims remain flagged for investigation.

A rule is a screening signal, not a definitive coding judgment. Legitimate transfers, corrected dates or complex care can produce exceptions.

---

## 6. Provider-Level Fraud-Risk Rules (5)

Provider-level rules compare aggregated behavior with eligible peers. A single billing event may be unremarkable on its own, while a repeated pattern across many services may merit review.

| ID | Rule | Detection logic | AWS batch cutoff | Weight |
|---|---|---|---|---:|
| P01 | High claims per beneficiary | Claims / distinct beneficiaries exceeds p95 among providers with ≥20 claims | >3.5455 | 15 |
| P02 | Shared physician network | Share of claims with an attending physician linked to ≥5 providers exceeds eligible p95 (≥20 claims) | >10.00% | 15 |
| P03 | High case-mix cost index | Average claim-to-peer-median ratio exceeds eligible p95 (≥20 claims) | >1.3234 | 10 |
| P04 | Diagnosis padding proxy | Mean inpatient diagnosis-code count exceeds p95 among providers with ≥10 inpatient claims | >8.6579 | 10 |
| P05 | Very high claim volume | Total claims above p99 across all providers | >764 claims | 5 |

These are observed approximate percentile cutoffs from the AWS batch, not universal clinical thresholds. They are recalculated on each run. The shared physician measure uses available non-null physician comparisons. Large hospitals, referrals, specialist services and legitimate high utilization may trigger the rules without fraud.

---

## 7. Risk Scoring and Investigation Prioritization

### Weighted score

```text
For each provider:
    aggregate claim counts and flag counts
    qualify each claim rule using minimum hits AND minimum share
    calculate five provider comparison flags
    risk_points = sum(weight for each qualified rule)
    risk_score  = min(100, risk_points)
    assign risk tier and retain all triggered rule IDs
    rank by risk score descending, then reimbursement descending
```

The score is an explainable risk index, **not a calibrated probability of fraud**.

| Risk tier | Score | Suggested business action |
|---|---:|---|
| High | 40–100 | Prioritize for SIU investigation; BRD target within 10 business days |
| Medium | 20–39 | Desk review / supporting documentation; BRD target within 30 days |
| Low | 0–19 | Monitor and sample where appropriate; no automatic clearance |

For example, a provider qualifying for R02 (25 points), R01 (15 points) and P01 (15 points) receives a score of 55 and is assigned High risk. It can be reviewed with the three contributing rule IDs rather than a black-box number.

---

## 8. Results and Statistical Evaluation

**Source:** [AWS run summary](outputs/aws/2026-12-19/run_summary.json), batch 2026-12-19, Ohio (`us-east-2`), and [retrospective evaluation metrics](outputs/analysis/part5/01_baseline_metrics.csv) calculated against the AWS-exported provider table.

| Metric | Observed result |
|---|---:|
| Claims processed | 558,464 |
| Providers scored | 5,392 |
| Unique claims flagged by any claim rule | 32,094 (5.75%) |
| Total reimbursement | $499,570,320 |
| Reimbursement associated with flagged claims | $80,404,700 (16.09%) |
| High-risk providers | 276 (5.12% of providers) |
| High-risk precision / recall | 95.29% / 53.13% |
| High + Medium precision / recall | 82.47% / 76.97% |
| ROC AUC / Average Precision | 0.9344 / 0.8194 |
| Successful Glue run | 2 min 30 sec; 2 DPUs |

### Risk tier distribution

| Tier | Providers | Reference-positive | Claims | Total paid | Flagged claim reimbursement |
|---|---:|---:|---:|---:|---:|
| High | 276 | 263 | 83,960 | $129.28M | $54.10M |
| Medium | 186 | 118 | 37,911 | $40.40M | $7.47M |
| Low | 4,930 | 114 | 436,593 | $329.89M | $18.84M |
| **Total** | **5,392** | **495** | **558,464** | **$499.57M** | **$80.40M** |

![Risk tiers — original local reference visualization](outputs/figures/tier_summary.png)

### Precision, recall and false positives

The base reference-positive prevalence is 9.18%. Evaluation is done against the provider label, not individual claim labels.

| Strategy | Reviews | True positives | False positives | False negatives | Precision | Recall | FPR |
|---|---:|---:|---:|---:|---:|---:|---:|
| High only (score ≥40) | 276 | 263 | 13 | 232 | 95.29% | 53.13% | 0.27% |
| High + Medium (score ≥20) | 462 | 381 | 81 | 114 | 82.47% | 76.97% | 1.65% |

- **Precision** = TP / (TP + FP): how many reviewed providers carry a positive label.
- **Recall** = TP / (TP + FN): what share of all positive labels is captured.
- **FPR** = FP / (FP + TN): what share of negative-label providers is selected.
- **False discovery rate** = FP / (TP + FP): share of the selected queue with negative labels (4.71% for High; 17.53% for High + Medium).
- **ROC AUC** measures ranking discrimination across score cutoffs. **Average Precision** summarizes the precision–recall relationship, especially useful with an imbalanced positive class.

An all-negative prediction would be 90.82% accurate while identifying no positive providers. This is why accuracy alone is not an appropriate performance measure for this project.

![AWS evaluation confusion matrix](outputs/analysis/part5/01_confusion_matrix.png)

![Precision-recall curve using AWS provider scores](outputs/analysis/part5/04_precision_recall_curve.png)

### Business requirements validation

| BRD requirement | Target | Observed | Status |
|---|---:|---:|---|
| High-tier precision | ≥80% | 95.29% | Pass |
| High-tier false-positive rate | ≤1% | 0.27% | Pass |
| High + Medium recall | ≥70% | 76.97% | Pass |
| Provider score explanation agreement | 100% | 100% | Pass |
| Full claim explanation audit | 100% | Not independently tested | Open |
| Upload-to-completion duration | <15 minutes | Successful Glue job 2m30s, not full end-to-end SLA | Open |

The evaluation is in-sample and retrospective. Very high rule precision is partly explained by synthetic patterns designed around the same kinds of rules.

---

## 9. Business Analysis and Potential Impact

### A. Which providers should be investigated first?

The High tier contains only **5.12% of providers**, yet includes 263 of the 495 reference-positive providers and $54.10M of flagged reimbursement (67.28% of all flagged dollars).

The High + Medium queue adds 186 investigations, 118 reference positives and 68 negative-label providers. It captures 76.97% of all reference positives while reviewing 8.57% of the provider population.

| Capacity / strategy | Reviews | Reference positives captured | Precision | Recall |
|---|---:|---:|---:|---:|
| Top 100 | 100 | 100 | 100.00% | 20.20% |
| Top 200 | 200 | 199 | 99.50% | 40.20% |
| High tier | 276 | 263 | 95.29% | 53.13% |
| High + Medium | 462 | 381 | 82.47% | 76.97% |
| Top 1,000 | 1,000 | 438 | 43.80% | 88.48% |

**Recommendation:** prioritize High-tier providers when resources are tight; expand to Medium when the business places greater emphasis on recall. With a 100-case budget, the observed results can inform initial queue sizing, not guarantee future outcomes. Review of Low-tier samples is still important: 114 positive reference labels remain in Low.

Compared with a hypothetical strategy that reviews all 5,392 providers, these queues are 94.88% and 91.43% smaller, respectively. That is a workload scenario, not a measured reduction in labor hours or actual operational savings.

[Investigation capacity calculation (CSV)](outputs/analysis/part4/07_investigation_capacity.csv)

![Threshold sensitivity](outputs/analysis/part5/02_threshold_sensitivity.png)

### B. Where is flagged financial exposure concentrated?

| Claim type | Total claims | Flagged claims | Claim flag rate | Reimbursement | Flagged reimbursement |
|---|---:|---:|---:|---:|---:|
| Inpatient | 40,647 | 4,453 | 10.96% | $399.71M | $68.46M |
| Outpatient | 517,817 | 27,641 | 5.34% | $99.86M | $11.94M |

Inpatient claims represent only 7.28% of claim volume but approximately 85.15% of flagged reimbursement. Outpatient claims create the larger number of flagged records.

**Recommendation:** prioritize high-dollar inpatient cases for financial review while using efficient duplicate and pattern-based screening to manage outpatient claim volume. Do not assume an inpatient anomaly is fraudulent solely because it is expensive.

### C. Which fraud-risk rules are producing useful results?

The following results evaluate each rule's **qualified provider flag** against the provider labels. Claim count volumes and provider precision are different grains.

| Rule | Provider precision | Business interpretation |
|---|---:|---|
| R04 — inpatient cost anomaly | 100.00% | Strong signal in this synthetic sample; only 46 providers qualify |
| R06 — short expensive stay | 100.00% | Strong but small cohort (38 providers) |
| R02 — after-death billing | 98.00% | High-specificity data/eligibility signal; check date accuracy |
| P01 — claims per beneficiary | 97.71% | Repeated utilization anomaly |
| P04 — diagnosis padding proxy | 98.18% | Useful coding signal but limited eligible population |
| R11 — outside coverage proxy | 16.80% | High false discovery burden; 921 reference-negative providers qualify |
| P05 — total claim volume | 26.32% | Legitimate high-volume providers can be mistaken for risk |

[Full rule evaluation table (CSV)](outputs/analysis/part5/04_rule_metrics.csv)

![Rule performance using AWS provider labels](outputs/analysis/part5/05_rule_performance.png)

**Recommendation:** review R11 and P05 as candidates for reweighting, stronger eligibility logic or removal. A high volume of alerts is not the same thing as a useful rule.

#### Rule-removal experiment (not deployed)

| High-only scenario | Reviews | TP | FP | Precision | Recall |
|---|---:|---:|---:|---:|---:|
| Current sixteen-rule baseline | 276 | 263 | 13 | 95.29% | 53.13% |
| Recompute score without R11 and P05 | 261 | 257 | 4 | 98.47% | 51.92% |

Removing both weak rules in the counterfactual produces nine fewer false positives but also six fewer true positives. The preferred version depends on the cost of a review versus the cost of a missed case. The original AWS rules were retained; this was an evaluation experiment only.

[All score-recomputation scenarios (CSV)](outputs/analysis/part5/05_ablation_scenarios.csv)

![Ablation comparison](outputs/analysis/part5/06_ablation_comparison.png)

### D. What does monthly monitoring show?

The monthly output tracks claim volume, total reimbursement, flagged amounts and flagged rates. October 2009 had the highest full-month flagged reimbursement in this batch ($8.14M), equivalent to approximately 18.04% of that month's reimbursement.

Use both absolute amounts and rates, because a month with more claims can naturally have more flagged dollars. January 2010 has only three spillover claims and is not comparable with a full month.

[Monthly summary (CSV)](outputs/aws/2026-12-19/monthly_summary.csv)

![Monthly trends from AWS export](outputs/analysis/part5/07_monthly_trends.png)

**Business value:** the project provides a measurable way to prioritize a limited review queue, understand the financial exposure associated with alerts, and refine high-noise rules. None of the flagged dollars represent proven fraud, recovered funds or actual financial savings.

---

## 10. AWS Deployment and Cloud Evidence

The shared PySpark transformation pipeline was deployed to **AWS US East (Ohio), us-east-2**.

| Service | Purpose in this project | Evidence / status |
|---|---|---|
| Amazon S3 | Store raw batch, curated Parquet, reporting CSVs and code | [Raw](docs/aws_evidence/02_s3_raw.png) · [Curated](docs/aws_evidence/03_s3_curated.png) · [Reporting](docs/aws_evidence/04_s3_reporting.png) |
| AWS Glue 5.0 | Managed Spark ETL, detection rules and provider scores | [Configuration](docs/aws_evidence/05_glue_configuration.png) · [Successful run](docs/aws_evidence/06_glue_runs.png) |
| AWS Glue Crawler and Catalog | Discover partitioned analytical tables and provide metadata | [Crawler](docs/aws_evidence/07_glue_crawler.png) · [Catalog](docs/aws_evidence/08_glue_catalog.png) |
| Amazon Athena | Run SQL on cataloged data to validate results and examine business metrics | [Query history](docs/aws_evidence/12_athena_query_history.png) |
| AWS Lambda | Configured trigger to validate incoming batch and start Glue | [Trigger](docs/aws_evidence/09_lambda_trigger.png) |
| Amazon EventBridge and SNS | Configured job-state notification pipeline and confirmed SNS email subscription | [EventBridge](docs/aws_evidence/10_eventbridge_rule.png) · [SNS](docs/aws_evidence/11_sns_subscription.png) |
| AWS IAM | Restrict roles and permissions for service access | [Policy templates](infra/iam/) |

![AWS Glue run evidence — successful run and earlier failures](docs/aws_evidence/06_glue_runs.png)

The successful Glue run followed two failed attempts. I learned how required runtime arguments (`RAW_PATH`, `BATCH_ID`) and S3 IAM permissions affect a batch. The folder-marker write required troubleshooting scoped permissions rather than granting unrestricted bucket access. The packaged policy includes a proposed reproduction correction; it was not deployed again to validate that changed template.

![Five cataloged analytical tables](docs/aws_evidence/08_glue_catalog.png)

The five catalog tables support structured SQL analysis of claim flags, risk scores, rule metrics, tier summaries and monthly trends. Ten Athena queries are shown as completed; [SQL examples](sql/athena_analysis.sql) reconstruct the investigation queries from the evidence rather than representing a verbatim query-history export.

### Output data design

- **Raw zone:** input CSV files and readiness marker.
- **Curated zone:** five partitioned Parquet datasets by batch ID for efficient analytical queries.
- **Reporting zone:** five CSV exports and JSON run summary, suitable for BI imports.
- **Flagged-claims reporting extract:** includes rule-flagged claims plus claims from High-risk providers, so it is larger than the count of unique claim-rule flags.
- **Power BI:** a [dashboard design guide](powerbi/POWER_BI_GUIDE.md) is provided for executive KPIs, investigation queue, rule performance and claim drill-through. An implemented PBIX is not included.

---

## 11. Repository Structure and Reproduction

| Path | Purpose |
|---|---|
| [data/raw/](data/raw/) | Location of the four synthetic source CSVs |
| [src/fraud_pipeline/](src/fraud_pipeline/) | Shared configuration, transformation and pipeline orchestration |
| [run_local.py](run_local.py) | Local full pipeline runner |
| [part2_etl.py](part2_etl.py), [test_spark.py](test_spark.py) | Archived Spark environment smoke-test practice snapshots |
| [part4_detailed_analysis.py](part4_detailed_analysis.py), [part5_statistical_evaluation.py](part5_statistical_evaluation.py) | Recovered investigation and statistical evaluation exercises |
| [scripts/](scripts/) | Optional synthetic generator and plotting script |
| [glue/](glue/), [lambda/](lambda/), [infra/](infra/) | AWS job, event handlers, CLI deployment/teardown and IAM |
| [sql/](sql/) | Athena SQL investigation queries |
| [outputs/aws/2026-12-19/](outputs/aws/2026-12-19/) | Actual cloud aggregate CSVs and JSON summary |
| [outputs/analysis/](outputs/analysis/) | Aggregate retrospective analysis, sensitivity scenarios and charts |
| [outputs/curated/](outputs/curated/), [outputs/powerbi/](outputs/powerbi/) | Original local reference summaries and BI-ready aggregates |
| [outputs/figures/](outputs/figures/) | Original analytical charts and architecture |
| [docs/](docs/), [practice/](practice/) | Report, requirements, lineage, screenshots, troubleshooting and original practice variants |

### Run locally (Windows / VS Code)

Use Python 3.11, Java JDK 17 and the requirements file. Confirm all four input files are present in `data/raw/`. If using the verified input files, skip generation.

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

To reproduce the subsequent analyses against your newly generated local provider table:

```powershell
python part4_detailed_analysis.py --input outputs/reproduced/curated/provider_risk_scores.csv --output outputs/learning/reproduced_part4
python part5_statistical_evaluation.py --providers outputs/reproduced/curated/provider_risk_scores.csv --monthly outputs/reproduced/curated/monthly_summary.csv --out outputs/learning/reproduced_part5
```

Use the new output directory to preserve the original local and AWS evidence. The local and cloud tier totals and reimbursement reconcile; one provider score differs due to approximate provider-volume percentile cutoffs (local 760 versus AWS 764), without changing its tier.

For cloud replication, follow [the AWS and local walkthrough](docs/REPRODUCE.md). Review IAM policies, AWS region, costs, fresh resource names and cleanup scope before running infrastructure scripts. Never publish credentials or identifying data; keep provider- and claim-level analysis exports from the private companion archive separate from the public portfolio.

---

## 12. Limitations, Next Steps and Learning Outcomes

### Limitations

- Synthetic billing schemes are deliberately simulated; observed precision/recall do not establish real-world effectiveness.
- Labels are provider-level reference labels, not individual claims or adjudicated fraud outcomes. No automated approval, denial or legal conclusion is justified.
- Thresholds and weights are hand-designed and evaluated in the same batch. Independent validation and temporal evaluation are necessary.
- DRG and diagnosis peers do not fully account for provider specialty, geography, clinical severity or patient mix.
- The current code needs stronger monitoring, idempotency and handling of unknown labels before operational use.
- A successful Glue job is evidence of batch processing, not proof of automatic end-to-end SLA or email delivery.

### Future improvements

1. Validate rules on independently adjudicated, appropriately governed data.
2. Test a logistic regression or tree-based model on provider features against this transparent rule baseline.
3. Refine weak rules and optimize thresholds using investigation costs, positive-case capture and subgroup fairness.
4. Introduce historical provider baselines, incremental processing, data-quality alerts and robust event retry/idempotency controls.
5. Build the planned Power BI dashboard with appropriate access controls and investigation feedback.

### What I learned

This project helped me move from a local PySpark environment to managed AWS data pipelines, understand why a claim-level flag and a provider-level risk score differ, quantify the trade-off between detection and workload, and troubleshoot actual Java, Python, Glue argument and IAM issues. I preserved failed attempts and practice snapshots rather than treating the learning process as a finished production platform.

**Further reading:** [Detailed report](REPORT.md) · [Printable PDF](docs/Medical_Claims_Fraud_Detection_AWS_Learning_Report.pdf) · [Business requirements](docs/BRD.md) · [Data lineage](docs/DATA_LINEAGE.md) · [Practice and troubleshooting](practice/README.md) · [AWS evidence](docs/aws_evidence/README.md).

*This project is an educational demonstration of healthcare payment-integrity analytics. All metrics and financial exposure refer to the synthetic reference batch, not verified fraud, actual losses, savings or recovery.*
