# Medical Claims Fraud Detection on AWS

**Project author:** Mihir Bagadia  
**Project type:** Hands-on data engineering and business analytics learning project  
**Cloud execution:** December 19, 2026 | Ohio, `us-east-2`  
**Evidence and retrospective analysis:** December 22, 2026

## 1. Executive summary — turning billing data into an investigation queue

The purpose was to understand how an insurer or Special Investigations Unit (SIU) could screen a large collection of medical claims, explain suspicious billing patterns and prioritize reviews without asking investigators to examine every provider manually. This is a retrospective learning demonstration with synthetic Medicare-style source data, not a deployed fraud adjudication system.

I worked through local data exploration, Spark ETL, claim rules, provider scoring, evaluation, then AWS deployment. The full pipeline processed 558,464 claims and scored 5,392 providers. A successful cloud batch and five cataloged tables are evidenced by AWS screenshots and exported CSV/JSON results. The project uses rules rather than a trained machine-learning model.

| Metric (AWS batch) | Observed result |
|---|---:|
| Claims processed | 558,464 |
| Inpatient / outpatient | 40,647 / 517,817 |
| Beneficiaries in raw file | 138,000 |
| Providers / positive reference labels | 5,392 / 495 |
| Total reimbursement | $499,570,320 |
| Any-rule flagged claims | 32,094 (5.75%) |
| Reimbursement on flagged claims | $80,404,700 (16.09%) |
| High-risk providers | 276 (5.12% of providers) |
| High-risk precision / recall | 95.29% / 53.13% |
| High + Medium precision / recall | 82.47% / 76.97% |

**What this means:** 276 providers are a feasible starting queue compared with 5,392 total providers, and they contain 263 of the 495 reference-positive labels. However, 232 reference positives are outside High; a broader queue captures more at a cost. The flagged reimbursement is associated exposure, not money proven fraudulent, lost or recovered. No observed operational cost saving, prevention or business impact is claimed.

<!-- pagebreak -->

## 2. Business analysis — what problems were we addressing?

| Business question | Analysis performed | Decision enabled |
|---|---|---|
| Are claims reliable enough to screen? | Reconcile original and standardized tables; check claim IDs and amounts | Verify data before trusting downstream flags |
| Which bills deviate from plausible peers? | DRG/diagnosis medians, percentiles and date/duplicate checks | Identify records worth reviewing |
| Which providers show repeated behavior? | Aggregate claims, thresholds and rate-based qualification | Rank providers rather than isolated errors |
| Where is financial exposure concentrated? | Flagged dollars and total reimbursements by tier | Allocate investigation capacity and prioritize exposure |
| Which rules are useful or noisy? | Provider-label precision, recall, FPR, lift and overlap | Decide what to keep, revise or validate |
| How can a batch be operationalized? | AWS job, S3 data zones, catalog, Athena, event configuration | Make results repeatable, queryable and available |

### Stakeholders and requirements

- SIU analysts need an explainable claim/provider queue, rule IDs, supporting evidence and the ability to investigate.
- SIU managers need workload, precision, false positives, exposure and an adjustable review threshold.
- Finance needs total versus flagged reimbursement, exposure concentration and monthly trends.
- Data engineering needs reproducible ingestion, data integrity, traceable versions, permissions and monitoring.

The BRD defined targets rather than arbitrary dashboard numbers: High precision at least 80%; High FPR at most 1%; High + Medium recall at least 70%; batch processed within 15 minutes after upload; and every flag explainable. Targets were tested only where evidence exists.

### Why this scope?

Claims are high volume and can contain repeated events across providers and beneficiaries. Reviewing individual expensive claims alone misses patterns, and raw volume penalizes large providers. Comparing clinically similar billing groups and aggregating behavior gives a better starting point. The project deliberately does not predict individual patient fraud, deny claims or estimate recovered dollars. A real workflow needs auditors to investigate supporting documentation and resolve legitimate exceptions.

### Success criteria and constraints

An explainable baseline with transparent limitations was more valuable for this learning exercise than maximizing an in-sample metric. Operational choices also matter: cost of reviewing cases, cost of missing suspicious behavior, data availability, ability to appeal, reproducibility and privacy. The score supports triage, not automated enforcement.

<!-- pagebreak -->

## 3. Part 1–2 — data understanding and local ETL

The reference documents describe a synthetic dataset based on the Kaggle Healthcare Provider Fraud Detection Analysis schema. The four CSVs were byte-identical in the local ZIP and earlier deployment bundle. I reused existing files, skipping the generator; their source documentation identifies them as synthetic, but this packaging pass did not independently verify provenance by regenerating them.

| Source | Rows | Grain and relationship |
|---|---:|---|
| Train_Beneficiarydata.csv | 138,000 | One beneficiary; BeneID, birth/death, coverage, chronic conditions |
| Train_Inpatientdata.csv | 40,647 | One inpatient claim; dates, DRG, diagnosis/procedure codes, amount |
| Train_Outpatientdata.csv | 517,817 | One outpatient claim; diagnosis, dates, provider and amount |
| Train.csv | 5,392 | One provider; PotentialFraud label (495 Yes) |

The two claim tables share IDs and billing fields but differ in inpatient-specific attributes. A beneficiary can have many claims; a provider can serve many beneficiaries. Join to beneficiary demographics via BeneID; aggregate to Provider; attach PotentialFraud only after scoring. The provider label is not a claim-level verdict.

### ETL pseudocode

```text
read four CSV files
normalize empty and NA values to null
for each claim source:
    select and rename common fields
    cast dates and amounts; count diagnosis and procedure codes
    add claim type; fill non-applicable inpatient dates / DRG with null
union inpatient and outpatient by column name
left join beneficiary attributes on bene_id
derive age, stay length, duration, chronic count, claim month
reconcile row counts, unique IDs and reimbursement
```

The archived Part 2 console output recorded 558,464 claims and 17 standardized columns, then 28 enriched columns without losing records; 558,464 distinct claim IDs; $499,570,320 total reimbursement. The left join preserves claims even when beneficiary context is absent; a duplicate beneficiary key could multiply records, hence the importance of reconciliation. Broadcast joins are used for small beneficiary/peer lookups, not arbitrary joins. Null rule conditions become false in the engine, which is a caveat if missing data should trigger explicit quality alerts.

### What I learned in VS Code

PySpark needs a JVM, not just Python. The path with parentheses caused startup errors, Java was initially absent, and an import alias was missing. A basic range test established that Spark 3.5.3 worked before adding transformations. The supplied local ZIP preserves the smoke tests, not the later full Part 2 learning script; the shared transform code contains the full logic. For Part 4, a pandas conversion hit a missing distutils dependency; explicit exports are prerequisites for downstream analysis. See [practice notes](practice/README.md).

<!-- pagebreak -->

## 4. Part 3 — the 11 claim-level rules

A flag is a Boolean indication of a pattern; a claim may trigger more than one rule. We compute peer benchmarks within claim type or diagnosis group and use windows for repeated billing and temporal overlap. The score's provider-qualification minimums are separate from claim flags.

| ID | Claim flag condition (simplified) | Weight | Min hits / share for provider |
|---|---|---:|---|
| R01 | Repeated same beneficiary/provider/type/dates/diagnosis/amount; after first | 15 | 3 / 1% |
| R02 | Service starts after recorded death | 25 | 2 / 0% |
| R03 | Inpatient admission precedes prior max discharge; exclude R01 repeats | 15 | 2 / 2% |
| R04 | Inpatient amount > 2 × DRG median; ≥20 peer claims | 15 | 2 / 5% |
| R05 | Outpatient amount > 3 × diagnosis median and ≥$500; ≥30 peers | 10 | 3 / 2% |
| R06 | Stay ≤1 day and amount ≥ DRG 90th percentile; ≥20 peers | 10 | 2 / 3% |
| R07 | Attending physician missing | 5 | 3 / 1% |
| R08 | Reversed claim/stay dates or claim starts before birth | 5 | 2 / 0% |
| R09 | ≥3 outpatient claims for same beneficiary/provider/day | 10 | 6 / 2% |
| R10 | Amount above 99.5th percentile for claim type | 5 | 3 / 0.5% |
| R11 | Inpatient with zero Part A months or outpatient with zero Part B months | 5 | 2 / 0% |

**DRG and percentile explanation:** DRG is a diagnosis-related group, a grouping of comparable hospital stays. If a DRG median is $5,000 and its 90th percentile amount is $12,000, then a $12,500 one-day stay meets R06 (if enough peers). It means roughly 90% of peers have amounts at or below the benchmark, not 90% probability of fraud. R04 would also flag that $12,500 bill because it exceeds twice the median. These are illustrative amounts, not a real claim.

### Claim rules pseudocode

```text
group inpatient by DRG; compute count, median, p90
group outpatient by primary diagnosis; compute count, median
group by claim type; compute p99.5
group by physician; count distinct providers
join these benchmarks back to claims
use windows for duplicate keys, daily visit counts, prior inpatient discharge
for each of 11 rules: evaluate predicate; null -> false
rules_hit = sum(flags); any_rule = 1 if rules_hit > 0
store triggered rule IDs and peer amount ratio
```

Median is robust to extreme bills compared with the mean. Minimum peer counts avoid unstable benchmarks; percentiles make a relative cutoff possible. No clinical severity adjustment beyond coarse peers is claimed. Valid transfers, multiple legitimate procedures, data corrections and specialty differences can trigger these flags. They require human review.

<!-- pagebreak -->

## 5. Part 4 — provider features and risk scoring

A repeated pattern across claims indicates a different business concern than a single billing artifact. We aggregate claim counts, unique beneficiaries, total and flagged reimbursements, diagnosis counts, length of stay, physician network measures and the average ratio of claim reimbursement to peer median (case-mix cost index).

| ID | Provider rule | Weight | AWS peer threshold |
|---|---|---:|---:|
| P01 | Claims per beneficiary > eligible 95th percentile | 15 | 3.5455 |
| P02 | Share of claims with attending physicians across ≥5 providers > eligible p95 | 15 | 0.1000 |
| P03 | Mean peer-cost ratio > eligible p95 | 10 | 1.3234 |
| P04 | Mean inpatient diagnosis count > eligible p95 | 10 | 8.6579 |
| P05 | Total claims > all-provider 99th percentile | 5 | 764 |

P01–P03 require ≥20 claims; P04 requires ≥10 inpatient claims. These thresholds are relative to the observed batch, not universal insurance rules. P02's mean is over non-null physician-count comparisons; missing physicians may affect its interpretation. P05 is size-based, not specialty-adjusted, so legitimate high volume can be flagged.

```text
group claim flags by provider
calculate counts, ratios, sums and rule-specific hit counts
for each R rule:
    qualify if hits >= min_hits AND hits/total_claims >= min_share
calculate 5 P flags using eligible provider-percentile thresholds
risk_points = sum(weight * qualified flag across 16 rules)
risk_score = min(100, risk_points)
tier = High if score >= 40; Medium if >= 20; else Low
rank by descending score, then total reimbursement
join known provider labels to evaluate (not to calculate score)
```

Example: a provider qualifying for R02 (25), R01 (15) and P01 (15) scores 55 and enters High. One claim triggering R01 does not by itself qualify the provider: it must meet both the count and rate thresholds. Risk score is a rule-weighted index, **not** a calibrated fraud probability.

![Original risk score distribution](outputs/figures/risk_score_distribution.png)

*Local reference chart. AWS tier totals are identical; one provider's score differs due to the observed P05 threshold change.*

<!-- pagebreak -->

## 6. Part 5 — measuring the investigation strategy

The actual AWS export contains 495 positive and 4,897 negative reference labels, with no unknown labels. Precision asks how many selected providers have positive labels; recall asks how many of all positives were selected. FPR asks how many negatives were selected out of all negatives; false discovery rate (FDR) asks how many selected providers are negative. They answer different workload questions.

| Strategy | Selected | TP | FP | FN | TN | Precision | Recall |
|---|---:|---:|---:|---:|---:|---:|---:|
| High only (≥40) | 276 | 263 | 13 | 232 | 4,884 | 95.29% | 53.13% |
| High + Medium (≥20) | 462 | 381 | 81 | 114 | 4,816 | 82.47% | 76.97% |

High-only FPR = 13 / 4,897 = 0.27%; FDR = 13 / 276 = 4.71%. High + Medium FPR = 1.65%, FDR = 17.53%. The baseline positive prevalence is 9.18%, so High precision is about 10.38× the reference prevalence. The 20 threshold has the best in-sample F1 (0.796) in the recovered Part 5 sweep; selection should still depend on review capacity and validation.

![Confusion matrix from AWS provider scores](outputs/analysis/part5/01_confusion_matrix.png)

| BRD check | Result |
|---|---|
| High precision ≥80% | PASS — 95.29% |
| High FPR ≤1% | PASS — 0.27% |
| High + Medium recall ≥70% | PASS — 76.97% |
| Provider explanations agree with flags | PASS — 100% |
| Complete claim explanation audit | NOT TESTED in Part 5 |
| Upload-to-completion <15 minutes | NOT TESTED; successful job execution was 2m30s, not full automated SLA |

The evaluation script recomputes scores and tiers from config, checks binary flags and unique provider IDs, then sweeps thresholds and evaluates against the labels. It was re-run during packaging with the cloud-exported provider table, not a new model.

<!-- pagebreak -->

## 7. Ranking and threshold sensitivity

ROC AUC = **0.9344**; average precision = **0.8194**. These are retrospective ranking metrics on the synthetic reference labels, not generalization results. ROC plots recall against false-positive rate; PR plots precision against recall and is especially informative when positive labels are only 9.18% of the population. Average precision summarizes precision at increments of recall; it is not the same as threshold-specific precision.

![ROC curve](outputs/analysis/part5/03_roc_curve.png)

![Precision-recall curve](outputs/analysis/part5/04_precision_recall_curve.png)

*Both figures were newly regenerated using Part 5 on actual AWS output. Thresholds and comparison labels reflect this specific batch, not prospective or real-world performance.*

<!-- pagebreak -->

## 8. Rule governance — a strong screen still has weak rules

The original rules remain deployed as the baseline. Rather than hide weak rules, the evaluation identifies candidates for review using the BRD policy: review rules with precision below 30% or lift below 2× baseline. Claim-rule performance here uses provider-level qualification flags and provider labels; it is not proof of claim-level accuracy.

| Rule | Flagged providers | Precision | Interpretation |
|---|---:|---:|---|
| R04 inpatient upcoding | 46 | 100% | Small set of highly specific reference patterns |
| R06 short stay high cost | 38 | 100% | Rare, specific planted pattern |
| R02 after-death service | 100 | 98.00% | Strong signal but date correction may matter |
| P01 high claims per beneficiary | 218 | 97.71% | Repeated utilization signal |
| R07 missing physician | 306 | 73.20% | Broad, includes 82 reference negatives |
| R11 zero coverage months | 1,107 | 16.80% | 921 reference negatives, lift 1.83× |
| P05 high total claim volume | 57 | 26.32% | 42 reference negatives; volume alone weak |

![Reference rule precision chart](outputs/figures/rule_precision.png)

*Original local chart is preserved. For exact cloud measures use outputs/aws/2026-12-19/rule_performance.csv (P05 differs slightly).*

Rules can overlap; e.g. R05 and P03 qualify together for 156 providers, a 65.27% Jaccard overlap. Do not add rule-specific amounts or counts across rules: one claim or provider may appear multiple times.

### Counterfactual and why we didn't immediately change weights

Rebuild uncapped points with adjusted weights and reapply thresholds; never simply subtract weights from the capped 100 score. At High-only, removing R11 and P05 yields 261 selected, 257 TP and 4 FP (98.47% precision, 51.92% recall). The baseline has 263 TP and 13 FP. This reduces nine negative-label selections but loses six positives in the same batch. Reweighting or removal must be validated on another time period and specialist segments, with a governance approval. No deployed thresholds have been changed.

<!-- pagebreak -->

## 9. Business impact — how much work and exposure can be prioritized?

| Tier | Providers | Positive labels | Total paid | Flagged claim amount |
|---|---:|---:|---:|---:|
| High | 276 | 263 | $129.28M | $54.10M |
| Medium | 186 | 118 | $40.40M | $7.47M |
| Low | 4,930 | 114 | $329.89M | $18.84M |

High providers are only 5.12% of all providers, but account for 25.88% of all reimbursement and 67.28% of flagged reimbursement. Adding Medium raises the queue to 8.57% of providers and covers 76.57% of flagged reimbursement, with 118 more reference-positive labels and 68 more reference-negative labels. This allows the business to choose review capacity deliberately.

| Queue capacity | Positive labels selected | Precision | Recall |
|---|---:|---:|---:|
| 100 providers | 100 | 100% | 20.20% |
| 200 providers | 199 | 99.5% | 40.20% |
| 276 (High) | 263 | 95.29% | 53.13% |
| 462 (High + Medium) | 381 | 82.47% | 76.97% |
| 1,000 | 438 | 43.80% | 88.48% |

Relative to a hypothetical manual review of **all** 5,392 providers, High-only is a 94.88% smaller initial queue; High + Medium is 91.43% smaller. That is a scenario, not actual labor savings: the baseline in a real organization might already be targeted, and investigations may vary in complexity. Measure hours per case, true validated recoveries, appeal rates, queue aging and incremental detection compared with the existing process before claiming ROI.

![Original monthly flagged amount chart](outputs/figures/monthly_flagged_amount.png)

Monthly monitoring can highlight exposure spikes, but changes must be normalized for claim volume and case mix. The AWS monthly export shows October 2009 with $8.14M flagged (18.04% of that month's reimbursement). January 2010 contains only three records; do not compare its rate with full months. Batch date and service month are distinct.

<!-- pagebreak -->

## 10. Part 6 — cloud architecture and deployment decisions

![Reference architecture diagram](outputs/figures/architecture.png)

The same transformation functions run in local Spark and AWS Glue. The cloud job wraps the pipeline with runtime arguments and durable storage; it avoids copying the rule implementation into a second codebase.

```text
upload input CSVs to S3 raw/<batch_id>/
upload _READY after inputs are present
configured S3 event invokes trigger Lambda
Lambda verifies required files and passes batch paths to Glue
Glue reads, enriches, flags, scores, attaches labels and summarizes
write five curated Parquet tables partitioned by batch_id
write five reporting CSV datasets plus run_summary.json
run crawler -> Glue Data Catalog -> Athena SQL analysis
configured EventBridge terminal-state rule -> notify Lambda -> SNS
```

### Why these services?

S3 separates raw, curated and reporting data. Glue is managed Spark compute; jobs need not keep a cluster running between batches. Lambda reacts to a small readiness event rather than processing 558K records itself. Glue Catalog exposes schema/partitions and Athena queries the Parquet files without a permanent database server. Reporting CSVs are convenient for BI imports, while Parquet is columnar and useful for selective analytics. EventBridge filters Glue terminal job states; SNS provides a notification subscription.

### Observed versus configured

The console shows a successful Glue 5.0 run with 2 DPUs and G.1X worker type, preceded by two failed runs; the job duration was 2m30s, about 0.083 DPU-hours for that successful execution only. The crawler completed in 39 seconds and recorded five table/partition changes. Ten Athena queries are marked Completed. S3 trigger and EventBridge/SNS setup are visible; no invocation logs or received SNS email were supplied. Thus the data processing is demonstrated, not a proven exact-once automated SLA. The deployment scripts were packaged for replication, not executed by the assistant again.

<!-- pagebreak -->

## 11. AWS evidence — raw landing and curated outputs

All AWS screenshots are actual captures, with identifying information masked for public sharing. The account, personal details and query IDs were obscured, not recreated.

![S3 bucket zones](docs/aws_evidence/01_s3_bucket.png)

**Figure 11A.** S3 bucket with raw, curated, reporting, code and Athena result prefixes. The folder-marker object is evidence of the writer's directory behavior, not a data table.

![S3 raw batch](docs/aws_evidence/02_s3_raw.png)

**Figure 11B.** Raw batch date 2026-12-19, four input CSVs, and the _READY marker. The marker is an ingestion convention, not by itself proof of event delivery.

<!-- pagebreak -->

## 12. AWS evidence — output storage

![Curated S3 folders](docs/aws_evidence/03_s3_curated.png)

**Figure 12A.** Curated directories hold claim flags, provider scores, rule performance, tier and monthly summaries. The crawler discovers these Parquet partitions.

![Reporting S3 folders](docs/aws_evidence/04_s3_reporting.png)

**Figure 12B.** Reporting directory contains five CSV datasets plus run_summary.json. The actual AWS ZIP contains six exported files. The flagged claims extract has **101,054 unique claims**, not 32,094: 32,094 rule-flagged claims + 83,960 High-tier claims − 15,000 claims satisfying both. This gives investigation context, including non-flagged claims under High providers.

<!-- pagebreak -->

## 13. AWS evidence — managed Spark and troubleshooting

![Glue configuration](docs/aws_evidence/05_glue_configuration.png)

**Figure 13A.** Spark job type, Glue 5.0, Python 3, G.1X workers. The local code targets PySpark 3.5.3; the cloud wrapper uses the same package.

![Glue run history](docs/aws_evidence/06_glue_runs.png)

**Figure 13B.** Actual successful run (2m30s, 2 DPUs) and two previous failed runs. A missing RAW_PATH/BATCH_ID and S3 folder-marker PutObject permission were encountered and resolved during learning; console policy edits were not exported. A scoped marker permission correction is included as a proposed reproduction fix, without claiming a new cloud test.

<!-- pagebreak -->

## 14. AWS evidence — metadata and SQL readiness

![Crawler status](docs/aws_evidence/07_glue_crawler.png)

**Figure 14A.** Crawler state READY following a Completed run in 39 seconds, with five table and partition changes.

![Glue Data Catalog explorer](docs/aws_evidence/08_glue_catalog.png)

**Figure 14B.** Five tables under claims_fraud: claim_flags, monthly_summary, provider_risk_scores, rule_performance, tier_summary. These represent the queryable curated layer, not the underlying raw CSVs.

<!-- pagebreak -->

## 15. AWS evidence — event orchestration

![Lambda trigger](docs/aws_evidence/09_lambda_trigger.png)

**Figure 15A.** S3 trigger connected to the claims-fraud-etl-trigger Lambda. The handler checks the three mandatory input names; provider labels are optional. Duplicate events and partial/invalid batches remain operational risks.

![EventBridge rule](docs/aws_evidence/10_eventbridge_rule.png)

**Figure 15B.** Enabled rule filtering Glue Job State Change for claims-fraud-etl with SUCCEEDED, FAILED and TIMEOUT. The intended notification Lambda reads the job arguments and summary when successful, then publishes an SNS message; this configuration is not a delivery receipt.

<!-- pagebreak -->

## 16. AWS evidence — notifications and business queries

![SNS confirmed email subscription](docs/aws_evidence/11_sns_subscription.png)

**Figure 16A.** Standard SNS topic with confirmed email subscription. Personal endpoint and identifiers masked.

![Athena recent query history](docs/aws_evidence/12_athena_query_history.png)

**Figure 16B.** Ten queries show Completed, including DESCRIBE, SHOW TABLES, claim reconciliation, type breakdown, tier profile, provider ranking, exposure, evaluation, monthly trend and rule performance. The included SQL file reconstructs these business queries; the ZIP did not include saved Athena query text or individual query result exports.

<!-- pagebreak -->

## 17. Why this methodology? Alternatives and trade-offs

| Choice | Alternative | Why this choice / when to revisit |
|---|---|---|
| Transparent weighted rules | Logistic regression or gradient boosting | Traceable flags suit a first audit-oriented baseline; train a supervised model only with reliable labels and independent validation. |
| Peer median / percentile | Global amount cutoff / mean | DRG/diagnosis comparisons are less biased by extreme values; richer severity, specialty and geography adjustment would improve fairness. |
| Provider aggregation | Claim-only anomaly detection | Repeated billing behavior aligns with SIU provider queue; evidence remains available at claim level. |
| Counts plus minimum rates | Any single hit | Reduces isolated errors and measures repeated behavior; small providers may unfairly miss thresholds. |
| Precision/recall, PR, lift | Accuracy alone | An all-negative strategy would have 90.82% accuracy while finding no positives. Capacity and missed cases matter. |
| PySpark + Glue | pandas, SQL-only, EMR or EC2 | Local pandas could handle this batch and be simpler; Spark was deliberately learned for distributed joins, windows and portability. A persistent cluster increases administration. |
| Batch S3 and Parquet | Streaming, live database | Replayable snapshots and batch triage fit the prototype. Streaming can be warranted for prepayment latency, at higher complexity. |
| Athena + CSV BI interface | Redshift, direct database connection | SQL over existing curated data and simple reporting exports suit a batch demo; a warehouse can serve repeated concurrent production BI workloads. |
| CLI scripts + IAM | Terraform / CloudFormation | Manual/CLI resource creation made cloud concepts visible; infrastructure-as-code is preferable for repeatable production change control. |
| Event-driven Lambdas | Step Functions or scheduled execution | Small event handlers are a useful entry point; orchestrated state, retries, idempotency and observability should be hardened before production. |

The best alternative depends on the business. For a small one-off analysis, pandas or SQL may be less costly and easier. For production, combine reviewed clinical rules with validated models and human adjudication, cost-sensitive queue thresholds, a more representative label dataset, historical baselines, monitored feature drift, and formal oversight. Avoid adding complex tools merely for a portfolio checklist.

The source project also supplies a Power BI guide (17 DAX measures and four proposed pages). It is the planned business-consumption layer, not a finished dashboard. An actual dashboard could show executive KPIs, provider queue, rule performance and claim drill-through with role-based access. Do not publish a PBIX containing claim-level data.

<!-- pagebreak -->

## 18. Reproducibility, limitations and lessons learned

**Cross-environment reconciliation.** Local and cloud results agree on all 558,464 claims, 32,094 rule-flagged claims, $499.57M total reimbursement, $80.40M flagged reimbursement and risk tier counts. The local p99 volume threshold is 760 versus AWS 764; exactly one provider has a different P05 flag and risk score, but no risk tier changes. Approximate quantiles and execution partitioning can yield boundary differences; preserve thresholds per run instead of assuming identical scores. No exact runtime comparison is valid because local reference runtime 96.6s and AWS console job duration use different environments and measurement boundaries.

**Important limitations:**
- Synthetic patterns are planted and evaluated in the same batch; no generalization claim. Labels are potential provider fraud, not proven fraud or claim-level truth.
- Peer groups are coarse; legitimate high severity, high volume, transfers or missing data can cause flags. A single-year snapshot misses longitudinal behavior.
- Rule threshold weights are judgment-based; false-positive trade-offs and fairness need independent validation. Unknown-label handling in the shared summaries coalesces missing labels to zero: unsuitable for unlabeled production metrics without correction.
- Duplicate S3 notifications, concurrent runs, partial writes, unmarked schema changes and coarse permissions require more robust production controls. A _READY marker is not an exactly-once guarantee.
- Actual cloud job succeeded, but full upload-to-finish duration, automated invocation, notification delivery, Athena result data and production-scale security were not independently audited. No PBIX supplied.
- Data and detail outputs are held separately from public files, with screenshot identifiers masked. The reference BRD and historical reports are retained even where historical statements predate cloud execution.

### What I learned, in order
1. Understand the business grain and define targeted rules before opening the tools.
2. Resolve Python/JDK/PySpark environment issues and reconcile data at every stage.
3. Use group-based thresholds and windows rather than row-only comparisons.
4. Turn claim flags into interpretable provider scores with count and rate safeguards.
5. Inspect precision, recall, false positives, rule overlap and threshold sensitivity; report weak rules honestly.
6. Learn S3, IAM, Glue, Lambda, Data Catalog, Athena and SNS configuration through actual deployment errors and successful execution.

### Reproduction and artifact guide

See [README](README.md), [reproduction guide](docs/REPRODUCE.md), [BRD](docs/BRD.md), [practice notes](practice/README.md), [lineage](docs/DATA_LINEAGE.md) and [AWS evidence index](docs/aws_evidence/README.md). The shared source code, original reference charts, all twelve redacted screenshots, aggregate local/cloud outputs, recovered practice files and evaluation artifacts are in the GitHub archive. The complete row-level AWS export and raw data are in the private companion archive. Merge locally, do not commit the private data. The missing longer practice scripts can be added later.

**Source basis:** supplied code ZIP, earlier Part 6 ZIP, AWS results ZIP (batch 2026-12-19), twelve console screenshots, user-recorded local console output, original business requirements and report, recovered Part 4/5 scripts and new retrospective analysis. The design is educational, not production approval.


<!-- pagebreak -->

## 19. Appendix — tier distribution and threshold choice

![Reference tier overview](outputs/figures/tier_summary.png)

*Source: original local reference chart. Tier counts and dollar totals reconcile to the AWS export.*

![Threshold sensitivity from AWS scores](outputs/analysis/part5/02_threshold_sensitivity.png)

*Source: new Part 5 analysis based on the AWS provider export. Threshold 40 emphasizes precision; threshold 20 favors recall while increasing workload.*

<!-- pagebreak -->

## 20. Appendix — rule review and scenarios

![Rule performance from cloud provider labels](outputs/analysis/part5/05_rule_performance.png)

*The AWS rules are evaluated at provider level against reference labels.*

![Ablation comparison](outputs/analysis/part5/06_ablation_comparison.png)

*Recomputed score scenarios only. Removing or downweighting rules changes the selection; the deployed baseline was not changed.*

<!-- pagebreak -->

## 21. Appendix — monthly evaluation

![Monthly trends calculated from cloud export](outputs/analysis/part5/07_monthly_trends.png)

The monthly summary is based on service month. Compare both count and amount rates to distinguish a high-volume period from a disproportionate share of flagged payments. January 2010 is a three-claim partial period. It should not be used to infer a sudden real-world trend. All charts are descriptive and based on the supplied reference data.
