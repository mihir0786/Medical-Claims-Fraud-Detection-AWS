# Medical Claims Fraud Detection on AWS

**An end-to-end data analytics, business analysis and cloud data engineering learning project**  
**Author:** Mihir Bagadia | **Stack:** Python · PySpark · SQL · AWS S3 · AWS Glue · Lambda · Athena · EventBridge · SNS

Healthcare insurers receive large volumes of medical claims, but investigation teams have limited time to review suspicious billing. This project explores how an explainable, rules-based approach can transform raw healthcare data into a prioritized provider investigation queue. I started with local analysis in VS Code, implemented claim and provider risk rules using PySpark, evaluated their performance, and deployed the shared pipeline to AWS in US East (Ohio).

**Data disclosure:** This project uses fully synthetic, Medicare-style claims generated to reflect the structure and selected billing patterns of medical claims data. The four original input files were reproduced byte-for-byte with the generator at seed 42 and full scale. No real patient records are required. Results are experimental and cannot establish clinical validity, real-world fraud detection performance or actual financial savings.

The objective is not to declare a claim or provider fraudulent. It is to identify patterns that merit investigation, estimate associated financial exposure, and give investigators a transparent reason to review a case.

**Project snapshot:** 558,464 claims | 5,392 providers | 16 risk rules | $499.57M total reimbursement | 95.29% High-risk precision against synthetic provider labels.

[Detailed project report](REPORT.md) · [21-page PDF report](docs/Medical_Claims_Fraud_Detection_AWS_Learning_Report.pdf) · [Business requirements](docs/BRD.md) · [AWS deployment evidence](docs/aws_evidence/README.md)

---

## 1. End-to-End Project Workflow

The local and AWS pipelines share the same business rules and transformation code. The workflow progresses from data ingestion to investigation-ready results, rather than ending with an isolated statistical model.

```mermaid
flowchart TD
    A["Synthetic claims and beneficiary CSVs<br/>Inpatient, Outpatient, Beneficiary"]
    LBL["Synthetic provider labels<br/>Train.csv (evaluation only)"]
    A --> B["Local development<br/>VS Code + Python + PySpark"]
    B --> C["Standardize and enrich claims<br/>Union schemas + beneficiary join"]
    C --> D["Validate data<br/>Counts, unique IDs, reimbursement"]
    D --> E["Claim-level screening<br/>11 explainable rules"]
    E --> F["Provider feature engineering<br/>Aggregate counts, ratios and exposure"]
    F --> G["Provider-level screening<br/>5 peer-comparison rules"]
    G --> H["Weighted risk score<br/>0–100, High / Medium / Low"]
    H --> I["Provider labels added for evaluation<br/>Precision, recall, FPR, ROC / PR"]
    LBL --> I
    I --> J["Business analysis<br/>Review queue, rule performance, exposure"]
    B --> K["Deploy shared pipeline to AWS"]
    K --> L["Amazon S3 raw zone<br/>Four CSVs + _READY marker"]
    L -. "Configured event trigger" .-> M["Lambda checks required files"]
    M -. "Configured start-job path" .-> N["AWS Glue 5.0<br/>Run shared PySpark transformations"]
    L --> N
    N --> O["S3 curated zone<br/>Partitioned Parquet tables"]
    N --> P["S3 reporting zone<br/>CSV exports and JSON summary"]
    O --> Q["Glue Crawler and Data Catalog"]
    Q --> R["Amazon Athena<br/>SQL analysis and validation"]
    P --> S["Reporting-ready CSVs<br/>Risk scores, rule and monthly summaries"]
    N -. "Terminal state event" .-> T["EventBridge + notification Lambda"]
    T -. "Configured email path" .-> U["Amazon SNS"]
    R --> J
    S --> J
```

The diagram shows both the tested analytical workflow and the intended AWS orchestration. S3, Glue processing, curated outputs, the crawler/catalog and Athena execution are demonstrated. The Lambda trigger, EventBridge and SNS subscription are configured; a complete automated invocation and email delivery were not independently verified. The solid paths represent the demonstrated data-processing and analytical stages; the dotted paths represent configured automation. Solid S3-to-Glue linkage represents the successful job reading the raw inputs, not proof that S3 automatically launched that job. The workflow ends with Athena queries, analytical exports and business recommendations.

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

### A. Synthetic data: what was generated and why?

The project uses **four fully synthetic Medicare-style CSV files**, modeled on the schema of the Healthcare Provider Fraud Detection Analysis dataset. They were designed to mimic selected healthcare billing characteristics, rather than reproduce actual patient records or validated clinical distributions. The original supplied files used during the local and AWS exercises were independently regenerated with [generate_data.py](scripts/generate_data.py) at full scale (1.0), seed 42, and matched byte-for-byte.

The synthetic generator creates beneficiary attributes, provider activity, diagnosis and procedure codes, inpatient stays, outpatient encounters and reimbursement values. It then introduces simulated billing abnormalities and assigns a binary provider-level reference label. This gives the project a repeatable dataset for learning and evaluation without requiring sensitive patient records.

| Generation parameter / assumption | How it was represented | What it constrains |
|---|---|---|
| Scale and random seed | Full scale (1.0); seed 42 | Repeatability, not real-world representativeness |
| Entity and claim volume | 138,000 beneficiaries; 5,400 candidate providers; approximately 39,400 inpatient and 508,300 outpatient base claims before injected records | Final volumes differ after simulated patterns and exclusion of providers with no claims |
| Provider labels | 9.4% positive-provider sampling probability; actual used-provider prevalence 9.18% | This prevalence is an experimental assumption, not a measured industry fraud rate |
| Beneficiary attributes | Simulated age, coverage, state, chronic conditions and recorded death dates | Simplified demographics, not clinically validated populations |
| Claim coding and reimbursement | Generated code-like values and skewed cost distributions; different inpatient and outpatient patterns | Not official fee schedules, adjudicated payments or clinically validated coding relationships |
| Billing patterns | Simulated duplicates, overlapping stays, upcoding proxies, short expensive stays, post-death claims, split billing, high utilization and shared physician activity | Patterns overlap with the detection rules, which can make measured performance optimistic |
| Imperfect billing and hidden patterns | A subset of positive providers has no deliberately assigned scheme; some negative providers have messy records; ordinary noise is present | False positives and missed positives are possible even in synthetic data |
| Time | Primarily 2009 service dates, with a few spillover claims in January 2010 | A retrospective batch; no multi-year external validation |

These are design assumptions in the generator, not medical policy or evidence of how fraud occurs in actual populations. The rule thresholds and weights in Sections 5–7 are experimental analytical settings, not universal healthcare payment standards. No training or independent holdout dataset was used for the rule-based baseline. The evaluation measures agreement with the simulated provider labels, not confirmed fraud or recoverable losses.

### B. Input files, data grain and relationships

| Dataset | Rows | Columns | Grain | Purpose |
|---|---:|---:|---|---|
| `Train_Beneficiarydata.csv` | 138,000 | 25 | One beneficiary | Demographics, dates of birth/death, Part A/B coverage and chronic conditions |
| `Train_Inpatientdata.csv` | 40,647 | 30 | One inpatient claim | Admission/discharge dates, DRG, diagnoses, physicians and reimbursement |
| `Train_Outpatientdata.csv` | 517,817 | 27 | One outpatient claim | Dates, diagnoses, physicians and reimbursement |
| `Train.csv` | 5,392 | 2 | One provider | Simulated `PotentialFraud` label (Yes / No) for evaluation only |

**Combined claim count:** 40,647 inpatient + 517,817 outpatient = 558,464 claims.

**Provider label distribution:** 495 reference-positive providers (9.18%) and 4,897 reference-negative providers (90.82%). This imbalance matters when we evaluate the system: most providers are negative, so accuracy alone is misleading. A positive provider label does not make every claim submitted by that provider fraudulent.

```mermaid
erDiagram
    BENEFICIARY ||--o{ INPATIENT_CLAIM : BeneID
    BENEFICIARY ||--o{ OUTPATIENT_CLAIM : BeneID
    PROVIDER ||--o{ INPATIENT_CLAIM : Provider
    PROVIDER ||--o{ OUTPATIENT_CLAIM : Provider
    PROVIDER ||--|| PROVIDER_LABEL : Provider
```

| Key | How it is used |
|---|---|
| `BeneID` | Beneficiary identifier linking the claim to demographic and coverage data; many claims can belong to one beneficiary |
| `ClaimID` | Unique record identifier; used for reconciliation and deterministic duplicate-pattern ordering |
| `Provider` | Provider identifier linking multiple claims and the provider-level label; the grain used for risk scoring |
| `AttendingPhysician` | Used to count providers associated with a physician, supporting a shared-physician indicator |
| `DiagnosisGroupCode` (DRG) | Inpatient peer group for comparing reimbursement across broadly similar hospital stays |
| `ClmDiagnosisCode_1` | Primary diagnosis used as the outpatient reimbursement peer group |

The provider entity in the diagram is conceptual: it is derived by aggregating claims, rather than read from a separate provider master table. The provider label is joined **after scoring**, so the label itself does not directly determine the risk score.

### C. Basic data filtering and preparation for ETL

The goal of data preparation is to establish a common, reliable analytical grain while retaining unusual records that may be evidence of billing problems. This is not a workflow that automatically removes all outliers or duplicates.

| Preparation step | What the pipeline actually does | Why it matters |
|---|---|---|
| Read and inventory | Read CSV headers; inspect counts and raw columns during local practice | Understand the dataset and confirm expected inputs |
| Normalize missing values | Convert trimmed blank strings and `NA` to null | Make missing physician and optional fields easier to detect consistently |
| Standardize schema | Map source names to common claim IDs, dates, amounts and physician fields; cast dates and numeric values | Enable a reliable union and comparable calculations |
| Classify by claim type | Mark inpatient or outpatient explicitly; assign null to fields such as DRG and admission/discharge for outpatient records | Avoid applying hospital-stay rules to outpatient visits |
| Select useful fields | Keep a common 17-column claim schema; derive diagnosis and procedure-code counts from non-null source codes | Preserve features needed for screening without carrying every raw column |
| Merge claim files | Union inpatient and outpatient rows by column name; do not join them to each other on beneficiary | Preserve all 558,464 claim rows without a many-to-many multiplication |
| Enrich using beneficiary data | Left join on beneficiary ID, selecting coverage, state, age-related dates and chronic conditions | Preserve claims even where beneficiary information is missing |
| Reconcile | The local exercise checked claim rows, unique IDs and total reimbursement | Detect unexpected row loss, duplication or financial changes |

**What is filtered, grouped and sorted?**

- Inpatient claims are filtered separately to calculate DRG peer medians and percentiles; outpatient claims are filtered separately for primary-diagnosis peer benchmarks. These are analytical subsets, not permanent deletions from the claim table.
- Shared physician statistics exclude missing attending-physician IDs from the physician-to-provider relationship count.
- Duplicate patterns are grouped using beneficiary, provider, claim type, service dates, primary diagnosis and reimbursement. Within each group Spark orders by claim ID, then flags copies after the first.
- Overlapping stays are detected by ordering each beneficiary's records by admission date (then claim ID) and comparing the current admission with the maximum earlier discharge date.
- Same-day outpatient patterns are grouped by beneficiary, provider, claim type and start date; counting claims in that group does not require global row sorting.
- The provider table is grouped by provider ID and later ranked by risk score, followed by reimbursement. Service-month groupings support trend analysis.
- Minimum peer counts restrict when selected rules can fire; they do not remove small providers or claims from the main dataset. If a rule condition evaluates to null it is treated as not triggered by the current implementation, which is a limitation to monitor.

Suspicious duplicate submissions, date inconsistencies and extreme payments are **retained and flagged**, not silently deduplicated or discarded. A malformed record can be a data-quality issue rather than fraud; either way it deserves an auditable treatment. The pipeline does not globally sort a CSV by date or apply a blanket row filter to the original population.

### D. Data availability and reproducibility

Place the four verified synthetic CSVs in [data/raw/](data/raw/). Use them directly when available in your local clone; otherwise restore the original files or generate the reference batch:

```bash
python scripts/generate_data.py --seed 42 --scale 1.0
```

Generation is **optional** when the original inputs are already present. Do not overwrite input files that you wish to retain. Earlier data-lineage and raw-directory notes reflected the initial unverified provenance assessment; the later byte-for-byte check supersedes that assessment for these four files only. The AWS processing batch date (2026-12-19) is separate from the simulated 2009 dates of medical service.

---

## 4. Methodology: ETL, Validation and Feature Engineering

### A. Extract, transform and enrich

Building on the raw-data preparation in Section 3, the ETL creates one standardized claim table and enriches it with beneficiary information. The core steps, expressed as pseudocode, are:

```text
READ source CSVs and normalize missing values
STANDARDIZE inpatient and outpatient columns; retain claim type
UNION claims, then LEFT JOIN beneficiary data using beneficiary ID
DERIVE age, stay length, claim duration, chronic-condition count and service month
VALIDATE record counts, unique claim IDs and reimbursement in local checks
CALCULATE peer benchmarks, rule flags and provider-level features
```

The 17-column standardized schema becomes a 28-column enriched claim table. Age and length of stay are derived from dates; chronic-condition count is the number of chronic-condition codes marked 1. Claim duration and hospital length of stay are date differences, not inclusive day counts.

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
| Empirical peer comparisons rather than a fitted predictive model | Learn an interpretable baseline without a separate model-training workflow | Not a substitute for independent validation or clinically richer methods |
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

### A. The idea: from suspicious claims to provider investigations

One unusual claim may be a legitimate exception or data-entry error. Investigators need a way to distinguish isolated claim-level anomalies from recurring provider-level patterns. The system therefore works at **two different levels**:

- **Claim-level flag:** a particular claim matches one or more of the eleven rules. The claim is retained along with its reason codes for review.
- **Provider-level risk score:** a provider receives points for qualified claim-level patterns and any of the five provider-level rules it triggers. The resulting index is used to rank providers, not to declare fraud.

```mermaid
flowchart LR
    A["Individual claims"] --> B["11 claim rule flags"]
    B --> C["Count hits and share for each provider"]
    C --> D["Require both minimum hits and minimum share"]
    A --> E["Aggregate provider behavior"]
    E --> F["5 provider-level rules"]
    D --> G["Add weights for qualified rules only"]
    F --> G
    G --> H["Cap total at 100"]
    H --> I["High / Medium / Low"]
    I --> J["Rank by score, then reimbursement"]
```

### B. How the score is calculated

1. **Group claims by provider.** Calculate total claims, flagged claims, reimbursement and other provider features.
2. **Qualify each claim rule at provider level.** For each rule, calculate `flagged share = hits for that rule / all claims submitted by the provider`. Both the count and share must meet the rule-specific minimum in Section 5. This prevents a handful of unusual claims at a large provider from automatically adding a repeated-pattern weight.
3. **Evaluate the five provider rules.** These are direct provider-level comparisons with eligible peer thresholds, so the claim-rule hit/share conditions do not apply to them.
4. **Add the weights.** A qualified rule contributes its weight **once per provider**, regardless of how many individual claims activated it. An unqualified rule contributes zero.
5. **Cap the score and assign a tier.** Risk score = minimum of 100 and the total points. Sort the review queue by descending risk score, then descending total reimbursement.

The weights represent the relative importance assigned to signals in the project requirements; they are not learned probabilities or clinically calibrated estimates of risk.

### C. Worked example (illustrative provider)

Assume a provider submitted 100 claims. Three claims matched duplicate submission (R01), two matched service after recorded death (R02), and two matched outpatient reimbursement anomaly (R05). Its claims-per-beneficiary statistic also qualifies for P01. All other rules are unqualified.

| Rule | Observed hits or provider indicator | Qualification requirement | Qualified? | Points |
|---|---|---|---|---:|
| R01 — duplicate submission | 3 / 100 = 3% | At least 3 hits AND 1% share | Yes | 15 |
| R02 — service after death | 2 / 100 = 2% | At least 2 hits AND 0% share | Yes | 25 |
| R05 — outpatient cost anomaly | 2 / 100 = 2% | At least 3 hits AND 2% share | No | 0 |
| P01 — high claims per beneficiary | Above eligible peer cutoff | ≥20 claims and higher than peer p95 | Yes | 15 |
| Other rules | Not qualified | Rule-specific | No | 0 |
| **Total** | | | | **55** |

**Risk score = min(100, 15 + 25 + 0 + 15) = 55 → High risk.**

Even though R05 did not add points, its two individual claims remain flagged. The investigation reviewer can inspect them along with all contributing rule reasons. By contrast, 3 duplicate hits in a provider with 1,000 claims is just 0.3%, so R01 would not qualify at provider level despite meeting its count requirement.

### D. Risk tiers and what the business should do

| Risk tier | Score | Observed providers | Suggested action (BRD) |
|---|---:|---:|---|
| High | 40–100 | 276 | Prioritized SIU investigation; target within 10 business days |
| Medium | 20–39 | 186 | Desk review and supporting evidence; target within 30 days |
| Low | 0–19 | 4,930 | Monitor and sample; low risk is not automatic clearance |

The rule flags explain *why* a provider is selected. The priority ranking explains *which cases to review first*. If two providers have the same risk score, the one with more total reimbursement is ranked first because a larger payment portfolio can represent greater potential exposure. It is only a tiebreaker; a large payment total alone is not proof of improper billing.

**Important:** A risk score of 55 is not a 55% probability of fraud, and a score of 100 does not establish certainty. The score is an explainable ranking index. The next section evaluates whether its prioritization is useful against the known synthetic reference labels.

---

## 8. Results and Statistical Evaluation

### A. Why did we perform statistical evaluation?

Creating fraud-risk rules is only the first step. We need to know whether providers ranked highest by the rules actually correspond to the simulated positive reference labels, whether the system overlooks positive providers, and whether the review queue is practical for a business team. The evaluation is carried out **at provider level**, not claim level.

Our approach is to use the fixed risk score as a screening index, compare its selected providers with the known synthetic labels, and test how changing a score threshold alters investigation decisions. We do not train a model or claim out-of-sample predictive performance. Labels are used after scoring; however, because the generator introduces related billing patterns and both the evaluation and threshold analysis use the same batch, the results are optimistic and retrospective.

Source: [AWS run summary](outputs/aws/2026-12-19/run_summary.json) (December 19, 2026, Ohio) and [Part 5 evaluation outputs](outputs/analysis/part5/), calculated using the AWS-exported provider scores. The evaluation has 5,392 known labels and zero unknown labels.

### B. First, why precision and recall instead of accuracy?

Only 495 out of 5,392 providers (9.18%) have a positive reference label, while 4,897 (90.82%) have a negative label. This is an imbalanced dataset.

Imagine an approach that predicts **every provider as negative**. It would correctly classify all 4,897 negative-label providers, giving **90.82% accuracy**, while detecting zero of the 495 positive-label providers. Its recall would be 0%, and precision is undefined because nothing was selected. That is not useful to a fraud investigation team, even though its accuracy looks impressive.

In this business context, two mistakes matter in different ways:

- A **false positive** sends a negative-reference provider to investigation. It adds workload and may create unnecessary requests for records or disruption for a legitimate provider.
- A **false negative** misses a positive-reference provider. It can leave suspicious patterns outside the review queue.

A true positive (TP) is a selected positive-reference provider, and a true negative (TN) is a negative-reference provider that was not selected. Together with FP and FN, these make up the confusion matrix.

Precision tells us how productive the selected investigation queue is; recall tells us how much of the known positive population that queue covers. Neither is sufficient alone: selecting only one obvious case can yield perfect precision while missing most cases, and investigating every provider yields 100% recall while introducing substantial workload.

| Metric | Calculation | Plain-language meaning |
|---|---|---|
| Precision | TP / (TP + FP) | Of the providers we selected, what share has a positive reference label? |
| Recall (sensitivity) | TP / (TP + FN) | Of all positive reference providers, how many did we select? |
| False-positive rate (FPR) | FP / (FP + TN) | Of all negative reference providers, how many were selected unnecessarily? |
| False discovery rate (FDR) | FP / (TP + FP) | What share of the selected queue has a negative reference label? |
| F1 score | 2 × precision × recall / (precision + recall) | Harmonic mean of precision and recall; a balance indicator, not a business cost model |
| Accuracy | (TP + TN) / total providers | Overall agreement; reported as context, but not the primary decision criterion |

FPR and FDR are different: one measures the burden across all negative-reference providers, the other measures the negative-label share among investigators' cases. Both matter for payment integrity.

### C. Confusion matrices: what did we detect and miss?

The confusion matrix simply counts four outcomes when we treat a provider selected for review as a positive prediction. The words true and false refer to the **synthetic provider labels**, not verified fraud findings.

**High only: risk score ≥40**

| Actual synthetic reference label | Selected for review | Not selected | Total |
|---|---:|---:|---:|
| Positive | **263 (TP)** | 232 (FN) | 495 |
| Negative | 13 (FP) | **4,884 (TN)** | 4,897 |
| Total | 276 | 5,116 | 5,392 |

**High + Medium: risk score ≥20**

| Actual synthetic reference label | Selected for review | Not selected | Total |
|---|---:|---:|---:|
| Positive | **381 (TP)** | 114 (FN) | 495 |
| Negative | 81 (FP) | **4,816 (TN)** | 4,897 |
| Total | 462 | 4,930 | 5,392 |

![Comparison of confusion matrices for High and High plus Medium](outputs/analysis/part5/09_confusion_matrix_comparison.png)

*What the graph says:* Adding Medium reduces the number of missed positive providers from 232 to 114, but increases negative-label investigations from 13 to 81. The [original High-risk matrix](outputs/analysis/part5/01_confusion_matrix.png) is also preserved.

**Example calculations (High + Medium):** precision = 381 / 462 = 82.47%; recall = 381 / 495 = 76.97%; FPR = 81 / 4,897 = 1.65%. The same calculations at the High-only threshold give precision of 95.29%, recall of 53.13% and FPR of 0.27%.

**What if we interpret “above 20” literally?** Because scores are integers, `score > 20` is equivalent to `score >= 21`. It excludes the 64 providers scoring exactly 20, including 28 positive and 36 negative labels. This is a separate sensitivity scenario, not the configured High + Medium rule.

| Actual synthetic reference label — score >20 | Selected for review | Not selected | Total |
|---|---:|---:|---:|
| Positive | 353 (TP) | 142 (FN) | 495 |
| Negative | 45 (FP) | 4,852 (TN) | 4,897 |
| Total | 398 | 4,994 | 5,392 |

### D. Threshold selection: why consider both High and Medium?

A threshold is the minimum score required to select a provider for review. Lowering it broadens detection coverage, but can also bring more negative-label providers into the queue. Raising it usually increases precision and reduces workload at the cost of recall. The appropriate threshold is a business decision, not just a statistical one.

![Threshold sensitivity — precision, recall, F1 and FPR across minimum scores](outputs/analysis/part5/02_threshold_sensitivity.png)

*What the graph says:* The horizontal axis is the minimum risk score; the vertical axis shows four evaluation metrics. Read the vertical dashed lines at 20 and 40. Higher thresholds reduce recall because fewer providers are selected. Precision generally rises, while the F1 score peaks around the lower cutoff. At the highest thresholds, even perfect observed precision is not useful if nearly all positive-reference providers are missed. The stepped shape reflects discrete weighted scores.

| Metric | High only (≥40) | High + Medium (≥20) | Sensitivity: strictly >20 |
|---|---:|---:|---:|
| Providers reviewed | 276 | **462** | 398 |
| Population reviewed | 5.12% | 8.57% | 7.38% |
| True positives | 263 | **381** | 353 |
| False positives | **13** | 81 | 45 |
| False negatives | 232 | **114** | 142 |
| True negatives | 4,884 | 4,816 | 4,852 |
| Precision | **95.29%** | 82.47% | 88.69% |
| Recall | 53.13% | **76.97%** | 71.31% |
| FPR | **0.27%** | 1.65% | 0.92% |
| FDR | 4.71% | 17.53% | 11.31% |
| F1 score | 68.22% | **79.62%** | 79.06% |
| Accuracy (secondary) | 95.46% | 96.38% | 96.53% |
| Flagged reimbursement covered | $54.10M | **$61.57M** | $59.28M |

![Direct comparison of investigation workload, precision, recall and F1](outputs/analysis/part5/08_strategy_comparison.png)

*What the graph says:* Reviewing High + Medium requires only 8.57% of the provider population, versus 5.12% for High alone. The combined queue sacrifices 12.82 percentage points of precision in exchange for 23.84 percentage points of recall and an 11.40-point gain in F1.

**What did we learn from the sweep?** The best in-sample F1 was 79.62% at minimum scores 16–20 (the same selected queue because of the discrete score values). Threshold 20 is the configured and most interpretable boundary of the Medium tier. Threshold 40 is intentionally stricter for escalation to High. The strictly-above-20 variant is a useful intermediate operating point, but was not deployed as a separate tier.

| Business objective | Recommended operating point | Reason |
|---|---|---|
| Limited investigation resources or strict false-positive control | High only (≥40) | 276 cases, 95.29% precision and only 13 negative-label reviews; misses 232 positives |
| Broader detection and best observed precision-recall balance | High + Medium (≥20) | 462 cases, 76.97% recall and highest observed F1; adds 68 negative-label reviews relative to High only |
| Intermediate workload where a stricter review cutoff is required | Test >20 as a sensitivity scenario | 398 reviews and 71.31% recall; 0.92% FPR on this batch, but excludes score-20 providers and requires independent validation |

**Recommended workflow:** prioritize High cases for formal investigation and include Medium cases for a lower-cost desk review, escalating only when further evidence warrants it. This is consistent with the BRD and avoids treating every selected provider as a confirmed fraud case. High + Medium recall of at least 70% is the business coverage target, while High-only precision of at least 80% and FPR at most 1% are the stricter escalation targets. Applying the 1% High-only FPR target to the combined queue would be a different requirement; the configured combined queue has 1.65% FPR.

[Baseline metrics (CSV)](outputs/analysis/part5/01_baseline_metrics.csv) · [Full threshold sweep (CSV)](outputs/analysis/part5/02_threshold_sweep.csv)

### E. ROC and precision-recall curves: does ranking work across thresholds?

A confusion matrix measures one cutoff; it does not tell us whether risk scores generally rank reference-positive providers above reference-negative providers. These two curves evaluate the same fixed risk scores across cutoffs.

![ROC curve using AWS provider scores](outputs/analysis/part5/03_roc_curve.png)

*What the graph says:* The ROC curve plots recall (true-positive rate) against the false-positive rate. Its area under the curve is **0.9344**, compared with 0.5 for random ranking. This indicates strong discrimination on the synthetic batch: a randomly selected positive-reference provider tends to have a higher score than a randomly selected negative-reference provider (with tied scores counted appropriately). ROC AUC is not the percentage of fraudulent providers detected and does not identify the best review threshold on its own.

![Precision-recall curve using AWS provider scores](outputs/analysis/part5/04_precision_recall_curve.png)

*What the graph says:* Precision is plotted against recall as the threshold changes. Average Precision (AP) is **0.8194**, well above the positive-label prevalence baseline of 0.0918. Precision drops as the system attempts to capture nearly all positive providers. This helps estimate investigator workload at different levels of detection coverage. The PR curve is especially important here because the negative-reference population is much larger than the positive population; an apparently small FPR can still create many negative-label reviews.

ROC and PR complement the threshold table. We did not use ROC AUC alone because it can obscure workload and class-imbalance concerns. F1 also assigns equal emphasis to the two metrics, whereas missed cases and unnecessary investigations may have different costs in practice. Average Precision summarizes the ranking's precision-recall performance; it is not the precision of a specific queue.

[Curve points (CSV)](outputs/analysis/part5/03_roc_pr_points.csv) · [Evaluation summary (JSON)](outputs/analysis/part5/evaluation_summary.json)

### F. How the risk scores and risk tiers are distributed

![Risk score distribution — original local reference visualization](outputs/figures/risk_score_distribution.png)

*What the graph says:* Most negative-label providers are concentrated at low scores; positive-label providers are more common at higher scores. The distributions still overlap, particularly at lower scores. The vertical lines at 20 and 40 are tier boundaries. The logarithmic count axis helps show smaller high-score groups. This is the original local reference chart; AWS evaluation values below come from the actual cloud batch.

| Metric | Observed result |
|---|---:|
| Claims processed | 558,464 |
| Providers scored | 5,392 |
| Unique claims flagged by any claim rule | 32,094 (5.75%) |
| Total reimbursement | $499,570,320 |
| Reimbursement associated with flagged claims | $80,404,700 (16.09%) |
| High-risk providers | 276 (5.12% of providers) |
| High-only precision / recall | 95.29% / 53.13% |
| High + Medium precision / recall | 82.47% / 76.97% |
| ROC AUC / Average Precision | 0.9344 / 0.8194 |
| Successful Glue run | 2 min 30 sec; 2 DPUs |

| Tier | Providers | Reference-positive | Claims | Total paid | Flagged claim reimbursement |
|---|---:|---:|---:|---:|---:|---:|
| High | 276 | 263 | 83,960 | $129.28M | $54.10M |
| Medium | 186 | 118 | 37,911 | $40.40M | $7.47M |
| Low | 4,930 | 114 | 436,593 | $329.89M | $18.84M |
| **Total** | **5,392** | **495** | **558,464** | **$499.57M** | **$80.40M** |

![Risk tiers — original local reference visualization](outputs/figures/tier_summary.png)

*What the graph says:* High and Medium contain a small proportion of all providers, but a much greater share of positive labels. The reimbursement bars represent total payments in each tier, not flagged or fraudulent dollars. The large payment portfolio in Low is another reason to sample and monitor that tier.

### G. Why this set of evaluation methods instead of alternatives?

| Method selected | Alternative | Why the selected method is useful for medical claims | Important limitation |
|---|---|---|---|
| Confusion matrix; precision, recall and FPR | Accuracy alone | Makes missed detections and unnecessary reviews explicit in an imbalanced population | Depends on trustworthy labels and clear unit of analysis |
| Threshold sensitivity + review capacity | Single fixed cutoff without evaluation | Connects risk scores with investigator resources and the cost of missed patterns | Same-batch thresholds must be independently validated |
| PR curve and Average Precision, supported by ROC AUC | ROC AUC as the only ranking metric | Shows how queue yield changes with detection coverage when positive providers are uncommon | Neither metric proves financial benefit or clinical appropriateness |
| Rule performance and ablation | Treat all rules as equally reliable | Allows investigators to trace poor performance to specific screening logic | Rules overlap; single-rule results are not independent causal effects |
| Explainable provider-level weighted rules | Supervised classifier or unsupervised anomaly model | Can be implemented without a trained model, with explicit billing-related explanations and auditable review priorities | A well-validated model may improve coverage or ranking; the baseline is not proven superior |
| Flagged reimbursement and workload scenarios | Claim amount alone or assuming every flagged dollar is a loss | Connects detection to financial exposure and investigation volume without conflating exposure with recovery | Actual investigation cost and loss outcomes are unavailable |

The method is efficient **as a learning demonstration and a potentially useful triage design**, because a small case queue captures a large share of synthetic positive providers and each score has traceable contributing rules. We have not measured production investigation time, clinical correctness, loss reduction, or comparative model performance. More sophisticated models, independently labeled real-world data, cost-sensitive threshold optimization and random audits would be valuable extensions rather than excluded forever.

### H. Business requirements validation

| BRD requirement | Target | Observed | Status |
|---|---:|---:|---|
| High-tier precision | ≥80% | 95.29% | Pass |
| High-tier false-positive rate | ≤1% | 0.27% | Pass |
| High + Medium recall | ≥70% | 76.97% | Pass |
| Provider rule explanation agreement | 100% | 100% | Pass |
| Full claim explanation audit | 100% | Not independently tested | Open |
| Upload-to-completion duration | <15 minutes | Successful Glue job 2m30s, not full end-to-end SLA | Open |

[BRD checks (CSV)](outputs/analysis/part5/08_brd_checks.csv). Passing the tested requirements demonstrates that the synthetic prototype achieved its stated acceptance targets, not that a production system has been validated.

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

![Investigations selected against the number of positive reference providers identified](outputs/analysis/part5/10_investigation_capacity.png)

*What the graph says:* The ranked queue captures more simulated positive providers at each evaluated budget than the expected yield of random selection at the 9.18% base rate. For example, 100 ranked reviews identified 100 positive labels, versus about 9.18 expected under random review in this batch. The curve flattens at larger budgets: each additional review tends to contribute less. This is a retrospective simulation, not a guarantee about future investigations.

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

<details>
<summary>Original local rule-precision chart from the initial project</summary>

![Original local reference rule precision](outputs/figures/rule_precision.png)

*Original reference visualization:* compares rule precision and the baseline positive-label rate. It is retained for the learning history; the AWS rule-performance chart below is the primary evaluation because the approximate P05 cutoff differs slightly between runs.

</details>

![Rule performance using AWS provider labels](outputs/analysis/part5/05_rule_performance.png)

*What the graph says:* Some rules produce a highly precise but small queue, while others identify more positives with lower precision. R11 yields many negative-label reviews; P05 is also below the BRD's 30% rule-precision screening level. A low-precision signal might remain useful in combination with other rules, so we test the effect of removing it before recommending a change.

**Recommendation:** review R11 and P05 as candidates for reweighting, stronger eligibility logic or removal. A high volume of alerts is not the same thing as a useful rule.

#### Rule-removal experiment (not deployed)

| High-only scenario | Reviews | TP | FP | Precision | Recall |
|---|---:|---:|---:|---:|---:|
| Current sixteen-rule baseline | 276 | 263 | 13 | 95.29% | 53.13% |
| Recompute score without R11 and P05 | 261 | 257 | 4 | 98.47% | 51.92% |

Removing both weak rules in the counterfactual produces nine fewer false positives but also six fewer true positives. The preferred version depends on the cost of a review versus the cost of a missed case. The original AWS rules were retained; this was an evaluation experiment only.

[All score-recomputation scenarios (CSV)](outputs/analysis/part5/05_ablation_scenarios.csv)

![Ablation comparison](outputs/analysis/part5/06_ablation_comparison.png)

*What the graph says:* Recomputing scores after removing weak rules increases High-only precision slightly but lowers recall. Removing both R11 and P05 reduces negative-label cases from 13 to 4 (and the total review queue from 276 to 261). Six formerly detected positive labels are missed, so improvement is not unconditional. This is an ablation (remove a component and reevaluate), not a deployed change or causal proof.

### D. What does monthly monitoring show?

The monthly output tracks claim volume, total reimbursement, flagged amounts and flagged rates. October 2009 had the highest full-month flagged reimbursement in this batch ($8.14M), equivalent to approximately 18.04% of that month's reimbursement.

Use both absolute amounts and rates, because a month with more claims can naturally have more flagged dollars. January 2010 has only three spillover claims and is not comparable with a full month.

[Monthly summary (CSV)](outputs/aws/2026-12-19/monthly_summary.csv)

<details>
<summary>Original local monthly flagged-amount chart</summary>

![Original local reference monthly flagged reimbursement](outputs/figures/monthly_flagged_amount.png)

*Original reference visualization:* total, High-tier and rule-flagged reimbursement by service month. The AWS chart below preserves the later cloud-export evaluation.

</details>

![Monthly trends from AWS export](outputs/analysis/part5/07_monthly_trends.png)

*What the graph says:* The blue series is total reimbursement, the orange series is reimbursement submitted by High-tier providers, and the green series is reimbursement associated with flagged claims. October's green-series peak suggests a month to inspect. High-tier provider reimbursement and flagged reimbursement overlap and should not be summed. The chart displays 2009 full-month totals, not the three January 2010 spillover claims.

**Business value:** the project provides a measurable way to prioritize a limited review queue, understand the financial exposure associated with alerts, and refine high-noise rules. None of the flagged dollars represent proven fraud, recovered funds or actual financial savings.

---

## 10. AWS Deployment and Cloud Evidence

The shared PySpark transformation pipeline was deployed to **AWS US East (Ohio), `us-east-2`**, using the synthetic reference batch `2026-12-19`. This phase was an important part of my learning journey: I moved a working local data pipeline into a managed cloud environment, configured permissions, handled actual job failures, verified output storage, cataloged the datasets and queried the results in Athena.

The screenshots below are the actual AWS console evidence collected during the project. Account identifiers, personal details and selected identifiers were masked in the original public evidence package; the service configurations and observed execution statuses are preserved. The [AWS screenshot index](docs/aws_evidence/README.md) and [full learning report](REPORT.md) provide the same evidence with additional context.

### A. AWS architecture and why each service was used

```mermaid
flowchart TD
    R["S3 raw zone<br/>Batch CSVs and _READY marker"] --> G["AWS Glue 5.0 / PySpark<br/>ETL, flags, scores, summaries"]
    R -. "Configured ObjectCreated event" .-> L["Lambda ingestion trigger<br/>Check required inputs and batch ID"]
    L -. "Configured StartJobRun path" .-> G
    IAM["IAM service roles<br/>S3, Glue, logging and notification access"] --> G
    G --> C["S3 curated zone<br/>Five Parquet tables partitioned by batch_id"]
    G --> O["S3 reporting zone<br/>Five CSV datasets and run_summary.json"]
    C --> CR["Glue Crawler"]
    CR --> DC["Glue Data Catalog<br/>claims_fraud database"]
    DC --> A["Athena SQL queries<br/>Validation, tier analysis and exposure"]
    A --> Q["S3 Athena query results"]
    G -. "Configured terminal-state events" .-> E["EventBridge rule<br/>SUCCEEDED / FAILED / TIMEOUT"]
    E -.-> N["Notification Lambda<br/>Read summary or failure message"]
    O -. "Summary on success" .-> N
    N -.-> S["SNS topic / confirmed email subscription"]
```

Solid paths show the core processing, storage and SQL stages demonstrated during the deployment. Dotted paths show configured automation; the successful Glue run does not independently prove automatic trigger invocation or email delivery. No Power BI dashboard was implemented, and it is not part of the workflow.

| Service | Purpose in this project | Evidence / status |
|---|---|---|
| Amazon S3 | Store raw batch, curated Parquet, reporting CSVs, code and query results | [Bucket](docs/aws_evidence/01_s3_bucket.png) · [Raw](docs/aws_evidence/02_s3_raw.png) · [Curated](docs/aws_evidence/03_s3_curated.png) · [Reporting](docs/aws_evidence/04_s3_reporting.png) |
| AWS Glue 5.0 | Managed Spark ETL, detection rules and provider scores | [Configuration](docs/aws_evidence/05_glue_configuration.png) · [Successful run](docs/aws_evidence/06_glue_runs.png) |
| AWS Glue Crawler and Catalog | Discover partitioned analytical tables and provide metadata | [Crawler](docs/aws_evidence/07_glue_crawler.png) · [Catalog](docs/aws_evidence/08_glue_catalog.png) |
| Amazon Athena | Run SQL on cataloged data to validate results and examine business metrics | [Query history](docs/aws_evidence/12_athena_query_history.png) |
| AWS Lambda | Configured trigger to validate incoming batch and start Glue | [Trigger](docs/aws_evidence/09_lambda_trigger.png) |
| Amazon EventBridge and SNS | Configured job-state notification pipeline and confirmed SNS email subscription | [EventBridge](docs/aws_evidence/10_eventbridge_rule.png) · [SNS](docs/aws_evidence/11_sns_subscription.png) |
| AWS IAM | Restrict roles and permissions for service access | [Policy templates](infra/iam/) |

**Why these services rather than alternatives?** S3 separates storage from compute so batches can be retained and replayed without an always-running database. Glue runs the same PySpark code used locally, without maintaining an EMR or EC2 Spark cluster. Lambda handles small readiness events rather than processing the claims itself. Glue Catalog exposes schema and partitions; Athena runs on-demand SQL against the curated data instead of requiring a separate warehouse. Parquet is column-oriented for analytical queries, and CSV is convenient for reviewing or exporting results. The event-based notification path allows completion or failure to be communicated without polling manually; production deployments would require stronger retry, monitoring and idempotency controls.

### B. Amazon S3 — data landing and storage zones

The project uses a dedicated S3 bucket with a logical separation of inputs, code, transformed results and reporting outputs:

```text
s3://<project-bucket>/
├── raw/2026-12-19/       # original synthetic input CSVs + _READY
├── code/                  # Glue script and shared Python package
├── curated/               # partitioned Parquet tables
├── reporting/2026-12-19/ # CSV datasets and run_summary.json
└── athena-results/        # query result location
```

![AWS evidence 01 — S3 bucket and data zones](docs/aws_evidence/01_s3_bucket.png)

*What this screenshot shows:* the actual bucket with raw, curated, reporting, code and Athena-result prefixes. The zero-byte `curated_$folder$` object is a folder marker created by the writer, not an additional data table.

![AWS evidence 02 — raw batch input files and readiness marker](docs/aws_evidence/02_s3_raw.png)

*What this screenshot shows:* the four CSVs for the December 19 batch, plus the `_READY` marker. The marker is a convention for signaling that the batch inputs have been uploaded. It is not proof of exactly-once delivery or that automatic invocation took place.

### C. AWS Glue — managed Spark execution, IAM and troubleshooting

The [Glue job](glue/glue_job.py) imports the same `fraud_pipeline` package used by the local runner. The deployment script packages and uploads that shared code, then configures the Glue job. This avoids maintaining separate rule implementations for local and cloud execution.

| Glue parameter | Meaning |
|---|---|
| `JOB_NAME` | Name of the Glue job |
| `RAW_PATH` | S3 raw input location for the selected batch |
| `CURATED_PATH` | Destination prefix for partitioned Parquet tables |
| `REPORTING_PATH` | Destination prefix for per-batch reporting files |
| `BATCH_ID` | Identifies the processing batch, separate from medical service dates |

![AWS evidence 05 — Glue job details](docs/aws_evidence/05_glue_configuration.png)

*What this screenshot shows:* Spark job type, Glue 5.0, Python 3 and G.1X workers. Glue 5.0 aligns with Spark 3.5 used in the local development environment. The actual run used 2 DPUs.

![AWS evidence 06 — Glue job history: successful run and earlier failures](docs/aws_evidence/06_glue_runs.png)

*What this screenshot shows:* one successful run of approximately **2 minutes 30 seconds, using 2 DPUs**, after two failed attempts. This is evidence of real managed-cloud processing, not a simulated deployment. The successful job represents approximately 0.083 DPU-hours (2 × 150 seconds / 3,600), excluding other services and failed runs; it does not establish the end-to-end SLA or total cloud cost.

| Issue encountered in AWS | What I learned / how it was resolved |
|---|---|
| Missing required arguments `--RAW_PATH` and `--BATCH_ID` | Glue requires explicit runtime inputs when starting a batch manually. The input location and batch ID must be supplied along with the output locations. |
| S3 `PutObject` access denied on `curated_$folder$` | A role needs permission for the actual S3 object keys written by Glue, including the folder marker. The permissions issue was corrected during the console exercise; the packaged policy includes a proposed narrowly scoped marker permission correction. The precise live policy edit was not exported, and the revised template was not deployed again for verification. |
| Prior failed runs | Inspect run status and errors, correct the cause, then verify the successful run and output files. A configured job is not evidence of successful processing. |

The original learning evidence remains visible rather than hiding the failed attempts. [IAM policy templates](infra/iam/) and the [deployment walkthrough](docs/REPRODUCE.md) explain the setup and reproduction steps.

### D. Output data design — curated Parquet, reporting CSV and JSON

After the successful job, I verified the generated datasets in S3. The Glue job writes the five curated tables as Parquet partitioned by `batch_id`, then produces five CSV reporting datasets and a JSON summary.

![AWS evidence 03 — curated Parquet folders](docs/aws_evidence/03_s3_curated.png)

*What this screenshot shows:* curated table prefixes for claim flags, provider scores, rule performance, risk tiers and monthly summaries. Partitioning makes it possible to distinguish snapshots and query selected batches.

![AWS evidence 04 — reporting CSV and JSON folders](docs/aws_evidence/04_s3_reporting.png)

*What this screenshot shows:* five reporting dataset folders and `run_summary.json` under the batch date. The actual downloaded AWS export contains five CSVs and one JSON file.

| Output | Curated layer | Reporting layer | Business purpose |
|---|---|---|---|
| `claim_flags` | Parquet | — | Full claim-level screening and validation |
| `provider_risk_scores` | Parquet | CSV | Provider investigation priority and rule explanations |
| `rule_performance` | Parquet | CSV | Individual rule effectiveness and governance |
| `tier_summary` | Parquet | CSV | Risk distribution, reference labels and exposure |
| `monthly_summary` | Parquet | CSV | Service-month trend monitoring |
| `flagged_claims` | — | CSV | Investigation detail for rule-flagged claims or High-tier providers |
| `run_summary.json` | — | JSON | Batch-level counts, tier statistics and provider thresholds; intended notification summary |

The `flagged_claims` reporting extract is larger than the number of unique claims triggering claim rules. It includes **101,054 unique claims**: 32,094 rule-flagged claims plus 83,960 claims from High-risk providers, minus 15,000 claims in both groups. This distinction prevents overstating the claim-rule flag rate and allows investigators to see additional provider context.

The public repository preserves the [actual AWS aggregate CSVs and run summary](outputs/aws/2026-12-19/). Row-level investigation exports are kept separate from the public portfolio. No BI dashboard was implemented.

### E. Glue Crawler and Data Catalog — making S3 data queryable

A Glue crawler discovers schemas and partitions from the curated data and registers table metadata. This lets Athena query the Parquet files using named tables rather than manually defining every schema each time.

![AWS evidence 07 — Glue crawler completion and table discovery](docs/aws_evidence/07_glue_crawler.png)

*What this screenshot shows:* crawler state READY after a completed run lasting **39 seconds**, with five table changes and five partition changes. The crawler had finished; it was not actively running at the time of the captured state.

![AWS evidence 08 — five Glue Data Catalog analytical tables](docs/aws_evidence/08_glue_catalog.png)

*What this screenshot shows:* the `claims_fraud` database containing five tables: `claim_flags`, `monthly_summary`, `provider_risk_scores`, `rule_performance` and `tier_summary`. These represent the curated analytical layer, not the original raw CSV schema.

### F. AWS Lambda, EventBridge and SNS — configured batch orchestration

The project also configured event-based components to reduce manual work in a repeatable batch pipeline.

```text
S3 _READY event (configured)
    -> ingestion Lambda checks required input file names
    -> Lambda supplies batch arguments and calls Glue StartJobRun
Glue terminal job state (configured)
    -> EventBridge filters job state changes
    -> notification Lambda reads summary on success or failure message
    -> SNS publishes to the confirmed email subscription
```

![AWS evidence 09 — S3 event trigger connected to Lambda](docs/aws_evidence/09_lambda_trigger.png)

*What this screenshot shows:* S3 attached to the `claims-fraud-etl-trigger` Lambda. The [trigger handler](lambda/trigger_glue/handler.py) checks three mandatory input files; the provider-label file is optional. It passes the batch's raw location and ID, plus curated/reporting destinations, to Glue. The screenshot proves configuration, not an observed invocation.

![AWS evidence 10 — EventBridge rule for Glue terminal states](docs/aws_evidence/10_eventbridge_rule.png)

*What this screenshot shows:* enabled EventBridge rule matching Glue Job State Change events for `claims-fraud-etl` with `SUCCEEDED`, `FAILED` and `TIMEOUT`. The [notification Lambda](lambda/notify_results/handler.py) is designed to obtain the job arguments, read the JSON summary on success and send the batch status through SNS.

![AWS evidence 11 — confirmed SNS email subscription](docs/aws_evidence/11_sns_subscription.png)

*What this screenshot shows:* a confirmed email subscription on the `claims-fraud-alerts` SNS topic. The personal email endpoint is masked. A confirmed subscription is not an actual delivered job notification; delivery logs or a received email were not provided.

### G. Amazon Athena — SQL validation and business analysis

With the five curated tables registered, I used Athena to query the batch. This translates the cloud processing results into SQL-accessible analytical evidence and helps reconcile the AWS output against the local pipeline.

![AWS evidence 12 — ten completed Athena queries](docs/aws_evidence/12_athena_query_history.png)

*What this screenshot shows:* ten recent queries in Completed status, including metadata inspection and business analysis. The [Athena SQL file](sql/athena_analysis.sql) reconstructs these questions from the visible history; it is not a verbatim export of AWS query text or individual result files.

| Query category | Business or technical question answered |
|---|---|
| SHOW TABLES / DESCRIBE | Were the correct tables and fields cataloged? |
| Claim reconciliation | Do total claims, unique claims and reimbursement reconcile? |
| Inpatient vs. outpatient | Which claim types concentrate alerts and financial exposure? |
| Risk-tier analysis | How many providers fall into each risk tier? |
| Provider ranking | Which providers should be prioritized for review? |
| Exposure by tier | How much associated reimbursement is concentrated by risk tier? |
| Evaluation counts | How many positive and negative labels are selected or missed? |
| Monthly summary | How does flagged exposure change by service month? |
| Rule performance | Which rules are strong and which should be reviewed or refined? |

For example, this reconstructed reconciliation query shows how we can verify the actual batch without running the Spark pipeline again:

```sql
SELECT COUNT(*) AS total_claims,
       COUNT(DISTINCT claim_id) AS unique_claims,
       SUM(any_rule) AS flagged_claims,
       SUM(amount_reimbursed) AS total_reimbursement
FROM claims_fraud.claim_flags
WHERE batch_id = '2026-12-19';
```

The result expected from the saved batch aggregates is 558,464 claims, 558,464 unique claims, 32,094 rule-flagged claims and $499,570,320 total reimbursement. Individual Athena result files were not captured, so these expected reconciliation values come from the preserved batch outputs and local checks, not an invented Athena screenshot.

### H. Cloud replication, validation and what I learned

| Deployment stage | What to do when reproducing the project |
|---|---|
| 1. Cloud setup | Choose Ohio (`us-east-2`), authenticate AWS CLI or CloudShell, check account, permissions and budget; review the deployment and IAM files. |
| 2. Provision demo resources | Review [infra/deploy.sh](infra/deploy.sh), configure the bucket, roles, Glue job, Lambdas, EventBridge and SNS in a fresh dedicated environment. |
| 3. Land data | Upload the four approved synthetic CSVs to `raw/<batch_id>/`, then a single `_READY` marker. Verify files and any job run before starting another. |
| 4. Process and validate | Run or monitor Glue with required batch arguments, inspect results in S3, and reconcile aggregate counts and reimbursement. |
| 5. Catalog and query | Run the crawler, verify five tables in `claims_fraud`, configure Athena's results location, and query a single batch. |
| 6. Export and document | Save the reporting outputs and redacted console evidence, evaluate scores, and document actual results versus intended automation. |
| 7. Manage costs | Check for active jobs/crawlers, stop idle interactive compute if present and avoid rerunning jobs unnecessarily. Review storage/log costs and only tear down resources after saving evidence and explicitly checking the deletion scope. |

Use the [full step-by-step reproduction guide](docs/REPRODUCE.md) for environment variables and example commands. Do not execute the deployment or [teardown script](infra/teardown.sh) against live resources merely to reproduce documentation. No teardown or fresh deployment was performed as part of preparing this README.

**Key learning:** The cloud project is not simply a notebook uploaded to AWS. It connects raw files, shared Spark transformations, IAM permissions, partitioned storage, metadata discovery, SQL analysis, reporting export and configured event notifications. The successful AWS run and actual screenshots establish the completed stages; they do not establish that the full notification workflow or a production SLA was independently verified.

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
| [outputs/analysis/](outputs/analysis/) | Aggregate retrospective analysis, sensitivity scenarios and charts (including three README comparison figures derived from the stored CSVs) |
| [outputs/curated/](outputs/curated/) | Original local reference summaries |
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
5. Develop a governed investigation dashboard and incorporate investigator feedback as a future extension; no dashboard was built during this project.

### What I learned

This project helped me move from a local PySpark environment to managed AWS data pipelines, understand why a claim-level flag and a provider-level risk score differ, quantify the trade-off between detection and workload, and troubleshoot actual Java, Python, Glue argument and IAM issues. I preserved failed attempts and practice snapshots rather than treating the learning process as a finished production platform.

**Further reading:** [Detailed report](REPORT.md) · [Printable PDF](docs/Medical_Claims_Fraud_Detection_AWS_Learning_Report.pdf) · [Business requirements](docs/BRD.md) · [Data lineage](docs/DATA_LINEAGE.md) · [Practice and troubleshooting](practice/README.md) · [AWS evidence](docs/aws_evidence/README.md).

*This project is an educational demonstration of healthcare payment-integrity analytics. All metrics and financial exposure refer to the synthetic reference batch, not verified fraud, actual losses, savings or recovery.*
