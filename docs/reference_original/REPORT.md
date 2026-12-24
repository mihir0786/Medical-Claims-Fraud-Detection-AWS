# Medical Claims Fraud Detection on AWS: Project Report

**Author:** Mihir Bagadia  ·  **Stack:** Python, PySpark, AWS S3, AWS Glue, AWS Lambda, EventBridge, SNS, Power BI  ·  **Data:** 558,464 Medicare-style claims (synthetic, Kaggle schema)

## 1. Executive summary

This project builds an automated AWS pipeline that ingests 558,464 inpatient and outpatient claims, applies 16 documented fraud-risk rules, scores all 5,392 providers from 0 to 100, and ranks them for investigation. Every flag carries the rule IDs that fired, so an investigator can see why a provider was flagged.

Results from the reference run:

| Metric | Value |
|---|---|
| Claims processed | 558,464 (40,647 inpatient, 517,817 outpatient) |
| Claims flagged by at least one rule | 32,094 (5.7%), worth $80.4M of $499.6M reimbursed |
| High-risk providers | 276, of which 263 are labelled fraud: **95.3% precision** |
| High-tier false-positive rate | 0.27% of non-fraud providers (13 of 4,897) |
| Fraud caught in High + Medium tiers | 381 of 495 labelled-fraud providers (**77%**) |
| Money paid to High-tier providers | $129.3M (26% of all reimbursement, from 5% of providers) |
| Local runtime, full dataset | 97 seconds (Spark local mode, 1 CPU) |

Two rules performed poorly and are flagged for retirement under the governance policy: R11 "claims outside coverage" (17% precision) and P05 "very high claim volume" (28%). Reporting weak rules is part of the result: it shows the evaluation works.

> **Important:** the data is synthetic and the fraud patterns were planted by the generator, so rule precision here is higher than it would be on real claims. Section 9 explains this, and Section 10 shows how to rerun everything on the real Kaggle data.

## 2. Problem statement

Health insurers lose large sums to provider billing fraud, and Special Investigations Units can review only a small share of providers. Reviewing at random wastes investigator time, and pure machine-learning scores are hard to defend in an audit. The business needs a transparent, rule-based screen that:

1. flags suspicious claims and providers with documented logic;
2. scores every provider and ranks them by risk and dollar exposure;
3. measures how accurate each rule is, including how often it flags honest providers;
4. runs automatically whenever a new claims batch arrives.

Fraud patterns targeted:

| Pattern | What it looks like in claims | Rules |
|---|---|---|
| Upcoding | amounts far above peers for the same DRG or diagnosis; padded diagnosis lists; 1-day stays billed at full cost | R04, R05, R06, P03, P04 |
| Duplicate submissions | identical claims billed twice; one visit split into several same-day claims | R01, R09 |
| Phantom billing | services dated after the patient's death; overlapping hospital stays | R02, R03 |
| Unusual provider behavior | too many claims per patient; physicians shared across many providers; extreme amounts | P01, P02, P05, R10 |
| Billing irregularities | missing attending physician, impossible dates, no coverage | R07, R08, R11 |

## 3. Dataset

### 3.1 Source and schema
The pipeline uses the file layout of the public Kaggle dataset **"Healthcare Provider Fraud Detection Analysis"** (kaggle.com/datasets/rohitrox/healthcare-provider-fraud-detection-analysis). That dataset has roughly 40K inpatient and 518K outpatient claims, about 138K beneficiaries and roughly 5.4K providers, about 9% of them labelled potentially fraudulent. Labels are at the provider level, not the claim level.

The reference build uses a synthetic dataset with the same files and columns, created by `scripts/generate_data.py`, so it can be shared and regenerated freely. The pipeline reads either one without code changes.

| File | Rows (synthetic) | Grain | Key columns |
|---|---|---|---|
| Train_Inpatientdata.csv | 40,647 | hospital stay | BeneID, ClaimID, Provider, ClaimStartDt, ClaimEndDt, AdmissionDt, DischargeDt, DiagnosisGroupCode (DRG), ClmDiagnosisCode_1-10, ClmProcedureCode_1-6, InscClaimAmtReimbursed, DeductibleAmtPaid, AttendingPhysician, OperatingPhysician, OtherPhysician |
| Train_Outpatientdata.csv | 517,817 | outpatient visit | same, without admission, discharge and DRG |
| Train_Beneficiarydata.csv | 138,000 | patient | BeneID, DOB, DOD, Gender, Race, State, County, RenalDiseaseIndicator, NoOfMonths_PartACov/PartBCov, 11 ChronicCond_* flags (1 = yes, 2 = no), annual IP/OP reimbursement and deductible |
| Train.csv | 5,392 | provider | Provider, PotentialFraud (Yes = 495, 9.2%) |

### 3.2 How the synthetic data is generated
- **Providers.** 9.4% are fraudulent. Fraudulent providers are larger (more claims) and more likely to bill inpatient stays.
- **Schemes.** Each fraudulent provider runs a random subset of eight schemes, each with its own probability: upcoding 45%, high volume 50%, network physicians 40%, duplicates 35%, overlapping stays 35%, deceased patients 30%, split billing 30%, short stays 25%. About 15% run no scheme at all: "stealth" fraud that no rule can see, which keeps recall realistic.
- **Honest noise.** 6% of honest providers are "sloppy billers" with more duplicates, missing physicians and date errors. Natural variation in amounts also produces honest outliers. Both create realistic false positives.
- **Amounts.** Inpatient amounts come from a DRG base cost (median about $7,300) with noise and a length-of-stay effect. Outpatient amounts come from a diagnosis base cost (median about $134). Upcoded claims are multiplied 2.2-3.5x (inpatient) or 3.3-5x (outpatient).
- **Dates.** All claims fall in 2009, as in the Kaggle data. Honest claims always precede the patient's death date.

## 4. Architecture

![AWS architecture](outputs/figures/architecture.png)

1. **Land.** A batch of 4 CSVs is uploaded to `s3://<bucket>/raw/<batch_id>/`, followed by an empty `_READY` marker file. The marker means the job never starts on a half-uploaded batch.
2. **Trigger.** The S3 `ObjectCreated` event on `_READY` invokes the `trigger_glue` Lambda. It checks that the three required files are present and calls `glue.start_job_run` with the batch paths.
3. **Transform.** The Glue 5.0 job (Spark 3.5, 2 G.1X workers) runs the `fraud_pipeline` package: clean, join, apply 11 claim rules and 5 provider rules, score, tier and evaluate.
4. **Store.** Outputs go to two zones. The **curated** zone holds Parquet partitioned by `batch_id`; a Glue crawler catalogs it for Amazon Athena. The **reporting** zone holds one CSV per table per batch for Power BI, plus `run_summary.json`.
5. **Notify.** EventBridge catches the Glue "job state change" event and invokes the `notify_results` Lambda, which emails tier counts and dollar totals through SNS. No patient data goes into the email.

**Design choices to explain in an interview**

- *Why Glue, not one big Lambda?* Lambda has a 15-minute and 10 GB memory limit; window functions over 560K claims are a Spark job. Glue is serverless Spark, billed per second.
- *Why a `_READY` marker?* S3 fires one event per object; without a marker the job could start after the first of four files lands.
- *Why Parquet and CSV?* Parquet is columnar and cheap to query in Athena; CSV is the simplest import for Power BI.
- *Why rules, not a classifier?* Investigators and auditors need a reason for every flag, and labels are noisy provider-level suspicions. Rules give explainable flags; the labels are used to measure them.
- *Same code locally and in Glue.* `src/fraud_pipeline` holds pure DataFrame-in, DataFrame-out functions. `run_local.py` and `glue/glue_job.py` are thin wrappers, so everything tested locally runs unchanged on AWS.

## 5. Methodology

### 5.1 Clean and standardize (`transform.read_inputs`, `standardize_claims`)
- Read all four CSVs as strings; convert `"NA"` (Kaggle) and blanks (synthetic) to null.
- Map inpatient and outpatient claims to one schema with `claim_type`, cast dates and amounts, and count diagnosis and procedure codes per claim. Outpatient rows get null admission, discharge and DRG.
- Union both claim types: 558,464 rows.

### 5.2 Enrich (`enrich_claims`)
- Broadcast-join beneficiaries: date of birth and death, state, Part A/B coverage months, renal disease, chronic-condition count.
- Derive length of stay, claim duration, patient age at service and claim month.

### 5.3 Peer benchmarks (`apply_claim_rules`)
Rules compare each claim to its peers rather than to a fixed dollar limit, because a $40,000 stay is normal for one DRG and extreme for another:

- per DRG: claim count, median and 90th-percentile amount (`percentile_approx`);
- per outpatient primary diagnosis: claim count and median amount;
- per claim type: 99.5th-percentile amount;
- per attending physician: number of distinct providers they bill through.

`peer_amount_ratio = amount / peer median` is kept on every claim and becomes the provider's case-mix-adjusted cost index.

### 5.4 Claim-level rules (window functions)
```python
# R01 duplicates: every copy after the first identical claim
w_dup = Window.partitionBy("bene_id", "provider_id", "claim_type", "claim_start", "claim_end",
                           "primary_diagnosis", "amount_reimbursed").orderBy("claim_id")
R01 = row_number().over(w_dup) > 1

# R03 overlapping stays: admitted before an earlier stay's discharge
w_stay = Window.partitionBy("bene_id").orderBy("admission_date", "claim_id") \
               .rowsBetween(Window.unboundedPreceding, -1)
R03 = is_inpatient & (max("discharge_date").over(w_stay) > admission_date) & (R01 == 0)

# R09 split billing: 3+ outpatient claims, same patient, provider and day
R09 = is_outpatient & (count("*").over(Window.partitionBy("bene_id", "provider_id",
                                                          "claim_type", "claim_start")) >= 3)
```
Each claim gets 11 binary rule columns, `rules_hit`, `any_rule` and a readable `rules_triggered` string such as `"R04, R10"`.

### 5.5 Provider aggregation and provider rules
Claims are grouped by provider into 30+ features (Section 6). Provider rules compare each provider with the 95th percentile of peers that have at least 20 claims (`approxQuantile`). Thresholds in the reference run: claims per beneficiary 3.55, shared-physician claim share 0.10, case-mix cost index 1.32, inpatient diagnosis codes 8.66, total claims 760 (99th percentile).

### 5.6 Risk scoring
A claim rule counts toward a provider only when it fires often enough to be a pattern: at least *min hits* claims AND at least *min share* of the provider's claims. This stops one accidental duplicate from flagging a large hospital.

`risk_score = min(100, Σ weight of every rule the provider trips)`

Weights reflect severity and evidence strength: billing after death = 25; duplicates, overlapping stays, inpatient upcoding, claims per beneficiary, physician network = 15; weaker signals = 5-10. Tiers: **High ≥ 40**, **Medium 20-39**, **Low < 20**. `investigation_priority` orders providers by score, then by dollars reimbursed.

### 5.7 Evaluation against labels
For each rule and tier, the pipeline counts providers flagged, true positives (labelled fraud) and false positives, then reports:

- **precision** = TP / flagged: of the providers we send to investigators, how many are suspicious;
- **false discovery rate** = FP / flagged = 1 - precision: the business meaning of "false-positive rate", wasted investigations;
- **false-positive rate** = FP / all non-fraud providers: how much of the honest population we bother;
- **recall** = TP / all fraud providers;
- **lift** = precision ÷ the 9.2% base rate.

Both false-positive definitions are reported, because interviewers often mean different things by the term.

### 5.8 Business Requirements Document
`docs/BRD.md` documents the objectives and targets, data requirements, all 16 rules with logic, thresholds and weights, scoring and tiers, the investigation workflow and SLAs, reporting KPIs, security and PHI requirements, and the rule-governance policy. `src/fraud_pipeline/config.py` is the executable copy of the BRD rule table.

## 6. Features engineered

**Claim level** (on every claim): claim_type, length of stay, claim duration, patient age at service, chronic-condition count, renal disease, Part A/B coverage months, number of diagnosis and procedure codes, DRG peer median and 90th percentile, diagnosis peer median, peer_amount_ratio, physician_provider_count, the 11 rule flags, rules_hit, rules_triggered.

**Provider level** (`provider_risk_scores.csv`, one row per provider):

| Feature | Definition | Signal |
|---|---|---|
| total_claims, inpatient_claims | claim counts | size, care mix |
| unique_beneficiaries, claims_per_beneficiary | distinct patients; claims ÷ patients | volume inflation (P01) |
| unique_attending_physicians | distinct attending physicians | staffing pattern |
| total_reimbursed, avg_claim_amount, avg_inpatient_amount, avg_outpatient_amount | dollars | exposure |
| case_mix_cost_index | mean of amount ÷ peer median | systematic overbilling (P03) |
| avg_diagnosis_codes_inpatient | diagnosis codes per stay | diagnosis padding (P04) |
| shared_physician_claim_share | share of claims whose physician bills for ≥ 5 providers | collusion network (P02) |
| avg_length_of_stay, avg_beneficiary_age, avg_chronic_conditions | patient and care profile | context for investigators |
| R01_count … R11_count | flagged claims per rule | pattern strength |
| flagged_claims, flagged_claim_share, flagged_amount | totals across rules | potential financial exposure |
| R01_flag … P05_flag, risk_points, risk_score, risk_tier, rules_triggered, investigation_priority | scoring output | the investigation queue |

## 7. Results

### 7.1 Risk tiers

| Tier | Providers | Labelled fraud | Precision | False-positive rate | Share of fraud caught | Reimbursed | Flagged-claim $ |
|---|---|---|---|---|---|---|---|
| High | 276 | 263 | 95.3% | 0.27% | 53.1% | $129.3M | $54.1M |
| Medium | 186 | 118 | 63.4% | 1.39% | 23.8% | $40.4M | $7.5M |
| Low | 4,930 | 114 | 2.3% | n/a | 23.0% | $329.9M | $18.8M |

![Tier summary](outputs/figures/tier_summary.png)

All three BRD targets are met on this data: High-tier precision 95% (target 80%), High-tier false-positive rate 0.27% (target 1%), High + Medium recall 77% (target 70%). The 114 fraud providers left in the Low tier are mostly the "stealth" providers that run no detectable scheme; no rule set can find them, and finding them would need other data such as tips, medical records or network analysis.

![Risk score distribution](outputs/figures/risk_score_distribution.png)

Non-fraud providers average a score of 2.0 (maximum 50); labelled-fraud providers average 41.2 (median 40).

### 7.2 Rule performance

| Rule | Providers flagged | Precision | False-positive rate | Recall | Claims flagged | Claim $ flagged |
|---|---|---|---|---|---|---|
| R01 Duplicate claim | 195 | 64% | 1.45% | 25% | 3,943 | $5.2M |
| R02 After death | 100 | 98% | 0.04% | 20% | 973 | $1.3M |
| R03 Overlapping stay | 121 | 56% | 1.08% | 14% | 1,453 | $13.8M |
| R04 Inpatient upcoding | 46 | 100% | 0.00% | 9% | 1,250 | $34.1M |
| R05 Outpatient upcoding | 177 | 88% | 0.45% | 31% | 5,566 | $6.3M |
| R06 Short stay, high cost | 38 | 100% | 0.00% | 8% | 691 | $10.8M |
| R07 Missing physician | 306 | 73% | 1.67% | 45% | 3,413 | $3.8M |
| R08 Date integrity | 190 | 58% | 1.61% | 22% | 941 | $1.1M |
| R09 Split billing | 163 | 66% | 1.12% | 22% | 8,510 | $1.2M |
| R10 Extreme amount | 186 | 70% | 1.12% | 26% | 2,755 | $18.4M |
| R11 Outside coverage | 1,107 | **17%** | **18.8%** | 38% | 5,316 | $4.9M |
| P01 Claims per beneficiary | 218 | 98% | 0.10% | 43% | n/a | n/a |
| P02 Physician network | 214 | 86% | 0.61% | 37% | n/a | n/a |
| P03 Case-mix cost index | 218 | 78% | 1.00% | 34% | n/a | n/a |
| P04 Diagnosis padding | 55 | 98% | 0.02% | 11% | n/a | n/a |
| P05 Claim volume | 58 | **28%** | 0.86% | 3% | n/a | n/a |

![Rule precision](outputs/figures/rule_precision.png)

What the rule results show:

- **No single rule finds most fraud.** The best recall is 45% (R07). Combining rules in the score is what lifts High + Medium recall to 77%.
- **Upcoding rules are the money rules.** R04 and R06 flag only 1,941 claims but $44.9M, because inpatient stays are expensive.
- **R11 is noise.** Patients without coverage are spread at random, so large providers trip it by chance. Its 1.8x lift comes from provider size, not fraud. The governance policy retires it.
- **P05 rewards size, not fraud.** Big legitimate hospitals bill many claims. Volume is better captured relative to patients (P01, 98% precision).
- **Data-quality rules (R07, R08) mix fraud and sloppiness.** Moderate precision is expected; they carry low weight (5) for that reason.

### 7.3 Exposure over time

![Monthly exposure](outputs/figures/monthly_flagged_amount.png)

Flagged dollars track total reimbursement month to month, which is expected for fraud spread through the year. In production a sudden jump in flagged share would be the first alert to watch.

## 8. Technologies

| Layer | Technology | Used for |
|---|---|---|
| Language | Python 3.11/3.12 | everything |
| Processing | PySpark 3.5 (DataFrame API, window functions, percentile_approx, approxQuantile) | cleaning, rules, aggregation |
| Storage | Amazon S3 (raw, curated, reporting, code prefixes), Parquet, CSV | data lake zones |
| ETL | AWS Glue 5.0 job, Glue Data Catalog + crawler | serverless Spark, schema for Athena |
| Orchestration | AWS Lambda (Python 3.12), S3 event notifications, Amazon EventBridge | trigger and completion events |
| Alerting | Amazon SNS | email summary |
| Security | IAM roles with least-privilege inline policies, S3 block public access, SSE-S3 encryption | |
| Query | Amazon Athena (optional) | SQL over curated Parquet |
| BI | Power BI Desktop, DAX | dashboards and KPIs |
| Data generation and charts | NumPy, pandas, Matplotlib | synthetic data, figures |
| Infrastructure | AWS CLI scripts (`infra/deploy.sh`, `teardown.sh`) | reproducible deployment |

## 9. Limitations

1. **Synthetic data flatters the rules.** The generator planted the exact patterns the rules look for, so 95% precision is an upper bound. On the real Kaggle data expect noticeably lower precision and recall; report those numbers if you rerun on it.
2. **Labels are provider-level suspicions.** "PotentialFraud = Yes" is not proof, and there are no claim-level labels, so claim-rule accuracy is measured indirectly through providers.
3. **Thresholds were set by judgment**, not optimized. A next step is to tune min hits, min share and weights on a validation split, or fit a logistic regression on the rule flags to learn weights.
4. **Peer groups are coarse.** Comparing by DRG or primary diagnosis ignores specialty, region and patient severity; a cardiology center will look expensive next to a general clinic.
5. **Static, one-year snapshot.** No trend features (sudden billing spikes) and no real-time scoring.
6. **Stealth fraud is invisible to rules.** About 23% of fraud providers stay in the Low tier.
7. **Power BI files are not in the repo.** The `.pbix` is built by hand from `powerbi/POWER_BI_GUIDE.md`.
8. **The AWS deployment is scripted but was not executed in this build.** The Glue code path was tested locally in Spark and the trigger Lambda with a stubbed AWS client. Run `infra/deploy.sh` in your own account to verify end to end, and screenshot the Glue run and S3 outputs for the README.

## 10. How to replicate

### 10.1 Local (about 5 minutes)
```bash
git clone https://github.com/<you>/claims-fraud-detection-aws.git
cd claims-fraud-detection-aws
python -m venv .venv && source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements.txt                          # Spark needs Java (17 recommended)
python scripts/generate_data.py                          # under a minute, writes data/raw/*.csv
python run_local.py                                      # ~1-2 min, writes outputs/
python scripts/make_charts.py                            # figures for the README
```
To use the real data, download the Kaggle dataset, rename the four training files to the names in Section 3.1, place them in `data/raw/`, and run `run_local.py`.

### 10.2 AWS
```bash
aws configure                                            # an account you control
export AWS_REGION=us-east-1 ALERT_EMAIL=you@example.com
bash infra/deploy.sh                                     # bucket, roles, Glue job, Lambdas, rule
BATCH=$(date +%F)
aws s3 cp data/raw/ s3://<bucket>/raw/$BATCH/ --recursive
aws s3 cp /dev/null s3://<bucket>/raw/$BATCH/_READY      # starts the pipeline
bash infra/teardown.sh                                   # when finished, to stop all charges
```

### 10.3 Power BI
Open Power BI Desktop, load the five CSVs from `outputs/powerbi/`, then follow `powerbi/POWER_BI_GUIDE.md` (model, 17 DAX measures, 4 pages). Export page screenshots into `docs/images/` for the README.

### 10.4 Publishing on GitHub
- Commit code, docs, `outputs/figures/` and the small summary CSVs. Do not commit `data/raw/` (regenerated in under a minute) or real claims data (PHI). Check the Kaggle dataset's license before redistributing its files; linking to it is safest.
- Pin the README with the architecture diagram, the tier table and the rule-precision chart.

## 11. Resume alignment and interview notes

Your resume bullets match this build: 558K claims (500K+), S3 + Glue + Lambda, 16 rules in a BRD (15+), upcoding, duplicate and unusual-behavior patterns, and a Power BI KPI set including risk scores, false-positive rates and financial exposure. Two accuracy points:

- Say "synthetic Medicare claims modeled on the Kaggle provider-fraud dataset", or rerun on the Kaggle data and quote those numbers.
- The Power BI dashboard and AWS deployment exist only once you build and run them; do both before interviews so you can show screenshots.

Questions to prepare:

1. Why rules instead of a model? Explainability and audit, noisy labels; rules measured against labels; a model could later learn rule weights.
2. How do you define false-positive rate? Both definitions, and which the business cares about (wasted investigations = false discovery rate).
3. Why was R11 weak, and what would you do? Size artifact; retire it; governance policy.
4. How does the pipeline avoid running on partial uploads? The `_READY` marker and file check in the trigger Lambda.
5. How would you scale to 50M claims? Same Spark code, more Glue workers, partition by month, incremental batches.

## Appendix: file guide

| File | What it does |
|---|---|
| `scripts/generate_data.py` | builds the 4 synthetic CSVs with planted fraud schemes |
| `src/fraud_pipeline/config.py` | rule catalogue, thresholds, weights, tiers (BRD section 5 in code) |
| `src/fraud_pipeline/transform.py` | all PySpark logic: clean, enrich, 11 claim rules, provider features, 5 provider rules, scoring, evaluation, summaries |
| `src/fraud_pipeline/pipeline.py` | orchestrates the transforms; returns the output tables |
| `run_local.py` | runs the pipeline in Spark local mode and writes `outputs/` |
| `glue/glue_job.py` | AWS Glue entry point; writes curated Parquet, reporting CSVs, run summary |
| `lambda/trigger_glue/handler.py` | S3 `_READY` event → validates files → starts the Glue job |
| `lambda/notify_results/handler.py` | EventBridge job-state event → SNS email summary |
| `infra/deploy.sh`, `teardown.sh`, `iam/*.json` | AWS CLI deployment and cleanup, IAM policies |
| `scripts/make_charts.py` | figures in `outputs/figures/` |
| `docs/BRD.md` | Business Requirements Document |
| `powerbi/POWER_BI_GUIDE.md` | data model, DAX measures, page layouts |
| `outputs/curated/`, `outputs/powerbi/` | provider scores, rule performance, tier and monthly summaries, flagged claims |
