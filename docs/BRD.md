# Business Requirements Document: Provider Fraud-Risk Detection

| Item | Detail |
|---|---|
| Project | Medical Claims Fraud Detection (AWS) |
| Version | 1.0 |
| Data | Medicare-style inpatient and outpatient claims (Kaggle "Healthcare Provider Fraud Detection Analysis" schema; synthetic in the reference build) |
| Owner | Mihir Bagadia |

## 1. Purpose
Special Investigations Units (SIUs) can review only a small share of providers each quarter. This document
defines the rules, thresholds, scoring and workflow that rank providers by fraud risk and dollar exposure, so
investigators open the riskiest cases first and every flag can be explained.

## 2. Stakeholders
| Role | Needs |
|---|---|
| SIU investigators | a ranked provider list with the reasons each provider was flagged |
| SIU manager | workload sizing, precision of flags, exposure by tier |
| Payment integrity / finance | dollars at risk, trend by month |
| Data engineering | an automated, repeatable pipeline on AWS |
| Compliance | auditable rules, PHI protection |

## 3. Objectives and success metrics
| Objective | Metric | Target |
|---|---|---|
| Focus investigations | precision of the High tier (share labelled fraud) | >= 80% |
| Limit wasted reviews | false-positive rate of the High tier (non-fraud providers flagged / all non-fraud providers) | <= 1% |
| Catch enough fraud | share of labelled-fraud providers in High + Medium | >= 70% |
| Timeliness | batch processed after upload | < 15 minutes |
| Explainability | every flag lists the rule IDs that fired | 100% |

## 4. Data requirements
| Source file | Grain | Fields used |
|---|---|---|
| Train_Inpatientdata.csv | inpatient claim | ClaimID, BeneID, Provider, ClaimStartDt, ClaimEndDt, AdmissionDt, DischargeDt, DiagnosisGroupCode (DRG), ClmDiagnosisCode_1-10, ClmProcedureCode_1-6, InscClaimAmtReimbursed, DeductibleAmtPaid, Attending/Operating/OtherPhysician |
| Train_Outpatientdata.csv | outpatient claim | same as inpatient minus admission, discharge and DRG |
| Train_Beneficiarydata.csv | beneficiary | BeneID, DOB, DOD, State, NoOfMonths_PartACov, NoOfMonths_PartBCov, RenalDiseaseIndicator, 11 ChronicCond_* flags |
| Train.csv (optional) | provider | Provider, PotentialFraud (Yes/No): used only to measure rule accuracy |

Data-quality requirements: "NA" and blank are treated as missing; dates parsed as ISO dates; amounts cast to
numbers; claims whose beneficiary is missing are kept and flagged by data-integrity rules where relevant.

## 5. Fraud-risk rules
Claim rules fire on individual claims. A claim rule counts toward a provider's score only when the provider has
at least **Min hits** flagged claims AND those claims are at least **Min share** of its claims. Provider rules
compare each provider to its peers. Thresholds live in `src/fraud_pipeline/config.py`.

| ID | Rule | Logic | Fraud type | Min hits | Min share | Weight |
|---|---|---|---|---|---|---|
| R01 | Duplicate claim submission | same beneficiary, provider, claim type, start and end dates, primary diagnosis and amount; every copy after the first | duplicate billing | 3 | 1% | 15 |
| R02 | Service after beneficiary death | ClaimStartDt > beneficiary DOD | phantom billing | 2 | 0% | 25 |
| R03 | Overlapping inpatient stays | admission before the discharge of an earlier stay for the same beneficiary (exact duplicates excluded) | double billing of a stay | 2 | 2% | 15 |
| R04 | Inpatient upcoding | amount > 2x the median for the same DRG (DRG with >= 20 claims) | upcoding | 2 | 5% | 15 |
| R05 | Outpatient upcoding | amount > 3x the median for the same primary diagnosis and >= $500 (diagnosis with >= 30 claims) | upcoding | 3 | 2% | 10 |
| R06 | Short stay, high cost | length of stay <= 1 day and amount >= the DRG's 90th percentile | upcoding / unnecessary admission | 2 | 3% | 10 |
| R07 | Missing attending physician | AttendingPhysician blank | billing irregularity | 3 | 1% | 5 |
| R08 | Date integrity | claim end before start, discharge before admission, or service before birth | data manipulation | 2 | 0% | 5 |
| R09 | Same-day split billing | >= 3 outpatient claims for one beneficiary at one provider on one day | unbundling | 6 | 2% | 10 |
| R10 | Extreme amount | amount above the 99.5th percentile for its claim type | outlier billing | 3 | 0.5% | 5 |
| R11 | Outside coverage | inpatient claim with 0 months of Part A cover, or outpatient with 0 months of Part B | eligibility | 2 | 0% | 5 |
| P01 | High claims per beneficiary | claims / unique beneficiaries > 95th percentile of providers with >= 20 claims | volume inflation | - | - | 15 |
| P02 | Shared physician network | share of claims whose attending physician bills for >= 5 providers > 95th percentile | collusion ring | - | - | 15 |
| P03 | High case-mix-adjusted cost | average of (claim amount / peer median) > 95th percentile | systematic overbilling | - | - | 10 |
| P04 | Diagnosis padding | average diagnosis codes per inpatient claim > 95th percentile (providers with >= 10 inpatient claims) | upcoding via coding | - | - | 10 |
| P05 | Very high claim volume | total claims > 99th percentile of providers | volume outlier | - | - | 5 |

Peer thresholds computed in the reference run: claims per beneficiary 3.55; shared-physician share 0.10;
case-mix index 1.32; inpatient diagnosis codes 8.66; total claims 760.

## 6. Provider risk score and tiers
`risk_score = min(100, sum of weights of the rules the provider trips)`

| Tier | Score | Action |
|---|---|---|
| High | >= 40 | open an investigation within 10 business days |
| Medium | 20-39 | desk review of flagged claims within 30 days |
| Low | < 20 | monitor; no action |

`investigation_priority` ranks providers by score, then by total reimbursement (bigger exposure first).

## 7. Investigation workflow
1. Batch arrives in S3; the pipeline scores all providers and emails the tier counts.
2. The SIU manager assigns High-tier providers in priority order.
3. The investigator opens the provider in Power BI (page 4) to see flagged claims and the rule IDs.
4. Records requests and interviews; outcome recorded as Confirmed, Not confirmed or Referred.
5. Outcomes feed back as labels; rule precision is recomputed each quarter.

## 8. Reporting requirements (Power BI)
Total claims, total reimbursed, flagged claims, % claims flagged, potential financial exposure (flagged-claim
amount), High-risk providers, High-risk exposure, average risk score, precision by tier and by rule,
false-positive rate by tier and by rule, recall (share of fraud caught), monthly trend of flagged dollars.

## 9. Non-functional requirements
- Security: bucket blocks public access; SSE-S3 encryption at rest; least-privilege IAM roles per service.
- PHI: claims data is treated as PHI; no PHI in logs, emails or alert subjects (only counts and dollar totals).
- Auditability: rules and thresholds versioned in Git; each batch's outputs partitioned by batch_id.
- Performance: ~560K claims processed in a few minutes on 2 Glue G.1X workers.
- Idempotency: rerunning a batch overwrites only that batch's partition.

## 10. Rule governance
Review each rule quarterly. Retire or reweight any rule whose precision stays below 30% or whose lift over the
base fraud rate is under 2x. In the reference run R11 (17% precision, 1.8x lift) and P05 (28%, 3.0x) are the
candidates.

## 11. Assumptions and out of scope
- PotentialFraud labels are provider-level suspicions, not court findings.
- Out of scope: real-time claim blocking, pharmacy claims, member (patient) fraud, payment recovery.
