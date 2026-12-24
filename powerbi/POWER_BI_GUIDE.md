# Power BI build guide

Build in Power BI Desktop (free). Data comes from the reporting CSVs: locally `outputs/powerbi/`,
on AWS `s3://<bucket>/reporting/<batch_id>/<table>/part-*.csv` (download them, or query the curated
Parquet through Amazon Athena with the Athena ODBC driver).

## 1. Load and model
| Table (rename on load) | File | Grain |
|---|---|---|
| Providers | provider_risk_scores.csv | provider |
| Claims | flagged_claims.csv | flagged claim, or any claim of a High-tier provider |
| Rules | rule_performance.csv | rule |
| Tiers | tier_summary.csv | risk tier |
| Monthly | monthly_summary.csv | month x claim type |

Relationships: `Providers[provider_id]` 1 -> * `Claims[provider_id]` (single direction).
Rules, Tiers and Monthly are standalone summary tables. Mark `Monthly[claim_month]` as a date column and
create a Date table if you want time intelligence.
Set `risk_tier` sort order with a helper column: High = 1, Medium = 2, Low = 3.

## 2. DAX measures
```DAX
Total Claims            = SUM ( Monthly[claims] )
Total Reimbursed        = SUM ( Monthly[amount_reimbursed] )
Flagged Claims          = SUM ( Monthly[flagged_claims] )
% Claims Flagged        = DIVIDE ( [Flagged Claims], [Total Claims] )
Potential Exposure      = SUM ( Monthly[flagged_amount] )
Providers Scored        = COUNTROWS ( Providers )
High-Risk Providers     = CALCULATE ( COUNTROWS ( Providers ), Providers[risk_tier] = "High" )
High-Risk Exposure      = CALCULATE ( SUM ( Providers[total_reimbursed] ), Providers[risk_tier] = "High" )
Avg Risk Score          = AVERAGE ( Providers[risk_score] )
Fraud Providers         = CALCULATE ( COUNTROWS ( Providers ), Providers[potential_fraud] = 1 )
Precision (selection)   = DIVIDE ( CALCULATE ( COUNTROWS ( Providers ), Providers[potential_fraud] = 1 ),
                                   COUNTROWS ( Providers ) )
False Positive Rate (selection) =
    DIVIDE (
        CALCULATE ( COUNTROWS ( Providers ), Providers[potential_fraud] = 0 ),
        CALCULATE ( COUNTROWS ( Providers ), Providers[potential_fraud] = 0, ALL ( Providers[risk_tier] ) )
    )
Recall (selection)      = DIVIDE ( [Fraud Providers],
                                   CALCULATE ( [Fraud Providers], ALL ( Providers[risk_tier] ) ) )
Duplicate Claims        = SUM ( Providers[R01_duplicate_claim_count] )
Deceased-Patient Claims = SUM ( Providers[R02_claim_after_death_count] )
Rule Precision          = DIVIDE ( SUM ( Rules[true_positives] ), SUM ( Rules[providers_flagged] ) )
Rule False Positive Rate = AVERAGE ( Rules[false_positive_rate] )
```
"Selection" measures respond to slicers: put `Providers[risk_tier]` on a slicer and they show that tier's
precision, false-positive rate and recall.

## 3. Report pages
**Page 1, Executive overview.** Cards: Total Claims, Total Reimbursed, % Claims Flagged, Potential Exposure,
High-Risk Providers, High-Risk Exposure. Line: Monthly reimbursed vs flagged amount by `claim_month`.
Clustered bar: Tiers by providers and total reimbursed.

**Page 2, Provider risk.** Table of Providers sorted by `investigation_priority`: provider_id, risk_score,
risk_tier (conditional formatting red/amber/grey), rules_triggered, total_claims, total_reimbursed,
flagged_amount. Slicers: risk_tier, rules_triggered (text search). Scatter: claims_per_beneficiary vs
case_mix_cost_index, size = total_reimbursed, legend = risk_tier.

**Page 3, Rule performance.** Bar: Rules[precision] by rule_id with Rules[false_positive_rate] as tooltip.
Table: rule_id, rule_name, providers_flagged, claims_flagged, claims_flagged_amount, precision,
false_positive_rate, recall, lift_vs_base_rate. Highlight rows with precision < 0.30 (governance review).

**Page 4, Claim drill-through.** Drill-through field: Providers[provider_id]. Table of Claims for that
provider: claim_id, claim_type, claim_start, amount_reimbursed, peer_median_amount, peer_amount_ratio,
rules_triggered. Card: the provider's risk score and rules.

## 4. Refresh
Local: rerun `python run_local.py`, then Refresh. AWS: each batch writes a new `reporting/<batch_id>/`
folder; point the queries at the latest folder or at Athena views over the curated tables.
