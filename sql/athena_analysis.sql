-- Reconstructed from the actual Athena history; not exported query text.
-- Ohio region, AwsDataCatalog, claims_fraud database. Set the batch for your run.
SHOW TABLES IN claims_fraud;
DESCRIBE claims_fraud.claim_flags;

-- 1. Reconciliation
SELECT COUNT(*) AS total_claims, COUNT(DISTINCT claim_id) AS unique_claims,
       SUM(any_rule) AS flagged_claims, SUM(amount_reimbursed) AS total_reimbursement,
       SUM(CASE WHEN any_rule=1 THEN amount_reimbursed ELSE 0 END) AS flagged_amount
FROM claims_fraud.claim_flags WHERE batch_id='2026-12-19';

-- 2. Inpatient versus outpatient
SELECT claim_type, COUNT(*) AS total_claims, SUM(any_rule) AS flagged_claims,
       100.0*SUM(any_rule)/COUNT(*) AS flagged_claim_pct,
       SUM(amount_reimbursed) AS reimbursement
FROM claims_fraud.claim_flags WHERE batch_id='2026-12-19' GROUP BY claim_type;

-- 3. Score profile by tier
SELECT risk_tier, COUNT(*) AS total_providers, ROUND(AVG(risk_score),2) AS avg_score,
       SUM(potential_fraud) AS positive_labels
FROM claims_fraud.provider_risk_scores WHERE batch_id='2026-12-19' GROUP BY risk_tier;

-- 4. Investigation queue (restricted data; do not publish rows)
SELECT provider_id, risk_score, risk_tier, flagged_claims, total_reimbursed, flagged_amount, rules_triggered
FROM claims_fraud.provider_risk_scores WHERE batch_id='2026-12-19'
ORDER BY risk_score DESC,total_reimbursed DESC LIMIT 20;

-- 5. Exposure concentration
WITH tier_exposure AS (
 SELECT risk_tier, COUNT(*) AS total_providers, SUM(total_reimbursed) AS reimbursement,
 SUM(flagged_amount) AS flagged_amount
 FROM claims_fraud.provider_risk_scores WHERE batch_id='2026-12-19' GROUP BY risk_tier
)
SELECT *, 100.0*reimbursement/SUM(reimbursement) OVER () AS share_of_reimbursement_pct
FROM tier_exposure;

-- 6. High-only retrospective confusion counts, known labels only
WITH evaluation AS (
 SELECT CASE WHEN risk_tier='High' THEN 1 ELSE 0 END AS pred, potential_fraud AS actual
 FROM claims_fraud.provider_risk_scores WHERE batch_id='2026-12-19' AND potential_fraud IN (0,1)
)
SELECT COUNT_IF(pred=1 AND actual=1) AS tp, COUNT_IF(pred=1 AND actual=0) AS fp,
 COUNT_IF(pred=0 AND actual=1) AS fn, COUNT_IF(pred=0 AND actual=0) AS tn
FROM evaluation;

-- 7. Monthly actual service dates
SELECT DATE_TRUNC('month',claim_start) AS claim_month, COUNT(*) AS claims,
 SUM(any_rule) AS flagged_claims, SUM(amount_reimbursed) AS reimbursement,
 SUM(CASE WHEN any_rule=1 THEN amount_reimbursed ELSE 0 END) AS flagged_amount
FROM claims_fraud.claim_flags WHERE batch_id='2026-12-19' GROUP BY 1 ORDER BY 1;

-- 8. Rule accuracy and governance
SELECT * FROM claims_fraud.rule_performance WHERE batch_id='2026-12-19'
ORDER BY precision DESC;
