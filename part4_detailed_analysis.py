"""Advanced analysis of locally generated provider scores; no Spark or AWS required.
Run after enabling EXPORT_RESULTS in part4_provider_scoring.py.
"""
from pathlib import Path
from itertools import combinations
import argparse
import sys

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "src"))
from fraud_pipeline import config as C

RULES = list(C.CLAIM_RULES) + list(C.PROVIDER_RULES)
TIERS = ["High", "Medium", "Low"]


def pct(n, d):
    """Percentage; undefined denominators remain missing, not zero."""
    return 100 * n / d if d else np.nan


def evaluate(selected, data):
    """Evaluate provider selection only against known binary provider labels."""
    known = data["potential_fraud"].isin([0, 1])
    positive = data["potential_fraud"].eq(1)
    negative = data["potential_fraud"].eq(0)
    tp = int((selected & positive).sum())
    fp = int((selected & negative).sum())
    fn = int((~selected & positive).sum())
    tn = int((~selected & negative).sum())
    prevalence = pct(tp + fn, int(known.sum()))
    precision = pct(tp, tp + fp)
    return {
        "providers_selected": int(selected.sum()),
        "unknown_labels_selected": int((selected & ~known).sum()),
        "TP": tp, "FP": fp, "FN": fn, "TN": tn,
        "precision_pct": precision,
        "recall_pct": pct(tp, tp + fn),
        "false_positive_rate_pct": pct(fp, fp + tn),
        "false_discovery_rate_pct": pct(fp, tp + fp),
        "f1_pct": pct(2 * tp, 2 * tp + fp + fn),
        "lift": precision / prevalence if prevalence > 0 else np.nan,
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--input", type=Path, default=ROOT / "outputs/learning/part4_provider_risk_scores.csv")
    parser.add_argument("--output", type=Path, default=ROOT / "outputs/learning/advanced_analysis")
    args = parser.parse_args()
    if not args.input.is_file():
        raise SystemExit(f"Input missing: {args.input}\nEnable EXPORT_RESULTS = True in part4_provider_scoring.py and run it first.")
    p = pd.read_csv(args.input)
    rule_ids = [r[0] for r in RULES]
    flag_cols = [f"{r}_flag" for r in rule_ids]
    required = set(flag_cols + [r[1] + "_count" for r in C.CLAIM_RULES] + [
        "provider_id", "potential_fraud", "total_claims", "flagged_claims", "total_reimbursed",
        "flagged_amount", "risk_points", "risk_score", "risk_tier", "investigation_priority",
        "inpatient_claims", "unique_beneficiaries", "claims_per_beneficiary", "rules_triggered",
        "shared_physician_claim_share", "case_mix_cost_index", "avg_diagnosis_codes_inpatient",
    ])
    missing = required - set(p.columns)
    if missing:
        raise ValueError(f"Missing columns: {sorted(missing)}")
    if p.empty or p.provider_id.isna().any() or not p.provider_id.is_unique:
        raise ValueError("Expected one nonempty, unique provider ID per row.")
    if not p[flag_cols].isin([0, 1]).all().all():
        raise ValueError("Rule flags must contain only 0 or 1.")
    if not p.total_claims.gt(0).all() or not p.flagged_claims.between(0, p.total_claims).all():
        raise ValueError("Invalid claim counts.")
    if not p.investigation_priority.is_unique or set(p.investigation_priority) != set(range(1, len(p) + 1)):
        raise ValueError("Investigation priority must be a unique sequential rank.")
    calculated_points = sum(p[f"{r[0]}_flag"] * r[3] for r in RULES)
    if not calculated_points.eq(p.risk_points).all() or not calculated_points.clip(upper=100).eq(p.risk_score).all():
        raise ValueError("Risk points or score mismatch.")
    expected_tier = np.select([p.risk_score.ge(C.RISK_TIERS[0][1]), p.risk_score.ge(C.RISK_TIERS[1][1])], ["High", "Medium"], default="Low")
    if not p.risk_tier.eq(expected_tier).all():
        raise ValueError("Risk tier mismatch.")

    p = p.sort_values("investigation_priority").reset_index(drop=True)
    p["flagged_claim_pct"] = 100 * p.flagged_claims / p.total_claims
    p["inpatient_claim_pct"] = 100 * p.inpatient_claims / p.total_claims
    p["flagged_reimbursement_pct"] = 100 * p.flagged_amount / p.total_reimbursed.replace(0, np.nan)
    p["unflagged_reimbursement"] = p.total_reimbursed - p.flagged_amount
    known = p.potential_fraud.isin([0, 1])
    fraud = p.potential_fraud.eq(1)
    total_fraud = int(fraud.sum())
    total_known = int(known.sum())
    total_reimb = p.total_reimbursed.sum()
    total_flagged = p.flagged_amount.sum()
    args.output.mkdir(parents=True, exist_ok=True)
    pd.set_option("display.max_columns", 30)
    pd.set_option("display.width", 200)

    def report(name, table, preview=None):
        table.to_csv(args.output / f"{name}.csv", index=False)
        print(f"\n--- {name.replace('_', ' ').upper()} ---")
        display = table if preview is None else table.head(preview)
        print(display.to_string(index=False, float_format=lambda x: f"{x:,.4f}"))

    print(f"Providers: {len(p):,} | Claims: {p.total_claims.sum():,} | Flagged: {p.flagged_claims.sum():,}")
    print(f"Total reimbursement: ${total_reimb:,.2f} | Flagged reimbursement: ${total_flagged:,.2f}")
    print(f"Known labels: {total_known:,} | Positive labels: {total_fraud:,} | Unknown labels: {len(p)-total_known:,}")

    # 1. Risk tier profile: weighted claim metrics, provider-average features.
    rows = []
    for tier in TIERS:
        g = p[p.risk_tier.eq(tier)]
        rows.append({"risk_tier": tier, "providers": len(g), "provider_share_pct": pct(len(g), len(p)),
            "labelled_fraud": int(g.potential_fraud.eq(1).sum()),
            "known_labels": int(g.potential_fraud.isin([0, 1]).sum()),
            "total_claims": g.total_claims.sum(), "flagged_claims": g.flagged_claims.sum(),
            "flagged_claim_rate_pct": pct(g.flagged_claims.sum(), g.total_claims.sum()),
            "total_reimbursed": g.total_reimbursed.sum(), "flagged_amount": g.flagged_amount.sum(),
            "flagged_reimbursement_rate_pct": pct(g.flagged_amount.sum(), g.total_reimbursed.sum()),
            "share_of_all_flagged_amount_pct": pct(g.flagged_amount.sum(), total_flagged),
            "avg_risk_score": g.risk_score.mean(), "avg_claims_per_beneficiary": g.claims_per_beneficiary.mean(),
            "avg_case_mix_index": g.case_mix_cost_index.mean(), "avg_shared_physician_pct": g.shared_physician_claim_share.mean()*100})
    report("01_risk_tier_profile", pd.DataFrame(rows))

    # 2. Investigation queue vs financial exposure queue (different rankings).
    queue_cols = ["investigation_priority", "provider_id", "risk_tier", "risk_points", "risk_score", "total_claims", "flagged_claims", "flagged_claim_pct", "total_reimbursed", "flagged_amount", "flagged_reimbursement_pct", "rules_triggered", "potential_fraud"]
    report("02_top_risk_providers", p[queue_cols].head(20))
    report("03_top_financial_exposure", p.sort_values(["flagged_amount", "provider_id"], ascending=[False, True])[queue_cols].head(20))

    # 3. Claim-to-provider qualification funnel; count and share both required.
    rows = []
    for rid, col, name, weight, min_hits, min_share in C.CLAIM_RULES:
        hits = p[f"{col}_count"]
        any_hit = hits.gt(0)
        count_ok = hits.ge(min_hits)
        share_ok = (hits / p.total_claims).ge(min_share)
        qualified = p[f"{rid}_flag"].eq(1)
        if not qualified.eq(count_ok & share_ok).all():
            raise ValueError(f"Qualification mismatch for {rid}")
        rows.append({"rule_id": rid, "rule_name": name, "min_hits": min_hits, "min_share_pct": min_share*100,
            "weight": weight, "claim_hits": int(hits.sum()), "providers_with_any_hit": int(any_hit.sum()),
            "failed_count": int((any_hit & ~count_ok & share_ok).sum()),
            "failed_share": int((any_hit & count_ok & ~share_ok).sum()),
            "failed_both": int((any_hit & ~count_ok & ~share_ok).sum()),
            "qualified_providers": int(qualified.sum()),
            "qualification_pct": pct(qualified.sum(), any_hit.sum())})
    report("04_rule_qualification_funnel", pd.DataFrame(rows))

    # 4. Provider-level rule performance (labels are not claim-level truth).
    rows = []
    for rid, col, name, weight, *_ in RULES:
        selected = p[f"{rid}_flag"].eq(1)
        row = {"rule_id": rid, "rule_name": name, "weight": weight, **evaluate(selected, p)}
        row["selected_provider_flagged_amount"] = p.loc[selected, "flagged_amount"].sum()
        row["governance_review"] = ("Not assessable" if pd.isna(row["precision_pct"]) or pd.isna(row["lift"]) else
            "Review" if row["precision_pct"] < 30 or row["lift"] < 2 else "Retain for now")
        rows.append(row)
    report("05_provider_rule_performance", pd.DataFrame(rows).sort_values("precision_pct", ascending=False))

    # 5. Pairwise overlap of qualified provider flags (not individual claim flags).
    rows = []
    for a, b in combinations(rule_ids, 2):
        aa, bb = p[f"{a}_flag"].eq(1), p[f"{b}_flag"].eq(1)
        both, either = aa & bb, aa | bb
        rows.append({"rule_a": a, "rule_b": b, "providers_both": int(both.sum()), "providers_either": int(either.sum()),
            "jaccard_pct": pct(both.sum(), either.sum()), "labelled_fraud_both": int((both & fraud).sum())})
    report("06_rule_overlap", pd.DataFrame(rows).sort_values(["jaccard_pct", "providers_both"], ascending=False), 15)

    # 6. Top-K investigation capacity, using the original investigation queue.
    rows = []
    prevalence = total_fraud / total_known if total_known else np.nan
    for k in sorted({min(k, len(p)) for k in (25, 50, 100, 200, 276, 462, 500, 1000)}):
        selected = p.investigation_priority.le(k)
        row = {"review_capacity": k, **evaluate(selected, p),
            "expected_random_positive_known_reviews": (selected & known).sum() * prevalence,
            "flagged_reimbursement_reviewed": p.loc[selected, "flagged_amount"].sum(),
            "share_of_flagged_amount_pct": pct(p.loc[selected, "flagged_amount"].sum(), total_flagged)}
        rows.append(row)
    report("07_investigation_capacity", pd.DataFrame(rows))

    # 7. Missed positive labels and zero-score providers with claim anomalies.
    missed = p[p.risk_tier.eq("Low") & fraud]
    missed_cols = queue_cols + ["claims_per_beneficiary", "case_mix_cost_index", "shared_physician_claim_share", "avg_diagnosis_codes_inpatient"]
    report("08_low_risk_positive_labels", missed.sort_values("flagged_amount", ascending=False)[missed_cols], 15)
    print(f"Low-risk providers with positive labels: {len(missed):,}")
    print(f"Zero-score providers with at least one flagged claim: {(p.risk_score.eq(0) & p.flagged_claims.gt(0)).sum():,}")
    print(f"Providers with raw points above 100: {p.risk_points.gt(100).sum():,}")

    # 8. Threshold sensitivity: scenario analysis only, not model tuning.
    rows = []
    for threshold in range(0, 101, 5):
        selected = p.risk_score.ge(threshold)
        rows.append({"score_threshold": threshold, **evaluate(selected, p),
            "provider_share_pct": pct(selected.sum(), len(p)),
            "flagged_reimbursement_reviewed": p.loc[selected, "flagged_amount"].sum(),
            "share_of_flagged_amount_pct": pct(p.loc[selected, "flagged_amount"].sum(), total_flagged)})
    report("09_threshold_sensitivity", pd.DataFrame(rows))

    # 9. Score-band distribution, including observed label prevalence.
    rows = []
    for score, g in p.groupby("risk_score", sort=True):
        rows.append({"risk_score": score, "providers": len(g), "labelled_fraud": int(g.potential_fraud.eq(1).sum()),
            "known_labels": int(g.potential_fraud.isin([0, 1]).sum()),
            "observed_positive_label_pct": pct(g.potential_fraud.eq(1).sum(), g.potential_fraud.isin([0, 1]).sum()),
            "flagged_amount": g.flagged_amount.sum()})
    report("10_score_distribution", pd.DataFrame(rows))
    print(f"\nAdvanced analysis complete. CSV reports saved in: {args.output}")
    print("All financial amounts are associated reimbursements, not confirmed fraud losses or savings.")


if __name__ == "__main__":
    main()
