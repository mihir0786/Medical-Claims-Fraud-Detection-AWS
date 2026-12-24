"""
Charts for the README / report from the pipeline outputs.
  outputs/figures/architecture.png, rule_precision.png, risk_score_distribution.png,
  tier_summary.png, monthly_flagged_amount.png
Usage:  python scripts/make_charts.py      (after run_local.py)
"""
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as mtick
import numpy as np
import pandas as pd
from matplotlib.patches import FancyArrowPatch, FancyBboxPatch

ROOT = Path(__file__).resolve().parents[1]
CUR, FIG = ROOT / "outputs" / "curated", ROOT / "outputs" / "figures"
FIG.mkdir(parents=True, exist_ok=True)


def architecture():
    fig, ax = plt.subplots(figsize=(12, 5.2))
    ax.set_xlim(0, 12); ax.set_ylim(0, 5.2); ax.axis("off")
    def box(x, y, w, h, title, sub, color):
        ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle="round,pad=0.05", fc=color, ec="#34495e", lw=1.2))
        ax.text(x + w / 2, y + h - 0.28, title, ha="center", va="top", fontsize=10, weight="bold")
        ax.text(x + w / 2, y + h - 0.65, sub, ha="center", va="top", fontsize=8, linespacing=1.4)
    def arrow(x1, y1, x2, y2, label=""):
        ax.add_patch(FancyArrowPatch((x1, y1), (x2, y2), arrowstyle="-|>", mutation_scale=14, lw=1.3, color="#34495e"))
        if label:
            ax.text((x1 + x2) / 2, (y1 + y2) / 2 + 0.12, label, ha="center", fontsize=7.5, color="#34495e")
    box(0.2, 2.6, 2.1, 1.9, "S3 raw zone", "raw/<batch_id>/\n4 claim CSVs\n+ _READY marker", "#fdebd0")
    box(3.0, 2.6, 2.0, 1.9, "Lambda: trigger", "S3 event on _READY\nchecks files present\nglue.start_job_run", "#fcf3cf")
    box(5.7, 2.6, 2.6, 1.9, "AWS Glue job (PySpark)", "clean + join claims\n11 claim rules, 5 provider\nrules, risk score, tiers", "#d6eaf8")
    box(9.0, 3.55, 2.8, 1.35, "S3 curated zone", "Parquet by batch_id\nGlue crawler -> Athena", "#d5f5e3")
    box(9.0, 1.9, 2.8, 1.35, "S3 reporting zone", "1 CSV per table\nrun_summary.json", "#d5f5e3")
    box(9.0, 0.15, 2.8, 1.35, "Power BI", "4 report pages\n10+ KPIs, DAX measures", "#e8daef")
    box(5.7, 0.15, 2.6, 1.6, "EventBridge + Lambda", "Glue state change\n-> notify Lambda\n-> SNS email alert", "#fcf3cf")
    arrow(2.3, 3.55, 3.0, 3.55, "ObjectCreated")
    arrow(5.0, 3.55, 5.7, 3.55, "start run")
    arrow(8.3, 3.9, 9.0, 4.2)
    arrow(8.3, 3.2, 9.0, 2.6)
    arrow(10.4, 1.9, 10.4, 1.5, "")
    arrow(7.0, 2.6, 7.0, 1.75, "job finished")
    ax.text(6.0, 5.05, "Medical claims fraud detection on AWS", ha="center", fontsize=13, weight="bold")
    fig.savefig(FIG / "architecture.png", dpi=150, bbox_inches="tight"); plt.close(fig)


def rule_precision():
    r = pd.read_csv(CUR / "rule_performance.csv").sort_values("precision")
    base = r["true_positives"].sum() and pd.read_csv(CUR / "provider_risk_scores.csv")["potential_fraud"].mean()
    fig, ax = plt.subplots(figsize=(9, 6.5))
    colors = np.where(r.precision < 0.5, "#c0392b", np.where(r.rule_level == "Claim", "#2e86c1", "#8e44ad"))
    ax.barh(r.rule_id + "  " + r.rule_name.str.slice(0, 42), r.precision, color=colors)
    for y, (p, n, fpr) in enumerate(zip(r.precision, r.providers_flagged, r.false_positive_rate)):
        ax.text(p + 0.01, y, f"{p:.0%}  ({n} providers, FPR {fpr:.1%})", va="center", fontsize=7.5)
    ax.axvline(base, ls="--", c="grey"); ax.text(base + 0.01, -0.9, f"base rate {base:.1%}", fontsize=8, color="grey")
    ax.xaxis.set_major_formatter(mtick.PercentFormatter(1.0)); ax.set_xlim(0, 1.35)
    ax.set(xlabel="Precision: share of flagged providers labelled fraud",
           title="Rule precision (blue = claim rule, purple = provider rule, red = below 50%)")
    fig.tight_layout(); fig.savefig(FIG / "rule_precision.png", dpi=150); plt.close(fig)


def score_distribution():
    p = pd.read_csv(CUR / "provider_risk_scores.csv")
    fig, ax = plt.subplots(figsize=(8, 4.5))
    bins = np.arange(0, 105, 5)
    ax.hist(p.loc[p.potential_fraud == 0, "risk_score"], bins=bins, alpha=0.75, label="Not labelled fraud", color="#95a5a6")
    ax.hist(p.loc[p.potential_fraud == 1, "risk_score"], bins=bins, alpha=0.85, label="Labelled fraud", color="#c0392b")
    ax.set_yscale("log"); ax.axvline(20, ls=":", c="black"); ax.axvline(40, ls=":", c="black")
    ax.text(21, ax.get_ylim()[1] * 0.5, "Medium", fontsize=8); ax.text(41, ax.get_ylim()[1] * 0.5, "High", fontsize=8)
    ax.set(xlabel="Provider risk score (0-100)", ylabel="Providers (log scale)",
           title="Risk score separates labelled fraud from other providers")
    ax.legend(); fig.tight_layout(); fig.savefig(FIG / "risk_score_distribution.png", dpi=150); plt.close(fig)


def tiers():
    t = pd.read_csv(CUR / "tier_summary.csv")
    fig, axes = plt.subplots(1, 3, figsize=(12, 3.8))
    colors = ["#c0392b", "#e67e22", "#95a5a6"]
    for ax, col, title, fmt in [(axes[0], "providers", "Providers", "{:,.0f}"),
                                (axes[1], "precision", "Precision (labelled fraud)", "{:.0%}"),
                                (axes[2], "total_reimbursed", "Reimbursed ($M)", "${:,.0f}M")]:
        vals = t[col] / (1e6 if col == "total_reimbursed" else 1)
        ax.bar(t.risk_tier, vals, color=colors)
        for x, v in enumerate(vals):
            ax.text(x, v, fmt.format(v), ha="center", va="bottom", fontsize=9)
        ax.set_title(title); ax.margins(y=0.15)
    fig.suptitle("Risk tiers: who investigators open first", weight="bold")
    fig.tight_layout(); fig.savefig(FIG / "tier_summary.png", dpi=150); plt.close(fig)


def monthly():
    m = pd.read_csv(CUR / "monthly_summary.csv", parse_dates=["claim_month"])
    m = m[m.claim_month.dt.year == 2009].groupby("claim_month")[["amount_reimbursed", "flagged_amount", "high_risk_provider_amount"]].sum() / 1e6
    fig, ax = plt.subplots(figsize=(9, 4))
    ax.plot(m.index, m.amount_reimbursed, lw=2, label="All reimbursements")
    ax.plot(m.index, m.high_risk_provider_amount, lw=2, label="Paid to High-tier providers")
    ax.plot(m.index, m.flagged_amount, lw=2, label="Flagged claims")
    ax.yaxis.set_major_formatter(mtick.StrMethodFormatter("${x:,.0f}M"))
    ax.set(title="Monthly reimbursement and potential exposure, 2009", ylabel="USD millions"); ax.legend(fontsize=8)
    ax.set_ylim(0, None); fig.tight_layout(); fig.savefig(FIG / "monthly_flagged_amount.png", dpi=150); plt.close(fig)


if __name__ == "__main__":
    for f in (architecture, rule_precision, score_distribution, tiers, monthly):
        f()
    print("Charts written to", FIG)
