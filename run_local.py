"""
Run the fraud pipeline locally (Spark local mode) - same code the AWS Glue job runs.

Usage:
  python scripts/generate_data.py        # or put the Kaggle CSVs in data/raw/
  python run_local.py

Writes:
  outputs/curated/claim_flags/           Parquet: every claim with its 11 rule flags
  outputs/curated/<table>.csv            provider scores, rule performance, tiers, monthly
  outputs/powerbi/<table>.csv            Power BI data sources (same tables + flagged claims)
  outputs/curated/run_summary.json       thresholds and headline numbers
"""
import argparse
import json
import shutil
import sys
import time
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent
sys.path.insert(0, str(ROOT / "src"))

from pyspark.sql import SparkSession  # noqa: E402

from fraud_pipeline.pipeline import run  # noqa: E402


def to_pandas(df):
    rows = df.collect()
    return pd.DataFrame([r.asDict() for r in rows], columns=df.columns)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--raw", default=str(ROOT / "data" / "raw"))
    ap.add_argument("--out", default=str(ROOT / "outputs"))
    args = ap.parse_args()
    curated, powerbi = Path(args.out) / "curated", Path(args.out) / "powerbi"
    for d in (curated, powerbi):
        d.mkdir(parents=True, exist_ok=True)

    t0 = time.time()
    spark = (SparkSession.builder.appName("claims-fraud-local").master("local[*]")
             .config("spark.driver.memory", "2g")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.ui.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")

    outputs, thresholds = run(spark, args.raw)

    shutil.rmtree(curated / "claim_flags", ignore_errors=True)
    outputs["claim_flags"].write.mode("overwrite").parquet(str(curated / "claim_flags"))

    tables = {}
    for name in ["provider_risk_scores", "rule_performance", "tier_summary", "monthly_summary", "flagged_claims"]:
        pdf = to_pandas(outputs[name])
        tables[name] = pdf
        if name != "flagged_claims":
            pdf.to_csv(curated / f"{name}.csv", index=False)
        pdf.to_csv(powerbi / f"{name}.csv", index=False)
        print(f"  {name:<22} {len(pdf):>8,} rows")

    flags = outputs["claim_flags"]
    claims_total = flags.count()
    claims_flagged = flags.filter("any_rule = 1").count()
    prov, tiers = tables["provider_risk_scores"], tables["tier_summary"]
    summary = {
        "claims_processed": int(claims_total),
        "claims_inpatient": int(flags.filter("claim_type = 'Inpatient'").count()),
        "claims_flagged": int(claims_flagged),
        "providers_scored": int(len(prov)),
        "fraud_providers_labelled": int(prov["potential_fraud"].fillna(0).sum()),
        "total_reimbursed": float(prov["total_reimbursed"].sum()),
        "flagged_claim_amount": float(prov["flagged_amount"].sum()),
        "tiers": tiers.to_dict(orient="records"),
        "provider_thresholds": thresholds,
        "runtime_seconds": round(time.time() - t0, 1),
    }
    (curated / "run_summary.json").write_text(json.dumps(summary, indent=2, default=str))
    print(json.dumps({k: v for k, v in summary.items() if k != "tiers"}, indent=1, default=str))
    print(tiers.to_string(index=False))
    spark.stop()


if __name__ == "__main__":
    main()
