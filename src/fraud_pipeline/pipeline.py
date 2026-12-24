"""Orchestrates the transformations. Returns every output table as a Spark DataFrame."""
from pyspark.sql import SparkSession

from fraud_pipeline import transform as T


def run(spark: SparkSession, raw_path: str):
    raw = T.read_inputs(spark, raw_path)
    claims = T.enrich_claims(T.standardize_claims(raw["inpatient"], raw["outpatient"]), raw["beneficiary"])
    flags = T.apply_claim_rules(claims).cache()

    prov = T.provider_features(flags).cache()
    prov, thresholds = T.apply_provider_rules(prov)
    prov = T.attach_labels(T.score_providers(prov), raw["labels"]).cache()

    outputs = {
        "claim_flags": flags,
        "provider_risk_scores": prov.orderBy("investigation_priority"),
        "rule_performance": T.rule_performance(spark, flags, prov),
        "tier_summary": T.tier_summary(prov),
        "monthly_summary": T.monthly_summary(flags, prov),
        "flagged_claims": T.flagged_claims_extract(flags, prov),
    }
    return outputs, thresholds
