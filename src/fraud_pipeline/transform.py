"""
PySpark transformations. Pure functions: DataFrames in, DataFrames out.
Shared by the local runner (run_local.py) and the AWS Glue job (glue/glue_job.py).

Flow:  read_inputs -> standardize_claims -> enrich_claims -> apply_claim_rules
       -> provider_features -> apply_provider_rules -> score_providers
       -> attach_labels -> rule_performance / tier_summary / monthly_summary
"""
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from fraud_pipeline import config as C

DIAG_COLS = [f"ClmDiagnosisCode_{i}" for i in range(1, 11)]
PROC_COLS = [f"ClmProcedureCode_{i}" for i in range(1, 7)]
CHRONIC_COLS = ["ChronicCond_Alzheimer", "ChronicCond_Heartfailure", "ChronicCond_KidneyDisease",
                "ChronicCond_Cancer", "ChronicCond_ObstrPulmonary", "ChronicCond_Depression",
                "ChronicCond_Diabetes", "ChronicCond_IschemicHeart", "ChronicCond_Osteoporasis",
                "ChronicCond_rheumatoidarthritis", "ChronicCond_stroke"]


def is_ip():
    return F.col("claim_type") == "Inpatient"


# ------------------------------------------------------------------ read + clean
def _nullify(df: DataFrame) -> DataFrame:
    """Kaggle files write missing values as 'NA'; generated files leave them empty."""
    return df.select([F.when(F.trim(F.col(c)).isin("", "NA"), None).otherwise(F.col(c)).alias(c)
                      for c in df.columns])


def read_inputs(spark: SparkSession, raw_path: str) -> dict:
    base = raw_path.rstrip("/")
    out = {}
    for key, name in C.INPUT_FILES.items():
        try:
            df = spark.read.option("header", "true").csv(f"{base}/{name}")
            out[key] = _nullify(df)
        except Exception:                               # labels are optional in production
            if key != "labels":
                raise
            out[key] = None
    return out


# ------------------------------------------------------------------ claim table
def standardize_claims(inpatient: DataFrame, outpatient: DataFrame) -> DataFrame:
    def common(df, claim_type):
        ip = claim_type == "Inpatient"
        n_diag = sum(F.col(c).isNotNull().cast("int") for c in DIAG_COLS)
        n_proc = sum(F.col(c).isNotNull().cast("int") for c in PROC_COLS)
        return df.select(
            F.col("ClaimID").alias("claim_id"),
            F.col("BeneID").alias("bene_id"),
            F.col("Provider").alias("provider_id"),
            F.lit(claim_type).alias("claim_type"),
            F.to_date("ClaimStartDt").alias("claim_start"),
            F.to_date("ClaimEndDt").alias("claim_end"),
            (F.to_date("AdmissionDt") if ip else F.lit(None).cast("date")).alias("admission_date"),
            (F.to_date("DischargeDt") if ip else F.lit(None).cast("date")).alias("discharge_date"),
            (F.col("DiagnosisGroupCode") if ip else F.lit(None).cast("string")).alias("drg"),
            F.col("ClmDiagnosisCode_1").alias("primary_diagnosis"),
            F.col("InscClaimAmtReimbursed").cast("double").alias("amount_reimbursed"),
            F.col("DeductibleAmtPaid").cast("double").alias("deductible_paid"),
            F.col("AttendingPhysician").alias("attending_physician"),
            F.col("OperatingPhysician").alias("operating_physician"),
            F.col("OtherPhysician").alias("other_physician"),
            n_diag.alias("n_diagnosis_codes"),
            n_proc.alias("n_procedure_codes"),
        )
    return common(inpatient, "Inpatient").unionByName(common(outpatient, "Outpatient"))


def enrich_claims(claims: DataFrame, beneficiary: DataFrame) -> DataFrame:
    chronic = sum((F.col(c).cast("int") == 1).cast("int") for c in CHRONIC_COLS)
    bene = beneficiary.select(
        F.col("BeneID").alias("bene_id"),
        F.to_date("DOB").alias("bene_dob"),
        F.to_date("DOD").alias("bene_dod"),
        F.col("State").cast("int").alias("bene_state"),
        F.col("NoOfMonths_PartACov").cast("int").alias("part_a_months"),
        F.col("NoOfMonths_PartBCov").cast("int").alias("part_b_months"),
        (F.col("RenalDiseaseIndicator") == "Y").cast("int").alias("renal_disease"),
        chronic.alias("chronic_condition_count"),
    )
    return (claims.join(F.broadcast(bene), "bene_id", "left")
            .withColumn("los_days", F.datediff("discharge_date", "admission_date"))
            .withColumn("claim_duration_days", F.datediff("claim_end", "claim_start"))
            .withColumn("bene_age", F.floor(F.months_between("claim_start", "bene_dob") / 12))
            .withColumn("claim_month", F.trunc("claim_start", "month")))


# ------------------------------------------------------------------ claim rules
def apply_claim_rules(df: DataFrame) -> DataFrame:
    pct = lambda p: F.percentile_approx("amount_reimbursed", p, 10000)
    drg_peer = (df.filter(is_ip()).groupBy("drg")
                .agg(F.count("*").alias("drg_peer_claims"),
                     pct(0.5).alias("drg_median_amount"),
                     pct(C.SHORT_STAY_PERCENTILE).alias("drg_p90_amount")))
    diag_peer = (df.filter(~is_ip()).groupBy("primary_diagnosis")
                 .agg(F.count("*").alias("diag_peer_claims"), pct(0.5).alias("diag_median_amount")))
    type_peer = df.groupBy("claim_type").agg(pct(C.EXTREME_PERCENTILE).alias("type_extreme_amount"))
    physician = (df.filter(F.col("attending_physician").isNotNull())
                 .groupBy("attending_physician")
                 .agg(F.countDistinct("provider_id").alias("physician_provider_count")))

    df = (df.join(F.broadcast(drg_peer), "drg", "left")
            .join(F.broadcast(diag_peer), "primary_diagnosis", "left")
            .join(F.broadcast(type_peer), "claim_type", "left")
            .join(physician, "attending_physician", "left")
            .withColumn("peer_median_amount",
                        F.when(is_ip(), F.col("drg_median_amount")).otherwise(F.col("diag_median_amount")))
            .withColumn("peer_amount_ratio", F.col("amount_reimbursed") / F.col("peer_median_amount")))

    w_dup = (Window.partitionBy("bene_id", "provider_id", "claim_type", "claim_start", "claim_end",
                                "primary_diagnosis", "amount_reimbursed").orderBy("claim_id"))
    w_day = Window.partitionBy("bene_id", "provider_id", "claim_type", "claim_start")
    w_stay = (Window.partitionBy("bene_id")
              .orderBy(F.col("admission_date").asc_nulls_first(), "claim_id")
              .rowsBetween(Window.unboundedPreceding, -1))

    flag = lambda cond: F.coalesce(cond, F.lit(False)).cast("int")
    df = df.withColumn("R01_duplicate_claim", flag(F.row_number().over(w_dup) > 1))
    df = df.withColumn("prior_max_discharge", F.max("discharge_date").over(w_stay))
    rules = {
        "R02_claim_after_death": F.col("bene_dod").isNotNull() & (F.col("claim_start") > F.col("bene_dod")),
        "R03_overlapping_stay": is_ip() & (F.col("prior_max_discharge") > F.col("admission_date"))
                                & (F.col("R01_duplicate_claim") == 0),
        "R04_inpatient_upcoding": is_ip() & (F.col("drg_peer_claims") >= C.DRG_MIN_PEER_CLAIMS)
                                  & (F.col("amount_reimbursed") > C.IP_UPCODING_MULTIPLE * F.col("drg_median_amount")),
        "R05_outpatient_upcoding": ~is_ip() & (F.col("diag_peer_claims") >= C.DIAG_MIN_PEER_CLAIMS)
                                   & (F.col("amount_reimbursed") > C.OP_UPCODING_MULTIPLE * F.col("diag_median_amount"))
                                   & (F.col("amount_reimbursed") >= C.OP_UPCODING_MIN_AMOUNT),
        "R06_short_stay_high_cost": is_ip() & (F.col("los_days") <= C.SHORT_STAY_MAX_DAYS)
                                    & (F.col("drg_peer_claims") >= C.DRG_MIN_PEER_CLAIMS)
                                    & (F.col("amount_reimbursed") >= F.col("drg_p90_amount")),
        "R07_missing_attending": F.col("attending_physician").isNull(),
        "R08_date_integrity": (F.col("claim_end") < F.col("claim_start"))
                              | (F.col("discharge_date") < F.col("admission_date"))
                              | (F.col("claim_start") < F.col("bene_dob")),
        "R09_same_day_split_billing": ~is_ip() & (F.count("*").over(w_day) >= C.SPLIT_BILLING_MIN_CLAIMS),
        "R10_extreme_amount": F.col("amount_reimbursed") > F.col("type_extreme_amount"),
        "R11_outside_coverage": (is_ip() & (F.col("part_a_months") == 0))
                                | (~is_ip() & (F.col("part_b_months") == 0)),
    }
    for name, cond in rules.items():
        df = df.withColumn(name, flag(cond))

    rule_cols = [r[1] for r in C.CLAIM_RULES]
    hits = sum(F.col(c) for c in rule_cols)
    return (df.withColumn("rules_hit", hits)
              .withColumn("any_rule", (hits > 0).cast("int"))
              .withColumn("rules_triggered",
                          F.concat_ws(", ", *[F.when(F.col(c) == 1, F.lit(c.split("_")[0])) for c in rule_cols]))
              .drop("prior_max_discharge"))


# ------------------------------------------------------------------ provider level
def provider_features(flags: DataFrame) -> DataFrame:
    rule_cols = [r[1] for r in C.CLAIM_RULES]
    amount = F.col("amount_reimbursed")
    aggs = [
        F.count("*").alias("total_claims"),
        F.sum(is_ip().cast("int")).alias("inpatient_claims"),
        F.countDistinct("bene_id").alias("unique_beneficiaries"),
        F.countDistinct("attending_physician").alias("unique_attending_physicians"),
        F.sum(amount).alias("total_reimbursed"),
        F.avg(amount).alias("avg_claim_amount"),
        F.avg(F.when(is_ip(), amount)).alias("avg_inpatient_amount"),
        F.avg(F.when(~is_ip(), amount)).alias("avg_outpatient_amount"),
        F.avg("los_days").alias("avg_length_of_stay"),
        F.avg(F.when(is_ip(), F.col("n_diagnosis_codes"))).alias("avg_diagnosis_codes_inpatient"),
        F.avg("n_diagnosis_codes").alias("avg_diagnosis_codes"),
        F.avg("bene_age").alias("avg_beneficiary_age"),
        F.avg("chronic_condition_count").alias("avg_chronic_conditions"),
        F.avg("peer_amount_ratio").alias("case_mix_cost_index"),
        F.avg((F.col("physician_provider_count") >= C.SHARED_PHYSICIAN_MIN_PROVIDERS).cast("int"))
         .alias("shared_physician_claim_share"),
        F.sum("any_rule").alias("flagged_claims"),
        F.sum(F.when(F.col("any_rule") == 1, amount).otherwise(0)).alias("flagged_amount"),
    ] + [F.sum(c).alias(f"{c}_count") for c in rule_cols]
    prov = flags.groupBy("provider_id").agg(*aggs)
    return (prov.withColumn("claims_per_beneficiary", F.col("total_claims") / F.col("unique_beneficiaries"))
                .withColumn("flagged_claim_share", F.col("flagged_claims") / F.col("total_claims")))


def apply_provider_rules(prov: DataFrame):
    big = F.col("total_claims") >= C.PROVIDER_MIN_CLAIMS
    has_ip = F.col("inpatient_claims") >= C.PROVIDER_MIN_INPATIENT_CLAIMS
    q = lambda df, col, p: df.approxQuantile(col, [p], 0.001)[0]
    eligible, ip_eligible = prov.filter(big), prov.filter(has_ip)
    th = {
        "claims_per_beneficiary_p95": q(eligible, "claims_per_beneficiary", C.PROVIDER_PERCENTILE),
        "shared_physician_claim_share_p95": q(eligible, "shared_physician_claim_share", C.PROVIDER_PERCENTILE),
        "case_mix_cost_index_p95": q(eligible, "case_mix_cost_index", C.PROVIDER_PERCENTILE),
        "avg_diagnosis_codes_inpatient_p95": q(ip_eligible, "avg_diagnosis_codes_inpatient", C.PROVIDER_PERCENTILE),
        "total_claims_p99": q(prov, "total_claims", C.VOLUME_PERCENTILE),
    }
    flag = lambda cond: F.coalesce(cond, F.lit(False)).cast("int")
    prov = (prov
        .withColumn("P01_high_claims_per_beneficiary",
                    flag(big & (F.col("claims_per_beneficiary") > th["claims_per_beneficiary_p95"])))
        .withColumn("P02_shared_physician_network",
                    flag(big & (F.col("shared_physician_claim_share") > th["shared_physician_claim_share_p95"])))
        .withColumn("P03_high_case_mix_cost_index",
                    flag(big & (F.col("case_mix_cost_index") > th["case_mix_cost_index_p95"])))
        .withColumn("P04_diagnosis_padding",
                    flag(has_ip & (F.col("avg_diagnosis_codes_inpatient") > th["avg_diagnosis_codes_inpatient_p95"])))
        .withColumn("P05_very_high_claim_volume", flag(F.col("total_claims") > th["total_claims_p99"])))
    return prov, {k: round(float(v), 4) for k, v in th.items()}


def score_providers(prov: DataFrame) -> DataFrame:
    points = F.lit(0)
    for rid, col, _, weight, min_hits, min_rate in C.CLAIM_RULES:
        cnt = F.col(f"{col}_count")
        prov = prov.withColumn(f"{rid}_flag",
                               ((cnt >= min_hits) & (cnt / F.col("total_claims") >= min_rate)).cast("int"))
        points = points + F.col(f"{rid}_flag") * weight
    for rid, col, _, weight in C.PROVIDER_RULES:
        prov = prov.withColumn(f"{rid}_flag", F.col(col))
        points = points + F.col(f"{rid}_flag") * weight
    all_ids = [r[0] for r in C.CLAIM_RULES] + [r[0] for r in C.PROVIDER_RULES]
    tier = F.when(F.col("risk_score") >= C.RISK_TIERS[0][1], "High") \
            .when(F.col("risk_score") >= C.RISK_TIERS[1][1], "Medium").otherwise("Low")
    return (prov.withColumn("risk_points", points)
                .withColumn("risk_score", F.least(F.lit(100), F.col("risk_points")))
                .withColumn("risk_tier", tier)
                .withColumn("rules_flagged", sum(F.col(f"{r}_flag") for r in all_ids))
                .withColumn("rules_triggered",
                            F.concat_ws(", ", *[F.when(F.col(f"{r}_flag") == 1, F.lit(r)) for r in all_ids]))
                .withColumn("investigation_priority",
                            F.row_number().over(Window.orderBy(F.desc("risk_score"), F.desc("total_reimbursed")))))


def attach_labels(prov: DataFrame, labels) -> DataFrame:
    if labels is None:
        return prov.withColumn("potential_fraud", F.lit(None).cast("int"))
    lab = labels.select(F.col("Provider").alias("provider_id"),
                        (F.col("PotentialFraud") == "Yes").cast("int").alias("potential_fraud"))
    return prov.join(lab, "provider_id", "left")


# ------------------------------------------------------------------ summaries
def rule_performance(spark: SparkSession, flags: DataFrame, prov: DataFrame) -> DataFrame:
    """One row per rule: volume, money, and accuracy against provider labels."""
    claim_aggs = []
    for rid, col, *_ in C.CLAIM_RULES:
        claim_aggs += [F.sum(col).alias(f"{rid}_claims"),
                       F.sum(F.when(F.col(col) == 1, F.col("amount_reimbursed")).otherwise(0)).alias(f"{rid}_amount")]
    cl = flags.agg(*claim_aggs).first().asDict()

    all_rules = [(r[0], r[2], "Claim", r[3]) for r in C.CLAIM_RULES] + \
                [(r[0], r[2], "Provider", r[3]) for r in C.PROVIDER_RULES]
    fraud = F.coalesce(F.col("potential_fraud"), F.lit(0))
    pv_aggs = [F.count("*").alias("providers"), F.sum(fraud).alias("fraud_providers")]
    for rid, *_ in all_rules:
        f = F.col(f"{rid}_flag")
        pv_aggs += [F.sum(f).alias(f"{rid}_flagged"), F.sum(f * fraud).alias(f"{rid}_tp"),
                    F.sum(F.when(f == 1, F.col("total_reimbursed")).otherwise(0)).alias(f"{rid}_exposure")]
    pv = prov.agg(*pv_aggs).first().asDict()

    total_legit = pv["providers"] - pv["fraud_providers"]
    rows = []
    for rid, name, level, weight in all_rules:
        flagged, tp = int(pv[f"{rid}_flagged"] or 0), int(pv[f"{rid}_tp"] or 0)
        fp = flagged - tp
        rows.append((
            rid, name, level, int(weight),
            int(cl.get(f"{rid}_claims") or 0) if level == "Claim" else None,
            float(cl.get(f"{rid}_amount") or 0) if level == "Claim" else None,
            flagged, tp, fp,
            round(tp / flagged, 4) if flagged else None,                       # precision
            round(fp / flagged, 4) if flagged else None,                       # false discovery rate
            round(fp / total_legit, 4) if total_legit else None,               # false positive rate
            round(tp / pv["fraud_providers"], 4) if pv["fraud_providers"] else None,  # recall
            round((tp / flagged) / (pv["fraud_providers"] / pv["providers"]), 2) if flagged and pv["fraud_providers"] else None,
            float(pv[f"{rid}_exposure"] or 0),
        ))
    cols = ["rule_id", "rule_name", "rule_level", "weight", "claims_flagged", "claims_flagged_amount",
            "providers_flagged", "true_positives", "false_positives", "precision", "false_discovery_rate",
            "false_positive_rate", "recall", "lift_vs_base_rate", "flagged_provider_reimbursement"]
    schema = ("rule_id string, rule_name string, rule_level string, weight int, claims_flagged int, "
              "claims_flagged_amount double, providers_flagged int, true_positives int, false_positives int, "
              "precision double, false_discovery_rate double, false_positive_rate double, recall double, "
              "lift_vs_base_rate double, flagged_provider_reimbursement double")
    return spark.createDataFrame(rows, schema).select(*cols)


def tier_summary(prov: DataFrame) -> DataFrame:
    fraud = F.coalesce(F.col("potential_fraud"), F.lit(0))
    totals = prov.agg(F.sum(fraud).alias("all_fraud"),
                      F.sum(1 - fraud).alias("all_legit")).first()
    order = F.when(F.col("risk_tier") == "High", 1).when(F.col("risk_tier") == "Medium", 2).otherwise(3)
    return (prov.groupBy("risk_tier")
            .agg(F.count("*").alias("providers"),
                 F.sum(fraud).alias("fraud_providers"),
                 F.avg("risk_score").alias("avg_risk_score"),
                 F.sum("total_claims").alias("claims"),
                 F.sum("total_reimbursed").alias("total_reimbursed"),
                 F.sum("flagged_amount").alias("flagged_claim_amount"))
            .withColumn("precision", F.round(F.col("fraud_providers") / F.col("providers"), 4))
            .withColumn("false_discovery_rate", F.round(1 - F.col("precision"), 4))
            .withColumn("false_positive_rate",
                        F.round((F.col("providers") - F.col("fraud_providers")) / F.lit(totals["all_legit"]), 4))
            .withColumn("share_of_fraud_caught", F.round(F.col("fraud_providers") / F.lit(totals["all_fraud"]), 4))
            .withColumn("tier_order", order).orderBy("tier_order").drop("tier_order"))


def monthly_summary(flags: DataFrame, prov: DataFrame) -> DataFrame:
    tiers = prov.select("provider_id", "risk_tier")
    high = F.col("risk_tier") == "High"
    return (flags.join(F.broadcast(tiers), "provider_id", "left")
            .groupBy("claim_month", "claim_type")
            .agg(F.count("*").alias("claims"),
                 F.sum("amount_reimbursed").alias("amount_reimbursed"),
                 F.sum("any_rule").alias("flagged_claims"),
                 F.sum(F.when(F.col("any_rule") == 1, F.col("amount_reimbursed")).otherwise(0)).alias("flagged_amount"),
                 F.sum(F.when(high, F.col("amount_reimbursed")).otherwise(0)).alias("high_risk_provider_amount"))
            .orderBy("claim_month", "claim_type"))


def flagged_claims_extract(flags: DataFrame, prov: DataFrame) -> DataFrame:
    """Slim claim-level table for Power BI drill-through: flagged claims + all High-tier claims."""
    tiers = prov.select("provider_id", "risk_tier", "risk_score")
    keep = ["claim_id", "provider_id", "bene_id", "claim_type", "claim_start", "claim_end", "claim_month",
            "drg", "primary_diagnosis", "amount_reimbursed", "peer_median_amount", "peer_amount_ratio",
            "attending_physician", "los_days", "rules_hit", "rules_triggered"] + [r[1] for r in C.CLAIM_RULES]
    return (flags.select(*keep).join(F.broadcast(tiers), "provider_id", "left")
            .filter((F.col("rules_hit") > 0) | (F.col("risk_tier") == "High")))
