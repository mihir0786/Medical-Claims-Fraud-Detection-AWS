"""
Rule catalogue, thresholds and weights. This file IS the executable version of the
Business Requirements Document (docs/BRD.md, section 5). Change a threshold here and
in the BRD together.
"""

INPUT_FILES = {
    "beneficiary": "Train_Beneficiarydata.csv",
    "inpatient": "Train_Inpatientdata.csv",
    "outpatient": "Train_Outpatientdata.csv",
    "labels": "Train.csv",            # optional: provider-level PotentialFraud labels
}

# ---- peer-comparison settings (claim level) ---------------------------------
DRG_MIN_PEER_CLAIMS = 20          # a DRG needs this many claims to act as a benchmark
DIAG_MIN_PEER_CLAIMS = 30         # same for an outpatient primary diagnosis
IP_UPCODING_MULTIPLE = 2.0        # inpatient amount > 2x the DRG median
OP_UPCODING_MULTIPLE = 3.0        # outpatient amount > 3x the diagnosis median ...
OP_UPCODING_MIN_AMOUNT = 500      # ... and at least $500
SHORT_STAY_MAX_DAYS = 1
SHORT_STAY_PERCENTILE = 0.90      # short stay billed at or above the DRG's 90th percentile
SPLIT_BILLING_MIN_CLAIMS = 3      # >=3 outpatient claims, same patient/provider/day
EXTREME_PERCENTILE = 0.995        # top 0.5% of amounts within claim type
SHARED_PHYSICIAN_MIN_PROVIDERS = 5

# ---- peer-comparison settings (provider level) ------------------------------
PROVIDER_PERCENTILE = 0.95
PROVIDER_MIN_CLAIMS = 20
PROVIDER_MIN_INPATIENT_CLAIMS = 10
VOLUME_PERCENTILE = 0.99

# (id, claim-level column, name, weight, min hits, min share of provider's claims)
CLAIM_RULES = [
    ("R01", "R01_duplicate_claim",        "Duplicate claim submission",               15, 3, 0.01),
    ("R02", "R02_claim_after_death",      "Service dated after beneficiary death",     25, 2, 0.0),
    ("R03", "R03_overlapping_stay",       "Overlapping inpatient stays",               15, 2, 0.02),
    ("R04", "R04_inpatient_upcoding",     "Inpatient amount > 2x DRG peer median",     15, 2, 0.05),
    ("R05", "R05_outpatient_upcoding",    "Outpatient amount > 3x diagnosis median",   10, 3, 0.02),
    ("R06", "R06_short_stay_high_cost",   "Stay <= 1 day billed >= DRG 90th pct",      10, 2, 0.03),
    ("R07", "R07_missing_attending",      "Missing attending physician",                5, 3, 0.01),
    ("R08", "R08_date_integrity",         "Impossible dates (end < start, pre-birth)",  5, 2, 0.0),
    ("R09", "R09_same_day_split_billing", ">=3 outpatient claims same patient & day",  10, 6, 0.02),
    ("R10", "R10_extreme_amount",         "Amount in top 0.5% for claim type",          5, 3, 0.005),
    ("R11", "R11_outside_coverage",       "Claim with zero months of Part A/B cover",   5, 2, 0.0),
]

# (id, provider-level column, name, weight)
PROVIDER_RULES = [
    ("P01", "P01_high_claims_per_beneficiary", "Claims per beneficiary > peer 95th pct",       15),
    ("P02", "P02_shared_physician_network",    "Share of claims by multi-provider physicians > 95th pct", 15),
    ("P03", "P03_high_case_mix_cost_index",    "Case-mix-adjusted cost index > 95th pct",       10),
    ("P04", "P04_diagnosis_padding",           "Avg inpatient diagnosis codes > 95th pct",      10),
    ("P05", "P05_very_high_claim_volume",      "Total claims > 99th pct of providers",           5),
]

# risk_score = min(100, sum of weights of rules the provider trips)
RISK_TIERS = [("High", 40), ("Medium", 20), ("Low", 0)]
