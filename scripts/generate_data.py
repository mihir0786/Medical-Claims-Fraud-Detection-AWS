"""
Generate synthetic Medicare-style claims with the SAME files and columns as the Kaggle
"Healthcare Provider Fraud Detection Analysis" training data, so the pipeline runs
unchanged on either. (Real data: kaggle.com/datasets/rohitrox/healthcare-provider-fraud-detection-analysis)

Outputs (data/raw/):
  Train_Beneficiarydata.csv   ~138,000 beneficiaries (demographics, coverage, chronic conditions)
  Train_Inpatientdata.csv     ~40,000 hospital-stay claims
  Train_Outpatientdata.csv    ~518,000 outpatient claims
  Train.csv                   provider-level label: PotentialFraud Yes / No (~9.4% Yes)

How fraud is simulated
  ~9.4% of providers are fraudulent. Each fraudulent provider runs a random subset of
  schemes (upcoding, duplicate billing, billing for deceased patients, overlapping stays,
  short stays billed at full cost, same-day split billing, inflated visit volume, shared
  physician networks). About 15% run none of them ("stealth" fraud the rules cannot see).
  About 6% of honest providers are "sloppy billers" with messy data, which creates
  realistic false positives. Ordinary noise also produces a few honest outliers.

Usage
  python scripts/generate_data.py               # full size, seed 42
  python scripts/generate_data.py --scale 0.1   # 10% sample for quick tests
"""
import argparse
from pathlib import Path

import numpy as np
import pandas as pd

DAY0 = np.datetime64("2009-01-01")
LAST_DAY = 364
CHRONIC = ["ChronicCond_Alzheimer", "ChronicCond_Heartfailure", "ChronicCond_KidneyDisease",
           "ChronicCond_Cancer", "ChronicCond_ObstrPulmonary", "ChronicCond_Depression",
           "ChronicCond_Diabetes", "ChronicCond_IschemicHeart", "ChronicCond_Osteoporasis",
           "ChronicCond_rheumatoidarthritis", "ChronicCond_stroke"]
CHRONIC_P = [0.33, 0.49, 0.31, 0.12, 0.23, 0.36, 0.60, 0.68, 0.27, 0.26, 0.08]
SCHEME_P = {"upcoding": 0.45, "duplicates": 0.35, "deceased": 0.30, "overlap": 0.35,
            "short_stay": 0.25, "split_billing": 0.30, "high_volume": 0.50, "network": 0.40}
N_PHYS, N_COMMON_PHYS, N_NETWORK_PHYS = 90_000, 2_000, 400


def dates(days):
    return (DAY0 + np.asarray(days).astype("timedelta64[D]")).astype(str)


# ------------------------------------------------------------------ entities
def make_providers(n, rng):
    fraud = rng.random(n) < 0.094
    stealth = fraud & (rng.random(n) < 0.15)
    schemes = {s: fraud & ~stealth & (rng.random(n) < p) for s, p in SCHEME_P.items()}
    sloppy = ~fraud & (rng.random(n) < 0.06)
    op_w = np.where(fraud, np.exp(rng.normal(4.4, 1.0, n)), np.exp(rng.normal(3.3, 1.2, n)))
    has_ip = rng.random(n) < np.where(fraud, 0.65, 0.35)
    ip_w = np.where(has_ip, np.exp(rng.normal(2.0, 1.0, n)) * np.where(fraud, 2.5, 1.0), 0.0)
    cpb = np.where(schemes["high_volume"], rng.uniform(4, 8, n), rng.uniform(1.2, 2.8, n))
    return dict(ids=np.array([f"PRV{51001 + i}" for i in range(n)]), fraud=fraud,
                sloppy=sloppy, schemes=schemes, op_w=op_w, ip_w=ip_w, cpb=cpb)


def make_beneficiaries(n, rng):
    age = np.clip(rng.normal(73, 12, n), 26, 100)
    dob = -(age * 365.25).astype(int)                     # days before 2009-01-01
    dies = rng.random(n) < 0.0105
    dod_day = np.where(dies, rng.integers(31, LAST_DAY, n), -1)
    df = pd.DataFrame({
        "BeneID": [f"BENE{11001 + i}" for i in range(n)],
        "DOB": dates(dob),
        "DOD": np.where(dies, dates(np.maximum(dod_day, 0)), None),
        "Gender": rng.choice([1, 2], n, p=[0.43, 0.57]),
        "Race": rng.choice([1, 2, 3, 5], n, p=[0.85, 0.10, 0.02, 0.03]),
        "RenalDiseaseIndicator": np.where(rng.random(n) < 0.15, "Y", "0"),
        "State": rng.integers(1, 55, n),
        "County": rng.integers(0, 1000, n),
        "NoOfMonths_PartACov": np.where(rng.random(n) < 0.01, 0, 12),
        "NoOfMonths_PartBCov": np.where(rng.random(n) < 0.01, 0, 12),
    })
    for c, p in zip(CHRONIC, CHRONIC_P):
        df[c] = np.where(rng.random(n) < p, 1, 2)
    return df, dod_day


# ------------------------------------------------------------------ claims
def base_claims(kind, counts, prov, panels, phys_panels, dod_day, codes, rng):
    n = int(counts.sum())
    p_idx = np.repeat(np.arange(len(counts)), counts)
    bene = np.empty(n, dtype=np.int64)
    att, opr, oth = (np.empty(n, dtype=np.int64) for _ in range(3))
    pos = 0
    for p, c in enumerate(counts):
        if c == 0:
            continue
        sl = slice(pos, pos + c)
        bene[sl] = rng.choice(panels[p], c)
        att[sl], opr[sl], oth[sl] = (rng.choice(phys_panels[p], c) for _ in range(3))
        pos += c

    # physicians shared across hospitals (legit) and fraud-ring physicians
    common = rng.random(n) < 0.03
    att[common] = N_PHYS + rng.integers(0, N_COMMON_PHYS, common.sum())
    ring = prov["schemes"]["network"][p_idx] & (rng.random(n) < 0.30)
    att[ring] = N_PHYS + N_COMMON_PHYS + rng.integers(0, N_NETWORK_PHYS, ring.sum())
    missing_p = np.select([prov["sloppy"][p_idx], prov["fraud"][p_idx]], [0.02, 0.015], 0.0025)
    att[rng.random(n) < missing_p] = -1
    opr[rng.random(n) >= (0.60 if kind == "ip" else 0.17)] = -1
    oth[rng.random(n) >= (0.12 if kind == "ip" else 0.37)] = -1

    if kind == "ip":
        dur = np.clip(np.round(rng.lognormal(1.4, 0.6, n)), 1, 35).astype(int)
        drg = rng.choice(len(codes["drg"]), n, p=codes["drg_p"])
        amt = codes["drg_base"][drg] * rng.lognormal(0, 0.22, n) * np.clip(1 + 0.04 * (dur - 4), 0.7, 2.0)
        n_diag = rng.integers(4, 11, n)
        n_proc = rng.choice([0, 1, 2, 3], n, p=[0.45, 0.35, 0.15, 0.05])
    else:
        dur = np.where(rng.random(n) < 0.85, 0, rng.integers(1, 21, n))
        drg = np.full(n, -1)
        amt = None
        n_diag = np.minimum(rng.geometric(0.45, n), 10)
        n_proc = (rng.random(n) < 0.005).astype(int)
    start = rng.integers(0, LAST_DAY - dur + 1)

    # keep honest claims before a beneficiary's death
    dead = (dod_day[bene] >= 0) & (start + dur >= dod_day[bene])
    room = dod_day[bene] - dur
    start = np.where(dead & (room > 0), rng.integers(0, np.maximum(room, 1)), start)
    stuck = dead & (room <= 0)
    alive_pool = np.flatnonzero(dod_day < 0)
    bene[stuck] = rng.choice(alive_pool, stuck.sum())

    diag = rng.choice(len(codes["diag"]), (n, 10), p=codes["diag_p"])
    diag[np.arange(10)[None, :] >= n_diag[:, None]] = -1
    proc = rng.integers(0, len(codes["proc"]), (n, 6))
    proc[np.arange(6)[None, :] >= n_proc[:, None]] = -1
    if amt is None:
        amt = codes["diag_base"][diag[:, 0]] * rng.lognormal(0, 0.45, n)

    return dict(kind=np.full(n, kind), prov=p_idx, bene=bene, att=att, opr=opr, oth=oth,
                start=start, end=start + dur, adm_diag=rng.choice(len(codes["diag"]), n, p=codes["diag_p"]),
                drg=drg, diag=diag, proc=proc, amt=amt.astype(float),
                ded=np.where(kind == "ip", np.where(rng.random(n) < 0.97, 1068.0, 0.0),
                             np.where(rng.random(n) < 0.05, rng.integers(1, 20, n) * 10.0, 0.0)))


def take(c, rows):
    return {k: v[rows].copy() for k, v in c.items()}


def concat(*cs):
    return {k: np.concatenate([c[k] for c in cs]) for k in cs[0]}


def inject(c, prov, dod_day, codes, rng):
    """Apply fraud schemes (and honest noise) to a claims dict; returns the new dict."""
    n = len(c["prov"])
    s = {k: v[c["prov"]] for k, v in prov["schemes"].items()}
    sloppy, ip = prov["sloppy"][c["prov"]], c["kind"] == "ip"
    u = lambda: rng.random(n)

    # upcoding: inflate amounts; inpatient claims also carry padded diagnosis lists
    up_ip = ip & np.where(s["upcoding"], u() < 0.30, u() < 0.003)
    up_op = ~ip & np.where(s["upcoding"], u() < 0.18, u() < 0.004)
    c["amt"][up_ip] *= rng.uniform(2.2, 3.5, up_ip.sum())
    c["amt"][up_op] *= rng.uniform(3.3, 5.0, up_op.sum())
    pad = ip & s["upcoding"] & (u() < 0.6)
    c["diag"][pad] = np.where(c["diag"][pad] < 0,
                              rng.choice(len(codes["diag"]), (pad.sum(), 10), p=codes["diag_p"]),
                              c["diag"][pad])

    # short stays billed far above the norm for the diagnosis group
    short = ip & s["short_stay"] & (u() < 0.25)
    c["end"][short] = c["start"][short] + rng.integers(0, 2, short.sum())
    c["amt"][short] = codes["drg_base"][c["drg"][short]] * rng.uniform(1.4, 2.0, short.sum())

    # claims for patients after their date of death
    dead_pool = np.flatnonzero((dod_day >= 0) & (dod_day <= 304))
    ghost = np.where(s["deceased"], u() < 0.03, np.where(sloppy, u() < 0.001, u() < 0.0002))
    c["bene"][ghost] = rng.choice(dead_pool, ghost.sum())
    dur = c["end"][ghost] - c["start"][ghost]
    c["start"][ghost] = np.minimum(dod_day[c["bene"][ghost]] + rng.integers(5, 51, ghost.sum()), LAST_DAY)
    c["end"][ghost] = np.minimum(c["start"][ghost] + dur, LAST_DAY)

    # date-integrity errors (end before start)
    bad = np.where(sloppy, u() < 0.01, np.where(prov["fraud"][c["prov"]], u() < 0.004, u() < 0.0005))
    c["start"][bad], c["end"][bad] = c["end"][bad] + rng.integers(1, 5, bad.sum()), c["start"][bad]

    extra = []
    # exact duplicate submissions
    dup = np.where(s["duplicates"], u() < 0.08, np.where(sloppy, u() < 0.02, u() < 0.002))
    extra.append(take(c, np.flatnonzero(dup)))
    # same-day split billing of one outpatient visit into several claims
    split = ~ip & np.where(s["split_billing"], u() < 0.08, np.where(sloppy, u() < 0.01, u() < 0.001))
    rows = np.repeat(np.flatnonzero(split), rng.integers(2, 4, split.sum()))
    sp = take(c, rows)
    sp["diag"][:, 0] = rng.choice(len(codes["diag"]), len(rows), p=codes["diag_p"])
    sp["amt"] *= rng.uniform(0.3, 0.8, len(rows))
    extra.append(sp)
    # a second inpatient stay billed inside an existing stay
    ovl = ip & np.where(s["overlap"], u() < 0.15, u() < 0.003)
    rows = np.flatnonzero(ovl)
    ov = take(c, rows)
    ov["start"] = c["start"][rows] + rng.integers(0, np.maximum(c["end"][rows] - c["start"][rows], 1))
    ov["end"] = np.minimum(ov["start"] + rng.integers(2, 7, len(rows)), LAST_DAY)
    ov["drg"] = rng.choice(len(codes["drg"]), len(rows), p=codes["drg_p"])
    ov["amt"] = codes["drg_base"][ov["drg"]] * rng.lognormal(0, 0.22, len(rows))
    extra.append(ov)
    return concat(c, *extra)


def to_frame(c, prov_ids, bene_ids, codes, kind):
    phys = lambda a: pd.Categorical.from_codes(np.where(a < 0, -1, a), codes["phys"])
    code = lambda a, cats: pd.Categorical.from_codes(a, cats)
    out = {
        "BeneID": bene_ids[c["bene"]],
        "ClaimID": None,
        "ClaimStartDt": dates(c["start"]),
        "ClaimEndDt": dates(c["end"]),
        "Provider": prov_ids[c["prov"]],
        "InscClaimAmtReimbursed": np.maximum(np.round(c["amt"], -2 if kind == "ip" else -1), 0).astype(int),
        "AttendingPhysician": phys(c["att"]),
        "OperatingPhysician": phys(c["opr"]),
        "OtherPhysician": phys(c["oth"]),
    }
    diag = {f"ClmDiagnosisCode_{i + 1}": code(c["diag"][:, i], codes["diag"]) for i in range(10)}
    proc = {f"ClmProcedureCode_{i + 1}": code(c["proc"][:, i], codes["proc"]) for i in range(6)}
    if kind == "ip":
        out.update({"AdmissionDt": dates(c["start"]),
                    "ClmAdmitDiagnosisCode": code(c["adm_diag"], codes["diag"]),
                    "DeductibleAmtPaid": c["ded"].astype(int),
                    "DischargeDt": dates(c["end"]),
                    "DiagnosisGroupCode": code(c["drg"], codes["drg"])})
        out.update(diag)
        out.update(proc)
    else:
        out.update(diag)
        out.update(proc)
        adm = np.where(np.random.default_rng(1).random(len(c["bene"])) < 0.2, c["adm_diag"], -1)
        out.update({"DeductibleAmtPaid": c["ded"].astype(int),
                    "ClmAdmitDiagnosisCode": code(adm, codes["diag"])})
    return pd.DataFrame(out)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--scale", type=float, default=1.0)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--out", default=str(Path(__file__).resolve().parents[1] / "data" / "raw"))
    args = ap.parse_args()
    rng = np.random.default_rng(args.seed)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)

    n_prov, n_bene = int(5400 * args.scale), int(138_000 * args.scale)
    n_ip, n_op = int(39_400 * args.scale), int(508_300 * args.scale)

    diag = np.unique(np.concatenate([rng.integers(1000, 99999, 1600).astype(str),
                                     [f"V{x}" for x in rng.integers(100, 9999, 200)]]))[:1500]
    drg = np.array(sorted({f"{x:03d}" for x in rng.integers(1, 999, 400)}))[:300]
    w_diag, w_drg = 1 / np.arange(1, len(diag) + 1) ** 0.9, 1 / np.arange(1, len(drg) + 1) ** 0.8
    codes = {
        "diag": diag, "diag_p": w_diag / w_diag.sum(), "diag_base": rng.lognormal(4.9, 0.7, len(diag)),
        "drg": drg, "drg_p": w_drg / w_drg.sum(), "drg_base": rng.lognormal(8.9, 0.55, len(drg)),
        "proc": np.array([str(x) for x in rng.choice(np.arange(1000, 9999), 1200, replace=False)]),
        "phys": np.array([f"PHY{330000 + i}" for i in range(N_PHYS + N_COMMON_PHYS + N_NETWORK_PHYS)]),
    }

    prov = make_providers(n_prov, rng)
    bene, dod_day = make_beneficiaries(n_bene, rng)
    op_counts = rng.multinomial(n_op, prov["op_w"] / prov["op_w"].sum())
    ip_counts = rng.multinomial(n_ip, prov["ip_w"] / prov["ip_w"].sum())
    totals = op_counts + ip_counts
    panels = [rng.integers(0, n_bene, max(1, round(t / prov["cpb"][p]))) for p, t in enumerate(totals)]
    phys_panels = [rng.integers(0, N_PHYS, max(1, t // 80 + 1)) for t in totals]

    frames = {}
    for kind, counts, start_id in (("ip", ip_counts, 10_000), ("op", op_counts, 100_000)):
        c = base_claims(kind, counts, prov, panels, phys_panels, dod_day, codes, rng)
        c = inject(c, prov, dod_day, codes, rng)
        c = take(c, rng.permutation(len(c["prov"])))
        df = to_frame(c, prov["ids"], bene["BeneID"].to_numpy(), codes, kind)
        df["ClaimID"] = [f"CLM{start_id + i}" for i in range(len(df))]
        frames[kind] = df

    # beneficiary annual totals, as in the Kaggle file
    for kind, col in (("ip", "IP"), ("op", "OP")):
        g = frames[kind].groupby("BeneID")[["InscClaimAmtReimbursed", "DeductibleAmtPaid"]].sum()
        bene[f"{col}AnnualReimbursementAmt"] = bene["BeneID"].map(g["InscClaimAmtReimbursed"]).fillna(0).astype(int)
        bene[f"{col}AnnualDeductibleAmt"] = bene["BeneID"].map(g["DeductibleAmtPaid"]).fillna(0).astype(int)

    used = pd.concat([frames["ip"]["Provider"], frames["op"]["Provider"]]).unique()
    labels = pd.DataFrame({"Provider": prov["ids"], "PotentialFraud": np.where(prov["fraud"], "Yes", "No")})
    labels = labels[labels["Provider"].isin(used)]

    bene.to_csv(out / "Train_Beneficiarydata.csv", index=False)
    frames["ip"].to_csv(out / "Train_Inpatientdata.csv", index=False)
    frames["op"].to_csv(out / "Train_Outpatientdata.csv", index=False)
    labels.to_csv(out / "Train.csv", index=False)
    print(f"Train_Beneficiarydata.csv {len(bene):>9,} rows")
    print(f"Train_Inpatientdata.csv   {len(frames['ip']):>9,} rows")
    print(f"Train_Outpatientdata.csv  {len(frames['op']):>9,} rows")
    print(f"Train.csv                 {len(labels):>9,} providers, "
          f"{(labels.PotentialFraud == 'Yes').mean():.1%} labelled fraud")
    print(f"Total claims              {len(frames['ip']) + len(frames['op']):>9,}")


if __name__ == "__main__":
    main()
