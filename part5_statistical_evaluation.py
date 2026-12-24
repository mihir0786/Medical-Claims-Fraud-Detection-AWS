"""Part 5: evaluate existing provider scores without changing the fraud engine.
Run from project root: python part5_statistical_evaluation.py
Optional: --monthly outputs/learning/part5_monthly_summary.csv
Outputs are retrospective synthetic-label evaluations, not actual fraud losses.
"""
from pathlib import Path
import argparse
import importlib.util
import json
import numpy as np
import pandas as pd
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.ticker import PercentFormatter

ROOT = Path(__file__).resolve().parent


def ratio(a, b):
    return float(a / b) if b else np.nan


def evaluate(p, selected):
    """Unknown labels count toward workload, but not confusion matrix metrics."""
    selected = pd.Series(selected, index=p.index).astype(bool)
    pos = p.potential_fraud.eq(1)
    neg = p.potential_fraud.eq(0)
    tp, fp = int((selected & pos).sum()), int((selected & neg).sum())
    fn, tn = int((~selected & pos).sum()), int((~selected & neg).sum())
    precision = ratio(tp, tp + fp)
    prevalence = ratio(tp + fn, tp + fp + fn + tn)
    return dict(selected=int(selected.sum()), workload=ratio(selected.sum(), len(p)),
                unknown_selected=int((selected & ~(pos | neg)).sum()),
                tp=tp, fp=fp, fn=fn, tn=tn, precision=precision,
                recall=ratio(tp, tp + fn), fpr=ratio(fp, fp + tn),
                fdr=ratio(fp, tp + fp), specificity=ratio(tn, fp + tn),
                accuracy=ratio(tp + tn, tp + fp + fn + tn),
                f1=ratio(2 * tp, 2 * tp + fp + fn),
                lift=precision / prevalence if prevalence > 0 else np.nan,
                baseline_flagged_amount_selected=float(p.loc[selected, 'flagged_amount'].sum()),
                total_reimbursement_selected=float(p.loc[selected, 'total_reimbursed'].sum()))


def score_with_weights(p, weights):
    # Rebuild UNCAPPED points; do not subtract from the already capped score.
    points = sum(p[f'{rid}_flag'] * weight for rid, weight in weights.items())
    return points, points.clip(upper=100)


def curve_metrics(p, score):
    # Every distinct score threshold, with an extra point selecting nobody.
    thresholds = [np.inf] + sorted(score.unique(), reverse=True)
    curve = pd.DataFrame([dict(threshold=t, **evaluate(p, score >= t)) for t in thresholds])
    if not (p.potential_fraud.eq(1).any() and p.potential_fraud.eq(0).any()):
        raise ValueError('ROC and PR evaluation require both label classes.')
    # Tie-aware ROC AUC via trapezoidal integration.
    x, y = curve.fpr.to_numpy(), curve.recall.to_numpy()
    auc = float(np.sum(np.diff(x) * (y[:-1] + y[1:]) / 2))
    # Average precision: step-weighted precision at each recall increase.
    ap = float(np.sum(np.diff(y) * curve.precision.iloc[1:].fillna(0).to_numpy()))
    return curve, auc, ap


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument('--providers', type=Path, default=ROOT/'outputs/learning/part4_provider_risk_scores.csv')
    ap.add_argument('--config', type=Path, default=ROOT/'src/fraud_pipeline/config.py')
    ap.add_argument('--monthly', type=Path, help='Optional monthly summary from the same baseline run')
    ap.add_argument('--out', type=Path, default=ROOT/'outputs/learning/part5_evaluation')
    args = ap.parse_args()
    for path in (args.providers, args.config):
        if not path.is_file():
            raise SystemExit(f'Missing input: {path}')
    spec = importlib.util.spec_from_file_location('project_config', args.config)
    C = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(C)
    rules = list(C.CLAIM_RULES) + list(C.PROVIDER_RULES)
    weights = {r[0]: r[3] for r in rules}
    high, medium = C.RISK_TIERS[0][1], C.RISK_TIERS[1][1]
    p = pd.read_csv(args.providers)
    required = {'provider_id','potential_fraud','risk_points','risk_score','risk_tier','total_claims',
                'flagged_claims','flagged_amount','total_reimbursed','rules_triggered','rules_flagged'} | {f'{r}_flag' for r in weights}
    if missing := required - set(p.columns):
        raise ValueError(f'Missing provider columns: {sorted(missing)}')
    if p.empty or p.provider_id.isna().any() or not p.provider_id.is_unique:
        raise ValueError('Provider table must contain one non-null unique ID per row.')
    if not p.potential_fraud.dropna().isin([0,1]).all():
        raise ValueError('Labels must be 0, 1 or missing.')
    for rid in weights:
        if not p[f'{rid}_flag'].isin([0,1]).all():
            raise ValueError(f'Invalid flag: {rid}')
    for col in ('total_claims','flagged_claims','total_reimbursed','flagged_amount','risk_points','risk_score'):
        if not np.isfinite(p[col]).all():
            raise ValueError(f'Invalid numeric values: {col}')
    points, score = score_with_weights(p, weights)
    if not points.eq(p.risk_points).all() or not score.eq(p.risk_score).all():
        raise ValueError('Current config weights do not reproduce CSV scores. Use matching config and export.')
    tier = np.select([score >= high, score >= medium], ['High','Medium'], default='Low')
    if not (tier == p.risk_tier).all():
        raise ValueError('Tier thresholds do not reproduce CSV tiers.')
    labelled = p.potential_fraud.isin([0,1])
    prevalence = float(p.loc[labelled, 'potential_fraud'].mean())
    if not 0 < prevalence < 1:
        raise ValueError('Both label classes are required for this evaluation.')
    args.out.mkdir(parents=True, exist_ok=True)
    print(f'Providers: {len(p):,} | Positive labels: {p.potential_fraud.eq(1).sum():,} | Unknown: {(~labelled).sum():,} | Prevalence: {prevalence:.2%}')
    
    def save(df, filename):
        df.to_csv(args.out/filename, index=False)
        return df

    def plot_save(fig, filename):
        fig.tight_layout()
        fig.savefig(args.out/filename, dpi=160, bbox_inches='tight')
        plt.close(fig)

    # 1. Baseline binary classification metrics.
    baseline = save(pd.DataFrame([dict(strategy='High only', threshold=high, **evaluate(p,score>=high)),
                                 dict(strategy='High + Medium', threshold=medium, **evaluate(p,score>=medium))]), '01_baseline_metrics.csv')
    print('\nBASELINE\n', baseline[['strategy','selected','tp','fp','fn','tn','precision','recall','fpr','f1']].to_string(index=False))
    fig, ax = plt.subplots(figsize=(5,4))
    r = baseline.iloc[0]
    cm = np.array([[r.tp,r.fn],[r.fp,r.tn]], dtype=int)
    ax.imshow(cm, cmap='Blues')
    for i in range(2):
        for j in range(2):
            ax.text(j,i,f'{cm[i,j]:,}',ha='center',va='center',color='white' if cm[i,j]>cm.max()/2 else 'black',fontsize=13)
    ax.set(xticks=[0,1],yticks=[0,1],xticklabels=['Positive','Negative'],yticklabels=['Positive','Negative'],xlabel='Selected for review',ylabel='Actual label',title=f'Confusion matrix: score ≥ {high}')
    plot_save(fig,'01_confusion_matrix.png')

    # 2. Threshold sensitivity, ROC and average precision.
    sweep = save(pd.DataFrame([dict(threshold=t, **evaluate(p, score>=t)) for t in range(101)]), '02_threshold_sweep.csv')
    curve, auc, average_precision = curve_metrics(p,score)
    save(curve,'03_roc_pr_points.csv')
    best = sweep.sort_values(['f1','threshold'],ascending=[False,False]).iloc[0]
    print(f'\nROC AUC: {auc:.4f} | Average precision: {average_precision:.4f} | Highest in-sample F1: {best.f1:.2%} at score >= {int(best.threshold)}')
    fig, ax = plt.subplots(figsize=(8,4.5))
    for col in ['precision','recall','f1','fpr']:
        ax.plot(sweep.threshold,sweep[col],label=col.upper())
    ax.axvline(medium,ls=':',color='grey'); ax.axvline(high,ls=':',color='grey')
    ax.yaxis.set_major_formatter(PercentFormatter(1)); ax.set(xlabel='Minimum score',ylabel='Metric',title='Threshold sensitivity'); ax.legend()
    plot_save(fig,'02_threshold_sensitivity.png')
    fig, ax = plt.subplots(figsize=(5.5,5))
    ax.plot(curve.fpr,curve.recall,label=f'ROC AUC = {auc:.3f}'); ax.plot([0,1],[0,1],'--',label='Random baseline')
    ax.set(xlim=(0,1),ylim=(0,1.02),xlabel='False-positive rate',ylabel='True-positive rate (recall)',title='ROC curve'); ax.legend()
    plot_save(fig,'03_roc_curve.png')
    fig, ax = plt.subplots(figsize=(5.5,5))
    pr = curve.precision.fillna(1)
    ax.step(curve.recall,pr,where='pre',label=f'Average precision = {average_precision:.3f}'); ax.axhline(prevalence,ls='--',label=f'Base rate = {prevalence:.1%}')
    ax.set(xlim=(0,1),ylim=(0,1.02),xlabel='Recall',ylabel='Precision',title='Precision-recall curve'); ax.legend()
    plot_save(fig,'04_precision_recall_curve.png')

    # 3. Individual rule performance and governance screening.
    rule_table = save(pd.DataFrame([dict(rule_id=r[0],rule_name=r[2],weight=r[3],**evaluate(p,p[f'{r[0]}_flag'].eq(1))) for r in rules]).assign(
        governance_candidate=lambda d: (d.precision<.30)|(d.lift<2)), '04_rule_metrics.csv')
    print('\nGOVERNANCE CANDIDATES\n',rule_table.loc[rule_table.governance_candidate,['rule_id','precision','recall','lift']].to_string(index=False))
    fig, ax = plt.subplots(figsize=(8,6))
    ordered=rule_table.sort_values('precision'); yy=np.arange(len(ordered))
    ax.barh(yy-.18,ordered.precision,.35,label='Precision'); ax.barh(yy+.18,ordered.recall,.35,label='Recall'); ax.axvline(.30,ls=':',color='grey',label='30% precision screen')
    ax.set(yticks=yy,yticklabels=ordered.rule_id,xlim=(0,1.05),title='Individual rule performance'); ax.xaxis.set_major_formatter(PercentFormatter(1)); ax.legend()
    plot_save(fig,'05_rule_performance.png')

    # 4. Controlled ablation and a partial reweighting scenario.
    experiments = {'Baseline':{},'Remove R11':{'R11':0},'Remove P05':{'P05':0},'Remove both':{'R11':0,'P05':0},'Reduce both to 2':{'R11':2,'P05':2}}
    rows=[]; transitions=[]
    for name, updates in experiments.items():
        new_points,new_score = score_with_weights(p,weights|updates)
        new_tier=np.select([new_score>=high,new_score>=medium],['High','Medium'],default='Low')
        for scope,t in [('High only',high),('High + Medium',medium)]:
            rows.append(dict(scenario=name,scope=scope,threshold=t,changed_scores=int(new_score.ne(score).sum()),changed_tiers=int((new_tier!=tier).sum()),**evaluate(p,new_score>=t)))
        trans=pd.crosstab(pd.Series(tier,name='baseline_tier'),pd.Series(new_tier,name='scenario_tier')).stack().reset_index(name='providers')
        trans.insert(0,'scenario',name); transitions.append(trans)
    scenarios=save(pd.DataFrame(rows),'05_ablation_scenarios.csv')
    save(pd.concat(transitions,ignore_index=True),'06_tier_transitions.csv')
    print('\nABLATION\n',scenarios[['scenario','scope','selected','tp','fp','precision','recall','fpr','f1']].to_string(index=False))
    fig, ax = plt.subplots(figsize=(9,4.6))
    sc=scenarios[scenarios.scope.eq('High only')]; xx=np.arange(len(sc))
    ax.bar(xx-.18,sc.precision,.35,label='Precision'); ax.bar(xx+.18,sc.recall,.35,label='Recall')
    ax.set(xticks=xx,xticklabels=sc.scenario,ylim=(0,1.08),title='Ablation: High-risk selection'); ax.yaxis.set_major_formatter(PercentFormatter(1)); ax.tick_params(axis='x',rotation=15); ax.legend()
    plot_save(fig,'06_ablation_comparison.png')
    # Leave one rule out: incremental contribution to the fixed threshold model.
    loo=[]
    for rid in weights:
        _,s=score_with_weights(p,weights|{rid:0})
        for scope,t in [('High only',high),('High + Medium',medium)]:
            b=evaluate(p,score>=t); a=evaluate(p,s>=t)
            loo.append(dict(removed_rule=rid,scope=scope,**a,delta_tp=a['tp']-b['tp'],delta_fp=a['fp']-b['fp'],delta_f1=a['f1']-b['f1']))
    save(pd.DataFrame(loo),'07_leave_one_rule_out.csv')

    # 5. Business target checks and provider explanation audit.
    expected_ids=p[[f'{r}_flag' for r in weights]].apply(lambda row: {r for r in weights if row[f'{r}_flag']==1},axis=1)
    actual_ids=p.rules_triggered.fillna('').map(lambda x:{v.strip() for v in str(x).split(',') if v.strip()})
    correct=expected_ids.eq(actual_ids)&expected_ids.map(len).eq(p.rules_flagged)
    has_flags=expected_ids.map(len).gt(0)
    explanation_rate=ratio((correct&has_flags).sum(),has_flags.sum())
    h,b=baseline.iloc[0],baseline.iloc[1]
    audit=save(pd.DataFrame([
        dict(metric='High precision',actual=h.precision,target=.8,status='PASS' if h.precision>=.8 else 'FAIL'),
        dict(metric='High FPR',actual=h.fpr,target=.01,status='PASS' if h.fpr<=.01 else 'FAIL'),
        dict(metric='High + Medium recall',actual=b.recall,target=.7,status='PASS' if b.recall>=.7 else 'FAIL'),
        dict(metric='Provider rule explanation agreement',actual=explanation_rate,target=1,status='PASS' if correct.all() else 'FAIL'),
        dict(metric='Claim explanation audit',actual=np.nan,target=1,status='NOT TESTED'),
        dict(metric='AWS upload-to-completion minutes',actual=np.nan,target=15,status='NOT TESTED')]),'08_brd_checks.csv')
    print('\nBRD CHECKS\n',audit.to_string(index=False))
    summary=dict(providers=len(p),positive_labels=int(p.potential_fraud.eq(1).sum()),unknown_labels=int((~labelled).sum()),prevalence=prevalence,roc_auc=auc,average_precision=average_precision,best_in_sample_f1=float(best.f1),best_threshold=int(best.threshold),provider_explanation_agreement=explanation_rate if np.isfinite(explanation_rate) else None)

    # 6. Monthly trends: explicit input, reconciled with baseline provider totals.
    if args.monthly:
        m=pd.read_csv(args.monthly,parse_dates=['claim_month'])
        if m.claim_month.isna().any() or m.duplicated(['claim_month','claim_type']).any():
            raise ValueError('Monthly data contains missing dates or duplicate month/type keys.')
        cols=['claims','amount_reimbursed','flagged_claims','flagged_amount','high_risk_provider_amount']
        expected=[p.total_claims.sum(),p.total_reimbursed.sum(),p.flagged_claims.sum(),p.flagged_amount.sum(),p.loc[score>=high,'total_reimbursed'].sum()]
        if not np.allclose(m[cols].sum().to_numpy(),expected,rtol=0,atol=.01):
            raise ValueError('Monthly totals do not reconcile to the provider baseline. Check source/run.')
        monthly=m.groupby('claim_month',as_index=False)[cols].sum().sort_values('claim_month')
        monthly['flagged_claim_rate']=monthly.flagged_claims/monthly.claims.replace(0,np.nan)
        monthly['flagged_amount_rate']=monthly.flagged_amount/monthly.amount_reimbursed.replace(0,np.nan)
        monthly['flagged_amount_mom']=monthly.flagged_amount.pct_change(fill_method=None)
        save(monthly,'09_monthly_trends.csv')
        # Reference data's complete calendar-year window; retain every month in CSV.
        plot=monthly[monthly.claim_month.dt.year.eq(2009)]
        if plot.empty: plot=monthly
        fig,ax=plt.subplots(figsize=(9,4.5))
        for col,label in [('amount_reimbursed','All reimbursement'),('high_risk_provider_amount','High-tier provider reimbursement'),('flagged_amount','Flagged claim reimbursement')]:
            ax.plot(plot.claim_month,plot[col]/1e6,marker='o',label=label)
        ax.set(ylabel='USD millions',title='Monthly reimbursement (2009 if present)'); ax.legend(); fig.autofmt_xdate()
        plot_save(fig,'07_monthly_trends.png')
        print('\nMONTHLY TRENDS\n',monthly.to_string(index=False)); summary['monthly_reconciled']=True
    else:
        print('\nMonthly analysis skipped. Supply --monthly with a matching summary CSV.')
        summary['monthly_reconciled']=False
    (args.out/'evaluation_summary.json').write_text(json.dumps(summary,indent=2,allow_nan=False),encoding='utf-8')
    print(f'\nPart 5 complete. Reports written to {args.out}')


if __name__=='__main__':
    main()
