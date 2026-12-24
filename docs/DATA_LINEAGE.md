# Data and artifact lineage

The supplied reference README/REPORT describe a **synthetic dataset** based on the Kaggle Healthcare Provider Fraud Detection Analysis schema. Four raw CSVs were byte-identical between the local ZIP and the earlier Part 6 deployment bundle. The practice session reused these files rather than generating new data; the generator is kept for independent future study. The raw files were not regenerated or independently verified as synthetic beyond the source documentation and consistency checks. Keep raw and detailed data private unless licensing and privacy have been verified.

| Input | Rows | Grain |
|---|---:|---|
| Train_Beneficiarydata.csv | 138,000 | beneficiary |
| Train_Inpatientdata.csv | 40,647 | inpatient claim |
| Train_Outpatientdata.csv | 517,817 | outpatient claim |
| Train.csv | 5,392 | provider label (495 positive) |

Raw CSV columns and claim service dates are modeled on 2009 data; AWS processing batch date is 2026-12-19 (not service date). Monthly outputs include 3 claims in January 2010.

## Package origin
- Local ZIP: repo source, local reference outputs and five chart images, four raw CSVs, practice smoke tests and prior report. Removed generated .venv, cache, and Python binaries from deliverable; reinstall dependencies.
- Earlier Part 6 ZIP: deployment/teardown scripts with explicit region support and safer guards, deployment notes. Core shared data matched. Older scripts kept as variants.
- AWS ZIP: exact six CSV/JSON entries, three aggregate CSVs + one JSON public, full six included in private companion. Claim flags Parquet was visible in AWS but not part of download; not fabricated.
- Earlier Practice Part 4/5 scripts: recovered from supplied files; fresh output generated against AWS CSV and identified separately from saved AWS data.
- Twelve AWS screenshots: only personal identifiers, account/bucket/ARN identifiers and query IDs obscured; dates and meaningful statuses/pipeline contents unchanged.
- Local original reference reports are snapshots, not current claims about deployment.
- No original Power BI .pbix, exported Athena result files, CloudWatch log exports or SNS delivery email were provided; not fabricated.

## Private companion
Restore the companion ZIP to the same parent directory as the GitHub ZIP. It includes the raw data, detailed provider scores, cloud flagged-claims table, full cloud reporting export and recovered analysis detail outputs, plus exact local summary files already in public repo as applicable. .gitignore excludes raw, provider scores, flagged claims, generated Parquet and detailed learning output. Review other newly generated files before publishing.
