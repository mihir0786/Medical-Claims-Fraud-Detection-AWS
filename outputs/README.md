# Outputs
- curated/ and powerbi/: original supplied local reference aggregate outputs. Private provider files can be restored from the companion archive; the original local flagged-claim CSV and curated Parquet were not supplied.
- aws/2026-12-19/: original AWS aggregate CSVs and run summary. Restore the full six-file AWS export privately if working with detailed data.
- analysis/part4 and analysis/part5: aggregate outputs from a fresh run of the recovered practice scripts, using the actual AWS provider and monthly CSVs. Provider-level and sensitive listings are held in the private archive.
- figures/: original supplied visualizations. They correspond to the local reference run, not every exact AWS score.

Claim-level rule counts are not additive across rules. The reported 32,094 rule-flagged claims differs from the 101,054-row AWS flagged_claims reporting extract, which also includes unflagged claims from High-risk providers. Reimbursement values are associated exposure, not actual fraud or savings.
