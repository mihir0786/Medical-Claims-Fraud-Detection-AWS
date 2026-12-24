# Input data directory

Place the four authorized reference CSVs here:
- Train_Beneficiarydata.csv
- Train_Inpatientdata.csv
- Train_Outpatientdata.csv
- Train.csv

Restore them from the private companion archive for the supplied learning batch. Do not upload raw CSVs to GitHub. The optional generator in scripts/ creates a separate synthetic dataset for later learning, and can overwrite the raw files; it is not needed to replicate the provided run. See docs/DATA_LINEAGE.md.
