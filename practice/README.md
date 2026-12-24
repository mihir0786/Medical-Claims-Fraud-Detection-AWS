# Learning exercises, not a polished production application

The local project ZIP included `part2_etl.py` and `test_spark.py`; both contain the same Spark environment test snapshot. This is preserved byte-for-byte. The conversation records the later Part 2 completion (558,464 claims, 17 standardized and 28 enriched columns, no duplicate claim IDs), but the longer Part 2 script and the standalone Part 3 / Part 4 scoring scripts were not in that ZIP. Core logic for these stages is preserved in `src/fraud_pipeline/transform.py`; do not represent missing scripts as recovered. If you find them, add them to the root or this directory, preserve their dependencies and update this inventory.

The earlier provided `part4_detailed_analysis.py` and `part5_statistical_evaluation.py` were recovered, unchanged. A duplicate Part 4 version is in `variants/`. The original local deploy/teardown scripts and original S3 policy are also kept in `variants/` for comparison, not recommended for execution.

## Actual troubleshooting
| Issue encountered | Lesson |
|---|---|
| PowerShell could not find `py` | Use installed `python` command and confirm version. |
| Path with parentheses caused Java gateway process to exit | Moved working folder to a simple path; Windows shell quoting matters. |
| Java not installed / JAVA_HOME unset | Spark runs through the JVM; configure JDK before running PySpark. |
| Spark winutils / native Hadoop warning | Spark initialized and rangetest succeeded despite warning; address only if a filesystem operation fails. |
| `NameError: T is not defined` | Import the transformation module before calling its functions. |
| `distutils` missing during PySpark toPandas | Match supported Python (3.11) and packaging dependencies; runner already has a collect-to-pandas path. |
| Part 4 analysis CSV missing | Export must succeed before downstream evaluation. Pass a compatible actual output using explicit arguments. |
| Glue RAW_PATH and BATCH_ID missing | Manual Glue runs require those runtime arguments, unlike trigger-driven runs. |
| Glue S3 PutObject denied on top-level folder marker | IAM permission for a child prefix does not cover a sibling key such as curated_$folder$. |
| Two failed Glue runs before success | Read errors, fix parameters and scoped permission, then rerun and inspect the output. |
| Taking a break / avoiding credit use | Verify run/session/crawler states, avoid new markers and disable automation if needed; storage/logs may still cost. |

## Re-run recovered exercises without Spark
After merging the private companion archive:

```powershell
python part4_detailed_analysis.py --input outputs/aws/2026-12-19/provider_risk_scores.csv --output outputs/learning/aws_part4
python part5_statistical_evaluation.py --providers outputs/aws/2026-12-19/provider_risk_scores.csv --monthly outputs/aws/2026-12-19/monthly_summary.csv --out outputs/learning/aws_part5
```

For this packaging pass both scripts were run on the actual AWS-exported provider table; results are a **new retrospective analysis**, not an assertion that the original practice output was identical. Public aggregate results are in outputs/analysis/. Private detailed results are in the companion archive.

No attempt was made to rewrite every practice file into a perfect project. The original runner and transformation code remain the source of truth.
