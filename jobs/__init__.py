"""Spark jobs for the ISMN soil moisture term project.

The same code runs in Spark local mode on a laptop (Colorado, through
local/run_colorado.sh) and on the cluster (with spark-submit).

    parse_hourly     - Job A: raw .stm lines -> hourly Parquet (variable/year)
    build_features   - Job C: lags, static columns, team split labels
    model_common     - rows, features and metrics shared by the training jobs
    train_linear     - Job D: persistence and a linear baseline

The daily table (Job B) comes from clean_daily_spark.py at the repo root (task #5).

Rule: a job file imports only pyspark and the standard library, never the
`prep` package. That keeps `spark-submit jobs/<name>.py` working on the
cluster without shipping extra code.
"""
