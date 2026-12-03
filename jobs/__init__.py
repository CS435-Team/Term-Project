"""Spark jobs for the ISMN soil moisture term project.

The same code runs in Spark local mode on a laptop (Colorado, through
local/run_colorado.sh) and on the cluster (with spark-submit).

    parse_hourly     - Job A: raw .stm lines -> hourly Parquet (variable/year)
    daily_aggregate  - Job B: hourly -> one row per station and day
    build_features   - Job C: lags, static columns, station train/val/test split
    train_rf         - Job D: baselines and a random forest

Rule: a job file imports only pyspark and the standard library, never the
`prep` package. That keeps `spark-submit jobs/<name>.py` working on the
cluster without shipping extra code.
"""
