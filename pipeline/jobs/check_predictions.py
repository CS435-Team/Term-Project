"""Find the bad predictions that make scripts/evaluate.py stop with
"Missing or nonfinite predictions/targets".

    spark-submit pipeline/jobs/check_predictions.py FOLDER [FOLDER ...]

Prints, for every folder, model, horizon and group: how many rows, and how many have a
missing, NaN or infinite prediction or target. Then a few example rows.
"""
import sys

from pyspark.sql import functions as F

from common import start_spark


def is_bad(column):
    value = F.col(column)
    return value.isNull() | F.isnan(value) | (F.abs(value) == float("inf"))


def main():
    spark = start_spark("ismn-check-predictions")
    for folder in sys.argv[1:]:
        predictions = spark.read.parquet(folder)
        summary = (predictions.groupBy("model", "horizon", "cell")
                   .agg(F.count("*").alias("rows"),
                        F.sum(is_bad("pred").cast("int")).alias("bad_predictions"),
                        F.sum(is_bad("sm_mean").cast("int")).alias("bad_targets"))
                   .orderBy("model", "horizon", "cell"))
        print(f"\n== {folder}")
        summary.show(50, truncate=False)
        examples = predictions.filter(is_bad("pred") | is_bad("sm_mean"))
        if examples.limit(1).count():
            examples.select("model", "cell", "network", "station", "date", "sm_mean", "pred").show(10, truncate=False)
    spark.stop()


if __name__ == "__main__":
    main()
