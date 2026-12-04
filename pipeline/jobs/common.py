"""Small helpers shared by preprocess.py, baseline.py and random_forest.py."""
import csv
import json
from pathlib import Path
from time import perf_counter

from pyspark.sql import SparkSession

CODE_FOLDER = Path(__file__).resolve().parents[2]      # holds jobs/, scripts/, splits/, pipeline/


def start_spark(app_name):
    spark = (SparkSession.builder.appName(app_name)
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    spark.conf.set("spark.sql.adaptive.enabled", "true")
    # Spark's default of 200 shuffle partitions makes hundreds of tiny files at this size.
    # A value set on the spark-submit line is left alone.
    if spark.conf.get("spark.sql.shuffle.partitions") == "200":
        spark.conf.set("spark.sql.shuffle.partitions", "24")
    return spark


def folder_exists(spark, path):
    hadoop_path = spark._jvm.org.apache.hadoop.fs.Path(path)
    file_system = hadoop_path.getFileSystem(spark.sparkContext._jsc.hadoopConfiguration())
    return file_system.exists(hadoop_path)


def stop_if_missing(spark, paths):
    """Each script expects its inputs to exist already. Say which ones do not."""
    missing = [path for path in paths if not folder_exists(spark, path)]
    if missing:
        raise SystemExit("missing input (run the earlier step first):\n  " + "\n  ".join(missing))


def stop_if_present(spark, paths):
    """Nothing is ever overwritten: stop before any work if an output is already there."""
    present = [path for path in paths if folder_exists(spark, path)]
    if present:
        raise SystemExit("output already exists (remove it to redo):\n  " + "\n  ".join(present))


def write_csv(path, header, rows):
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="") as f:
        csv.writer(f).writerows([header, *rows])


class RunLog:
    """Seconds and a few facts per step: printed as they happen, saved as JSON at the end."""

    def __init__(self, spark, settings):
        version_file = CODE_FOLDER / ".code_version"
        self.record = dict(
            settings,
            spark_version=spark.version,
            master=spark.sparkContext.master,
            shuffle_partitions=spark.conf.get("spark.sql.shuffle.partitions"),
            code_version=version_file.read_text().strip() if version_file.exists() else "unknown",
            steps=[])
        self.step_started = perf_counter()

    def step(self, name, **facts):
        seconds = round(perf_counter() - self.step_started, 1)
        self.record["steps"].append(dict(step=name, seconds=seconds, **facts))
        print(self.record["steps"][-1], flush=True)
        self.step_started = perf_counter()

    def save(self, path):
        Path(path).parent.mkdir(parents=True, exist_ok=True)
        Path(path).write_text(json.dumps(self.record, indent=2) + "\n")
        print("total seconds:", round(sum(step["seconds"] for step in self.record["steps"]), 1))
