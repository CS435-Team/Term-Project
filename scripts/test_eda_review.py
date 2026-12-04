import ast
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

spark = SparkSession.builder.appName("EDA review checks").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
try:
    source = Path("scripts/eda_daily.py").read_text()
    tree = ast.parse(source)
    node = next(n for n in tree.body if isinstance(n, ast.Assign)
                and any(isinstance(t, ast.Name) and t.id == "seasonal"
                        for t in n.targets))
    sm = spark.createDataFrame([
        ("SNOTEL", "A", "2020-03-01", .2),
        ("SNOTEL", "A", "2021-03-01", .3),
        ("SNOTEL", "A", "2022-03-01", .4),
        ("SNOTEL", "B", "2020-03-01", .5),
        ("SNOTEL", "A", "2020-02-29", .6),
        ("SNOTEL", "A", "2020-12-31", .2),
    ], "network string, station string, date string, sm_mean double"
    ).withColumn("date", F.to_date("date"))
    env = {"sm": sm, "F": F}
    exec(ast.get_source_segment(source, node), env)
    rows = {r.doy: r for r in env["seasonal"]}
    assert rows[60].n == 4 and rows[60].stations == 2
    assert 365 in rows and len(rows) == 2
    print("PASS: calendar alignment, February 29 exclusion, distinct stations")

    source = Path("scripts/evaluate.py").read_text()
    block = source.split('    keys = ["horizon"', 1)[1]
    block = '    keys = ["horizon"' + block
    block = block.split('    preds = preds.join(shared, keys)', 1)[0]
    import textwrap
    block = textwrap.dedent(block)
    schema = ("horizon int, cell string, network string, station string, "
              "date string, model string, pred double, sm_mean double")
    records = [
        (1, "val", "N", "A", "2025-01-01", "persistence", .2, .3),
        (1, "val", "N", "A", "2025-01-01", "rf", .25, .3),
        (3, "val", "N", "A", "2025-01-01", "persistence", .2, .3),
    ]
    def check(records):
        env = {"preds": spark.createDataFrame(records, schema),
               "F": F, "TARGET": "sm_mean"}
        exec(block, env)
        return env["shared"]
    assert check(records).count() == 2
    print("PASS: horizon 3 retained when RF exists only at horizon 1")
    for label, bad in [
        ("duplicate", records + [records[0]]),
        ("nonfinite", records + [
            (3, "val", "N", "B", "2025-01-01", "persistence", float("nan"), .3)]),
        ("target mismatch", [records[0],
            (1, "val", "N", "A", "2025-01-01", "rf", .25, .4)]),
    ]:
        try:
            check(bad)
        except ValueError:
            print("PASS: rejected", label)
        else:
            raise AssertionError("Failed to reject " + label)
    print("ALL REVIEW CHECKS PASSED")
finally:
    spark.stop()
