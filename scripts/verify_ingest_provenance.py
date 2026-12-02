from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import unquote, urlparse

from pyspark.sql import SparkSession, functions as F

spark = (
    SparkSession.builder.appName("Verify ingestion provenance")
    .config("spark.sql.session.timeZone", "UTC")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

try:
    root = (
        Path.home() / "cs435-project-ingest/20261202T182604024040Z"
    ).as_uri()
    data = spark.read.parquet(root + "/measurements")

    cases = [
        ("SNOTEL", "soil_moisture", None),
        ("SNOTEL", "snow_depth", "Cascade#2"),
        ("USCRN", "soil_moisture", None),
        ("USCRN", "precipitation", None),
    ]

    checked = 0
    for network, variable, station in cases:
        subset = data.filter(
            (F.col("network") == network)
            & (F.col("variable") == variable)
        )
        if station:
            subset = subset.filter(F.col("station") == station)
        samples = subset.withColumn("epoch_utc", F.col("ts_utc").cast("long")).limit(3).collect()
        if not samples:
            raise AssertionError(f"No samples: {network}/{variable}/{station}")

        for row in samples:
            path = Path(unquote(
                urlparse(row.source_file, allow_fragments=False).path
            ))
            with path.open() as f:
                header = next(f).split()
                fields = None
                for line_number, line in enumerate(f, 2):
                    if line_number == row.source_line:
                        fields = line.split()
                        break

            assert fields is not None, (path, row.source_line)
            assert row.network == header[1]
            assert row.station == path.parent.name
            assert row.station_header == header[2]
            assert row.lat == float(header[3])
            assert row.lon == float(header[4])
            assert row.elev == float(header[5])
            assert row.depth_from == float(header[6])
            assert row.depth_to == float(header[7])
            assert row.epoch_utc == int(datetime.strptime(
                " ".join(fields[:2]), "%Y/%m/%d %H:%M"
            ).replace(tzinfo=timezone.utc).timestamp()), (row.epoch_utc, fields[:2])
            assert row.value_raw == fields[2]
            expected_value = float(fields[2])
            if row.value is not None:
                assert row.value == expected_value
            assert row.ismn_flag == fields[3]
            assert row.provider_flag == (
                fields[4] if len(fields) == 5 else None
            )
            checked += 1

        print(f"PASS: {network}/{variable}/{station or 'sample station'}")

    print(f"PASS: {checked} raw-to-Parquet record comparisons")
finally:
    spark.stop()
