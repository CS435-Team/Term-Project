"""Issue #7, figures 3 and 4, from Connor's cleaned daily table (daily_wide/).

  seasonal_moisture.png  median 5 cm soil moisture for each day of the year, per network,
                         with a band from the 25th to the 75th percentile
  lag_correlation.png    how closely today's moisture matches the value 1..7 days earlier

Only TRAINING stations before 2025-12-25 are used, so the test data stays unseen.
Run from the repo folder on albany:
    python scripts/eda_daily.py PATH/TO/daily_wide
Writes the PNGs (and the small CSVs behind them) into figures/eda/.
"""
import csv
import os
import sys

from pyspark.sql import SparkSession, functions as F

sys.path.insert(0, "scripts")
from splits import add_split_labels          # Amber's split rules from #8

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

INK, MUTED, GRID = "#191919", "#666666", "#e4e4e4"
NETWORK_COLORS = {"SNOTEL": "#257de0", "USCRN": "#f47230", "All": "#191919"}
MONTH_STARTS = [1, 32, 60, 91, 121, 152, 182, 213, 244, 274, 305, 335]
MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]
LAGS = range(1, 8)
OUT = "figures/eda"

daily_path = sys.argv[1]
spark = SparkSession.builder.appName("eda-daily").getOrCreate()

# 1. Keep only what we need: station, day, 5 cm moisture. Training stations, pre-gap days.
sm = (spark.read.parquet(daily_path)
      .select("network", "station", F.to_date("date").alias("date"), "sm_mean")
      .filter(F.col("sm_mean").isNotNull()))
sm = add_split_labels(sm, "date")
sm = (sm.filter((F.col("station_group") == "train") & (F.col("time_group") == "train"))
        .select("network", "station", "date", "sm_mean")
        .cache())

# 2. Seasonal table: for each network and day of year, the 25th / 50th / 75th percentile.
# Align month/day to a non-leap reference year; exclude February 29.
seasonal = (sm.filter(F.date_format("date", "MM-dd") != "02-29")
              .withColumn("doy", F.dayofyear(F.to_date(
                  F.concat(F.lit("2001-"), F.date_format("date", "MM-dd"))
              )))
              .groupBy("network", "doy")
              .agg(F.count("*").alias("n"),
                   F.countDistinct("station").alias("stations"),
                   F.percentile_approx("sm_mean", [0.25, 0.5, 0.75], 10000).alias("q"))
              .orderBy("network", "doy")
              .collect())

# 3. Lag table: pair each day with the same station k days earlier (exact calendar days,
#    so a gap in the record is skipped, not bridged), then measure the correlation.
lag_rows = []
for k in LAGS:
    earlier = sm.select("network", "station",
                        F.date_add("date", k).alias("date"), F.col("sm_mean").alias("earlier"))
    pairs = sm.join(earlier, ["network", "station", "date"])
    for r in pairs.groupBy("network").agg(F.count("*").alias("n"),
                                          F.corr("sm_mean", "earlier").alias("r")).collect():
        lag_rows.append((r.network, k, r.n, r.r))
    overall = pairs.agg(F.count("*").alias("n"), F.corr("sm_mean", "earlier").alias("r")).first()
    lag_rows.append(("All", k, overall.n, overall.r))
counts = sm.groupBy("network").agg(F.countDistinct("station").alias("stations"),
                                   F.count("*").alias("days")).collect()
spark.stop()

# 4. Save the small tables, so the numbers can go straight into the report.
os.makedirs(OUT, exist_ok=True)
with open(f"{OUT}/seasonal_moisture.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["network", "doy", "n", "stations", "p25", "median", "p75"])
    for r in seasonal:
        w.writerow([r.network, r.doy, r.n, r.stations, *[round(v, 4) for v in r.q]])
with open(f"{OUT}/lag_correlation.csv", "w", newline="") as f:
    w = csv.writer(f)
    w.writerow(["network", "lag_days", "pairs", "r"])
    for row in lag_rows:
        w.writerow([row[0], row[1], row[2], round(row[3], 4)])
stations = {r.network: r.stations for r in counts}
print("training stations / station-days used:", {r.network: (r.stations, r.days) for r in counts})


def tidy(ax):
    for side in ("top", "right"):
        ax.spines[side].set_visible(False)
    for side in ("left", "bottom"):
        ax.spines[side].set_color(GRID)
    ax.tick_params(colors=MUTED, length=0, labelsize=9)
    ax.set_axisbelow(True)


def smooth(values, days=7):
    """Centered 7-day running mean that wraps around the year (Dec 31 sits next to Jan 1)."""
    half, n = days // 2, len(values)
    return [sum(values[(i + j) % n] for j in range(-half, half + 1)) / days for i in range(n)]


# 5. Figure 3: seasonal curves. Days with fewer than 3 stations reporting are left blank,
#    because winter freezing removes most SNOTEL readings.
fig, ax = plt.subplots(figsize=(8, 4.2))
for network in ("SNOTEL", "USCRN"):
    rows = {r.doy: r for r in seasonal if r.network == network}
    if not rows:
        continue
    doys = list(range(1, 366))
    def series(i):
        filled = [rows[d].q[i] if d in rows else float("nan") for d in doys]
        known = [v for v in filled if v == v]
        mean = sum(known) / len(known)
        sm7 = smooth([v if v == v else mean for v in filled])
        return [s if (d in rows and rows[d].stations >= 3) else float("nan") for s, d in zip(sm7, doys)]
    p25, med, p75 = series(0), series(1), series(2)
    color = NETWORK_COLORS[network]
    ax.fill_between(doys, p25, p75, color=color, alpha=0.18, linewidth=0)
    ax.plot(doys, med, color=color, linewidth=2,
            label=f"{network} ({stations.get(network, 0)} station{'s' if stations.get(network, 0) != 1 else ''})")
ax.set_xticks(MONTH_STARTS)
ax.set_xticklabels(MONTHS)
ax.set_xlim(1, 365)
ax.set_ylabel("Soil moisture at 5 cm (m³/m³)", color=MUTED, fontsize=9)
ax.grid(axis="y", color=GRID, linewidth=0.8)
ax.legend(frameon=False, fontsize=9, loc="upper right")
ax.set_title("Typical 5 cm soil moisture through the year", color=INK, fontsize=12, loc="left")
ax.text(0, -0.16, "Line: median; band: 25th to 75th percentile; 7-day smoothing. "
        "Training stations, Dec 2016 to Dec 2025. Frozen days removed.",
        transform=ax.transAxes, color=MUTED, fontsize=8)
tidy(ax)
fig.savefig(f"{OUT}/seasonal_moisture.png", dpi=300, bbox_inches="tight")
fig.savefig(f"{OUT}/seasonal_moisture.svg", bbox_inches="tight")

# 6. Figure 4: correlation with the value k days earlier, one line per network.
fig, ax = plt.subplots(figsize=(6.4, 4.2))
for network in ("SNOTEL", "USCRN", "All"):
    pts = sorted((k, r) for net, k, n, r in lag_rows if net == network)
    if not pts:
        continue
    ks, rs = zip(*pts)
    ax.plot(ks, rs, marker="o", color=NETWORK_COLORS[network], linewidth=2,
            linestyle="--" if network == "All" else "-", label=network)
ax.set_xticks(list(LAGS))
ax.set_xlabel("Days between the two readings", color=MUTED, fontsize=9)
ax.set_ylabel("Correlation (r)", color=MUTED, fontsize=9)
ax.grid(axis="y", color=GRID, linewidth=0.8)
ax.legend(frameon=False, fontsize=9)
ax.set_title("Soil moisture changes slowly from day to day", color=INK, fontsize=12, loc="left")
ax.text(0, -0.2, "Correlation between a day's 5 cm moisture and the same station k days earlier. "
        "Training stations, Dec 2016 to Dec 2025.", transform=ax.transAxes, color=MUTED, fontsize=8)
tidy(ax)
fig.savefig(f"{OUT}/lag_correlation.png", dpi=300, bbox_inches="tight")
fig.savefig(f"{OUT}/lag_correlation.svg", bbox_inches="tight")
print("saved", f"{OUT}/seasonal_moisture.png", "and", f"{OUT}/lag_correlation.png")
