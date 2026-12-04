"""Issue #7, figure 1: map of every station.

Colour = network (same colours as the audit figures). Shape = split.
Reads figures/eda/stations.csv (from eda_station_table.py).
Writes figures/eda/station_map.png and .svg. Needs only matplotlib, no Spark:
    python scripts/eda_map.py
"""
import csv

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D

INK, MUTED, GRID = "#191919", "#666666", "#e4e4e4"
NETWORK_COLORS = {"SNOTEL": "#257de0", "USCRN": "#f47230"}   # same as audit/audit_figures.py
SPLIT_MARKERS = {"train": "o", "val": "s", "test": "^", "unassigned": "x"}
SPLIT_NAMES = {"train": "Train", "val": "Validation", "test": "Test (unseen)", "unassigned": "Not in a split"}

# State outlines as (longitude, latitude) corner points. Straight borders are exact;
# Arizona's western edge follows the Colorado River roughly.
STATES = {
    "CO": [(-109.05, 37), (-102.04, 37), (-102.04, 41), (-109.05, 41)],
    "UT": [(-114.05, 37), (-109.05, 37), (-109.05, 41), (-111.05, 41), (-111.05, 42), (-114.05, 42)],
    "NM": [(-109.05, 37), (-103.0, 37), (-103.06, 32.0), (-106.62, 32.0), (-106.53, 31.78),
           (-108.21, 31.78), (-108.21, 31.33), (-109.05, 31.33)],
    "AZ": [(-114.05, 37), (-109.05, 37), (-109.05, 31.33), (-111.07, 31.33), (-114.81, 32.49),
           (-114.72, 32.72), (-114.47, 32.84), (-114.63, 33.03), (-114.53, 33.41), (-114.43, 34.08),
           (-114.13, 34.31), (-114.63, 34.87), (-114.57, 35.14), (-114.68, 35.5), (-114.75, 36.09),
           (-114.05, 36.19)],
}
LABEL_AT = {"CO": (-105.55, 39.0), "UT": (-111.6, 39.3), "NM": (-106.1, 34.4), "AZ": (-111.7, 34.3)}

# 1. Read the station table.
with open("figures/eda/stations.csv", newline="") as f:
    stations = list(csv.DictReader(f))

# 2. Draw the four state outlines, light grey, with the state name in the middle.
fig, ax = plt.subplots(figsize=(7, 7.4))
for name, points in STATES.items():
    xs, ys = zip(*(points + points[:1]))          # repeat first point to close the shape
    ax.fill(xs, ys, color="#f6f6f6", zorder=0)
    ax.plot(xs, ys, color="#bdbdbd", linewidth=1, zorder=1)
    ax.text(*LABEL_AT[name], name, color="#b0b0b0", fontsize=22, fontweight="bold",
            ha="center", va="center", zorder=1)

# 3. One dot per station: colour by network, shape by split.
#    USCRN is drawn last and bigger, so its 14 stations are not hidden under SNOTEL.
for network in ("SNOTEL", "USCRN"):
    for split, marker in SPLIT_MARKERS.items():
        group = [s for s in stations if s["network"] == network and s["split"] == split]
        if not group:
            continue
        ax.scatter([float(s["lon"]) for s in group], [float(s["lat"]) for s in group],
                   marker=marker, s=60 if network == "USCRN" else 34,
                   color=NETWORK_COLORS.get(network, INK),
                   edgecolor="white", linewidth=0.6, zorder=3 if network == "USCRN" else 2)

# 4. Two small legends: one for colour, one for shape, each with counts.
def count(key, value):
    return sum(1 for s in stations if s[key] == value)

colour_handles = [Line2D([], [], marker="o", linestyle="", color=c, markersize=8,
                         label=f"{n} ({count('network', n)})") for n, c in NETWORK_COLORS.items()]
shape_handles = [Line2D([], [], marker=m, linestyle="", color=MUTED, markersize=8,
                        label=f"{SPLIT_NAMES[k]} ({count('split', k)})")
                 for k, m in SPLIT_MARKERS.items() if count("split", k)]
first = ax.legend(handles=colour_handles, title="Network", loc="lower left",
                  bbox_to_anchor=(0.0, -0.2), frameon=False, fontsize=9, title_fontsize=9)
ax.add_artist(first)
ax.legend(handles=shape_handles, title="Station split", loc="lower right",
          bbox_to_anchor=(1.0, -0.2), frameon=False, fontsize=9, title_fontsize=9, ncol=2)

# 5. Axes, title, tidy style.
ax.set_xlim(-115.2, -101.6)
ax.set_ylim(31.0, 42.4)
ax.set_aspect(1 / 0.79)                 # ~1/cos(37.7°), so the map isn't stretched sideways
ax.set_xlabel("Longitude (°)", color=MUTED, fontsize=9)
ax.set_ylabel("Latitude (°)", color=MUTED, fontsize=9)
for side in ax.spines.values():
    side.set_visible(False)
ax.tick_params(colors=MUTED, length=0, labelsize=8)
ax.set_title(f"Soil moisture stations in the study region (n = {len(stations)})",
             color=INK, fontsize=12, loc="left")

fig.savefig("figures/eda/station_map.png", dpi=300, bbox_inches="tight")
fig.savefig("figures/eda/station_map.svg", bbox_inches="tight")
print("saved figures/eda/station_map.png and .svg")
