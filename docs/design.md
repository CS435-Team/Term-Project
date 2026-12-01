# Experimental design

**Status:** draft for team review (issue #1). Decisions here are locked once all three of us sign off; anything that changes later gets a dated note at the bottom.
**Owner:** Amber · **Reviewers:** Connor, Lena
**Deadline for the work this feeds:** report + software due Fri 12/4, 11:59 PM.

Numbers marked *measured* come from Lena's North America audit (`report/data/audit_north_america/` in the temp repo). Numbers marked *estimate* still need a Spark count.

---

## 1. The question

**Can a Random Forest trained on a decade of hourly sensor data predict tomorrow's soil moisture at 5 cm better than simply assuming tomorrow will look like today, and does it still work at stations it has never seen?**

Who would use this: farmers and ranchers timing irrigation, wildfire and flood forecasters, and water managers in the dry Southwest, where soil moisture drives runoff and fire risk. A model that works at unseen stations could fill gaps between sparse sensors.

Why it is a Big Data problem: the full ISMN archive is 49.5 GB / about 1.46 billion hourly rows across 1,447 North American stations (*measured*). Even our Southwest scope is hundreds of millions of rows that must be parsed from ~thousands of small text files, cleaned, joined across variables, aggregated and lagged, which is what Spark on HDFS is for.

## 2. Scope (locked decisions)

| Decision | Choice | Why |
|---|---|---|
| Region | Colorado, Utah, New Mexico, Arizona | Matches the approved proposal. One broad semi-arid/mountain climate, so desert-vs-rainforest differences don't dominate. |
| Station rule | Station's lat/lon falls inside one of the four state boxes (UT excludes the WY corner above 41°N east of 111.05°W; AZ excludes NV west of 114.05°W above 36°N). Must have a 5 cm soil moisture sensor and data running into 2026. | ISMN has no state field, so position is the only handle (same method as Lena's `prep/regions.py`). |
| Networks | SNOTEL + USCRN | Matches the proposal. Same probe type (Stevens Hydraprobe) and both still running. |
| Stations | **231** (SNOTEL 217, USCRN 14) *measured*. By state: UT 140, CO 56, NM 20, AZ 15 (*measured, approximate boxes*). Together they hold 328 million hourly rows across all variables and years (*measured*); the 10-year window keeps most of that (*estimate: ~200 million*). | |
| Dates | **1 Dec 2016 – 3 Nov 2026 (10 years)** | Widens the proposal's 2022–2026 window. Gives 10 snowmelt seasons instead of 4 and ~2.5× the data. 214 of the 231 stations were already reporting by Dec 2016 (*measured*), so the extra years are not thin. Say in the report that we widened it and why. |
| Depth | 5 cm layer. SNOTEL sensors sit at 2 in (0.0508 m), USCRN at 0.05 m; treat both as one "0.05 m" layer. | Shallowest depth both networks share; responds fastest to weather. State the 0.8 mm difference in the report. |
| Target | Daily **mean** volumetric soil moisture (m³/m³) on day *t+1* | Daily mean smooths hourly sensor noise; next-day is a useful, testable horizon. |

What this scope is *not*: SCAN, SOILSCAPE, COSMOS, PBO_H2O and the other networks in the region are left out of the core model (different sensors, or no data in our window). See section 9 for how the wider North America data is still used.

## 3. Cleaning rules

Applied in Spark, in this order. Every step logs rows in and rows out (that table goes in the report).

1. **Quality flags:** keep hourly readings flagged `G` (good) only. Anything with a `D` or `C` flag is dropped. About 65% of 5 cm hours at our stations are `G` (*measured median*); most of the rest are ISMN's frozen-soil and spike checks, which we would drop anyway.
2. **Frozen soil:** drop hours where the 5 cm soil temperature is ≤ 0 °C. Probes read wrong when the water is ice. (Mostly already covered by rule 1, but we apply it explicitly so the rule doesn't depend on ISMN's flags.)
3. **Physical range:** drop soil moisture < 0 or > 0.60 m³/m³.
4. **Daily coverage:** a station-day counts only if at least 20 of 24 hours (≥ 80%) survive rules 1–3. Otherwise that day is missing.
5. **Duplicate sensors:** some SNOTEL stations have two 5 cm sensors. Keep the one with the most valid days over the window. (Default; Lena's audit #3 may refine it.)
6. **No filling:** missing days are not interpolated. A training row needs its target and all its lag features present; otherwise it is dropped. We report how many rows that removes.

Winter is mostly removed by rules 1–2, so the model is effectively a **thawed-season** model (roughly April–November at high elevation, longer at low). The report should say so plainly.

## 4. Features

All features use information up to and including day *t*. Nothing from day *t+1* is used, so there is no leakage from the future.

| Group | Features | Available at |
|---|---|---|
| Soil moisture history | mean SM on days *t*, *t-1*, *t-2*, *t-6* (lags 1, 2, 3, 7 relative to the target); 3- and 7-day rolling mean; change from *t-1* to *t*; daily min and max on day *t* | all |
| Soil temperature | 5 cm daily mean on day *t* | all |
| Air temperature | daily mean, min, max on day *t* | all |
| Season | day of year as sin and cos | all |
| Station attributes | elevation, Köppen climate class, land cover, clay/sand/silt fraction, network (from ISMN static files) | all |
| Snow | snow water equivalent and snow depth on day *t*, change in SWE from *t-1* | SNOTEL only |
| Precipitation | daily total on day *t* | USCRN only (14 stations) |

Not used: station ID, latitude/longitude (would let the model memorise stations, which defeats the unseen-station test).

**Core model** uses only the "all" rows. Snow and precipitation are tested as add-ons in experiment E4 because they exist at only one network each, and Spark MLlib's Random Forest can't take missing values.

## 5. Models

| Model | What it is | Why |
|---|---|---|
| **Persistence** | tomorrow = today | The bar to beat. Soil moisture changes slowly, so this is surprisingly strong. |
| **Climatology** | the station's average for that day of year, from training years | Tests whether the model learned more than the seasonal cycle. |
| **Linear regression** | Spark MLlib `LinearRegression` on the core features | The proposal's baseline; shows whether nonlinearity matters. |
| **Random Forest** | Spark MLlib `RandomForestRegressor` on the core features | Main model. Handles nonlinear interactions (e.g. a warm day after snowmelt). |

Tuning uses the validation set only: number of trees {50, 100, 200} × max depth {5, 10, 15} (9 runs). The test set is not touched until every choice is final.

## 6. Splits (issue #8)

A random row split would leak, because neighbouring days at one station are nearly identical. We split by **station** and by **time**.

- **Stations:** 70% train / 15% validation / 15% test, assigned once with a fixed seed and stratified by network and climate class. List saved to `splits/stations.json`.
- **Time:** train Dec 2016 – Oct 2024 · validation Nov 2024 – Oct 2025 · test Nov 2025 – Nov 2026. A **7-day gap** at each boundary so lag features never reach across. The test year contains one full snowmelt season (spring 2026).

The model is trained on train stations in train years. Results are reported in three test cells:

| Test cell | Stations | Years | What it measures |
|---|---|---|---|
| **T1 Future** | train stations | test year | forecasting forward in time at known sites |
| **T2 Unseen** | test stations | train years | generalising to new places |
| **T3 Both** | test stations | test year | hardest, most honest case: new place *and* new time |

Report rows and stations per split.

## 7. Hypotheses

Each one has a number that decides it, set before we see test results.

- **H1 — The Random Forest beats persistence.** On T3, RF MAE is lower than persistence MAE, and the 95% confidence interval of the difference (station-block bootstrap, 1,000 resamples) excludes zero.
- **H2 — It generalises to unseen stations.** RF's skill over persistence (skill = 1 − MAE_RF / MAE_persistence) on unseen stations (T2) is no more than 0.05 lower than on known stations over the same years. If it drops more, the model is mostly memorising sites.
- **H3 — Errors peak during snowmelt.** RF MAE in the snowmelt months (April–June) is higher than in July–October, at both the network and station level, with a bootstrap CI that excludes zero. This is where today stops predicting tomorrow, so it is the interesting failure case.

## 8. Experiments and evaluation

| ID | Experiment | Output for the report |
|---|---|---|
| E1 | All four models on T1, T2, T3 | Main results table: MAE, RMSE, R², skill vs persistence, with bootstrap 95% CIs |
| E2 | Error broken down by month, elevation band, climate class, network | Line plot of MAE by month (tests H3); table by group |
| E3 | Tuning grid (trees × depth) on validation | Small heatmap; shows sensitivity to settings |
| E4 | Feature-group ablation: drop SM history / temperature / static attributes in turn; add snow (SNOTEL stations only) and precipitation (USCRN only) | Bar chart of MAE change per group; feature importances |
| E5 | Predicted vs observed for 2–3 example stations through the test year | Time-series figure showing where the model succeeds and fails |
| E6 | Scale (see section 9) | Runtime table and speed-up plot |

Metrics: **MAE** (headline, in m³/m³), **RMSE** (punishes big misses), **R²**, and **skill vs persistence**. All bootstrap CIs resample whole stations, not rows, because rows within a station are correlated.

## 9. Big Data and scaling (the "level of challenge" item)

The rubric's biggest item (3 of 8 points) is level of challenge. Beyond the core model:

- **The full pipeline runs in Spark on the course HDFS cluster:** parsing raw `.stm` text into Parquet, cleaning, hourly → daily aggregation, joining four variables per station, lag windows, MLlib training. No step pulls data to one machine.
- **Scaling experiment (E6, issue #13):** run the parse + clean + aggregate stages on three input sizes: Southwest (231 stations), lower 48 SNOTEL + USCRN (596 stations), full North America (1,447 stations, all 13 kept networks; 1.46 billion rows, 49.5 GB raw, *measured*). Repeat with 2, 4 and 8 executors. Report wall-clock time, rows/second, and speed-up. This shows the pipeline scales, not just that it runs.
- **Statistical rigor beyond the minimum:** pre-set decision thresholds, three-way spatial/temporal test, station-block bootstrap CIs, ablation.

## 10. How this maps to the rubric

| Rubric item (points) | Where we cover it |
|---|---|
| Problem statement (0.25) | §1: specific problem, users, why it's Big Data |
| Background / data exploration (0.25) | Lena's audit (§2–3 numbers) + EDA figures (#7): station map, coverage heatmap, seasonal curves, lag correlations |
| Methodology (2) | §3–6: cleaning rules, features, models with reasons, leakage-safe splits |
| Data and development (0.5) | Data section: ISMN source + citation, size, format, attributes; Spark/HDFS pipeline diagram; cluster config |
| Evaluation and testing (1) | §7–8: baselines, three test cells, MAE/RMSE/R²/skill with CIs, breakdowns, figures |
| Analysis and discussion (1) | Discussion answers H1–H3 directly, explains failures (snowmelt, frozen-season gap), challenges |
| Level of challenge (3) | §9: full Spark pipeline on 1.46 B rows, scaling experiment, ablations, bootstrap rigor |

Report: 3,000–4,000 words including references; submit one tar file with the PDF and the code (no data).

## 11. Who does what (from the issues)

| Work | Owner | Issue |
|---|---|---|
| This design | Amber (all sign off) | #1 |
| Southwest + 10-year data on HDFS | Amber (Lena has the archive) | #2 |
| Data audit | Lena | #3 |
| Spark parse, clean, aggregate | Connor | #4, #5 |
| Features | Lena | #6 |
| EDA figures | Amber | #7 |
| Splits | Amber | #8 |
| Baselines | Lena | #9 |
| Random Forest | Connor | #10 |
| Final test evaluation | Amber | #11 |
| Results figures | Lena | #12 |
| Scaling | Connor | #13 |

## 12. Known limitations (to state in the report)

- Winter is mostly excluded (frozen soil), so results describe the thawed season.
- Precipitation exists at only 14 of 231 stations, so rain events are seen mainly through soil moisture jumps, not rainfall.
- The station boxes approximate state borders; a handful of border stations could be misassigned (no effect on the science, only on per-state counts).
- Most stations are SNOTEL mountain sites (median elevation 2,740 m at our stations, *measured*), so low desert is under-represented.

## Change log

- 2026-12-01: first draft (Amber + Claude).
