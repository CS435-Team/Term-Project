# Task 13: Spark scalability and runtime measurements

All 18 pipeline runs completed: 1, 5 and 10 years × 1, 2 and 4 single-core executors × ingestion and daily aggregation. The saved daily funnels match exactly across executor counts within each date window. This checks aggregate counts, not row-by-row equality of Parquet data.

## Experiment and timing definitions

The matrix follows the agreed research question in [design.md](design.md#research-questions). Issue #13 gives 25%/50%/100% and 2/4/8 executors as suggested settings; these are not the settings measured here. Temporal windows are nested, ending 2026-11-30, and start on 2025-12-01, 2021-12-01, and 2016-12-01. Networks: SNOTEL and USCRN; region: Four Corners.

- Spark 4.1.1 standalone cluster; client driver on Helena; 4 GiB driver, 2 GiB per executor, one core per executor. Dynamic allocation disabled; total cores capped at 1/2/4. Sixteen input and shuffle partitions.
- Shared `file://` paths refer to the filesystem visible to workers, not private driver-local files. Ingestion requires explicit `--shared-file-system` acknowledgement.
- Ingestion timing includes parsing, validation and output writes/readback up to summary creation. Daily timing includes funnel computations and hourly/long/wide output writes up to summary creation. Summary writes, later diagnostic output and Spark shutdown are excluded. Combined time is the sum of these two recorded timers, not elapsed time between separately submitted commands.
- One run per configuration on a shared cluster; no confidence intervals, controlled cache state, repeated trials or claim of isolated hardware scaling. Changing executor count changes aggregate executor memory as well as cores. No standalone non-Spark baseline was measured.

## Input size

Decimal GB = bytes / 1,000,000,000. Sizes include STM headers, measurement records and static metadata. The retained 10-year files were measured directly. The deleted 1/5-year input sizes were reconstructed by applying their original date filters to the retained files, retaining every header and unchanged static metadata; reconstructed record counts agree with the saved ingestion summaries. See [input_sizes.json](../results/scaling/input_sizes.json).

| Years | Input bytes | GB | Parsed hourly records |
| ---: | ---: | ---: | ---: |
| 1 | 483,418,793 | 0.4834 | 17,554,865 |
| 5 | 2,386,934,477 | 2.3869 | 87,619,870 |
| 10 | 4,704,710,229 | 4.7047 | 173,126,571 |

## Pipeline runtime

| Years | Executors | Ingest (s) | Daily (s) | Combined (s) | Combined speedup |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 778.447 | 224.297 | 1002.744 | 1.00× |
| 1 | 2 | 380.590 | 133.291 | 513.881 | 1.95× |
| 1 | 4 | 199.052 | 129.922 | 328.974 | 3.05× |
| 5 | 1 | 3638.116 | 1070.324 | 4708.440 | 1.00× |
| 5 | 2 | 1800.087 | 593.931 | 2394.018 | 1.97× |
| 5 | 4 | 918.246 | 560.713 | 1478.959 | 3.18× |
| 10 | 1 | 7273.856 | 2465.230 | 9739.086 | 1.00× |
| 10 | 2 | 3560.241 | 1337.104 | 4897.345 | 1.99× |
| 10 | 4 | 1812.226 | 1016.699 | 2828.925 | 3.44× |

Speedup = same-window one-executor combined time / measured combined time.

![Pipeline runtimes](task13-pipeline-runtime.png)

## Records per cleaning stage

Each cell is a count. Frozen and unknown-temperature rows are **exclusions**, not successive retained totals. `daily_all` and `daily` count station-variable-days; other stages count hourly rows. Full per-variable breakdowns are preserved in the source JSON summaries.

| Stage | 1 year | 5 years | 10 years |
| --- | ---: | ---: | ---: |
| scoped | 8,744,356 | 44,615,105 | 89,081,959 |
| good | 8,176,216 | 39,331,283 | 75,744,121 |
| physical | 8,176,216 | 39,331,283 | 75,744,121 |
| frozen | 138,281 | 1,221,629 | 2,856,736 |
| unknown | 1,184 | 47,403 | 77,379 |
| unfrozen | 8,036,751 | 38,062,251 | 72,810,006 |
| hours | 8,036,751 | 38,062,251 | 72,810,006 |
| daily_all | 381,619 | 1,822,487 | 3,530,261 |
| daily | 314,783 | 1,486,626 | 2,821,367 |

## Random Forest training time

Existing H1 strict-delta grid: 163,100 training rows, 33,233 validation rows, seed 435, Spark 4.1.1 `local[2]`, 4 GiB driver. These are forest `.fit()` timings, excluding separately fitted preprocessing and validation scoring. They are not distributed executor-scaling measurements. Source: [rf_grid.csv](../results/rf/h1-strict-delta/rf_grid.csv), [params.json](../results/rf/h1-strict-delta/params.json), and [task 10 results](task10-results.md).

| Trees | Depth 5 (s) | Depth 10 (s) | Depth 15 (s) |
| ---: | ---: | ---: | ---: |
| 50 | 4.762 | 14.887 | 55.030 |
| 100 | 9.240 | 32.762 | 117.121 |
| 200 | 18.163 | 69.716 | 230.497 |

![RF training times](task13-rf-training.png)

## Interpretation

For the 10-year input, ingestion falls from 7,273.856 s with one executor to 1,812.226 s with four (4.01×). Daily cleaning falls from 2,465.230 s to 1,016.699 s (2.42×); the combined stages achieve 3.44× speedup. Ingestion is close to linear in executor count in this experiment, whereas daily aggregation gains less, consistent with additional shuffle, coordination and I/O costs; these timings alone do not isolate the bottleneck.

At fixed RF depth, more trees increase fit time. Increasing depth substantially increases cost: 200 trees take 18.163 s at depth 5 and 230.497 s at depth 15. Compare tree counts within a fixed depth rather than mixing configurations.

## Reproduce this report

```bash
python3 scripts/measure_scaling_inputs.py ~/cs435-scaling/inputs/10year > results/scaling/input_sizes.json
python3 scripts/report_scaling.py
```

The report script requires matplotlib, validates all nine pairs of summaries and the RF grid, and regenerates the table and two figures without launching Spark. Raw benchmark summaries are under `results/scaling/{1,5,10}year/`. Completion evidence is saved in `results/scaling/completion_evidence.json`. The earlier 1/5-year data directories were removed to conserve space; their summaries and Spark completion records remain. The three 10-year runs still have all expected `_SUCCESS` markers.

See [run_scaling_case.sh](../scripts/run_scaling_case.sh) for the measured Spark settings. It requires prefiltered input files, an existing shared Spark cluster and new output paths. It refuses to overwrite outputs. Input preparation and cluster startup are outside the measured stage timers.
