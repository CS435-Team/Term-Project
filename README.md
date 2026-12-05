# Welcome to the Term Project

# Soil Feature Analysis & Prediction using the International Soil Moisture Network (ISMN)

**CS-435 Big Data · Colorado State University**

Authors: Amber Ferrell, Connor Boyce, Lena Gray

## Reproduce the software

Start with [setup, data download, stage commands and expected outputs](doc/software-deliverable.md).
The existing launchers and model options are described in [pipeline/README.md](pipeline/README.md).
Core dependencies are pinned in [requirements.txt](requirements.txt); copy
[config/project.env.example](config/project.env.example) for a reusable run configuration.

For a small Colorado ingestion smoke run (no full model retraining):

```bash
bash scripts/demo_colorado.sh
```

The original proposal follows below; final results are indexed in [results/README.md](results/README.md).

See also [Running the project](#running-the-project).

Full workflow demo with downloaded Colorado data:

    bash scripts/demo_full_colorado.sh /path/to/colorado-raw /path/to/NEW-output

Verified on Helena in 127 seconds. Demo scores are separate from final results.

## Table of Contents

- [Running the project](#running-the-project)
  - [Raw files (both ways)](#raw-files-both-ways)
  - [A. Classic, stage by stage](#a-classic-stage-by-stage)
  - [B. The pipeline](#b-the-pipeline)
  - [GRU on a GPU machine](#gru-on-a-gpu-machine)
  - [GRU on the Spark cluster](#gru-on-the-spark-cluster)
  - [Tables and figures](#tables-and-figures)
- [Running daily cleaning (task #5)](#running-daily-cleaning-task-5)
- [Introduction: Problem Formulation](#introduction-problem-formulation)
- [Proposed Approach](#proposed-approach)
  - [Data Preprocessing](#data-preprocessing)
  - [Modeling](#modeling-soil-moisture--soil-moisture-capacity)
  - [Evaluation](#evaluation)
  - [Framework](#framework)
  - [Model Selection](#model-selection)
  - [Exploratory Data Analysis](#exploratory-data-analysis)
  - [Data Integration](#data-integration)
- [Dataset](#dataset)
- [Project Timeline](#project-timeline-weekly-plan)
- [Bibliography](#bibliography)

## Running the project

Everything goes from the raw ISMN files to scored forecasts of soil moisture at 5 cm, 1, 3
and 7 days ahead. Regions are `colorado` and `four_corners` (CO, UT, NM, AZ); the window is
2016-12-01 to 2026-11-30. There are two ways to run it, and both are kept:

| | What it is | How |
| --- | --- | --- |
| **A. Classic, stage by stage** | the scripts as we wrote and ran them: one `spark-submit` per stage and horizon, or all of them with the run script `pipeline/run.sh` | [section A](#a-classic-stage-by-stage) |
| **B. The pipeline** | the same steps streamlined into one launcher, one Spark job per stage, with timings | [section B](#b-the-pipeline) |
| GRU | a recurrent network on 30 days of history, scored beside the other models | [GPU](#gru-on-a-gpu-machine) or [Spark](#gru-on-the-spark-cluster) |

Needs: a Spark cluster with HDFS (we used Spark 4.1); Python with pandas, pyarrow and
matplotlib for the tables and figures; PyTorch for the GRU. The raw data and the Parquet
tables stay out of Git. No script names a machine, a login or a home folder: locations are
arguments or variables.

### Raw files (both ways)

Download the ISMN archive from <https://ismn.earth/>, then select the stations of a region
with `extract_scope.py`. It keeps SNOTEL and USCRN stations inside the chosen states (Census
state polygons) and writes `NETWORK/STATION/*.stm` with a manifest.

```bash
python extract_scope.py --archive ISMN_ARCHIVE.zip --states CO UT NM AZ                 # preview
python extract_scope.py --archive ISMN_ARCHIVE.zip --states CO UT NM AZ --output RAW_DIR
hdfs dfs -mkdir -p /ismn/four_corners/raw
hdfs dfs -put RAW_DIR/SNOTEL RAW_DIR/USCRN /ismn/four_corners/raw/
```

Use `--states CO` and `/ismn/colorado/raw` for Colorado. `ismn_example/` has a small sample
of the file layout.

### A. Classic, stage by stage

Each stage is one of our scripts, submitted by hand from the repository root. `DATA` is the
region's folder on HDFS (for example `hdfs:///ismn/four_corners`), `RF` a folder every worker
can see, and `H` the horizon (repeat the per-horizon stages for 1, 3 and 7).

```bash
# 1. Raw .stm files -> hourly Parquet (measurements/, station_locations/, station_metadata/)
spark-submit parse_raw_spark.py --input-root DATA/raw --networks SNOTEL USCRN \
    --start-date 2016-12-01 --end-date 2026-11-30 --min-partitions 24 --output DATA

# 2. Hourly -> one row per station and day
spark-submit clean_daily_spark.py --input DATA/measurements --output DATA/clean \
    --sensor-policy concatenate

# 3. Daily -> features and target for horizon H
spark-submit jobs/build_features.py DATA/clean/daily_wide DATA DATA/features_hH \
    --horizon H --report-dir results/REGION/features_hH

# 4. Baselines: persistence, climatology, linear and Huber regression
spark-submit scripts/baselines.py DATA/features_hH results/REGION/hH --horizon H \
    --predictions-dir DATA/baselines_hH

# 5. Random forest: grid on training rows, validation predictions, refit and test predictions
spark-submit jobs/train_rf.py DATA/features_hH RF/hH-strict-delta --target-mode delta
spark-submit scripts/export_rf_validation.py RF/hH-strict-delta --horizon H
spark-submit scripts/finalize_rf.py RF/hH-strict-delta --horizon H

# 6. Score every model on the rows all of them predicted (all horizons in one call)
spark-submit scripts/evaluate.py results/REGION/eval \
    DATA/baselines_h1 file://RF/h1-strict-delta/validation_predictions \
    file://RF/h1-strict-delta/final_train_val/predictions   # ... and the same three for h3 and h7
python scripts/evaluate_figures.py results/REGION/eval figures/REGION/eval
```

- Each script documents its own arguments at the top of the file; results and checks for
  each stage are in `doc/task*-results.md`.

**Convenient run script.** `pipeline/run.sh` runs all of the above for you: the same
scripts, in the same order, with fixed settings.

```bash
pipeline/run.sh REGION plan      # prints every command it would run, runs nothing
pipeline/run.sh REGION all       # clean -> features -> baselines -> forest -> evaluate
pipeline/run.sh REGION rf        # or one stage at a time
```

- It skips stages whose output already exists, so a failed run can be started again.
- It logs every stage and records seconds per stage in `results/REGION/rerun/runs.csv`.
- It refits linear and Huber on training plus validation rows before the test predictions;
  `REFIT=0` turns that off.
- It starts from the hourly tables, so run step 1 (`parse_raw_spark.py`) first.

### B. The pipeline

`pipeline/mvp.sh` is the streamlined route: the same ingest, cleaning, features, baselines
and forest, with all horizons in one Spark job per stage. On the same data it reproduces the
classic baselines exactly; the check and the runtimes are in
[`doc/mvp-notes.md`](doc/mvp-notes.md). All options: [`pipeline/README.md`](pipeline/README.md).

```bash
pipeline/mvp.sh REGION plan
pipeline/mvp.sh REGION all       # ingest -> preprocess -> baseline -> random_forest
MAIN_MODEL=gru pipeline/mvp.sh REGION evaluate     # after the GRU predictions are in place
```

- Steps can be run one at a time (`pipeline/mvp.sh REGION preprocess`); a step whose output
  exists is skipped.
- Data goes to `$HDFS_ROOT/mvp/REGION/`; tables, logs and seconds per step (`steps.csv`) go
  to `results/REGION/mvp/`.
- `SAVE_MODEL=1` keeps the fitted forests and lists their splits. Off by default.

### GRU on a GPU machine

Training needs a GPU and no Spark. The cluster exports one small table, the GPU machine
trains and predicts, and the predictions go back to be scored with the other models.

```bash
# cluster
pipeline/mvp.sh REGION rnn_export
hdfs dfs -get /ismn/mvp/REGION/rnn_daily SOMEWHERE

# GPU machine, with pipeline/rnn/ copied to WORK/code/ and the export to WORK/data/REGION/rnn_daily/
bash WORK/code/setup_env.sh                                          # once
TRAIN_OPTS="--loss mae --no-static" bash WORK/code/run.sh REGION 1 3 7   # -> WORK/runs/REGION/h<H>/

# cluster, after copying each WORK/runs/REGION/h<H>/gru_predictions_h<H>/ back
hdfs dfs -put gru_predictions_h1 gru_predictions_h3 gru_predictions_h7 /ismn/mvp/REGION/
MAIN_MODEL=gru pipeline/mvp.sh REGION evaluate
```

`TRAIN_OPTS` above is the setting we chose (MAE loss, no station attributes); without it the
defaults are used. `sweep.sh REGION HORIZON` runs the settings sweep and `top.sh REGION`
trains the best settings in full.

### GRU on the Spark cluster

The same model trained on the executors with Spark's `TorchDistributor`: each process
computes the gradient on its share of every batch and the gradients are averaged.

```bash
pipeline/mvp.sh REGION rnn_export
PYSPARK_PYTHON=/path/every/node/sees/venv/bin/python RNN_PROCESSES=4 \
    TRAIN_OPTS="--loss mae --no-static" pipeline/mvp.sh REGION rnn_spark
EVAL_SETS="baseline rf gru gru_spark" MAIN_MODEL=gru pipeline/mvp.sh REGION evaluate
```

The Python named by `PYSPARK_PYTHON` needs `torch` (a CPU build is enough), `numpy`, `pandas`
and `pyarrow` on the driver and on every worker, and each process needs a free executor
slot. This path has not been run end to end yet.

### Tables and figures

On a laptop, with the result tables fetched from the cluster (no Spark, no GPU):

```bash
python pipeline/jobs/figures.py results figures/mvp          # timings, forest grid and importance, all-model figures
python pipeline/rnn/jobs/report.py RUNS DATA results/REGION/gru_tuned figures/gru/REGION_tuned --region "Region"
python pipeline/rnn/jobs/compare.py DATA results/REGION/gru_variants NAME=RUNS [NAME=RUNS ...] --chosen NAME
python pipeline/rnn/jobs/compare.py figure figures/gru colorado=results/colorado/gru_variants four_corners=results/four_corners/gru_variants
python pipeline/rnn/jobs/sensitivity.py SWEEPS results/colorado/gru_sweep figures/gru/colorado_sweep --top 5
```

Where every table and figure is: [`results/README.md`](results/README.md). What they show:
[`doc/gru-notes.md`](doc/gru-notes.md) (models) and [`doc/mvp-notes.md`](doc/mvp-notes.md)
(timings, the check of the streamlined pipeline against the initial one, grid search).

## Running daily cleaning (task #5)

Run from the repository root with Spark available. This Helena example uses
the verified Southwest ingestion output; replace the input path for other runs.

```bash
source ~/venvs/cs435-project/bin/activate
PYSPARK_PYTHON="$(command -v python)" spark-submit \
  --master 'local[2]' --driver-memory 2g clean_daily_spark.py \
  --input "$HOME/cs435-project-ingest/20261202T182604024040Z/measurements" \
  --sensor-policy concatenate
```

**Use `--sensor-policy concatenate` for the station-day feature pipeline.**
The default remains `separate` for reproducing earlier sensor-day runs.
Concatenation joins replacement sensor histories before daily coverage checks;
overlapping sensor hours cause an error rather than being averaged.

Each run creates a new timestamped directory under `~/cs435-project-daily/`
and prints its location in `SUMMARY`. Outputs include:
- `daily_wide/`: one row per network + station + date, for feature engineering.
- `daily_by_station/`: daily per-variable statistics and valid-hour counts.
- `clean_hourly/`: cleaned hourly values.
- `run_summary/`: settings, funnel counts and runtime.

Days use UTC and require at least 20 valid hours per variable. Missing variables
remain null; some wide rows contain weather without soil moisture.
Precipitation is a daily sum. No filling, lags or split assignments occur here.

Verify a saved run by replacing the example output path below with the path
printed by your run:

```bash
PYSPARK_PYTHON="$(command -v python)" spark-submit \
  --master 'local[2]' --driver-memory 2g scripts/verify_daily_station.py \
  "$HOME/cs435-project-daily/20261203T235510532993Z"
```

See [task #5 results](doc/task5-results.md) for confirmed cleaning rules,
Colorado and Southwest inputs, output paths, funnels and verification results.

## Introduction: Problem Formulation

In our project, we will attempt to utilize observations from the International Soil Moisture Network (ISMN) from various regions and date ranges to predict soil metrics like moisture content using lagged measurements of soil temperature, air temperature, precipitation, and prior-day moisture. Our primary focus will lie on using Random Forest models for regression analysis to predict soil moisture. The full archive holds millions of hourly readings across hundreds of stations, which requires distributed processing with Spark.

The ISMN dataset is large and varied. It covers data from sensor stations all over the world from as far back as the 1950s. Given the size and nature of the dataset, we will need to do significant feature and data selection and processing to ensure we build an effective model. We will attempt to scope our data appropriately by region, season, and/or (given time and ability) other features as well.

Farmers, agricultural practitioners, environmental management, and conservation groups all benefit from tools that can help predict soil moisture features. Not only is it important for agriculture, but managing important environmental factors dealing with water content and hydrology can be important for flooding, fires, wildlife management, and all sorts of other things. Ideally, practitioners could deploy this model in concert with similarly formatted sensor data to get an idea of existing water contents, enabling them to make more informed decisions about water usage or structural stability.

## Proposed Approach

As mentioned above, ISMN is a large dataset, with data ranging across various global sensor stations, and the dates for the data range as far back as 70 years. Selecting an appropriate subset of the data will be important for the feasibility of processing (performance perspective), as well as the efficacy of our models. We need to balance a quality, focused set of data for our goals, with a broad enough dataset to generalize well.

### Data Preprocessing

#### Dataset selection parameters

We will scope our subset of data on features like region, such as the American Southwest, to help keep environmental variations (like precipitation in a desert vs a rainforest) from dominating the model. We will draw from the SNOTEL (509 stations) and USCRN (131 stations) networks. Precipitation features are available only from USCRN, while SNOTEL adds snow depth and snow water equivalent. We will target 0.05 m depth, which is common to both networks. We will add month/day as features and evaluate errors by season. Frozen-soil periods with soil temp < 0°C will be excluded since sensors read unreliably. The ISMN metadata includes Köppen-Geiger climate class, land cover, and soil texture. We can use these as station-level features or to restrict stations to one or two climate classes.

#### Feature selection

The ISMN dataset contains a broad selection of features which may or may not be useful to our model. Any "cheating" features that may dominate output, and extraneous features that add outliers and noise, will need to be trimmed.

Sensor data often has gaps, spikes, and flatlines. ISMN provides quality flags. We will keep good flagged values (`G`) and drop physically impossible readings. If too few records are flagged `G`, we will evaluate including other flags. We may need to require a minimum daily coverage (e.g., more than 80% of hourly readings) before aggregating daily means.

Hourly readings will be aggregated to daily mean/min/max per station and depth, joined with daily temperature/precipitation. We will create lag features (1, 3, 7 days).

### Modeling: Soil Moisture & Soil Moisture Capacity

- **Baseline:** a basic linear regression model, used as a trivial baseline with which to compare other techniques.
- **Primary model:** Spark MLlib's `RandomForestRegressor`, which handles nonlinear interactions between weather, soil texture, and prior moisture. We will tune the number of trees and max depth.
- **Stretch goals:**
  - Experiment with basic time series models utilizing dates for specific stations / regions for subsequent dates.
  - Examine the utility of predicting other features in the dataset, e.g., can we classify a station's climate class or soil texture from its moisture behavior.

### Evaluation

We will split our data by station/region into train, validation, and test datasets, holding out entire stations so the model is tested on locations it has never seen. Because consecutive days and lag features are highly correlated, a random split would leak information between training and testing. Testing different combinations of scopes can also help us to determine the generalizability of our model.

We will use **MAE** to measure average prediction errors and **RMSE** to emphasize larger errors. Analyzing these across different seasons, regions, etc. can help us to get a more detailed picture of our predictions.

### Framework

We will focus on using **PySpark** to filter records, aggregate daily measurements, and create features across stations. Spark will parse raw `.stm` files, apply filtering, perform the hourly to daily aggregation and lag-feature joins, and train MLlib models. Our software deliverable will be a Python pipeline with instructions for running the analysis and defining our Random Forest algorithm and parameters.

### Model Selection

We will compare models against our baselines and previous runs, adjusting parameters using validation data before evaluating the final model on the test dataset we have selected.

### Exploratory Data Analysis

We will review station coverage, missing observations, and seasonal moisture patterns using summaries and plots.

### Data Integration

We will integrate SNOTEL and USCRN station records with ISMN station metadata (climate class, land cover, soil texture), joined on station and date.

## Dataset

| | |
|---|---|
| **Source** | [International Soil Moisture Network (ISMN)](https://ismn.earth/en/) |
| **Networks** | SNOTEL (509 stations), USCRN (131 stations) |
| **Sample size** | ~2.3 million measurement rows, 67.5 MB (Colorado sample) |
| **Full size** | Up to ~30 GB depending on format |
| **Format** | Plain-text `.stm` files |
| **Helper library** | [TUW-GEO/ismn](https://github.com/TUW-GEO/ismn) |

### Dataset size

The sample Colorado data we reviewed contained about 2.3 million measurement rows and 67.5 MB of files. We plan to scale to a larger region based on appropriate features and similarity. The full dataset can be as large as 30 GB depending on the format.

### Data source

ISMN combines soil moisture measurements from various organizations cooperating to create a global monitoring network. These moisture measurements are a combination of in situ sensor measurements, combined with qualitative data about the sensor locations themselves.

### Data format and attributes

Each `.stm` file holds one variable at one depth for one station. A header line gives network, station, latitude, longitude, elevation, and depth, followed by hourly UTC records with the value, an ISMN quality flag, and the provider's flag. Filenames encode the variable, depth, sensor, and date range. Spark will parse these into a single table keyed by station, depth, and timestamp. A helper library is provided by the ISMN community to make processing data easier ([TUW-GEO/ismn](https://github.com/TUW-GEO/ismn)).

### Missing data rate

The ISMN notes that many stations have missing data for some features. We will track missing observations and usable coverage to inform our dataset selection and model performance.

## Project Timeline: Weekly Plan

The following schedule and responsibilities are proposed and will be confirmed by the team against course deadlines.

| Week | Tasks | Proposed responsibility |
|---|---|---|
| 12 | Finalize the region, depth, dates, and prediction target. | Connor/Amber/Lena: data audit and review |
| 13 | Prepare and clean the data; explore features. | Connor: Spark pipeline; Lena/Amber: explore features; All: prepare and clean data |
| 14 | Develop and compare prediction models. | All team members |
| 15 | Evaluate results and prepare visualizations. | All team members |
| 16 | Complete report, presentation, and software documentation. | All team members |

## Bibliography

Data:

1. International Soil Moisture Network. Data portal and network information. https://ismn.earth/en/
2. TUW-GEO. *ismn: Readers for data from the International Soil Moisture Network.* https://github.com/TUW-GEO/ismn
3. Dorigo, W. et al. (2021). The International Soil Moisture Network: serving Earth system science for over a decade. *Hydrology and Earth System Sciences*, 25, 5749–5804. https://doi.org/10.5194/hess-25-5749-2021
4. Dorigo, W. A. et al. (2011). The International Soil Moisture Network: a data hosting facility for global in situ soil moisture measurements. *Hydrology and Earth System Sciences*, 15, 1675–1698. https://doi.org/10.5194/hess-15-1675-2011
5. Dorigo, W. et al. (2011). A new international network for in situ soil moisture data. *Eos*, 92, 141–142. https://doi.org/10.1029/2011EO170001
6. Dorigo, W. A. et al. (2013). Global automated quality control of in situ soil moisture data from the International Soil Moisture Network. *Vadose Zone Journal*, 12(3). https://doi.org/10.2136/vzj2012.0097 (the quality flags our cleaning step filters on)
7. Leavesley, G. et al. (2008). A modeling framework for improved agricultural water supply forecasting. *AGU Fall Meeting Abstracts*, C21A-0497. (SNOTEL network, USDA NRCS: http://www.wcc.nrcs.usda.gov/)
8. Bell, J. E. et al. (2013). U.S. Climate Reference Network soil moisture and temperature observations. *Journal of Hydrometeorology*, 14(3), 977–988. https://doi.org/10.1175/JHM-D-12-0146.1 (USCRN network, NOAA NCEI: https://www.ncei.noaa.gov/access/crn/)
9. U.S. Census Bureau. TIGERweb state boundaries (used by `extract_scope.py` to place stations in states). https://tigerweb.geo.census.gov/

Methods and software:

10. Zaharia, M. et al. (2016). Apache Spark: a unified engine for big data processing. *Communications of the ACM*, 59(11), 56–65. https://doi.org/10.1145/2934664
11. Meng, X. et al. (2016). MLlib: machine learning in Apache Spark. *Journal of Machine Learning Research*, 17(34), 1–7. (linear regression, Huber regression and random forest)
12. Huber, P. J. (1964). Robust estimation of a location parameter. *The Annals of Mathematical Statistics*, 35(1), 73–101. https://doi.org/10.1214/aoms/1177703732
13. Breiman, L. (2001). Random forests. *Machine Learning*, 45(1), 5–32. https://doi.org/10.1023/A:1010933404324
14. Cho, K. et al. (2014). Learning phrase representations using RNN encoder–decoder for statistical machine translation. *Proceedings of EMNLP 2014*, 1724–1734. https://arxiv.org/abs/1406.1078 (the GRU)
15. Paszke, A. et al. (2019). PyTorch: an imperative style, high-performance deep learning library. *Advances in Neural Information Processing Systems 32*. https://arxiv.org/abs/1912.01703
16. Loshchilov, I. and Hutter, F. (2019). Decoupled weight decay regularization. *ICLR 2019*. https://arxiv.org/abs/1711.05101 (AdamW, the GRU's optimizer)
17. Efron, B. (1979). Bootstrap methods: another look at the jackknife. *The Annals of Statistics*, 7(1), 1–26. https://doi.org/10.1214/aos/1176344552 (our intervals resample whole stations)
18. Apache Spark. *TorchDistributor*: distributed PyTorch training on Spark. https://spark.apache.org/docs/latest/api/python/reference/api/pyspark.ml.torch.distributor.TorchDistributor.html
3. Dorigo, W. et al. (2021). The International Soil Moisture Network: serving Earth system science for over a decade. *Hydrology and Earth System Sciences*, 25, 5749–5804. https://hess.copernicus.org/articles/25/5749/2021/
4. Leavesley, G. et al. (2008). A modeling framework for improved agricultural water supply forecasting. *AGU Fall Meeting Abstracts*, C21A-0497. (SNOTEL network, USDA NRCS: http://www.wcc.nrcs.usda.gov/)
5. Bell, J. E. et al. (2013). U.S. Climate Reference Network soil moisture and temperature observations. *Journal of Hydrometeorology*, 14(3), 977–988. https://doi.org/10.1175/JHM-D-12-0146.1 (USCRN network, NOAA NCEI: https://www.ncei.noaa.gov/access/crn/)

## Spark scalability measurements (task #13)

[Benchmark report, tables and charts](doc/task13-results.md) cover 1/5/10 years
with 1/2/4 single-core executors, plus RF fit time versus tree count.
All 18 pipeline runs completed; source summaries and completion evidence are in
`results/scaling/`. Run `python3 scripts/report_scaling.py` (requires matplotlib)
to validate the saved measurements and regenerate the report and figures.
See the report for timing boundaries, input-size provenance and limitations.
