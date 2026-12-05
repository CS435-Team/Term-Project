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

## Table of Contents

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

1. International Soil Moisture Network. Data portal and network information. https://ismn.earth/en/
2. TUW-GEO. *ismn: Readers for data from the International Soil Moisture Network.* https://github.com/TUW-GEO/ismn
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
