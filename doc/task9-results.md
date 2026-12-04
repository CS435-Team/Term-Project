# Task #9: baselines, first results

Can a simple model beat "tomorrow's soil moisture = today's"?
Scored on 35 stations the models never saw. One day ahead, Southwest (CO, UT, NM, AZ).
The tables below are written by `scripts/task9_tables.py`; this top part is written by hand.

## The models

- **Persistence:** tomorrow = today. The baseline to beat.
- **Climatology:** the usual value for that climate and time of year.
- **Linear:** a straight-line model on recent moisture, temperature, rain, snow and time of year.
- **Huber:** the same straight-line model, tuned to care less about rare big jumps.
- **Linear by climate:** a separate straight-line model for each climate type.

## What we found

- **The simple models beat persistence.** Huber cuts the average error by 19%; plain linear by 7%.
- **Huber is the best baseline.** It beats persistence at 32 of 35 stations and in every year.
- **Climatology is far worse** than persistence, about 11 times the error. One day ahead, today's value is what matters.
- **The gain comes from drying days.** The models learn that soil which is drying keeps drying.
- **Nobody predicts wet-ups.** Days when the soil gets wetter are rare (6%) and have the biggest errors. Most stations have no rain data.
- **On calm days persistence is hard to beat.** Most days (64%) barely change, and every model does worse than persistence there.
- **A model per climate did not help.** One model for all climates did as well or better.
- **Station details (location, elevation, soil type) made no difference** in these simple models.

## Keep in mind

- These are validation results only. The test sets have not been touched.
- Almost all the data is from the warm months. Frozen soil is removed, so winter is nearly empty.
- Only one day ahead, and only days with a complete recent history, have been run so far.

## Issue checklist

| Acceptance criterion | State |
|---|---|
| Persistence baseline | done |
| Climatology baseline, per climate class for unseen stations | done |
| Spark MLlib `LinearRegression` on the same features, standardized | done |
| Elastic net, if time | not done |
| MAE, RMSE, R² on validation for each, in one table | done: headline table below |

<!-- tables:start -->

## Run

| Item | Value |
|---|---|
| Results folder | `report/data/cluster/task9/four_corners/h1/drop` |
| Task | `#9` |
| Rows used (variant) | `drop` |
| Features table | `hdfs:///ismn/four_corners/features_h1` |
| Train rows | 163,100 |
| Train stations | 161 |
| Validation rows | 33,233 |
| Validation stations | 35 |
| Test sets scored | `False` |
| Huber epsilon | `1.35` |
| Huber iterations | `100` |
| Stations for a class model | 5 |
| Spark | `4.1.1` |
| Master | `spark://ankara.cs.colostate.edu:30116` |
| Seconds | `45.3` |
| Finished (UTC) | `2026-12-04 03:59:52` |
| Features (23) | `sm_mean_lag1` `sm_mean_lag3` `sm_mean_lag7` `ts_mean_lag1` `ts_mean_lag3` `ts_mean_lag7` `ta_mean_lag1` `ta_mean_lag3` `ta_mean_lag7` `p_sum_1d` `p_sum_3d` `p_sum_7d` `has_precip` `sd_mean_lag1` `sweq_mean_lag1` `has_snow` `doy_sin` `doy_cos` `latitude` `longitude` `elevation` `clay_fraction` `sand_fraction` |

## Models

| Model | What it predicts |
|---|---|
| `persistence` | yesterday's value: ŷ(d) = sm(d − H) |
| `climatology` | the training mean for the station's climate class on that day of year |
| `linear` | Spark `LinearRegression`, squared-error loss, fitted on the change since the newest known day |
| `huber` | the same model with Huber loss: squared for small errors, absolute for large |
| `linear_by_climate` | one squared-error model per climate class with enough training stations; other classes use `linear` |

## Headline table

Errors in m³/m³. Bias above 0 = predicts too wet. Skill = 1 − error / persistence error on the same rows; above 0 beats persistence.

| Set | Model | n | MAE | RMSE | R² | Bias | 90th pct error | MAE skill | RMSE skill |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| val | `persistence` | 33,233 | 0.00677 | 0.01535 | 0.9748 | +0.00190 | 0.01467 | +0.0% | +0.0% |
| val | `climatology` | 33,233 | 0.07593 | 0.09395 | 0.0579 | +0.00258 | 0.14414 | -1021.7% | -511.9% |
| val | `linear` | 33,233 | 0.00631 | 0.01481 | 0.9766 | +0.00016 | 0.01169 | +6.8% | +3.5% |
| val | `huber` | 33,233 | 0.00546 | 0.01505 | 0.9758 | -0.00128 | 0.01019 | +19.3% | +2.0% |
| val | `linear_by_climate` | 33,233 | 0.00643 | 0.01484 | 0.9765 | +0.00014 | 0.01185 | +5.0% | +3.3% |

## By kind of day (val)

Grouped by what actually happened: the change from the newest known day was above +0.005 (wetting), below −0.005 (drying) or within ±0.005 (steady). Scoring only, never a feature.

| Day | n | Share | `persistence` MAE | `climatology` MAE (skill) | `linear` MAE (skill) | `huber` MAE (skill) | `linear_by_climate` MAE (skill) |
|---|---:|---:|---:|---:|---:|---:|---:|
| steady | 21,377 | 64.3% | 0.00180 | 0.07371 (-4003.0%) | 0.00282 (-57.0%) | 0.00196 (-9.1%) | 0.00305 (-69.9%) |
| drying | 9,803 | 29.5% | 0.01143 | 0.07664 (-570.5%) | 0.00773 (+32.4%) | 0.00649 (+43.2%) | 0.00766 (+33.0%) |
| wetting | 2,053 | 6.2% | 0.03628 | 0.09558 (-163.4%) | 0.03587 (+1.1%) | 0.03707 (-2.2%) | 0.03570 (+1.6%) |

## By season (val)

| Season | n | Share | `persistence` MAE | `climatology` MAE (skill) | `linear` MAE (skill) | `huber` MAE (skill) | `linear_by_climate` MAE (skill) |
|---|---:|---:|---:|---:|---:|---:|---:|
| DJF | 23 | 0.1% | 0.00476 | 0.05984 (-1157.6%) | 0.00571 (-20.0%) | 0.00629 (-32.2%) | 0.00543 (-14.1%) |
| MAM | 2,838 | 8.5% | 0.00624 | 0.07893 (-1164.8%) | 0.00538 (+13.8%) | 0.00449 (+28.1%) | 0.00545 (+12.7%) |
| JJA | 21,524 | 64.8% | 0.00722 | 0.07562 (-947.2%) | 0.00648 (+10.3%) | 0.00582 (+19.4%) | 0.00658 (+8.9%) |
| SON | 8,848 | 26.6% | 0.00584 | 0.07575 (-1196.4%) | 0.00619 (-6.0%) | 0.00491 (+15.9%) | 0.00638 (-9.2%) |

## By month (val)

| Month | n | Share | `persistence` MAE | `climatology` MAE (skill) | `linear` MAE (skill) | `huber` MAE (skill) | `linear_by_climate` MAE (skill) |
|---|---:|---:|---:|---:|---:|---:|---:|
| 2 | 1 | 0.0% | 0.00075 | 0.18131 (-24197.4%) | 0.00196 (-162.4%) | 0.00272 (-264.7%) | 0.00244 (-227.5%) |
| 3 | 70 | 0.2% | 0.00538 | 0.09317 (-1631.3%) | 0.00486 (+9.6%) | 0.00425 (+21.1%) | 0.00486 (+9.7%) |
| 4 | 385 | 1.2% | 0.00580 | 0.07190 (-1140.0%) | 0.00572 (+1.3%) | 0.00495 (+14.7%) | 0.00576 (+0.6%) |
| 5 | 2,383 | 7.2% | 0.00634 | 0.07965 (-1156.8%) | 0.00534 (+15.7%) | 0.00442 (+30.2%) | 0.00542 (+14.5%) |
| 6 | 6,534 | 19.7% | 0.00685 | 0.08021 (-1070.2%) | 0.00566 (+17.4%) | 0.00454 (+33.8%) | 0.00579 (+15.5%) |
| 7 | 7,472 | 22.5% | 0.00609 | 0.06964 (-1042.7%) | 0.00569 (+6.7%) | 0.00533 (+12.5%) | 0.00581 (+4.7%) |
| 8 | 7,518 | 22.6% | 0.00866 | 0.07757 (-795.9%) | 0.00798 (+7.9%) | 0.00742 (+14.3%) | 0.00803 (+7.3%) |
| 9 | 6,163 | 18.5% | 0.00625 | 0.07374 (-1079.5%) | 0.00641 (-2.6%) | 0.00508 (+18.7%) | 0.00655 (-4.8%) |
| 10 | 2,428 | 7.3% | 0.00507 | 0.08157 (-1508.8%) | 0.00591 (-16.5%) | 0.00468 (+7.8%) | 0.00621 (-22.6%) |
| 11 | 257 | 0.8% | 0.00336 | 0.06915 (-1955.6%) | 0.00365 (-8.4%) | 0.00317 (+5.9%) | 0.00390 (-16.0%) |
| 12 | 22 | 0.1% | 0.00494 | 0.05432 (-999.4%) | 0.00588 (-19.0%) | 0.00645 (-30.6%) | 0.00557 (-12.7%) |

## By network (val)

| Network | n | Share | `persistence` MAE | `climatology` MAE (skill) | `linear` MAE (skill) | `huber` MAE (skill) | `linear_by_climate` MAE (skill) |
|---|---:|---:|---:|---:|---:|---:|---:|
| SNOTEL | 30,533 | 91.9% | 0.00702 | 0.07709 (-997.5%) | 0.00648 (+7.7%) | 0.00566 (+19.4%) | 0.00661 (+5.9%) |
| USCRN | 2,700 | 8.1% | 0.00388 | 0.06278 (-1517.2%) | 0.00437 (-12.5%) | 0.00328 (+15.6%) | 0.00437 (-12.5%) |

## By climate class (Köppen-Geiger 2017) (val)

| Class | n | Share | `persistence` MAE | `climatology` MAE (skill) | `linear` MAE (skill) | `huber` MAE (skill) | `linear_by_climate` MAE (skill) |
|---|---:|---:|---:|---:|---:|---:|---:|
| BSk | 1,132 | 3.4% | 0.00445 | 0.10790 (-2326.7%) | 0.00505 (-13.5%) | 0.00354 (+20.3%) | 0.00505 (-13.5%) |
| Cfa | 1,568 | 4.7% | 0.00347 | 0.03020 (-769.3%) | 0.00388 (-11.5%) | 0.00309 (+11.2%) | 0.00388 (-11.5%) |
| Cfb | 1,387 | 4.2% | 0.00656 | 0.10052 (-1432.9%) | 0.00574 (+12.5%) | 0.00557 (+15.1%) | 0.00574 (+12.5%) |
| Csb | 2,156 | 6.5% | 0.00686 | 0.10307 (-1401.7%) | 0.00571 (+16.8%) | 0.00513 (+25.3%) | 0.00579 (+15.6%) |
| Dfb | 10,300 | 31.0% | 0.00539 | 0.07172 (-1230.6%) | 0.00522 (+3.1%) | 0.00441 (+18.1%) | 0.00531 (+1.5%) |
| Dfc | 12,480 | 37.6% | 0.00789 | 0.07402 (-838.4%) | 0.00719 (+8.8%) | 0.00634 (+19.7%) | 0.00739 (+6.3%) |
| Dsb | 2,694 | 8.1% | 0.00849 | 0.06648 (-683.3%) | 0.00775 (+8.7%) | 0.00669 (+21.1%) | 0.00811 (+4.4%) |
| ET | 1,516 | 4.6% | 0.00907 | 0.09929 (-994.6%) | 0.00872 (+3.9%) | 0.00754 (+16.9%) | 0.00834 (+8.1%) |

## By year (val)

| Year | n | Share | `persistence` MAE | `climatology` MAE (skill) | `linear` MAE (skill) | `huber` MAE (skill) | `linear_by_climate` MAE (skill) |
|---|---:|---:|---:|---:|---:|---:|---:|
| 2017 | 3,346 | 10.1% | 0.00728 | 0.07960 (-993.3%) | 0.00673 (+7.5%) | 0.00601 (+17.5%) | 0.00690 (+5.3%) |
| 2018 | 3,731 | 11.2% | 0.00609 | 0.07225 (-1086.4%) | 0.00583 (+4.2%) | 0.00490 (+19.5%) | 0.00597 (+2.0%) |
| 2019 | 3,204 | 9.6% | 0.00659 | 0.07737 (-1074.3%) | 0.00612 (+7.1%) | 0.00527 (+20.1%) | 0.00619 (+6.1%) |
| 2020 | 3,564 | 10.7% | 0.00415 | 0.07687 (-1750.9%) | 0.00417 (-0.4%) | 0.00313 (+24.6%) | 0.00434 (-4.6%) |
| 2021 | 3,695 | 11.1% | 0.00914 | 0.07653 (-737.5%) | 0.00821 (+10.2%) | 0.00729 (+20.3%) | 0.00829 (+9.3%) |
| 2022 | 3,612 | 10.9% | 0.00776 | 0.08132 (-948.5%) | 0.00724 (+6.6%) | 0.00652 (+16.0%) | 0.00737 (+5.0%) |
| 2023 | 3,622 | 10.9% | 0.00793 | 0.07948 (-901.8%) | 0.00699 (+11.9%) | 0.00628 (+20.8%) | 0.00701 (+11.6%) |
| 2024 | 4,001 | 12.0% | 0.00663 | 0.06916 (-943.3%) | 0.00627 (+5.4%) | 0.00533 (+19.6%) | 0.00643 (+3.0%) |
| 2025 | 4,458 | 13.4% | 0.00559 | 0.07276 (-1202.3%) | 0.00538 (+3.6%) | 0.00463 (+17.1%) | 0.00552 (+1.1%) |

## By station (val)

| Model | Stations beating persistence | Median skill | Worst | Best |
|---|---:|---:|---:|---:|
| `linear` | 26 of 35 | +7.4% | -91.4% | +19.8% |
| `huber` | 32 of 35 | +20.1% | -32.9% | +32.6% |
| `linear_by_climate` | 26 of 35 | +7.0% | -107.9% | +18.9% |

The 4 worst and 4 best stations by `huber` skill:

| Station | n | `persistence` MAE | `linear` skill | `huber` skill | `linear_by_climate` skill |
|---|---:|---:|---:|---:|---:|
| SNOTEL:WhiskeyCk | 223 | 0.00257 | -91.4% | -32.9% | -107.9% |
| SNOTEL:MosbyMtn. | 923 | 0.00156 | -51.0% | -29.9% | -78.1% |
| SNOTEL:LostCreekResv | 1,136 | 0.00305 | -5.8% | -5.7% | -11.9% |
| SNOTEL:RedPineRidge | 796 | 0.00837 | +1.8% | +5.9% | -0.7% |
| SNOTEL:Zirkel | 870 | 0.00880 | +19.0% | +26.9% | +16.5% |
| SNOTEL:PhantomValley | 879 | 0.00468 | +4.2% | +27.2% | +0.7% |
| SNOTEL:CastleValley | 994 | 0.00501 | +10.9% | +29.4% | +9.3% |
| SNOTEL:ClearCreek#1 | 1,044 | 0.00630 | +14.1% | +32.6% | +11.0% |

## Coefficients

Effect = coefficient × the feature's standard deviation on train: the change in the predicted daily change, in m³/m³, for a typical swing of the feature. Sorted by the last model's effect. Per-climate-class models are in `coefficients.csv`.

| Feature | `linear` coefficient | `linear` effect | `linear` p-value | `huber` coefficient | `huber` effect | `huber` p-value |
|---|---:|---:|---:|---:|---:|---:|
| `sm_mean_lag3` | -0.07 | -0.00720 | <0.001 | -0.159 | -0.01633 | n/a |
| `sm_mean_lag1` | 0.0297 | +0.00302 | <0.001 | 0.139 | +0.01409 | n/a |
| `ts_mean_lag1` | -0.000311 | -0.00195 | <0.001 | -0.000552 | -0.00347 | n/a |
| `ts_mean_lag3` | 0.000128 | +0.00081 | 0.006 | 0.00043 | +0.00272 | n/a |
| `p_sum_1d` | 0.00159 | +0.00173 | <0.001 | 0.00122 | +0.00133 | n/a |
| `p_sum_3d` | -0.000436 | -0.00099 | <0.001 | -0.000479 | -0.00108 | n/a |
| `ts_mean_lag7` | 0.000249 | +0.00160 | <0.001 | 0.000142 | +0.00091 | n/a |
| `doy_cos` | 0.000201 | +0.00009 | 0.384 | 0.00119 | +0.00052 | n/a |
| `sweq_mean_lag1` | 1.08e-05 | +0.00050 | <0.001 | 9.4e-06 | +0.00044 | n/a |
| `doy_sin` | -0.000514 | -0.00030 | <0.001 | 0.000678 | +0.00040 | n/a |
| `sm_mean_lag7` | 0.0158 | +0.00166 | <0.001 | 0.00346 | +0.00036 | n/a |
| `p_sum_7d` | -5.61e-05 | -0.00023 | 0.001 | -6.24e-05 | -0.00026 | n/a |
| `ta_mean_lag3` | 0.000551 | +0.00283 | <0.001 | 4.54e-05 | +0.00023 | n/a |
| `longitude` | 0.000115 | +0.00028 | <0.001 | 9.03e-05 | +0.00022 | n/a |
| `has_snow` | 0.00183 | +0.00062 | <0.001 | 0.00064 | +0.00022 | n/a |
| `sand_fraction` | -1.79e-05 | -0.00016 | 0.076 | -1.29e-05 | -0.00012 | n/a |
| `latitude` | -1.5e-05 | -0.00004 | 0.567 | 3.28e-05 | +0.00008 | n/a |
| `has_precip` | -5.57e-05 | -0.00002 | 0.842 | 0.000154 | +0.00005 | n/a |
| `elevation` | -6.85e-07 | -0.00040 | <0.001 | 7.5e-08 | +0.00004 | n/a |
| `sd_mean_lag1` | -2.14e-07 | -0.00004 | 0.436 | -1.81e-07 | -0.00003 | n/a |
| `ta_mean_lag1` | -0.000857 | -0.00435 | <0.001 | 5.1e-06 | +0.00003 | n/a |
| `clay_fraction` | 1.46e-05 | +0.00005 | 0.453 | 6.3e-06 | +0.00002 | n/a |
| `ta_mean_lag7` | 0.000138 | +0.00072 | <0.001 | 2e-06 | +0.00001 | n/a |

## Climate classes in training

| Class | Train rows | Train stations | Model | Train R² of the change |
|---|---:|---:|---:|---:|
| BSh | 2,909 | 1 | pooled | n/a |
| BSk | 6,424 | 4 | pooled | n/a |
| BWh | 2,598 | 1 | pooled | n/a |
| BWk | 3,729 | 2 | pooled | n/a |
| Cfa | 1,197 | 1 | pooled | n/a |
| Cfb | 1,027 | 1 | pooled | n/a |
| Csa | 4,119 | 3 | pooled | n/a |
| Csb | 14,150 | 10 | own | 0.046 |
| Dfb | 58,481 | 56 | own | 0.067 |
| Dfc | 48,935 | 58 | own | 0.067 |
| Dsb | 11,188 | 10 | own | 0.079 |
| ET | 8,343 | 14 | own | 0.062 |

## Median fill

| Feature | Train median | Share of train rows filled |
|---|---:|---:|
| `ta_mean_lag1` | 14.23 | 2.18% |
| `ta_mean_lag3` | 14.17 | 2.16% |
| `ta_mean_lag7` | 14.10 | 2.09% |

## Files

| File | Holds |
|---|---|
| `metrics.csv` | every model × breakdown: n, MAE, RMSE, R², bias, 90th percentile error, both skills |
| `coefficients.csv` | per model and feature, including the per-class models |
| `climatology.csv` | climate class × day of year: the climatology curves |
| `climate_classes.csv`, `imputation.csv`, `params.csv` | class sizes, median fills, settings and runtime |
| `tables/` | `overall.csv`, `by_change.csv`, `by_season.csv`, `by_month.csv`, `by_year.csv`, `by_network.csv`, `by_climate_class.csv`, `by_station.csv` |

Per-row predictions: `hdfs:///ismn/four_corners/task9_predictions_h1_drop`.

<!-- tables:end -->
