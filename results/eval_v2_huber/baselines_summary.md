# Baselines across horizons (validation)

Made by `scripts/baselines_report.py`. Validation stations, targets before 2025-12-25.
Skill = 1 - error / persistence error on the same rows.

## MAE (m3/m3) and skill vs persistence

| Model | 1-day MAE | 1-day skill | 3-day MAE | 3-day skill | 7-day MAE | 7-day skill |
|---|---:|---:|---:|---:|---:|---:|
| persistence | 0.00687 |  | 0.01789 |  | 0.03220 |  |
| climatology | 0.07757 | -1029.1% | 0.07716 | -331.3% | 0.07724 | -139.9% |
| linear | 0.00619 | +9.9% | 0.01751 | +2.1% | 0.03256 | -1.1% |
| huber | 0.00581 | +15.4% | 0.01568 | +12.4% | 0.02897 | +10.0% |

## RMSE (m3/m3) and skill vs persistence

| Model | 1-day RMSE | 1-day skill | 3-day RMSE | 3-day skill | 7-day RMSE | 7-day skill |
|---|---:|---:|---:|---:|---:|---:|
| persistence | 0.01512 |  | 0.03235 |  | 0.05068 |  |
| climatology | 0.09549 | -531.5% | 0.09515 | -194.1% | 0.09526 | -88.0% |
| linear | 0.01476 | +2.4% | 0.03129 | +3.3% | 0.04774 | +5.8% |
| huber | 0.01494 | +1.2% | 0.03184 | +1.6% | 0.04869 | +3.9% |

## Rows scored

| Horizon | Validation rows |
|---:|---:|
| 1 | 39,260 |
| 3 | 37,676 |
| 7 | 36,946 |

## Settings chosen on validation

| Horizon | Model | Setting | Iterations |
|---:|---|---|---:|
| 1 | linear | `regParam=0.0, elasticNetParam=0.0` | 0 |
| 1 | huber | `regParam=0.0, epsilon=1.1` | 44 |
| 3 | linear | `regParam=0.0, elasticNetParam=0.0` | 0 |
| 3 | huber | `regParam=0.0, epsilon=1.1` | 44 |
| 7 | linear | `regParam=0.0, elasticNetParam=0.0` | 0 |
| 7 | huber | `regParam=0.0, epsilon=1.1` | 39 |
