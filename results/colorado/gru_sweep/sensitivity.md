# GRU settings sweep, Colorado (validation only)

Mean validation MAE over the seeds ± their spread, and the change against the default.
Default settings: Huber loss, station attributes, no dropout, 64 hidden units, 30-day window, no weight decay.
**Bold** = a clear change (gap larger than twice the seed spread).
The 5 best of the 11 settings tried, by rank averaged over the horizons; all of them: `sensitivity.csv`.

| Setting | What it changes | 1 day | 3 days | 7 days |
| --- | --- | --- | --- | --- |
| `no_static_mae` | MAE loss, no station attributes | **0.00532 ± 0.00002 (-17.0%)** | **0.01593 ± 0.00010 (-10.2%)** | **0.03131 ± 0.00032 (-5.7%)** |
| `no_static_mae_dropout02` | MAE loss, dropout 0.2, no station attributes | **0.00534 ± 0.00003 (-16.7%)** | **0.01602 ± 0.00010 (-9.7%)** | **0.03156 ± 0.00009 (-4.9%)** |
| `no_static_dropout02` | dropout 0.2, no station attributes | **0.00566 ± 0.00001 (-11.8%)** | **0.01717 ± 0.00012 (-3.2%)** | 0.03281 ± 0.00028 (-1.2%) |
| `mae_loss` | MAE loss | 0.00592 ± 0.00017 (-7.6%) | **0.01677 ± 0.00028 (-5.5%)** | **0.03204 ± 0.00006 (-3.5%)** |
| `no_static` | no station attributes | **0.00574 ± 0.00011 (-10.5%)** | 0.01724 ± 0.00040 (-2.8%) | **0.03242 ± 0.00034 (-2.4%)** |
| `baseline` | Huber loss, station attributes, no dropout (default) | 0.00641 ± 0.00026 | 0.01774 ± 0.00010 | 0.03320 ± 0.00034 |

Skill vs persistence (mean over seeds) and the epoch early stopping kept:

| Setting | 1 d skill | 1 d epoch | 3 d skill | 3 d epoch | 7 d skill | 7 d epoch |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `no_static_mae` | +33.4% | 30.3 | +22.9% | 27.0 | +13.3% | 9.3 |
| `no_static_mae_dropout02` | +33.1% | 33.0 | +22.5% | 26.7 | +12.6% | 5.7 |
| `no_static_dropout02` | +29.2% | 26.0 | +16.9% | 18.3 | +9.2% | 5.7 |
| `mae_loss` | +25.8% | 15.3 | +18.9% | 17.7 | +11.3% | 4.0 |
| `no_static` | +28.1% | 21.7 | +16.6% | 10.7 | +10.3% | 6.0 |
| `baseline` | +19.7% | 10.3 | +14.2% | 7.3 | +8.1% | 6.0 |
