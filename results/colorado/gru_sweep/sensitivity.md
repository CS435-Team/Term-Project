# GRU settings sweep, Colorado (validation only)

Mean validation MAE over the seeds ± their spread, and the change against the default.
Default settings: Huber loss, station attributes, no dropout, 64 hidden units, 30-day window, no weight decay.
**Bold** = a clear change (gap larger than twice the seed spread).

| Setting | What it changes | 1 day | 3 days | 7 days |
| --- | --- | --- | --- | --- |
| `no_static_mae` | MAE loss, no station attributes | **0.00532 ± 0.00002 (-17.0%)** | **0.01593 ± 0.00010 (-10.2%)** | **0.03131 ± 0.00032 (-5.7%)** |
| `no_static_mae_dropout02` | MAE loss, dropout 0.2, no station attributes | **0.00534 ± 0.00003 (-16.7%)** | **0.01602 ± 0.00010 (-9.7%)** | **0.03156 ± 0.00009 (-4.9%)** |
| `no_static_dropout02` | dropout 0.2, no station attributes | **0.00566 ± 0.00001 (-11.8%)** | **0.01717 ± 0.00012 (-3.2%)** | 0.03281 ± 0.00028 (-1.2%) |
| `mae_loss` | MAE loss | 0.00592 ± 0.00017 (-7.6%) | **0.01677 ± 0.00028 (-5.5%)** | **0.03204 ± 0.00006 (-3.5%)** |
| `no_static` | no station attributes | **0.00574 ± 0.00011 (-10.5%)** | 0.01724 ± 0.00040 (-2.8%) | **0.03242 ± 0.00034 (-2.4%)** |
| `dropout02` | dropout 0.2 | 0.00610 ± 0.00040 (-4.8%) | 0.01758 ± 0.00017 (-0.9%) | 0.03286 ± 0.00011 (-1.0%) |
| `dropout04` | dropout 0.4 | **0.00585 ± 0.00012 (-8.7%)** | 0.01758 ± 0.00020 (-0.9%) | 0.03305 ± 0.00021 (-0.4%) |
| `hidden128_dropout03` | dropout 0.3, 128 hidden units | **0.00579 ± 0.00006 (-9.6%)** | **0.01743 ± 0.00015 (-1.7%)** | 0.03368 ± 0.00052 (+1.4%) |
| `seq60` | 60-day window | 0.00630 ± 0.00035 (-1.8%) | 0.01771 ± 0.00021 (-0.1%) | 0.03295 ± 0.00035 (-0.8%) |
| `decay1e-3` | weight decay 0.001 | 0.00639 ± 0.00032 (-0.3%) | 0.01775 ± 0.00012 (+0.1%) | 0.03316 ± 0.00022 (-0.1%) |
| `decay1e-2` | weight decay 0.01 | 0.00641 ± 0.00021 (-0.1%) | 0.01793 ± 0.00026 (+1.1%) | 0.03315 ± 0.00030 (-0.1%) |
| `baseline` | default settings | 0.00641 ± 0.00026 | 0.01774 ± 0.00010 | 0.03320 ± 0.00034 |

Skill vs persistence (mean over seeds) and the epoch early stopping kept:

| Setting | 1 d skill | 1 d epoch | 3 d skill | 3 d epoch | 7 d skill | 7 d epoch |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| `no_static_mae` | +33.4% | 30.3 | +22.9% | 27.0 | +13.3% | 9.3 |
| `no_static_mae_dropout02` | +33.1% | 33.0 | +22.5% | 26.7 | +12.6% | 5.7 |
| `no_static_dropout02` | +29.2% | 26.0 | +16.9% | 18.3 | +9.2% | 5.7 |
| `mae_loss` | +25.8% | 15.3 | +18.9% | 17.7 | +11.3% | 4.0 |
| `no_static` | +28.1% | 21.7 | +16.6% | 10.7 | +10.3% | 6.0 |
| `dropout02` | +23.6% | 15.3 | +14.9% | 12.0 | +9.0% | 4.7 |
| `dropout04` | +26.7% | 27.0 | +14.9% | 11.7 | +8.5% | 5.7 |
| `hidden128_dropout03` | +27.4% | 19.7 | +15.7% | 14.3 | +6.8% | 2.3 |
| `seq60` | +21.1% | 11.7 | +14.3% | 7.3 | +8.8% | 6.0 |
| `decay1e-3` | +20.0% | 11.7 | +14.1% | 7.3 | +8.2% | 6.0 |
| `decay1e-2` | +19.8% | 10.3 | +13.2% | 3.7 | +8.2% | 6.0 |
| `baseline` | +19.7% | 10.3 | +14.2% | 7.3 | +8.1% | 6.0 |
