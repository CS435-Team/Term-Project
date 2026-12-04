# Project design

Status: agreed by the team on Dec 1, 2026 (issue #1). Changes after this get a dated note at the bottom.

## The question
Can a Random Forest predict tomorrow's soil moisture better than just assuming tomorrow will look like today?

## Data

| Decision | Choice | Notes |
|---|---|---|
| Region | Colorado, Utah, New Mexico, Arizona | Matches the proposal. |
| Networks | SNOTEL + USCRN | Matches the proposal. Only the 14 USCRN stations record rainfall, so we list that as a limitation. |
| Dates | Dec 1, 2016 to Nov 30, 2026 (10 years) | Wider than the proposal's 2022–2026; the report explains why (more snowmelt seasons, more data). |
| Size | 233 stations, 173.1 million hourly rows, 4.38 GiB raw | Connor's count. Border stations still need checking. |

**Two datasets**
- **Colorado only (dev set):** small, for building and debugging the pipeline without overloading the cluster.
- **Full Southwest (CO, UT, NM, AZ):** the large set, used for final results and the Spark scaling test.

## What we predict
- Main: tomorrow's average soil moisture at 5 cm *(matches proposal)*
- Twist: also predict 3 and 7 days ahead with the same model and inputs. "Tomorrow = today" gets worse the further out you go, so this shows where the model really helps.

## Cleaning
- Keep only readings flagged "good"
- Drop frozen soil (soil temp below 0 °C)
- Drop impossible values
- Skip days missing more than 20% of their hourly readings
- Note for the report: about 65% of 5 cm readings are "good," so most winter days drop out.
- Note for the report: results apply to unfrozen conditions. Frozen soil is excluded because freezing changes sensor readings without any real loss of water.

## Research questions
- **Prediction quality:** Does Random Forest predict tomorrow's average soil moisture at 5 cm with lower MAE than persistence ("tomorrow = today"), on 2026 data and on stations it never trained on, and at 3 and 7 days ahead?
- **Spark scaling:** How does the same pipeline's runtime change with 1, 5 and 10 years of data, using 1, 2 and 4 executors? Record runtime and speedup.
- **Station attributes:** Does adding each station's soil and climate attributes (soil texture, climate class, etc.) lower MAE by more than 10% compared with the same model without them? Pass if yes, fail if not. *(Lena's idea)*

## Train/test split
- Hold out whole stations (from the proposal).
- Also hold out all of 2026 as the "next year" test: train on 2016–2025, test on 2026.

## Extra challenge
The rubric's biggest item is level of challenge (3 of 8 points). The Spark scaling question covers it.

## Lag experiments (issue #6, Lena)
Status: sketched 2026-12-03, not yet reviewed by the team. Definitions and row counts are in `prep/NOTES.md` section 11.

| Symbol | Meaning |
|---|---|
| `H` | horizon: 1, 3 or 7 days ahead |
| `d` | the day being predicted (the row's `date`) |
| `Δ_H(d)` | target: `sm(d) − sm(d−H)` |
| `S_H` | strict rows: target, and exact lags 1, 3, 7 all present |
| `A_H` | all usable rows: target, real lag 1, lags 3 and 7 exact or filled within 3 days |
| `E_H` | extra rows: `A_H` minus `S_H` |
| `P` | persistence: predict `Δ_H = 0` |
| `D` | drop model: trained on `S_H`, exact lag columns |
| `F` | fill model: trained on `A_H`, filled lag and age columns |

**Experiment 1: drop vs fill**
- Horizon fixed at `H = 1` (proposed). Runs: `D-h1`, `F-h1`, baseline `P-h1`.

| Question | Comparison | Scored on |
|---|---|---|
| Does filling help or hurt on days both can predict? | `MAE(F-h1)` vs `MAE(D-h1)` | `S_1` |
| What does filling buy? | `MAE(F-h1)` vs `MAE(P-h1)` | `E_1` |

- Winner = lower MAE on the validation part of `S_1` (proposed). Picked on validation so the test sets stay untouched.
- `E_1` result is reported next to it: `D` cannot predict those days at all.

**Experiment 2: best model at each horizon**
- Lag treatment fixed to the winner of experiment 1, called `B`. Runs: `B-h1` (reused), `B-h3`, `B-h7`, baselines `P-h1`, `P-h3`, `P-h7`.

| Question | Comparison | Scored on |
|---|---|---|
| Does the model beat persistence? | `MAE(B-hH)` vs `MAE(P-hH)` | test part of `B`'s rows (`S_H` or `A_H`) |
| Does the gain grow with horizon? | `MAE(B-hH) / MAE(P-hH)` across `H = 1, 3, 7` | same |

**Totals**
- 4 trained models (`D-h1`, `F-h1`, then `B-h3`, `B-h7`), 3 baselines. Final scores on both test sets.
- 3 features tables, one per horizon. Each holds both lag treatments.
- The station-attributes question above is separate and not part of these two.

## Change log
- 2026-12-01: agreed by Amber, Connor and Lena.
- 2026-12-01: added the station-attributes question and the Colorado dev set (Lena).
- 2026-12-03: added the lag experiments section: drop vs fill at horizon 1, then the best model at horizons 1/3/7 (Lena). Not yet reviewed by the team.
