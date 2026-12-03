# RNN experiment (GRU)

Status: **sketch**. Both scripts are written and parse, neither has been run.

- Separate from the random forest path on purpose: its own rows, its own split options, its own results.
- Shares everything up to the daily table (`jobs/parse_hourly.py`, `jobs/daily_aggregate.py`).

## Flow

```
daily/  (from jobs/daily_aggregate.py)
   |
   |  rnn/build_sequences.py   Spark: reindex to calendar days, cut 30-day windows, split
   v
sequences_h<H>_<split>/split=train|val|test
   |
   |  rnn/train_gru.py         PyTorch: 1 process, or N through Spark's TorchDistributor
   v
metrics.csv  history.csv  params.csv
```

## How it differs from the forest

| | Forest (`jobs/`) | GRU (`rnn/`) |
|---|---|---|
| Input per forecast | 3 lags of soil moisture + a few others | 30 days x 7 values |
| Missing days | row dropped if a lag is missing | kept, marked by the `valid` channel |
| Frozen days | dropped | soil moisture blanked, temperatures kept |
| Split | station hash 70/20/10 | station hash (same rule) **or** by time |
| Station attributes | yes (optional) | not yet |
| Baseline | `sm_mean_lag<h>` | `last_sm` (same idea) |

## Run

```bash
# 1. windows (Spark; wherever the daily table is)
spark-submit rnn/build_sequences.py DAILY_DIR SEQ_DIR --horizon 1 --split-by station
spark-submit rnn/build_sequences.py DAILY_DIR SEQ_DIR_TIME --horizon 1 --split-by time

# 2a. train, one process (GPU box or a CPU)
python rnn/train_gru.py SEQ_DIR results/gru_h1 --threads 4

# 2b. train through Spark, for the 1 / 2 / 4 process runtime curve
spark-submit rnn/train_gru.py SEQ_DIR results/gru_h1_p2 --processes 2 --local-mode
spark-submit rnn/train_gru.py SEQ_DIR results/gru_h1_p4 --processes 4
```

- 2a needs `torch numpy pandas pyarrow`; no Spark.
- 2b needs Spark 3.4+, and torch on every machine that runs a process. `SEQ_DIR` must be a normal path all of them can read.

## Open questions

- Window length (30 is a first guess).
- Which split the report uses for the GRU: station (comparable to the forest) or time (the team's "hold out 2026").
- Whether to feed the station attributes.
- Comparing with the forest: score both on the days they share, or report each model's own row count.
