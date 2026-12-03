"""RNN stage 2 (PyTorch): train a small GRU on the windows from build_sequences.py.

SKETCH: written but not yet run. Expect small fixes on the first run.

Three ways to run the SAME train() function:

    python rnn/train_gru.py SEQ_DIR OUT_DIR                      one process (GPU box, or a CPU)
    spark-submit rnn/train_gru.py SEQ_DIR OUT_DIR --processes 2 --local-mode
                                                                 2 processes on the driver machine
    spark-submit rnn/train_gru.py SEQ_DIR OUT_DIR --processes 4  4 processes on the Spark workers

The first needs torch, numpy, pandas and pyarrow, and no Spark. The other two
use pyspark.ml.torch.distributor.TorchDistributor (Spark 3.4+), which starts
the processes and connects them; every machine involved needs torch, and
SEQ_DIR must be a path all of them can read (a shared folder, not hdfs://).

Input
-----
SEQ_DIR : Parquet from build_sequences.py, folders split=train|val|test.

Output (small CSV files, same layout as jobs/train_rf.py)
---------------------------------------------------------
metrics.csv   model, split, group_by, group, n, mae, rmse, accuracy
              models: gru, persistence
params.csv    the settings, seconds per epoch, total seconds, best epoch
history.csv   epoch, train_loss, val_mae, seconds

The model
---------
    x : (batch, L, C)   L days, C = 7 values per day (see build_sequences.py)
    GRU(C -> hidden)  ->  last hidden state  ->  Linear(hidden -> 1) = delta
    prediction = soil moisture on the last window day + delta

Predicting the CHANGE from the last known value means an untrained network
already behaves like persistence, and only has to learn the correction.
Weights for C = 7, hidden = 64: GRU 3 * (64 * (64 + 7) + 2 * 64) = 14,016,
head 65, total 14,081.

Scaling the inputs
------------------
Each of the six measured channels is shifted and scaled with the mean and
standard deviation of the TRAIN split only (val or test numbers would leak).
Missing values (NaN) become 0 after scaling, which is "the average"; the
`valid` channel, left as 0/1, tells the network which soil moisture values
are real. The target is scaled with the soil moisture channel's numbers, so
"last value + delta" is in one unit. Metrics are reported in real units.

Distributed training: what changes
----------------------------------
With N processes each one holds the full model and trains on its own 1/N of
the rows (DistributedSampler); after every batch the gradients are averaged
across processes (DistributedDataParallel). So one step sees N batches: the
effective batch size is N * --batch. Expect accuracy to differ slightly from
a 1-process run, and do not expect a speed-up for a model this small: the
report's point is the runtime curve at 1, 2 and 4 processes, whatever shape
it has. Only process 0 evaluates and writes results.

Usage:
    python rnn/train_gru.py SEQ_DIR OUT_DIR
        [--hidden 64] [--epochs 30] [--batch 512] [--lr 0.001] [--patience 5]
        [--threads N] [--processes 1] [--local-mode] [--final]
"""
from __future__ import annotations

import argparse
import csv
import os
import time

METRIC_COLUMNS = ["model", "split", "group_by", "group", "n", "mae", "rmse", "accuracy"]
VALUES_PER_DAY = 7              # CHANNELS + valid, as in build_sequences.py
SOIL_MOISTURE = 0               # channel index
VALID = VALUES_PER_DAY - 1      # channel index, left unscaled
SEED = 435


# ---------------------------------------------------------------------------
# Data
# ---------------------------------------------------------------------------
def load_split(seq_dir: str, split: str):
    """Read one split. Returns (x, y, last_sm, meta).

    x       float32 array (rows, L, 7), NaN where a value is missing
    y       float32 array (rows,)
    last_sm float32 array (rows,), NaN where the issue day has no value
    meta    DataFrame with network, station, date (for grouped metrics)
    """
    import numpy as np
    import pyarrow.parquet as pq

    table = pq.read_table(os.path.join(seq_dir, f"split={split}"))
    # `x` is a list column whose lists all have the same length, so the
    # values can be taken as one flat array and reshaped: no Python loop.
    flat = table["x"].combine_chunks().flatten().to_numpy(zero_copy_only=False)
    x = flat.astype("float32").reshape(table.num_rows, -1, VALUES_PER_DAY)
    y = table["y"].to_numpy().astype("float32")
    last_sm = table["last_sm"].to_numpy().astype("float32")
    meta = table.select(["network", "station", "date"]).to_pandas()
    return x, y, last_sm, meta


def fit_scaler(x_train):
    """Per-channel mean and standard deviation from the train split, NaN ignored.

    The `valid` channel gets mean 0 and deviation 1, so it passes unchanged.
    """
    import numpy as np

    values = x_train.reshape(-1, VALUES_PER_DAY)
    mean = np.nanmean(values, axis=0)
    std = np.nanstd(values, axis=0)
    std[std == 0] = 1.0
    mean[VALID], std[VALID] = 0.0, 1.0
    return mean.astype("float32"), std.astype("float32")


def to_tensors(x, y, mean, std):
    """Scale, replace NaN by 0 (= the train average) and wrap as tensors."""
    import numpy as np
    import torch

    scaled = np.nan_to_num((x - mean) / std, nan=0.0)
    target = (y - mean[SOIL_MOISTURE]) / std[SOIL_MOISTURE]
    return torch.from_numpy(scaled), torch.from_numpy(target)


# ---------------------------------------------------------------------------
# Model
# ---------------------------------------------------------------------------
def build_model(hidden: int):
    import torch.nn as nn

    class SoilGRU(nn.Module):
        def __init__(self) -> None:
            super().__init__()
            self.gru = nn.GRU(VALUES_PER_DAY, hidden, batch_first=True)
            self.head = nn.Linear(hidden, 1)

        def forward(self, x):                       # x: (batch, L, 7), scaled
            _, state = self.gru(x)                  # state: (1, batch, hidden)
            delta = self.head(state[-1]).squeeze(-1)
            return x[:, -1, SOIL_MOISTURE] + delta  # last soil moisture + change

    return SoilGRU()


# ---------------------------------------------------------------------------
# Metrics
# ---------------------------------------------------------------------------
def season_of(dates):
    """DJF, MAM, JJA, SON from a pandas date column."""
    import pandas as pd

    month = pd.to_datetime(dates).dt.month
    return month.map({12: "DJF", 1: "DJF", 2: "DJF", 3: "MAM", 4: "MAM", 5: "MAM",
                      6: "JJA", 7: "JJA", 8: "JJA"}).fillna("SON")


def metric_rows(model_name: str, split: str, prediction, truth, meta) -> list[dict]:
    """MAE and RMSE overall, per season and per network. Rows with a NaN
    prediction (persistence without a last value) are left out and show in n."""
    import numpy as np

    frame = meta.assign(error=prediction - truth, season=season_of(meta["date"]))
    frame = frame[np.isfinite(frame["error"])]
    rows = []
    for group_by in ("all", "season", "network"):
        groups = [("all", frame)] if group_by == "all" else frame.groupby(group_by)
        for group, part in groups:
            rows.append({"model": model_name, "split": split, "group_by": group_by,
                         "group": group, "n": len(part),
                         "mae": float(part["error"].abs().mean()),
                         "rmse": float(np.sqrt((part["error"] ** 2).mean())),
                         "accuracy": ""})
    return rows


# ---------------------------------------------------------------------------
# Training (this function is what each process runs)
# ---------------------------------------------------------------------------
def train(config: dict) -> dict:
    """Train, evaluate, and return {"metrics", "history", "params"}.

    Runs as-is in one process. Under TorchDistributor the environment holds
    RANK and WORLD_SIZE; then the process group is set up, the model is
    wrapped, and the train rows are divided between the processes.
    """
    import numpy as np
    import torch
    import torch.nn as nn
    from torch.utils.data import DataLoader, TensorDataset

    world_size = int(os.environ.get("WORLD_SIZE", "1"))
    rank = int(os.environ.get("RANK", "0"))
    distributed = world_size > 1
    if config["threads"]:
        torch.set_num_threads(config["threads"])   # be polite on a shared machine
    torch.manual_seed(SEED)

    device = torch.device("cuda" if torch.cuda.is_available() and not distributed else "cpu")

    x_train, y_train, _, _ = load_split(config["seq_dir"], "train")
    mean, std = fit_scaler(x_train)
    train_x, train_y = to_tensors(x_train, y_train, mean, std)
    train_data = TensorDataset(train_x, train_y)

    model = build_model(config["hidden"]).to(device)
    sampler = None
    if distributed:
        import torch.distributed as dist
        from torch.nn.parallel import DistributedDataParallel
        from torch.utils.data.distributed import DistributedSampler

        dist.init_process_group("gloo")             # CPU backend; "nccl" is for GPUs
        model = DistributedDataParallel(model)
        sampler = DistributedSampler(train_data)    # each process gets its own 1/N
    loader = DataLoader(train_data, batch_size=config["batch"], sampler=sampler,
                        shuffle=sampler is None)
    core = model.module if distributed else model   # the plain model, for eval and saving

    optimizer = torch.optim.Adam(model.parameters(), lr=config["lr"])
    loss_fn = nn.L1Loss()                           # L1 = mean absolute error, the report's metric

    def predict(x):
        """Predictions in real units, in batches, with the plain model."""
        core.eval()
        out = []
        with torch.no_grad():
            for start in range(0, len(x), 8192):
                out.append(core(x[start:start + 8192].to(device)).cpu())
        return torch.cat(out).numpy() * std[SOIL_MOISTURE] + mean[SOIL_MOISTURE]

    evaluated = {}
    if rank == 0:                                   # only process 0 evaluates
        for split in ["val"] + (["test"] if config["final"] else []):
            x, y, last_sm, meta = load_split(config["seq_dir"], split)
            evaluated[split] = (to_tensors(x, y, mean, std)[0], y, last_sm, meta)

    history, best_mae, best_state, best_epoch, waited = [], float("inf"), None, 0, 0
    started = time.time()
    for epoch in range(1, config["epochs"] + 1):
        epoch_started = time.time()
        if sampler is not None:
            sampler.set_epoch(epoch)                # reshuffle which rows each process gets
        model.train()
        total, batches = 0.0, 0
        for xb, yb in loader:
            optimizer.zero_grad()
            loss = loss_fn(model(xb.to(device)), yb.to(device))
            loss.backward()                         # distributed: gradients are averaged here
            optimizer.step()
            total, batches = total + loss.item(), batches + 1
        if rank != 0:
            continue
        val_x, val_y, _, _ = evaluated["val"]
        val_mae = float(np.abs(predict(val_x) - val_y).mean())
        history.append({"epoch": epoch, "train_loss": total / max(batches, 1),
                        "val_mae": val_mae, "seconds": time.time() - epoch_started})
        print(f"epoch {epoch:>3}  train loss {total / max(batches, 1):.4f}  "
              f"val MAE {val_mae:.5f}  {time.time() - epoch_started:.1f}s", flush=True)
        if val_mae < best_mae:
            best_mae, best_epoch, waited = val_mae, epoch, 0
            best_state = {k: v.detach().clone() for k, v in core.state_dict().items()}
        else:
            waited += 1
        # Early stopping only in one process: in a group, every process must
        # run the same number of steps or the others wait forever.
        if not distributed and waited >= config["patience"]:
            break
    total_seconds = time.time() - started

    if distributed:
        import torch.distributed as dist
        dist.destroy_process_group()
    if rank != 0:
        return {}

    core.load_state_dict(best_state)                # score the best epoch, not the last
    metrics = []
    for split, (x, y, last_sm, meta) in evaluated.items():
        metrics += metric_rows("gru", split, predict(x), y, meta)
        metrics += metric_rows("persistence", split, last_sm, y, meta)
    params = dict(config, processes=world_size, device=str(device), train_rows=len(train_data),
                  weights=sum(p.numel() for p in core.parameters()), best_epoch=best_epoch,
                  epochs_run=len(history), total_seconds=round(total_seconds, 1),
                  seconds_per_epoch=round(total_seconds / max(len(history), 1), 2),
                  torch_version=torch.__version__)
    return {"metrics": metrics, "history": history, "params": params}


# ---------------------------------------------------------------------------
# Driver
# ---------------------------------------------------------------------------
def write_results(result: dict, out_dir: str) -> None:
    os.makedirs(out_dir, exist_ok=True)
    with open(os.path.join(out_dir, "metrics.csv"), "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=METRIC_COLUMNS)
        writer.writeheader()
        writer.writerows(result["metrics"])
    with open(os.path.join(out_dir, "history.csv"), "w", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=["epoch", "train_loss", "val_mae", "seconds"])
        writer.writeheader()
        writer.writerows(result["history"])
    with open(os.path.join(out_dir, "params.csv"), "w", newline="") as handle:
        writer = csv.writer(handle)
        writer.writerow(["param", "value"])
        writer.writerows(sorted(result["params"].items()))
    print(f"wrote metrics.csv, history.csv, params.csv to {out_dir}")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("seq_dir", help="Sequences Parquet from build_sequences.py.")
    parser.add_argument("out_dir", help="Where to write the result CSVs.")
    parser.add_argument("--hidden", type=int, default=64)
    parser.add_argument("--epochs", type=int, default=30)
    parser.add_argument("--batch", type=int, default=512)
    parser.add_argument("--lr", type=float, default=1e-3)
    parser.add_argument("--patience", type=int, default=5,
                        help="Stop after this many epochs without a better val MAE "
                             "(one process only).")
    parser.add_argument("--threads", type=int, default=0,
                        help="CPU threads per process. 0 = PyTorch's default (all cores).")
    parser.add_argument("--processes", type=int, default=1,
                        help="More than 1 trains through Spark's TorchDistributor.")
    parser.add_argument("--local-mode", action="store_true",
                        help="With --processes: run them all on the driver machine.")
    parser.add_argument("--final", action="store_true",
                        help="Also score the test split. Use once, at the end.")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    config = {"seq_dir": os.path.abspath(args.seq_dir), "hidden": args.hidden,
              "epochs": args.epochs, "batch": args.batch, "lr": args.lr,
              "patience": args.patience, "threads": args.threads, "final": args.final}

    if args.processes <= 1:
        result = train(config)
    else:
        # Imported here so the one-process path needs no Spark at all.
        from pyspark.ml.torch.distributor import TorchDistributor
        from pyspark.sql import SparkSession

        spark = SparkSession.builder.appName("ismn-train-gru").getOrCreate()
        result = TorchDistributor(num_processes=args.processes, local_mode=args.local_mode,
                                  use_gpu=False).run(train, config)
        spark.stop()

    write_results(result, args.out_dir)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
