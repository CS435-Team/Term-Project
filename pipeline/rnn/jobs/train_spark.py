"""The GRU trained on the Spark cluster: same model and protocol as train.py, with the
gradient of every step computed by several executors at once.

Needs to exist already:
    DATA/rnn_daily/    from export.py
    torch, numpy, pandas and pyarrow in the Python the driver AND every executor run
    (set PYSPARK_PYTHON to an environment that has them; see pipeline/README.md)

    spark-submit pipeline/rnn/jobs/train_spark.py DATA RUNS [--horizons 1 3 7]
                 [--processes 4] [--threads 1] [--name gru_spark]
                 [train.py's options: --seq-len --hidden --layers --dropout --epochs
                  --patience --batch --lr --loss --weight-decay --no-static --no-refit --seed]

Writes, per horizon H:
    RUNS/h<H>/                     model.pt, model_final.pt, log.csv, summary.json and
                                   gru_predictions_h<H>/: the layout train.py and predict.py
                                   write, so report.py and compare.py read it unchanged
    DATA/<name>_predictions_h<H>/  the same predictions on HDFS with model = <name>, for
                                   scripts/evaluate.py (EVAL_SETS="baseline rf gru_spark")

How it works (synchronous data-parallel SGD):
    - Spark's TorchDistributor starts --processes copies of train_on_workers(), one per
      executor slot, as one barrier stage, and connects them (PyTorch's "gloo" backend, CPU).
    - Every process holds the whole daily table and the same model, built from the same seed.
    - Each step, the batch of --batch samples is cut into equal shares, one per process.
      Each computes the gradient on its share; DistributedDataParallel averages the
      gradients across processes, and every process then takes the same optimizer step.
      The mean of the shares' gradients IS the gradient of the whole batch, so this is the
      optimizer train.py runs, with the per-step work split --processes ways.
    - Process 0 scores validation after each epoch, decides when to stop, and tells the rest.
    - The refit on training + validation rows runs the same way for the epoch count that won.
    - Process 0 returns the two checkpoints to the driver, which writes them and predicts.

What can differ from train.py's result: the samples are shuffled with a different random
stream, dropout draws differ per process, and float sums happen in a different order. The
numbers will be close, not identical. With --processes 1 it is train.py's algorithm on
one executor: the baseline to time the others against.

The table is sent to each process with the function (about 100 MB for 800,000 rows), not
read from HDFS there: the training processes are plain Python, with no Spark session.
"""
import argparse
import csv
import json
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))                       # data.py, model.py, train.py, predict.py
sys.path.insert(0, str(HERE.parents[1] / "jobs"))   # pipeline/jobs/common.py

from common import start_spark, stop_if_missing, stop_if_present    # noqa: E402

# What the training processes need from the daily table.
COLUMNS = ["network", "station", "date", "station_group", "climate_kg",
           "sm_mean", "ts_mean", "ta_mean", "p_sum", "sd_mean", "sweq_mean",
           "latitude", "longitude", "elevation", "clay_fraction", "sand_fraction", "silt_fraction"]
SHIPPED = ["data.py", "model.py", "train.py"]       # sent to the executors as text


def train_on_workers(sources, table, config):
    """Runs once in every training process. Returns the checkpoints from process 0, None
    from the others. Everything it needs comes in through its arguments: the executors may
    not see the code folder, so the three modules arrive as text and are written to a
    temporary folder first."""
    import argparse as _argparse
    import copy
    import os
    import sys as _sys
    import tempfile
    import time as _time

    folder = tempfile.mkdtemp(prefix="gru_spark_")
    for name, text in sources.items():
        with open(os.path.join(folder, name), "w") as f:
            f.write(text)
    _sys.path.insert(0, folder)

    import numpy as np
    import torch
    import torch.distributed as dist
    from torch import nn
    from torch.nn.parallel import DistributedDataParallel

    from data import Panel
    from model import predict
    from train import LOSSES, new_model

    args = _argparse.Namespace(**config)
    torch.set_num_threads(args.threads)             # an executor core is all this process has
    dist.init_process_group("gloo")                 # TorchDistributor has set the addresses and ranks
    rank, world = dist.get_rank(), dist.get_world_size()
    device, loss_fn = torch.device("cpu"), LOSSES[args.loss]
    share = max(1, args.batch // world)             # samples per process per step
    per_step = share * world                        # the batch size the optimizer sees

    panel = Panel(table)
    if args.no_static:
        panel.static = panel.static[:, :0]
    samples = panel.samples(args.horizon, args.seq_len)
    train, val = samples[samples["cell"] == "train"], samples[samples["cell"] == "val"]
    val_truth = panel.sm[val["s"].to_numpy(), val["t"].to_numpy()]
    val_anchor = panel.sm[val["s"].to_numpy(), val["t"].to_numpy() - args.horizon]
    persistence_mae = float(np.abs(val_anchor - val_truth).mean())
    train_s, train_t = train["s"].to_numpy(), train["t"].to_numpy()
    label_scale = float(np.std(panel.sm[train_s, train_t] - panel.sm[train_s, train_t - args.horizon]))

    def start():
        """A fresh model, the same on every process, wrapped so gradients are averaged."""
        model, optimizer = new_model(panel, args, device, label_scale)     # seeds torch with args.seed
        torch.manual_seed(args.seed + 7919 * (rank + 1))                   # dropout differs per process
        return model, DistributedDataParallel(model), optimizer

    def run_epoch(shared, optimizer, rows, epoch):
        """One pass. Every process shuffles identically, then takes its own share of each
        batch. The tail is filled by wrapping round, so all processes take the same number
        of steps (a process that stopped early would leave the others waiting)."""
        shared.train()
        s, t = rows["s"].to_numpy(), rows["t"].to_numpy()
        order = np.random.default_rng([args.seed, epoch]).permutation(len(s))
        steps = -(-len(order) // per_step)
        mine = np.resize(order, steps * per_step).reshape(steps, world, share)[:, rank]
        total = torch.zeros(2)                      # summed loss, samples
        for pick in mine:
            window, static, label, _ = panel.batch(s[pick], t[pick], args.horizon, args.seq_len)
            window, static, label = (torch.from_numpy(a) for a in (window, static, label))
            optimizer.zero_grad()
            loss = loss_fn(shared(window, static), label / label_scale)
            loss.backward()                         # gradients are averaged across processes here
            nn.utils.clip_grad_norm_(shared.parameters(), 1.0)
            optimizer.step()
            total += torch.tensor([loss.item() * len(pick), float(len(pick))])
        dist.all_reduce(total)                      # the loss over every process's share
        return float(total[0] / total[1])

    def checkpoint(model, **facts):
        state = {key: value.detach().cpu().clone() for key, value in model.state_dict().items()}
        return dict(state=state, stats=panel.stats, config=config, **facts)

    # 1. Training stations only; process 0's validation MAE picks the epoch.
    model, shared, optimizer = start()
    best_mae, best_epoch, best_state, log = float("inf"), 0, None, []
    for epoch in range(1, args.epochs + 1):
        started = _time.perf_counter()
        loss = run_epoch(shared, optimizer, train, epoch)
        stop = torch.zeros(1)
        if rank == 0:
            mae = float(np.abs(predict(model, panel, val, args.horizon, args.seq_len, device) - val_truth).mean())
            log.append([epoch, f"{loss:.6f}", f"{mae:.5f}", f"{_time.perf_counter() - started:.1f}"])
            print(f"  h{args.horizon} epoch {epoch}: train loss {loss:.6f}  val MAE {mae:.5f}", flush=True)
            if mae < best_mae:
                best_mae, best_epoch, best_state = mae, epoch, copy.deepcopy(model.state_dict())
            elif epoch - best_epoch >= args.patience:
                stop[0] = 1
        dist.broadcast(stop, 0)                     # everyone stops on process 0's word
        if stop.item():
            break
    epochs_kept = torch.tensor([best_epoch])
    dist.broadcast(epochs_kept, 0)                  # the refit needs it on every process
    result = None
    if rank == 0:
        model.load_state_dict(best_state)
        result = dict(model=checkpoint(model, epoch=best_epoch, val_mae=best_mae), final=None, log=log,
                      summary=dict(config, processes=world, samples_per_process_per_step=share,
                                   training_samples=len(train), validation_samples=len(val),
                                   best_epoch=best_epoch, val_mae=best_mae,
                                   persistence_val_mae=persistence_mae, label_scale=label_scale,
                                   skill_vs_persistence=1 - best_mae / persistence_mae,
                                   refit=not args.no_refit))

    # 2. Same recipe on training + validation rows, for the epoch count that won.
    if not args.no_refit:
        both = samples[samples["cell"].isin(["train", "val"])]
        model, shared, optimizer = start()
        for epoch in range(1, int(epochs_kept.item()) + 1):
            run_epoch(shared, optimizer, both, epoch)
        if rank == 0:
            result["final"] = checkpoint(model, epoch=best_epoch, refit_samples=len(both))
    dist.destroy_process_group()
    return result


def main():
    from train import add_training_options      # needs torch, like the rest of this job
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    parser.add_argument("data")
    parser.add_argument("runs")
    parser.add_argument("--horizons", type=int, nargs="+", default=[1, 3, 7], choices=(1, 3, 7))
    parser.add_argument("--processes", type=int, default=4,
                        help="training processes; each needs a free executor slot at the same time")
    parser.add_argument("--threads", type=int, default=1, help="torch threads per process (the executor's cores)")
    parser.add_argument("--name", default="gru_spark", help="the model name in the prediction tables")
    add_training_options(parser)
    args = parser.parse_args()
    data, runs = args.data.rstrip("/"), Path(args.runs)

    import pandas as pd
    import torch
    from pyspark.ml.torch.distributor import TorchDistributor
    from pyspark.sql import functions as F

    from predict import predict_table

    spark = start_spark(f"ismn-{args.name}")
    stop_if_missing(spark, [f"{data}/rnn_daily"])
    stop_if_present(spark, [f"{data}/{args.name}_predictions_h{h}" for h in args.horizons])
    existing = [str(runs / f"h{h}") for h in args.horizons if (runs / f"h{h}").exists()]
    if existing:
        raise SystemExit("output already exists (remove it to redo):\n  " + "\n  ".join(existing))
    if spark.conf.get("spark.dynamicAllocation.enabled", "false") == "true":
        raise SystemExit("turn dynamic allocation off: the training stage needs all its executors at once")

    # The whole daily table, once, on the driver: small strings as categories so it ships compactly.
    table = spark.read.parquet(f"{data}/rnn_daily").select(*COLUMNS).toPandas()
    table["date"] = pd.to_datetime(table["date"])
    for name in ("network", "station", "station_group", "climate_kg"):
        table[name] = table[name].astype("category")
    sources = {name: (HERE / name).read_text() for name in SHIPPED}
    print(f"{len(table)} station-days, {table['station'].nunique()} stations, "
          f"{table.memory_usage(deep=True).sum() / 1e6:.0f} MB to each of {args.processes} processes", flush=True)

    settings = {key: value for key, value in vars(args).items() if key not in ("data", "runs", "horizons", "name")}
    for horizon in args.horizons:
        config = dict(settings, horizon=horizon)
        started = time.perf_counter()
        result = TorchDistributor(num_processes=args.processes, local_mode=False, use_gpu=False).run(
            train_on_workers, sources, table, config)
        seconds = round(time.perf_counter() - started, 1)

        out = runs / f"h{horizon}"
        out.mkdir(parents=True, exist_ok=False)
        torch.save(result["model"], out / "model.pt")
        if result["final"] is not None:
            torch.save(result["final"], out / "model_final.pt")
        with open(out / "log.csv", "w", newline="") as f:
            csv.writer(f).writerows([["epoch", "train_loss", "val_mae", "seconds"], *result["log"]])
        summary = dict(result["summary"], training_seconds=seconds, trained_on="spark executors, cpu")
        (out / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
        print(f"h{horizon}: best epoch {summary['best_epoch']}, val MAE {summary['val_mae']:.5f} "
              f"({summary['skill_vs_persistence']:+.1%} vs persistence), {seconds} s on "
              f"{args.processes} processes", flush=True)

        # Predict on the driver, then write both copies: the run folder's and HDFS's.
        predictions = predict_table(table, out, horizon, torch.device("cpu"), model_name=args.name)
        for name in ("network", "station", "station_group", "climate_kg"):
            predictions[name] = predictions[name].astype(object)       # plain strings again
        (out / f"gru_predictions_h{horizon}").mkdir()
        predictions.to_parquet(out / f"gru_predictions_h{horizon}" / "part-0.parquet", index=False)
        (spark.createDataFrame(predictions)
         .withColumn("date", F.col("date").cast("date"))
         .withColumn("horizon", F.col("horizon").cast("int"))
         .withColumn("sm_mean", F.col("sm_mean").cast("double"))
         .withColumn("pred", F.col("pred").cast("double"))
         .coalesce(1).write.mode("errorifexists").partitionBy("model")
         .parquet(f"{data}/{args.name}_predictions_h{horizon}"))
        print(predictions.groupby("cell").size().to_string(), flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
