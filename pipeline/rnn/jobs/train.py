"""GRU step 2 (GPU box): train one horizon.

Needs to exist already:
    DATA   the rnn_daily/ folder from export.py, copied to this machine

    python jobs/train.py DATA RUNS --horizon 1 [--seq-len 30] [--hidden 64] [--layers 1]
                        [--epochs 40] [--patience 6] [--batch 512] [--lr 1e-3]
                        [--loss huber] [--dropout 0] [--weight-decay 0] [--no-static]
                        [--no-refit] [--seed 435] [--device cuda]

    RUNS   output folder; this horizon goes in RUNS/h<H>/ (must not exist yet)

Same protocol as the other models:
    1. fit on training stations, keep the epoch with the best validation MAE   -> model.pt
    2. unless --no-refit: start again on training + validation rows,
       for that many epochs                                                    -> model_final.pt
predict.py uses model.pt for validation rows and model_final.pt for the test groups.

Writes RUNS/h<H>/: model.pt, model_final.pt, log.csv (one row per epoch), summary.json.
"""
import argparse
import copy
import csv
import json
import time
from pathlib import Path

import numpy as np
import torch
from torch import nn

from data import Panel
from model import Forecaster, predict

# The loss is on the change divided by label_scale, so Huber's delta of 1 is one typical change.
LOSSES = {"huber": nn.HuberLoss(delta=1.0), "mae": nn.L1Loss(), "mse": nn.MSELoss()}


def train_epoch(model, optimizer, loss_fn, panel, samples, args, rng, device):
    model.train()
    s, t = samples["s"].to_numpy(), samples["t"].to_numpy()
    order = rng.permutation(len(s))
    total = 0.0
    for i in range(0, len(order), args.batch):
        pick = order[i:i + args.batch]
        window, static, label, _ = panel.batch(s[pick], t[pick], args.horizon, args.seq_len)
        window, static, label = (torch.from_numpy(a).to(device) for a in (window, static, label))
        optimizer.zero_grad()
        loss = loss_fn(model(window, static), label / model.label_scale)
        loss.backward()
        nn.utils.clip_grad_norm_(model.parameters(), 1.0)       # GRUs can spike on a bad batch
        optimizer.step()
        total += loss.item() * len(pick)
    return total / len(order)


def new_model(panel, args, device, label_scale):
    torch.manual_seed(args.seed)
    model = Forecaster(panel.features.shape[-1], panel.static.shape[-1],
                       args.hidden, args.layers, args.dropout, label_scale).to(device)
    # AdamW shrinks every weight a little each step (weight decay). With 0 it is plain Adam.
    return model, torch.optim.AdamW(model.parameters(), lr=args.lr, weight_decay=args.weight_decay)


def save(path, model, panel, args, **facts):
    torch.save(dict(state=model.state_dict(), stats=panel.stats, config=vars(args), **facts), path)


def add_training_options(ap):
    """The model and optimizer settings. train_spark.py takes the same ones."""
    ap.add_argument("--seq-len", type=int, default=30)
    ap.add_argument("--hidden", type=int, default=64)
    ap.add_argument("--layers", type=int, default=1)
    ap.add_argument("--dropout", type=float, default=0.0)
    ap.add_argument("--epochs", type=int, default=40)
    ap.add_argument("--patience", type=int, default=6, help="epochs without a better validation MAE")
    ap.add_argument("--batch", type=int, default=512)
    ap.add_argument("--lr", type=float, default=1e-3)
    ap.add_argument("--loss", choices=sorted(LOSSES), default="huber")
    ap.add_argument("--weight-decay", type=float, default=0.0, help="pull weights toward zero (try 1e-4 to 1e-2)")
    ap.add_argument("--no-static", action="store_true", help="leave out the station attributes")
    ap.add_argument("--no-refit", action="store_true")
    ap.add_argument("--seed", type=int, default=435)


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("data")
    ap.add_argument("runs")
    ap.add_argument("--horizon", type=int, required=True, choices=(1, 3, 7))
    add_training_options(ap)
    ap.add_argument("--device", default="cuda" if torch.cuda.is_available() else "cpu")
    args = ap.parse_args()
    out = Path(args.runs) / f"h{args.horizon}"
    out.mkdir(parents=True, exist_ok=False)
    device, loss_fn = torch.device(args.device), LOSSES[args.loss]

    panel = Panel(args.data)
    if args.no_static:
        panel.static = panel.static[:, :0]          # zero columns: the head sees the GRU state only
    samples = panel.samples(args.horizon, args.seq_len)
    train, val = samples[samples["cell"] == "train"], samples[samples["cell"] == "val"]
    val_truth = panel.sm[val["s"].to_numpy(), val["t"].to_numpy()]
    val_anchor = panel.sm[val["s"].to_numpy(), val["t"].to_numpy() - args.horizon]
    persistence_mae = float(np.abs(val_anchor - val_truth).mean())
    # The spread of the training changes: the unit the model predicts in.
    train_s, train_t = train["s"].to_numpy(), train["t"].to_numpy()
    label_scale = float(np.std(panel.sm[train_s, train_t] - panel.sm[train_s, train_t - args.horizon]))
    print(f"h{args.horizon}: {len(train)} training samples, {len(val)} validation, device {device}; "
          f"persistence validation MAE {persistence_mae:.5f}; label scale {label_scale:.5f}")

    # 1. Training stations only; validation MAE picks the epoch.
    model, optimizer = new_model(panel, args, device, label_scale)
    rng = np.random.default_rng(args.seed)
    start_mae = float(np.abs(predict(model, panel, val, args.horizon, args.seq_len, device) - val_truth).mean())
    print(f"  before training: val MAE {start_mae:.5f} (should equal persistence)", flush=True)
    best_mae, best_epoch, best_state, log = float("inf"), 0, None, []
    for epoch in range(1, args.epochs + 1):
        started = time.perf_counter()
        loss = train_epoch(model, optimizer, loss_fn, panel, train, args, rng, device)
        mae = float(np.abs(predict(model, panel, val, args.horizon, args.seq_len, device) - val_truth).mean())
        log.append([epoch, f"{loss:.6f}", f"{mae:.5f}", f"{time.perf_counter() - started:.1f}"])
        print(f"  epoch {epoch}: train loss {loss:.6f}  val MAE {mae:.5f}", flush=True)
        if mae < best_mae:
            best_mae, best_epoch, best_state = mae, epoch, copy.deepcopy(model.state_dict())
        elif epoch - best_epoch >= args.patience:
            break
    model.load_state_dict(best_state)
    save(out / "model.pt", model, panel, args, epoch=best_epoch, val_mae=best_mae)

    # 2. Same recipe on training + validation rows, for the epoch count that won.
    #    Normalization stays as fitted on training stations.
    if not args.no_refit:
        both = samples[samples["cell"].isin(["train", "val"])]
        model, optimizer = new_model(panel, args, device, label_scale)
        rng = np.random.default_rng(args.seed)
        for _ in range(best_epoch):
            train_epoch(model, optimizer, loss_fn, panel, both, args, rng, device)
        save(out / "model_final.pt", model, panel, args, epoch=best_epoch, refit_samples=len(both))

    with open(out / "log.csv", "w", newline="") as f:
        csv.writer(f).writerows([["epoch", "train_loss", "val_mae", "seconds"], *log])
    summary = dict(vars(args), training_samples=len(train), validation_samples=len(val),
                   best_epoch=best_epoch, val_mae=best_mae, persistence_val_mae=persistence_mae,
                   label_scale=label_scale,
                   skill_vs_persistence=1 - best_mae / persistence_mae, refit=not args.no_refit)
    (out / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    print(f"best epoch {best_epoch}: val MAE {best_mae:.5f} "
          f"({summary['skill_vs_persistence']:+.1%} vs persistence) -> {out}")


if __name__ == "__main__":
    main()
