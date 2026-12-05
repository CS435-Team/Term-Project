"""GRU step 3 (GPU box): predictions in the layout scripts/evaluate.py reads.

Needs to exist already:
    DATA                 the rnn_daily/ folder from export.py
    RUNS/h<H>/model.pt   from train.py

    python jobs/predict.py DATA RUNS --horizon 1 [--device cuda]

Uses model.pt for validation rows and model_final.pt for the test groups (model.pt if
there was no refit). Writes RUNS/h<H>/gru_predictions_h<H>/part-0.parquet with the same
columns as the baselines' prediction tables and model = "gru". That folder goes into HDFS
beside the other models' predictions, for scripts/evaluate.py.
"""
import argparse
from pathlib import Path

import numpy as np
import pandas as pd
import torch

from data import Panel
from model import Forecaster, predict


def load(path, device):
    checkpoint = torch.load(path, map_location=device, weights_only=False)   # holds numpy stats
    config = checkpoint["config"]
    panel_shape = checkpoint["state"]["gru.weight_ih_l0"].shape[1], checkpoint["state"]["head.0.weight"].shape[1]
    model = Forecaster(panel_shape[0], panel_shape[1] - config["hidden"], config["hidden"],
                       config["layers"], config["dropout"]).to(device)
    model.load_state_dict(checkpoint["state"])
    return model, checkpoint


def predict_table(data, run, horizon, device, model_name="gru"):
    """Predictions for validation and the test groups from the checkpoints in `run`.
    data: the rnn_daily/ folder, or that table as a pandas frame."""
    model, checkpoint = load(run / "model.pt", device)
    seq_len = checkpoint["config"]["seq_len"]
    panel = Panel(data, stats=checkpoint["stats"])
    if checkpoint["config"].get("no_static"):
        panel.static = panel.static[:, :0]
    samples = panel.samples(horizon, seq_len)
    val = samples[samples["cell"] == "val"]
    test = samples[~samples["cell"].isin(["train", "val"])]

    final = run / "model_final.pt"
    test_model = load(final, device)[0] if final.exists() else model
    parts = []
    for rows, forecaster in ((val, model), (test, test_model)):
        table = panel.describe(rows)
        table["pred"] = predict(forecaster, panel, rows, horizon, seq_len, device).astype(np.float64)
        parts.append(table)
    predictions = pd.concat(parts, ignore_index=True)
    predictions["model"] = model_name
    predictions["horizon"] = np.int32(horizon)
    return predictions


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("data")
    ap.add_argument("runs")
    ap.add_argument("--horizon", type=int, required=True, choices=(1, 3, 7))
    ap.add_argument("--device", default="cuda" if torch.cuda.is_available() else "cpu")
    args = ap.parse_args()
    run = Path(args.runs) / f"h{args.horizon}"
    predictions = predict_table(args.data, run, args.horizon, torch.device(args.device))

    out = run / f"gru_predictions_h{args.horizon}"
    out.mkdir(exist_ok=False)
    predictions.to_parquet(out / "part-0.parquet", index=False)
    print(predictions.groupby("cell").size().to_string())
    print("wrote", out)


if __name__ == "__main__":
    main()
