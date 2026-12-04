"""The GRU forecaster (GPU box)."""
import numpy as np
import torch
from torch import nn


class Forecaster(nn.Module):
    """A GRU reads the window. Its last hidden state, joined with the station attributes,
    goes through a small head that outputs the CHANGE in moisture from the anchor day.
    The change is in units of `label_scale` (the spread of the training changes), so the
    target is of order 1, like the inputs.

    The last layer starts at zero, so an untrained model predicts "no change": exactly
    persistence, for any station. Otherwise a station the model never trained on keeps
    whatever offset the random starting weights give its attributes, and that offset is
    several times a typical day's change.

    GRU step:  r = sigmoid(W_r [h, x]),  z = sigmoid(W_z [h, x]),
               n = tanh(W_n [r * h, x]),  h' = (1 - z) * n + z * h
    """

    def __init__(self, n_features, n_static, hidden=64, layers=1, dropout=0.0, label_scale=1.0):
        super().__init__()
        # A buffer: saved in the checkpoint with the weights.
        self.register_buffer("label_scale", torch.tensor(float(label_scale)))
        # PyTorch applies a GRU's own dropout between layers only, so one layer gets none.
        # Hence dropout on the GRU's final state as well, and inside the head.
        self.gru = nn.GRU(n_features, hidden, num_layers=layers, batch_first=True,
                          dropout=dropout if layers > 1 else 0.0)
        self.state_dropout = nn.Dropout(dropout)
        self.head = nn.Sequential(nn.Linear(hidden + n_static, hidden), nn.ReLU(),
                                  nn.Dropout(dropout), nn.Linear(hidden, 1))
        nn.init.zeros_(self.head[-1].weight)
        nn.init.zeros_(self.head[-1].bias)

    def forward(self, window, static):
        _, h = self.gru(window)                     # h: (layers, B, hidden)
        return self.head(torch.cat([self.state_dropout(h[-1]), static], dim=1)).squeeze(1)


def predict(model, panel, samples, horizon, seq_len, device, batch_size=4096):
    """Predicted moisture (anchor + predicted change) for every sample, as a numpy array."""
    model.eval()
    scale = float(model.label_scale)
    s, t = samples["s"].to_numpy(), samples["t"].to_numpy()
    out = []
    with torch.no_grad():
        for i in range(0, len(s), batch_size):
            window, static, _, anchor = panel.batch(s[i:i + batch_size], t[i:i + batch_size], horizon, seq_len)
            change = model(torch.from_numpy(window).to(device), torch.from_numpy(static).to(device))
            out.append(anchor + scale * change.cpu().numpy())
    return np.concatenate(out) if out else np.empty(0, np.float32)
