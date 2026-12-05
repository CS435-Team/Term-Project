"""GRU data (GPU box, no Spark): the exported daily table as arrays, and windows cut from them.

A sample is (station s, target day t) at horizon H with window length L:
    window   days t-H-L+1 .. t-H   everything known when the forecast is made
    anchor   sm[s, t-H]            the newest known moisture (what persistence predicts)
    label    sm[s, t] - anchor     the change; the model's output is added back to the anchor
A sample exists when sm[s, t] and the anchor both exist. A missing day inside the window
stays as zeros with a "missing" flag, so no sample is lost to a gap.

Same split as the rest of the project: station_group from splits/stations.json, time_group
from the TARGET day, the gap week dropped.
"""
import numpy as np
import pandas as pd

DYNAMIC = ["sm_mean", "ts_mean", "ta_mean", "p_sum", "sd_mean", "sweq_mean"]
STATIC = ["latitude", "longitude", "elevation", "clay_fraction", "sand_fraction", "silt_fraction"]
GAP_START, TEST_START = np.datetime64("2025-12-25"), np.datetime64("2026-01-01")
CELLS = {("train", "train"): "train", ("val", "train"): "val", ("train", "test"): "T1_future",
         ("test", "train"): "T2_new_stations", ("test", "test"): "T3_both"}
SEASON = {12: "DJF", 1: "DJF", 2: "DJF", 3: "MAM", 4: "MAM", 5: "MAM",
          6: "JJA", 7: "JJA", 8: "JJA", 9: "SON", 10: "SON", 11: "SON"}


class Panel:
    """values[station, day, variable] with NaN where there is no reading, plus model inputs.

    path: the rnn_daily/ folder, or that table as a pandas frame.
    stats: normalization means and stds. None when training (computed from training
    stations before the gap week); the checkpoint's when predicting.
    """

    def __init__(self, path, stats=None):
        # `path` may also be the table itself, as a pandas frame (train_spark.py passes one).
        df = path.copy() if isinstance(path, pd.DataFrame) else pd.read_parquet(path)
        df["date"] = pd.to_datetime(df["date"])
        self.days = pd.date_range(df["date"].min(), df["date"].max(), freq="D")
        self.stations = (df.drop_duplicates(["network", "station"])
                         .sort_values(["network", "station"]).reset_index(drop=True)
                         [["network", "station", "station_group", "climate_kg", *STATIC]])
        row = {key: i for i, key in enumerate(zip(self.stations["network"], self.stations["station"]))}
        s = np.array([row[key] for key in zip(df["network"], df["station"])])
        t = (df["date"] - self.days[0]).dt.days.to_numpy()

        self.values = np.full((len(self.stations), len(self.days), len(DYNAMIC)), np.nan, np.float32)
        self.values[s, t] = df[DYNAMIC].to_numpy(np.float32)
        self.sm = self.values[..., 0]
        # The model works in 32-bit floats, but the target written beside each prediction
        # must be the exact 64-bit value: the Spark scoring job refuses models whose targets
        # differ, and a 32-bit copy differs in the 9th decimal.
        self.sm_exact = np.full(self.sm.shape, np.nan, np.float64)
        self.sm_exact[s, t] = df["sm_mean"].to_numpy(np.float64)
        static = self.stations[STATIC].to_numpy(np.float32)

        if stats is None:
            fit = self.values[(self.stations["station_group"] == "train").to_numpy()]
            fit = fit[:, self.days.to_numpy() < GAP_START]
            train_static = static[(self.stations["station_group"] == "train").to_numpy()]
            stats = dict(mean=np.nanmean(fit, axis=(0, 1)), std=np.nanstd(fit, axis=(0, 1)) + 1e-6,
                         static_mean=np.nanmean(train_static, axis=0),
                         static_std=np.nanstd(train_static, axis=0) + 1e-6)
            # A variable no training station measures: scale it by 1 around 0, not by NaN.
            stats = {k: np.nan_to_num(v, nan=1.0 if k.endswith("std") else 0.0) for k, v in stats.items()}
        self.stats = stats

        missing = np.isnan(self.values)
        scaled = np.where(missing, 0.0, (self.values - stats["mean"]) / stats["std"])
        angle = 2 * np.pi * self.days.dayofyear.to_numpy() / 365.25
        season = np.broadcast_to(np.stack([np.sin(angle), np.cos(angle)], axis=-1),
                                 (len(self.stations), len(self.days), 2))
        # Per day: 6 scaled values, 6 missing flags, day of year as sin and cos.
        self.features = np.concatenate([scaled, missing, season], axis=-1).astype(np.float32)
        self.static = np.nan_to_num((static - stats["static_mean"]) / stats["static_std"]).astype(np.float32)

    def samples(self, horizon, seq_len):
        """Every usable (station, target day), with its evaluation group. A pandas table."""
        first = seq_len + horizon - 1               # earliest target day with a full window
        usable = ~np.isnan(self.sm[:, first:]) & ~np.isnan(self.sm[:, first - horizon:-horizon])
        s, t = np.nonzero(usable)
        t = t + first
        target_day = self.days.to_numpy()[t]
        time_group = np.where(target_day >= TEST_START, "test", np.where(target_day >= GAP_START, "gap", "train"))
        station_group = self.stations["station_group"].to_numpy()[s]
        cell = np.array([CELLS.get(pair) for pair in zip(station_group, time_group)], dtype=object)
        keep = cell != None                         # noqa: E711  drops the gap week
        return pd.DataFrame(dict(s=s[keep], t=t[keep], cell=cell[keep],
                                 station_group=station_group[keep], time_group=time_group[keep]))

    def batch(self, s, t, horizon, seq_len):
        """Arrays for the given samples: window (B, L, F), static (B, K), label (B,), anchor (B,)."""
        last = t - horizon
        days = (last - seq_len + 1)[:, None] + np.arange(seq_len)
        anchor = self.sm[s, last]
        return self.features[s[:, None], days], self.static[s], self.sm[s, t] - anchor, anchor

    def describe(self, samples):
        """The identifying columns scripts/evaluate.py needs for each sample."""
        stations = self.stations.iloc[samples["s"].to_numpy()].reset_index(drop=True)
        dates = self.days[samples["t"].to_numpy()]
        return pd.DataFrame(dict(
            network=stations["network"], station=stations["station"], date=dates.date,
            season=[SEASON[m] for m in dates.month], climate_kg=stations["climate_kg"],
            station_group=samples["station_group"].to_numpy(), time_group=samples["time_group"].to_numpy(),
            sm_mean=self.sm_exact[samples["s"].to_numpy(), samples["t"].to_numpy()],
            cell=samples["cell"].to_numpy()))
