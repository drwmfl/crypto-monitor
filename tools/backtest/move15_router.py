"""Router-era signals (outcomes.pkl): prior 15m / 60m move in signal direction from cached 1m bars, by type."""
import glob
import json
import os
import sys

import numpy as np
import pandas as pd

pd.set_option("display.width", 250)
D = sys.argv[1]
df = pd.read_pickle(os.path.join(D, "outcomes.pkl"))
df = df[df["r60"].notna()].copy()
need = set(df["symbol"])
bars = {}
for path in glob.glob(os.path.join(D, "klines", "*.json")):
    symbol = os.path.basename(path).rsplit("_", 1)[0]
    if symbol not in need:
        continue
    try:
        data = json.load(open(path, encoding="utf-8"))
    except Exception:
        continue
    store = bars.setdefault(symbol, {})
    for t, o, h, l, c, qv in data:
        store[int(t)] = (o, c)


def prior_move(row, minutes):
    store = bars.get(row.symbol, {})
    m0 = int(row.ts.timestamp() // 60) * 60000
    start = store.get(m0 - minutes * 60000)
    # price at signal: entry proxy = open of next minute
    end = store.get(m0 + 60000)
    if not start or not end:
        return np.nan
    move = (end[0] / start[0] - 1) * 100
    return move if row.dir == "up" else -move


df["p15"] = [prior_move(r, 15) for r in df.itertuples()]
df["p60"] = [prior_move(r, 60) for r in df.itertuples()]
bj = df["ts"].dt.tz_convert("Asia/Shanghai")
crash = (bj >= pd.Timestamp("2026-12-05 05:30", tz="Asia/Shanghai")) & (bj < pd.Timestamp("2026-12-05 08:30", tz="Asia/Shanghai"))
df = df[~crash]
df["cat"] = df["source"].str[:4] + "|" + df["family"] + "|" + df["dir"]
df.to_pickle(os.path.join(D, "outcomes_p15.pkl"))
print("p15 coverage:", df["p15"].notna().mean().round(3))


def ev(g):
    return ((g.run10 == 1) * 10 - (g.run10 == -1) * 5 + (g.run10 == 0) * g.r240.fillna(0)).mean() - 0.1


def agg(g):
    return pd.Series({"n": len(g), "win3": (g.w3 == 1).mean() * 100, "loss3": (g.w3 == -1).mean() * 100,
                      "r60": g.r60.clip(-15, 15).mean(), "EV105": ev(g)})


cats = ["lega|strong_direct_alert|up", "disc|T1|up", "disc|T2_high|up", "disc|T2_low|up", "lega|startup_alert|up",
        "lega|actionable_alert|up", "disc|T1|down", "lega|strong_direct_alert|down"]
cand = df[~df["base_reason"].isin(["legacy_window_filtered", "instrument_blocked"])]
for c in cats:
    g = cand[cand["cat"] == c].copy()
    g["b"] = pd.cut(g["p15"], [-100, 4, 6, 8, 12, 1000])
    r = g.groupby("b", observed=True).apply(agg, include_groups=False)
    print(f"\n=== {c} (all routed candidates) by prior 15m move ===")
    print(r[r["n"] >= 20].round(2).to_string())
