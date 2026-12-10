"""Replay the recorded router inputs (2026-11-17 .. 12-10) through the PushRouter code with a given config.

python replay_router.py <bt_dir> <config.json> <backend_dir>
Inputs come from outcomes.pkl (one row per recorded verdict). Price = close of the signal minute; the 15-minute
reference = open of the candle 15 minutes earlier (as the realtime watcher provides it).
"""
import glob
import json
import os
import sys
import tempfile
from unittest.mock import patch

import numpy as np
import pandas as pd

D, CONFIG, BACKEND = sys.argv[1], sys.argv[2], sys.argv[3]
sys.path.insert(0, BACKEND)
from alerts.push_router import PushRouter  # noqa: E402

df = pd.read_pickle(os.path.join(D, "outcomes.pkl"))
df = df[df["r60"].notna() & ~df["base_reason"].isin(["legacy_window_filtered", "instrument_blocked"])]
df = df[~df["base_reason"].str.startswith("market_burst")]  # crash-hour digest rows replay as their base type below
df = df.sort_values("ts").reset_index(drop=True)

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

cfg = json.load(open(CONFIG, encoding="utf-8"))["push_router"]
cfg = dict(cfg, runtime_dir=tempfile.mkdtemp(), burst=dict(cfg.get("burst", {}), enabled=False))
router = PushRouter(cfg)
current = {}
router.feature_provider = lambda symbol, direction: dict(current)

out = []
for r in df.itertuples():
    m0 = int(r.ts.timestamp() // 60) * 60000
    store = bars.get(r.symbol, {})
    sig = store.get(m0)
    ref = store.get(m0 - 15 * 60000)
    price = sig[1] if sig else None
    current.clear()
    for k in ("vol5x", "qv24"):
        v = getattr(r, k)
        if v is not None and not (isinstance(v, float) and np.isnan(v)):
            current[k] = float(v)
    if r.speed is not None and not np.isnan(r.speed):
        current["speed_min"] = int(r.speed)
    if ref:
        current["ref_price_15m"] = ref[0]
    with patch("time.time", return_value=r.ts.timestamp()):
        if r.source == "discovery":
            runup = r.runup if not np.isnan(r.runup) else 0.0
            sign = 1 if r.dir == "up" else -1
            row = {"symbol": r.symbol, "direction": r.dir, "price": price,
                   "kind": "upgrade" if r.family == "upgrade" else "new",
                   "triggers": ["T1"] if r.family == "T1" else ["T2"],
                   "runup_pct": sign * (runup if r.family != "T2_high" else max(runup, 10.0))}
            route = router.route_discovery(row)
        else:
            route = router.route_legacy(symbol=r.symbol, direction=r.dir, alert_type=r.family, window="1m",
                                        price=price)
    out.append((route.send, route.reason, route.features.get("move15_pct")))

df["new_send"] = [o[0] for o in out]
df["new_reason"] = [o[1].split(":")[0] for o in out]
df["move15"] = [o[2] for o in out]
bj = df["ts"].dt.tz_convert("Asia/Shanghai")
crash = (bj >= pd.Timestamp("2026-12-05 05:30", tz="Asia/Shanghai")) & (bj < pd.Timestamp("2026-12-05 08:30", tz="Asia/Shanghai"))
df["cat"] = df["source"].str[:4] + "|" + df["family"] + "|" + df["dir"]


def ev(g):
    return ((g.run10 == 1) * 10 - (g.run10 == -1) * 5 + (g.run10 == 0) * g.r240.fillna(0)).mean() - 0.1


def summary(g, days=23.0):
    return f"n={len(g)} per_day={len(g)/days:.1f} win3={(g.w3==1).mean()*100:.1f} loss3={(g.w3==-1).mean()*100:.1f} EV={ev(g):.2f}"


old = df[df["state"].isin(["RING", "SILENT"]) & ~crash]
new = df[df["new_send"] & ~crash]
print("OLD sent :", summary(old))
print("NEW sent :", summary(new))
split = pd.Timestamp("2026-11-29", tz="Asia/Shanghai")
print("NEW 1st  :", summary(new[new.ts < split], 12.0))
print("NEW 2nd  :", summary(new[new.ts >= split], 11.0))
print("move15 coverage on new candidates:", df.loc[~crash & df.new_reason.isin(["t1_ring", "legacy_ring", "t2_high_ring", "chase_filtered", "daily_cap"]), "move15"].notna().mean().round(3))
print("\nNEW sent by type:")
print(new.groupby("cat").apply(lambda g: pd.Series({"per_day": len(g) / 23, "win3": (g.w3 == 1).mean() * 100,
                                                    "loss3": (g.w3 == -1).mean() * 100, "EV": ev(g)}), include_groups=False).round(2).to_string())
print("\nverdicts (ex crash):")
print(df[~crash]["new_reason"].value_counts().to_string())
blocked = df[~crash & (df["new_reason"] == "chase_filtered")]
print("\nchase-filtered (would have been sent):", summary(blocked))
capped = df[~crash & (df["new_reason"] == "daily_cap")]
print("daily-capped:", summary(capped))
