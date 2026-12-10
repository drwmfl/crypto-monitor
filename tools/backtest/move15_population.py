"""Implied 15m price change = (1+notional OI chg)/(1+contract OI chg) - 1. Is it the real driver for up signals?"""
import os
import sys

import numpy as np
import pandas as pd

pd.set_option("display.width", 250)
df = pd.read_pickle(os.path.join(sys.argv[1], "deriv_events.pkl"))
for c in ("oi_amount_change_pct_15m", "oi_change_pct_15m", "oi_amount_change_pct_1h", "oi_change_pct_1h"):
    df[c] = pd.to_numeric(df[c], errors="coerce")
df["p15"] = ((1 + df["oi_change_pct_15m"]) / (1 + df["oi_amount_change_pct_15m"]) - 1) * 100
df["p60"] = ((1 + df["oi_change_pct_1h"]) / (1 + df["oi_amount_change_pct_1h"]) - 1) * 100
half = df["ts"] >= pd.Timestamp("2026-10-08", tz="UTC")


def day_t(x, g):
    d = pd.DataFrame({"x": x, "g": g})
    s, n = d.groupby("g")["x"].sum(), d.groupby("g")["x"].size()
    m = s.sum() / n.sum()
    se = np.sqrt(((s - n * m) ** 2).sum()) / n.sum()
    return m / se if se > 0 else np.nan


def agg(s):
    h = half.reindex(s.index)
    return pd.Series({"n": len(s), "win3": (s["w3"] == 1).mean() * 100, "loss3": (s["w3"] == -1).mean() * 100,
                      "r60": s["r60w"].mean(), "t": day_t(s["r60w"].values, s["day"].values),
                      "EV105": s["ev105"].mean(), "r60_1st": s.loc[~h, "r60w"].mean(), "r60_2nd": s.loc[h, "r60w"].mean()})


for d, sg in (("up", 1), ("down", -1)):
    s = df[df["dir"] == d].copy()
    s["p15s"] = s["p15"] * sg  # move in signal direction
    s["p60s"] = s["p60"] * sg
    for col in ("p15s", "p60s"):
        ics = [g[col].rank().corr(g["r60w"].rank()) for _, g in s.groupby("month") if len(g) > 150]
        print(f"{d} {col}: coverage {s[col].notna().mean():.2f} monthly IC {np.round(ics, 3)} mean {np.mean(ics):.3f}")
    for col, bins in (("p15s", [-100, 0, 2, 4, 6, 8, 12, 1000]), ("p60s", [-100, 0, 3, 6, 10, 15, 25, 1000])):
        s["b"] = pd.cut(s[col], bins)
        r = s.groupby("b", observed=True).apply(agg, include_groups=False)
        print(f"\n=== {d}: by {col} (price move in signal direction, %) ===")
        print(r[r["n"] >= 50].round(2).to_string())
    pt = s[s["alert_type"].isin(["strong_direct_alert", "startup_alert", "actionable_alert", "risk_alert"])].copy()
    pt["b"] = pd.cut(pt["p15s"], [-100, 4, 8, 12, 1000])
    r = pt.groupby("b", observed=True).apply(agg, include_groups=False)
    print(f"\n=== push-type {d}: by p15s ===")
    print(r[r["n"] >= 40].round(2).to_string())
