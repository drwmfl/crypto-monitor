"""Is the OI effect real or a price artifact? oi_change_pct_* is notional (contracts x price);
oi_amount_change_pct_* is contracts only. Compare both, and look within price-move buckets."""
import os
import sys

import numpy as np
import pandas as pd

pd.set_option("display.width", 250)
df = pd.read_pickle(os.path.join(sys.argv[1], "deriv_events.pkl"))
for c in ("oi_amount_change_pct_5m", "oi_amount_change_pct_15m", "oi_amount_change_pct_1h"):
    df[c] = pd.to_numeric(df[c], errors="coerce")
half = df["ts"] >= pd.Timestamp("2026-10-08", tz="UTC")


def day_t(x, g):
    d = pd.DataFrame({"x": x, "g": g})
    s, n = d.groupby("g")["x"].sum(), d.groupby("g")["x"].size()
    m = s.sum() / n.sum()
    se = np.sqrt(((s - n * m) ** 2).sum()) / n.sum()
    return m / se if se > 0 else np.nan


def agg(s):
    h = half.reindex(s.index)
    return pd.Series({"n": len(s), "r60": s["r60w"].mean(), "t": day_t(s["r60w"].values, s["day"].values),
                      "EV105": s["ev105"].mean(), "r60_1st": s.loc[~h, "r60w"].mean(), "r60_2nd": s.loc[h, "r60w"].mean()})


print("coverage oi_amount_change_pct_15m:", df["oi_amount_change_pct_15m"].notna().mean())
print("corr(notional 15m, contracts 15m):", df[["oi_change_pct_15m", "oi_amount_change_pct_15m"]].corr().iloc[0, 1].round(3))
bins = [-1, -0.02, 0, 0.01, 0.02, 0.04, 0.08, 10]
for d in ("up", "down"):
    s = df[df["dir"] == d].copy()
    s["b"] = pd.cut(s["oi_amount_change_pct_15m"], bins)
    print(f"\n=== {d}: by CONTRACT OI change 15m ===")
    r = s.groupby("b", observed=True).apply(agg, include_groups=False)
    print(r[r["n"] >= 50].round(2).to_string())
    # monthly IC, contracts vs notional, and partial: within trigger-move terciles
    for col in ("oi_change_pct_15m", "oi_amount_change_pct_15m"):
        ics = [g[col].rank().corr(g["r60w"].rank()) for _, g in s.groupby("month") if len(g) > 150]
        print(f"{d} {col}: monthly IC {np.round(ics, 3)} mean {np.mean(ics):.3f}")
    s["chg_t"] = pd.qcut(s["chg"], 3, labels=["small", "mid", "big"])
    for col in ("oi_change_pct_15m", "oi_amount_change_pct_15m"):
        out = []
        for lab, g in s.groupby("chg_t", observed=True):
            out.append(f"{lab}: {g[col].rank().corr(g['r60w'].rank()):+.3f}")
        print(f"{d} {col}: IC within trigger-move terciles -> " + ", ".join(out))

# push-type candidates, contracts
pt = df[df["alert_type"].isin(["strong_direct_alert", "startup_alert", "actionable_alert", "risk_alert"])].copy()
for d in ("up", "down"):
    s = pt[pt["dir"] == d].copy()
    s["b"] = pd.cut(s["oi_amount_change_pct_15m"], [-1, 0, 0.02, 0.04, 10])
    r = s.groupby("b", observed=True).apply(agg, include_groups=False)
    print(f"\n=== push-type {d}: by CONTRACT OI change 15m ===")
    print(r[r["n"] >= 40].round(2).to_string())
