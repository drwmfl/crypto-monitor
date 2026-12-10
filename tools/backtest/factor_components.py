"""Score/risk components reconstructed from actionable_policy_shadow rows, plus flow sub-factors.

Joins on factor_events.pkl (event-level, ex-crash) by (ts, symbol). Reports monthly rank IC vs signed 60m return
and bucket tables, for up-direction events.
"""
import json
import os
import sys

import numpy as np
import pandas as pd

pd.set_option("display.width", 250)
D = sys.argv[1]
ev = pd.read_pickle(os.path.join(D, "factor_events.pkl"))
keys = set(zip(ev["ts"], ev["symbol"]))

extra = {}
for line in open(os.path.join(D, "data", "actionable_policy_shadow.jsonl"), encoding="utf-8"):
    r = json.loads(line)
    k = (pd.Timestamp(r["created_at"]), r["symbol"])
    if k not in keys:
        continue
    checks = {c.get("key"): c for c in r["confirmation"]["checks"]}
    pv = (checks.get("price_persistence") or {}).get("value") or {}
    fv = (checks.get("flow") or {}).get("value") or {}
    lv = (checks.get("liquidation") or {}).get("value") or {}
    ov = (checks.get("oi") or {}).get("value") or {}
    extra[k] = {
        "n_windows": len(pv.get("windows") or []),
        "aggr3m": fv.get("buy_aggressor_ratio_3m"),
        "cvd1m": fv.get("cvd_usdt_1m"),
        "cvd3m": fv.get("cvd_usdt_3m"),
        "liq_long": lv.get("long_liq_usdt"),
        "liq_short": lv.get("short_liq_usdt"),
        "oi_chg": ov.get("change"),
        "complete_groups": sum(bool(v) for v in ((r.get("factor_completeness") or {}).get("groups") or {}).values()),
    }
x = pd.DataFrame.from_dict(extra, orient="index")
x.index = pd.MultiIndex.from_tuples(x.index, names=["ts", "symbol"])
ev = ev.set_index(["ts", "symbol"]).join(x).reset_index()
up = ev[ev["dir"] == "up"].copy()

# reconstructed components (latest change used for abs_change; candidate max may be larger)
up["s_price"] = (up["chg"] * 4).clip(upper=25)
up["s_volume"] = ((up["rvol"] - 1) * 6).clip(lower=0, upper=20)
up["s_repeat"] = ((up["event_count"] - 1).clip(lower=0) * 4 + np.where(up["event_count"] >= 3, 4, 0)).clip(upper=15)
up["s_multiwin"] = ((up["n_windows"] - 1).clip(lower=0) * 7.5).clip(upper=15)
up["s_rest"] = up["score"] - up[["s_price", "s_volume", "s_repeat", "s_multiwin"]].sum(axis=1)
up["r_overheat"] = np.where(up["window"] == "1m", (up["chg"] * 5).clip(upper=30),
                            np.where(up["window"] == "5m", (up["chg"] * 3).clip(upper=25), (up["chg"] * 1.8).clip(upper=20)))
up["r_rest"] = up["risk"] - up["r_overheat"]
up["cvd_sign"] = np.sign(up["cvd1m"].fillna(0))
up["taker_c"] = up["taker"] - 0.5
up["aggr1m_c"] = up["aggr1m"] - 0.5
up["oi_chg"] = up["oi_chg"].astype(float)

facs = ["score", "s_price", "s_volume", "s_repeat", "s_multiwin", "s_rest", "risk", "r_overheat", "r_rest",
        "event_count", "n_windows", "rvol", "taker_c", "aggr1m_c", "aggr3m", "cvd1m", "book_imb", "spread", "oi_chg"]
tab = {}
for m, g in up.groupby("month"):
    if len(g) < 60:
        continue
    tab[m] = {f: g[f].astype(float).rank().corr(g["r60w"].rank()) for f in facs}
ic = pd.DataFrame(tab).T
mean = ic.mean()
t = mean / (ic.std(ddof=1) / np.sqrt(len(ic)))
ic.loc["mean"] = mean
ic.loc["t"] = t
ic.loc["pos_months"] = (pd.DataFrame(tab).T > 0).sum()
print("=== UP: monthly rank IC vs signed 60m return (positive = factor helps) ===")
print(ic.T.round(3).to_string())


def day_t(x, g):
    d = pd.DataFrame({"x": x, "g": g})
    s, n = d.groupby("g")["x"].sum(), d.groupby("g")["x"].size()
    m = s.sum() / n.sum()
    se = np.sqrt(((s - n * m) ** 2).sum()) / n.sum()
    return m / se if se > 0 else np.nan


def show(title, col, bins=None, q=None):
    g = up.copy()
    if bins is not None:
        g["b"] = pd.cut(g[col], bins, right=False)
    elif q is not None:
        g["b"] = pd.qcut(g[col], q, duplicates="drop")
    else:
        g["b"] = g[col]
    res = g.groupby("b", observed=True).apply(lambda s: pd.Series({
        "n": len(s), "win3": (s["w3"] == 1).mean() * 100, "loss3": (s["w3"] == -1).mean() * 100,
        "r60": s["r60w"].mean(), "t": day_t(s["r60w"].values, s["day"].values), "EV105": s["ev105"].mean()}),
        include_groups=False)
    print(f"\n=== UP by {title} ===")
    print(res[res["n"] >= 40].round(2).to_string())


show("event_count", "event_count", bins=[1, 2, 3, 5, 8, 1000])
show("n_windows", "n_windows")
show("window", "window")
show("rest-of-score (confidence+severity+factor pts)", "s_rest", q=4)
show("risk minus overheat", "r_rest", q=4)
show("cvd1m sign", "cvd_sign")
show("taker_buy_ratio", "taker", bins=[0, 0.45, 0.5, 0.55, 0.6, 1.01])
show("orderbook spread bps", "spread", bins=[0, 3, 6, 12, 1e9])
show("micro_level", "micro_level")
show("factor groups available", "complete_groups")
