"""Do the legacy factors carry information? Uses actionable_policy_shadow.jsonl (score>=75, risk<=45 candidates
with all 5 confirmation checks and factor state), Jul-27 .. Dec-10, against 1m klines.

Entry = open of the next minute; outcomes signed in the signal direction.
Event-level: one row per symbol+direction per 60 min (first row), crash window 12-05 05:30-08:30 BJ excluded.
"""
import glob
import json
import os
import sys
from datetime import datetime

import numpy as np
import pandas as pd

pd.set_option("display.width", 250)
pd.set_option("display.max_rows", 400)
D = sys.argv[1]

bars = {}
for path in glob.glob(os.path.join(D, "klines", "*.json")):
    symbol = os.path.basename(path).rsplit("_", 1)[0]
    store = bars.setdefault(symbol, {})
    for t, o, h, l, c, qv in json.load(open(path, encoding="utf-8")):
        store[int(t)] = (o, h, l, c)


def first_hit(path, sign, entry, up_pct, dn_pct):
    for o, h, l, c in path:
        fav = (h / entry - 1) * 100 if sign > 0 else (1 - l / entry) * 100
        adv = (1 - l / entry) * 100 if sign > 0 else (h / entry - 1) * 100
        if adv >= dn_pct:
            return -1
        if fav >= up_pct:
            return 1
    return 0


def check(r, key):
    for c in r["confirmation"]["checks"]:
        if c.get("key") == key:
            return bool(c.get("passed"))
    return np.nan


rows = []
for line in open(os.path.join(D, "data", "actionable_policy_shadow.jsonl"), encoding="utf-8"):
    r = json.loads(line)
    ev = r.get("latest_event") or {}
    direction = ev.get("direction")
    if direction not in ("up", "down"):
        continue
    ts = datetime.fromisoformat(r["created_at"]).timestamp()
    sig_min = int(ts // 60) * 60000
    store = bars.get(r["symbol"], {})
    path = []
    for i in range(1, 241):
        b = store.get(sig_min + 60000 * i)
        if b is None:
            break
        path.append(b)
    if len(path) < 60:
        continue
    sign = 1 if direction == "up" else -1
    entry = path[0][0]
    r60 = (path[59][3] / entry - 1) * 100 * sign
    r240 = (path[-1][3] / entry - 1) * 100 * sign if len(path) == 240 else np.nan
    fs = r.get("factor_state") or {}
    ad = r.get("actual_decision") or {}
    rows.append({
        "ts": pd.Timestamp(r["created_at"]),
        "symbol": r["symbol"],
        "dir": direction,
        "event_type": ev.get("event_type"),
        "window": ev.get("window"),
        "chg": abs(ev.get("change_pct") or 0.0),
        "rvol": ev.get("rvol"),
        "event_count": r.get("event_count"),
        "score": r.get("score"),
        "risk": r.get("risk_score"),
        "cohort": r.get("cohort"),
        "n_conf": r["confirmation"]["passed_count"],
        "c_persist": check(r, "price_persistence"),
        "c_oi": check(r, "oi"),
        "c_flow": check(r, "flow"),
        "c_book": check(r, "orderbook"),
        "c_liq": check(r, "liquidation"),
        "complete": (r.get("factor_completeness") or {}).get("pct"),
        "oi_level": fs.get("oi_signal_level") or "none",
        "oi_regime": fs.get("oi_regime") or "none",
        "micro_level": fs.get("micro_signal_level") or "none",
        "micro_regime": fs.get("micro_regime") or "none",
        "taker": fs.get("taker_buy_ratio"),
        "aggr1m": fs.get("buy_aggressor_ratio_1m"),
        "book_imb": fs.get("orderbook_imbalance"),
        "spread": fs.get("orderbook_spread_bps"),
        "sent": bool(ad.get("alert_sent")),
        "alert_type": ad.get("alert_type"),
        "r15": (path[14][3] / entry - 1) * 100 * sign,
        "r60": r60,
        "r240": r240,
        "w3": first_hit(path[:60], sign, entry, 3, 3),
        "run10": first_hit(path, sign, entry, 10, 5) if len(path) == 240 else np.nan,
    })

df = pd.DataFrame(rows).sort_values("ts")
bj = df["ts"].dt.tz_convert("Asia/Shanghai")
df["day"] = bj.dt.date
df["month"] = bj.dt.strftime("%Y-%m")
crash = (bj >= pd.Timestamp("2026-12-05 05:30", tz="Asia/Shanghai")) & (bj < pd.Timestamp("2026-12-05 08:30", tz="Asia/Shanghai"))
df = df[~crash]
print("rows with >=60m outcome:", len(df))

keep, last = [], {}
for idx, k, t in zip(df.index, df["symbol"] + df["dir"], df["ts"]):
    if k in last and (t - last[k]).total_seconds() < 3600:
        continue
    last[k] = t
    keep.append(idx)
ev = df.loc[keep].copy()
ev["r60w"] = ev["r60"].clip(-15, 15)
ev["ev105"] = np.where(ev["run10"] == 1, 10, np.where(ev["run10"] == -1, -5, ev["r240"])) - 0.1
print("events:", len(ev), "days:", ev["day"].nunique())
ev.to_pickle(os.path.join(D, "factor_events.pkl"))


def day_t(x, g):
    """t-stat of a mean with day clustering."""
    s = pd.DataFrame({"x": x, "g": g}).groupby("g")["x"].sum()
    n = pd.DataFrame({"x": x, "g": g}).groupby("g")["x"].size()
    m = s.sum() / n.sum()
    resid = s - n * m
    se = np.sqrt((resid ** 2).sum()) / n.sum()
    return m / se if se > 0 else np.nan


def agg(g):
    return pd.Series({
        "n": len(g),
        "win3": (g["w3"] == 1).mean() * 100,
        "loss3": (g["w3"] == -1).mean() * 100,
        "r60": g["r60w"].mean(),
        "t_r60": day_t(g["r60w"].values, g["day"].values),
        "EV105": g["ev105"].mean(),
    })


def show(title, by, frame=None, min_n=40):
    frame = ev if frame is None else frame
    res = frame.groupby(by, dropna=False, observed=True).apply(agg, include_groups=False)
    res = res[res["n"] >= min_n]
    print(f"\n=== {title} ===")
    print(res.round(2).to_string())


for d in ("up", "down"):
    sub = ev[ev["dir"] == d]
    print(f"\n################ direction={d}  events={len(sub)}")
    show("all", lambda x: True, sub)
    show("by month", "month", sub)
    show("confirmation count", "n_conf", sub)
    for c in ("c_persist", "c_oi", "c_flow", "c_book", "c_liq"):
        show(f"check {c}", c, sub)
    show("cohort", "cohort", sub)
    show("oi_level", "oi_level", sub)
    show("oi_regime", "oi_regime", sub)
    show("micro_regime", "micro_regime", sub)
    sub = sub.copy()
    sub["score_b"] = pd.cut(sub["score"], [0, 80, 85, 90, 101], right=False)
    sub["risk_b"] = pd.cut(sub["risk"], [0, 20, 30, 38, 46], right=False)
    sub["chg_b"] = pd.qcut(sub["chg"], 4, duplicates="drop")
    sub["rvol_b"] = pd.qcut(sub["rvol"], 4, duplicates="drop")
    show("score bucket", "score_b", sub)
    show("risk bucket", "risk_b", sub)
    show("event_type", "event_type", sub)
    show("trigger move size (quartile)", "chg_b", sub)
    show("rvol (quartile)", "rvol_b", sub)

# rank IC per month for continuous factors (signed outcome r60w)
print("\n=== Spearman IC vs 60m signed return, by month (events, both directions) ===")
facs = ["score", "risk", "n_conf", "complete", "chg", "rvol", "event_count", "taker", "aggr1m", "book_imb", "spread"]
ev2 = ev.copy()
# flow / book factors are directional: flip for down so "supportive" is positive
for c in ("taker", "aggr1m"):
    ev2[c] = np.where(ev2["dir"] == "up", ev2[c] - 0.5, 0.5 - ev2[c])
ev2["book_imb"] = np.where(ev2["dir"] == "up", ev2["book_imb"], -ev2["book_imb"])
tab = {}
for m, g in ev2.groupby("month"):
    if len(g) < 80:
        continue
    tab[m] = {f: g[f].astype(float).rank().corr(g["r60w"].rank()) for f in facs}
ic = pd.DataFrame(tab).T
ic.loc["mean"] = ic.mean()
ic.loc["t(months)"] = ic.iloc[:-1].mean() / (ic.iloc[:-1].std(ddof=1) / np.sqrt(len(ic) - 1))
print(ic.round(3).to_string())
