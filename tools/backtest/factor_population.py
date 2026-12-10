"""Full candidate population from derivatives_factor_shadow.jsonl (every processed candidate, any score).

python factor_population.py <bt_dir> prep     -> data/deriv_events.jsonl (event level: first row per symbol+dir per 60 min)
python factor_population.py <bt_dir> analyze  -> outcome tables + deriv_events.pkl (needs klines for those rows)
"""
import glob
import json
import os
import sys
from datetime import datetime

import numpy as np
import pandas as pd

pd.set_option("display.width", 250)
pd.set_option("display.max_rows", 300)
D, mode = sys.argv[1], sys.argv[2]
EV_PATH = os.path.join(D, "data", "deriv_events.jsonl")

if mode == "prep":
    last, n_in, n_out = {}, 0, 0
    with open(EV_PATH, "w", encoding="utf-8") as out:
        for line in open(os.path.join(D, "data", "derivatives_factor_shadow.jsonl"), encoding="utf-8"):
            n_in += 1
            try:
                r = json.loads(line)
            except Exception:
                continue
            le = r.get("latest_event") or {}
            d = le.get("direction")
            if d not in ("up", "down"):
                continue
            ts = datetime.fromisoformat(r["created_at"]).timestamp()
            k = (r["symbol"], d)
            if k in last and ts - last[k] < 3600:
                continue
            last[k] = ts
            ad = r.get("actual_decision") or {}
            fs = r.get("factor_state") or {}
            row = {"created_at": r["created_at"], "symbol": r["symbol"], "dir": d,
                   "event_type": le.get("event_type"), "window": le.get("window"),
                   "chg": abs(le.get("change_pct") or 0.0), "rvol": le.get("rvol"),
                   "alert_type": ad.get("alert_type"), "reason": ad.get("reason"), "sent": ad.get("alert_sent"),
                   "score": ad.get("score"), "risk": ad.get("risk_score"), **fs}
            out.write(json.dumps(row) + "\n")
            n_out += 1
    print("rows", n_in, "events", n_out)
    sys.exit(0)

bars = {}
for path in glob.glob(os.path.join(D, "klines", "*.json")):
    symbol = os.path.basename(path).rsplit("_", 1)[0]
    store = bars.setdefault(symbol, {})
    try:
        data = json.load(open(path, encoding="utf-8"))
    except Exception:
        continue
    for t, o, h, l, c, qv in data:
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


rows = []
for line in open(EV_PATH, encoding="utf-8"):
    r = json.loads(line)
    ts = datetime.fromisoformat(r["created_at"]).timestamp()
    m0 = int(ts // 60) * 60000
    store = bars.get(r["symbol"], {})
    path = []
    for i in range(1, 241):
        b = store.get(m0 + 60000 * i)
        if b is None:
            break
        path.append(b)
    if len(path) < 60:
        continue
    sign = 1 if r["dir"] == "up" else -1
    entry = path[0][0]
    r["r60"] = (path[59][3] / entry - 1) * 100 * sign
    r["w3"] = first_hit(path[:60], sign, entry, 3, 3)
    if len(path) == 240:
        r["r240"] = (path[-1][3] / entry - 1) * 100 * sign
        r["run10"] = first_hit(path, sign, entry, 10, 5)
    rows.append(r)

df = pd.DataFrame(rows)
df["ts"] = pd.to_datetime(df["created_at"], utc=True, format="ISO8601")
bj = df["ts"].dt.tz_convert("Asia/Shanghai")
df["day"] = bj.dt.date
df["month"] = bj.dt.strftime("%Y-%m")
crash = (bj >= pd.Timestamp("2026-12-05 05:30", tz="Asia/Shanghai")) & (bj < pd.Timestamp("2026-12-05 08:30", tz="Asia/Shanghai"))
df = df[~crash].copy()
df["r60w"] = df["r60"].clip(-15, 15)
df["ev105"] = np.where(df["run10"] == 1, 10, np.where(df["run10"] == -1, -5, df["r240"])) - 0.1
print("events with outcome:", len(df), "from", df["ts"].min(), "to", df["ts"].max())
df.to_pickle(os.path.join(D, "deriv_events.pkl"))


def day_t(x, g):
    d = pd.DataFrame({"x": x, "g": g})
    s, n = d.groupby("g")["x"].sum(), d.groupby("g")["x"].size()
    m = s.sum() / n.sum()
    se = np.sqrt(((s - n * m) ** 2).sum()) / n.sum()
    return m / se if se > 0 else np.nan


def agg(s):
    return pd.Series({"n": len(s), "win3": (s["w3"] == 1).mean() * 100, "loss3": (s["w3"] == -1).mean() * 100,
                      "r60": s["r60w"].mean(), "t": day_t(s["r60w"].values, s["day"].values),
                      "EV105": s["ev105"].mean()})


def show(frame, title, by, min_n=50):
    res = frame.groupby(by, observed=True, dropna=False).apply(agg, include_groups=False)
    print(f"\n=== {title} ===")
    print(res[res["n"] >= min_n].round(2).to_string())


num = ["funding_rate_signed", "funding_rate", "funding_percentile_24h", "funding_delta_1h_bps",
       "basis_bps_now", "basis_percentile_24h", "basis_zscore_24h", "basis_delta_15m_bps",
       "oi_change_pct_5m", "oi_change_pct_15m", "oi_change_pct_1h", "oi_amount_zscore_15m"]
for c in num:
    if c in df:
        df[c] = pd.to_numeric(df[c], errors="coerce")

for d in ("up", "down"):
    s = df[df["dir"] == d].copy()
    print(f"\n################ {d}: {len(s)} events")
    s["score_b"] = pd.cut(s["score"], [0, 40, 50, 60, 70, 75, 80, 90, 101], right=False)
    s["risk_b"] = pd.cut(s["risk"], [0, 20, 30, 45, 60, 70, 101], right=False)
    show(s, "score bucket (full range)", "score_b")
    show(s, "risk bucket (full range)", "risk_b")
    show(s, "decision alert_type", "alert_type")
    show(s, "event_type", "event_type")
    show(s, "window", "window")
    s["chg_q"] = pd.qcut(s["chg"], 5, duplicates="drop")
    show(s, "trigger move size quintile", "chg_q")
    s["rvol_q"] = pd.qcut(s["rvol"], 5, duplicates="drop")
    show(s, "rvol quintile", "rvol_q")
    for c in ("oi_regime", "oi_turn_direction", "funding_shadow_state", "basis_shadow_state"):
        if c in s:
            show(s, c, c)
    # monthly IC; sign-adjust directional factors so that "supports the move" is positive
    adj = s.copy()
    sg = 1 if d == "up" else -1
    for c in ("funding_rate_signed", "basis_bps_now", "basis_zscore_24h", "basis_delta_15m_bps",
              "oi_change_pct_5m", "oi_change_pct_15m", "oi_change_pct_1h", "funding_delta_1h_bps"):
        if c in adj:
            adj[c] = adj[c] * sg
    facs = ["score", "risk", "chg", "rvol"] + [c for c in num if c in adj]
    tab = {}
    for m, g in adj.groupby("month"):
        if len(g) < 150:
            continue
        tab[m] = {f: g[f].astype(float).rank().corr(g["r60w"].rank()) for f in facs}
    ic = pd.DataFrame(tab).T
    mean = ic.mean()
    summary = pd.DataFrame({"mean_IC": mean, "t": mean / (ic.std(ddof=1) / np.sqrt(len(ic))),
                            "pos_months": (ic > 0).sum(), "months": ic.notna().sum(),
                            "coverage%": [adj[f].notna().mean() * 100 for f in facs]})
    print(f"\n=== {d}: monthly rank IC vs signed 60m return (directional factors sign-adjusted) ===")
    print(summary.round(3).to_string())
