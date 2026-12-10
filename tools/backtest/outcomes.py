"""Compute forward outcomes for every routed signal; writes outcomes.pkl.

Entry = open of the first 1m bar after the signal minute (time to read the TG message).
All returns are signed in the signal direction (positive = move continued).
"""
import glob
import json
import os
import sys
from datetime import datetime

import numpy as np
import pandas as pd

D = sys.argv[1]
SINCE = "2026-11-17T05:25"

rows = [json.loads(l) for l in open(os.path.join(D, "data", "push_router_shadow.jsonl"), encoding="utf-8")]
rows = [r for r in rows if r["created_at"] >= SINCE]

# discovery context (runup / 1m change) joined on symbol+direction+nearest time
disc = {}
for line in open(os.path.join(D, "data", "discovery_shadow.jsonl"), encoding="utf-8"):
    r = json.loads(line)
    if r["created_at"] < SINCE:
        continue
    disc.setdefault((r["symbol"], r["direction"]), []).append(
        (datetime.fromisoformat(r["created_at"]).timestamp(), r)
    )

bars = {}
for path in glob.glob(os.path.join(D, "klines", "*.json")):
    symbol = os.path.basename(path).rsplit("_", 1)[0]
    data = json.load(open(path, encoding="utf-8"))
    store = bars.setdefault(symbol, {})
    for t, o, h, l, c, qv in data:
        store[int(t)] = (o, h, l, c, qv)


def first_hit(path, sign, entry, up_pct, dn_pct, n):
    for o, h, l, c, _ in path[:n]:
        fav = (h / entry - 1) * 100 if sign > 0 else (1 - l / entry) * 100
        adv = (1 - l / entry) * 100 if sign > 0 else (h / entry - 1) * 100
        if adv >= dn_pct:
            return -1  # conservative: adverse first when both inside one bar
        if fav >= up_pct:
            return 1
    return 0


out = []
for r in rows:
    ts = datetime.fromisoformat(r["created_at"]).timestamp()
    sig_min = int(ts // 60) * 60000
    sign = 1 if r["direction"] == "up" else -1
    store = bars.get(r["symbol"], {})
    path = [store.get(sig_min + 60000 * (i + 1)) for i in range(240)]
    if path[0] is None:
        rec = None
    else:
        # stop path at first gap
        clean = []
        for b in path:
            if b is None:
                break
            clean.append(b)
        path = clean
        entry = path[0][0]
        rec = {}
        for h in (5, 15, 30, 60, 240):
            rec[f"r{h}"] = (path[h - 1][3] / entry - 1) * 100 * sign if len(path) >= h else np.nan
        p60 = path[:60]
        if sign > 0:
            rec["mfe60"] = (max(b[1] for b in p60) / entry - 1) * 100
            rec["mae60"] = (min(b[2] for b in p60) / entry - 1) * 100
        else:
            rec["mfe60"] = (1 - min(b[2] for b in p60) / entry) * 100
            rec["mae60"] = (1 - max(b[1] for b in p60) / entry) * 100
        rec["w3"] = first_hit(path, sign, entry, 3, 3, 60)
        rec["w5"] = first_hit(path, sign, entry, 5, 5, 240)
        rec["run10"] = first_hit(path, sign, entry, 10, 5, 240)
        if sign > 0:
            rec["mfe240"] = (max(b[1] for b in path) / entry - 1) * 100
        else:
            rec["mfe240"] = (1 - min(b[2] for b in path) / entry) * 100
        # fade view: trade against the signal, +3/-3 in 60m
        rec["f3"] = first_hit(path, -sign, entry, 3, 3, 60)
        sig_bar = store.get(sig_min)
        price = r["features"].get("price") or (sig_bar[3] if sig_bar else None)
        rec["slip"] = (entry / price - 1) * 100 * sign if price else np.nan
    reason = r["reason"]
    if r["send"]:
        state = "SILENT" if r["silent"] else "RING"
    elif reason.startswith("market_burst"):
        state = "DIGEST"
    else:
        state = "DROP"
    d_row = None
    if r["source"] == "discovery":
        cands = disc.get((r["symbol"], r["direction"]), [])
        best = min(cands, key=lambda x: abs(x[0] - ts), default=None)
        if best and abs(best[0] - ts) < 10:
            d_row = best[1]
    f = r["features"]
    out.append({
        "ts": pd.Timestamp(r["created_at"]),
        "symbol": r["symbol"],
        "dir": r["direction"],
        "source": r["source"],
        "family": r["family"],
        "state": state,
        "reason": reason.split(":")[0] if ":" in reason else reason,
        "base_reason": reason.split(":", 1)[1] if ":" in reason else reason,
        "vol5x": f.get("vol5x"),
        "speed": f.get("speed_min"),
        "qv24": f.get("qv24"),
        "n_co": len(r.get("co_signals") or []),
        "esc": r.get("escalation_pct"),
        "runup": abs(d_row["runup_pct"]) if d_row and d_row.get("runup_pct") is not None else np.nan,
        "chg1m": abs(d_row["change_1m_pct"]) if d_row and d_row.get("change_1m_pct") is not None else np.nan,
        **(rec or {}),
    })

df = pd.DataFrame(out)
df.to_pickle(os.path.join(D, "outcomes.pkl"))
print(len(df), "rows;", df["r60"].notna().sum(), "with 60m outcome")
