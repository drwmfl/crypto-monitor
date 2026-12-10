"""Replay all routed candidates in time order under alternative push policies.

A candidate is any router verdict except: other windows (legacy_window_filtered), stock contracts
(instrument_blocked) and market-burst rows of the crash hour (they are evaluated separately).
Each policy = eligibility rule + per coin/direction thread + optional per-coin daily cap.
"""
import os
import sys

import numpy as np
import pandas as pd

pd.set_option("display.width", 250)
D = sys.argv[1]
df = pd.read_pickle(os.path.join(D, "outcomes.pkl"))
df = df[df["r60"].notna()].sort_values("ts").copy()
bj = df["ts"].dt.tz_convert("Asia/Shanghai")
df["day"] = bj.dt.date
df["crash"] = (bj >= pd.Timestamp("2026-12-05 05:30", tz="Asia/Shanghai")) & (bj < pd.Timestamp("2026-12-05 08:30", tz="Asia/Shanghai"))
df["cat"] = df["source"].str[:4] + "|" + df["family"] + "|" + df["dir"]
base = df["base_reason"]
df["cand"] = ~base.isin(["legacy_window_filtered", "instrument_blocked"])
split = pd.Timestamp("2026-11-29", tz="Asia/Shanghai")


def ev_10_5(g):
    return ((g["run10"] == 1) * 10 - (g["run10"] == -1) * 5 + (g["run10"] == 0) * g["r240"].fillna(0)).mean() - 0.1


def replay(elig, thread_min=60, daily_cap=None):
    picked, last, per_day = [], {}, {}
    for idx, row in df[df["cand"] & elig].iterrows():
        k = (row["symbol"], row["dir"])
        if k in last and (row["ts"] - last[k]).total_seconds() < thread_min * 60:
            continue
        if daily_cap:
            dk = (row["symbol"], row["day"])
            if per_day.get(dk, 0) >= daily_cap:
                continue
            per_day[dk] = per_day.get(dk, 0) + 1
        last[k] = row["ts"]
        picked.append(idx)
    return df.loc[picked]


def summarize(name, g):
    out = {"policy": name}
    for label, part in (("all", g), ("1st_half", g[g["ts"] < split]), ("2nd_half", g[g["ts"] >= split])):
        part = part[~part["crash"]]
        days = 12.0 if label == "1st_half" else 11.0 if label == "2nd_half" else 23.0
        out[f"{label}_per_day"] = len(part) / days
        out[f"{label}_win3"] = (part["w3"] == 1).mean() * 100
        out[f"{label}_loss3"] = (part["w3"] == -1).mean() * 100
        out[f"{label}_EV"] = ev_10_5(part)
    return out


cat = df["cat"]
f = df.copy()
up = f["dir"] == "up"
UP_CORE = cat.isin(["lega|strong_direct_alert|up", "lega|startup_alert|up", "disc|T1|up", "disc|T2_high|up"])
policies = {
    "P0 current (ring+silent)": None,
    "P1 current ring only": None,
    "P2 up only, no silent-class, no escalation": up & (UP_CORE | cat.isin(["lega|actionable_alert|up"]) | ((cat == "disc|T2_low|up") & (f["vol5x"] >= 3))),
    "P3 up core 4 types": UP_CORE,
    "P4 up core 4 types, max 2/coin/day": UP_CORE,
    "P5 strong_direct+startup up only": cat.isin(["lega|strong_direct_alert|up", "lega|startup_alert|up"]),
}
rows = []
for name, elig in policies.items():
    if name.startswith("P0"):
        g = df[df["state"].isin(["RING", "SILENT"])]
    elif name.startswith("P1"):
        g = df[df["state"] == "RING"]
    elif "max 2" in name:
        g = replay(elig, daily_cap=2)
    else:
        g = replay(elig)
    rows.append(summarize(name, g))
res = pd.DataFrame(rows).set_index("policy").round(2)
print(res[[c for c in res.columns if c.startswith("all")]].to_string())
print()
print(res[[c for c in res.columns if not c.startswith("all")]].to_string())

# per-type stability across halves (sent pushes, ex-crash)
s = df[df["state"].isin(["RING", "SILENT"]) & ~df["crash"]]
tab = []
for c, g in s.groupby("cat"):
    a, b = g[g["ts"] < split], g[g["ts"] >= split]
    if len(g) < 50:
        continue
    tab.append({"cat": c, "n": len(g), "EV_1st": ev_10_5(a), "EV_2nd": ev_10_5(b),
                "w3-l3_1st": ((a["w3"] == 1).mean() - (a["w3"] == -1).mean()) * 100,
                "w3-l3_2nd": ((b["w3"] == 1).mean() - (b["w3"] == -1).mean()) * 100})
print()
print(pd.DataFrame(tab).set_index("cat").round(2).sort_values("n", ascending=False).to_string())

# escalation rings specifically
esc = df[df["reason"] == "escalation_ring"]
print(f"\nescalation_ring n={len(esc)} win3={(esc['w3']==1).mean()*100:.1f} loss3={(esc['w3']==-1).mean()*100:.1f} EV={ev_10_5(esc):.2f}")
