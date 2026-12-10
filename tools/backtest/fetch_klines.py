"""Fetch 1m futures klines covering [signal_minute, signal_minute + HORIZON] for every routed signal.

Usage: python fetch_klines.py <push_router_shadow.jsonl> <since_iso> <cache_dir>
Ranges per symbol are merged, then fetched in 1000-bar pages; each page is cached as JSON.
"""
import json
import os
import sys
import threading
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime

HORIZON_MIN = 245
PAGE = 1000
BASE = "https://fapi.binance.com/fapi/v1/klines"

shadow_path, since_iso, cache_dir = sys.argv[1], sys.argv[2], sys.argv[3]
os.makedirs(cache_dir, exist_ok=True)

since = datetime.fromisoformat(since_iso).timestamp()
now_ms = int(time.time() * 1000)
by_symbol = {}
for line in open(shadow_path, encoding="utf-8"):
    try:
        row = json.loads(line)
    except Exception:
        continue
    ts = datetime.fromisoformat(row["created_at"]).timestamp()
    if ts < since:
        continue
    minute = int(ts // 60) * 60 * 1000
    by_symbol.setdefault(row["symbol"], []).append(minute)

jobs = []
for symbol, minutes in by_symbol.items():
    minutes.sort()
    ranges = []
    for m in minutes:
        end = m + HORIZON_MIN * 60000
        if ranges and m <= ranges[-1][1] + 60000:
            ranges[-1][1] = max(ranges[-1][1], end)
        else:
            ranges.append([m, end])
    for start, end in ranges:
        end = min(end, now_ms)
        cur = start
        while cur <= end:
            jobs.append((symbol, cur))
            cur += PAGE * 60000

print(f"symbols={len(by_symbol)} pages={len(jobs)}", flush=True)

lock = threading.Lock()
last = [0.0]
done = [0]


def throttle():
    with lock:
        wait = last[0] + 0.14 - time.time()
        if wait > 0:
            time.sleep(wait)
        last[0] = time.time()


def fetch(job):
    symbol, start = job
    path = os.path.join(cache_dir, f"{symbol}_{start}.json")
    if os.path.exists(path):
        return
    url = f"{BASE}?symbol={symbol}&interval=1m&startTime={start}&limit={PAGE}"
    for attempt in range(5):
        throttle()
        try:
            with urllib.request.urlopen(url, timeout=20) as resp:
                data = json.loads(resp.read())
            with open(path, "w", encoding="utf-8") as fh:
                json.dump([[r[0], float(r[1]), float(r[2]), float(r[3]), float(r[4]), float(r[7])] for r in data], fh)
            break
        except urllib.error.HTTPError as exc:
            if exc.code in (418, 429):
                time.sleep(30)
            elif exc.code == 400:
                with open(path, "w", encoding="utf-8") as fh:
                    json.dump([], fh)
                break
            else:
                time.sleep(2 * (attempt + 1))
        except Exception:
            time.sleep(2 * (attempt + 1))
    with lock:
        done[0] += 1
        if done[0] % 200 == 0:
            print(f"fetched {done[0]}/{len(jobs)}", flush=True)


with ThreadPoolExecutor(max_workers=16) as pool:
    list(pool.map(fetch, jobs))
print("done", flush=True)
