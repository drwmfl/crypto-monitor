"""Write the rows of <events.jsonl> whose next 240 1m bars are not already cached, to <out.jsonl>."""
import glob
import json
import os
import sys
from datetime import datetime

D, src, dst = sys.argv[1], sys.argv[2], sys.argv[3]
have = {}
for path in glob.glob(os.path.join(D, "klines", "*.json")):
    symbol = os.path.basename(path).rsplit("_", 1)[0]
    try:
        data = json.load(open(path, encoding="utf-8"))
    except Exception:
        continue
    have.setdefault(symbol, set()).update(int(r[0]) for r in data)
    if not data:  # 400 response cached as empty: symbol/time not available, treat start as covered
        have[symbol].add(int(os.path.basename(path).rsplit("_", 1)[1][:-5]))

n_all = n_out = 0
with open(dst, "w", encoding="utf-8") as out:
    for line in open(src, encoding="utf-8"):
        r = json.loads(line)
        n_all += 1
        m0 = int(datetime.fromisoformat(r["created_at"]).timestamp() // 60) * 60000
        s = have.get(r["symbol"], set())
        if m0 + 60000 in s and m0 + 240 * 60000 in s:
            continue
        out.write(line)
        n_out += 1
print("events", n_all, "need fetch", n_out)
