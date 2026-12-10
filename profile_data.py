"""Initial source profiling, no dependencies."""
import argparse
import csv
import json
from collections import Counter
from pathlib import Path
from src.quality import timestamp, num

p=argparse.ArgumentParser()
p.add_argument("file",type=Path)
p.add_argument("--out",type=Path)
a=p.parse_args()
with a.file.open(encoding="utf-8-sig",newline="") as f:
    reader=csv.DictReader(f); cols=reader.fieldnames or []; rows=list(reader)
def blank(x): return x is None or str(x).strip().lower() in ("","nan","none","null")
def counts(c): return dict(Counter(str(row.get(c)) for row in rows))
times=[]
keys=Counter()
for r in rows:
    try:
        ts=timestamp(r["timestamp"])
        times.append(ts)
        if not blank(r.get("tower_id")): keys[(r["tower_id"].strip(),ts)]+=1
    except (KeyError,ValueError,TypeError): pass
ranges={}
for c in ("users_connected","download_speed","upload_speed","latency","congestion"):
    vs=[]
    for r in rows:
        try: vs.append(num(r.get(c)))
        except (ValueError,TypeError): pass
    ranges[c]={"min_valid_nonnegative":min(vs,default=None),"max_valid_nonnegative":max(vs,default=None),"invalid_or_missing":len(rows)-len(vs)}
res={"rows":len(rows),"columns":cols,"missing":{c:sum(blank(r.get(c)) for r in rows) for c in cols},
     "duplicate_excess":sum(n-1 for n in keys.values()),"distinct_towers":len({k[0] for k in keys}),
     "timestamp_min":min(times,default=None),"timestamp_max":max(times,default=None),
     "invalid_timestamps":len(rows)-len(times),"ranges":ranges,"weather":counts("weather"),"congestion":counts("congestion")}
s=json.dumps(res,ensure_ascii=False,indent=2)
print(s)
if a.out:
    a.out.parent.mkdir(parents=True,exist_ok=True); a.out.write_text(s,encoding="utf-8")
