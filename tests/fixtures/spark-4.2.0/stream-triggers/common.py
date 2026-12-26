# SPDX-License-Identifier: Apache-2.0
import json, os, shutil, time, traceback
from pyspark.sql import SparkSession

W = "/w/run"  # scratch: checkpoints and inputs
OUT = {}

def spark_session():
    s = (SparkSession.builder.master("local[2]")
         .config("spark.sql.shuffle.partitions", "2")
         .config("spark.ui.enabled", "false").getOrCreate())
    s.sparkContext.setLogLevel("WARN")
    return s

def err(e):
    d = {"type": type(e).__name__}
    for k, f in (("condition", "getCondition"), ("sqlState", "getSqlState")):
        try:
            d[k] = getattr(e, f)()
        except Exception:
            pass
    lines = [l for l in str(e).splitlines() if l.strip()]
    d["message"] = lines[0][:600] if lines else ""
    return d

def fresh(name):
    p = os.path.join(W, name)
    shutil.rmtree(p, ignore_errors=True)
    os.makedirs(p)
    return p

def progress_summary(q):
    out = []
    for p in q.recentProgress:
        j = json.loads(p.json)
        out.append({"batchId": j["batchId"], "numInputRows": j["numInputRows"],
                    "timestamp": j["timestamp"], "durationMs_keys": sorted(j.get("durationMs", {}).keys()),
                    "sources_endOffset": [s.get("endOffset") for s in j["sources"]]})
    return out

def probe(key, fn):
    import sys
    sel = os.environ.get("ONLY")
    if sel and not any(key.startswith(x) for x in sel.split(",")):
        return
    t0 = time.time()
    try:
        OUT[key] = {"ok": fn()}
    except Exception as e:
        OUT[key] = {"error": err(e), "trace_tail": traceback.format_exc().splitlines()[-3:]}
    OUT[key]["wall_s"] = round(time.time() - t0, 2)
    print("PROBE", key, json.dumps(OUT[key])[:300], flush=True)

def dump(path):
    if os.path.exists(path):
        old = json.load(open(path)); old.update(OUT); OUT.clear(); OUT.update(old)
    with open(path, "w") as f:
        json.dump(OUT, f, indent=1, sort_keys=True)
