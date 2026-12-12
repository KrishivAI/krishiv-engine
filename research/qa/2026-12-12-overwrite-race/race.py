#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""RACE-1: concurrent overwrites of a plain Parquet directory (local FS or S3/MinIO).

usage: race.py --bin race_writer --out RESULTS_DIR --store local|s3 --iters 20 [--scenarios ...] [--protocols ...]
S3 env: KR_S3_ENDPOINT KR_S3_KEY KR_S3_SECRET, bucket KR_S3_BUCKET (created if absent).
Each iteration gets its own directory; after both writers exit it records what Krishiv reads,
the listing, the log versions. `spark.py`-style Spark reads happen later over the kept directories
(local: the directory itself; S3: a mirror made by `mirror()`)."""
import argparse, json, os, shutil, subprocess, sys, time

ROWS = 20000          # rows per run
SEED_ROWS = 500       # run 0, the data that is already there
SLOW_MS = 3000        # the first writer sleeps this long inside the write

SCENARIOS = {
    # name: (seeded, [(run, delay_start_s, sleep_ms, mode), ...])
    "S1_two_overwrites_fresh":  (False, [(1, 0, 0, "overwrite"), (2, 0, 0, "overwrite")]),
    "S1s_two_overwrites_seeded": (True,  [(1, 0, 0, "overwrite"), (2, 0, 0, "overwrite")]),
    "S2_retry_fresh":           (False, [(1, 0, SLOW_MS, "overwrite"), (1, 1.0, 0, "overwrite")]),
    "S2s_retry_seeded":         (True,  [(1, 0, SLOW_MS, "overwrite"), (1, 1.0, 0, "overwrite")]),
    "S3_overwrite_vs_append":   (True,  [(1, 0, SLOW_MS, "overwrite"), (2, 0.5, 0, "append")]),
    "S3b_append_vs_overwrite":  (True,  [(2, 0, SLOW_MS, "append"), (1, 0.5, 0, "overwrite")]),
}

def s3():
    import boto3
    c = boto3.client("s3", endpoint_url=os.environ["KR_S3_ENDPOINT"], region_name="us-east-1",
                     aws_access_key_id=os.environ["KR_S3_KEY"], aws_secret_access_key=os.environ["KR_S3_SECRET"])
    return c, os.environ["KR_S3_BUCKET"]

def listing(store, d, key):
    """sorted object names under the directory (relative)"""
    if store == "local":
        out = []
        for r, _, fs in os.walk(d):
            out += [os.path.relpath(os.path.join(r, f), d) for f in fs]
        return sorted(out)
    c, b = s3(); out = []
    for pg in c.get_paginator("list_objects_v2").paginate(Bucket=b, Prefix=key + "/"):
        out += [o["Key"][len(key) + 1:] for o in pg.get("Contents", [])]
    return sorted(out)

def clear(store, d, key):
    if store == "local":
        shutil.rmtree(d, ignore_errors=True)
    else:
        c, b = s3()
        for n in listing(store, d, key):
            c.delete_object(Bucket=b, Key=f"{key}/{n}")

def mirror(store, d, key, dest):
    """copy an S3 directory to local disk (what a Spark reader lists: every object, hidden ones included)"""
    c, b = s3()
    for n in listing(store, d, key):
        p = os.path.join(dest, n); os.makedirs(os.path.dirname(p), exist_ok=True)
        c.download_file(b, f"{key}/{n}", p)

def run(binp, store, d, key, protocol, spec):
    run_id, delay, sleep_ms, mode = spec
    time.sleep(delay)
    path = d if store == "local" else f"s3a://{os.environ['KR_S3_BUCKET']}/{key}"
    return subprocess.Popen([binp, "write", path, str(run_id), str(ROWS), str(sleep_ms), mode, protocol],
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", required=True); ap.add_argument("--out", required=True)
    ap.add_argument("--store", default="local"); ap.add_argument("--iters", type=int, default=20)
    ap.add_argument("--scenarios", nargs="*", default=list(SCENARIOS))
    ap.add_argument("--protocols", nargs="*", default=["AUTO", "LOG", "NONE"])
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    res = open(os.path.join(a.out, f"{a.store}.jsonl"), "a")
    for sc in a.scenarios:
        seeded, specs = SCENARIOS[sc]
        for proto in a.protocols:
            for i in range(a.iters):
                key = f"{a.store}/{sc}/{proto}/{i:02d}"
                d = os.path.join(a.out, "dirs", key)
                clear(a.store, d, key)
                path = d if a.store == "local" else f"s3a://{os.environ['KR_S3_BUCKET']}/{key}"
                if seeded:
                    subprocess.run([a.bin, "write", path, "0", str(SEED_ROWS), "0", "overwrite", proto],
                                   check=True, capture_output=True)
                t0 = time.time()
                import threading
                procs = [None] * len(specs)
                def go(k, s):
                    procs[k] = run(a.bin, a.store, d, key, proto, s)
                th = [threading.Thread(target=go, args=(k, s)) for k, s in enumerate(specs)]
                [t.start() for t in th]; [t.join() for t in th]
                outs = [p.communicate() for p in procs]
                rd = subprocess.run([a.bin, "read", path], capture_output=True, text=True,
                                    env=dict(os.environ, KR_READ_PROTOCOL=proto)).stdout.strip()
                ls = listing(a.store, d, key)
                rec = {"store": a.store, "scenario": sc, "protocol": proto, "iter": i,
                       "writers": [o[0].strip() for o in outs],
                       "krishiv_read": rd,
                       "n_parquet": sum(1 for n in ls if n.endswith(".parquet")),
                       "success_marker": "_SUCCESS" in ls,
                       "log_versions": [n.split("/")[-1][:-5].lstrip("0") or "0" for n in ls
                                        if n.startswith("_krishiv_log/") and n.endswith(".json")],
                       "secs": round(time.time() - t0, 1)}
                res.write(json.dumps(rec) + "\n"); res.flush()
                print(sc, proto, i, rec["writers"], rd, flush=True)
                if a.store == "s3":
                    mirror(a.store, d, key, d)   # keep a local mirror for the Spark reader
                    clear("s3", d, key) if False else None

if __name__ == "__main__":
    main()
