# SPDX-License-Identifier: Apache-2.0
import json, os, sys, time, threading
sys.path.insert(0, "/w")
from common import *
from pyspark.sql import functions as F

spark = spark_session()
BS = "localhost:9092"
counter = [0]

def produce(n, topic="t"):
    base = counter[0]; counter[0] += n
    (spark.range(base, base + n).select(F.col("id").cast("string").alias("key"), F.col("id").cast("string").alias("value"))
     .write.format("kafka").option("kafka.bootstrap.servers", BS).option("topic", topic).save())

def kread(**opts):
    r = spark.readStream.format("kafka").option("kafka.bootstrap.servers", BS).option("subscribe", "t").option("startingOffsets", "earliest")
    for k, v in opts.items():
        r = r.option(k, v)
    return r.load().selectExpr("CAST(value AS STRING) v", "partition", "offset")

def ckfiles(c, sub):
    p = os.path.join(c, sub)
    return sorted((x for x in os.listdir(p) if x.isdigit()), key=int) if os.path.isdir(p) else []

def last_offset(c):
    o = ckfiles(c, "offsets")
    return open(os.path.join(c, "offsets", o[-1])).read().splitlines()[-1] if o else None

produce(20)

# RTM run: batch timing, offset/commit log, progress shape
def run_rtm(c, secs, dur="5 seconds", feeder=True):
    stop = [False]
    def feed():
        while not stop[0]:
            produce(5); time.sleep(0.5)
    th = threading.Thread(target=feed); 
    q = kread().writeStream.format("console").option("numRows", 1).outputMode("update").option("checkpointLocation", c).trigger(realTime=dur).start()
    if feeder: th.start()
    snaps = []
    t0 = time.time()
    while time.time() - t0 < secs:
        snaps.append((round(time.time() - t0, 1), ckfiles(c, "offsets"), ckfiles(c, "commits")))
        time.sleep(0.5)
    stop[0] = True
    if feeder: th.join()
    rp = [json.loads(p.json) for p in q.recentProgress]
    ex = q.exception()
    q.stop()
    # keep only snapshots where something changed
    ch = [s for i, s in enumerate(snaps) if i == 0 or s[1:] != snaps[i - 1][1:]]
    return {"exception": str(ex)[:500] if ex else None, "log_changes": ch,
            "progress": [{"batchId": p["batchId"], "timestamp": p["timestamp"], "numInputRows": p["numInputRows"],
                          "durationMs": p["durationMs"], "startOffset": p["sources"][0]["startOffset"],
                          "endOffset": p["sources"][0]["endOffset"], "latestOffset": p["sources"][0].get("latestOffset")} for p in rp],
            "last_offset_file_line": last_offset(c)}

probe("K1.rtm_kafka_console_update", lambda: run_rtm(fresh("k1"), 17))

def run_pt(c, secs, trig={"processingTime": "1 second"}, **opts):
    q = kread(**opts).writeStream.format("console").option("numRows", 1).outputMode("update").option("checkpointLocation", c).trigger(**trig).start()
    if "availableNow" in trig or "once" in trig:
        q.awaitTermination(60)
    else:
        produce(5); time.sleep(secs)
    rp = [json.loads(p.json) for p in q.recentProgress]
    ex = q.exception(); q.stop()
    return {"exception": str(ex)[:500] if ex else None,
            "progress": [(p["batchId"], p["numInputRows"], p["sources"][0]["startOffset"], p["sources"][0]["endOffset"]) for p in rp],
            "offsets": ckfiles(c, "offsets"), "commits": ckfiles(c, "commits"), "last_offset_file_line": last_offset(c)}

def t6k():
    c = fresh("k6")
    a = run_pt(c, 4)
    b = run_rtm(c, 12)
    d = run_pt(c, 4)
    return {"pt": a, "rtm_after_pt": b, "pt_after_rtm": d}
probe("6.kafka_pt_rtm_pt", t6k)

def t6purge():
    # leave offsets > commits, then start RTM: expect purge of the extra offset entry
    c = fresh("k6p")
    a = run_pt(c, 4)
    cm = ckfiles(c, "commits")[-1]
    os.remove(os.path.join(c, "commits", cm)); os.remove(os.path.join(c, "commits", f".{cm}.crc"))
    before = {"offsets": ckfiles(c, "offsets"), "commits": ckfiles(c, "commits")}
    b = run_rtm(c, 8)
    return {"pt": a, "before_rtm": before, "rtm": b}
probe("6.kafka_uncommitted_then_rtm", t6purge)

def t4k():
    c = fresh("k4")
    return run_pt(c, 0, trig={"availableNow": True}, maxOffsetsPerTrigger=15)
probe("4.kafka_availableNow_maxOffsets15", t4k)

def t4ko():
    c = fresh("k4o")
    return run_pt(c, 0, trig={"once": True}, maxOffsetsPerTrigger=15)
probe("4.kafka_once_maxOffsets15", t4ko)

# item 9 (timing only): RTM 5 s batches with an idle topic, overrun of batchDurationMs
probe("9.rtm_idle_batches", lambda: run_rtm(fresh("k9"), 17, feeder=False))

dump("/w/out-kafka.json")
spark.stop()
