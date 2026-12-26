# SPDX-License-Identifier: Apache-2.0
import json, os, sys, time
sys.path.insert(0, "/w")
from common import *
from pyspark.sql import functions as F

spark = spark_session()
rate = lambda: spark.readStream.format("rate").option("rowsPerSecond", 5).load()

def write_json_files(d, n, start=0):
    # file i holds 3 rows at event time 00:00:(i*10+5); mtimes increase with i
    for i in range(start, start + n):
        p = os.path.join(d, f"f{i:03d}.json")
        with open(p, "w") as f:
            for r in range(3):
                f.write(json.dumps({"id": i * 10 + r, "ts": f"2026-01-01 00:{(i*10+5)//60:02d}:{(i*10+5)%60:02d}"}) + "\n")
        os.utime(p, (1700000000 + i * 10, 1700000000 + i * 10))

schema = "id INT, ts TIMESTAMP"

# item 1/2 parts that do not need Kafka: trigger() argument validation, rate+RTM, foreachBatch+RTM
def t1_trigger_arg(v):
    def f():
        w = rate().writeStream.format("console")
        w.trigger(realTime=v)
        return "trigger() accepted"
    return f
for v in ["0 seconds", "-1 seconds", "4999 milliseconds", "5 seconds", ""]:
    probe(f"1.trigger_arg[{v}]", t1_trigger_arg(v))

def t2_rate_rtm(mode):
    def f():
        w = rate().writeStream.format("console").option("checkpointLocation", fresh("c2r" + mode)).trigger(realTime="5 seconds")
        if mode:
            w = w.outputMode(mode)
        q = w.start()
        time.sleep(3)
        ex = q.exception()
        q.stop()
        return {"exception_after_3s": str(ex)[:400] if ex else None}
    return f
probe("2.rate_rtm_default_append", t2_rate_rtm(""))
probe("2.rate_rtm_update", t2_rate_rtm("update"))

def t2_fb():
    q = (rate().writeStream.outputMode("update").foreachBatch(lambda df, b: None)
         .option("checkpointLocation", fresh("c2fb")).trigger(realTime="5 seconds").start())
    time.sleep(2); q.stop(); return "started"
probe("2.foreachBatch_rtm", t2_fb)
def t1_start(v):
    def f():
        q = rate().writeStream.format("console").outputMode("update").option("checkpointLocation", fresh("c1s")).trigger(realTime=v).start()
        time.sleep(3); ex = q.exception(); q.stop()
        return {"exception_after_3s": str(ex)[:300] if ex else None}
    return f
probe("1.start_rate_update[4999 milliseconds]", t1_start("4999 milliseconds"))

# item 3: continuous trigger + V1 file sink
def t3():
    q = (rate().writeStream.format("parquet").option("path", fresh("o3")).option("checkpointLocation", fresh("c3"))
         .trigger(continuous="1 second").start())
    time.sleep(4)
    ex = q.exception(); active = q.isActive
    try: q.stop()
    except Exception as e: return {"stop_error": err(e)}
    return {"exception_after_4s": str(ex)[:600] if ex else None, "active": active}
probe("3.continuous_file_sink", t3)

# item 4: AvailableNow on rate (wrapper off / on); file source with maxFilesPerTrigger; trailing no-data batch
def t4_rate(wrapper):
    def f():
        spark.conf.set("spark.sql.streaming.triggerAvailableNowWrapper.enabled", str(wrapper).lower())
        q = (rate().writeStream.format("noop").option("checkpointLocation", fresh(f"c4r{wrapper}"))
             .trigger(availableNow=True).start())
        done = q.awaitTermination(60)
        spark.conf.unset("spark.sql.streaming.triggerAvailableNowWrapper.enabled")
        return {"terminated": done, "batches": progress_summary(q)}
    return f
probe("4.availableNow_rate_wrapper_off", t4_rate(False))
probe("4.availableNow_rate_wrapper_on", t4_rate(True))

def t4_files(trigger_kw, agg):
    def f():
        d = fresh(f"in4{agg}{list(trigger_kw)[0]}")
        write_json_files(d, 3)
        df = spark.readStream.schema(schema).option("maxFilesPerTrigger", 1).json(d)
        if agg:
            df = df.withWatermark("ts", "0 seconds").groupBy(F.window("ts", "10 seconds")).count()
        q = (df.writeStream.format("noop").outputMode("append").option("checkpointLocation", fresh(f"c4f{agg}{list(trigger_kw)[0]}"))
             .trigger(**trigger_kw).start())
        done = q.awaitTermination(90)
        return {"terminated": done, "batches": progress_summary(q)}
    return f
probe("4.availableNow_file_maxFiles1", t4_files({"availableNow": True}, False))
probe("4.availableNow_file_maxFiles1_watermark_agg", t4_files({"availableNow": True}, True))
probe("4.once_file_maxFiles1", t4_files({"once": True}, False))

# item 5: Once after a planned-but-uncommitted batch
def t5():
    d = fresh("in5"); c = fresh("c5")
    write_json_files(d, 2)
    seen = []
    sink = lambda df, b: seen.append((b, df.count()))
    q = (spark.readStream.schema(schema).option("maxFilesPerTrigger", 1).json(d).writeStream
         .foreachBatch(sink).option("checkpointLocation", c).trigger(availableNow=True).start())
    q.awaitTermination(60); q.stop(); time.sleep(1)
    first = list(seen)
    os.remove(os.path.join(c, "commits", "1")); os.remove(os.path.join(c, "commits", ".1.crc"))
    write_json_files(d, 2, start=2)
    seen.clear()
    q = (spark.readStream.schema(schema).option("maxFilesPerTrigger", 1).json(d).writeStream
         .foreachBatch(sink).option("checkpointLocation", c).trigger(once=True).start())
    q.awaitTermination(60)
    return {"first_run": first, "once_after_uncommitted": list(seen),
            "offsets": sorted(x for x in os.listdir(os.path.join(c, "offsets")) if x.isdigit()), "commits": sorted(x for x in os.listdir(os.path.join(c, "commits")) if x.isdigit())}
probe("5.once_after_uncommitted", t5)

# item 6 (no-Kafka part): PT <-> Continuous on one checkpoint, rate source, console sink
def run_for(trigger_kw, c, secs=4):
    q = rate().writeStream.format("console").option("numRows", 1).option("checkpointLocation", c).trigger(**trigger_kw).start()
    time.sleep(secs)
    ex = q.exception(); lp = q.lastProgress
    try: q.stop()
    except Exception as e: return {"stop_error": err(e)}
    return {"exception": str(ex)[:600] if ex else None, "lastProgress_batchId": lp["batchId"] if lp else None,
            "offsets": sorted(x for x in os.listdir(os.path.join(c, "offsets")) if x.isdigit()) if os.path.isdir(os.path.join(c, "offsets")) else None,
            "commits": sorted(x for x in os.listdir(os.path.join(c, "commits")) if x.isdigit()) if os.path.isdir(os.path.join(c, "commits")) else None}

def t6(a, b):
    def f():
        c = fresh(f"c6{list(a)[0]}{list(b)[0]}")
        r1 = run_for(a, c)
        off = sorted([x for x in os.listdir(os.path.join(c, "offsets")) if x.isdigit()], key=int)
        last_off = open(os.path.join(c, "offsets", off[-1])).read() if off else None
        try:
            r2 = run_for(b, c)
        except Exception as e:
            r2 = {"start_error": err(e)}
        return {"first": r1, "last_offset_file": last_off, "second": r2}
    return f
probe("6.pt_then_continuous", t6({"processingTime": "1 second"}, {"continuous": "1 second"}))
probe("6.continuous_then_pt", t6({"continuous": "1 second"}, {"processingTime": "1 second"}))

# item 7: idle trigger batchId and durationMs keys; item 8: continuous lastProgress
def t7():
    d = fresh("in7"); write_json_files(d, 1)
    q = (spark.readStream.schema(schema).json(d).writeStream.format("noop")
         .option("checkpointLocation", fresh("c7")).trigger(processingTime="1 second").start())
    time.sleep(6)
    lp = json.loads(q.lastProgress.json) if q.lastProgress else None
    rp = progress_summary(q)
    q.stop()
    return {"recent": rp, "lastProgress": lp}
probe("7.idle_progress_pt", t7)

def t7_once_avail():
    d = fresh("in7b"); write_json_files(d, 1)
    q = (spark.readStream.schema(schema).json(d).writeStream.format("noop")
         .option("checkpointLocation", fresh("c7b")).trigger(availableNow=True).start())
    q.awaitTermination(60)
    return {"recent": progress_summary(q)}
probe("7.progress_availableNow", t7_once_avail)

def t8():
    q = rate().writeStream.format("console").option("numRows", 1).option("checkpointLocation", fresh("c8")).trigger(continuous="1 second").start()
    time.sleep(5)
    r = {"lastProgress_is_None": q.lastProgress is None, "recentProgress_len": len(q.recentProgress), "status": q.status}
    q.stop(); return r
probe("8.continuous_progress", t8)

# item 10 (client side): availableNow=False
def t10():
    rate().writeStream.trigger(availableNow=False); return "accepted"
probe("10.availableNow_false_classic_client", t10)

# item 11: ProcessingTime overrun
def t11():
    def slow(df, b):
        time.sleep(2.5)
    q = (rate().writeStream.foreachBatch(slow).option("checkpointLocation", fresh("c11"))
         .trigger(processingTime="1 second").start())
    time.sleep(12)
    rp = progress_summary(q)
    q.stop()
    return {"batches": [(p["batchId"], p["timestamp"]) for p in rp]}
probe("11.pt_overrun", t11)


def t4c():
    d = fresh("in4c"); write_json_files(d, 3)
    df = spark.readStream.schema(schema).option("maxFilesPerTrigger", 1).json(d).withWatermark("ts", "0 seconds").groupBy(F.window("ts", "10 seconds")).count()
    rows = []
    q = (df.writeStream.foreachBatch(lambda df, b: rows.append((b, sorted(str(r.window.start) for r in df.collect()))))
         .outputMode("append").option("checkpointLocation", fresh("c4c")).trigger(processingTime="1 second").start())
    time.sleep(8)
    rp = [(json.loads(p.json)["batchId"], json.loads(p.json)["numInputRows"], json.loads(p.json).get("eventTime")) for p in q.recentProgress]
    q.stop()
    # same input again, AvailableNow, foreachBatch shows emitted windows
    rows2 = []
    q = (spark.readStream.schema(schema).option("maxFilesPerTrigger", 1).json(d).withWatermark("ts", "0 seconds").groupBy(F.window("ts", "10 seconds")).count()
         .writeStream.foreachBatch(lambda df, b: rows2.append((b, sorted(str(r.window.start) for r in df.collect()))))
         .outputMode("append").option("checkpointLocation", fresh("c4c2")).trigger(availableNow=True).start())
    q.awaitTermination(60)
    rp2 = [(json.loads(p.json)["batchId"], json.loads(p.json)["numInputRows"], json.loads(p.json).get("eventTime")) for p in q.recentProgress]
    return {"pt_progress": rp, "pt_emitted": rows, "an_progress": rp2, "an_emitted": rows2}
probe("4.control_watermark_agg_pt_vs_an", t4c)

def t7long():
    d = fresh("in7l"); write_json_files(d, 1)
    q = (spark.readStream.schema(schema).json(d).writeStream.format("noop")
         .option("checkpointLocation", fresh("c7l")).trigger(processingTime="1 second").start())
    time.sleep(13)
    rp = [json.loads(p.json) for p in q.recentProgress]
    q.stop()
    return [{"batchId": p["batchId"], "numInputRows": p["numInputRows"], "durationMs": sorted(p["durationMs"]),
             "start": p["sources"][0]["startOffset"], "end": p["sources"][0]["endOffset"], "latest": p["sources"][0].get("latestOffset")} for p in rp]
probe("7.idle_progress_pt_13s", t7long)

dump("/w/out-nokafka.json")
spark.stop()
