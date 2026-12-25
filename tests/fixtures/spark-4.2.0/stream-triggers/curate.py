# SPDX-License-Identifier: Apache-2.0
"""Reduce out-nokafka.json and out-kafka.json (run output) to triggers.json: only the fields that
do not change between runs (no query ids, wall times or timestamps)."""
import json, sys

nk = json.load(open(sys.argv[1]))
k = json.load(open(sys.argv[2]))

def e(r):
    x = r["error"]
    return {k2: x.get(k2) for k2 in ("type", "condition", "sqlState", "message")}

def first_line(s):
    return s.splitlines()[0] if s else None

def batches(r):
    return [[b["batchId"], b["numInputRows"]] for b in r["ok"]["batches"]]

def gaps_ms(ts):
    from datetime import datetime
    t = [datetime.fromisoformat(x.replace("Z", "+00:00")) for x in ts]
    return [round((b - a).total_seconds() * 1000) for a, b in zip(t, t[1:])]

g = {}
g["1.realTime_argument"] = {v: (e(nk[f"1.trigger_arg[{v}]"]) if "error" in nk[f"1.trigger_arg[{v}]"] else "accepted by trigger()")
                            for v in ["0 seconds", "-1 seconds", "4999 milliseconds", "5 seconds", ""]}
g["1.realTime_4999ms_at_start"] = e(nk["1.start_rate_update[4999 milliseconds]"])
g["2.rtm_default_append_at_start"] = e(nk["2.rate_rtm_default_append"])
g["2.rtm_rate_source_update_query_exception"] = first_line(nk["2.rate_rtm_update"]["ok"]["exception_after_3s"])
g["2.rtm_foreachBatch_at_start"] = e(nk["2.foreachBatch_rtm"])
g["3.continuous_file_sink_query_exception"] = first_line(nk["3.continuous_file_sink"]["ok"]["exception_after_4s"])
for key in ["4.availableNow_rate_wrapper_off", "4.availableNow_rate_wrapper_on", "4.availableNow_file_maxFiles1",
            "4.availableNow_file_maxFiles1_watermark_agg", "4.once_file_maxFiles1"]:
    g[key + ".batches[batchId,numInputRows]"] = batches(nk[key])
c = nk["4.control_watermark_agg_pt_vs_an"]["ok"]
g["4.watermark_agg.processingTime.emitted_windows"] = c["pt_emitted"]
g["4.watermark_agg.availableNow.emitted_windows"] = c["an_emitted"]
g["4.watermark_agg.availableNow.batches[batchId,numInputRows,watermark]"] = [[b, n, w["watermark"]] for b, n, w in c["an_progress"]]
g["4.kafka_availableNow_maxOffsetsPerTrigger15.batches[batchId,numInputRows]"] = [p[:2] for p in k["4.kafka_availableNow_maxOffsets15"]["ok"]["progress"]]
g["4.kafka_once_maxOffsetsPerTrigger15.batches[batchId,numInputRows]"] = [p[:2] for p in k["4.kafka_once_maxOffsets15"]["ok"]["progress"]]
r5 = nk["5.once_after_uncommitted"]["ok"]
g["5.once_after_uncommitted_batch1"] = {"first_run[batchId,rows]": r5["first_run"], "once_run[batchId,rows]": r5["once_after_uncommitted"],
                                        "offsets": r5["offsets"], "commits": r5["commits"]}
g["6.processingTime_then_continuous"] = first_line(nk["6.pt_then_continuous"]["ok"]["second"]["exception"])
g["6.continuous_then_processingTime"] = first_line(nk["6.continuous_then_pt"]["ok"]["second"]["exception"])
g["6.continuous_offset_log_lines"] = [l if i < 2 else "<source offsets JSON>" for i, l in enumerate(nk["6.continuous_then_pt"]["ok"]["last_offset_file"].split("\n"))]
x = k["6.kafka_pt_rtm_pt"]["ok"]
g["6.kafka_pt_rtm_pt.batchIds"] = {"pt": [p[0] for p in x["pt"]["progress"]], "rtm": [p["batchId"] for p in x["rtm_after_pt"]["progress"]],
                                    "pt_again": [p[0] for p in x["pt_after_rtm"]["progress"]],
                                    "exceptions": [x["pt"]["exception"], x["rtm_after_pt"]["exception"], x["pt_after_rtm"]["exception"]],
                                    "rtm_startOffset_is_previous_endOffset": x["rtm_after_pt"]["progress"][0]["startOffset"] == json.loads(x["pt"]["last_offset_file_line"]),
                                    "offset_json_shape": "{\"<topic>\":{\"<partition>\":<next offset>}} in both"}
y = k["6.kafka_uncommitted_then_rtm"]["ok"]
g["6.kafka_uncommitted_then_rtm"] = {"before": y["before_rtm"], "warn": "Deleting extra entries in offset log to sync up with commit log. Last committed batch id = -1, last offset log batch id = 0",
                                      "first_rtm_batch": [y["rtm"]["progress"][0]["batchId"], y["rtm"]["progress"][0]["startOffset"]]}
lp = nk["7.idle_progress_pt_13s"]["ok"]
g["7.idle_progress_processingTime"] = [{"batchId": p["batchId"], "numInputRows": p["numInputRows"], "durationMs_keys": p["durationMs"]} for p in lp]
g["7.rtm_progress_durationMs_keys"] = sorted(k["K1.rtm_kafka_console_update"]["ok"]["progress"][0]["durationMs"])
g["7.rtm_progress_endOffset_equals_latestOffset"] = all(p["endOffset"] == p["latestOffset"] for p in k["K1.rtm_kafka_console_update"]["ok"]["progress"])
g["7.rtm_log_transitions[offsets,commits]"] = [c[1:] for c in k["K1.rtm_kafka_console_update"]["ok"]["log_changes"]]
g["7.rtm_first_offset_file_after_5s"] = k["K1.rtm_kafka_console_update"]["ok"]["log_changes"][1][0] >= 5.0
g["8.continuous_progress"] = {kk: nk["8.continuous_progress"]["ok"][kk] for kk in ("lastProgress_is_None", "recentProgress_len")}
g["9.rtm_idle_batches[batchId,numInputRows,addBatch_ms_ge_5000]"] = [[p["batchId"], p["numInputRows"], p["durationMs"]["addBatch"] >= 5000] for p in k["9.rtm_idle_batches"]["ok"]["progress"]]
g["10.availableNow_false_client"] = e(nk["10.availableNow_false_classic_client"])
ov = [t for _, t in nk["11.pt_overrun"]["ok"]["batches"]]
g["11.processingTime_1s_batch_2.5s.start_gaps_over_2500ms"] = all(x >= 2500 for x in gaps_ms(ov))
g["11.warn"] = "WARN ProcessingTimeExecutor: Current batch is falling behind. The trigger interval is 1000 milliseconds, but spent <n> milliseconds"
json.dump(g, sys.stdout, indent=1, sort_keys=True)
print()
