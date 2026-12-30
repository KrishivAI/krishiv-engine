# SPDX-License-Identifier: Apache-2.0
"""Record the Spark Connect messages of a pipeline: what the stock client sends and what Spark answers.

Runs inside the apache/spark image (see README.md). A proxy between the client and a real Spark
Connect server prints the pipeline commands and their results; the second part sends commands the
stock client never sends, for the error classes.
"""

import os
import re
import subprocess
import sys
import threading
from concurrent import futures
from pathlib import Path

import grpc
import pyspark
import pyspark.sql.connect.proto as pb
from google.protobuf import text_format

ROOT = Path("/tmp/wire")
SERVER, PROXY = 15002, 15003
SERVICE = "/spark.connect.SparkConnectService/"
LOCK = threading.Lock()
# The definitions of a project are the same for every run: they are printed for its first one.
SHOW = {"definitions": True}


def clean(s):
    s = re.sub(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", "<uuid>", s)
    s = re.sub(r"\d{4}-\d\d-\d\d[ T]\d\d:\d\d:\d\d(\.\d+)?Z?:? ?", "", s)
    s = re.sub(r"(plan_id|seconds|nanos): \d+", r"\1: <n>", s)
    return re.sub(r"runId = \S+", "runId = <id>", s)


def show(mark, msg):
    if msg.DESCRIPTOR.name == "PipelineEventResult":
        # One line for `event {timestamp {seconds, nanos} message}`.
        note(f"  {mark} event {clean(msg.event.message)!r}")
        return
    text = text_format.MessageToString(msg, as_one_line=False, print_unknown_fields=True)
    with LOCK:
        for line in clean(text).splitlines():
            print(f"  {mark} {line[:400]}")
        sys.stdout.flush()


def note(line):
    with LOCK:
        print(line, flush=True)


# ---- the proxy

RESULTS = ("pipeline_command_result", "pipeline_event_result")
RESULTS += ("pipeline_query_function_execution_signal",)


def pipeline_context(user_context):
    out = []
    for ext in user_context.extensions:
        ctx = pb.PipelineAnalysisContext()
        if ext.Unpack(ctx):
            out.append(ctx)
    return out


def execute(channel):
    call = channel.unary_stream(SERVICE + "ExecutePlan")

    def handler(raw, context):
        req = pb.ExecutePlanRequest.FromString(raw)
        command = req.plan.command if req.plan.HasField("command") else None
        kind = command.WhichOneof("command_type") if command else None
        ctx = pipeline_context(req.user_context)
        starts = kind == "pipeline_command" and command.pipeline_command.HasField("start_run")
        shown = starts or SHOW["definitions"]
        if shown and (kind == "pipeline_command" or ctx):
            note(f"> ExecutePlan {kind or 'relation'}")
            for c in ctx:
                show(">ctx", c)
            show(">", req.plan.command if kind else req.plan)
        try:
            for item in call(raw, metadata=context.invocation_metadata()):
                res = pb.ExecutePlanResponse.FromString(item)
                which = res.WhichOneof("response_type")
                if shown and which in RESULTS:
                    show("<", getattr(res, which))
                yield item
        except grpc.RpcError as e:
            forward(e, context)

    return grpc.unary_stream_rpc_method_handler(handler)


def forward(e, context):
    context.set_trailing_metadata(e.trailing_metadata() or ())
    context.abort(e.code(), e.details())


def unary(channel, name):
    call = channel.unary_unary(SERVICE + name)

    def handler(raw, context):
        if name == "AnalyzePlan":
            req = pb.AnalyzePlanRequest.FromString(raw)
            ctx = pipeline_context(req.user_context)
            if ctx and SHOW["definitions"]:
                note(f"> AnalyzePlan {req.WhichOneof('analyze')}")
                for c in ctx:
                    show(">ctx", c)
        try:
            return call(raw, metadata=context.invocation_metadata())
        except grpc.RpcError as e:
            forward(e, context)

    return grpc.unary_unary_rpc_method_handler(handler)


def stream(channel, name):
    call = channel.unary_stream(SERVICE + name)

    def handler(raw, context):
        try:
            for item in call(raw, metadata=context.invocation_metadata()):
                res = pb.ExecutePlanResponse.FromString(item)
                which = res.WhichOneof("response_type")
                if which in RESULTS:
                    show("<", getattr(res, which))
                yield item
        except grpc.RpcError as e:
            forward(e, context)

    return grpc.unary_stream_rpc_method_handler(handler)


def start_proxy():
    channel = grpc.insecure_channel(f"localhost:{SERVER}")
    methods = {
        "ExecutePlan": execute(channel),
        "ReattachExecute": stream(channel, "ReattachExecute"),
    }
    for name in ("AnalyzePlan", "Config", "ReleaseExecute", "ReleaseSession", "Interrupt"):
        methods[name] = unary(channel, name)
    for name in ("ArtifactStatus", "FetchErrorDetails"):
        methods[name] = unary(channel, name)
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=16))
    handler = grpc.method_handlers_generic_handler("spark.connect.SparkConnectService", methods)
    server.add_generic_rpc_handlers((handler,))
    server.add_insecure_port(f"localhost:{PROXY}")
    server.start()
    return server


def start_server():
    log = open("/tmp/connect.log", "w")  # noqa: SIM115
    cmd = ["/opt/spark/bin/spark-submit", "--master", "local[2]"]
    cmd += ["--class", "org.apache.spark.sql.connect.service.SparkConnectServer"]
    cmd += ["--conf", "spark.ui.enabled=false", "--conf", "spark.sql.shuffle.partitions=2"]
    cmd += ["--conf", "spark.sql.warehouse.dir=/tmp/warehouse", "spark-internal"]
    proc = subprocess.Popen(cmd, cwd="/tmp", stdout=log, stderr=log)
    grpc.channel_ready_future(grpc.insecure_channel(f"localhost:{SERVER}")).result(timeout=120)
    return proc


# ---- part 1: the stock client

FILES = {
    "a_views.sql": (
        "CREATE MATERIALIZED VIEW a COMMENT 'numbers' AS SELECT id, id % 2 AS k FROM range(4);\n"
        "-- a comment between statements\n"
        "CREATE TEMPORARY VIEW t AS SELECT * FROM a;\n"
        "CREATE MATERIALIZED VIEW b PARTITIONED BY (k) TBLPROPERTIES ('p' = 'q')"
        " AS SELECT count(*) AS n, k FROM t GROUP BY k;\n"
    ),
    "b_streams.sql": (
        "CREATE STREAMING TABLE st;\nCREATE FLOW st_flow AS INSERT INTO st BY NAME SELECT * FROM STREAM a;\n"
    ),
    "c_python.py": (
        "from pyspark import pipelines as dp\n"
        "from pyspark.sql import SparkSession\n\n"
        "spark = SparkSession.active()\n\n\n"
        '@dp.materialized_view(comment="py", table_properties={"x": "y"}, partition_cols=["k"])\n'
        "def m():\n"
        '    return spark.read.table("a").where("id > 1")\n\n\n'
        "@dp.temporary_view\n"
        "def v():\n"
        '    return spark.sql("SELECT * FROM a")\n\n\n'
        'dp.create_streaming_table("sink_t", schema="id LONG, k LONG")\n\n\n'
        '@dp.append_flow(target="sink_t")\n'
        "def into_sink():\n"
        '    return spark.readStream.table("a")\n'
    ),
}


def project(name, files, extra=""):
    d = ROOT / name
    (d / "transformations").mkdir(parents=True, exist_ok=True)
    (d / "spark-pipeline.yml").write_text(
        f"name: {name}\nstorage: file://{d}/storage\n{extra}libraries:\n  - glob:\n      include: transformations/**\n"
    )
    for f, body in files.items():
        (d / "transformations" / f).write_text(body)
    return d


def pipelines(d, *args, definitions=False):
    SHOW["definitions"] = definitions
    note(f"\n$ spark-pipelines {' '.join(args)} --remote sc://localhost")
    cmd = ["/opt/spark/bin/spark-pipelines", *args, "--remote", f"sc://localhost:{PROXY}"]
    p = subprocess.run(cmd, cwd=d, capture_output=True, text=True)
    for line in clean(p.stdout + p.stderr).splitlines():
        if re.search(r"^\s*(at |File |\^|~)|WARN|^Traceback|log4j|^\s+\S.*\(.*\)$", line):
            continue
        note(f"  | {line[:400]}")
    note(f"  exit {p.returncode}")


def stock():
    note("===== the stock client")
    conf = "configuration:\n  spark.sql.shuffle.partitions: '3'\n"
    d = project("stock", FILES, conf)
    pipelines(d, "dry-run", definitions=True)
    pipelines(d, "run")
    pipelines(d, "run", "--refresh", "a", "--full-refresh", "st")
    pipelines(d, "run", "--full-refresh-all")
    bad = project("failing", {"x.sql": "CREATE MATERIALIZED VIEW f AS SELECT 1 / 0 AS x;\n"})
    pipelines(bad, "run")
    text = "CREATE MATERIALIZED VIEW p PARTITIONED BY (k) AS SELECT 1 AS k, 2 AS n;\n"
    pipelines(project("partition-first", {"x.sql": text}), "run")


# ---- part 2: commands the stock client does not send


class Raw:
    def __init__(self, spark):
        self.client = spark.client
        self.spark = spark

    def send(self, title, **command):
        """One pipeline command; returns its result message (None after an error)."""
        cmd = pb.Command()
        cmd.pipeline_command.SetInParent()
        for field, value in command.items():
            getattr(cmd.pipeline_command, field).CopyFrom(value)
        note(f"\n--- {title}")
        out = None
        try:
            for res in self.client.execute_command_as_iterator(cmd):
                for key, value in res.items():
                    if key == "pipeline_command_result":
                        out = value
                    if key.startswith("pipeline"):
                        show("<", value)
            note("  ok")
        except Exception as e:
            state = e.getSqlState() if hasattr(e, "getSqlState") else None
            cls = e.getErrorClass() if hasattr(e, "getErrorClass") else None
            note(f"  ! {type(e).__name__} class={cls} sqlstate={state}")
            for line in clean(str(e)).split("JVM stacktrace:")[0].splitlines():
                if line.strip():
                    note(f"  ! {line}")
        return out

    def graph(self, title="create", **fields):
        msg = pb.PipelineCommand.CreateDataflowGraph(**fields)
        res = self.send(title, create_dataflow_graph=msg)
        return res.create_dataflow_graph_result.dataflow_graph_id if res else ""

    def relation(self, df):
        return df._plan.to_proto(self.client).root

    def output(self, title, graph, name, kind=None, **fields):
        msg = pb.PipelineCommand.DefineOutput(dataflow_graph_id=graph, output_name=name, **fields)
        if kind is not None:
            msg.output_type = kind
        self.send(title, define_output=msg)

    def flow(self, title, graph, name, target, df=None, **fields):
        msg = pb.PipelineCommand.DefineFlow(
            dataflow_graph_id=graph, flow_name=name, target_dataset_name=target, **fields
        )
        if df is not None:
            msg.relation_flow_details.relation.CopyFrom(self.relation(df))
        self.send(title, define_flow=msg)

    def sql(self, title, graph, text, path="f.sql"):
        msg = pb.PipelineCommand.DefineSqlGraphElements(dataflow_graph_id=graph, sql_file_path=path, sql_text=text)
        self.send(title, define_sql_graph_elements=msg)

    def run(self, title, graph, storage="file:///tmp/wire/raw", **fields):
        msg = pb.PipelineCommand.StartRun(dataflow_graph_id=graph, **fields)
        if storage:
            msg.storage = storage
        self.send(title, start_run=msg)

    def drop(self, title, graph):
        msg = pb.PipelineCommand.DropDataflowGraph(dataflow_graph_id=graph)
        self.send(title, drop_dataflow_graph=msg)


def raw():
    from pyspark.sql.connect.session import SparkSession

    note("\n===== commands the stock client does not send")
    spark = SparkSession.builder.remote(f"sc://localhost:{SERVER}").create()
    r = Raw(spark)
    nope = "00000000-0000-0000-0000-000000000000"
    mv, table, view, sink = pb.MATERIALIZED_VIEW, pb.TABLE, pb.TEMPORARY_VIEW, pb.SINK
    df = spark.range(3)

    r.send("an empty pipeline command")
    r.graph("create: a catalog that does not exist", default_catalog="nope")
    r.graph("create: a database that does not exist", default_database="nope")
    r.output("define output: unknown graph", nope, "x", mv)
    r.flow("define flow: unknown graph", nope, "x", "x", df)
    r.sql("define SQL: unknown graph", nope, "CREATE MATERIALIZED VIEW x AS SELECT 1")
    r.run("run: unknown graph", nope)
    r.drop("drop: unknown graph", nope)
    r.output("define output: no graph id", "", "x", mv)

    g = r.graph("create: no fields")
    r.run("run: a graph with nothing in it", g)
    r.output("output: no type", g, "o0")
    r.output("output: no name", g, "", mv)
    r.output("output: materialized view", g, "o1", mv)
    r.output("output: the same name again", g, "o1", mv)
    r.output("output: the same name, another type", g, "O1", table)
    r.output("output: two-part name", g, "default.o2", table)
    r.output("output: unknown database", g, "nodb.o3", table)
    r.output("output: unknown catalog", g, "nocat.default.o3", table)
    r.output("output: four-part name", g, "a.b.c.d", table)
    r.output("output: temporary view", g, "v1", view)
    r.output("output: temporary view, qualified", g, "default.v2", view)
    details = pb.PipelineCommand.DefineOutput.SinkDetails(format="console")
    r.output("output: sink", g, "s1", sink, sink_details=details)
    r.output("output: sink, qualified", g, "default.s2", sink, sink_details=details)
    r.output("output: sink, no details", g, "s3", sink)
    r.flow("flow: no details", g, "o1", "o1")
    r.flow("flow: named as its target", g, "o1", "o1", df)
    r.flow("flow: the same name again", g, "o1", "o1", df)
    r.flow("flow: second flow into a materialized view", g, "o1b", "o1", df)
    r.flow("flow: once", g, "once1", "default.o2", df, once=True)
    r.flow("flow: two-part name", g, "default.f2", "default.o2", df)
    r.flow("flow: a target that is not defined", g, "f3", "missing", df)
    r.flow("flow: into the temporary view", g, "v1", "v1", df)
    r.run("run: this graph", g)
    r.drop("drop", g)
    r.drop("drop: again", g)
    r.run("run: after the drop", g)

    for title, text in (
        ("empty text", ""),
        ("only a comment", "-- nothing\n"),
        ("a query", "SELECT 1"),
        ("CREATE TABLE", "CREATE TABLE q1 (id INT)"),
        ("INSERT", "INSERT INTO q1 VALUES (1)"),
        ("DROP TABLE", "DROP TABLE IF EXISTS q1"),
        ("SET", "SET spark.sql.shuffle.partitions = 4; CREATE MATERIALIZED VIEW s1 AS SELECT 1 AS x"),
        ("USE an unknown database", "USE nodb"),
        ("USE DATABASE", "USE DATABASE default; CREATE MATERIALIZED VIEW s2 AS SELECT 1 AS x"),
        ("a syntax error", "CREATE MATERIALIZED VIEW s3 AS SELECT 1 1"),
        ("a materialized view with no query", "CREATE MATERIALIZED VIEW s4"),
        ("IF NOT EXISTS", "CREATE MATERIALIZED VIEW IF NOT EXISTS s5 AS SELECT 1 AS x"),
        ("a duplicate in one file", "CREATE MATERIALIZED VIEW s6 AS SELECT 1 AS x;" * 2),
        ("a streaming table with a batch query", "CREATE STREAMING TABLE s7 AS SELECT 1 AS x"),
        ("CREATE VIEW", "CREATE VIEW s8 AS SELECT 1 AS x"),
        ("a flow into nothing", "CREATE FLOW f1 AS INSERT INTO nothere BY NAME SELECT 1 AS x"),
        ("a flow without BY NAME", "CREATE STREAMING TABLE s9;CREATE FLOW f1 AS INSERT INTO s9 SELECT 1"),
        ("INSERT OVERWRITE flow", "CREATE FLOW f2 AS INSERT OVERWRITE s9 SELECT 1 AS x"),
    ):
        g = r.graph("create")
        r.sql(f"SQL: {title}", g, text)
        r.run(f"run (dry): {title}", g, dry=True)
        r.drop("drop", g)

    g = r.graph("create")
    r.sql("SQL: one view", g, "CREATE MATERIALIZED VIEW z1 AS SELECT 1 AS x")
    r.run("run: no storage", g, storage="")
    r.run("run: storage is a relative path", g, storage="rel/path")
    r.run("run: full_refresh_all and a selection", g, full_refresh_all=True, refresh_selection=["z1"])
    r.run(
        "run: one name in both selections",
        g,
        full_refresh_selection=["z1"],
        refresh_selection=["z1"],
    )
    r.run("run: a qualified name in the selection", g, refresh_selection=["spark_catalog.default.z1"])
    r.run("run", g)
    r.run("run: the same graph a second time", g)

    other = SparkSession.builder.remote(f"sc://localhost:{SERVER}").create()
    Raw(other).run("run: the graph of another session", g)


def main():
    print(f"# Captured from apache/spark {pyspark.__version__} running probe_wire.py (see README.md).")
    print("# `>` is sent by the client, `<` answered by the server, `|` printed by spark-pipelines.")
    print()
    os.environ["PYTHONWARNINGS"] = "ignore"
    parts = sys.argv[1:] or ["stock", "raw"]
    server = start_server()
    proxy = start_proxy()
    try:
        for part in parts:
            {"stock": stock, "raw": raw}[part]()
    finally:
        proxy.stop(0)
        server.terminate()
        server.wait(timeout=30)


if __name__ == "__main__":
    main()
    # The client sessions keep threads alive after their server has gone.
    sys.stdout.flush()
    os._exit(0)
