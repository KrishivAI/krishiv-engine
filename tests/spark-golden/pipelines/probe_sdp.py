# SPDX-License-Identifier: Apache-2.0
"""Record what Spark Declarative Pipelines does for the open questions of the pipelines design.

Runs inside the apache/spark image (see README.md). Prints one transcript; every scenario starts
in an empty folder with its own Derby metastore, so tables persist across the runs of a scenario.
"""

import os
import re
import shutil
import subprocess
import sys
from pathlib import Path

ROOT = Path("/tmp/probe")
HIVE = ["--conf", "spark.sql.catalogImplementation=hive", "--conf", "spark.ui.enabled=false"]


def sh(d, *cmd):
    p = subprocess.run(cmd, cwd=d, capture_output=True, text=True)
    return p.returncode, p.stdout + p.stderr


def clean(s):
    s = re.sub(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", "<uuid>", s)
    return re.sub(r"\d{4}-\d\d-\d\d \d\d:\d\d:\d\d: ", "", s)


KEEP = re.compile(
    r"^(Flow |Run |Starting run|Failed|Error)|\[[A-Z_.0-9]+\]|SQLSTATE|Exception:|Error:"
)
NOISE = re.compile(r"^\s*(at |\.\.\. )|WARN|UserWarning|File \"|^\s*\^|^Traceback|^\s*~")


def run(d, *args, note=""):
    code, out = sh(d, "/opt/spark/bin/spark-pipelines", *HIVE, *args)
    print(f"$ spark-pipelines {' '.join(args)}{'   # ' + note if note else ''}")
    seen = set()
    for line in clean(out).splitlines():
        if KEEP.search(line) and not NOISE.search(line) and line not in seen:
            if re.search(r"is (QUEUED|PLANNING|STARTING|RUNNING)\.$", line):
                continue
            seen.add(line)
            print(f"  {line[:600]}")
    print(f"  exit {code}")


def sql(d, *stmts):
    for s in stmts:
        code, out = sh(d, "/opt/spark/bin/spark-sql", *HIVE, "-S", "-e", s)
        lines = [x for x in clean(out).splitlines() if x.strip() and not NOISE.search(x)]
        if code:
            lines = [x for x in lines if KEEP.search(x)][:4] or lines[:4]
        lines = [x for x in lines if not re.search(r"incubator|log4j|logging level|SparkR", x)]
        print(f"$ spark-sql -e {s!r}")
        for x in lines[:20]:
            print(f"  {x[:600]}")
        print(f"  exit {code}")


def project(name, files, storage=None, spec="p"):
    d = ROOT / name
    d.mkdir(parents=True, exist_ok=True)
    shutil.rmtree(d / "transformations", ignore_errors=True)
    (d / "transformations").mkdir()
    yml = f"name: {spec}\n"
    if storage != "":
        yml += f"storage: file://{storage or d / 'storage'}\n"
    yml += "libraries:\n  - glob:\n      include: transformations/**\n"
    (d / "spark-pipeline.yml").write_text(yml)
    for f, body in files.items():
        (d / "transformations" / f).write_text(body)
    return d


def rows(d, name, ids):
    (d / name).mkdir(exist_ok=True)
    n = len(list((d / name).iterdir()))
    (d / name / f"f{n}.json").write_text("".join(f'{{"id": {i}}}\n' for i in ids))


def mv(name, query):
    return f"CREATE MATERIALIZED VIEW {name} AS {query};\n"


def stream(name, path):
    return (
        "from pyspark import pipelines as dp\n"
        "from pyspark.sql import SparkSession\n\n"
        f'@dp.table(name="{name}")\n'
        f"def {name}():\n"
        "    return SparkSession.active().readStream.schema('id long')"
        f'.json("file://{path}")\n'
    )


def tree(path):
    print(f"$ find {path.name}   (files; .crc left out)")
    for f in sorted(clean(str(p.relative_to(path))) for p in path.rglob("*") if p.is_file()):
        if not f.endswith(".crc"):
            print(f"  {f}")


def head(title):
    print(f"\n===== {title}", flush=True)


def counts(d, *tables):
    q = " UNION ALL ".join(f"SELECT '{t}', count(*), sum(id) FROM {t}" for t in tables)
    sql(d, f"SELECT * FROM ({q}) ORDER BY 1")


def s_layout():
    head("1. checkpoint layout under storage")
    d = project("layout", {})
    rows(d, "in", [1, 2])
    d = project("layout", {"s.py": stream("s", d / "in"), "a.sql": mv("a", "SELECT id FROM s")})
    run(d, "run")
    tree(d / "storage")
    run(d, "run", "--full-refresh-all")
    tree(d / "storage")


def s_removed():
    head("2. a dataset removed from the source")
    two = mv("a", "SELECT id FROM range(5)") + mv("b", "SELECT id FROM range(3)")
    d = project("removed", {"t.sql": two})
    run(d, "run")
    sql(d, "SHOW TABLES")
    project("removed", {"t.sql": mv("a", "SELECT id FROM range(5)")})
    run(d, "run", note="b removed from the source")
    sql(d, "SHOW TABLES")
    counts(d, "a", "b")


def s_unknown():
    head("3. a selection that names an unknown dataset")
    d = project("unknown", {"t.sql": mv("a", "SELECT id FROM range(5)")})
    run(d, "run", "--refresh", "nope")
    run(d, "run", "--full-refresh", "nope")
    run(d, "run", "--refresh", "a,nope")


def s_plain():
    head("4. CREATE MATERIALIZED VIEW outside a pipeline")
    d = project("plain", {})
    sql(
        d,
        "CREATE MATERIALIZED VIEW m AS SELECT 1 AS id",
        "CREATE OR REPLACE MATERIALIZED VIEW m AS SELECT 1 AS id",
        "REFRESH MATERIALIZED VIEW m",
        "CREATE STREAMING TABLE st AS SELECT 1 AS id",
    )


def s_dry():
    head("5. dry-run events")
    d = project("dry", {"t.sql": mv("a", "SELECT id FROM range(5)") + mv("b", "SELECT id FROM a")})
    run(d, "dry-run")
    sql(d, "SHOW TABLES")
    tree(d / "storage") if (d / "storage").exists() else print("  storage not created")
    project("dry", {"t.sql": mv("a", "SELECT missing FROM range(5)")})
    run(d, "dry-run", note="unresolved column")
    project("dry", {"t.sql": mv("a", "SELECT id FROM b") + mv("b", "SELECT id FROM a")})
    run(d, "dry-run", note="cycle")


def s_changed():
    head("6. a changed materialized view")
    d = project("changed", {"t.sql": mv("a", "SELECT id FROM range(5)")})
    run(d, "run")
    counts(d, "a")
    project("changed", {"t.sql": mv("a", "SELECT id FROM range(3)")})
    run(d, "run", note="same columns, range(5) -> range(3)")
    counts(d, "a")
    project("changed", {"t.sql": mv("a", "SELECT CAST(id AS STRING) AS id, 1 AS extra FROM range(3)")})
    run(d, "run", note="id becomes STRING, a column is added")
    sql(d, "DESCRIBE a")
    project("changed", {"t.sql": mv("a", "SELECT id FROM range(2)").replace("CREATE", "CREATE OR REPLACE")})
    run(d, "run", note="CREATE OR REPLACE MATERIALIZED VIEW in the pipeline file")


def s_selection():
    head("7. selection: a -> b -> c, a reads a JSON folder; a file is added before each run")
    d = project("sel", {})
    files = {
        "t.sql": mv("a", f"SELECT id FROM json.`file://{d / 'in'}`")
        + mv("b", "SELECT id FROM a")
        + mv("c", "SELECT id FROM b"),
        "s.py": stream("s", d / "sin"),
    }
    rows(d, "in", [1])
    rows(d, "sin", [1])
    project("sel", files)
    run(d, "run")
    counts(d, "a", "b", "c", "s")
    for i, args in enumerate(
        [
            ["--refresh", "b"],
            ["--refresh", "a"],
            ["--full-refresh", "a"],
            ["--refresh", "a,c"],
            ["--refresh", "a", "--full-refresh", "s"],
            ["--refresh", "s"],
            ["--refresh", "a", "--full-refresh", "a"],
            [],
        ],
        start=2,
    ):
        rows(d, "in", [i])
        rows(d, "sin", [i])
        run(d, "run", *args, note=f"after adding id {i} to both folders")
        counts(d, "a", "b", "c", "s")


def s_foreign():
    head("8. storage that already holds another pipeline's checkpoints")
    shared = ROOT / "shared-storage"
    p = project("fp", {}, storage=shared)
    rows(p, "in", [1, 2])
    project("fp", {"s.py": stream("s", p / "in")}, storage=shared)
    run(p, "run", note="pipeline p, table s over fp/in")
    counts(p, "s")
    r = project("fr", {"s.py": stream("s", p / "in")}, storage=shared, spec="r")
    run(r, "run", note="pipeline r, another catalog, table s over the same fp/in, same storage")
    counts(r, "s")
    q = project("fq", {}, storage=shared, spec="q")
    rows(q, "in", [10, 20, 30])
    project("fq", {"s.py": stream("s", q / "in")}, storage=shared, spec="q")
    run(q, "run", note="pipeline q, another catalog, table s over fq/in, same storage")
    counts(q, "s")
    tree(shared)


def s_nostorage():
    head("9. a pipeline spec without storage")
    d = project("nostorage", {"t.sql": mv("a", "SELECT id FROM range(5)")}, storage="")
    run(d, "run")
    run(d, "dry-run")


if __name__ == "__main__":
    scenarios = {k[2:]: v for k, v in globals().items() if k.startswith("s_")}
    for key in sys.argv[1:] or scenarios:
        os.makedirs(ROOT, exist_ok=True)
        scenarios[key]()
