# SPDX-License-Identifier: Apache-2.0
"""Builds the interface parity matrix (SQL, Python, Rust, JS/TS, PySpark) from the code.

Sources: the generated SQL function pages, ``krishiv-session/public-api.txt``, the Python and JS/TS
sources, the Connect coverage table and PySpark's public names (``tests/parity/pyspark-names.json``).
Nothing is imported or built. The matrix is not checked in: most feature changes would edit it.

    python3 -I tests/scripts/gen_parity_matrix.py --out DIR   # parity-matrix.md and .json
    python3 -I tests/scripts/gen_parity_matrix.py --check     # CI: every source still parses, no new P1 gap
    python3 -I tests/scripts/gen_parity_matrix.py --write-baseline   # accept the current P1 gaps
    python3 -I tests/scripts/gen_parity_matrix.py --write-capabilities   # rewrite tests/parity/capabilities.json

``--check`` fails when a source yields no names (its format changed, so a column would read "no"
everywhere), when a statement pairs with a method PySpark does not have, or when a P1 gap (a PySpark
name a surface lacks) is not in ``tests/parity/gap-baseline.json``. The baseline only shrinks: close a
gap and delete its line; ``--write-baseline`` rewrites it, and a diff that adds names needs a reason in
the PR. ``tests/parity/exceptions.json`` lists capabilities no Krishiv surface will have (``name``,
``surfaces``, ``reason``, ``decided``): they read ``exception`` instead of ``no`` or ``stub``, are never
gaps, and ``--check`` fails on a name the matrix does not know or a surface that has it after all.
``tests/parity/capabilities.json`` is the matrix as data for the tools that check against it (MCP, CLI,
web console); ``--check`` fails when it is stale and ``--write-capabilities`` rewrites it. For a new Spark release,
rewrite the snapshot from an unpacked ``pyspark`` package:

    python3 -I tests/scripts/gen_parity_matrix.py --snapshot-from $SPARK_HOME/python/pyspark
"""

from __future__ import annotations

import argparse
import ast
import json
import pathlib
import re
from collections import Counter

ROOT = pathlib.Path(__file__).resolve().parents[2]
SNAPSHOT = ROOT / "tests/parity/pyspark-names.json"
BASELINE = ROOT / "tests/parity/gap-baseline.json"
EXCEPTIONS = ROOT / "tests/parity/exceptions.json"
CAPABILITIES = ROOT / "tests/parity/capabilities.json"
SURFACES = ("python", "rust", "js")

# Method tables: PySpark class -> (PySpark file, Rust types, JS classes, JS exports counted too).
CLASSES = {
    "SparkSession": ("session.py", ["Session", "SessionBuilder"], ["Session"]),
    "DataFrame": ("dataframe.py", ["DataFrame"], ["DataFrame"]),
    "GroupedData": ("group.py", ["GroupedData"], ["GroupedData"]),
    "Column": ("column.py", ["Column"], ["Column"]),
    "Window": ("window.py", ["Window", "WindowSpec"], ["Window"]),
    "WindowSpec": ("window.py", ["WindowSpec"], ["WindowSpec"]),
    "DataFrameReader": ("readwriter.py", ["DataFrameReader"], ["Reader"]),
    "DataFrameWriter": ("readwriter.py", ["DataFrameWriter"], ["DataFrameWriter"]),
    "DataFrameWriterV2": ("readwriter.py", ["DataFrameWriterV2"], ["DataFrameWriterV2"]),
    "Catalog": ("catalog.py", ["Catalog"], []),
}

# SQL statement -> the PySpark methods (class.method) that do the same without SQL text.
STATEMENTS = {
    "SELECT": ["DataFrame.select"],
    "CREATE TABLE": ["Catalog.createTable"],
    "CREATE TABLE AS SELECT": ["DataFrameWriter.saveAsTable", "DataFrameWriterV2.create"],
    "REPLACE TABLE": ["DataFrameWriterV2.replace", "DataFrameWriterV2.createOrReplace"],
    "DROP TABLE": ["Catalog.dropTable"],
    "CREATE VIEW": [],
    "CREATE TEMPORARY VIEW": ["DataFrame.createTempView", "DataFrame.createOrReplaceTempView"],
    "CREATE GLOBAL TEMPORARY VIEW": [
        "DataFrame.createGlobalTempView",
        "DataFrame.createOrReplaceGlobalTempView",
    ],
    "DROP VIEW": ["Catalog.dropView", "Catalog.dropTempView"],
    "CREATE DATABASE": ["Catalog.createDatabase"],
    "DROP DATABASE": ["Catalog.dropDatabase"],
    "USE": ["Catalog.setCurrentDatabase", "Catalog.setCurrentCatalog"],
    "INSERT INTO": ["DataFrameWriter.insertInto", "DataFrameWriterV2.append"],
    "INSERT OVERWRITE": ["DataFrameWriterV2.overwrite", "DataFrameWriterV2.overwritePartitions"],
    "MERGE INTO": ["DataFrame.mergeInto"],
    "UPDATE": [],
    "DELETE": [],
    "TRUNCATE TABLE": ["Catalog.truncateTable"],
    "ANALYZE TABLE": ["Catalog.analyzeTable"],
    "REFRESH TABLE": ["Catalog.refreshTable"],
    "CACHE TABLE": ["Catalog.cacheTable"],
    "UNCACHE TABLE": ["Catalog.uncacheTable"],
    "CLEAR CACHE": ["Catalog.clearCache"],
    "SHOW DATABASES": ["Catalog.listDatabases"],
    "SHOW TABLES": ["Catalog.listTables"],
    "SHOW VIEWS": ["Catalog.listViews"],
    "SHOW COLUMNS": ["Catalog.listColumns"],
    "SHOW FUNCTIONS": ["Catalog.listFunctions"],
    "SHOW PARTITIONS": ["Catalog.listPartitions"],
    "SHOW TBLPROPERTIES": ["Catalog.getTableProperties"],
    "SHOW CREATE TABLE": ["Catalog.getCreateTableString"],
    "DESCRIBE TABLE": ["Catalog.getTable", "Catalog.listColumns"],
    "EXPLAIN": ["DataFrame.explain"],
    "SET": ["SparkSession.conf"],
    "ALTER TABLE": [],
    "CREATE FUNCTION": ["SparkSession.udf"],
    "GRANT / REVOKE": [],
}


def norm(name: str) -> str:
    """One key for `withColumn`, `with_column` and `WithColumn`."""
    return name.replace("_", "").lower()


def parse(path: pathlib.Path) -> ast.Module:
    return ast.parse(path.read_text(encoding="utf-8"), filename=str(path))


def raises_only(fn: ast.FunctionDef | ast.AsyncFunctionDef) -> bool:
    """Whether the body only raises an unsupported or not-implemented error."""
    body = [s for s in fn.body if not (isinstance(s, ast.Expr) and isinstance(s.value, ast.Constant))]
    if len(body) != 1 or not isinstance(body[0], ast.Raise) or body[0].exc is None:
        return False
    return bool(re.search(r"_unsupported|unsupported_feature|not_implemented", ast.dump(body[0])))


def public(name: str) -> bool:
    return not name.startswith("_")


def members(classes: dict[str, ast.ClassDef], name: str, seen: set[str] | None = None) -> dict[str, bool]:
    """Public methods and aliases of a class and its bases in `classes`: name -> is a stub."""
    seen = seen or set()
    if name in seen or name not in classes:
        return {}
    seen.add(name)
    node = classes[name]
    out: dict[str, bool] = {}
    for base in node.bases:
        if isinstance(base, ast.Name):
            out.update(members(classes, base.id, seen))
    for item in node.body:
        if isinstance(item, ast.FunctionDef | ast.AsyncFunctionDef) and public(item.name):
            out[item.name] = raises_only(item)
        elif isinstance(item, ast.Assign):
            for target in item.targets:
                if isinstance(target, ast.Name) and public(target.id):
                    source = item.value.id if isinstance(item.value, ast.Name) else None
                    out[target.id] = out.get(source, False) if source else False
        elif (
            isinstance(item, ast.AnnAssign)
            and isinstance(item.target, ast.Name)
            and item.value is not None
            and public(item.target.id)
        ):
            out[item.target.id] = False
    return out


def classes_in(*paths: pathlib.Path) -> dict[str, ast.ClassDef]:
    return {n.name: n for p in paths for n in parse(p).body if isinstance(n, ast.ClassDef)}


def exported(path: pathlib.Path) -> list[str]:
    """The names a module's `__all__` lists, `+ _OTHER` lists of the module included."""
    tree = parse(path)
    lists: dict[str, list[str]] = {}
    for node in tree.body:
        if isinstance(node, ast.Assign | ast.AnnAssign):
            target = node.targets[0] if isinstance(node, ast.Assign) else node.target
            if isinstance(target, ast.Name) and isinstance(node.value, ast.List | ast.Tuple):
                lists[target.id] = [
                    e.value for e in node.value.elts if isinstance(e, ast.Constant) and isinstance(e.value, str)
                ]
    names = list(lists.get("__all__", []))
    return names


def python_functions(pkg: pathlib.Path) -> dict[str, bool]:
    """`krishiv.sql.functions`: name -> is a stub."""
    sql = pkg / "sql"
    stubs: dict[str, bool] = {}
    for file in ("_generated_functions.py", "functions.py"):
        for node in parse(sql / file).body:
            if isinstance(node, ast.FunctionDef):
                stubs[node.name] = raises_only(node)
    names = exported(sql / "_generated_functions.py") + exported(sql / "functions.py")
    for node in parse(sql / "functions.py").body:
        if isinstance(node, ast.Assign | ast.AnnAssign):
            target = node.targets[0] if isinstance(node, ast.Assign) else node.target
            hand_written = isinstance(target, ast.Name) and target.id == "_HAND_WRITTEN"
            if hand_written and isinstance(node.value, ast.List | ast.Tuple):
                names += [e.value for e in node.value.elts if isinstance(e, ast.Constant) and isinstance(e.value, str)]
    defined = [n for n in stubs if public(n)]
    return {n: stubs.get(n, False) for n in sorted(set(names) | set(defined))}


def sql_functions() -> dict[str, str]:
    """SQL name -> "supported" / "partial" / "missing", from the generated function pages."""
    out = {}
    for page in sorted((ROOT / "docs/reference/sql/functions").glob("*.md")):
        text = page.read_text(encoding="utf-8")
        status = re.search(r"^\| Krishiv \| (.+?) \|$", text, re.M)
        if page.name == "index.md" or not status:
            continue
        title = re.search(r"^# `(.+?)`", text, re.M)
        cell = status.group(1)
        out[(title.group(1) if title else page.stem).lower()] = (
            "missing"
            if cell.startswith("Not implemented")
            else "partial"
            if cell.startswith("Partial")
            else "supported"
        )
    return out


def rust_api(text: str) -> tuple[set[str], dict[str, set[str]]]:
    """Public free functions of `functions` and the methods of every public type."""
    functions = set(re.findall(r"^pub (?:async )?fn krishiv_session::functions::(\w+)[(<]", text, re.M))
    methods: dict[str, set[str]] = {}
    pattern = r"^pub (?:const |async )?fn krishiv_session::(?:\w+::)*([A-Z]\w*)(?:<[^>]*>)?::(\w+)[(<]"
    for kind, name in re.findall(pattern, text, re.M):
        methods.setdefault(kind, set()).add(name)
    return functions, methods


def js_api(src: pathlib.Path) -> tuple[set[str], dict[str, set[str]]]:
    """Exported functions and the public members of every exported class of the JS/TS package."""
    functions: set[str] = set()
    classes: dict[str, set[str]] = {}
    for file in ("dataframe.ts", "session.ts", "writer.ts"):
        current = None
        for line in (src / file).read_text(encoding="utf-8").splitlines():
            if m := re.match(r"export class (\w+)", line):
                current = m.group(1)
                classes[current] = set()
            elif line.startswith("}"):
                current = None
            elif current is None:
                if m := re.match(r"export (?:async )?function (\w+)", line):
                    functions.add(m.group(1))
                elif line.startswith("export const "):
                    functions.update(re.findall(r"(?:const |, )(\w+) = ", line))
            elif "private" not in line.split("(")[0] and "@internal" not in line:
                pattern = r"  (?:static )?(?:readonly )?(?:async )?\*?(?:get )?(\w+)(?:[(<]|: )"
                if (m := re.match(pattern, line)) and m.group(1) != "constructor":
                    classes[current].add(m.group(1))
    # `lambda.ts` holds the builders the generator has no form for (written by hand, as Python's are).
    for file in sorted([*(src / "functions/generated").glob("*.ts"), src / "functions/lambda.ts"]):
        functions.update(re.findall(r"^export function (\w+)", file.read_text(encoding="utf-8"), re.M))
    return functions, classes


def rank(row: dict) -> str:
    """P1: a PySpark name the surface lacks. P2: in SQL, not in the surface. P3: Rust only."""
    if row["pyspark"]:
        return "P1"
    if row.get("sql") in ("supported", "partial"):
        return "P2"
    return "P3"


def status(name: str, have: dict[str, bool]) -> str:
    if name not in have:
        return "no"
    return "stub" if have[name] else "yes"


def pyspark_names(pyspark: pathlib.Path) -> dict:
    """The snapshot of an unpacked ``pyspark`` package: its version, functions and class members."""
    spark = pyspark / "sql"
    version = re.search(r"""__version__[^=]*=\s*['"]([^'"]+)""", (pyspark / "version.py").read_text(encoding="utf-8"))
    if not version:
        raise SystemExit(f"no __version__ in {pyspark / 'version.py'}")
    return {
        "version": version.group(1),
        "functions": sorted(set(exported(spark / "functions/__init__.py"))),
        "classes": {cls: sorted(members(classes_in(spark / file), cls)) for cls, (file, _, _) in CLASSES.items()},
    }


def source_problems(spark: dict, found: dict[str, int]) -> list[str]:
    """Why a matrix built from these inputs would be wrong; empty when it is usable."""
    problems = [f"{source}: no names found" for source, count in found.items() if not count]
    problems += [f"snapshot class {c}: no members" for c in CLASSES if not spark["classes"].get(c)]
    known = {f"{c}.{m}" for c, names in spark["classes"].items() for m in names}
    problems += [
        f"statement {statement}: PySpark has no {method}"
        for statement, methods in STATEMENTS.items()
        for method in methods
        if method not in known
    ]
    return problems


def build(snapshot: dict) -> tuple[dict, list[str]]:
    """The matrix, and the problems of its sources."""
    pkg = ROOT / "python/krishiv"
    if not pkg.is_dir():
        pkg = ROOT / "python/python/krishiv"
    api = (ROOT / "crates/krishiv-session/public-api.txt").read_text(encoding="utf-8")
    rust_functions, rust_methods = rust_api(api)
    js_functions, js_classes = js_api(ROOT / "js/src")
    sql = sql_functions()
    py = python_functions(pkg)
    spark_functions = snapshot["functions"]

    rust_by_key = {norm(n): n for n in rust_functions | rust_methods.get("Column", set())}
    js_by_key = {norm(n): n for n in js_functions | js_classes.get("Column", set())}
    functions = []
    spark_set = {n for n in spark_functions if n[:1].islower()}
    names = spark_set | {n for n in py if n[:1].islower()} | set(sql) | rust_functions
    for name in sorted(names):
        if not re.fullmatch(r"[A-Za-z_]\w*", name):
            continue  # operators have no function spelling
        functions.append(
            {
                "name": name,
                "pyspark": name in spark_set,
                "sql": sql.get(name.lower(), "no"),
                "python": status(name, py),
                "rust": "yes" if norm(name) in rust_by_key else "no",
                "js": "yes" if norm(name) in js_by_key else "no",
            }
        )

    ours = classes_in(*sorted((pkg / "sql").glob("*.py")))
    # `krishiv.sql.session.Catalog` is the class `spark.catalog` returns; `catalog.py` holds records.
    ours.update({n: c for n, c in classes_in(pkg / "sql/session.py").items() if n == "Catalog"})
    methods = []
    for cls, (_, rust_types, js_types) in CLASSES.items():
        theirs = set(snapshot["classes"].get(cls, []))
        mine = members(ours, cls)
        rust = {norm(m): m for t in rust_types for m in rust_methods.get(t, set())}
        js = {norm(m): m for t in js_types for m in js_classes.get(t, set())}
        keys = {norm(n) for n in theirs} | {norm(n) for n in mine}
        spelled = sorted(theirs | set(mine))
        for name in spelled:
            methods.append(
                {
                    "class": cls,
                    "name": name,
                    "pyspark": name in theirs,
                    "python": status(name, mine),
                    "rust": "yes" if norm(name) in rust else "no",
                    "js": "yes" if norm(name) in js else "no",
                }
            )
        for extra in sorted(k for k in set(rust) | set(js) if k not in keys):
            methods.append(
                {
                    "class": cls,
                    "name": rust.get(extra) or js[extra],
                    "pyspark": False,
                    "python": "no",
                    "rust": "yes" if extra in rust else "no",
                    "js": "yes" if extra in js else "no",
                }
            )

    by_method = {f"{m['class']}.{m['name']}": m for m in methods}
    statements = []
    for statement, equivalents in STATEMENTS.items():
        row = {"statement": statement, "pyspark_methods": equivalents}
        for surface in SURFACES:
            found = [e for e in equivalents if by_method.get(e, {}).get(surface) == "yes"]
            row[surface] = "yes" if found else "no"
        statements.append(row)

    coverage = json.loads((ROOT / "tests/connect/coverage.json").read_text(encoding="utf-8"))
    found = {
        "PySpark snapshot functions": len(spark_functions),
        "docs/reference/sql/functions": len(sql),
        "krishiv.sql.functions": len(py),
        "krishiv.sql classes": sum(name in ours for name in CLASSES),
        "public-api.txt functions": len(rust_functions),
        "public-api.txt methods": sum(
            len(rust_methods.get(t, set())) for _, types, _ in CLASSES.values() for t in types
        ),
        "js/src functions": len(js_functions),
        "js/src class members": sum(len(m) for m in js_classes.values()),
        "tests/connect/coverage.json": len(coverage),
    }
    data = {
        "schema": "krishiv.parity-matrix.v1",
        "pyspark_version": snapshot["version"],
        "functions": functions,
        "methods": methods,
        "statements": statements,
        "connect": [{k: c[k] for k in ("oneof", "field", "status", "refused")} for c in coverage],
    }
    return data, source_problems(snapshot, found)


def apply_exceptions(data: dict, exceptions: list[dict]) -> list[str]:
    """Marks each excepted capability `exception` on its surfaces; the problems of the list."""
    problems = []
    rows = {f["name"]: f for f in data["functions"]}
    rows.update({f"{m['class']}.{m['name']}": m for m in data["methods"]})
    seen = set()
    for entry in exceptions:
        name = entry.get("name", "")
        missing = [k for k in ("name", "surfaces", "reason", "decided") if not entry.get(k)]
        if missing:
            problems.append(f"exceptions.json {name or entry}: no {', '.join(missing)}")
            continue
        if name in seen:
            problems.append(f"exceptions.json {name}: listed twice")
        seen.add(name)
        row = rows.get(name)
        if row is None:
            problems.append(f"exceptions.json {name}: not a function or class.method of the matrix")
            continue
        for surface in entry["surfaces"]:
            if surface not in SURFACES:
                problems.append(f"exceptions.json {name}: unknown surface {surface}")
            elif row[surface] == "yes":
                problems.append(f"exceptions.json {name}: {surface} has it, drop the exception")
            else:
                row[surface] = "exception"
    return problems


def capabilities(data: dict, exceptions: list[dict]) -> dict:
    """The matrix as data: one entry per function or class method, its kind and each surface's state."""
    entries = [
        {"name": f["name"], "kind": "function", "sql": f["sql"], **{s: f[s] for s in SURFACES}}
        for f in data["functions"]
    ] + [
        {"name": f"{m['class']}.{m['name']}", "kind": "method", **{s: m[s] for s in SURFACES}} for m in data["methods"]
    ]
    counts = {}
    for kind, rows in (("functions", data["functions"]), ("methods", data["methods"])):
        spark = [r for r in rows if r["pyspark"]]
        counts[kind] = {"pyspark": len(spark), **{s: sum(r[s] == "yes" for r in spark) for s in SURFACES}}
    return {
        "schema": "krishiv.parity-capabilities.v1",
        "counts": counts,
        "pyspark_version": data["pyspark_version"],
        "states": ["yes", "no", "stub", "exception"],
        "exceptions": exceptions,
        "capabilities": entries,
    }


def capabilities_text(caps: dict) -> str:
    """One capability per line, so a diff shows the capability that changed."""
    head = {k: v for k, v in caps.items() if k != "capabilities"}
    body = ",\n".join(" " + json.dumps(e, separators=(",", ":")) for e in caps["capabilities"])
    return json.dumps(head, indent=1)[:-2] + ',\n "capabilities": [\n' + body + "\n ]\n}\n"


def gaps(rows: list[dict], surface: str) -> dict[str, list[str]]:
    """The rows `surface` lacks (a stub is lacking), by rank. A Rust-only name is P3 for the others."""
    out: dict[str, list[str]] = {"P1": [], "P2": [], "P3": []}
    for row in rows:
        if row[surface] in ("yes", "exception"):
            continue
        label = f"{row['class']}.{row['name']}" if "class" in row else row["name"]
        present = row["pyspark"] or row.get("sql") in ("supported", "partial") or row["rust"] == "yes"
        if present:
            out[rank(row)].append(label + (" (stub)" if row[surface] == "stub" else ""))
    return out


def markdown(data: dict, version: str) -> str:
    lines = [
        "# Interface parity matrix: SQL, Python, Rust, JS/TS against PySpark " + version,
        "",
        "Generated by `tests/scripts/gen_parity_matrix.py` (krishiv-engine) from the code; do not edit.",
        "",
        "Ranks: **P1** a PySpark name the surface lacks; **P2** in SQL, not in the surface; **P3** in the",
        "Rust API only. A *stub* is a Python name that only raises the unsupported-feature error and counts",
        "as lacking. Names match ignoring case and underscores for Rust and JS/TS (`withColumn` =",
        "`with_column`); Python must have PySpark's spelling.",
        "",
        "Limits: presence of a name, not equal signatures or behaviour. Rust and JS/TS reach any SQL",
        "function through SQL text (Rust also `expr` and `call_function`), so a function gap there is a",
        "missing typed builder, not a missing function. JS/TS is `js/src` on this commit: remote mode",
        "(Flight SQL) and embedded mode (#1050, which changes only `embedded.ts`) share these classes.",
        "",
        "## Summary",
        "",
        "| Table | PySpark names | " + " | ".join(f"{s} has" for s in ("Python", "Rust", "JS/TS")) + " |",
        "|---|---|---|---|---|",
    ]
    tables = [("functions", data["functions"])] + [
        (cls, [m for m in data["methods"] if m["class"] == cls]) for cls in CLASSES
    ]
    for title, rows in tables:
        spark = [r for r in rows if r["pyspark"]]
        counts = [f"{sum(r[s] == 'yes' for r in spark)}" for s in SURFACES]
        lines.append(f"| {title} | {len(spark)} | " + " | ".join(counts) + " |")
    implemented = sum(f["sql"] in ("supported", "partial") for f in data["functions"])
    lines += ["", f"SQL implements {implemented} function names.", ""]
    lines += ["| Surface | Table | P1 | P2 | P3 |", "|---|---|---|---|---|"]
    ranked = {}
    for surface in SURFACES:
        for title, rows in (("functions", data["functions"]), ("methods", data["methods"])):
            found = gaps(rows, surface)
            ranked[(surface, title)] = found
            lines.append(f"| {surface} | {title} | " + " | ".join(str(len(found[p])) for p in found) + " |")
    data["gaps"] = {f"{s}.{t}": found for (s, t), found in ranked.items()}
    for (surface, title), found in ranked.items():
        lines += ["", f"## {surface}: {title}", ""]
        for priority, names in found.items():
            if names:
                lines += [f"**{priority} ({len(names)}):** " + ", ".join(f"`{n}`" for n in names), ""]
    lines += [
        "## SQL statements and their method equivalents",
        "",
        "`yes`: the surface has at least one of the methods. The statement list and the pairing are the",
        "script's table; only presence is read from the code. All statements run as SQL text everywhere",
        "SQL runs.",
        "",
        "| Statement | PySpark methods | Python | Rust | JS/TS |",
        "|---|---|---|---|---|",
    ]
    for row in data["statements"]:
        methods = ", ".join(f"`{m}`" for m in row["pyspark_methods"]) or "none"
        lines.append(f"| {row['statement']} | {methods} | {row['python']} | {row['rust']} | {row['js']} |")
    lines += [
        "",
        "## Over Spark Connect",
        "",
        "Connect carries protocol messages, not method names, so this is the coverage table",
        "(`krishiv-connect/src/coverage.rs`) by message group; a PySpark method works over Connect when the",
        "messages it sends are `done`.",
        "",
        "| Group | done | partial | missing | out of scope |",
        "|---|---|---|---|---|",
    ]
    counts = Counter((c["oneof"], c["status"]) for c in data["connect"])
    for group in sorted({c["oneof"] for c in data["connect"]}):
        cells = [str(counts[(group, s)]) for s in ("done", "partial", "missing", "out of scope")]
        lines.append(f"| {group} | " + " | ".join(cells) + " |")
    for state in ("missing", "partial"):
        names = [f"`{c['oneof'].split('.')[0]}.{c['field']}`" for c in data["connect"] if c["status"] == state]
        lines += ["", f"**{state}:** " + ", ".join(names)]
    return "\n".join(lines) + "\n"


def p1_gaps(data: dict) -> dict[str, list[str]]:
    """The P1 gaps by `surface.table`, with the stub marker dropped so a stub that is fixed stays closed."""
    return {key: sorted(n.removesuffix(" (stub)") for n in found["P1"]) for key, found in data["gaps"].items()}


def new_gaps(current: dict[str, list[str]], baseline: dict[str, list[str]]) -> list[str]:
    return [f"{key}: {name}" for key, names in current.items() for name in names if name not in baseline.get(key, [])]


def main() -> None:
    args = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    mode = args.add_mutually_exclusive_group(required=True)
    mode.add_argument("--out", type=pathlib.Path, help="write the matrix into this directory")
    mode.add_argument("--check", action="store_true", help="fail when a source no longer parses")
    mode.add_argument("--write-baseline", action="store_true", help="accept the current P1 gaps")
    mode.add_argument("--write-capabilities", action="store_true", help="rewrite tests/parity/capabilities.json")
    mode.add_argument("--snapshot-from", type=pathlib.Path, help="rewrite the PySpark names snapshot")
    opts = args.parse_args()
    if opts.snapshot_from:
        SNAPSHOT.parent.mkdir(parents=True, exist_ok=True)
        text = json.dumps(pyspark_names(opts.snapshot_from), indent=1)
        SNAPSHOT.write_text(text + "\n", encoding="utf-8")
        return
    data, problems = build(json.loads(SNAPSHOT.read_text(encoding="utf-8")))
    exceptions = json.loads(EXCEPTIONS.read_text(encoding="utf-8")) if EXCEPTIONS.exists() else []
    problems += apply_exceptions(data, exceptions)
    if problems:
        raise SystemExit("parity matrix sources:\n" + "\n".join(f"  {p}" for p in problems))
    # `markdown` also adds the ranked gaps to `data`, so it runs before the JSON is written.
    text = markdown(data, data["pyspark_version"])
    current = p1_gaps(data)
    caps = capabilities_text(capabilities(data, exceptions))
    if opts.write_capabilities:
        CAPABILITIES.write_text(caps, encoding="utf-8")
        return
    if opts.write_baseline:
        BASELINE.write_text(json.dumps(current, indent=1) + "\n", encoding="utf-8")
        return
    if opts.check:
        baseline = json.loads(BASELINE.read_text(encoding="utf-8")) if BASELINE.exists() else {}
        added = new_gaps(current, baseline)
        if added:
            raise SystemExit(
                "new P1 parity gaps (a PySpark name a surface lacks; implement it or, with a reason in the PR, "
                "run --write-baseline):\n" + "\n".join(f"  {a}" for a in added)
            )
    if opts.check:
        have = CAPABILITIES.read_text(encoding="utf-8") if CAPABILITIES.exists() else ""
        if have != caps:
            raise SystemExit(
                "tests/parity/capabilities.json is stale: run "
                "`python3 -I tests/scripts/gen_parity_matrix.py --write-capabilities` and commit it"
            )
    if opts.out:
        opts.out.mkdir(parents=True, exist_ok=True)
        (opts.out / "parity-matrix.md").write_text(text, encoding="utf-8")
        (opts.out / "parity-matrix.json").write_text(json.dumps(data, indent=1) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
