# SPDX-License-Identifier: Apache-2.0
"""`docs_examples_run` (P3-T074, GL-7d): runs the docs' examples on the installed `krishiv` wheel.

    python tests/scripts/docs_examples_run.py                 # the quickstart, the migration guide, the notebooks
    python tests/scripts/docs_examples_run.py --all           # every docs/**/*.md page, and the notebooks
    python tests/scripts/docs_examples_run.py --page PATH     # one page
    python tests/scripts/docs_examples_run.py --list          # what would run
    python tests/scripts/docs_examples_run.py --new --base REF  # blocks added since REF with no marker or line

- Every ```python (or ```py) block runs, top to bottom, in one namespace per page.
- Every ```sql block runs statement by statement with `spark.sql(...).collect()` in the same page session
  (`spark` is `krishiv.session()` unless the page made one). A statement is a line that starts with `> `
  (Spark's documentation form, the output lines after it are ignored), or else the whole block split at `;`
  line ends. Lines that start with `--` are comments.
- A ```text block right after a ```sql block (only blank lines between) is the printed result of its last
  statement, as CSV with a header line and `NULL` for a null. It must equal the rows the run returns.
- A block marked `<!-- no-run: <reason> -->` on the line before its fence is skipped and counted by reason.
  The bare `<!-- no-run -->` is accepted; its reason is "not given".
- `tests/scripts/docs_examples_exceptions.txt` lists blocks of generated reference pages that cannot run yet
  (`page | block | reason`, `*` for a whole page). A listed block that runs cleanly fails the run as stale.
- Every notebook in docs/notebooks runs headless: its code cells execute in order in one namespace
  with the notebook's folder as the working directory. A notebook with stored outputs or execution
  counts fails (they are committed stripped).
- Each page runs in its own interpreter, so no session state leaks between pages. `--jobs N` pages run at once
  (default: one per CPU); the output stays in page order. A page with nothing to run starts no interpreter.

Needs `pip install "krishiv[pyarrow]"` in a clean virtualenv; no network.
The last line of a run is `summary: pages=… blocks_run=… skipped=… failures=…`, then the skip counts per reason.
"""

import csv
import json
import os
import pathlib
import re
import subprocess
import sys
import traceback
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from typing import Any

DOCS = pathlib.Path("docs")
PAGES = [DOCS / "get-started" / "index.md", DOCS / "guides" / "pyspark-migration.md"]
NO_RUN = re.compile(r"^<!-- no-run(?::\s*(.*?))?\s*-->\s*$")
EXCEPTIONS = pathlib.Path(__file__).with_name("docs_examples_exceptions.txt")
OPEN_FENCE = re.compile(r"^(\s*)(`{3,})(\S*)")
# (kind, source, skip_reason, printed_result) of one runnable block.
Step = tuple[str, str, str | None, str | None]


def _closes(line: str, ticks: str) -> bool:
    """A closing fence: only backticks, at least as many as the opener (CommonMark)."""
    run = line.strip()
    return bool(run) and set(run) == {"`"} and len(run) >= len(ticks)


def steps(text: str) -> list[Step]:
    """Return a step for each runnable fence, in page order. kind is 'python' or 'sql'."""
    out: list[Step] = []
    after_sql = False  # the last thing on the page, blank lines aside, is a ```sql block
    lines = text.split("\n")
    pending: str | None = None
    i = 0
    while i < len(lines):
        line = lines[i]
        mark = NO_RUN.match(line)
        if mark:
            pending = (mark.group(1) or "not given").strip()
            after_sql = False
            i += 1
            continue
        fence = OPEN_FENCE.match(line)
        if not fence:
            pending = None
            after_sql = after_sql and not line.strip()
            i += 1
            continue
        indent, ticks, lang = fence.group(1), fence.group(2), fence.group(3)
        body: list[str] = []
        i += 1
        # CommonMark: the close is the same character, at least as long as the opener, and nothing else on its line.
        while i < len(lines) and not _closes(lines[i], ticks):
            # A fence inside a list item is indented; strip the fence's indent from its body.
            body.append(lines[i][len(indent) :] if lines[i].startswith(indent) else lines[i].lstrip())
            i += 1
        i += 1  # the closing fence
        kind = "python" if lang in ("python", "py") else "sql" if lang == "sql" else None
        if kind:
            out.append((kind, "\n".join(body), pending, None))
        elif lang == "text" and after_sql:
            out[-1] = (*out[-1][:3], "\n".join(body))
        after_sql = kind == "sql"
        pending = None
    return out


def sql_statements(body: str) -> list[str]:
    """The statements of one ```sql block (see the module docstring)."""
    doc = [ln for ln in body.split("\n") if not ln.startswith("--")]
    quoted = [ln[2:].strip() for ln in body.split("\n") if ln.startswith("> ")]
    if quoted:
        return [q.rstrip(";").strip() for q in quoted if q.strip()]
    parts = re.split(r";[ \t]*(?:--[^\n]*)?(?:\n|$)", "\n".join(doc))
    return [p.strip() for p in parts if p.strip()]


def _cell(value: Any) -> str:
    """A value as the docs print it."""
    if value is None:
        return "NULL"
    return str(value).lower() if isinstance(value, bool) else str(value)


def check_printed(printed: str, columns: list[str], rows: list[Any]) -> None:
    """Fail when the result a page prints (CSV with a header) is not the result of the run."""
    want = list(csv.reader(printed.strip().splitlines()))
    got = [list(columns), *([_cell(v) for v in row] for row in rows)]
    if want != got:
        raise AssertionError(f"the page prints {want}, the run returned {got}")


def notebook_cells(nb: pathlib.Path) -> list[str]:
    data = json.loads(nb.read_text(encoding="utf-8"))
    cells = [c for c in data["cells"] if c["cell_type"] == "code"]
    dirty = [c for c in cells if c.get("outputs") or c.get("execution_count") is not None]
    if dirty:
        raise SystemExit(f"{nb}: outputs or execution counts are stored; strip them")
    return ["".join(c["source"]) for c in cells]


def exceptions() -> dict[tuple[str, str], str]:
    """`page | block | reason` lines; block is a 1-based block number or `*` for every runnable block of the page."""
    table: dict[tuple[str, str], str] = {}
    if not EXCEPTIONS.exists():
        return table
    for raw in EXCEPTIONS.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        page, block, reason = (f.strip() for f in line.split("|", 2))
        table[(page, block)] = reason
    return table


def new_blocks(page: str, head: str, base: str, table: dict[tuple[str, str], str]) -> list[tuple[str, int, str]]:
    """The runnable blocks of `head` that are not in `base`, with neither an inline marker nor an exception."""
    # A skipped block never ran: it does not stand for a copy of itself that will.
    seen = Counter((kind, body) for kind, body, inline, _ in steps(base) if inline is None)
    out: list[tuple[str, int, str]] = []
    for n, (kind, body, inline, _) in enumerate(steps(head), 1):
        if inline is not None:
            continue
        if seen[(kind, body)]:
            seen[(kind, body)] -= 1
        elif (page, "*") not in table and (page, str(n)) not in table:
            out.append((page, n, kind))
    return out


def list_new(base: str) -> int:
    """Print the new blocks under docs/ since `base`: only a run can tell whether they work. Never a failure."""

    def git(*args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(["git", *args], capture_output=True, encoding="utf-8", check=False)

    # -z: git quotes a non-ASCII name otherwise, and it would not end in ".md".
    changed = git("diff", "-z", "--name-only", "--no-renames", "--diff-filter=AM", base, "--", str(DOCS))
    if changed.returncode != 0:
        print(changed.stderr, file=sys.stderr)
        return 1
    table = exceptions()
    for page in changed.stdout.split("\0"):
        if not page.endswith(".md"):
            continue
        before = git("show", f"{base}:{page}")  # fails for an added page: every block is new
        head = pathlib.Path(page).read_text(encoding="utf-8")
        for name, n, kind in new_blocks(page, head, before.stdout if before.returncode == 0 else "", table):
            print(f"{name} | {n} | new {kind} block; it first runs in the merge queue")
    return 0


def _session():
    """The page's `spark`: the session the docs assume (`krishiv.session()`), made before the page's first block."""
    import krishiv  # ty: ignore[unresolved-import]  # the wheel under test, not the python/ env

    return krishiv.session()


def run_page(label: str, page: list[Step], exempt: dict[str, str]) -> dict[str, Any]:
    """Run one page's steps in one namespace. Every failing block is reported and the rest still run.

    A block is exempt when it has an inline `no-run` marker, or when the exceptions file lists its number or `*`.
    A numbered exception that now runs cleanly is stale: it is reported and the run fails, so the list shrinks.
    """
    result: dict[str, Any] = {"run": 0, "skipped": 0, "failed": 0, "reasons": {}, "stale": [], "failures": []}
    ns: dict = {"__name__": "__docs__"}
    if any(inline is None for _, _, inline, _ in page):
        ns["spark"] = _session()

    def skip(reason: str) -> None:
        result["skipped"] += 1
        result["reasons"][reason] = result["reasons"].get(reason, 0) + 1

    for n, (kind, body, inline, printed) in enumerate(page, 1):
        if inline is not None:
            skip(inline)
            continue
        numbered = exempt.get(str(n))
        try:
            if kind == "python":
                exec(compile(body, f"{label}#{n}", "exec"), ns)
            else:
                columns, rows = [], []
                for stmt in sql_statements(body):
                    df = ns["spark"].sql(stmt)
                    columns, rows = df.columns, df.collect()
                if printed is not None:
                    check_printed(printed, columns, rows)
        except KeyboardInterrupt:
            raise
        except BaseException as exc:  # also SystemExit and a Rust panic, which are not `Exception`s
            exempt_reason = numbered or exempt.get("*")
            if exempt_reason is not None:
                skip(exempt_reason)
                continue
            result["failed"] += 1
            first = str(exc).splitlines()[0] if str(exc) else ""
            result["failures"].append(f"block {n} ({kind}): {type(exc).__name__}: {first}")
            print(f"FAIL {label} {kind} block {n}: {type(exc).__name__}: {first}")
            traceback.print_exc()
            continue
        if numbered is not None:
            # A numbered exception that now runs cleanly is stale: report it and fail, so the list shrinks.
            result["stale"].append(f"block {n}")
            result["failed"] += 1
            print(f"STALE {label} block {n}: listed as exempt but it runs")
        result["run"] += 1
    return result


def notebook_job(nb: pathlib.Path) -> dict[str, Any]:
    nb = nb.resolve()
    result: dict[str, Any] = {"run": 0, "skipped": 0, "failed": 0, "reasons": {}, "stale": [], "failures": []}
    ns: dict = {"__name__": "__docs__"}
    before = pathlib.Path.cwd()
    os.chdir(nb.parent)
    try:
        for n, src in enumerate(notebook_cells(nb), 1):
            try:
                exec(compile(src, f"{nb}#{n}", "exec"), ns)
            except KeyboardInterrupt:
                raise
            except BaseException:  # also SystemExit and a Rust panic, which are not `Exception`s
                result["failed"] += 1
                result["failures"].append(f"cell {n}")
                print(f"FAIL {nb} cell {n}")
                traceback.print_exc()
                continue
            result["run"] += 1
    finally:
        os.chdir(before)
    return result


def all_pages() -> list[pathlib.Path]:
    return sorted(DOCS.rglob("*.md"))


def job_list(every: bool) -> list[pathlib.Path]:
    pages = all_pages() if every else PAGES
    return list(pages) + sorted((DOCS / "notebooks").glob("*.ipynb"))


def run_one(path: pathlib.Path) -> dict[str, Any]:
    if path.suffix == ".ipynb":
        return notebook_job(path)
    # Exception keys are repository-relative (the run starts at the repo root): make an absolute --page relative.
    rel = pathlib.Path(os.path.relpath(path.resolve(), pathlib.Path.cwd())).as_posix()
    exempt = {b: r for (p, b), r in exceptions().items() if p == rel}
    result = run_page(rel, steps(path.read_text(encoding="utf-8")), exempt)
    return result


def run_child(path: pathlib.Path) -> tuple[dict[str, Any], int, list[str], str]:
    """One page in a fresh interpreter: (result, exit code, its other output lines, its stderr)."""
    if path.suffix == ".md" and all(inline is not None for _, _, inline, _ in steps(path.read_text(encoding="utf-8"))):
        return run_one(path), 0, [], ""  # nothing to run: only its skips are counted
    proc = subprocess.run(
        [sys.executable, "-I", __file__, "--child", str(path)], capture_output=True, text=True, check=False
    )
    result: dict[str, Any] | None = None
    lines: list[str] = []
    for line in proc.stdout.splitlines():
        if line.startswith("RESULT "):
            result = json.loads(line[len("RESULT ") :])
        else:
            lines.append(line)
    if result is None:  # the interpreter ended inside a block: the rest of the page did not run
        lines.append(f"FAIL {path}: the page ended early, exit code {proc.returncode}")
        result = {"run": 0, "skipped": 0, "failed": 1, "reasons": {}}
    return result, proc.returncode, lines, proc.stderr


def main() -> int:
    args = sys.argv[1:]
    if "--new" in args:
        return list_new(args[args.index("--base") + 1])
    if "--child" in args:  # one page in this process; prints a RESULT line for the parent
        path = pathlib.Path(args[args.index("--child") + 1])
        result = run_one(path)
        print("RESULT " + json.dumps(result))
        return 0 if result["failed"] == 0 else 1
    targets = [pathlib.Path(args[args.index("--page") + 1])] if "--page" in args else job_list("--all" in args)
    if "--list" in args:
        for t in targets:
            print(t, len(steps(t.read_text(encoding="utf-8"))) if t.suffix == ".md" else "notebook")
        return 0
    total: dict[str, Any] = {"pages": 0, "run": 0, "skipped": 0, "failed": 0, "reasons": {}}
    jobs = int(args[args.index("--jobs") + 1]) if "--jobs" in args else os.cpu_count() or 1
    with ThreadPoolExecutor(max_workers=jobs) as pool:
        for t, (result, code, lines, stderr) in zip(targets, pool.map(run_child, targets), strict=True):
            for line in lines:
                print(line)
            if code != 0:
                if result["failed"] == 0:
                    result["failed"] = 1
                    print(f"FAIL {t}: child exited {code}")
                # Print the traceback whenever the child failed, even when it counted its own failures.
                print(stderr[-2000:], file=sys.stderr)
            total["pages"] += 1
            total["run"] += result["run"]
            total["skipped"] += result["skipped"]
            total["failed"] += result["failed"]
            for reason, count in result["reasons"].items():
                total["reasons"][reason] = total["reasons"].get(reason, 0) + count
            if result["failed"] == 0 and code == 0:
                print(f"ok   {t} ({result['run']} run, {result['skipped']} skipped)", flush=True)
    print(
        f"summary: pages={total['pages']} blocks_run={total['run']} skipped={total['skipped']} "
        f"failures={total['failed']}"
    )
    for reason, count in sorted(total["reasons"].items(), key=lambda kv: -kv[1]):
        print(f"  skipped {count:5d}  {reason}")
    return 0 if total["failed"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
