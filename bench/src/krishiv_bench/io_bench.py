# SPDX-License-Identifier: Apache-2.0
"""``krishiv-io-bench``: scan and write each file format on Krishiv, Spark, DuckDB and Polars (BENCH-IO).

A case is (format, operation). ``scan`` reads the neutral input of ``io_data`` and computes its summary row;
``write`` reads the Parquet input and writes the format. Every run's output is checked against the source's summary,
and a case whose answer differs is reported ``wrong`` and has no time. An engine that has no API for a case is
``unsupported``; one that raises is ``failed`` with the error. Engines take turns, their order rotating by iteration.
"""

from __future__ import annotations

import argparse
import contextlib
import functools
import json
import os
import shutil
import statistics
import subprocess
import sys
import tempfile
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, ClassVar
from urllib.parse import urlsplit

from . import io_clickbench, io_data, io_formats, io_objects, io_tables
from .abba import bench_lock
from .adapters import Dataset, make_engine
from .adapters.base import Measure
from .adapters.proc_mem import LocalProc
from .paths import data_root, results_dir

OPS = ("scan", "write")
SPARK_ENGINES = ("krishiv-connect", "spark-connect")
ENGINES = (*SPARK_ENGINES, "duckdb", "polars")


NOT_MEASURED = "Hudi (its connector is not merged), Paimon and Lance (no connector)"


def check_owns(container: str, remote: str) -> None:
    """A ``RuntimeError`` unless ``container`` is on this host and serves the port of ``remote``, which the probes and
    the kill act on."""
    daemon = None if os.environ.get("DOCKER_CONTEXT") else os.environ.get("DOCKER_HOST")  # the context overrides
    if not daemon:
        inspect = ["docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}"]
        daemon = subprocess.run(inspect, check=True, capture_output=True, text=True).stdout.strip()
    # A port of another host's daemon says nothing about what listens here.
    if not daemon.startswith(("unix://", "npipe://")):
        raise RuntimeError(f"the Docker daemon at {daemon} is not known to be on this host")
    command = ["docker", "port", container, "15002/tcp"]
    published = subprocess.run(command, check=True, capture_output=True, text=True).stdout.split()
    server = urlsplit(remote)
    host = "127.0.0.1" if server.hostname == "localhost" else server.hostname
    # A port published on 0.0.0.0 is reachable at every address of this host; another address is another server.
    if not {f"{host}:{server.port}", f"0.0.0.0:{server.port}"} & set(published):
        raise RuntimeError(f"{container} does not serve {remote}: it is another server's")


class Unsupported(Exception):
    """The engine has no reader or writer for the format."""


class Driver:
    """One engine's scan and write of a format, over the adapter that holds its session and measures it."""

    NO_WRITE: ClassVar[tuple[str, ...]] = ()  # formats this engine does not write here

    def __init__(self, name: str):
        self.name = name
        self.engine: Any = make_engine(name)
        if name == "spark-connect":  # the port the compose file publishes the container's server on
            self.engine.remote = f"sc://127.0.0.1:{os.environ.get('SPARK_CONNECT_PORT') or 15002}"

    def setup(self, root: Path) -> None:
        # Before the engine starts, so that a failure here leaves no server behind.
        tmp = data_root() / "tmp"
        tmp.mkdir(parents=True, exist_ok=True)
        # A new directory, not one named by the process id: runs in other PID namespaces share the data root.
        self.own = Path(tempfile.mkdtemp(prefix="io-bench-", dir=tmp))
        self.out = self.own / self.name
        self.out.mkdir()
        try:
            self.engine.setup(Dataset("io-bench", 0, root, []))
        except BaseException:
            with contextlib.suppress(Exception):  # or the session it made stays PySpark's default
                self.engine.teardown()
            shutil.rmtree(self.own, ignore_errors=True)
            raise

    def load(self, fmt: str) -> None:
        """What ``fmt`` needs before its scan or write, outside the measured time."""

    def load_objects(self) -> None:
        """What a scan on object storage needs, outside the measured time."""

    def scan(self, fmt: str, path: str) -> list:
        raise NotImplementedError

    def write(self, fmt: str, source: str, target: str) -> None:
        raise NotImplementedError

    def target(self, fmt: str) -> tuple[str, Path | None]:
        """A fresh output path as the engine sees it, and as this host does (None when the host cannot read it)."""
        path = self.out / fmt
        shutil.rmtree(path, ignore_errors=True)
        path.unlink(missing_ok=True)
        return str(path), path

    def source(self, path: Path) -> str:
        return str(path)

    def object_path(self, prefix: str) -> str:
        return f"s3://{io_tables.BUCKET}/{prefix}"

    def scan_objects(self, path: str) -> list:
        """The summary of the Parquet files under ``path``."""
        raise Unsupported

    def teardown(self) -> None:
        try:
            self.engine.teardown()
        finally:
            shutil.rmtree(self.own, ignore_errors=True)


class SparkDriver(Driver):
    """Spark, and Krishiv over Spark Connect: the same DataFrame calls. A Spark in a container sees the data root
    read-only at its mount, so it writes to a directory of its own inside the container."""

    def setup(self, root: Path) -> None:
        if self.engine.container:  # ``SPARK_CONNECT_PORT`` may select a server that the container does not run
            check_owns(self.engine.container, self.engine.remote)
        super().setup(root)
        self.scratch = f"/tmp/krishiv-io-bench-{io_tables.RUN}-{self.name}" if self.engine.container else None

    def object_path(self, prefix: str) -> str:
        return f"s3a://{io_tables.BUCKET}/{prefix}"

    def source(self, path: Path) -> str:
        if not self.engine.container:
            return str(path)
        return str(path).replace(str(data_root()), self.engine.cdata, 1)

    def target(self, fmt: str) -> tuple[str, Path | None]:
        if self.scratch is None:
            return super().target(fmt)
        path = f"{self.scratch}/{fmt}"
        # A new target for each run: nothing to delete inside the measured time, and no old output to read back.
        subprocess.run(["docker", "exec", self.engine.container, "rm", "-rf", path], check=True)
        return path, None

    def _options(self, fmt: str) -> dict[str, str]:
        # Spark's CSV escapes a quote with a backslash by default; the neutral files double it (RFC 4180).
        return {
            "csv": {"header": "true", "escape": '"'},
            "xml": {"rowTag": "ROW", "rootTag": "ROWS"},
            "excel": {"headerRows": "1"},
        }.get(fmt, {})

    def _check_has(self, fmt: str) -> None:
        if fmt == "excel" and self.name != "krishiv-connect":  # Apache Spark has no Excel source
            raise Unsupported

    def scan_objects(self, path: str) -> list:
        return self.scan("parquet", path)

    def scan(self, fmt: str, path: str) -> list:
        self._check_has(fmt)
        if fmt == "protobuf":
            from pyspark.sql.protobuf.functions import from_protobuf

            frame = self.engine.spark.read.parquet(path)
            frame = frame.select(
                from_protobuf("value", io_formats.MESSAGE, binaryDescriptorSet=io_formats.descriptor()).alias("r")
            ).select("r.*")
        else:
            reader = self.engine.spark.read.format(fmt).options(**self._options(fmt))
            if fmt in ("csv", "json", "xml", "excel"):
                reader = reader.schema(io_data.SCHEMA_DDL)
            frame = reader.load(path)
        row = frame.selectExpr(*io_data.summary_exprs(fmt)).collect()[0]
        return io_data.normalise(tuple(row))

    def write(self, fmt: str, source: str, target: str) -> None:
        # Excel is read only, on the one engine that reads it; Krishiv has no ORC writer.
        if fmt == "excel" or (fmt == "orc" and self.name == "krishiv-connect"):
            raise Unsupported
        frame = self.engine.spark.read.parquet(source)
        if fmt == "text":
            frame = frame.selectExpr("note AS value")
        if fmt == "protobuf":
            from pyspark.sql.functions import col, struct
            from pyspark.sql.protobuf.functions import to_protobuf

            fields = [col(c).cast("string").alias(c) if c == "day" else col(c) for c in io_data.COLUMNS]
            message = to_protobuf(struct(*fields), io_formats.MESSAGE, binaryDescriptorSet=io_formats.descriptor())
            frame.select(message.alias("value")).write.mode("overwrite").parquet(target)
            return
        frame.write.format(fmt).options(**self._options(fmt)).mode("overwrite").save(target)

    def teardown(self) -> None:
        if self.scratch is not None:
            subprocess.run(["docker", "exec", self.engine.container, "rm", "-rf", self.scratch], check=False)
        super().teardown()


class _OwnProcess:
    """Peak RSS and CPU seconds of this process, without its children."""

    def __init__(self) -> None:
        self.process = LocalProc("self")
        self.cpu0 = 0.0

    def begin(self) -> None:
        self.process.reset()
        self.cpu0 = self.process.read()[2]

    def end(self) -> Measure:
        _, peak, cpu = self.process.read()
        return Measure(peak_rss_bytes=peak, cpu_seconds=cpu - self.cpu0)


def _quoted(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


class DuckDBDriver(Driver):
    NO_WRITE: ClassVar[tuple[str, ...]] = ("avro",)  # DuckDB's reader is what checks Avro output
    _READ: ClassVar[dict[str, str]] = {
        "parquet": "read_parquet({p})",
        "csv": "read_csv({p}, header=true, columns={cols})",
        "json": "read_json({p}, columns={cols})",
        "avro": "read_avro({p})",
        "vortex": "read_vortex({p})",
    }
    _COLUMNS = "{id:'BIGINT',category:'VARCHAR',amount:'DOUBLE',qty:'INTEGER',day:'DATE',note:'VARCHAR'}"

    def load(self, fmt: str) -> None:
        if fmt not in self._READ:
            raise Unsupported
        if fmt in ("avro", "vortex"):
            self.engine.con.execute(f"INSTALL {fmt}")
            self.engine.con.execute(f"LOAD {fmt}")

    def scan(self, fmt: str, path: str) -> list:
        src = self._READ[fmt].format(p=_quoted(path), cols=self._COLUMNS)
        select = ", ".join(e.replace("AS STRING", "AS VARCHAR") for e in io_data.summary_exprs(fmt))
        return io_data.normalise(self.engine.con.execute(f"SELECT {select} FROM {src}").fetchone())

    def load_objects(self) -> None:
        con = self.engine.con
        con.execute("INSTALL httpfs")
        con.execute("LOAD httpfs")
        con.execute(
            "CREATE OR REPLACE SECRET io_bench (TYPE s3, KEY_ID {}, SECRET {}, ENDPOINT {}, URL_STYLE 'path', "
            "USE_SSL false)".format(*(_quoted(io_tables.MINIO[k]) for k in ("access_key", "secret_key", "endpoint")))
        )

    def scan_objects(self, path: str) -> list:
        con = self.engine.con
        select = ", ".join(e.replace("AS STRING", "AS VARCHAR") for e in io_data.summary_exprs("parquet"))
        src = f"read_parquet({_quoted(path + '/*.parquet')})"
        return io_data.normalise(con.execute(f"SELECT {select} FROM {src}").fetchone())

    def write(self, fmt: str, source: str, target: str) -> None:
        options = "FORMAT csv, HEADER true" if fmt == "csv" else f"FORMAT {fmt}"
        self.engine.con.execute(f"COPY (FROM read_parquet({_quoted(source)})) TO {_quoted(target)} ({options})")


class PolarsDriver(Driver):
    _FORMATS = ("parquet", "csv", "json", "avro")

    def setup(self, root: Path) -> None:
        super().setup(root)
        # Polars runs in this process, and a Krishiv server of the same run is a child of it: measure this process
        # only, as the DuckDB adapter does, not the adapter's process tree.
        own = _OwnProcess()
        self.engine.begin_measure, self.engine.end_measure = own.begin, own.end

    def _frame(self, fmt: str, path: str):
        import polars as pl

        if fmt not in self._FORMATS:
            raise Unsupported
        schema = {
            "id": pl.Int64,
            "category": pl.String,
            "amount": pl.Float64,
            "qty": pl.Int32,
            "day": pl.Date,
            "note": pl.String,
        }
        if fmt == "parquet":
            return pl.scan_parquet(path)
        if fmt == "csv":
            return pl.scan_csv(path, schema=schema)
        if fmt == "json":
            return pl.scan_ndjson(path, schema=schema)
        return pl.read_avro(path).lazy()

    def scan_objects(self, path: str) -> list:
        import polars as pl

        options = {
            "aws_access_key_id": io_tables.MINIO["access_key"],
            "aws_secret_access_key": io_tables.MINIO["secret_key"],
            "aws_endpoint_url": f"http://{io_tables.MINIO['endpoint']}",
            "aws_region": "us-east-1",
            "aws_allow_http": "true",
        }
        return self._summary(pl.scan_parquet(f"{path}/*.parquet", storage_options=options))

    def scan(self, fmt: str, path: str) -> list:
        return self._summary(self._frame(fmt, path))

    def _summary(self, frame) -> list:
        import polars as pl

        day = pl.col("day").cast(pl.String)
        key = pl.col("id").cast(pl.Int64) + 1
        cents = (pl.col("amount") * 100).round().cast(pl.Int64)
        day_number = day.str.replace_all("-", "").cast(pl.Int64) % 1000000
        note_number = pl.col("note").str.extract(r"([0-9]+)$", 1).cast(pl.Int64)
        category_number = pl.col("category").str.slice(1).cast(pl.Int64)

        def placed(value):
            return (key * (value + 1)) % io_data.PRIME

        row = (
            frame.select(
                pl.len().alias("rows"),
                *(pl.col(c).count().alias(f"count_{c}") for c in io_data.COLUMNS),
                pl.col("id").cast(pl.Int64).sum().alias("ids"),
                pl.col("qty").cast(pl.Int64).sum().alias("qtys"),
                (pl.col("id").cast(pl.Int64) * pl.col("qty").cast(pl.Int64)).sum().alias("id_qtys"),
                placed(pl.col("qty").cast(pl.Int64) ** 2).sum().alias("key_qtys"),
                # SQL's sum of no values is NULL; Polars gives 0.
                pl.when(pl.col("amount").count() > 0).then(cents.sum()).alias("cents"),
                pl.when(pl.col("amount").count() > 0).then(placed(cents).sum()).alias("key_cents"),
                placed(day_number).sum().alias("key_days"),
                placed(note_number).sum().alias("key_notes"),
                placed(category_number).sum().alias("key_categories"),
                pl.col("category").n_unique().alias("categories"),
                pl.col("note").str.len_chars().sum().alias("chars"),
                *(
                    pl.when(pl.col("note").str.starts_with(f"{w} "))
                    .then(pl.col("id") + 1)
                    .otherwise(0)
                    .sum()
                    .alias(f"w{i}")
                    for i, w in enumerate(io_data.WORDS)
                ),
                *(
                    pl.when(pl.col("category").str.starts_with(f"c{h}") & (pl.col("category").str.len_chars() == 4))
                    .then(pl.col("id") + 1)
                    .otherwise(0)
                    .sum()
                    .alias(f"c{h}")
                    for h in range(5)
                ),
                day.min().alias("first"),
                day.max().alias("last"),
            )
            .collect()
            .row(0)
        )
        return io_data.normalise(row)

    def write(self, fmt: str, source: str, target: str) -> None:
        import polars as pl

        if fmt not in self._FORMATS:
            raise Unsupported
        frame = pl.scan_parquet(source)
        if fmt == "parquet":
            frame.sink_parquet(target)
        elif fmt == "csv":
            frame.sink_csv(target)
        elif fmt == "json":
            frame.sink_ndjson(target)
        else:
            frame.collect().write_avro(target, name="row")  # without a name the header is not valid Avro


def make_driver(name: str) -> Driver:
    if name in SPARK_ENGINES:
        return SparkDriver(name)
    if name == "duckdb":
        return DuckDBDriver(name)
    if name == "polars":
        return PolarsDriver(name)
    raise SystemExit(f"unknown engine {name!r}; available: {', '.join(ENGINES)}")


def can_scan(engine: str, fmt: str) -> bool:
    """Whether ``engine`` has a reader of ``fmt``: only then is its input written."""
    if engine == "duckdb":
        return fmt in DuckDBDriver._READ
    if engine == "polars":
        return fmt in PolarsDriver._FORMATS
    return fmt != "excel" or engine == "krishiv-connect"


def run_once(driver: Driver, rows: int, fmt: str, op: str, expected: list) -> dict[str, Any]:
    """One measured run and its check. The check of a written output is after the clock."""
    host: Path | None = None
    if op == "scan":
        path = driver.source(io_data.input_path(rows, fmt))
    else:
        path = driver.source(io_data.input_path(rows, "parquet"))
        target, host = driver.target(fmt)
    if op == "write" and fmt in driver.NO_WRITE:  # before load, which may download an extension
        raise Unsupported
    driver.load(fmt)
    driver.engine.begin_measure()
    t0 = time.perf_counter()
    try:
        answer = driver.scan(fmt, path) if op == "scan" else driver.write(fmt, path, target)
        seconds = time.perf_counter() - t0
    finally:
        measure = driver.engine.end_measure()
    size = None
    if op == "write":
        if host is None:  # written inside a container: only the writer can read it back
            answer = driver.scan(fmt, target)
        else:
            answer = io_data.neutral_summary(fmt, host)
            size = sum(p.stat().st_size for p in io_data.data_files(host))
    else:
        size = io_data.input_path(rows, fmt).stat().st_size
    return {
        "status": "ok" if answer == expected else "wrong",
        "answer": answer,
        "seconds": seconds,
        "bytes": size,
        "cpu_seconds": measure.cpu_seconds,
        "peak_rss_bytes": measure.peak_rss_bytes,
    }


def combine(samples: list[dict[str, Any]], rows: int, expected: list, warmup: int = 0) -> dict[str, Any]:
    """A case's result from its samples: one wrong or failed sample, warm-up included, decides the case, which then
    has no time. The times are those of the samples after the first ``warmup``."""
    for bad in ("wrong", "failed", "unsupported"):
        for s in samples:
            if s["status"] == bad:
                extra = {"answer": s["answer"], "expected": expected} if bad == "wrong" else {}
                return {"status": bad, **({"error": s["error"]} if "error" in s else {}), **extra}

    samples = samples[warmup:]

    def median(key: str):
        values = [s[key] for s in samples if s[key] is not None]
        return statistics.median(values) if values else None

    seconds = median("seconds")
    peaks = [s["peak_rss_bytes"] for s in samples if s["peak_rss_bytes"] is not None]
    size = median("bytes")
    return {
        "status": "ok",
        "seconds": seconds,
        "seconds_all": [s["seconds"] for s in samples],
        "rows": rows,
        "rows_per_s": rows / seconds,
        "mb_per_s": size / 1e6 / seconds if size is not None else None,
        "bytes": size,
        "cpu_seconds": median("cpu_seconds"),
        "peak_rss_bytes": max(peaks, default=None),  # the harness's meaning: over all timed samples
    }


def run_cases(
    drivers: list[Driver], rows: int, formats: list[str], ops: list[str], iterations: int, warmup: int = 0
) -> list[dict[str, Any]]:
    out = []
    for fmt in formats:
        expected = io_data.source_summary(rows, fmt)
        for op in ops:
            samples: dict[str, list[dict]] = {d.name: [] for d in drivers}
            for i in range(warmup + iterations):
                for driver in drivers[i % len(drivers) :] + drivers[: i % len(drivers)]:
                    done = samples[driver.name]
                    if done and done[-1]["status"] != "ok":
                        continue
                    try:
                        done.append(run_once(driver, rows, fmt, op, expected))
                    except Unsupported:
                        done.append({"status": "unsupported"})
                    except Exception as e:  # an engine's error is a result of the case, not the end of the run
                        done.append({"status": "failed", "error": f"{type(e).__name__}: {e}"[:500]})
            for driver in drivers:
                result = combine(samples[driver.name], rows, expected, warmup)
                out.append({"format": fmt, "op": op, "engine": driver.name, **result})
                print(f"{fmt:8} {op:6} {driver.name:16} {result['status']}", file=sys.stderr, flush=True)
    return out


def run_table_cases(
    drivers: list[Driver], rows: int, tables: list[str], iterations: int, warmup: int = 0
) -> list[dict[str, Any]]:
    """The table steps, on the engines that run Spark SQL; the others are ``unsupported``."""
    out = []
    source = io_data.input_path(rows, "parquet")
    for table in tables:
        want = io_tables.expected(source)
        samples: dict[str, dict[str, list[dict]]] = {d.name: {s: [] for s in io_tables.STEPS} for d in drivers}
        for i in range(warmup + iterations):
            for driver in drivers[i % len(drivers) :] + drivers[: i % len(drivers)]:
                if not isinstance(driver, SparkDriver):
                    for done in samples[driver.name].values():
                        done.append({"status": "unsupported"})
                    continue
                try:
                    # a new table: Spark keeps a path table it has seen
                    if table == "delta":
                        target, _ = driver.target(f"{table}-{i}")
                    else:
                        target = f"{io_tables.NAMESPACE}.{driver.name.replace('-', '_')}_{io_tables.RUN}_{i}"
                    life = io_tables.lifecycle(driver, table, driver.source(source), target, want)
                except Exception as e:  # no target for the table: its steps fail, the run goes on
                    life = dict.fromkeys(io_tables.STEPS, _failed(e))
                for step, sample in life.items():
                    samples[driver.name][step].append(sample)
        step_rows = io_tables.step_rows(want, rows)
        for step in io_tables.STEPS:
            for driver in drivers:
                result = combine(samples[driver.name][step], step_rows[step], want[step], warmup)
                out.append({"format": table, "op": step, "engine": driver.name, **result})
                print(f"{table:8} {step:10} {driver.name:16} {result['status']}", file=sys.stderr, flush=True)
    return out


def _timed(driver: Driver, call) -> tuple[Any, dict[str, Any]]:
    """``call``'s result and the sample of its run."""
    driver.engine.begin_measure()
    t0 = time.perf_counter()
    try:
        result = call()
        seconds = time.perf_counter() - t0
    finally:
        measure = driver.engine.end_measure()
    sample = {"seconds": seconds, "cpu_seconds": measure.cpu_seconds, "peak_rss_bytes": measure.peak_rss_bytes}
    return result, sample


def _failed(e: Exception) -> dict[str, Any]:
    return {"status": "failed", "error": f"{type(e).__name__}: {e}"[:500]}


def run_object_cases(drivers: list[Driver], rows: int, files: int, iterations: int, warmup: int = 0) -> list[dict]:
    try:
        parts = io_objects.split(rows, files)
        size = sum(p.stat().st_size for p in parts)
        want = io_data.neutral_summary("parquet", io_data.input_path(rows, "parquet"))
    except Exception as e:  # a stale or missing input: the cases measured before are still reported
        case = {"format": f"{files} objects", **_failed(e)}
        return [case | {"op": step, "engine": d.name} for step in io_objects.STEPS for d in drivers]
    samples: dict[str, dict[str, list[dict]]] = {d.name: {s: [] for s in io_objects.STEPS} for d in drivers}
    for i in range(warmup + iterations):
        for driver in drivers[i % len(drivers) :] + drivers[: i % len(drivers)]:
            prefix = io_objects.prefix(driver.name, i)
            try:
                failed: dict[str, Any] | None = None
                try:
                    io_objects.upload(parts, prefix)
                    driver.load_objects()
                except Exception as e:
                    failed = _failed(e)
                for step in io_objects.STEPS:
                    try:
                        if failed:  # a warm scan needs a cold one that read the objects
                            samples[driver.name][step].append(failed)
                            continue
                        answer, sample = _timed(driver, lambda d=driver, p=prefix: d.scan_objects(d.object_path(p)))
                        status = "ok" if answer == want else "wrong"
                        sample |= {"status": status, "answer": answer, "bytes": size}
                        if status == "wrong":  # it may not have read every object, so the next is not warm
                            failed = {"status": "failed", "error": f"not run: {step} was wrong"}
                    except Unsupported:
                        sample = {"status": "unsupported"}
                    except Exception as e:  # an engine's error is a result of the case
                        sample = _failed(e)
                        failed = {"status": "failed", "error": f"not run: {step} failed"}
                    samples[driver.name][step].append(sample)
            finally:
                try:
                    io_objects.remove(prefix)
                except Exception as e:  # the results are worth more than the objects left behind
                    print(f"could not remove {prefix}: {e}", file=sys.stderr)
    out = []
    for step in io_objects.STEPS:
        for driver in drivers:
            result = combine(samples[driver.name][step], rows, want, warmup)
            out.append({"format": f"{files} objects", "op": step, "engine": driver.name, **result})
            print(f"objects  {step:10} {driver.name:16} {result['status']}", file=sys.stderr, flush=True)
    return out


def run_clickbench_cases(
    drivers: list[Driver], source: Path, rows: int, iterations: int, warmup: int = 0
) -> list[dict]:
    """The 43 queries over each Spark engine's own Iceberg table; the other engines are not run."""
    out = []
    engines = [d for d in drivers if isinstance(d, SparkDriver)]
    try:
        path = io_clickbench.prepare(source, rows)
        reference_sql = io_clickbench.queries("duckdb")
        want = io_clickbench.reference(path, reference_sql)
        texts = {d.name: io_clickbench.queries(d.name) for d in engines}
    except Exception as e:  # the queries are downloaded: the cases measured before are still reported
        return [{"format": "clickbench", "op": "setup", "engine": d.name, **_failed(e)} for d in engines]
    not_loaded: dict[str, dict[str, Any]] = {}
    for driver in engines:
        spark = driver.engine.spark
        namespace = f"clickbench_{driver.name.replace('-', '_')}_{io_tables.RUN}"
        try:
            _, sample = _timed(driver, lambda s=spark, d=driver, n=namespace: io_clickbench.load(s, d.source(path), n))
            found = spark.sql("SELECT count(*) FROM hits").collect()[0][0]  # after the clock
            if found != rows:
                raise ValueError(f"the table holds {found} rows, not {rows}")
            sample |= {"status": "ok", "bytes": path.stat().st_size, "answer": None}
        except Exception as e:  # an engine's error is a result of the case
            sample = not_loaded[driver.name] = _failed(e)
        out.append({"format": "clickbench", "op": "load", "engine": driver.name, **combine([sample], rows, [])})
    for q in reference_sql:
        samples: dict[str, list[dict]] = {d.name: [] for d in engines}
        for i in range(warmup + iterations):
            for driver in engines[i % len(engines) :] + engines[: i % len(engines)]:
                done = samples[driver.name]
                if done and done[-1]["status"] != "ok":
                    continue
                if driver.name in not_loaded:
                    done.append({"status": "failed", "error": "not run: the table was not loaded"})
                    continue
                text = texts[driver.name][q]
                try:
                    statement = text.rstrip().rstrip(";")
                    spark = driver.engine.spark
                    table, sample = _timed(driver, lambda s=spark, t=statement: s.sql(t).toArrow())
                    whole = functools.partial(io_clickbench.uncut_rows, path, reference_sql[q])
                    ok, why = io_clickbench.check(io_clickbench.arrow_rows(table), want[q], text, whole)
                    status = {"status": "ok", "answer": None} if ok else {"status": "wrong", "answer": why}
                    done.append(sample | status | {"bytes": None})
                except Exception as e:  # an engine's error is a result of the case
                    done.append(_failed(e))
        for driver in engines:
            result = combine(samples[driver.name], rows, [], warmup)
            out.append({"format": "clickbench", "op": q, "engine": driver.name, **result})
            print(f"clickbench {q} {driver.name:16} {result['status']}", file=sys.stderr, flush=True)
    return out


def markdown(cases: list[dict[str, Any]], rows: int, clickbench_rows: int = 0) -> str:
    def cell(value, scale=1.0, digits=2) -> str:
        return "-" if value is None else f"{value / scale:.{digits}f}"

    title = f"# File formats, {rows} rows"
    subtitle = []
    if any(c["format"] == "clickbench" for c in cases):
        if all(c["format"] == "clickbench" for c in cases):
            title = f"# ClickBench on Iceberg, {clickbench_rows} rows"
        else:
            subtitle = ["", f"The `clickbench` cases ran on {clickbench_rows} rows."]
    lines = [
        title,
        *subtitle,
        "",
        "| format | op | engine | status | s | rows/s | MB/s | CPU s | peak MB |",
        "|---|---|---|---|---|---|---|---|---|",
    ]
    for c in cases:
        lines.append(
            f"| {c['format']} | {c['op']} | {c['engine']} | {c['status']} | {cell(c.get('seconds'), 1, 3)} "
            f"| {cell(c.get('rows_per_s'), 1, 0)} | {cell(c.get('mb_per_s'), 1, 1)} "
            f"| {cell(c.get('cpu_seconds'))} | {cell(c.get('peak_rss_bytes'), 1e6, 0)} |"
        )
    lines += ["", f"Not measured: {NOT_MEASURED}."]
    if any(c["format"] == "vortex" and c["op"] == "write" for c in cases):
        lines += ["", "Vortex output is read back with DuckDB's extension, also when DuckDB wrote it."]
    errors = [c for c in cases if "error" in c]
    if errors:
        lines += ["", "## Errors", ""]
        lines += [f"- {c['format']} {c['op']} {c['engine']}: {c['error'].splitlines()[0]}" for c in errors]
    return "\n".join(lines) + "\n"


def report_stem(rows: int) -> Path:
    """The report's path without its suffix: two runs never share one, even within a second."""
    stamp = datetime.now(UTC).strftime("%Y%m%dT%H%M%S.%fZ")
    return results_dir() / f"{stamp}_io_{rows}_{os.getpid()}"


def _list(text: str, allowed: tuple[str, ...]) -> list[str]:
    names = [n for n in text.split(",") if n]
    if unknown := [n for n in names if n not in allowed]:
        raise argparse.ArgumentTypeError(f"unknown {', '.join(unknown)}; choose from {', '.join(allowed)}")
    if len(set(names)) != len(names):  # results are kept by name
        raise argparse.ArgumentTypeError(f"a name is given twice: {text}")
    return names


def main(argv: list[str] | None = None) -> None:
    ap = argparse.ArgumentParser(prog="krishiv-io-bench", description=__doc__.splitlines()[0])
    ap.add_argument("--engines", type=lambda t: _list(t, ENGINES), default=list(ENGINES))
    ap.add_argument("--formats", type=lambda t: _list(t, io_data.FORMATS), default=list(io_data.FORMATS))
    ap.add_argument("--ops", type=lambda t: _list(t, OPS), default=list(OPS))
    ap.add_argument(
        "--tables",
        type=lambda t: _list(t, io_tables.TABLES),
        default=[],
        help="table formats to run; Spark needs the packages of the compose override (bench/README.md)",
    )
    ap.add_argument("--object-files", type=int, default=0, help="small files to scan on MinIO, cold and warm")
    ap.add_argument("--clickbench-rows", type=int, default=0, help="rows of ClickBench to query as an Iceberg table")
    ap.add_argument("--clickbench", type=Path, default=None, help="hits.parquet (default: under $KRISHIV_DATA)")
    ap.add_argument("--rows", type=int, default=1_000_000)
    ap.add_argument("--iterations", type=int, default=3)
    ap.add_argument("--warmup", type=int, default=1, help="untimed runs of each case before the timed ones")
    a = ap.parse_args(argv)
    io_tables.RUN = uuid.uuid4().hex[:12]  # a second run in one process needs new table names
    if a.rows < 1 or a.iterations < 1 or a.warmup < 0 or a.object_files < 0 or a.clickbench_rows < 0:
        ap.error("--rows and --iterations must be at least 1, the other numbers at least 0")
    if not a.engines:
        ap.error("--engines names no engine")
    if not ((a.formats and a.ops) or a.tables or a.object_files or a.clickbench_rows):
        ap.error("nothing to run: give --formats and --ops, --tables, --object-files or --clickbench-rows")
    if a.clickbench_rows and not set(a.engines) & set(SPARK_ENGINES):
        ap.error(f"--clickbench-rows runs on {' and '.join(SPARK_ENGINES)} only: add one to --engines")
    hits = a.clickbench or io_clickbench.default_source()
    if a.clickbench_rows and not hits.exists():
        ap.error(f"--clickbench-rows needs ClickBench's hits.parquet: {hits} is not there")
    if a.object_files > a.rows:
        ap.error("--object-files cannot be more than --rows: every file holds a row")
    scanned = [f for f in a.formats if any(can_scan(e, f) for e in a.engines)]
    # A connector benchmark kills the shared Spark container: not while this run holds a session on it.
    with bench_lock():
        if a.clickbench_rows:
            try:
                io_clickbench.prepare(hits, a.clickbench_rows)  # before any engine runs
            except io_clickbench.TooFewRows as e:  # the command is wrong
                ap.error(str(e))
            except Exception as e:  # the ClickBench setup tries again and reports it; the other cases run
                print(f"no ClickBench input: {_failed(e)['error']}", file=sys.stderr, flush=True)
        formats = a.formats if a.ops else []
        # A run of ClickBench alone reads none of the synthetic inputs.
        synthetic = bool(formats or a.tables or a.object_files)
        root = io_data.generate(a.rows, []) if synthetic else io_data.root_dir(a.rows)
        for fmt in scanned if "scan" in a.ops else []:
            try:
                io_data.generate(a.rows, [fmt])
            except Exception as e:  # e.g. an extension that cannot be downloaded: the scans of this format fail
                print(f"no {fmt} input: {_failed(e)['error']}", file=sys.stderr, flush=True)
        iceberg = "iceberg" in a.tables or a.clickbench_rows > 0
        if a.object_files or (iceberg and any(name in SPARK_ENGINES for name in a.engines)):
            try:
                io_tables.make_bucket()
            except Exception as e:  # no object storage: its cases fail, the local ones run
                print(f"no bucket: {_failed(e)['error']}", file=sys.stderr, flush=True)
        drivers: list[Driver] = []
        started: dict[str, Any] = {}
        try:
            for name in a.engines:
                try:
                    driver = make_driver(name)
                    if name == "krishiv-connect":  # read when setup starts the server
                        if iceberg:
                            driver.engine.conf += io_tables.KRISHIV_ICEBERG_CONF
                        elif a.object_files:
                            driver.engine.conf += io_tables.KRISHIV_STORAGE_CONF
                    driver.setup(root)
                    drivers.append(driver)
                    started[name] = {"version": driver.engine.version(), "config": driver.engine.config()}
                except Exception as e:  # the other engines still run, and the report says why this one did not
                    started[name] = _failed(e)
                    if drivers and drivers[-1].name == name:
                        with contextlib.suppress(Exception):
                            drivers.pop().teardown()
                    print(f"{name} did not start: {started[name]['error']}", file=sys.stderr, flush=True)
            cases: list[dict[str, Any]] = []
            if drivers:
                cases += run_cases(drivers, a.rows, formats, a.ops, a.iterations, a.warmup)
                cases += run_table_cases(drivers, a.rows, a.tables, a.iterations, a.warmup)
                if a.object_files:
                    cases += run_object_cases(drivers, a.rows, a.object_files, a.iterations, a.warmup)
                if a.clickbench_rows and any(isinstance(d, SparkDriver) for d in drivers):
                    cases += run_clickbench_cases(drivers, hits, a.clickbench_rows, a.iterations, a.warmup)
        finally:
            for driver in drivers:
                with contextlib.suppress(Exception):
                    driver.teardown()
    results_dir().mkdir(parents=True, exist_ok=True)
    stem = report_stem(a.rows)
    load = os.getloadavg()
    record = {
        "rows": a.rows,
        "clickbench_rows": a.clickbench_rows,
        "iterations": a.iterations,
        "warmup": a.warmup,
        "loadavg": load,
        "engines": started,
        "cases": cases,
    }
    Path(f"{stem}.json").write_text(json.dumps(record, indent=2, default=str) + "\n")
    text = markdown(cases, a.rows, a.clickbench_rows)
    not_started = {name: s["error"] for name, s in started.items() if "error" in s}
    if not_started:
        text += "\n## Engines that did not start\n\n"
        text += "".join(f"- {name}: {error.splitlines()[0]}\n" for name, error in not_started.items())
    Path(f"{stem}.md").write_text(text)
    print(f"report: {stem}.md")
    if not_started or any(c["status"] in ("wrong", "failed") for c in cases):
        raise SystemExit("wrong or failed cases, or an engine did not start: see the report")


if __name__ == "__main__":
    main()
