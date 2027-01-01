from __future__ import annotations

import contextlib
import time
from typing import TYPE_CHECKING

from .base import Dataset, Engine, Measure, Query
from .proc_mem import DockerProc

if TYPE_CHECKING:
    from pyspark.sql import SparkSession


class SparkConnectEngine(Engine):
    """Spark Connect client (pyspark[connect], version-pinned to the server in pyproject).

    Host data dir is mounted read-only at /data in the container, so Parquet paths are
    rewritten host_root -> container_root. Server-side metrics are read through `docker exec`
    on the JVM (`pgrep -x java`): VmHWM reset before each run via /proc/<pid>/clear_refs=5 (same method
    as DuckDB). A JVM keeps its committed heap, so peaks are cumulative/order-dependent. Failures of the
    probe raise (never silently record a lifetime HWM). Spill: not collected -> null.
    """

    name = "spark-connect"

    def __init__(
        self,
        remote: str = "sc://127.0.0.1:15002",
        container: str | None = "krishiv-bench-spark",
        container_data_root: str | None = "/data",
        host_data_root: str | None = None,
    ):
        self.remote = remote
        self.container = container
        # None/"" = the server sees the host paths (a Sail or Spark server on this host): no rewrite.
        self.cdata = (container_data_root or "").rstrip("/")
        self.host_data_root = host_data_root
        self.spark: SparkSession | None = None
        self._p: DockerProc | None = None

    def _spark_version_server(self) -> str:
        return self.spark.version if self.spark else "?"

    def _session(self) -> SparkSession:
        """This engine's session, made once: ``version()`` may be asked before ``setup()``."""
        if self.spark is None:
            from pyspark.sql import SparkSession

            builder = SparkSession.builder.remote(self.remote)
            # create, not getOrCreate, which hands a second engine the first one's session. Only getOrCreate starts
            # the server of a local master, and create refuses one.
            self.spark = builder.getOrCreate() if self.remote.startswith("local") else builder.create()
        return self.spark

    def version(self) -> str:
        return self._session().version

    def config(self) -> dict:
        out = {"remote": self.remote, "container": self.container}
        spark = self.spark
        with contextlib.suppress(Exception):
            assert spark is not None
            for k in ("spark.sql.shuffle.partitions", "spark.driver.memory", "spark.master", "spark.sql.ansi.enabled"):
                out[k] = spark.conf.get(k, None)
        return out

    def setup(self, dataset: Dataset) -> None:
        self._session()
        host_root = str(self.host_data_root or dataset.root.parents[1])
        for t in dataset.tables:
            p = str(dataset.root / f"{t}.parquet")
            if self.cdata:
                p = p.replace(host_root, self.cdata, 1)
            self.register_view(t, p)
        if self.container:
            self._p = DockerProc(self.container)
            self._p.check()

    def register_view(self, table: str, path: str) -> None:
        """Makes ``table`` a temporary view over the Parquet at ``path`` in the session."""
        assert self.spark is not None, "setup() not called"
        self.spark.read.parquet(path).createOrReplaceTempView(table)

    def run(self, query: Query) -> list[tuple]:
        assert self.spark is not None, "setup() not called"
        return [tuple(r) for r in self.spark.sql(query.sql).collect()]

    def timed_run(self, query: Query) -> tuple[int, float]:
        """The full result as Arrow record batches (``toArrow``), never Python row objects; its checksum is taken
        after the clock stops (``result_checksum``), so a timed run is held to the verified answer."""
        assert self.spark is not None, "setup() not called"
        self._pending = None  # a result nobody took is not kept alongside the next
        t0 = time.perf_counter()
        table = self.spark.sql(query.sql).toArrow()
        secs = time.perf_counter() - t0
        self._pending = table
        return table.num_rows, secs

    def cancel(self) -> None:
        if self.spark is not None:
            with contextlib.suppress(Exception):
                self.spark.interruptAll()

    def begin_measure(self) -> None:
        if self._p is not None:
            self._p.reset()
            self._rss0, _, self._cpu0 = self._p.read()
            self._io0 = self._p.read_io()

    def end_measure(self) -> Measure:
        if not self.container:
            return Measure()
        assert self._p is not None
        _, hwm, cpu = self._p.read()
        io = self._p.read_io() - self._io0
        return Measure(
            peak_rss_bytes=hwm,
            baseline_rss_bytes=self._rss0,
            cpu_seconds=cpu - self._cpu0,
            rchar=io.rchar,
            read_bytes=io.read_bytes,
            syscr=io.syscr,
        )

    def teardown(self) -> None:
        spark, self.spark = self.spark, None
        if spark:
            spark.stop()
