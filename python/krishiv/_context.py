# SPDX-License-Identifier: Apache-2.0
"""``SparkConf`` and ``SparkContext``: stand-ins for setup and session details (ADR 0005, 2026-12-22).

A context is a view of a session: it has no state or scheduler of its own, and there is one at a time,
as in Spark. RDDs and everything that needs a cluster raise ``KRISHIV_UNSUPPORTED_FEATURE``.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Iterable
from typing import TYPE_CHECKING, Any, NoReturn

from krishiv.errors import (
    IllegalArgumentException,
    not_expected_type,
    not_implemented,
    unsupported_attribute,
    unsupported_feature,
)

if TYPE_CHECKING:
    from krishiv.sql.session import SparkSession

_DEFAULT_APP_NAME = "pyspark-shell"
_DEFAULT_MASTER = "local[*]"

# Spark's log4j level names, as levels of the "krishiv" Python logger.
_LOG_LEVELS = {
    "ALL": 1,
    "TRACE": 5,
    "DEBUG": logging.DEBUG,
    "INFO": logging.INFO,
    "WARN": logging.WARNING,
    "ERROR": logging.ERROR,
    "FATAL": logging.CRITICAL,
    "OFF": logging.CRITICAL + 1,
}

# The members of PySpark's ``SparkContext`` that Krishiv does not have, with the DataFrame way to name.
_ABSENT = {
    "parallelize": "use spark.createDataFrame",
    "range": "use spark.range",
    "textFile": "use spark.read.text",
    "wholeTextFiles": "use spark.read.text",
    "binaryFiles": "use spark.read.format('binaryFile')",
    "binaryRecords": "use spark.read",
    "pickleFile": "use spark.read",
    "sequenceFile": "use spark.read",
    "hadoopFile": "use spark.read",
    "hadoopRDD": "use spark.read",
    "newAPIHadoopFile": "use spark.read",
    "newAPIHadoopRDD": "use spark.read",
    "emptyRDD": "use spark.createDataFrame([], schema)",
    "union": "use DataFrame.union",
    "runJob": "use the DataFrame API",
    "broadcast": "use the value itself, or pyspark's functions.broadcast to hint a join",
    "accumulator": "use a DataFrame aggregate or df.observe",
    "addFile": "there are no executors to send files to",
    "addArchive": "there are no executors to send files to",
    "listFiles": "there are no executors to send files to",
    "listArchives": "there are no executors to send files to",
    "setCheckpointDir": "there are no RDD checkpoints",
    "getCheckpointDir": "there are no RDD checkpoints",
    "setJobGroup": "use spark.addTag and spark.interruptTag",
    "cancelJobGroup": "use spark.interruptTag",
    "cancelAllJobs": "use spark.interruptAll",
    "cancelJobsWithTag": "use spark.interruptTag",
    "addJobTag": "use spark.addTag",
    "removeJobTag": "use spark.removeTag",
    "getJobTags": "use spark.getTags",
    "clearJobTags": "use spark.clearTags",
    "setInterruptOnCancel": "use spark.interruptTag",
    "setJobDescription": "there are no Spark jobs",
    "setLocalProperty": "there are no Spark jobs",
    "getLocalProperty": "there are no Spark jobs",
    "statusTracker": "there are no Spark jobs",
    "defaultParallelism": "there are no RDD partitions",
    "defaultMinPartitions": "there are no RDD partitions",
    "startTime": "there is no Spark application",
    "uiWebUrl": "use krishiv.ui()",
    "sparkUser": "use spark.sql('select current_user()')",
    "resources": "there are no executors",
    "show_profiles": "use spark.profile.show",
    "dump_profiles": "use spark.profile.dump",
    "pythonExec": "Python functions run in this process",
    "pythonVer": "Python functions run in this process",
    "environment": "there are no executors",
    "serializer": "there are no RDDs",
    "_jsc": "there is no JVM",
    "_jvm": "there is no JVM",
    "_gateway": "there is no JVM",
    "_conf": "use getConf()",
}


class SparkConf:
    """Settings for ``SparkSession.builder.config(conf=...)`` or ``SparkContext(conf=...)``.

    It only holds them: each takes effect (or warns, or fails) when a session is made with it, as through
    ``builder.config(key, value)``.
    """

    def __init__(self, loadDefaults: bool = True, _jvm: Any = None, _jconf: Any = None) -> None:
        if _jvm is not None or _jconf is not None:
            raise unsupported_feature("SparkConf of a JVM object (there is no JVM)")
        self._settings: dict[str, str] = {}

    def set(self, key: str, value: Any) -> SparkConf:
        self._settings[key] = str(value)
        return self

    def setIfMissing(self, key: str, value: Any) -> SparkConf:
        if key not in self._settings:
            self.set(key, value)
        return self

    def setAll(self, pairs: Iterable[tuple[str, Any]]) -> SparkConf:
        for key, value in pairs:
            self.set(key, value)
        return self

    def setAppName(self, value: str) -> SparkConf:
        return self.set("spark.app.name", value)

    def setMaster(self, value: str) -> SparkConf:
        return self.set("spark.master", value)

    def get(self, key: str, defaultValue: str | None = None) -> str | None:
        return self._settings.get(key, defaultValue)

    def getAll(self) -> list[tuple[str, str]]:
        return list(self._settings.items())

    def contains(self, key: str) -> bool:
        return key in self._settings

    def setSparkHome(self, value: str) -> NoReturn:
        raise unsupported_feature("SparkConf.setSparkHome (there is no Spark installation)")

    def setExecutorEnv(self, key: Any = None, value: Any = None, pairs: Any = None) -> NoReturn:
        raise unsupported_feature("SparkConf.setExecutorEnv (there are no executors)")

    def toDebugString(self) -> NoReturn:
        raise unsupported_feature("SparkConf.toDebugString (use SparkConf.getAll)")


# The context that is not stopped, if any. Reentrant: making a session inside `__init__` can ask for it.
_lock = threading.RLock()
_live: SparkContext | None = None


class SparkContext:
    """A view of the session for setup code: ``appName``, ``master``, ``applicationId``, ``version``,
    ``getConf``, ``setLogLevel``, ``stop``. There are no RDDs; use the DataFrame API.

    ``SparkContext(...)`` also makes the active session, with the given settings.
    """

    def __init__(
        self,
        master: str | None = None,
        appName: str | None = None,
        sparkHome: str | None = None,
        pyFiles: list[str] | None = None,
        environment: dict[str, Any] | None = None,
        batchSize: int = 0,
        serializer: Any = None,
        conf: SparkConf | None = None,
        gateway: Any = None,
        jsc: Any = None,
        profiler_cls: Any = None,
        udf_profiler_cls: Any = None,
        memory_profiler_cls: Any = None,
    ) -> None:
        from krishiv.sql.session import SparkSession

        for name, value in (
            ("sparkHome", sparkHome),
            ("environment", environment),
            ("batchSize", batchSize),
            ("serializer", serializer),
            ("gateway", gateway),
            ("jsc", jsc),
            ("profiler_cls", profiler_cls),
            ("udf_profiler_cls", udf_profiler_cls),
            ("memory_profiler_cls", memory_profiler_cls),
        ):
            if value:
                raise unsupported_feature(f"SparkContext({name}=...) (there are no executors or JVM)")
        if pyFiles:
            raise not_implemented("SparkSession.addArtifacts")
        settings = dict(conf.getAll()) if conf is not None else {}
        if master is not None:
            settings["spark.master"] = master
        if appName is not None:
            settings["spark.app.name"] = appName
        with _lock:
            existing = self._current()
            if existing is not None:
                raise ValueError(
                    "Cannot run multiple SparkContexts at once; existing "
                    f"SparkContext(app={existing.appName}, master={existing.master})"
                )
            builder = SparkSession.builder
            for key, value in settings.items():
                builder._put(key, value)
            session = builder._get_or_create()
            self._start(session._config)
            session._context = self

    def _start(self, config: list[tuple[str, str]]) -> None:
        """Takes the settings the session was made with and becomes the live context. Holds ``_lock``."""
        global _live
        settings = {"spark.app.name": _DEFAULT_APP_NAME, "spark.master": _DEFAULT_MASTER, **dict(config)}
        settings["spark.app.id"] = f"local-{time.time_ns() // 1_000_000}"
        self._settings = settings
        self._stopped = False
        _live = self

    @classmethod
    def _current(cls) -> SparkContext | None:
        """The live context; an active session that was not asked for one yet gets it now."""
        from krishiv.sql.session import SparkSession

        with _lock:
            if _live is None:
                session = SparkSession.getActiveSession()
                if session is not None:
                    cls._of(session)
            return _live

    @classmethod
    def _of(cls, session: SparkSession) -> SparkContext:
        """The context of ``session``: the one it has, else the live one, else a new one with its settings."""
        with _lock:
            if session._context is None:
                if _live is None:
                    context = cls.__new__(cls)
                    context._start(session._config)
                    session._context = context
                else:
                    session._context = _live
            return session._context

    @classmethod
    def getOrCreate(cls, conf: SparkConf | None = None) -> SparkContext:
        with _lock:
            return cls._current() or cls(conf=conf)

    def _running(self, member: str) -> None:
        # PySpark fails with an `AttributeError` for these once its JVM context is gone.
        if self._stopped:
            raise AttributeError(f"SparkContext.{member} is not available: the SparkContext was stopped")

    @property
    def appName(self) -> str:
        return self._settings["spark.app.name"]

    @property
    def master(self) -> str:
        return self._settings["spark.master"]

    @property
    def applicationId(self) -> str:
        self._running("applicationId")
        return self._settings["spark.app.id"]

    @property
    def version(self) -> str:
        from krishiv.sql.session import SPARK_VERSION

        self._running("version")
        return SPARK_VERSION

    def getConf(self) -> SparkConf:
        """A copy of the settings the context started with (not those set later with ``spark.conf.set``)."""
        return SparkConf().setAll(self._settings.items())

    def setLogLevel(self, logLevel: str) -> None:
        """Sets the level of the ``krishiv`` Python logger. The engine's own log output is not changed."""
        self._running("setLogLevel")
        if not isinstance(logLevel, str):
            raise not_expected_type("logLevel", "str", logLevel)
        level = _LOG_LEVELS.get(logLevel.upper())
        if level is None:
            raise IllegalArgumentException(
                f"requirement failed: Supplied level {logLevel} did not match one of: "
                "ALL,DEBUG,ERROR,WARN,INFO,OFF,FATAL,TRACE"
            )
        logging.getLogger("krishiv").setLevel(level)

    def addPyFile(self, path: str) -> None:
        """Not available yet: the same error as ``spark.addArtifacts(..., pyfile=True)``."""
        raise not_implemented("SparkSession.addArtifacts")

    def _mark_stopped(self) -> None:
        """Ends the context; an active session bound to it is active no more, in the same step."""
        from krishiv.sql.session import SparkSession

        global _live
        with _lock:
            self._stopped = True
            if _live is self:
                _live = None
            SparkSession._drop_active(self)

    def stop(self) -> None:
        """Stops the context and the active session."""
        from krishiv.sql.session import SparkSession

        with _lock:
            if self._stopped:
                return
            session = SparkSession.getActiveSession()
            # A session that never showed its context has the live one, which is this one.
            stops_session = session is not None and self._of(session) is self
            self._mark_stopped()
        # Without the lock: this stops the session's console too.
        if session is not None and stops_session:
            session.stop()

    def __enter__(self) -> SparkContext:
        return self

    def __exit__(self, *exc: object) -> None:
        self.stop()

    def __repr__(self) -> str:
        return f"<SparkContext master={self.master} appName={self.appName}>"

    @classmethod
    def setSystemProperty(cls, key: str, value: str) -> NoReturn:
        raise unsupported_feature("SparkContext.setSystemProperty (use SparkSession.builder.config)")

    @classmethod
    def getSystemProperty(cls, key: str) -> NoReturn:
        raise unsupported_feature("SparkContext.getSystemProperty (there is no JVM)")

    def __getattr__(self, name: str) -> Any:
        hint = _ABSENT.get(name)
        if hint is None:
            raise AttributeError(f"'SparkContext' object has no attribute {name!r}")
        raise unsupported_attribute(f"SparkContext.{name} ({hint})")
