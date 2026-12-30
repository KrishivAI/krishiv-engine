# SPDX-License-Identifier: Apache-2.0
"""The ``SparkConf`` and ``SparkContext`` stand-ins (ADR 0005). The expected behaviour is what PySpark 4.2.0
did when run."""

from __future__ import annotations

import logging
from collections.abc import Iterator

import pytest

from krishiv import SparkConf, SparkContext, SparkSession
from krishiv.errors import IllegalArgumentException, PySparkNotImplementedError, UnsupportedOperationException


@pytest.fixture(autouse=True)
def no_session() -> Iterator[None]:
    def stop() -> None:
        session = SparkSession.getActiveSession()
        if session is not None:
            session.stop()

    stop()
    yield
    stop()


def test_spark_conf_holds_settings_as_strings() -> None:
    conf = SparkConf()
    assert conf.getAll() == []
    assert conf.set("i", 5) is conf
    conf.set("b", True).setAll([("p", "1")]).setIfMissing("i", "9").setAppName("n").setMaster("local[2]")
    assert conf.getAll() == [
        ("i", "5"),
        ("b", "True"),
        ("p", "1"),
        ("spark.app.name", "n"),
        ("spark.master", "local[2]"),
    ]
    assert conf.get("missing") is None
    assert conf.get("missing", "d") == "d"
    assert conf.contains("i")
    assert not conf.contains("missing")
    with pytest.raises(UnsupportedOperationException, match="KRISHIV_UNSUPPORTED_FEATURE"):
        conf.setExecutorEnv("K", "V")


def test_the_builder_takes_a_conf_and_then_ignores_its_other_arguments() -> None:
    conf = SparkConf().set("spark.sql.shuffle.partitions", 7)
    spark = SparkSession.builder.config("spark.app.name", "ignored", conf=conf).getOrCreate()
    assert spark.conf.get("spark.sql.shuffle.partitions") == "7"
    assert spark.sparkContext.appName == "pyspark-shell"


def test_the_context_of_a_session() -> None:
    spark = SparkSession.builder.appName("probe").config("spark.x.y", "1").getOrCreate()
    sc = spark.sparkContext
    assert spark.sparkContext is sc
    assert spark.newSession().sparkContext is sc
    assert SparkContext.getOrCreate() is sc
    assert SparkContext.getOrCreate(SparkConf().setAppName("other")).appName == "probe"
    assert (sc.appName, sc.master, sc.version) == ("probe", "local[*]", spark.version)
    assert sc.applicationId.startswith("local-")
    assert repr(sc) == "<SparkContext master=local[*] appName=probe>"
    conf = sc.getConf()
    assert conf.get("spark.x.y") == "1"
    assert conf.get("spark.app.id") == sc.applicationId
    # A copy of what the context started with.
    conf.set("spark.new", "1")
    spark.conf.set("spark.sql.shuffle.partitions", "7")
    assert sc.getConf().get("spark.new") is None
    assert sc.getConf().get("spark.sql.shuffle.partitions") is None
    with pytest.raises(ValueError, match="Cannot run multiple SparkContexts at once"):
        SparkContext()


def test_a_context_makes_the_session_with_its_settings() -> None:
    conf = SparkConf().setAppName("fromconf").setMaster("local[1]").set("spark.sql.shuffle.partitions", "4")
    with SparkContext("local[2]", conf=conf) as sc:
        # The arguments win over the conf.
        assert (sc.master, sc.appName) == ("local[2]", "fromconf")
        spark = SparkSession.builder.getOrCreate()
        assert spark.sparkContext is sc
        assert spark.conf.get("spark.sql.shuffle.partitions") == "4"
    assert SparkSession.getActiveSession() is None
    assert SparkContext("local", "fresh").appName == "fresh"


@pytest.mark.parametrize("stop_the_session", [True, False])
def test_use_after_stop(stop_the_session: bool) -> None:
    spark = SparkSession.builder.appName("a").getOrCreate()
    sc = spark.sparkContext
    if stop_the_session:
        spark.stop()
    else:
        sc.stop()
    sc.stop()
    assert SparkSession.getActiveSession() is None
    assert spark.sparkContext is sc
    assert (sc.appName, sc.master, sc.getConf().get("spark.app.name")) == ("a", "local[*]", "a")
    for name in ("applicationId", "version"):
        with pytest.raises(AttributeError):
            getattr(sc, name)
    with pytest.raises(AttributeError):
        sc.setLogLevel("WARN")
    assert SparkSession.builder.getOrCreate().sparkContext is not sc


def test_set_log_level() -> None:
    sc = SparkContext.getOrCreate()
    logger = logging.getLogger("krishiv")
    before = logger.level
    try:
        sc.setLogLevel("Error")
        assert logger.level == logging.ERROR
        with pytest.raises(IllegalArgumentException, match="Supplied level bogus did not match"):
            sc.setLogLevel("bogus")
    finally:
        logger.setLevel(before)


@pytest.mark.parametrize(
    ("name", "way"),
    [
        ("parallelize", "createDataFrame"),
        ("textFile", "spark.read.text"),
        ("broadcast", "broadcast"),
        ("accumulator", "observe"),
        ("_jsc", "no JVM"),
        ("_jvm", "no JVM"),
        ("defaultParallelism", "partitions"),
    ],
)
def test_what_needs_rdds_or_a_jvm_is_refused(name: str, way: str) -> None:
    sc = SparkContext()
    with pytest.raises(UnsupportedOperationException, match=way) as info:
        getattr(sc, name)
    assert info.value.getCondition() == "KRISHIV_UNSUPPORTED_FEATURE"
    assert not hasattr(sc, name)


def test_add_py_file_fails_as_add_artifacts_does() -> None:
    sc = SparkContext()
    with pytest.raises(PySparkNotImplementedError, match="NOT_IMPLEMENTED"):
        sc.addPyFile("x.py")
    sc.stop()
    with pytest.raises(PySparkNotImplementedError, match="NOT_IMPLEMENTED"):
        SparkContext(pyFiles=["x.py"])


def test_a_context_made_before_the_session_is_the_sessions_context() -> None:
    conf = SparkConf().setAppName("ctx").setMaster("local[2]").set("spark.x.a", "1")
    sc = SparkContext(conf=conf)
    spark = SparkSession.builder.config("spark.x.b", "2").appName("builder").getOrCreate()
    assert spark.sparkContext is sc
    # Spark 4.2.0: the session sees both settings; the context keeps its own name and settings.
    assert (sc.appName, spark.conf.get("spark.app.name")) == ("ctx", "builder")
    assert (spark.conf.get("spark.x.a"), spark.conf.get("spark.x.b")) == ("1", "2")
    assert (sc.getConf().get("spark.x.a"), sc.getConf().get("spark.x.b")) == ("1", None)


def test_stopping_a_new_session_ends_the_active_session_of_the_same_context() -> None:
    spark = SparkSession.builder.getOrCreate()
    derived = spark.newSession()
    sc = derived.sparkContext
    derived.stop()
    assert SparkSession.getActiveSession() is None
    fresh = SparkSession.builder.getOrCreate()
    assert fresh is not spark
    assert fresh.sparkContext is not sc
    assert fresh.sparkContext.version == fresh.version


def test_a_new_session_keeps_the_context_of_its_source() -> None:
    spark = SparkSession.builder.getOrCreate()
    derived = spark.newSession()
    sc = spark.sparkContext
    spark.stop()
    fresh = SparkSession.builder.getOrCreate()
    live = fresh.sparkContext
    # Neither shows, nor stops, the context of the session made after them.
    assert derived.sparkContext is sc
    assert spark.newSession().sparkContext is sc
    derived.stop()
    sc.stop()
    assert SparkSession.getActiveSession() is fresh
    assert live is not sc
    assert live.version == fresh.version


def test_a_created_session_is_bound_before_its_context_is_read() -> None:
    created = SparkSession.builder.create()
    first = SparkSession.builder.getOrCreate()
    sc = first.sparkContext
    first.stop()
    fresh = SparkSession.builder.getOrCreate()
    # Its context was never read, and it still does not stop the one made after it.
    created.stop()
    assert created.sparkContext is sc
    assert SparkSession.getActiveSession() is fresh
    assert fresh.sparkContext.version == fresh.version


def test_an_unread_active_session_keeps_its_own_context() -> None:
    old = SparkSession.builder.getOrCreate()
    old.stop()
    fresh = SparkSession.builder.getOrCreate()
    old.stop()
    assert SparkSession.getActiveSession() is fresh
    assert old.sparkContext is not fresh.sparkContext


def test_a_context_does_not_stop_the_session_that_replaces_its_own(monkeypatch: pytest.MonkeyPatch) -> None:
    spark = SparkSession.builder.getOrCreate()
    sc = spark.sparkContext
    end = sc._mark_stopped
    made: list[SparkSession] = []

    def replaced_at_once() -> None:
        end()
        if not made:
            made.append(SparkSession.builder.getOrCreate())

    monkeypatch.setattr(sc, "_mark_stopped", replaced_at_once)
    sc.stop()
    assert made[0] is not spark
    assert SparkSession.getActiveSession() is made[0]
    assert made[0].sparkContext is not sc
    assert made[0].sparkContext.version == spark.version
