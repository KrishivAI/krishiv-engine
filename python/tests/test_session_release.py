# SPDX-License-Identifier: Apache-2.0
"""A stopped session is freed at once, not when Python's cycle collector runs (acceptance QA3-2):
a loop of ``session()`` / ``stop()`` kept every session's threads and memory."""

from __future__ import annotations

import gc
import weakref

from krishiv.sql import SparkSession


def test_a_stopped_session_is_freed_without_the_cycle_collector() -> None:
    gc.collect()
    gc.disable()
    try:
        freed = []
        for _ in range(3):
            session = SparkSession.builder.create()
            session.conf.set("spark.sql.shuffle.partitions", "4")
            assert session.conf.getAll
            session.createDataFrame([(1,)], "a int").groupBy("a").count().collect()
            freed.append(weakref.ref(session))
            session.stop()
            del session
        assert [r() for r in freed] == [None] * 3
    finally:
        gc.enable()
