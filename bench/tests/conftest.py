"""Shared fixtures."""

from __future__ import annotations

import pytest

from krishiv_bench import ab, abba, bisect, flamediff, memguard, reproduce


@pytest.fixture(autouse=True)
def no_load_settle(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    """Runs must not wait for this machine's load to decay; the tests of ``wait_idle`` itself keep the real one."""
    if "wait_idle" in request.node.name:
        return
    for mod in (abba, ab, reproduce, bisect, flamediff):
        monkeypatch.setattr(mod, "wait_idle", lambda *a, **k: None)


@pytest.fixture(autouse=True)
def no_host_memory_wait(request: pytest.FixtureRequest, monkeypatch: pytest.MonkeyPatch) -> None:
    """Runs must not depend on this machine's free memory: with the default floor (75% of MemTotal) a run on a busy
    host waits ten minutes and then fails. The floor is one byte here, so the guard stays on and always passes; the
    tests of the guard itself (``test_memguard``) keep the real one or set their own."""
    if request.node.module.__name__.endswith("test_memguard"):
        return
    monkeypatch.setattr(memguard, "threshold_bytes", lambda *a, **k: 1)
