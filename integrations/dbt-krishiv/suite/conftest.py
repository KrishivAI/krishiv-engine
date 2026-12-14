# SPDX-License-Identifier: Apache-2.0
"""Runs dbt-spark's functional tests on a Krishiv server.

``run.sh`` copies this file, ``expectations.toml`` and ``test_krishiv.py`` to the suite's ``tests/functional/adapter``.
The fixtures here take the place of the suite's own.
"""

import os
import tomllib
from pathlib import Path

import pytest

HERE = Path(__file__).parent
EXPECTATIONS = tomllib.loads((HERE / "expectations.toml").read_text())


@pytest.fixture(scope="session")
def dbt_profile_target():
    host, _, port = os.environ["KRISHIV_SUITE_SERVER"].rpartition(":")
    return {"type": "krishiv", "host": host, "port": int(port)}


@pytest.fixture(autouse=True)
def skip_by_profile_type():
    """The suite's `skip_profile` marks are for dbt-spark's connections: none is for this one."""


def _matches(test: str, entry: str) -> bool:
    """An entry names a test, or a class or a file with all its tests."""
    return test == entry or test.startswith((f"{entry}::", f"{entry}["))


@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    names = {item: f"{item.path.relative_to(HERE)}::{item.nodeid.partition('::')[2]}" for item in items}
    unused = []
    for kind, groups in EXPECTATIONS.items():
        for group in groups:
            if kind == "expected_failure":
                # Strict: a test that starts to pass fails the run until its entry is removed.
                mark = pytest.mark.xfail(reason=group["waits_for"], strict=True)
            else:
                mark = pytest.mark.skip(reason=group["reason"])
            for entry in group["tests"]:
                found = [item for item, name in names.items() if _matches(name, entry)]
                for item in found:
                    item.add_marker(mark)
                if not found:
                    unused.append(entry)
    # Only a run over the whole suite can tell; run.sh collects it all first.
    if unused and os.environ.get("KRISHIV_SUITE_WHOLE"):
        raise pytest.UsageError(f"expectations.toml names tests that do not exist: {', '.join(unused)}")
