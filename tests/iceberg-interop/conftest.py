# SPDX-License-Identifier: Apache-2.0
"""Fixtures: the Iceberg REST fixture in Docker, a PyIceberg catalog on it, an embedded Krishiv session.

The warehouse is a host folder mounted at the same path inside the container, so the `file://` locations the
fixture hands out are valid for PyIceberg (writes) and Krishiv (reads) alike. Krishiv's server mode refuses a
`file://` location from a remote catalog (`KRISHIV_CATALOG_LOCATION_REFUSED`), so the suite uses the embedded
session, which accepts absolute `file:` locations.

Environment:
  ICEBERG_REST_IMAGE            image of the fixture (default: the digest nightly pins, 1.10.0)
  KRISHIV_ICEBERG_REST_URL      use a running fixture instead of starting one (needs KRISHIV_ICEBERG_WAREHOUSE too)
  KRISHIV_ICEBERG_WAREHOUSE     the fixture's warehouse as a `file://` URL
"""

from __future__ import annotations

import grp
import os
import pwd
import subprocess
import sys
import time
import urllib.request
import uuid
from pathlib import Path

import pytest

DEFAULT_IMAGE = (
    "apache/iceberg-rest-fixture@sha256:df2e9dd421928b7aab01557678ce8e2bb73064d0e253baebd72adad3439ffc2e"  # 1.10.0
)


def _wait_ready(url: str) -> None:
    for _ in range(90):
        try:
            with urllib.request.urlopen(f"{url}/v1/config", timeout=2):
                return
        except OSError:
            time.sleep(1)
    pytest.fail(f"the Iceberg REST fixture at {url} did not start")


@pytest.fixture(scope="session")
def rest_fixture(request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory):
    """`(uri, warehouse_url)` of a REST fixture; a container this run started is removed at the end."""
    if url := os.environ.get("KRISHIV_ICEBERG_REST_URL"):
        warehouse = os.environ["KRISHIV_ICEBERG_WAREHOUSE"]
        _wait_ready(url)
        yield url, warehouse
        return
    warehouse_dir = tmp_path_factory.mktemp("warehouse")
    warehouse_dir.chmod(0o777)
    name = f"krishiv-pyi-interop-{os.getpid()}"
    image = os.environ.get("ICEBERG_REST_IMAGE", DEFAULT_IMAGE)
    warehouse = f"file://{warehouse_dir}"
    # The server runs as the caller's uid so the files it writes are ours, but Hadoop's login fails ("invalid null
    # input: name", then a 500 on create_table) for a uid the image's /etc/passwd does not list, as the CI runner's
    # is. Mount the host's passwd and group, or generated ones when the host does not list the uid either.
    uid, gid = os.getuid(), os.getgid()
    try:
        pwd.getpwuid(uid)
        grp.getgrgid(gid)
        passwd, group = Path("/etc/passwd"), Path("/etc/group")
    except KeyError:
        ids = tmp_path_factory.mktemp("ids")
        passwd, group = ids / "passwd", ids / "group"
        passwd.write_text(f"root:x:0:0:root:/root:/bin/sh\nkrishiv:x:{uid}:{gid}:krishiv:/tmp:/bin/sh\n")
        group.write_text(f"root:x:0:\nkrishiv:x:{gid}:\n")
    subprocess.run(
        [
            "docker",
            "run",
            "-d",
            "--name",
            name,
            "--user",
            f"{uid}:{gid}",
            "-v",
            f"{passwd}:/etc/passwd:ro",
            "-v",
            f"{group}:/etc/group:ro",
            "-p",
            "127.0.0.1::8181",
            "-v",
            f"{warehouse_dir}:{warehouse_dir}",
            "-e",
            f"CATALOG_WAREHOUSE={warehouse}",
            image,
        ],
        check=True,
        capture_output=True,
    )
    try:
        mapped = subprocess.run(
            ["docker", "port", name, "8181/tcp"], check=True, capture_output=True, text=True
        ).stdout.splitlines()[0]
        url = f"http://127.0.0.1:{mapped.rsplit(':', 1)[1]}"
        _wait_ready(url)
        yield url, warehouse
    finally:
        if request.session.testsfailed:
            # The tests only see the server's HTTP 500; its own log says why.
            logs = subprocess.run(
                ["docker", "logs", "--tail", "120", name], check=False, capture_output=True, text=True
            )
            print(f"--- {name} log (last 120 lines) ---\n{logs.stdout}{logs.stderr}", file=sys.__stderr__)
        # Only the container this fixture named is ever removed. With KRISHIV_INTEROP_KEEP set the caller (the CI
        # workflow) reads its log and removes it.
        if not os.environ.get("KRISHIV_INTEROP_KEEP"):
            subprocess.run(["docker", "rm", "-f", name], check=False, capture_output=True)


@pytest.fixture(scope="session")
def pyiceberg_catalog(rest_fixture):
    from pyiceberg.catalog import load_catalog

    uri, warehouse = rest_fixture
    return load_catalog("rest", uri=uri, warehouse=warehouse)


@pytest.fixture
def new_session(rest_fixture):
    """Makes an embedded Krishiv session with the REST fixture as catalog `lake` (sessions cache table metadata)."""
    from krishiv.sql import SparkSession

    uri, warehouse = rest_fixture

    def make(*, write: bool = False):
        builder = (
            SparkSession.builder
            .config("krishiv.catalog.lake.type", "iceberg-rest")
            .config("krishiv.catalog.lake.uri", uri)
            .config("krishiv.catalog.lake.warehouse", warehouse)
            .config("krishiv.catalog.lake.storage", "allowed-prefixes")
        )  # fmt: skip
        if write:
            # Without `option.write` every declared table is read-only (docs/connectors/iceberg.md).
            builder = builder.config("krishiv.catalog.lake.option.write", "true")
        return builder.create()

    return make


@pytest.fixture
def krishiv(new_session):
    return new_session()


@pytest.fixture
def krishiv_writer(new_session):
    """A session whose catalog `lake` accepts writes."""
    return new_session(write=True)


@pytest.fixture
def ns(pyiceberg_catalog) -> str:
    """A namespace of its own for one test, so tests never see each other's tables."""
    name = f"t_{uuid.uuid4().hex[:12]}"
    pyiceberg_catalog.create_namespace(name)
    return name


@pytest.fixture
def parquet_dir(tmp_path: Path) -> Path:
    return tmp_path
