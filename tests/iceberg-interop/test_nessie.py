# SPDX-License-Identifier: Apache-2.0
"""Project Nessie as the REST catalog (ice-catalog-matrix): no authentication, the session's own S3 keys (MinIO).

Nessie's Iceberg REST endpoint needs an object store, so the suite runs MinIO and Nessie (in-memory version store) in
Docker, Nessie on the host network so the endpoint it hands out is reachable by the test process too. Neither side gets
credentials from the catalog: PyIceberg and Krishiv use MinIO's keys from their own configuration.

Environment:
  NESSIE_IMAGE  (default: Nessie 1.24 pinned by digest below)
  MINIO_IMAGE   (as test_lakekeeper.py)
"""

from __future__ import annotations

import os
import subprocess
import time
import urllib.request

import pytest

from test_lakekeeper import KEY, MINIO_IMAGE, _docker, _free_port, _published

pytestmark = pytest.mark.docker

NESSIE_IMAGE = os.environ.get(
    "NESSIE_IMAGE",
    "ghcr.io/projectnessie/nessie@sha256:ddf3938c4f381f8ac90b04b2db13e68136212fafa4575eecdc65f5eba6d557d6",
)


@pytest.fixture(scope="module")
def nessie(request: pytest.FixtureRequest):
    """`(catalog_url, minio_endpoint)` of a Nessie with the warehouse `wh` on the bucket `warehouse`."""
    from pyarrow import fs

    tag = f"krishiv-nessie-interop-{os.getpid()}"
    names = [f"{tag}-minio", f"{tag}-srv"]
    try:
        _docker("run", "-d", "--name", names[0], "-p", "127.0.0.1::9000", "-e", f"MINIO_ROOT_USER={KEY}",
                "-e", f"MINIO_ROOT_PASSWORD={KEY}", MINIO_IMAGE, "server", "/data")  # fmt: skip
        minio = _published(names[0], 9000)
        endpoint = f"http://127.0.0.1:{minio}"
        bucket_fs = fs.S3FileSystem(
            access_key=KEY, secret_key=KEY, endpoint_override=f"127.0.0.1:{minio}", scheme="http",
            allow_bucket_creation=True,
        )  # fmt: skip
        for _ in range(60):
            try:
                bucket_fs.create_dir("warehouse")
                break
            except OSError:
                time.sleep(1)
        else:
            pytest.fail("MinIO did not start")
        port = _free_port()
        s3 = "nessie.catalog.service.s3.default-options"
        settings = {
            "quarkus.http.port": str(port),
            "quarkus.management.port": str(_free_port()),
            "nessie.catalog.default-warehouse": "wh",
            "nessie.catalog.warehouses.wh.location": "s3://warehouse/wh",
            f"{s3}.endpoint": endpoint,
            f"{s3}.region": "us-east-1",
            f"{s3}.path-style-access": "true",
            f"{s3}.request-signing-enabled": "false",
            f"{s3}.access-key": "urn:nessie-secret:quarkus:interop.s3",
            "interop.s3.name": KEY,
            "interop.s3.secret": KEY,
        }
        env = [arg for k, v in settings.items() for arg in ("-e", f"{k}={v}")]
        _docker("run", "-d", "--name", names[1], "--network", "host", *env, NESSIE_IMAGE)
        base = f"http://127.0.0.1:{port}"
        for _ in range(90):
            try:
                urllib.request.urlopen(f"{base}/iceberg/v1/config", timeout=2).close()
                break
            except OSError:
                time.sleep(1)
        else:
            pytest.fail("Nessie did not start")
        yield f"{base}/iceberg", endpoint
    finally:
        if request.session.testsfailed:
            logs = subprocess.run(
                ["docker", "logs", "--tail", "60", names[1]], check=False, capture_output=True, text=True
            )
            print(f"--- {names[1]} log ---\n{logs.stdout[-3000:]}{logs.stderr[-1000:]}")
        if not os.environ.get("KRISHIV_INTEROP_KEEP"):
            for n in names:
                subprocess.run(["docker", "rm", "-f", n], check=False, capture_output=True)


@pytest.fixture(scope="module")
def pyiceberg_nessie(nessie):
    from pyiceberg.catalog import load_catalog

    uri, endpoint = nessie
    return load_catalog(
        "nessie",
        uri=uri,
        **{
            "s3.endpoint": endpoint,
            "s3.access-key-id": KEY,
            "s3.secret-access-key": KEY,
            "s3.path-style-access": "true",
            "s3.region": "us-east-1",
        },
    )


def _session(nessie, *, write: bool = False):
    from krishiv.sql import SparkSession

    uri, endpoint = nessie
    b = (
        SparkSession.builder
        .config("krishiv.catalog.lake.type", "iceberg-rest")
        .config("krishiv.catalog.lake.uri", uri)
        .config("krishiv.catalog.lake.warehouse", "wh")
        .config("krishiv.catalog.lake.allowInsecure", "true")
        .config("krishiv.catalog.lake.storage", "allowed-prefixes")
        .config("fs.s3a.endpoint", endpoint)
        .config("fs.s3a.path.style.access", "true")
        .config("fs.s3a.region", "us-east-1")
        .config("fs.s3a.access.key", KEY)
        .config("fs.s3a.secret.key", KEY)
    )  # fmt: skip
    if write:
        b = b.config("krishiv.catalog.lake.option.write", "true")
    return b.create()


def _with_pyarrow_io(table):
    """Nessie's table config names `FsspecFileIO`, which needs s3fs (not a dependency here)."""
    from pyiceberg.io.pyarrow import PyArrowFileIO

    table.io = PyArrowFileIO(table.io.properties)
    return table


def _table(catalog, ns: str, name: str):
    import pyarrow as pa

    catalog.create_namespace_if_not_exists(ns)
    schema = pa.schema([("id", pa.int64()), ("n", pa.int64())])
    return _with_pyarrow_io(catalog.create_table(f"{ns}.{name}", schema)), schema


def test_krishiv_reads_a_table_pyiceberg_wrote(pyiceberg_nessie, nessie):
    import pyarrow as pa

    table, schema = _table(pyiceberg_nessie, "r", "t")
    table.append(pa.table({"id": [2, 1], "n": [20, 10]}, schema=schema))
    table.append(pa.table({"id": [3], "n": [30]}, schema=schema))
    rows = _session(nessie).sql("SELECT id, n FROM lake.r.t ORDER BY id").collect()
    assert [(r["id"], r["n"]) for r in rows] == [(1, 10), (2, 20), (3, 30)]


def test_pyiceberg_reads_a_krishiv_append(pyiceberg_nessie, nessie):
    """Integer columns only: Krishiv's files hold `string_view`, which pyarrow cannot merge with `string`."""
    import pyarrow as pa

    table, schema = _table(pyiceberg_nessie, "w", "t")
    table.append(pa.table({"id": [1], "n": [10]}, schema=schema))
    _session(nessie, write=True).sql("INSERT INTO lake.w.t VALUES (2, 20)").collect()
    back = _with_pyarrow_io(pyiceberg_nessie.load_table("w.t"))
    summary = back.current_snapshot().summary
    assert summary["added-records"] == "1"
    assert summary["total-records"] == "2"
    assert sorted(back.scan().to_arrow().to_pylist(), key=lambda r: r["id"]) == [
        {"id": 1, "n": 10}, {"id": 2, "n": 20},
    ]  # fmt: skip
