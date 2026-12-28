# SPDX-License-Identifier: Apache-2.0
"""Lakekeeper as the REST catalog (0.4 W3, IW-6): vended S3 credentials (MinIO STS), the remote-signing refusal.

Lakekeeper has no local-file warehouse (S3, ADLS, GCS only), so the suite runs PostgreSQL, MinIO and Lakekeeper in
Docker. Lakekeeper runs on the host network so the endpoint it hands out (`http://127.0.0.1:<minio>`) is reachable by
the test process as well as by Lakekeeper. Krishiv reads with `storage = vended` (the catalog's credentials). The
store's endpoint is the session's `fs.s3a.endpoint`, or the one Lakekeeper hands out when `allowConfigKeys` lists it.

Environment:
  LAKEKEEPER_IMAGE  (default: Lakekeeper 0.15.3 pinned by digest below)
  MINIO_IMAGE       (default: pinned by digest below)
"""

from __future__ import annotations

import json
import os
import socket
import subprocess
import time
import urllib.error
import urllib.request

import pytest

pytestmark = pytest.mark.docker

LAKEKEEPER_IMAGE = os.environ.get(
    "LAKEKEEPER_IMAGE",
    "quay.io/lakekeeper/catalog@sha256:44c71546537d905e6b0a4c4e0b754998e0f8c65b6eab0b7b3c40849082dfb628",
)
MINIO_IMAGE = os.environ.get(
    "MINIO_IMAGE",
    "cgr.dev/chainguard/minio@sha256:fb893e36fc369d41e92f678b17ec27378fa5bf0576aeef7ac15460c13629ab5a",
)
POSTGRES_IMAGE = os.environ.get(
    "LAKEKEEPER_POSTGRES_IMAGE",
    "postgres@sha256:3540c0362c809df084ffac0ae69fe794515f9de92692f02178bcdce0ef0302ac",
)
KEY = "minioadmin"  # a throwaway container's root credential


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def _docker(*args: str) -> str:
    return subprocess.run(["docker", *args], check=True, capture_output=True, text=True).stdout.strip()


def _published(name: str, port: int) -> int:
    return int(_docker("port", name, f"{port}/tcp").splitlines()[0].rsplit(":", 1)[1])


def _call(base: str, method: str, path: str, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(base + path, data=data, method=method, headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as resp:
            text = resp.read()
            return json.loads(text) if text else None
    except urllib.error.HTTPError as e:
        raise AssertionError(f"{method} {path}: {e.code} {e.read().decode()[:400]}") from e


def _warehouse(base: str, name: str, endpoint: str, *, vended: bool) -> None:
    profile = {
        "type": "s3", "bucket": "warehouse", "region": "us-east-1", "endpoint": endpoint,
        "path-style-access": True, "flavor": "s3-compat", "key-prefix": name,
        "sts-enabled": vended, "remote-signing-enabled": not vended,
    }  # fmt: skip
    if vended:
        profile["sts-role-arn"] = "arn:aws:iam::000000000000:role/krishiv-interop"
    _call(base, "POST", "/management/v1/warehouse", {
        "warehouse-name": name, "storage-profile": profile,
        "storage-credential": {"type": "s3", "credential-type": "access-key",
                               "aws-access-key-id": KEY, "aws-secret-access-key": KEY},
    })  # fmt: skip


@pytest.fixture(scope="module")
def lakekeeper(request: pytest.FixtureRequest):
    """`(catalog_url, minio_endpoint)`; warehouses `kwh` (vended credentials) and `swh` (remote signing)."""
    from pyarrow import fs

    tag = f"krishiv-lk-interop-{os.getpid()}"
    names = [f"{tag}-pg", f"{tag}-minio", f"{tag}-srv"]
    try:
        _docker("run", "-d", "--name", names[0], "-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD=pw",
                "-e", "POSTGRES_DB=lk", POSTGRES_IMAGE)  # fmt: skip
        _docker("run", "-d", "--name", names[1], "-p", "127.0.0.1::9000", "-e", f"MINIO_ROOT_USER={KEY}",
                "-e", f"MINIO_ROOT_PASSWORD={KEY}", MINIO_IMAGE, "server", "/data")  # fmt: skip
        pg, minio = _published(names[0], 5432), _published(names[1], 9000)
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
        env = [
            "-e", f"LAKEKEEPER__PG_DATABASE_URL_READ=postgresql://postgres:pw@127.0.0.1:{pg}/lk",
            "-e", f"LAKEKEEPER__PG_DATABASE_URL_WRITE=postgresql://postgres:pw@127.0.0.1:{pg}/lk",
            "-e", "LAKEKEEPER__PG_ENCRYPTION_KEY=krishiv-interop-key-not-secret",
            "-e", f"LAKEKEEPER__LISTEN_PORT={port}", "-e", "LAKEKEEPER__METRICS_PORT=0",
        ]  # fmt: skip
        for _ in range(60):  # PostgreSQL takes a few seconds to accept connections
            migrate = subprocess.run(
                ["docker", "run", "--rm", "--network", "host", *env, LAKEKEEPER_IMAGE, "migrate"],
                check=False, capture_output=True,
            )  # fmt: skip
            if migrate.returncode == 0:
                break
            time.sleep(1)
        else:
            pytest.fail(f"lakekeeper migrate failed: {migrate.stderr.decode()[-400:]}")
        _docker("run", "-d", "--name", names[2], "--network", "host", *env, LAKEKEEPER_IMAGE, "serve")
        base = f"http://127.0.0.1:{port}"
        for _ in range(60):
            try:
                urllib.request.urlopen(f"{base}/health", timeout=2).close()
                break
            except OSError:
                time.sleep(1)
        else:
            pytest.fail("Lakekeeper did not start")
        _call(base, "POST", "/management/v1/bootstrap", {"accept-terms-of-use": True})
        _warehouse(base, "kwh", endpoint, vended=True)
        _warehouse(base, "swh", endpoint, vended=False)
        yield f"{base}/catalog", endpoint
    finally:
        if request.session.testsfailed:
            logs = subprocess.run(
                ["docker", "logs", "--tail", "60", names[2]], check=False, capture_output=True, text=True
            )
            print(f"--- {names[2]} log ---\n{logs.stdout[-3000:]}{logs.stderr[-1000:]}")
        if not os.environ.get("KRISHIV_INTEROP_KEEP"):
            for n in names:
                subprocess.run(["docker", "rm", "-f", n], check=False, capture_output=True)


@pytest.fixture(scope="module")
def pyiceberg_lk(lakekeeper):
    from pyiceberg.catalog import load_catalog

    uri, _ = lakekeeper
    return load_catalog("lk", uri=uri, warehouse="kwh", **{"header.X-Iceberg-Access-Delegation": "vended-credentials"})


def _session(lakekeeper, warehouse: str, *, write: bool = False, vended_endpoint: bool = False):
    """A session on `warehouse`; with `vended_endpoint` the store's endpoint comes from the catalog, not the session."""
    from krishiv.sql import SparkSession

    uri, endpoint = lakekeeper
    b = (
        SparkSession.builder
        .config("krishiv.catalog.lake.type", "iceberg-rest")
        .config("krishiv.catalog.lake.uri", uri)
        .config("krishiv.catalog.lake.warehouse", warehouse)
        .config("krishiv.catalog.lake.allowInsecure", "true")
        .config("krishiv.catalog.lake.storage", "vended")
    )  # fmt: skip
    if vended_endpoint:
        b = b.config("krishiv.catalog.lake.allowConfigKeys", "s3.endpoint,s3.path-style-access,client.region")
    else:
        b = (
            b
            .config("fs.s3a.endpoint", endpoint)
            .config("fs.s3a.path.style.access", "true")
            .config("fs.s3a.region", "us-east-1")
        )  # fmt: skip
    if write:
        b = b.config("krishiv.catalog.lake.option.write", "true")
    return b.create()


def _table(catalog, ns: str, name: str):
    import pyarrow as pa

    catalog.create_namespace_if_not_exists(ns)
    schema = pa.schema([("id", pa.int64()), ("n", pa.int64())])
    return catalog.create_table(f"{ns}.{name}", schema), schema


def test_krishiv_reads_a_table_pyiceberg_wrote_with_vended_credentials(pyiceberg_lk, lakekeeper):
    import pyarrow as pa

    table, schema = _table(pyiceberg_lk, "r", "t")
    table.append(pa.table({"id": [2, 1], "n": [20, 10]}, schema=schema))
    table.append(pa.table({"id": [3], "n": [30]}, schema=schema))
    rows = _session(lakekeeper, "kwh").sql("SELECT id, n FROM lake.r.t ORDER BY id").collect()
    assert [(r["id"], r["n"]) for r in rows] == [(1, 10), (2, 20), (3, 30)]


def test_krishiv_uses_the_endpoint_the_catalog_hands_out(pyiceberg_lk, lakekeeper):
    """`allowConfigKeys`: no `fs.s3a.*` in the session, one append and one read at the endpoint Lakekeeper vends."""
    import pyarrow as pa

    table, schema = _table(pyiceberg_lk, "e", "t")
    table.append(pa.table({"id": [1], "n": [10]}, schema=schema))
    spark = _session(lakekeeper, "kwh", write=True, vended_endpoint=True)
    spark.sql("INSERT INTO lake.e.t VALUES (2, 20)").collect()
    rows = spark.sql("SELECT id, n FROM lake.e.t ORDER BY id").collect()
    assert [(r["id"], r["n"]) for r in rows] == [(1, 10), (2, 20)]


def test_pyiceberg_reads_a_krishiv_append(pyiceberg_lk, lakekeeper):
    """Integer columns only: Krishiv's files hold `string_view`, which pyarrow cannot merge with `string`."""
    import pyarrow as pa

    table, schema = _table(pyiceberg_lk, "w", "t")
    table.append(pa.table({"id": [1], "n": [10]}, schema=schema))
    _session(lakekeeper, "kwh", write=True).sql("INSERT INTO lake.w.t VALUES (2, 20)").collect()
    back = pyiceberg_lk.load_table("w.t")
    summary = back.current_snapshot().summary
    assert summary["added-records"] == "1"
    assert summary["total-records"] == "2"
    assert sorted(back.scan().to_arrow().to_pylist(), key=lambda r: r["id"]) == [
        {"id": 1, "n": 10}, {"id": 2, "n": 20},
    ]  # fmt: skip


def test_remote_signing_is_refused(lakekeeper):
    """A warehouse that answers with remote signing (no STS): Krishiv refuses to read it (`declared/table.rs`)."""
    from pyiceberg.catalog import load_catalog

    uri, endpoint = lakekeeper
    signing = load_catalog(
        "lks",
        uri=uri,
        warehouse="swh",
        **{
            "s3.endpoint": endpoint,
            "s3.access-key-id": KEY,
            "s3.secret-access-key": KEY,
            "s3.path-style-access": "true",
        },
    )
    # An empty table: the refusal comes from the loadTable answer (signing a write needs s3fs).
    _table(signing, "s", "t")
    with pytest.raises(Exception, match=r"(?i)remote signing|UNSUPPORTED_FEATURE"):
        _session(lakekeeper, "swh").sql("SELECT * FROM lake.s.t").collect()
