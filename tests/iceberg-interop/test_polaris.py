# SPDX-License-Identifier: Apache-2.0
"""Apache Polaris as the REST catalog (0.4 W3, IW-6): OAuth2 client credentials, a `prefix`-less warehouse name.

Polaris runs in Docker with in-memory persistence and a FILE catalog on a host folder mounted at the same path, so
PyIceberg writes and an embedded Krishiv session reads (and appends to) the same files. Krishiv authenticates with
`auth = client-credentials` against Polaris's own token endpoint; PyIceberg with its `credential`.

Environment:
  POLARIS_IMAGE   image (default: a digest of `apache/polaris:latest`, 2026-12-16)
"""

from __future__ import annotations

import json
import os
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request

import pytest

pytestmark = pytest.mark.docker

# `apache/polaris:latest` of 2026-12-16; pinned by digest so a Polaris release cannot change the suite.
IMAGE = os.environ.get(
    "POLARIS_IMAGE", "apache/polaris@sha256:f2a9a03f4e6ef40045c629bbd0d83d404f638e5900759438f5f4b6711a93d61c"
)
SECRET = "s3cr3t"  # the bootstrap credential of a throwaway, in-memory container


def _call(base: str, method: str, path: str, body=None, token: str | None = None, form: bool = False):
    headers = {}
    data = None
    if body is not None:
        data = urllib.parse.urlencode(body).encode() if form else json.dumps(body).encode()
        headers["Content-Type"] = "application/x-www-form-urlencoded" if form else "application/json"
    if token:
        headers["Authorization"] = f"Bearer {token}"
    req = urllib.request.Request(base + path, data=data, method=method, headers=headers)
    with urllib.request.urlopen(req, timeout=10) as resp:
        text = resp.read()
        return json.loads(text) if text else None


@pytest.fixture(scope="module")
def polaris(request: pytest.FixtureRequest, tmp_path_factory: pytest.TempPathFactory):
    """`(base_url, catalog_name)` of a Polaris with one FILE catalog the root principal may write."""
    warehouse = tmp_path_factory.mktemp("polaris-wh")
    warehouse.chmod(0o777)
    name = f"krishiv-polaris-interop-{os.getpid()}"
    uid, gid = os.getuid(), os.getgid()
    # As for the REST fixture (conftest.py): Hadoop's login fails for a uid the image does not list.
    subprocess.run(
        ["docker", "run", "-d", "--name", name, "--user", f"{uid}:{gid}",
         "-v", "/etc/passwd:/etc/passwd:ro", "-v", "/etc/group:/etc/group:ro",
         "-p", "127.0.0.1::8181", "-v", f"{warehouse}:{warehouse}",
         "-e", f"POLARIS_BOOTSTRAP_CREDENTIALS=POLARIS,root,{SECRET}",
         # In-memory persistence and the FILE storage type are "severe" readiness issues; this is a test container.
         "-e", "polaris.readiness.ignore-severe-issues=true",
         "-e", 'polaris.features."SUPPORTED_CATALOG_STORAGE_TYPES"=["FILE"]',
         "-e", 'polaris.features."ALLOW_INSECURE_STORAGE_TYPES"=true',
         IMAGE],
        check=True, capture_output=True,
    )  # fmt: skip
    try:
        mapped = subprocess.run(
            ["docker", "port", name, "8181/tcp"], check=True, capture_output=True, text=True
        ).stdout.splitlines()[0]
        base = f"http://127.0.0.1:{mapped.rsplit(':', 1)[1]}"
        token = None
        for _ in range(90):
            try:
                token = _call(
                    base, "POST", "/api/catalog/v1/oauth/tokens",
                    {"grant_type": "client_credentials", "client_id": "root", "client_secret": SECRET,
                     "scope": "PRINCIPAL_ROLE:ALL"},
                    form=True,
                )["access_token"]  # fmt: skip
                break
            except (OSError, urllib.error.URLError):
                time.sleep(1)
        if token is None:
            pytest.fail("Polaris did not start")
        _call(base, "POST", "/api/management/v1/catalogs", {"catalog": {
            "name": "kcat", "type": "INTERNAL", "readOnly": False,
            "properties": {"default-base-location": f"file://{warehouse}"},
            "storageConfigInfo": {"storageType": "FILE", "allowedLocations": [f"file://{warehouse}"]},
        }}, token)  # fmt: skip
        roles = "/api/management/v1/catalogs/kcat/catalog-roles"
        _call(base, "POST", roles, {"catalogRole": {"name": "writer"}}, token)
        _call(base, "PUT", f"{roles}/writer/grants",
              {"grant": {"type": "catalog", "privilege": "CATALOG_MANAGE_CONTENT"}}, token)  # fmt: skip
        _call(base, "PUT", "/api/management/v1/principal-roles/service_admin/catalog-roles/kcat",
              {"catalogRole": {"name": "writer"}}, token)  # fmt: skip
        yield base, "kcat"
    finally:
        if request.session.testsfailed:
            logs = subprocess.run(["docker", "logs", "--tail", "80", name], check=False, capture_output=True, text=True)
            print(f"--- {name} log ---\n{logs.stdout}{logs.stderr}")
        if not os.environ.get("KRISHIV_INTEROP_KEEP"):
            subprocess.run(["docker", "rm", "-f", name], check=False, capture_output=True)


@pytest.fixture(scope="module")
def pyiceberg_polaris(polaris):
    from pyiceberg.catalog import load_catalog

    base, catalog = polaris
    return load_catalog(
        "polaris", uri=f"{base}/api/catalog", warehouse=catalog, credential=f"root:{SECRET}",
        scope="PRINCIPAL_ROLE:ALL", **{"oauth2-server-uri": f"{base}/api/catalog/v1/oauth/tokens"},
    )  # fmt: skip


@pytest.fixture
def new_session(polaris, monkeypatch):
    from krishiv.sql import SparkSession

    base, catalog = polaris
    monkeypatch.setenv("POLARIS_TEST_SECRET", SECRET)

    def make(write: bool = False):
        b = (
            SparkSession.builder
            .config("krishiv.catalog.lake.type", "iceberg-rest")
            .config("krishiv.catalog.lake.uri", f"{base}/api/catalog")
            .config("krishiv.catalog.lake.warehouse", catalog)
            .config("krishiv.catalog.lake.auth", "client-credentials")
            .config("krishiv.catalog.lake.clientId", "root")
            .config("krishiv.catalog.lake.clientSecret", "env:POLARIS_TEST_SECRET")
            .config("krishiv.catalog.lake.tokenEndpoint", f"{base}/api/catalog/v1/oauth/tokens")
            .config("krishiv.catalog.lake.scope", "PRINCIPAL_ROLE:ALL")
            .config("krishiv.catalog.lake.allowInsecure", "true")
            .config("krishiv.catalog.lake.storage", "allowed-prefixes")
        )  # fmt: skip
        if write:
            b = b.config("krishiv.catalog.lake.option.write", "true")
        return b.create()

    return make


def _table(pyiceberg_polaris, ns: str, name: str, ints_only: bool = False):
    import pyarrow as pa

    pyiceberg_polaris.create_namespace_if_not_exists(ns)
    schema = pa.schema([("id", pa.int64()), ("s", pa.int64() if ints_only else pa.string())])
    return pyiceberg_polaris.create_table(f"{ns}.{name}", schema), schema


def test_krishiv_reads_a_table_pyiceberg_wrote(pyiceberg_polaris, new_session):
    import pyarrow as pa

    table, schema = _table(pyiceberg_polaris, "r", "t")
    table.append(pa.table({"id": [2, 1], "s": ["b", "a"]}, schema=schema))
    table.append(pa.table({"id": [3], "s": ["c"]}, schema=schema))
    rows = new_session().sql("SELECT id, s FROM lake.r.t ORDER BY id").collect()
    assert [(r["id"], r["s"]) for r in rows] == [(1, "a"), (2, "b"), (3, "c")]
    assert sorted(table.scan().to_arrow().to_pylist(), key=lambda r: r["id"]) == [
        {"id": 1, "s": "a"}, {"id": 2, "s": "b"}, {"id": 3, "s": "c"},
    ]  # fmt: skip


def test_pyiceberg_reads_a_krishiv_append(pyiceberg_polaris, new_session):
    """Integer columns only: Krishiv's files hold `string_view`, which pyarrow cannot merge with PyIceberg's `string`
    (the known gap pinned in `test_krishiv_writes.py`)."""
    import pyarrow as pa

    table, schema = _table(pyiceberg_polaris, "w", "t", ints_only=True)
    table.append(pa.table({"id": [1], "s": [10]}, schema=schema))
    new_session(write=True).sql("INSERT INTO lake.w.t VALUES (2, 20)").collect()
    back = pyiceberg_polaris.load_table("w.t")
    summary = back.current_snapshot().summary
    assert summary["added-records"] == "1"
    assert summary["total-records"] == "2"
    assert sorted(back.scan().to_arrow().to_pylist(), key=lambda r: r["id"]) == [
        {"id": 1, "s": 10}, {"id": 2, "s": 20},
    ]  # fmt: skip


def test_a_wrong_secret_is_refused(polaris, monkeypatch):
    from krishiv.sql import SparkSession

    base, catalog = polaris
    monkeypatch.setenv("POLARIS_BAD_SECRET", "nope")
    session = (
        SparkSession.builder
        .config("krishiv.catalog.lake.type", "iceberg-rest")
        .config("krishiv.catalog.lake.uri", f"{base}/api/catalog")
        .config("krishiv.catalog.lake.warehouse", catalog)
        .config("krishiv.catalog.lake.auth", "client-credentials")
        .config("krishiv.catalog.lake.clientId", "root")
        .config("krishiv.catalog.lake.clientSecret", "env:POLARIS_BAD_SECRET")
        .config("krishiv.catalog.lake.tokenEndpoint", f"{base}/api/catalog/v1/oauth/tokens")
        .config("krishiv.catalog.lake.allowInsecure", "true")
        .create()
    )  # fmt: skip
    with pytest.raises(Exception, match="refused the client credentials"):
        session.sql("SELECT * FROM lake.r.t").collect()
