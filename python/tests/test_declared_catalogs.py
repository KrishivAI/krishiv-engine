# SPDX-License-Identifier: Apache-2.0
"""Catalogs declared on the session builder (``krishiv.catalog.<name>.*``, the lakehouse guide's "Declare a
catalog"): an embedded session takes them as declarations of its catalog registry, not as configuration (they
were ``KRISHIV_UNKNOWN_CONFIG`` before).

The offline tests run a small Iceberg REST stub in this process (``/v1/config`` and the namespace and table
listings). The smoke runs when ``ICEBERG_REST_URI`` names a real Iceberg REST catalog
(``tests/scripts/iceberg_rest_fixture.sh`` starts the Apache fixture in Docker)."""

from __future__ import annotations

import json
import os
import threading
import urllib.request
import uuid
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

import krishiv
from krishiv.errors import AnalysisException, PySparkException
from krishiv.sql import SparkSession

REST_URI = os.environ.get("ICEBERG_REST_URI")


def _snapshot(snapshot_id: int, sequence: int) -> dict[str, object]:
    return {
        "snapshot-id": snapshot_id,
        "sequence-number": sequence,
        "timestamp-ms": 1_700_000_000_000 + sequence,
        "manifest-list": f"s3://b/v/metadata/snap-{snapshot_id}.avro",
        "summary": {"operation": "append"},
        "schema-id": 0,
    }


def _field(field_id: int, name: str) -> dict[str, object]:
    return {"id": field_id, "name": name, "required": False, "type": "int"}


# A table whose column `y` was added after its last snapshot: a version read under its own schema has only `x`.
VERSIONED = {
    "format-version": 2,
    "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
    "location": "s3://b/v",
    "last-sequence-number": 2,
    "last-updated-ms": 1_700_000_000_002,
    "last-column-id": 2,
    "current-schema-id": 1,
    "schemas": [
        {"type": "struct", "schema-id": 0, "fields": [_field(1, "x")]},
        {"type": "struct", "schema-id": 1, "fields": [_field(1, "x"), _field(2, "y")]},
    ],
    "default-spec-id": 0,
    "partition-specs": [{"spec-id": 0, "fields": []}],
    "last-partition-id": 999,
    "default-sort-order-id": 0,
    "sort-orders": [{"order-id": 0, "fields": []}],
    "properties": {},
    "current-snapshot-id": 12,
    "snapshots": [_snapshot(11, 1), _snapshot(12, 2)],
    "snapshot-log": [
        {"snapshot-id": 11, "timestamp-ms": 1_700_000_000_001},
        {"snapshot-id": 12, "timestamp-ms": 1_700_000_000_002},
    ],
    "metadata-log": [],
    "refs": {
        "main": {"snapshot-id": 12, "type": "branch"},
        "b": {"snapshot-id": 11, "type": "branch"},
        "x": {"snapshot-id": 11, "type": "tag"},
    },
}

# What the stub answers, by path: one namespace `rc` whose listing holds one table `t`; `v` loads but is not listed.
ANSWERS: dict[str, object] = {
    "/v1/config": {"defaults": {}, "overrides": {}},
    "/v1/namespaces": {"namespaces": [["rc"]]},
    "/v1/namespaces/rc/tables": {"identifiers": [{"namespace": ["rc"], "name": "t"}]},
    "/v1/namespaces/rc/tables/t": {
        "metadata-location": "file:///nowhere/t/metadata/v1.metadata.json",
        "metadata": {
            "format-version": 2,
            "table-uuid": "9c12d441-03fe-4693-9a96-a0705ddf69c1",
            "location": "file:///nowhere/t",
            "last-sequence-number": 0,
            "last-updated-ms": 0,
            "last-column-id": 1,
            "schemas": [
                {"type": "struct", "schema-id": 0, "fields": [{"id": 1, "name": "x", "required": False, "type": "int"}]}
            ],
            "current-schema-id": 0,
            "partition-specs": [{"spec-id": 0, "fields": []}],
            "default-spec-id": 0,
            "last-partition-id": 999,
            "sort-orders": [{"order-id": 0, "fields": []}],
            "default-sort-order-id": 0,
        },
    },
    "/v1/namespaces/rc/tables/v": {
        "metadata-location": "s3://b/v/metadata/v2.metadata.json",
        "metadata": VERSIONED,
        "config": {},
    },
}


class _Stub(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        body = ANSWERS.get(self.path.split("?", 1)[0])
        # A REST server names what is missing; a 404 of any other type is a catalog failure to the client.
        kind = "NoSuchTableException" if "/tables/" in self.path else "x"
        data = json.dumps(body if body is not None else {"error": {"message": "no", "type": kind, "code": 404}})
        self.send_response(200 if body is not None else 404)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data.encode())

    def log_message(self, format: str, *args: object) -> None:
        pass


@pytest.fixture
def stub_uri() -> Iterator[str]:
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Stub)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_address[1]}"
    finally:
        server.shutdown()
        server.server_close()


def _declared(uri: str, name: str = "lake") -> SparkSession.Builder:
    b = SparkSession.builder
    for k, v in {"type": "iceberg-rest", "uri": uri, "storage": "allowed-prefixes"}.items():
        b = b.config(f"krishiv.catalog.{name}.{k}", v)
    return b


def test_a_builder_declares_an_iceberg_rest_catalog(stub_uri: str) -> None:
    s = _declared(stub_uri).create()
    try:
        assert [r[0] for r in s.sql("SHOW NAMESPACES IN lake").collect()] == ["rc"]
        assert [r["tableName"] for r in s.sql("SHOW TABLES IN lake.rc").collect()] == ["t"]
        assert "lake" in [c.name for c in s.catalog.listCatalogs()]
        # A declaration is not configuration: it is neither listed nor settable afterwards.
        assert s.conf.get("krishiv.catalog.lake.type", None) is None
    finally:
        s.stop()


def test_reader_options_pick_a_version_of_an_iceberg_table(stub_uri: str) -> None:
    # A branch reads the table's current schema; a tag, an id and a timestamp read their snapshot's own (ADR 0037).
    s = _declared(stub_uri).create()
    try:
        assert s.read.table("lake.rc.v").columns == ["x", "y"]
        for key, value, columns in [
            ("branch", "b", ["x", "y"]),
            ("versionAsOf", "b", ["x", "y"]),
            ("versionAsOf", "main", ["x", "y"]),
            ("versionAsOf", "x", ["x"]),
            ("versionAsOf", "11", ["x"]),
            ("timestampAsOf", "2100-01-01 00:00:00", ["x"]),
        ]:
            assert s.read.option(key, value).table("lake.rc.v").columns == columns, (key, value)
        assert s.table("lake.rc.v.branch_b").columns == ["x", "y"]
        assert s.table("lake.rc.v.tag_x").columns == ["x"]
        assert s.sql("SELECT * FROM lake.rc.v VERSION AS OF 'x'").columns == ["x"]
        with pytest.raises(PySparkException) as e:
            _ = s.read.option("branch", "none").table("lake.rc.v").columns
        assert e.value.getCondition() == "KRISHIV_TIME_TRAVEL_NOT_FOUND"
    finally:
        s.stop()


def test_start_local_takes_a_catalog_declaration(stub_uri: str) -> None:
    keys = {"type": "iceberg-rest", "uri": stub_uri, "storage": "allowed-prefixes"}
    with krishiv.start_local({f"krishiv.catalog.lake.{k}": v for k, v in keys.items()}) as server:
        assert server.running
        pytest.importorskip("pyspark.sql.connect.session")
        from pyspark.sql import SparkSession as ConnectSession  # ty: ignore[unresolved-import]

        client = ConnectSession.builder.remote(server.url).getOrCreate()
        try:
            assert [r[0] for r in client.sql("SHOW NAMESPACES IN lake").collect()] == ["rc"]
        finally:
            client.stop()


def test_the_default_catalog_and_spark_s_form(stub_uri: str) -> None:
    s = (
        SparkSession.builder.config("spark.sql.catalog.ice", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.ice.type", "rest")
        .config("spark.sql.catalog.ice.uri", stub_uri)
        .config("krishiv.catalog.ice.storage", "allowed-prefixes")
        .config("krishiv.catalog.default", "ice")
        .create()
    )
    try:
        assert s.catalog.currentCatalog() == "ice"
        assert [r[0] for r in s.sql("SHOW NAMESPACES").collect()] == ["rc"]
    finally:
        s.stop()


def test_a_refused_declaration_fails_the_build_by_its_own_class(stub_uri: str) -> None:
    with pytest.raises(PySparkException) as e:
        SparkSession.builder.config("krishiv.catalog.lake.type", "iceberg-rest").create()  # no uri
    assert e.value.getCondition() == "KRISHIV_INVALID_CONFIG_VALUE", e.value
    assert "needs a uri" in str(e.value)
    with pytest.raises(PySparkException) as e:
        _declared(stub_uri).config("krishiv.catalog.lake.nonsense", "1").create()
    assert e.value.getCondition() == "KRISHIV_INVALID_CONFIG_VALUE", e.value
    assert "has no setting `nonsense`" in str(e.value)


def test_a_session_without_declarations_is_unchanged() -> None:
    s = SparkSession.builder.config("spark.sql.ansi.enabled", "false").create()
    try:
        assert s.catalog.listCatalogs()[0].name == "spark_catalog"
        assert s.conf.get("spark.sql.ansi.enabled") == "false"
    finally:
        s.stop()


_DELTA_CATALOG = ("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")


def test_the_session_catalog_keys_stay_configuration(stub_uri: str) -> None:
    # delta-spark's documented builder setup configures `spark_catalog`, which is not a declaration.
    s = SparkSession.builder.config(*_DELTA_CATALOG).create()
    try:
        assert s.sql("SELECT 1 AS one").collect()[0]["one"] == 1
    finally:
        s.stop()
    s = _declared(stub_uri).config(*_DELTA_CATALOG).config("spark.sql.defaultcatalog", "lake").create()
    try:
        assert s.sql("SELECT current_catalog() AS c").collect()[0]["c"] == "lake"
        assert s.conf.get("spark.sql.defaultCatalog") == "lake"
        # Configuration keeps the key under its one spelling, as `krishiv server` does.
        listed = [r[0] for r in s.sql("SET").collect() if r[0].lower() == "spark.sql.defaultcatalog"]
        assert listed == ["spark.sql.defaultCatalog"]
        assert s.sql("SELECT 1 AS one").collect()[0]["one"] == 1
    finally:
        s.stop()


@pytest.mark.skipif(REST_URI is None, reason="no ICEBERG_REST_URI (tests/scripts/iceberg_rest_fixture.sh starts one)")
def test_smoke_against_an_iceberg_rest_catalog() -> None:
    # The 0.3 RC smoke's embedded Iceberg part (SMOKE-iceberg-builder, SMOKE-iceberg-list-namespaces).
    assert REST_URI is not None
    # A namespace of this run's own, made through the REST API, is the oracle: the listing must hold it.
    ns = f"smoke_{uuid.uuid4().hex[:8]}"
    request = urllib.request.Request(
        f"{REST_URI.rstrip('/')}/v1/namespaces",
        data=json.dumps({"namespace": [ns], "properties": {}}).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        assert response.status == 200
    s = _declared(REST_URI).create()
    try:
        names = [r[0] for r in s.sql("SHOW NAMESPACES IN lake").collect()]
        assert ns in names, names
        assert "lake" in [c.name for c in s.catalog.listCatalogs()]
    finally:
        s.stop()


def test_new_session_keeps_the_declarations(stub_uri: str) -> None:
    name = f"c{uuid.uuid4().hex[:8]}"
    s = _declared(stub_uri, name).create()
    try:
        other = s.newSession()
        assert [c.name for c in other.catalog.listCatalogs()] == [c.name for c in s.catalog.listCatalogs()]
        assert name in [c.name for c in other.catalog.listCatalogs()]
        assert [r[0] for r in other.sql(f"SHOW NAMESPACES IN {name}").collect()] == ["rc"]
    finally:
        s.stop()


@pytest.mark.parametrize(
    "key",
    [
        "versionAsOf",
        "timestampAsOf",
        "snapshot-id",
        "as-of-timestamp",
        "branch",
        "tag",
        "start-snapshot-id",
    ],
)
def test_reader_snapshot_options_on_a_rest_table_are_never_dropped(stub_uri: str, key: str) -> None:
    # SC-13: `spark.read.option(..).table(name)` dropped the option and read the current snapshot.
    # `t` has no snapshot, so `versionAsOf` and `branch` name one that is not there; Iceberg's other version
    # options are refused with the same class from the Spark 4.1 profile on.
    s = _declared(stub_uri).create()
    try:
        assert s.table("lake.rc.t").columns == ["x"]
        with pytest.raises(PySparkException) as e:
            s.read.option(key, "1").table("lake.rc.t").collect()
        if key == "timestampAsOf":
            assert type(e.value) is AnalysisException
            assert e.value.getCondition() == "INVALID_TIME_TRAVEL_TIMESTAMP_EXPR.OPTION", e.value
        elif key == "start-snapshot-id":
            assert e.value.getCondition() == "KRISHIV_UNSUPPORTED_FEATURE", e.value
            assert key in str(e.value), e.value
        else:
            assert e.value.getCondition() == "KRISHIV_TIME_TRAVEL_NOT_FOUND", e.value
    finally:
        s.stop()


def test_the_wheel_builds_declared_unity_catalogs() -> None:
    # SMOKE-unity: a build without the `catalog-unity` feature refuses the declaration at startup naming the type
    # (KRISHIV_UNSUPPORTED_FEATURE). Nothing is contacted: a catalog is built on its first use.
    b = SparkSession.builder
    for k, v in {
        "type": "unity",
        "uri": "http://127.0.0.1:9/api/2.1/unity-catalog",
        "storage": "allowed-prefixes",
    }.items():
        b = b.config(f"krishiv.catalog.uc.{k}", v)
    s = b.create()
    try:
        assert sorted(c.name for c in s.catalog.listCatalogs()) == ["spark_catalog", "uc"]
    finally:
        s.stop()


def test_the_wheel_builds_declared_hive_catalogs() -> None:
    # A build without the `catalog-hive` feature refuses the declaration at startup
    # (KRISHIV_UNSUPPORTED_FEATURE). Nothing is contacted.
    b = SparkSession.builder
    for k, v in {"type": "hive", "uri": "thrift://127.0.0.1:9", "storage": "allowed-prefixes"}.items():
        b = b.config(f"krishiv.catalog.hms.{k}", v)
    s = b.create()
    try:
        assert sorted(c.name for c in s.catalog.listCatalogs()) == ["hms", "spark_catalog"]
    finally:
        s.stop()


@pytest.mark.parametrize(
    "keys",
    [
        {"option.accessKeyId": "AKIDEXAMPLE", "option.secretAccessKey": "env:KRISHIV_TEST_GLUE_KEY"},
        {},
    ],
    ids=["declared-keys", "process-credentials"],
)
def test_the_wheel_builds_declared_glue_catalogs(monkeypatch: pytest.MonkeyPatch, keys: dict[str, str]) -> None:
    # As above for `catalog-glue`. Without declared keys the process's AWS credentials are used, and none are
    # looked for before the first request, which this test never makes.
    monkeypatch.setenv("KRISHIV_TEST_GLUE_KEY", "not-a-real-key")
    b = SparkSession.builder
    options = {"type": "glue", "storage": "allowed-prefixes", "option.region": "eu-west-1", **keys}
    for k, v in options.items():
        b = b.config(f"krishiv.catalog.lake.{k}", v)
    s = b.create()
    try:
        assert sorted(c.name for c in s.catalog.listCatalogs()) == ["lake", "spark_catalog"]
    finally:
        s.stop()
