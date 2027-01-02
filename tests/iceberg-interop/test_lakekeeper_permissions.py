# SPDX-License-Identifier: Apache-2.0
"""A user without rights in the catalog reads nothing through `krishiv server`.

Lakekeeper with OpenFGA decides who may use a table, Keycloak signs the users in, MinIO holds the files. Krishiv
declares the catalog with `auth = delegated`, `delegation = forward` and `storage = vended`. `peter` may read the schema
`tpch`; `anna` has a schema of her own and no right on `tpch`. Both hold Krishiv's `admin` role, so the catalog alone
stands between anna and the rows. The checks go through Spark Connect with the stock `pyspark-client`, and one through
Flight SQL with the ADBC driver.

Environment:
  KRISHIV_SERVER_BIN   a `krishiv` built with `cloud,iceberg,connect,flight-sql,catalog-iceberg-rest`; the module skips
                       without it
  KEYCLOAK_IMAGE, OPENFGA_IMAGE   (default: pinned by digest below); the other images are test_lakekeeper.py's
"""

from __future__ import annotations

import base64
import contextlib
import json
import os
import secrets
import socket
import subprocess
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path
from types import SimpleNamespace

import pytest

from test_lakekeeper import KEY, LAKEKEEPER_IMAGE, MINIO_IMAGE, POSTGRES_IMAGE, _docker, _free_port, _published

SERVER = os.environ.get("KRISHIV_SERVER_BIN")
pytestmark = [
    pytest.mark.docker,
    pytest.mark.skipif(not SERVER, reason="KRISHIV_SERVER_BIN names no server binary"),
]

KEYCLOAK_IMAGE = os.environ.get(
    "KEYCLOAK_IMAGE",
    "quay.io/keycloak/keycloak@sha256:9409c59bdfb65dbffa20b11e6f18b8abb9281d480c7ca402f51ed3d5977e6007",  # 26.4
)
OPENFGA_IMAGE = os.environ.get(
    "OPENFGA_IMAGE",
    "openfga/openfga@sha256:4ae8bb77ddc1a064a241f049d724971e7c2075b6792b3c477abf0409d899b61a",  # v1.11.0
)
TABLE = "lake.tpch.nation"
ROWS = [(i, f"row-{i}") for i in (1, 2, 3)]
# Krishiv keeps a `loadTable` answer for 30 s per user; the rest is room for a slow runner.
REVOKED_WITHIN = 45


def _http(method: str, url: str, body=None, *, token: str | None = None, form: bool = False):
    headers = {"Content-Type": "application/x-www-form-urlencoded" if form else "application/json"}
    if token:
        headers["Authorization"] = f"Bearer {token}"
    data = None
    if body is not None:
        data = (urllib.parse.urlencode(body) if form else json.dumps(body)).encode()
    request = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(request, timeout=20) as response:
            text = response.read()
            return json.loads(text) if text else None
    except urllib.error.HTTPError as e:
        raise AssertionError(f"{method} {url}: {e.code} {e.read().decode()[:400]}") from e


def _until(what: str, ready, seconds: int = 120) -> None:
    for _ in range(seconds):
        try:
            ready()
            return
        except (OSError, subprocess.CalledProcessError):
            time.sleep(1)
    pytest.fail(f"{what} did not start")


def _realm(passwords: dict[str, str], admin_secret: str, server_secret: str) -> dict:
    def audience(client: str) -> dict:
        return {
            "name": f"aud-{client}", "protocol": "openid-connect", "protocolMapper": "oidc-audience-mapper",
            "config": {"included.client.audience": client, "access.token.claim": "true"},
        }  # fmt: skip

    groups = {
        "name": "groups", "protocol": "openid-connect", "protocolMapper": "oidc-group-membership-mapper",
        "config": {"claim.name": "groups", "full.path": "false", "access.token.claim": "true"},
    }  # fmt: skip
    return {
        "realm": "krishiv", "enabled": True, "sslRequired": "none", "accessTokenLifespan": 3600,
        "groups": [{"name": "engine-admins"}],
        "clients": [
            {"clientId": "lakekeeper", "standardFlowEnabled": False},
            {"clientId": "krishiv", "secret": server_secret, "standardFlowEnabled": False,
             "attributes": {"standard.token.exchange.enabled": "true"}, "protocolMappers": [audience("lakekeeper")]},
            {"clientId": "app", "publicClient": True, "directAccessGrantsEnabled": True,
             "protocolMappers": [audience("krishiv"), audience("lakekeeper"), groups]},
            # Its tokens are for Krishiv only: the catalog takes them after an exchange and not before.
            {"clientId": "krishiv-only", "publicClient": True, "directAccessGrantsEnabled": True,
             "protocolMappers": [audience("krishiv"), groups]},
            {"clientId": "catalog-admin", "secret": admin_secret, "serviceAccountsEnabled": True,
             "standardFlowEnabled": False, "protocolMappers": [audience("lakekeeper")]},
        ],
        "users": [
            {"username": name, "enabled": True, "email": f"{name}@example.test", "emailVerified": True,
             "firstName": name, "lastName": "Test", "groups": ["engine-admins"],
             "credentials": [{"type": "password", "value": password, "temporary": False}]}
            for name, password in passwords.items()
        ],
    }  # fmt: skip


def _start_lakekeeper(name: str, pg: int, openfga: int, issuer: str) -> str:
    port = _free_port()
    settings = {
        "PG_DATABASE_URL_READ": f"postgresql://postgres:pw@127.0.0.1:{pg}/lk",
        "PG_DATABASE_URL_WRITE": f"postgresql://postgres:pw@127.0.0.1:{pg}/lk",
        "PG_ENCRYPTION_KEY": "krishiv-interop-key-not-secret",
        "LISTEN_PORT": port, "METRICS_PORT": 0, "BASE_URI": f"http://127.0.0.1:{port}",
        "AUTHZ_BACKEND": "openfga", "OPENFGA__ENDPOINT": f"http://127.0.0.1:{openfga}",
        "OPENID_PROVIDER_URI": issuer, "OPENID_AUDIENCE": "lakekeeper",
    }  # fmt: skip
    env = [part for k, v in settings.items() for part in ("-e", f"LAKEKEEPER__{k}={v}")]
    run = ("run", "--network", "host", *env)
    _until("PostgreSQL or OpenFGA", lambda: _docker(*run, "--rm", LAKEKEEPER_IMAGE, "migrate"), 60)
    _docker(*run, "-d", "--name", name, LAKEKEEPER_IMAGE, "serve")
    base = f"http://127.0.0.1:{port}"
    _until("Lakekeeper", lambda: urllib.request.urlopen(f"{base}/health", timeout=2).close())
    return base


def _seed(base: str, minio: str, admin: str, token) -> SimpleNamespace:
    """The warehouse, the users, the tables; anna's own schema; peter's right on `tpch` is the caller's to give."""
    import pyarrow as pa
    from pyiceberg.catalog import load_catalog

    manage = f"{base}/management/v1"
    _http("POST", f"{manage}/bootstrap", {"accept-terms-of-use": True, "is-operator": True}, token=admin)
    warehouse = _http("POST", f"{manage}/warehouse", {
        "warehouse-name": "kwh",
        "storage-profile": {
            "type": "s3", "bucket": "warehouse", "region": "us-east-1", "endpoint": minio, "path-style-access": True,
            "flavor": "s3-compat", "key-prefix": "kwh", "sts-enabled": True, "remote-signing-enabled": False,
            "sts-role-arn": "arn:aws:iam::000000000000:role/krishiv-interop",
        },
        "storage-credential": {"type": "s3", "credential-type": "access-key",
                               "aws-access-key-id": KEY, "aws-secret-access-key": KEY},
    }, token=admin)  # fmt: skip
    users = {}
    for name in ("peter", "anna"):
        claims = token(name).split(".")[1]
        users[name] = "oidc~" + json.loads(base64.urlsafe_b64decode(claims + "=="))["sub"]
        _http("POST", f"{manage}/user", {"id": users[name], "name": name, "user-type": "human"}, token=admin)
    catalog = load_catalog(
        "admin", uri=f"{base}/catalog", warehouse="kwh", token=admin,
        **{"header.X-Iceberg-Access-Delegation": "vended-credentials", "s3.endpoint": minio},
    )  # fmt: skip
    schema = pa.schema([("id", pa.int64()), ("name", pa.string())])
    rows = pa.table({"id": [r[0] for r in ROWS], "name": [r[1] for r in ROWS]}, schema=schema)
    for table in ("tpch.nation", "tpch.region", "private.salaries", "annas.own"):
        catalog.create_namespace_if_not_exists(table.split(".")[0])
        catalog.create_table(table, schema).append(rows)
    listing = _http(
        "GET",
        f"{base}/catalog/v1/{warehouse.get('warehouse-id') or warehouse['id']}/namespaces?returnUuids=true",
        token=admin,
    )
    ids = dict(zip((n[0] for n in listing["namespaces"]), listing["namespace-uuids"], strict=True))

    def rights(change: str, user: str, schema_name: str, *kinds: str) -> None:
        """`change` is `writes` (give) or `deletes` (take away)."""
        _http("POST", f"{manage}/permissions/namespace/{ids[schema_name]}/assignments",
              {change: [{"type": k, "user": users[user]} for k in kinds]}, token=admin)  # fmt: skip

    return SimpleNamespace(catalog=catalog, rights=rights)


@pytest.fixture(scope="module")
def stack(tmp_path_factory: pytest.TempPathFactory):
    """The containers and one `krishiv server`; `connect(user)` and `flight(user)` open a session of their own."""
    from pyarrow import fs

    tag = f"krishiv-lk-interop-perm-{os.getpid()}"
    names = {part: f"{tag}-{part}" for part in ("kc", "fga", "pg", "minio", "srv")}
    passwords = {user: secrets.token_hex(8) for user in ("peter", "anna")}
    admin_secret, server_secret = secrets.token_hex(16), secrets.token_hex(16)
    work = tmp_path_factory.mktemp("permissions")
    server = None
    sessions = []
    try:
        realm = work / "realm"
        realm.mkdir()
        (realm / "krishiv.json").write_text(json.dumps(_realm(passwords, admin_secret, server_secret)))
        for path in (work, realm):
            path.chmod(0o755)  # Keycloak runs as its own user
        kc_port = _free_port()
        keycloak = f"http://127.0.0.1:{kc_port}"
        _docker("run", "-d", "--name", names["kc"], "-p", f"127.0.0.1:{kc_port}:8080", "-e", f"KC_HOSTNAME={keycloak}",
                "-v", f"{realm}:/opt/keycloak/data/import:ro", KEYCLOAK_IMAGE,
                "start-dev", "--import-realm")  # fmt: skip
        _docker("run", "-d", "--name", names["fga"], "-p", "127.0.0.1::8081", OPENFGA_IMAGE, "run")
        _docker("run", "-d", "--name", names["pg"], "-p", "127.0.0.1::5432", "-e", "POSTGRES_PASSWORD=pw",
                "-e", "POSTGRES_DB=lk", POSTGRES_IMAGE)  # fmt: skip
        _docker("run", "-d", "--name", names["minio"], "-p", "127.0.0.1::9000", "-e", f"MINIO_ROOT_USER={KEY}",
                "-e", f"MINIO_ROOT_PASSWORD={KEY}", MINIO_IMAGE, "server", "/data")  # fmt: skip
        minio = f"127.0.0.1:{_published(names['minio'], 9000)}"
        bucket = fs.S3FileSystem(
            access_key=KEY, secret_key=KEY, endpoint_override=minio, scheme="http", allow_bucket_creation=True
        )
        _until("MinIO", lambda: bucket.create_dir("warehouse"), 60)
        issuer = f"{keycloak}/realms/krishiv"
        _until("Keycloak", lambda: urllib.request.urlopen(issuer, timeout=2).close(), 240)

        def grant(client: str, **form: str) -> str:
            url = f"{issuer}/protocol/openid-connect/token"
            return _http("POST", url, {"client_id": client, **form}, form=True)["access_token"]

        def token(user: str, client: str = "app") -> str:
            return grant(client, grant_type="password", username=user, password=passwords[user])

        base = _start_lakekeeper(names["srv"], _published(names["pg"], 5432), _published(names["fga"], 8081), issuer)
        admin = grant("catalog-admin", grant_type="client_credentials", client_secret=admin_secret)
        seeded = _seed(base, f"http://{minio}", admin, token)
        seeded.rights("writes", "peter", "tpch", "select")
        seeded.rights("writes", "anna", "annas", "select", "create", "modify")

        conf = {
            "krishiv.auth.oidc.issuer": issuer,
            "krishiv.auth.oidc.audience": "krishiv",
            "krishiv.auth.oidc.allowInsecureIssuer": "true",
            "krishiv.auth.oidc.roles.admin": "engine-admins",
            "fs.s3a.endpoint": f"http://{minio}",
            "fs.s3a.path.style.access": "true",
            "fs.s3a.region": "us-east-1",
            "krishiv.catalog.lake.type": "iceberg-rest",
            "krishiv.catalog.lake.uri": f"{base}/catalog",
            "krishiv.catalog.lake.warehouse": "kwh",
            "krishiv.catalog.lake.allowInsecure": "true",
            "krishiv.catalog.lake.storage": "vended",
            "krishiv.catalog.lake.option.write": "true",
            "krishiv.catalog.lake.auth": "delegated",
            "krishiv.catalog.lake.delegation": "forward",
            "krishiv.catalog.lake.audience": "lakekeeper",
        }
        # The same warehouse, asked with a token that Krishiv gets from Keycloak in exchange for the user's.
        conf |= {k.replace(".lake.", ".exchanged."): v for k, v in conf.items() if ".lake." in k} | {
            "krishiv.catalog.exchanged.delegation": "exchange",
            "krishiv.catalog.exchanged.actorToken": "none",
            "krishiv.catalog.exchanged.tokenEndpoint": f"{issuer}/protocol/openid-connect/token",
            "krishiv.catalog.exchanged.clientId": "krishiv",
            "krishiv.catalog.exchanged.clientSecret": "env:KRISHIV_TEST_CLIENT_SECRET",
        }
        port = _free_port()
        log = work / "server.log"
        command = [str(Path(str(SERVER)).resolve()), "server", "--port", str(_free_port()), "--connect-port", str(port)]
        with log.open("wb") as out:
            server = subprocess.Popen(
                [*command, *(part for k, v in conf.items() for part in ("--conf", f"{k}={v}"))],
                cwd=work, env={**os.environ, "KRISHIV_TEST_CLIENT_SECRET": server_secret},
                stdout=out, stderr=subprocess.STDOUT,
            )  # fmt: skip

        def listening() -> None:
            if server.poll() is not None:
                pytest.fail(f"krishiv server stopped: {log.read_text()[-2000:]}")
            socket.create_connection(("127.0.0.1", port), timeout=2).close()

        _until("krishiv server", listening, 60)

        def connect(user: str, client: str = "app"):
            from pyspark.sql.connect.session import SparkSession

            session = SparkSession.builder.remote(
                f"sc://127.0.0.1:{port}/;authorization=Bearer%20{token(user, client)}"
            ).create()
            sessions.append(session)
            return session

        def flight(user: str):
            import adbc_driver_flightsql.dbapi as adbc

            header = {"adbc.flight.sql.rpc.call_header.authorization": f"Bearer {token(user)}"}
            return adbc.connect(f"grpc://127.0.0.1:{port}", db_kwargs=header, autocommit=True)

        table = seeded.catalog.load_table("tpch.nation")
        yield SimpleNamespace(
            connect=connect,
            flight=flight,
            rights=seeded.rights,
            catalog=seeded.catalog,
            data_file=next(iter(table.scan().plan_files())).file.file_path,
            metadata_file=table.metadata_location,
        )
    finally:
        # Before the server goes: an open client session keeps retrying and holds the process at exit.
        for session in sessions:
            with contextlib.suppress(Exception):
                session.stop()
        if server is not None:
            server.terminate()
            try:
                server.wait(timeout=20)
            except subprocess.TimeoutExpired:
                server.kill()
        if not os.environ.get("KRISHIV_INTEROP_KEEP"):
            for name in names.values():
                subprocess.run(["docker", "rm", "-f", "-v", name], check=False, capture_output=True)


@pytest.fixture(scope="module")
def peter(stack):
    return stack.connect("peter")


@pytest.fixture(scope="module")
def anna(stack):
    return stack.connect("anna")


def _rows(session, query: str) -> list[tuple]:
    return sorted(tuple(r) for r in session.sql(query).collect())


def _versions(stack) -> list[str]:
    """The current metadata file of peter's table and of anna's own: every commit moves it."""
    return [stack.catalog.load_table(t).metadata_location for t in ("tpch.nation", "annas.own")]


def _refusal(run) -> str:
    """The message of the error `run` ends with; rows instead of an error fail the test."""
    from pyspark.errors import PySparkException

    with pytest.raises(PySparkException) as caught:
        run()
    text = str(caught.value)
    assert not any(name in text for _, name in ROWS), "the refusal quotes a row of the table"
    return text


def test_only_the_user_with_the_right_reads_the_table(stack, peter, anna):
    """anna asks before peter, after him in the same server, and in a new session: his metadata, credentials and
    plans never answer her."""
    query = f"SELECT * FROM {TABLE}"
    for session in (anna, None, anna, stack.connect("anna")):
        if session is None:
            assert _rows(peter, query) == ROWS
        else:
            assert "[TABLE_OR_VIEW_NOT_FOUND]" in _refusal(lambda s=session: s.sql(query).collect())
    assert "[TABLE_OR_VIEW_NOT_FOUND]" in _refusal(lambda: anna.sql(f"SELECT count(*) FROM {TABLE}").collect())
    # Rights are per schema, and the refusals above are not a broken session.
    assert "[TABLE_OR_VIEW_NOT_FOUND]" in _refusal(lambda: peter.sql("SELECT * FROM lake.private.salaries").collect())
    assert _rows(anna, "SELECT * FROM lake.annas.own") == ROWS


def test_the_refusal_does_not_say_whether_the_table_exists(anna):
    refused = _refusal(lambda: anna.sql(f"SELECT * FROM {TABLE}").collect())
    missing = _refusal(lambda: anna.sql("SELECT * FROM lake.tpch.absent").collect())
    assert refused.replace("nation", "absent").splitlines()[0] == missing.splitlines()[0]


def test_flight_sql_answers_no_other_user(stack, peter):
    """Flight SQL shares the server's caches with Spark Connect: peter's cached answer serves him there and never anna.
    This is about the cache only. That the catalog decides over Flight SQL is the next test."""
    query = f"SELECT * FROM {TABLE} ORDER BY id"
    with stack.flight("peter") as his, stack.flight("anna") as hers, his.cursor() as reads, hers.cursor() as asks:
        assert _rows(peter, query) == ROWS
        refused = "TABLE_OR_VIEW_NOT_FOUND"
        with pytest.raises(hers.Error, match=refused) as caught:
            asks.execute(query)
        assert "row-" not in str(caught.value)
        reads.execute(query)
        assert [tuple(r) for r in reads.fetchall()] == ROWS
        with pytest.raises(hers.Error, match=refused):
            asks.execute(query)
        with pytest.raises(hers.Error, match="KRISHIV_INSUFFICIENT_PERMISSIONS"):
            asks.execute(f"SELECT * FROM parquet.`{stack.data_file}`")


def test_the_catalog_decides_over_flight_sql(stack):
    """Flight SQL hands each user's token to the catalog: peter gets the rows, anna is refused before and after him.
    No other test reads `tpch.region`, so the catalog answers here and not a table cached for Spark Connect."""
    query = "SELECT * FROM lake.tpch.region ORDER BY id"
    for user in ("anna", "peter", "anna"):
        with stack.flight(user) as connection, connection.cursor() as cursor:
            if user == "peter":
                cursor.execute(query)
                assert [tuple(r) for r in cursor.fetchall()] == ROWS
            else:
                with pytest.raises(connection.Error, match="TABLE_OR_VIEW_NOT_FOUND") as caught:
                    cursor.execute(query)
                assert "row-" not in str(caught.value)


@pytest.mark.parametrize(
    "statement",
    [
        f"INSERT INTO {TABLE} VALUES (99L, 'anna')",
        f"INSERT OVERWRITE {TABLE} VALUES (99L, 'anna')",
        f"DELETE FROM {TABLE}",
        f"TRUNCATE TABLE {TABLE}",
        f"DROP TABLE {TABLE}",
        "CREATE TABLE lake.tpch.annas_table (id BIGINT)",
        "DROP SCHEMA lake.tpch",
        f"INSERT INTO lake.annas.own SELECT * FROM {TABLE}",
    ],
)
def test_a_write_without_the_right_is_refused(stack, anna, statement):
    """Neither the table nor anna's own one changes: an error after a commit would be a leak too."""
    before = _versions(stack)
    assert "NOT_FOUND]" in _refusal(lambda: anna.sql(statement).collect())
    assert _versions(stack) == before
    assert not stack.catalog.table_exists("tpch.annas_table")


def test_the_right_to_read_is_no_right_to_write(stack, peter):
    before = stack.catalog.load_table("tpch.nation").metadata_location
    _refusal(lambda: peter.sql(f"INSERT INTO {TABLE} VALUES (98L, 'peter')").collect())
    assert stack.catalog.load_table("tpch.nation").metadata_location == before


def test_the_files_are_not_readable_by_path(stack, peter, anna):
    """Also right after peter's read, whose vended credentials open these very files."""
    assert _rows(peter, f"SELECT * FROM {TABLE}") == ROWS
    before = _versions(stack)
    data, metadata = stack.data_file, stack.metadata_file
    s3a = data.replace("s3://", "s3a://", 1)
    attempts = [
        lambda: anna.sql(f"SELECT * FROM parquet.`{data}`").collect(),
        lambda: anna.sql(f"SELECT * FROM parquet.`{s3a}`").collect(),
        lambda: anna.read.parquet(data).collect(),
        lambda: anna.sql(f"SELECT * FROM text.`{metadata}`").collect(),
        lambda: anna.sql(f"CREATE TEMPORARY VIEW by_path USING parquet OPTIONS (path '{data}')").collect(),
        lambda: anna.sql(f"INSERT INTO lake.annas.own SELECT * FROM parquet.`{data}`").collect(),
    ]
    for attempt in attempts:
        assert "[KRISHIV_INSUFFICIENT_PERMISSIONS]" in _refusal(attempt)
    assert _versions(stack) == before, "a refused statement committed rows"


def test_listings_and_plans_give_no_names_away(peter, anna):
    assert ("tpch",) in _rows(peter, "SHOW SCHEMAS IN lake")
    shown = _rows(anna, "SHOW SCHEMAS IN lake")
    assert ("annas",) in shown
    assert not {("tpch",), ("private",)} & set(shown)
    assert "[SCHEMA_NOT_FOUND]" in _refusal(lambda: anna.sql("SHOW TABLES IN lake.tpch").collect())
    # EXPLAIN may answer with the error as its text.
    try:
        plan = str(anna.sql(f"EXPLAIN EXTENDED SELECT * FROM {TABLE}").collect())
    except Exception as e:
        plan = str(e)
    assert "TABLE_OR_VIEW_NOT_FOUND" in plan
    assert "s3://" not in plan


def test_a_view_does_not_lend_its_owners_right(peter, anna):
    peter.sql(f"CREATE OR REPLACE VIEW peters_view AS SELECT * FROM {TABLE}").collect()
    assert _rows(peter, "SELECT * FROM peters_view") == ROWS
    assert "[TABLE_OR_VIEW_NOT_FOUND]" in _refusal(lambda: anna.sql("SELECT * FROM peters_view").collect())


def test_the_catalog_decides_after_a_token_exchange(stack, peter):
    """These users' tokens are not for the catalog, so only the exchange with Keycloak gets peter his rows."""
    anna, limited = (stack.connect(user, "krishiv-only") for user in ("anna", "peter"))
    query = "SELECT * FROM exchanged.tpch.nation"
    assert "[TABLE_OR_VIEW_NOT_FOUND]" in _refusal(lambda: anna.sql(query).collect())
    assert _rows(limited, query) == ROWS
    assert "[TABLE_OR_VIEW_NOT_FOUND]" in _refusal(lambda: anna.sql(query).collect())
    assert _rows(anna, "SELECT * FROM exchanged.annas.own") == ROWS
    # Without the exchange they get nothing, also right after a read with a token that is for the catalog.
    assert _rows(peter, f"SELECT * FROM {TABLE}") == ROWS
    for statement in (f"SELECT * FROM {TABLE}", f"REFRESH TABLE {TABLE}"):
        refusal = _refusal(lambda q=statement: limited.sql(q).collect())
        assert "[KRISHIV_CATALOG_DELEGATION_UNAVAILABLE]" in refusal, statement


def test_a_right_taken_away_ends_within_a_minute(stack, peter):
    """The table's cached metadata answers for at most 30 s after the catalog changed its mind."""
    from pyspark.errors import PySparkException

    query = f"SELECT * FROM {TABLE}"
    assert _rows(peter, query) == ROWS
    stack.rights("deletes", "peter", "tpch", "select")
    try:
        end = time.monotonic() + REVOKED_WITHIN
        refusal = None
        while refusal is None and time.monotonic() < end:
            try:
                peter.sql(query).collect()
                time.sleep(1)
            except PySparkException as e:
                refusal = str(e)
        assert refusal is not None, f"peter still reads the table after {REVOKED_WITHIN} s"
        assert "[TABLE_OR_VIEW_NOT_FOUND]" in refusal
    finally:
        stack.rights("writes", "peter", "tpch", "select")
