"""gharchive suite: synthetic generator determinism and shape, the sha pin, digests, query loading, DuckDB sanity."""

from __future__ import annotations

import contextlib
import gzip
import io
import json
import re
from pathlib import Path

import duckdb
import pyarrow.parquet as pq
import pytest

from krishiv_bench import datasets as ds
from krishiv_bench import gharchive_data as g
from krishiv_bench.runner import load_queries

ROWS = 2_500


@pytest.fixture(scope="module")
def tiny(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return g.generate_synthetic(ROWS, tmp_path_factory.mktemp("gha") / "tiny")


def test_generator_is_deterministic(tiny, tmp_path):
    again = g.generate_synthetic(ROWS, tmp_path / "again")
    a = json.loads((tiny / g.MANIFEST).read_text())["tables"]
    b = json.loads((again / g.MANIFEST).read_text())["tables"]
    assert a == b
    assert a["events"]["rows"] == ROWS
    assert g.verify(tiny) == []


def test_events_have_the_feed_shape(tiny):
    t = pq.read_table(tiny / "events.parquet").to_pylist()
    assert len({r["id"] for r in t}) == ROWS
    for r in t[:200]:
        ev = json.loads(r["raw"])
        assert ev["type"] == r["type"]
        assert ev["created_at"] == r["created_at"]
        assert {"actor", "repo", "payload"} <= ev.keys()
    types = {r["type"] for r in t}
    assert {"PushEvent", "WatchEvent", "PullRequestEvent"} <= types
    # payloads differ by type: only pushes carry commits
    assert all(("commits" in json.loads(r["raw"])["payload"]) == (r["type"] == "PushEvent") for r in t)


def test_existing_dataset_is_never_overwritten(tiny):
    with pytest.raises(FileExistsError):
        g.generate_synthetic(ROWS, tiny)


def test_verify_catches_a_changed_row(tiny, tmp_path):
    rows = pq.read_table(tiny / "events.parquet").to_pylist()
    rows[0]["raw"] += " "
    bad = tmp_path / "bad"
    bad.mkdir()
    (bad / g.MANIFEST).write_text((tiny / g.MANIFEST).read_text())
    import pyarrow as pa

    pq.write_table(pa.Table.from_pylist(rows, schema=g.SCHEMA), bad / "events.parquet")
    assert g.verify(bad) == ["events: content digest differs from the manifest"]


def test_pin_refuses_an_unrecorded_or_different_file(tmp_path):
    f = tmp_path / "h.json.gz"
    f.write_bytes(gzip.compress(b'{"id":"1","type":"WatchEvent","created_at":"2024-01-15T12:00:00Z"}\n'))
    pin = {"hour": "h", "url": "u", "sha256": None}
    with pytest.raises(ValueError, match="no sha256"):
        g.check_pin(f, pin)
    with pytest.raises(ValueError, match="differs from the pinned"):
        g.check_pin(f, {**pin, "sha256": "0" * 64})
    g.check_pin(f, {**pin, "sha256": g.sha256_path(f)})


def test_real_path_reads_the_pinned_file(tmp_path):
    f = tmp_path / "h.json.gz"
    lines = [json.dumps({"id": str(i), "type": "WatchEvent", "created_at": "2024-01-15T12:00:00Z"}) for i in range(5)]
    f.write_bytes(gzip.compress(("\n".join(lines) + "\n").encode()))
    pin = {"hour": "h", "url": "u", "sha256": g.sha256_path(f)}
    d = g.generate_real(f, pin, tmp_path / "out")
    assert g.verify(d) == []
    man = json.loads((d / g.MANIFEST).read_text())
    assert man["origin"]["kind"] == "gharchive"
    assert man["tables"]["events"]["rows"] == 5


def test_committed_pin_names_an_hour_file():
    pin = g.read_pin()
    assert pin["url"].startswith("https://data.gharchive.org/")
    assert pin["url"].endswith(".json.gz")
    assert pin["sha256"] is None or len(pin["sha256"]) == 64


def test_queries_load():
    qs = {q.id: q.sql for q in load_queries("gharchive", "krishiv")}
    assert sorted(qs) == [f"q0{i}" for i in range(1, 7)]
    assert all("variant_get" in s or "CAST(v AS STRING)" in s for s in qs.values())


def test_queries_run_on_json_in_duckdb(tiny):
    """q01's grouping asked of the raw JSON in DuckDB gives the per-type counts of the Parquet `type` column."""
    con = duckdb.connect()
    con.execute(f"CREATE VIEW ev AS SELECT raw::JSON AS v FROM read_parquet('{tiny}/events.parquet')")
    got = dict(con.execute("SELECT v->>'$.type', count(*) FROM ev GROUP BY 1").fetchall())
    want = dict(con.execute(f"SELECT type, count(*) FROM read_parquet('{tiny}/events.parquet') GROUP BY 1").fetchall())
    assert got == want
    assert sum(got.values()) == ROWS


def test_source_has_enough_row_groups_for_k2(tmp_path, monkeypatch):
    """K2 needs row groups to skip: at the documented row count the source has at least ten of them."""
    monkeypatch.setattr(g, "ROW_GROUP_ROWS", 250)
    d = g.generate_synthetic(2500, tmp_path / "rg")
    assert pq.ParquetFile(d / "events.parquet").metadata.num_row_groups == 10


def test_q04_bounds_name_pushes_of_the_data(tiny):
    """q04's push_id range starts at or before the data's first push, so it selects rows rather than nothing."""
    sql = next(q.sql for q in load_queries("gharchive", "krishiv") if q.id == "q04")
    m = re.search(r"BETWEEN (\d+) AND (\d+)", sql)
    assert m is not None, "q04 has no push_id range"
    lo, hi = (int(x) for x in m.groups())
    pushes = [
        json.loads(r["raw"])["payload"]["push_id"]
        for r in pq.read_table(tiny / "events.parquet").to_pylist()
        if r["type"] == "PushEvent"
    ]
    assert lo <= min(pushes)
    assert any(lo <= p <= hi for p in pushes)


# ---------------------------------------------------------------- edges of the generator and the fetch
def _real_hour(tmp_path: Path, n: int = 5) -> Path:
    """A small .json.gz that stands in for the pinned hour."""
    f = tmp_path / "hour.json.gz"
    lines = [json.dumps({"id": str(i), "type": "WatchEvent", "created_at": "2024-01-15T12:00:00Z"}) for i in range(n)]
    f.write_bytes(gzip.compress(("\n".join(lines) + "\n").encode()))
    return f


def test_dataset_dir_is_versioned(tmp_path, monkeypatch):
    monkeypatch.setenv("KRISHIV_DATA", str(tmp_path))
    assert g.dataset_dir("x") == tmp_path / "gharchive" / f"x-{g.GENERATOR_VERSION}"


def test_batches_flush_at_each_chunk(tmp_path, monkeypatch):
    monkeypatch.setattr(g, "CHUNK", 1000)
    d = g.generate_synthetic(2500, tmp_path / "chunked")
    assert pq.ParquetFile(d / "events.parquet").metadata.num_rows == 2500
    assert g.verify(d) == []


def test_fetch_downloads_then_renames(tmp_path, monkeypatch):
    monkeypatch.setattr(g.urllib.request, "urlopen", lambda req, timeout: contextlib.nullcontext(io.BytesIO(b"hello")))
    dest = tmp_path / "sub" / "h.json.gz"
    assert g.fetch(dest, {"url": "https://data.gharchive.org/h.json.gz"}) == dest
    assert dest.read_bytes() == b"hello"
    assert not dest.with_name(dest.name + ".part").exists()


def test_failed_fetch_leaves_no_partial_file(tmp_path, monkeypatch):
    def no_network(req, timeout):
        raise OSError("no network")

    monkeypatch.setattr(g.urllib.request, "urlopen", no_network)
    dest = tmp_path / "h.json.gz"
    with pytest.raises(OSError, match="no network"):
        g.fetch(dest, {"url": "https://data.gharchive.org/h.json.gz"})
    assert not dest.exists()
    assert not dest.with_name(dest.name + ".part").exists()


def test_failed_generate_leaves_no_directory(tmp_path, monkeypatch):
    def disk_full(lines, origin, tmp):
        raise RuntimeError("disk full")

    monkeypatch.setattr(g, "_write", disk_full)
    with pytest.raises(RuntimeError):
        g.generate_synthetic(10, tmp_path / "out")
    assert not (tmp_path / "out").exists()
    assert not list(tmp_path.glob("out.*.tmp"))


def test_generate_refuses_a_directory_created_meanwhile(tmp_path, monkeypatch):
    out = tmp_path / "race"

    def other_generator_wins(lines, origin, tmp):
        out.mkdir()

    monkeypatch.setattr(g, "_write", other_generator_wins)
    with pytest.raises(FileExistsError, match="another generator"):
        g.generate_synthetic(10, out)
    assert out.is_dir()
    assert not list(tmp_path.glob("race.*.tmp"))


def test_synthetic_needs_a_positive_row_count():
    with pytest.raises(ValueError, match="positive"):
        g.generate_synthetic(0)


def test_verify_reports_a_row_count_mismatch(tiny, tmp_path):
    bad = tmp_path / "bad"
    bad.mkdir()
    man = json.loads((tiny / g.MANIFEST).read_text())
    man["tables"]["events"]["rows"] += 1
    (bad / g.MANIFEST).write_text(json.dumps(man))
    (bad / "events.parquet").write_bytes((tiny / "events.parquet").read_bytes())
    assert g.verify(bad) == [f"events: {ROWS} rows, manifest says {ROWS + 1}"]


# ---------------------------------------------------------------- the krishiv-datasets gharchive commands
def test_cli_synthetic_writes_and_verifies(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("KRISHIV_DATA", str(tmp_path))
    ds.main(["gharchive", "--synthetic", "400"])
    d = tmp_path / "gharchive" / f"synthetic-400-{g.GENERATOR_VERSION}"
    assert str(d) in capsys.readouterr().out
    ds.main(["gharchive-verify", str(d)])
    assert "verified" in capsys.readouterr().out


def test_cli_record_pin_needs_fetch(tmp_path):
    with pytest.raises(SystemExit):
        ds.main(["gharchive", "--file", str(tmp_path / "h.json.gz"), "--record-pin"])


def test_cli_fetch_refuses_an_unpinned_hour(tmp_path, monkeypatch):
    pin = tmp_path / "pin.json"
    pin.write_text(json.dumps({"hour": "h-test", "url": "https://data.gharchive.org/h.json.gz", "sha256": None}))
    monkeypatch.setattr(g, "PIN_FILE", pin)
    monkeypatch.setenv("KRISHIV_DATA", str(tmp_path / "data"))
    with pytest.raises(SystemExit):
        ds.main(["gharchive", "--fetch"])


def test_cli_fetch_records_the_pin_and_builds(tmp_path, monkeypatch, capsys):
    gz = _real_hour(tmp_path)
    pin = tmp_path / "pin.json"
    pin.write_text(json.dumps({"hour": "h-test", "url": "https://data.gharchive.org/h.json.gz", "sha256": None}))
    monkeypatch.setattr(g, "PIN_FILE", pin)
    monkeypatch.setattr(g, "fetch", lambda dest, p: gz)
    monkeypatch.setenv("KRISHIV_DATA", str(tmp_path / "data"))
    ds.main(["gharchive", "--fetch", "--record-pin"])
    assert json.loads(pin.read_text())["sha256"] == g.sha256_path(gz)
    out = capsys.readouterr().out
    assert "pinned sha256" in out
    assert (tmp_path / "data" / "gharchive" / f"h-test-{g.GENERATOR_VERSION}" / g.MANIFEST).exists()


def test_cli_record_pin_refuses_a_different_digest(tmp_path, monkeypatch):
    gz = _real_hour(tmp_path)
    pin = tmp_path / "pin.json"
    pin.write_text(json.dumps({"hour": "h-test", "url": "https://data.gharchive.org/h.json.gz", "sha256": "0" * 64}))
    monkeypatch.setattr(g, "PIN_FILE", pin)
    monkeypatch.setattr(g, "fetch", lambda dest, p: gz)
    monkeypatch.setenv("KRISHIV_DATA", str(tmp_path / "data"))
    with pytest.raises(SystemExit):
        ds.main(["gharchive", "--fetch", "--record-pin"])
    assert json.loads(pin.read_text())["sha256"] == "0" * 64


def test_cli_builds_from_a_downloaded_file(tmp_path, monkeypatch, capsys):
    gz = _real_hour(tmp_path)
    pin = tmp_path / "pin.json"
    pin.write_text(
        json.dumps({"hour": "h-test", "url": "https://data.gharchive.org/h.json.gz", "sha256": g.sha256_path(gz)})
    )
    monkeypatch.setattr(g, "PIN_FILE", pin)
    monkeypatch.setenv("KRISHIV_DATA", str(tmp_path / "data"))
    ds.main(["gharchive", "--file", str(gz)])
    assert "h-test" in capsys.readouterr().out
    assert g.verify(tmp_path / "data" / "gharchive" / f"h-test-{g.GENERATOR_VERSION}") == []


def test_cli_verify_exits_on_a_bad_dataset(tiny, tmp_path):
    bad = tmp_path / "bad"
    bad.mkdir()
    man = json.loads((tiny / g.MANIFEST).read_text())
    man["tables"]["events"]["rows"] += 1
    (bad / g.MANIFEST).write_text(json.dumps(man))
    (bad / "events.parquet").write_bytes((tiny / "events.parquet").read_bytes())
    with pytest.raises(SystemExit):
        ds.main(["gharchive-verify", str(bad)])
