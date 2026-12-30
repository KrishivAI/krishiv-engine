# SPDX-License-Identifier: Apache-2.0
"""The Nexmark generator, query files and timing arithmetic (no Kafka or Spark)."""

import json
from collections import Counter

import pytest

from krishiv_bench import nexmark, nexmark_data


def test_lines_are_deterministic_and_depend_on_the_seed():
    first = list(nexmark_data.lines(200, seed=1))
    assert first == list(nexmark_data.lines(200, seed=1))
    assert first != list(nexmark_data.lines(200, seed=2))


def test_events_come_in_the_upstream_proportion_with_one_object_each():
    events = [json.loads(line) for line in nexmark_data.lines(5_000)]
    assert Counter(e["event_type"] for e in events) == {0: 100, 1: 300, 2: 4600}
    for e in events:
        assert set(e) == {"event_type", ("person", "auction", "bid")[e["event_type"]]}


def test_bids_and_auctions_refer_to_entities_already_sent():
    persons, auctions = set(), set()
    for line in nexmark_data.lines(5_000):
        e = json.loads(line)
        if e["event_type"] == 0:
            persons.add(e["person"]["id"])
        elif e["event_type"] == 1:
            auctions.add(e["auction"]["id"])
            assert e["auction"]["seller"] in persons
        else:
            assert e["bid"]["auction"] in auctions
            assert e["bid"]["bidder"] in persons


def test_generate_never_regenerates_in_place(tmp_path, monkeypatch):
    monkeypatch.setenv("KRISHIV_DATA", str(tmp_path))
    out = nexmark_data.generate(tmp_path, 100)
    (out / "events.jsonl").write_text("kept")
    assert nexmark_data.generate(tmp_path, 100) == out
    assert (out / "events.jsonl").read_text() == "kept"
    checksums = (tmp_path / "manifests" / f"nexmark-v{nexmark_data.VERSION}-{out.name}.sha256").read_text()
    assert [line.split()[1] for line in checksums.splitlines()] == ["events.jsonl", "manifest.json", "side_input.csv"]


def test_a_kept_backlog_without_checksums_gets_them(tmp_path, monkeypatch):
    monkeypatch.setenv("KRISHIV_DATA", str(tmp_path))
    out = nexmark_data.generate(tmp_path, 100)
    checksums = tmp_path / "manifests" / f"nexmark-v{nexmark_data.VERSION}-{out.name}.sha256"
    expected = checksums.read_text()
    checksums.unlink()
    nexmark_data.generate(tmp_path, 100)
    assert checksums.read_text() == expected

    checksums.unlink()
    (out / "events.jsonl").write_text("changed")
    with pytest.raises(RuntimeError, match="not the generated file"):
        nexmark_data.generate(tmp_path, 100)
    assert not checksums.exists()


def test_each_backlog_has_an_input_topic_of_its_own(tmp_path, monkeypatch):
    monkeypatch.setenv("KRISHIV_DATA", str(tmp_path))
    data = [nexmark_data.generate(tmp_path, 100, seed) for seed in (0, 1)]
    topics = [nexmark.input_topic(d) for d in data]
    assert topics[0] != topics[1]
    assert topics[0] == nexmark.input_topic(data[0])
    # Digests that differ only at the end still give two topics.
    for directory, last in zip(data, "ab", strict=True):
        (directory / "manifest.json").write_text(json.dumps({"events_sha256": "0" * 63 + last}))
    assert nexmark.input_topic(data[0]) != nexmark.input_topic(data[1])


def _fake_offsets(monkeypatch, earliest, latest):
    monkeypatch.setattr(nexmark, "_docker", lambda *args: latest if args[-1] == "latest" else earliest)


def test_topic_rows_leaves_out_deleted_records(monkeypatch):
    _fake_offsets(monkeypatch, "t:0:10\nt:1:0\n", "t:0:50\nt:1:60\n")
    assert nexmark.topic_rows("t") == 100


def test_topic_rows_needs_an_offset_for_every_partition(monkeypatch):
    for latest in ("t:0:50\n", "t:0:50\nt:1:\n", "t:0:50\nt:0:\nt:1:50\n", ""):
        _fake_offsets(monkeypatch, "t:0:0\nt:1:0\n", latest)
        with pytest.raises(RuntimeError, match="latest offsets"):
            nexmark.topic_rows("t")


def test_topic_rows_refuses_a_partition_listed_twice(monkeypatch):
    _fake_offsets(monkeypatch, "t:0:0\nt:1:0\n", "t:0:50\nt:0:60\nt:1:50\n")
    with pytest.raises(RuntimeError, match="two latest offsets for partition 0"):
        nexmark.topic_rows("t")


@pytest.mark.parametrize("latest", [50, 80])
def test_a_backlog_that_lost_records_is_not_reused(tmp_path, monkeypatch, latest):
    """All records gone (50 to 50) or some of them (50 to 80): the offsets no longer count records."""
    monkeypatch.setenv("KRISHIV_DATA", str(tmp_path))
    data = nexmark_data.generate(tmp_path, 100)
    topic = nexmark.input_topic(data)
    monkeypatch.setattr(nexmark, "_topics", lambda *args: topic)
    _fake_offsets(monkeypatch, f"{topic}:0:50\n{topic}:1:50\n", f"{topic}:0:{latest}\n{topic}:1:{latest}\n")
    with pytest.raises(SystemExit, match="lost records"):
        nexmark.load_backlog(data, 100)


def test_every_nexmark_query_has_a_file_or_a_reason():
    have = set(nexmark.supported())
    assert have.isdisjoint(nexmark.UNSUPPORTED)
    assert have | set(nexmark.UNSUPPORTED) == set(range(24))
    for number in have:
        query = nexmark.load_query(number)
        assert query.mode in ("append", "update")
        assert query.sql.lstrip().startswith(("SELECT", "WITH"))


def test_throughput_is_taken_between_the_40_and_80_percent_reports():
    progress = [(1.0, 100), (2.0, 400), (4.0, 600), (6.0, 800), (7.0, 1000)]
    assert nexmark.throughput(progress, 1000) == pytest.approx(100.0)
    assert nexmark.throughput(progress[:3], 1000) is None


def test_a_self_join_counts_the_slower_source():
    report = {
        "timestamp": "2026-01-01T00:00:00.000Z",
        "durationMs": {"triggerExecution": 500},
        "sources": [{"endOffset": {"nexmark": {"0": 10, "1": 20}}}, {"endOffset": '{"nexmark":{"0":5,"1":5}}'}],
    }
    assert nexmark.read_progress(report, "nexmark")[1] == 10
    assert nexmark.read_progress(report, "another")[1] == 0


def test_the_mean_covers_only_queries_measured_on_both_sides():
    assert nexmark.geomean_ratio({0: 2.0, 1: 8.0, 2: 1.0}, {0: 1.0, 1: 2.0}) == (pytest.approx(8**0.5), 2)
    with pytest.raises(ValueError, match="no query"):
        nexmark.geomean_ratio({0: 1.0}, {1: 1.0})
