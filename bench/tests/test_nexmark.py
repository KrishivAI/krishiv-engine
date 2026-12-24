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


def test_generate_never_regenerates_in_place(tmp_path):
    out = nexmark_data.generate(tmp_path, 100)
    (out / "events.jsonl").write_text("kept")
    assert nexmark_data.generate(tmp_path, 100) == out
    assert (out / "events.jsonl").read_text() == "kept"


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
    assert nexmark.read_progress(report)[1] == 10


def test_the_mean_covers_only_queries_measured_on_both_sides():
    assert nexmark.geomean_ratio({0: 2.0, 1: 8.0, 2: 1.0}, {0: 1.0, 1: 2.0}) == (pytest.approx(8**0.5), 2)
    with pytest.raises(ValueError, match="no query"):
        nexmark.geomean_ratio({0: 1.0}, {1: 1.0})
