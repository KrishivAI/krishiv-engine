// SPDX-License-Identifier: Apache-2.0
//! `failOnDataLoss`: the default stops, `false` goes on, and a gap counts once.

use std::sync::Arc;

use krishiv_common::error::InternalError;
use krishiv_types::stream::{SourceId, SplitId};

use super::*;

fn split(name: &str) -> SourceSplit {
    SourceSplit {
        source: SourceId(3),
        split: SplitId::new(name),
    }
}

fn at(n: u8) -> SourceOffset {
    SourceOffset {
        version: 1,
        bytes: Arc::from([n]),
    }
}

fn gap(name: &str, from: u8, missing: Option<u64>) -> SourceGap {
    SourceGap {
        split: split(name),
        from: at(from),
        missing,
    }
}

#[test]
fn by_default_a_gap_stops_the_query_and_names_what_is_left() {
    let guard = DataLossGuard::new("kinesis", true);
    assert!(!guard.may_lose());
    let e = guard
        .lost(gap("shard-7", 5, Some(9)), "position 5", "the oldest is 14")
        .unwrap_err();
    assert_eq!(e.error_class().name(), "KRISHIV_STREAM_SOURCE_DATA_LOSS");
    let text = e.to_string();
    for part in [
        "kinesis",
        "shard-7",
        "position 5",
        "the oldest is 14",
        FAIL_ON_DATA_LOSS,
    ] {
        assert!(text.contains(part), "{part} is not in {text}");
    }
    assert!(guard.take().is_empty());
}

#[test]
fn a_source_can_stop_with_its_own_error() {
    let own = || -> KrishivError {
        InternalError {
            message: "the source's own".to_owned(),
        }
        .into()
    };
    let guard = DataLossGuard::new("kafka", true);
    let e = guard.lost_or(gap("t-0", 5, None), own).unwrap_err();
    assert!(e.to_string().contains("the source's own"));
    let guard = DataLossGuard::new("kafka", false);
    guard.lost_or(gap("t-0", 5, None), own).unwrap();
    assert_eq!(guard.take(), [gap("t-0", 5, None)]);
}

#[test]
fn an_allowed_gap_is_handed_over_and_a_replay_finds_it_again() {
    let guard = DataLossGuard::new("kinesis", false);
    assert!(guard.may_lose());
    let lose = |g: SourceGap| guard.lost(g, "", "").unwrap();
    lose(gap("a", 5, None));
    lose(gap("b", 5, Some(2)));
    lose(gap("a", 5, Some(4)));
    lose(gap("a", 5, None));
    lose(gap("a", 9, None));
    assert_eq!(
        guard.take(),
        [
            gap("a", 5, Some(4)),
            gap("b", 5, Some(2)),
            gap("a", 9, None)
        ]
    );
    assert!(guard.take().is_empty());
    lose(gap("a", 9, None));
    assert_eq!(guard.take(), [gap("a", 9, None)]);
}

#[test]
fn a_reader_keeps_its_gaps_from_the_source() {
    let source = DataLossGuard::new("kinesis", false);
    let reader = source.for_reader();
    reader.lost(gap("a", 5, None), "", "").unwrap();
    assert!(source.take().is_empty());
    assert_eq!(reader.take(), [gap("a", 5, None)]);
    assert!(!DataLossGuard::new("kinesis", true).for_reader().may_lose());
}

#[test]
fn a_gap_counts_once_whoever_finds_it() {
    let mut tally = LossTally::default();
    let (e1, e2, e3) = (EpochId(1), EpochId(2), EpochId(3));
    // The cut finds it without a size, the reader with one, and the next open epoch again.
    tally.record(e1, &[gap("a", 5, None)]);
    tally.record(e1, &[gap("a", 5, Some(4))]);
    tally.record(e2, &[gap("a", 5, Some(4)), gap("b", 0, None)]);
    assert!(tally.totals().is_empty(), "open epochs count nothing yet");
    assert_eq!(tally.end_epoch(e1), [gap("a", 5, Some(4))]);
    assert_eq!(tally.end_epoch(e2), [gap("b", 0, None)]);
    assert!(tally.end_epoch(e2).is_empty());

    // A restart goes on from the manifest's totals, and its replay finds the gap once more.
    let mut tally = LossTally::restored(tally.totals().clone());
    tally.record(
        e3,
        &[
            gap("a", 5, Some(4)),
            gap("a", 11, Some(6)),
            gap("b", 7, None),
        ],
    );
    assert_eq!(
        tally.end_epoch(e3),
        [gap("a", 11, Some(6)), gap("b", 7, None)]
    );
    let loss = |gaps, missing, unknown_gaps, from| SourceLoss {
        gaps,
        missing,
        unknown_gaps,
        last_from: at(from),
    };
    assert_eq!(
        *tally.totals(),
        BTreeMap::from([
            (split("a"), loss(2, 10, 0, 11)),
            (split("b"), loss(2, 0, 2, 7))
        ])
    );
}
