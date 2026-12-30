// SPDX-License-Identifier: Apache-2.0
//! What a table can read of the log, and which files may go.

use std::sync::Arc;

use futures::FutureExt;
use krishiv_stream::source::ReadLimit;

use super::super::Lsn;
use super::super::feed::Delivery;
use super::super::pgoutput::{Column, Relation, ReplicaIdentity};
use super::super::rows::ColumnMapping;
use super::super::segment::{Part, PartFile, Segment};
use super::*;

const BIGINT: u32 = 20;
const TEXT: u32 = 25;

/// A table with a key `id` and these columns.
fn schema(columns: &[(&str, u32)]) -> Arc<TableSchema> {
    let column = |name: &str, type_id, key| Column {
        name: name.to_owned(),
        key,
        type_id,
        type_modifier: -1,
    };
    let mut all = vec![column("id", BIGINT, true)];
    all.extend(
        columns
            .iter()
            .map(|(name, type_id)| column(name, *type_id, false)),
    );
    let relation = Relation {
        id: 1,
        schema: "public".to_owned(),
        name: "t".to_owned(),
        replica_identity: ReplicaIdentity::Default,
        columns: all,
    };
    Arc::new(TableSchema::new(&relation).unwrap())
}

fn v() -> Arc<TableSchema> {
    schema(&[("v", TEXT)])
}

/// Ten rows of `table` in 100 bytes.
fn part(table: u32, schema: &Arc<TableSchema>, from: u64, to: u64) -> Part {
    Part {
        table,
        schema: Arc::clone(schema),
        file: PartFile {
            path: format!("{table}-{from}"),
            size: 100,
            rows: 10,
            from: Lsn(from),
            to: Lsn(to),
        },
    }
}

fn delivery(from: u64, end: u64, parts: Vec<Part>, stopped: &[(u32, u64)]) -> Delivery {
    Delivery {
        segment: Segment {
            number: 0,
            from: Lsn(from),
            end: Lsn(end),
            parts,
            stopped: stopped.iter().map(|(t, at)| (*t, Lsn(*at))).collect(),
        },
        reasons: stopped
            .iter()
            .map(|(t, _)| (*t, StopReason::Truncated))
            .collect(),
    }
}

/// The tables 1 and 2, with segments that end at 10, 20 and 30: table 1 has a file in each, table 2 in the second.
fn log() -> Log {
    let log = Log::new(Lsn(0), [1, 2]);
    log.push(delivery(0, 10, vec![part(1, &v(), 0, 10)], &[]));
    let second = vec![part(1, &v(), 10, 20), part(2, &v(), 10, 20)];
    log.push(delivery(10, 20, second, &[]));
    log.push(delivery(20, 30, vec![part(1, &v(), 20, 30)], &[]));
    log
}

fn latest(log: &Log, table: u32, start: u64, limit: &ReadLimit) -> Result<u64, Halt> {
    log.latest(
        table,
        v().rows(),
        &ColumnMapping::default(),
        Lsn(start),
        limit,
    )
    .map(|end| end.0)
}

fn paths(files: &[PartFile]) -> Vec<&str> {
    files.iter().map(|f| f.path.as_str()).collect()
}

#[test]
fn a_limit_ends_at_a_segment_and_always_lets_one_through() {
    let log = log();
    for (limit, end) in [
        (ReadLimit::All, 30),
        (ReadLimit::MaxRows(1), 10),
        (ReadLimit::MaxRows(20), 20),
        (ReadLimit::MaxRows(29), 20),
        (ReadLimit::MaxFiles(2), 20),
        (ReadLimit::MaxBytes(300), 30),
        (
            ReadLimit::Composite(vec![ReadLimit::MaxRows(30), ReadLimit::MaxBytes(199)]),
            10,
        ),
        (ReadLimit::SourceDefault, 30),
        (
            ReadLimit::Composite(vec![ReadLimit::MaxRows(1), ReadLimit::All]),
            30,
        ),
    ] {
        assert_eq!(latest(&log, 1, 0, &limit).unwrap(), end, "{limit:?}");
    }
    // Segments without rows of the table cost nothing.
    assert_eq!(latest(&log, 2, 0, &ReadLimit::MaxFiles(1)).unwrap(), 30);
    assert_eq!(latest(&log, 1, 30, &ReadLimit::All).unwrap(), 30);
}

#[test]
fn an_idle_server_makes_no_list() {
    let log = log();
    for end in 31..100 {
        log.push(delivery(end - 1, end, Vec::new(), &[]));
    }
    assert_eq!(log.size(), (4, 400));
    assert_eq!(latest(&log, 1, 0, &ReadLimit::All).unwrap(), 99);
}

#[test]
fn the_files_of_a_range_are_those_that_overlap_it() {
    let log = log();
    let files = |table, from, to| {
        let files = log
            .files(
                table,
                v().rows(),
                &ColumnMapping::default(),
                Lsn(from),
                Lsn(to),
            )
            .unwrap();
        paths(&files)
            .into_iter()
            .map(str::to_owned)
            .collect::<Vec<_>>()
    };
    assert_eq!(files(1, 0, 30), ["1-0", "1-10", "1-20"]);
    assert_eq!(files(1, 5, 15), ["1-0", "1-10"]);
    assert_eq!(files(1, 10, 20), ["1-10"]);
    assert_eq!(files(2, 20, 30), [""; 0]);
    assert_eq!(files(1, 20, 20), [""; 0]);
}

#[test]
fn files_go_when_the_slowest_table_has_passed_them() {
    let log = log();
    log.passed(1, Lsn(30));
    assert!(log.release().is_empty(), "table 2 has not said where it is");
    assert!(log.is_new(2) && !log.is_new(1));
    log.passed(2, Lsn(19));
    assert_eq!(paths(&log.release()), ["1-0"]);
    // A position never goes back.
    log.passed(2, Lsn(20));
    log.passed(2, Lsn(1));
    assert_eq!(paths(&log.release()), ["1-10", "2-10"]);
    assert!(matches!(
        latest(&log, 1, 19, &ReadLimit::All),
        Err(Halt::Gap { from: Lsn(20) })
    ));
    assert_eq!(latest(&log, 1, 20, &ReadLimit::All).unwrap(), 30);
    log.leave(2);
    assert_eq!(paths(&log.release()), ["1-20"]);
    assert_eq!(log.size(), (0, 0));
    assert_eq!(log.end(), Lsn(30));
}

#[test]
fn a_query_stops_before_new_columns_and_then_says_so() {
    let none = ColumnMapping::default();
    let log = log();
    let new = schema(&[("v", TEXT), ("w", TEXT)]);
    let parts = vec![part(1, &v(), 30, 35), part(1, &new, 35, 40)];
    log.push(delivery(30, 40, parts, &[]));
    assert_eq!(latest(&log, 1, 0, &ReadLimit::All).unwrap(), 35);
    assert_eq!(latest(&log, 1, 30, &ReadLimit::All).unwrap(), 35);
    // The old columns' files of that segment are over the limit too.
    assert_eq!(latest(&log, 1, 20, &ReadLimit::MaxFiles(1)).unwrap(), 30);
    let Err(Halt::NewColumns(merged)) = latest(&log, 1, 35, &ReadLimit::All) else {
        panic!("`w` is new");
    };
    assert_eq!(&merged, new.rows());
    let end = log.latest(1, &merged, &none, Lsn(35), &ReadLimit::All);
    assert_eq!(end.unwrap(), Lsn(40));
    assert!(log.files(1, v().rows(), &none, Lsn(30), Lsn(40)).is_err());
    let files = log.files(1, &merged, &none, Lsn(35), Lsn(40)).unwrap();
    assert_eq!(files.len(), 1);
    // To the new columns the file from before the change lacks one.
    let before = log.files(1, &merged, &none, Lsn(30), Lsn(40));
    assert!(matches!(before, Err(Halt::Gone { columns, .. }) if columns == ["w"]));

    let other = schema(&[("v", BIGINT)]);
    log.push(delivery(40, 50, vec![part(2, &other, 40, 50)], &[]));
    assert_eq!(latest(&log, 2, 0, &ReadLimit::All).unwrap(), 40);
    assert!(matches!(
        latest(&log, 2, 40, &ReadLimit::All),
        Err(Halt::OtherType { column, .. }) if column == "v"
    ));
}

#[test]
fn a_stopped_table_is_read_up_to_its_stop_and_holds_nothing_after_it() {
    let log = log();
    let last = vec![part(1, &v(), 30, 40), part(2, &v(), 30, 35)];
    log.push(delivery(30, 40, last, &[(2, 35)]));
    log.push(delivery(40, 50, vec![part(1, &v(), 40, 50)], &[]));
    assert_eq!(latest(&log, 2, 0, &ReadLimit::All).unwrap(), 35);
    assert_eq!(latest(&log, 1, 0, &ReadLimit::All).unwrap(), 50);
    let stopped = |halt| {
        matches!(
            halt,
            Halt::Stopped { at: Lsn(35), reason: Some(why) } if matches!(*why, StopReason::Truncated)
        )
    };
    assert!(stopped(latest(&log, 2, 35, &ReadLimit::All).unwrap_err()));
    let past = log.files(2, v().rows(), &ColumnMapping::default(), Lsn(30), Lsn(36));
    assert!(stopped(past.unwrap_err()));
    let before = log
        .files(2, v().rows(), &ColumnMapping::default(), Lsn(30), Lsn(35))
        .unwrap();
    assert_eq!(paths(&before), ["2-30"]);

    log.passed(1, Lsn(50));
    log.passed(2, Lsn(34));
    assert_eq!(log.release().len(), 4);
    log.passed(2, Lsn(35));
    assert_eq!(paths(&log.release()), ["1-30", "2-30", "1-40"]);
    // Also when its segment is gone.
    let later = log.latest(
        2,
        v().rows(),
        &ColumnMapping::default(),
        Lsn(50),
        &ReadLimit::All,
    );
    assert!(stopped(later.unwrap_err()));
}

#[tokio::test]
async fn what_was_read_before_the_end_of_the_stream_is_given_first() {
    let log = log();
    log.covers(Lsn(30)).await.unwrap();
    let mut waiting = Box::pin(log.covers(Lsn(31)));
    assert!(waiting.as_mut().now_or_never().is_none());
    log.push(delivery(30, 31, Vec::new(), &[]));
    waiting.await.unwrap();

    log.finish(Ended::Server);
    log.finish(Ended::Dropped);
    let server = |halt| matches!(halt, Halt::Ended(why) if matches!(*why, Ended::Server));
    assert_eq!(latest(&log, 1, 0, &ReadLimit::All).unwrap(), 31);
    assert!(server(latest(&log, 1, 31, &ReadLimit::All).unwrap_err()));
    log.covers(Lsn(31)).await.unwrap();
    assert!(server(log.covers(Lsn(32)).await.unwrap_err()));
}
