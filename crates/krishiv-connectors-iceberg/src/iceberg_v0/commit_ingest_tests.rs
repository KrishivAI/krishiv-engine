// SPDX-License-Identifier: Apache-2.0
//! Ingest marks in the append commit loop: the mark moves with its rows, fences an
//! older writer and is limited per table. Uses the simulation of `commit_tests`.

use iceberg::TableUpdate;
use krishiv_common::error::ErrorClass;
use krishiv_exec::planner::{IngestMark, IngestMarks};

use super::append::held_ingest_mark;
use super::commit_tests::{Fault, INIT, MINE, When, case, case_with, exists};

fn mark(expected: Option<i64>, offset: i64) -> IngestMarks {
    IngestMarks::new(vec![IngestMark::new("s", expected, offset).unwrap()]).unwrap()
}

/// The mark is a table property set in the request that adds the snapshot, and it survives the
/// write's own retry and an unrelated winner.
#[test]
fn an_ingest_mark_moves_with_its_rows() {
    let mut c = case_with(2, &[("krishiv.ingest.s", "4"), ("krishiv.ingest.t", "9")]);
    c.new.set_ingest_marks(mark(Some(4), 7));
    c.cat.script(&[Fault::Stale400]);
    c.cat
        .on(When::BeforeRequest(2), c.foreign("f.parquet", 900, "main"));
    let m = c.run().unwrap();
    assert_eq!(held_ingest_mark(&m, "s").unwrap(), Some(7));
    assert_eq!(held_ingest_mark(&m, "t").unwrap(), Some(9));
    c.check(&[INIT, MINE, "900|1|f.parquet"]);
}

/// A full table takes no new stream, and goes on taking the rows of those it holds.
#[test]
fn a_table_takes_a_thousand_ingest_streams() {
    let names: Vec<String> = (0..999)
        .map(|i| format!("krishiv.ingest.other{i}"))
        .collect();
    let mut held: Vec<(&str, &str)> = names.iter().map(|n| (n.as_str(), "1")).collect();
    let mut c = case_with(2, &held);
    c.new.set_ingest_marks(mark(None, 3));
    c.run().unwrap();

    held.push(("krishiv.ingest.t", "4"));
    let mut c = case_with(2, &held);
    c.new.set_ingest_marks(mark(None, 3));
    let e = c.run().unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivIngestLimit);
    c.check(&[INIT]);

    held.push(("krishiv.ingest.s", "4"));
    let mut c = case_with(2, &held);
    c.new.set_ingest_marks(mark(Some(4), 7));
    c.run().unwrap();
}

/// The limit counts every new stream of a shared commit, not only the first.
#[test]
fn a_shared_commit_does_not_pass_the_stream_limit() {
    let names: Vec<String> = (0..999)
        .map(|i| format!("krishiv.ingest.other{i}"))
        .collect();
    let held: Vec<(&str, &str)> = names.iter().map(|n| (n.as_str(), "1")).collect();
    let mut c = case_with(2, &held);
    c.new.set_ingest_marks(
        IngestMarks::new(vec![
            IngestMark::new("s", None, 3).unwrap(),
            IngestMark::new("t", None, 5).unwrap(),
        ])
        .unwrap(),
    );
    let e = c.run().unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivIngestLimit);
    c.check(&[INIT]);
}

/// A lost answer is this write's own commit, not a mark moved by another.
#[test]
fn an_ingest_commit_with_a_lost_answer_is_not_fenced() {
    let mut c = case();
    c.new.set_ingest_marks(mark(None, 3));
    c.cat.script(&[Fault::LostResponse]);
    let m = c.run().unwrap();
    assert_eq!(held_ingest_mark(&m, "s").unwrap(), Some(3));
    c.check(&[INIT, MINE]);
}

/// Another writer of the stream committed: before the write (its base shows it) and between its
/// first request and the rebase. Neither adds a row, and the written files are deleted.
#[test]
fn a_moved_ingest_mark_fences_the_older_writer() {
    let mut c = case_with(2, &[("krishiv.ingest.s", "4")]);
    c.new.set_ingest_marks(mark(None, 7));
    let e = c.run().unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivIngestFenced);
    assert_eq!(c.cat.requests(), 0);
    assert!(!exists(&c.manifest()) && !exists(&c.data()));
    c.check(&[INIT]);

    let mut c = case_with(2, &[("krishiv.ingest.s", "4")]);
    c.new.set_ingest_marks(mark(Some(4), 7));
    let append = c.foreign("f.parquet", 900, "main");
    c.cat.on(
        When::BeforeRequest(1),
        Box::new(|m| {
            Box::pin(async move {
                let (requirements, mut updates) = append(m).await;
                updates.push(TableUpdate::SetProperties {
                    updates: [("krishiv.ingest.s".to_owned(), "6".to_owned())].into(),
                });
                (requirements, updates)
            })
        }),
    );
    let e = c.run().unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivIngestFenced);
    assert_eq!(c.cat.requests(), 1);
    assert!(!exists(&c.manifest()) && !exists(&c.data()));
    c.check(&[INIT, "900|1|f.parquet"]);
}

/// A shared commit moves the mark of each of its streams, and one moved mark fences all of it and
/// names its stream.
#[test]
fn a_shared_commit_moves_every_mark_or_none() {
    let marks = |t: Option<i64>| {
        IngestMarks::new(vec![
            IngestMark::new("s", Some(4), 7).unwrap(),
            IngestMark::new("t", t, 12).unwrap(),
        ])
        .unwrap()
    };
    let mut c = case_with(2, &[("krishiv.ingest.s", "4"), ("krishiv.ingest.t", "9")]);
    c.new.set_ingest_marks(marks(Some(9)));
    let m = c.run().unwrap();
    assert_eq!(held_ingest_mark(&m, "s").unwrap(), Some(7));
    assert_eq!(held_ingest_mark(&m, "t").unwrap(), Some(12));
    c.check(&[INIT, MINE]);

    let mut c = case_with(2, &[("krishiv.ingest.s", "4"), ("krishiv.ingest.t", "9")]);
    c.new.set_ingest_marks(marks(None));
    let e = c.run().unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivIngestFenced);
    let named = |(name, value): &(&str, String)| *name == "streamId" && value == "t";
    assert!(e.message_parameters().iter().any(named), "{e}");
    c.check(&[INIT]);
}

/// A property that is no offset stops the stream instead of reading as "no mark".
#[test]
fn an_unreadable_ingest_mark_is_refused() {
    for value in ["", "x", "-1"] {
        let mut c = case_with(2, &[("krishiv.ingest.s", value)]);
        c.new.set_ingest_marks(mark(None, 7));
        assert_eq!(
            c.run().unwrap_err().error_class(),
            ErrorClass::InternalError
        );
        c.check(&[INIT]);
    }
}
