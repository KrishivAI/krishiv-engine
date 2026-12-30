// SPDX-License-Identifier: Apache-2.0
//! Progress marks: their bytes and how a restart judges them.
use super::*;

fn key(sink: &str, task: u32) -> MarkKey {
    MarkKey {
        query_id: QueryId(0x0123_4567_89ab_cdef_0123_4567_89ab_cdef),
        sink_id: SinkId::parse(sink).expect("a sink id"),
        task,
    }
}

fn mark(task: u32, epoch: u64, record: u128, generation: u32) -> ProgressMark {
    ProgressMark {
        key: key("0", task),
        epoch: EpochId(epoch),
        record_id: RecordId(record),
        generation,
        parallelism: 2,
    }
}

#[test]
fn a_key_reads_back_even_when_the_sink_id_holds_dashes() {
    for sink in ["0", "to-kafka", "a-7", "-"] {
        let key = key(sink, 12);
        assert_eq!(MarkKey::from_bytes(&key.to_bytes()), Some(key.clone()));
    }
    assert_eq!(
        key("0", 3).transactional_id(),
        "krishiv-01234567-89ab-cdef-0123-456789abcdef-0-3"
    );
}

#[test]
fn other_keys_are_not_marks() {
    for text in [
        "",
        "krishiv",
        "01234567-89ab-cdef-0123-456789abcdef",
        "01234567-89ab-cdef-0123-456789abcdef-0",
        "01234567-89ab-cdef-0123-456789abcdef-0-07",
        "01234567-89AB-cdef-0123-456789abcdef-0-7",
        "01234567-89ab-cdef-0123-456789abcdef-a.b-7",
    ] {
        assert_eq!(MarkKey::from_bytes(text.as_bytes()), None, "{text}");
    }
    assert_eq!(MarkKey::from_bytes(&[0xff; 40]), None);
}

#[test]
fn a_mark_reads_back_and_is_checked_against_its_key() {
    let mark = mark(1, 9, 0xfeed, 4);
    let bytes = mark.encode().expect("encodes");
    assert_eq!(ProgressMark::decode(&mark.key, &bytes), Ok(mark));
    let err = ProgressMark::decode(&key("0", 0), &bytes).expect_err("another task");
    assert!(matches!(err, MarkError::OtherKey { .. }), "{err}");
}

#[test]
fn damaged_and_newer_marks_are_refused() {
    let mark = mark(1, 9, 0xfeed, 4);
    let text = String::from_utf8(mark.encode().expect("encodes")).expect("text");
    let decode = |text: &str| ProgressMark::decode(&mark.key, text.as_bytes());
    // A newer version may have fields this one does not know, and is still named as newer.
    let newer = text.replace("\"v\":1", "\"v\":2,\"more\":true");
    assert_eq!(decode(&newer), Err(MarkError::Version { found: 2 }));
    for bad in [
        String::new(),
        "{}".to_owned(),
        text.replace("\"v\":1", "\"v\":1,\"more\":true"),
        text.replace("\"parallelism\":2", "\"parallelism\":1"),
        text.replace("feed", "fee"),
    ] {
        let err = decode(&bad).expect_err("damaged");
        assert!(matches!(err, MarkError::Malformed(_)), "{bad}: {err}");
    }
}

#[test]
fn each_mark_is_judged_against_the_checkpoint_and_the_records() {
    let recorded = BTreeMap::from([(EpochId(6), RecordId(60)), (EpochId(7), RecordId(70))]);
    let left_out = BTreeSet::from([EpochId(9)]);
    let view = MarkView {
        restored: Some(EpochId(5)),
        recorded: &recorded,
        left_out: &left_out,
        generation: 3,
        fenced: 2,
    };
    // At or below the checkpoint nothing is dropped, whoever wrote the mark.
    assert_eq!(view.judge(&mark(0, 5, 1, 9)), MarkVerdict::Covered);
    assert_eq!(view.judge(&mark(0, 2, 1, 1)), MarkVerdict::Covered);
    assert_eq!(
        view.judge(&mark(0, 6, 60, 2)),
        MarkVerdict::DropThrough(EpochId(6))
    );
    assert_eq!(
        view.judge(&mark(1, 7, 70, 3)),
        MarkVerdict::DropThrough(EpochId(7))
    );
    assert_eq!(
        view.judge(&mark(0, 7, 71, 2)),
        MarkVerdict::Refused(MarkRefusal::OtherRecord { task: 0, epoch: 7 })
    );
    // Another record is refused even when a newer generation wrote the mark: a retry cannot help.
    assert_eq!(
        view.judge(&mark(0, 7, 71, 9)),
        MarkVerdict::Refused(MarkRefusal::OtherRecord { task: 0, epoch: 7 })
    );
    assert_eq!(view.judge(&mark(0, 7, 70, 4)), MarkVerdict::Superseded);
    assert_eq!(view.judge(&mark(0, 8, 80, 2)), MarkVerdict::ListAgain);
    // An epoch the replay leaves out would be lost, whichever record wrote the mark.
    assert_eq!(
        view.judge(&mark(0, 9, 90, 2)),
        MarkVerdict::Refused(MarkRefusal::NotReplayed { task: 0, epoch: 9 })
    );
    // An unfenced writer may still commit, so its mark is not judged yet.
    assert_eq!(
        view.judge(&mark(2, 6, 60, 2)),
        MarkVerdict::FenceAndReadAgain
    );
}

#[test]
fn a_mark_without_a_record_is_judged_after_a_second_listing() {
    let mark = mark(0, 8, 80, 2);
    assert_eq!(MarkView::relisted(&mark, true), MarkVerdict::Superseded);
    assert_eq!(
        MarkView::relisted(&mark, false),
        MarkVerdict::Refused(MarkRefusal::NoRecord { task: 0, epoch: 8 })
    );
}

#[test]
fn a_lost_mark_is_refused_only_with_a_record_above_the_checkpoint() {
    let named = mark(0, 5, 50, 1);
    let some = BTreeMap::from([(EpochId(6), RecordId(60))]);
    let none = BTreeMap::new();
    let left_out = BTreeSet::new();
    let view = |recorded| MarkView {
        restored: Some(EpochId(5)),
        recorded,
        left_out: &left_out,
        generation: 2,
        fenced: 1,
    };
    let older = mark(0, 4, 40, 1);
    for read in [None, Some(&older)] {
        assert!(matches!(
            view(&some).check_lost(&named, read),
            Err(MarkRefusal::Lost {
                task: 0,
                epoch: 5,
                checkpoint: 5
            })
        ));
        assert_eq!(view(&none).check_lost(&named, read), Ok(()));
    }
    assert_eq!(view(&some).check_lost(&named, Some(&named)), Ok(()));
}
