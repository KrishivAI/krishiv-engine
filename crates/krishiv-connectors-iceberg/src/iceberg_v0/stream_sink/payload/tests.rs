// SPDX-License-Identifier: Apache-2.0
//! Tests of the prepared transaction's content.

use iceberg::spec::{Literal, PrimitiveLiteral, Struct};
use krishiv_common::error::ErrorClass;

use super::super::super::data_file::WrittenDataFile;
use super::*;

fn file(name: &str) -> StagedFile {
    let day = Literal::Primitive(PrimitiveLiteral::Int(20_453));
    StagedFile::new(WrittenDataFile {
        location: format!("memory:///t/data/{name}.parquet"),
        size: 1234,
        rows: 7,
        metrics: Default::default(),
        partition: Struct::from_iter([Some(day), None]),
        spec_id: 2,
        split_offsets: Some(vec![4]),
        sort_order_id: Some(0),
    })
    .unwrap()
}

fn payload(files: Vec<StagedFile>) -> Payload {
    Payload {
        table: "9c12d441-03fe-4693-9a96-a0705ddf69c1".to_owned(),
        branch: "main".to_owned(),
        files: Files {
            epoch: 5,
            schema_id: 1,
            spec_id: 2,
            rows: 7 * files.len() as u64,
            files,
        },
    }
}

fn txn(files: Vec<StagedFile>) -> PreparedTxn {
    payload(files)
        .into_txn(SinkId::default_single(), 3)
        .unwrap()
}

/// The text of the error that reading `txn` gives.
fn refused(txn: &PreparedTxn) -> String {
    Payload::of(txn).unwrap_err().to_string()
}

#[test]
fn a_payload_comes_back_as_it_was_prepared() {
    let txn = txn(vec![file("a"), file("b")]);
    assert_eq!((txn.epoch, txn.generation), (EpochId(5), 3));
    assert_eq!(txn.format_version, 1);
    assert!(txn.has_file_actions);
    let read = Payload::of(&txn).unwrap();
    assert_eq!(read, payload(vec![file("a"), file("b")]));
}

#[test]
fn an_epoch_without_rows_has_no_file_actions() {
    let txn = txn(Vec::new());
    assert!(!txn.has_file_actions);
    assert_eq!(Payload::of(&txn).unwrap(), payload(Vec::new()));
}

/// The stored form. A change here needs a new version, and the old form must stay readable.
#[test]
fn the_stored_form_of_version_1() {
    let stored = concat!(
        r#"{"table":"9c12d441-03fe-4693-9a96-a0705ddf69c1","branch":"main","#,
        r#""files":{"epoch":5,"schema-id":1,"spec-id":2,"rows":7,"files":["#,
        r#"{"location":"memory:///t/data/a.parquet","size":1234,"rows":7,"#,
        r#""partition":["e54f0000",null],"split_offsets":[4],"sort_order":0}]}}"#,
    );
    let mut txn = txn(vec![file("a")]);
    let TxnPayload::Inline(bytes) = &txn.payload else {
        panic!("not inline: {txn:?}");
    };
    assert_eq!(std::str::from_utf8(bytes).unwrap(), stored);
    txn.payload = TxnPayload::Inline(Arc::from(stored.as_bytes()));
    assert_eq!(Payload::of(&txn).unwrap(), payload(vec![file("a")]));
}

#[test]
fn a_newer_version_is_refused_before_its_content_is_read() {
    let mut txn = txn(vec![file("a")]);
    txn.format_version = 2;
    txn.payload = TxnPayload::Inline(Arc::from(&br#"{"another":"shape"}"#[..]));
    let error = Payload::of(&txn).unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::InvalidLogVersionMaxSupportedVersion
    );
}

#[test]
fn a_transaction_that_contradicts_its_content_is_refused() {
    let good = txn(vec![file("a")]);

    let mut bad = good.clone();
    bad.format_version = 0;
    assert!(refused(&bad).contains("no format version"));

    let mut bad = good.clone();
    bad.payload = TxnPayload::None;
    assert!(refused(&bad).contains("not in the manifest"));

    let mut bad = good.clone();
    bad.epoch = EpochId(6);
    assert!(refused(&bad).contains("it is of epoch 6, its content of epoch 5"));

    let mut bad = good.clone();
    bad.has_file_actions = false;
    assert!(refused(&bad).contains("file flag disagree"));

    let mut bad = good;
    bad.payload = TxnPayload::Inline(Arc::from(&br#"{"table":"t"}"#[..]));
    assert!(refused(&bad).contains("missing field"));
}

/// The PostgreSQL sink counts its own versions, so the form decides and not the number.
#[test]
fn the_rows_of_another_sink_are_a_changed_sink_and_its_empty_epochs_nothing() {
    // The second starts as JSON does: the table's object id is 74363.
    let starts = [[7, 0, 0, 0, 9, 0, 0, 0], *b"{\"\x01\0\x09\0\0\0"];
    for (version, start) in [1, 2, 3].into_iter().flat_map(|v| starts.map(|s| (v, s))) {
        let mut other = txn(vec![file("a")]);
        other.format_version = version;
        other.payload = TxnPayload::Inline(Arc::from(&start[..]));
        for error in [
            Payload::of(&other).unwrap_err(),
            Payload::all(&[other.clone()]).unwrap_err(),
        ] {
            let class = ErrorClass::KrishivStreamSinkChanged;
            assert_eq!(error.error_class(), class, "{error}");
        }
        other.has_file_actions = false;
        let own = txn(Vec::new());
        assert_eq!(Payload::all(&[other, own]).unwrap(), [payload(Vec::new())]);
    }
}
