// SPDX-License-Identifier: Apache-2.0
//! Tests of the prepared transaction, with its large payloads in a local folder.

use serde_json::json;

use super::super::records::tests::Sink;
use super::*;

const EPOCH: EpochId = EpochId(9);

fn preparer() -> Preparer {
    Preparer {
        sink: SinkId::parse("s1").unwrap(),
        generation: 3,
        task: 2,
        attempt: 0,
    }
}

/// A section of `table` with `files` files of 10 bytes.
fn section(table: &str, files: usize, target: u64) -> Section {
    let file = |at| json!({"location": format!("file:///{table}/{at}"), "size": 10, "rows": 1});
    let files = (0..files).map(|at| serde_json::from_value::<StagedFile>(file(at)).unwrap());
    let files: Vec<_> = files.collect();
    Section {
        uuid: format!("uuid of {table}"),
        namespace: vec!["db".to_owned()],
        table: table.to_owned(),
        branch: "main".to_owned(),
        target,
        files: Files {
            epoch: EPOCH.0,
            schema_id: 1,
            spec_id: 0,
            rows: files.len() as u64,
            files,
        },
    }
}

fn inline(bytes: &str) -> TxnPayload {
    TxnPayload::Inline(bytes.as_bytes().to_vec().into())
}

#[test]
fn a_small_transaction_is_in_the_manifest() {
    let sink = Sink::new();
    let wrote = [section("a", 2, 100), section("b", 1, 100)];
    let txn = sink
        .run(preparer().prepare(&sink.records, EPOCH, &wrote))
        .unwrap();
    assert!(matches!(txn.payload, TxnPayload::Inline(_)));
    assert!(txn.has_file_actions);
    assert_eq!((txn.epoch, txn.generation), (EPOCH, 3));
    assert_eq!(sink.run(sections(&sink.records, &txn)).unwrap(), wrote);
    assert!(!sink.file("txns").exists());
}

#[test]
fn a_transaction_without_rows_has_no_file_actions() {
    let sink = Sink::new();
    let txn = sink
        .run(preparer().prepare(&sink.records, EPOCH, &[]))
        .unwrap();
    assert!(!txn.has_file_actions);
    assert_eq!(sink.run(sections(&sink.records, &txn)).unwrap(), []);
}

#[test]
fn a_large_transaction_is_a_file_that_is_never_overwritten() {
    let sink = Sink::new();
    let wrote = [section("a", 3_000, 100)];
    let txn = sink
        .run(preparer().prepare(&sink.records, EPOCH, &wrote))
        .unwrap();
    let TxnPayload::Staged(path) = &txn.payload else {
        panic!("{:?}", txn.payload);
    };
    assert_eq!(&**path, "sinks/s1/txns/g3/e9/2-0");
    assert!(sink.file("txns/g3/e9/2-0").exists());
    assert_eq!(sink.run(sections(&sink.records, &txn)).unwrap(), wrote);

    let other = [section("b", 3_000, 100)];
    sink.run(preparer().prepare(&sink.records, EPOCH, &other))
        .unwrap_err();
    assert_eq!(sink.run(sections(&sink.records, &txn)).unwrap(), wrote);

    std::fs::remove_file(sink.file("txns/g3/e9/2-0")).unwrap();
    let error = sink.run(sections(&sink.records, &txn)).unwrap_err();
    assert!(error.to_string().contains("is missing"), "{error}");
}

#[test]
fn a_transaction_that_cannot_be_trusted_is_refused() {
    let sink = Sink::new();
    // A valid payload outside the sink's own folder.
    sink.put("other", b"[]");
    let good = sink
        .run(preparer().prepare(&sink.records, EPOCH, &[]))
        .unwrap();
    let staged = |path: &str| TxnPayload::Staged(path.into());
    let payloads = [
        TxnPayload::None,
        inline("{"),
        staged("sinks/s2/txns/g3/e9/2-0"),
        staged("sinks/s1/txns/../other"),
        staged("sinks/s1/txns//other"),
        staged("sinks/s1/txns/"),
    ];
    for payload in payloads {
        let mut txn = good.clone();
        txn.payload = payload;
        let error = sink.run(sections(&sink.records, &txn));
        assert!(error.is_err(), "{:?}", txn.payload);
    }
    for version in [0, FORMAT + 1] {
        let mut txn = good.clone();
        txn.format_version = version;
        let error = sink.run(sections(&sink.records, &txn)).unwrap_err();
        assert!(error.to_string().contains("format version"), "{error}");
    }
}

#[test]
fn volumes_are_summed_over_tasks_and_schemas() {
    let sections = [
        section("a", 2, 100),
        section("b", 1, 100),
        section("a", 3, 200),
    ];
    let volumes = volumes(&sections);
    let volume = |table: &str| {
        let table = Target {
            namespace: vec!["db".to_owned()],
            table: table.to_owned(),
        };
        let volume = &volumes[&table];
        (volume.bytes, volume.target)
    };
    assert_eq!(volumes.len(), 2);
    assert_eq!(volume("a"), (50, 200));
    assert_eq!(volume("b"), (10, 100));
}
