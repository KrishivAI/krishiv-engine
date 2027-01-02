// SPDX-License-Identifier: Apache-2.0
//! Tests of staging over an in-memory store.

use std::collections::BTreeSet;

use arrow_array::{ArrayRef, Int32Array, StringArray};
use object_store::memory::InMemory;

use super::*;

const TEXT: usize = 100 << 10;

fn stage() -> Arc<Stage> {
    let store: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
    Arc::new(Stage::new(store, Path::from("root/q"), "sink-0".into()))
}

fn writer(stage: &Arc<Stage>, partition: u32, name: &str) -> StageWriter {
    StageWriter::new(Arc::clone(stage), 1, partition, 2, name.into())
}

fn batch(id: i32, text: &str) -> RecordBatch {
    RecordBatch::try_from_iter([
        ("id", Arc::new(Int32Array::from(vec![id])) as ArrayRef),
        ("name", Arc::new(StringArray::from(vec![text])) as ArrayRef),
    ])
    .unwrap()
}

async fn files(stage: &Stage) -> Vec<String> {
    let mut found: Vec<String> = stage
        .store
        .list(None)
        .map_ok(|file| file.location.to_string())
        .try_collect()
        .await
        .unwrap();
    found.sort();
    found
}

#[tokio::test]
async fn few_rows_travel_in_the_transaction() {
    let stage = stage();
    let mut writer = writer(&stage, 0, "a");
    writer.push(batch(1, "one"));
    writer.push(batch(2, "two"));
    let staged = writer.prepare(7).await.unwrap();
    assert!(files(&stage).await.is_empty());
    assert_eq!(writer.bytes(), 0);
    assert!(matches!(
        staged.chunks.as_slice(),
        [Chunk::Inline { rows: 2, .. }]
    ));
    let bytes = staged.encode().unwrap();
    assert_eq!(Staged::decode(FORMAT, &bytes).unwrap(), staged);
    // The next epoch starts empty.
    assert!(!writer.prepare(8).await.unwrap().has_rows());
}

#[tokio::test]
async fn many_rows_go_to_a_file_under_the_checkpoint_root() {
    let stage = stage();
    let mut writer = writer(&stage, 0, "a");
    writer.push(batch(1, &"x".repeat(TEXT)));
    let staged = writer.prepare(7).await.unwrap();
    assert_eq!(files(&stage).await, ["root/q/sinks/sink-0/rows/g2/e7/a-1"]);
    let bytes = staged.encode().unwrap();
    assert!(bytes.len() < 100);
    assert_eq!(Staged::decode(FORMAT, &bytes).unwrap(), staged);
}

#[tokio::test]
async fn an_early_flush_keeps_the_order_of_the_rows() {
    let stage = stage();
    let mut writer = writer(&stage, 0, "a");
    writer.push(batch(1, "first"));
    writer.flush().await.unwrap();
    writer.push(batch(1, "second"));
    let staged = writer.prepare(3).await.unwrap();
    // Written before its epoch was known, so it carries the lowest one it can belong to.
    assert_eq!(
        files(&stage).await,
        [
            "root/q/sinks/sink-0/rows/g2/e0/a-1",
            "root/q/sinks/sink-0/rows/g2/e3/a-2"
        ]
    );
    let mut names = Vec::new();
    for chunk in &staged.chunks {
        let bytes = stage.read(chunk).await.unwrap();
        for batch in StreamReader::try_new(Cursor::new(bytes), None).unwrap() {
            let batch = batch.unwrap();
            names.push(batch.column(1).as_string::<i32>().value(0).to_owned());
        }
    }
    assert_eq!(names, ["first", "second"]);
}

#[tokio::test]
async fn a_cut_file_is_not_read_as_a_whole_one() {
    let stage = stage();
    let mut writer = writer(&stage, 0, "a");
    writer.push(batch(1, "one"));
    writer.flush().await.unwrap();
    writer.push(batch(2, "two"));
    writer.flush().await.unwrap();
    let staged = writer.prepare(1).await.unwrap();
    let path = staged.files().next().unwrap();
    let whole = stage.read(&staged.chunks[0]).await.unwrap();
    let cut = whole.slice(..whole.len() - 8);
    stage
        .store
        .put(&stage.place(path), cut.into())
        .await
        .unwrap();
    assert!(matches!(
        stage.read(&staged.chunks[0]).await,
        Err(StageError::Damaged(_))
    ));
}

#[test]
fn damaged_transactions_are_refused() {
    let staged = Staged {
        fragment: 1,
        partition: 2,
        chunks: vec![
            Chunk::Inline {
                rows: 1,
                stream: Bytes::from_static(b"abc"),
            },
            Chunk::File {
                rows: 2,
                length: 3,
                path: "sinks/sink-0/rows/g1/e1/a-1".into(),
            },
        ],
    };
    let bytes = staged.encode().unwrap();
    for end in 0..bytes.len() {
        assert!(Staged::decode(FORMAT, &bytes[..end]).is_err(), "{end}");
    }
    let mut longer = bytes.clone();
    longer.push(0);
    assert!(Staged::decode(FORMAT, &longer).is_err());
    assert!(matches!(
        Staged::decode(FORMAT + 1, &bytes),
        Err(StageError::Version(version)) if version == FORMAT + 1
    ));
    Staged::decode(OLDEST, &bytes).unwrap();
}

#[tokio::test]
async fn only_this_sinks_files_are_touched() {
    let stage = stage();
    for path in [
        "sinks/other/rows/g1/e1/a-1",
        "sinks/sink-0/rows/g1/../a-1",
        "sinks/sink-0/rows/g1/e1",
        "sinks/sink-0/rows/g1/e1/a/b",
        "offsets/1",
    ] {
        assert!(stage.own(path).is_err(), "{path}");
        let staged = Staged {
            fragment: 0,
            partition: 0,
            chunks: vec![Chunk::File {
                rows: 1,
                length: 1,
                path: path.into(),
            }],
        };
        assert!(stage.discard(&[staged]).await.is_err(), "{path}");
    }
}

#[tokio::test]
async fn a_sweep_deletes_only_what_nothing_can_apply() {
    let stage = stage();
    let ours = WriterId([7; 16]);
    let writers = BTreeSet::from([ours]);
    let file = |generation: u32, epoch: u64| {
        format!(
            "sinks/sink-0/rows/g{generation}/e{epoch}/{}-a-1",
            ours.hex()
        )
    };
    // Another root's writer, and a name without one: both older than the sweep, neither ours.
    let others = [
        format!("sinks/sink-0/rows/g1/e5/{}-a-1", WriterId([8; 16]).hex()),
        "sinks/sink-0/rows/g1/e5/a-1".to_owned(),
    ];
    for path in &others {
        let place = stage.place(path);
        stage
            .store
            .put(&place, Bytes::from_static(b"xy").into())
            .await
            .unwrap();
    }
    for (generation, epoch) in [(1, 0), (1, 4), (1, 6), (1, 7), (2, 8), (3, 9)] {
        let place = stage.place(&file(generation, epoch));
        stage
            .store
            .put(&place, Bytes::from_static(b"x").into())
            .await
            .unwrap();
    }
    let keep = Staged {
        fragment: 0,
        partition: 0,
        chunks: vec![Chunk::File {
            rows: 1,
            length: 1,
            path: file(1, 6),
        }],
    };
    let skipped = stage
        .sweep(3, Some((1, 4)), std::slice::from_ref(&keep), &writers)
        .await
        .unwrap();
    assert_eq!(skipped, LeftStaged { files: 2, bytes: 4 });
    // Kept: 0 and 4 lie in the floor, 6 is named, generation 3 is the running one.
    let left: Vec<String> = [(1, 0), (1, 4), (1, 6), (3, 9)]
        .map(|(generation, epoch)| format!("root/q/{}", file(generation, epoch)))
        .into();
    let with_others = |kept: &[String]| {
        let mut all: Vec<String> = others.iter().map(|path| format!("root/q/{path}")).collect();
        all.extend_from_slice(kept);
        all.sort();
        all
    };
    assert_eq!(files(&stage).await, with_others(&left));
    // Without a floor nothing but its name holds a file of an older generation, however old.
    stage
        .sweep(3, None, std::slice::from_ref(&keep), &writers)
        .await
        .unwrap();
    assert_eq!(files(&stage).await, with_others(&left[2..]));
    stage.discard(std::slice::from_ref(&keep)).await.unwrap();
    stage.discard(&[keep]).await.unwrap();
    assert_eq!(files(&stage).await, with_others(&left[3..]));
}

#[test]
fn epochs_and_tasks_are_applied_in_order() {
    let txn = |fragment, partition| Staged {
        fragment,
        partition,
        chunks: Vec::new(),
    };
    let mut txns = vec![
        (2, txn(0, 0)),
        (1, txn(1, 1)),
        (1, txn(0, 3)),
        (1, txn(1, 0)),
    ];
    order(&mut txns);
    let found: Vec<_> = txns
        .iter()
        .map(|(epoch, txn)| (*epoch, txn.fragment, txn.partition))
        .collect();
    assert_eq!(found, [(1, 0, 3), (1, 1, 0), (1, 1, 1), (2, 0, 0)]);
}
