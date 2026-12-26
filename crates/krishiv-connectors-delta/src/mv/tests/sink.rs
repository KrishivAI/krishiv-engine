// SPDX-License-Identifier: Apache-2.0
//! The Delta MV sink's append (`mv/sink.rs`) through krishiv-exec's `commit_append`: one
//! commit with the mark, the epoch and the source versions; replays, empty groups and foreign
//! commits; a lost race to a foreign append, a compaction and the same group.

use std::collections::BTreeMap;
use std::time::Duration;

use arrow_array::{Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use krishiv_common::error::ErrorClass;
use krishiv_exec::mv_table::{
    MvCommit, MvSink, SinkCommit, SinkLineage, SinkWriter, StoredWriter, commit_append,
};

use super::*;
use crate::commit::RetryLimits;
use crate::mv::MvWriter;

pub(super) fn batch(keys: &[i64]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("k", DataType::Int64, true),
        Field::new("v", DataType::Int64, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(keys.to_vec())),
            Arc::new(Int64Array::from(
                keys.iter().map(|k| k * 10).collect::<Vec<_>>(),
            )),
        ],
    )
    .unwrap()
}

pub(super) fn group(epoch: u64) -> MvCommit {
    MvCommit::new(
        own(),
        epoch,
        BTreeMap::from([("cat.db.src".to_owned(), "7".to_owned())]),
    )
}

impl Env {
    pub(super) fn sink(&self) -> DeltaMvTable {
        let retry = RetryLimits {
            max_attempts: 5,
            timeout: Duration::from_secs(30),
            backoff_min: Duration::from_millis(1),
            backoff_max: Duration::from_millis(2),
            own_commit: false,
        };
        self.mv
            .clone()
            .with_writer(MvWriter::new(Arc::clone(&self.pool), retry))
    }

    fn append(&self, epoch: u64, checked: u64, rows: Vec<RecordBatch>) -> SinkCommit {
        let sink = self.sink();
        self.rt
            .block_on(commit_append(
                &sink,
                &group(epoch),
                v(checked),
                TABLE_ID,
                rows,
            ))
            .unwrap()
    }

    /// The table's log line objects at `version`.
    pub(super) fn actions(&self, version: u64) -> Vec<Value> {
        std::fs::read_to_string(self.log.join(format!("{version:020}.json")))
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect()
    }

    /// Picks up commits the sink wrote, so `commit` writes after them.
    pub(super) fn sync(&mut self) {
        while self.log.join(format!("{:020}.json", self.next)).exists() {
            self.next += 1;
        }
    }

    /// The Parquet files under the table's folder, in any subfolder but the log.
    pub(super) fn data_files(&self) -> usize {
        fn count(dir: &std::path::Path) -> usize {
            std::fs::read_dir(dir)
                .unwrap()
                .map(|e| e.unwrap().path())
                .map(|p| {
                    if p.ends_with("_delta_log") {
                        0
                    } else if p.is_dir() {
                        count(&p)
                    } else {
                        usize::from(p.extension().is_some_and(|x| x == "parquet"))
                    }
                })
                .sum()
        }
        count(self.log.parent().unwrap())
    }
}

pub(super) fn committed(c: &SinkCommit) -> u64 {
    match c {
        SinkCommit::Committed {
            version: TableVersion::Delta { version },
        } => *version,
        other => panic!("expected Committed, got {other:?}"),
    }
}

#[test]
fn an_append_is_one_commit_with_the_mark_and_source_versions() {
    let env = Env::new();
    let head = env.head();
    let version = committed(&env.append(1, head, vec![batch(&[1, 2]), batch(&[3])]));
    assert_eq!(version, head + 1);
    let actions = env.actions(version);
    let mark = own();
    assert!(
        actions
            .iter()
            .any(|a| a["txn"]["appId"] == mark.delta_app_id() && a["txn"]["version"] == 1),
        "{actions:?}"
    );
    let info = actions.iter().find_map(|a| a.get("commitInfo")).unwrap();
    assert_eq!(info["operation"], "WRITE");
    // The table's partition columns (none here), the form the overwrite writes.
    assert_eq!(info["operationParameters"]["partitionBy"], "[]");
    assert_eq!(
        info["tags"]["krishiv.mv.sourceVersions"],
        r#"{"cat.db.src":"7"}"#
    );
    assert!(info["tags"]["krishiv.writeId"].is_string());
    assert_eq!(info["operationMetrics"]["numOutputRows"], "3");
    let adds: Vec<&Value> = actions.iter().filter_map(|a| a.get("add")).collect();
    assert_eq!(adds.len(), 1);
    assert_eq!(adds[0]["dataChange"], true);
    assert_eq!(env.data_files(), 1, "the added file is written");
    let own_commit = env
        .rt
        .block_on(env.mv.newest_own_commit(&mark))
        .unwrap()
        .unwrap();
    assert_eq!((own_commit.version, own_commit.epoch), (v(version), 1));
}

#[test]
fn a_replayed_group_and_an_empty_group_write_nothing() {
    let env = Env::new();
    let head = env.head();
    let version = committed(&env.append(1, head, vec![batch(&[1])]));
    assert_eq!(
        env.append(1, version, vec![batch(&[1])]),
        SinkCommit::NoOp {
            version: v(version)
        }
    );
    assert_eq!(
        env.append(2, version, vec![batch(&[])]),
        SinkCommit::SkippedEmpty
    );
    assert_eq!(env.data_files(), 1);
}

#[test]
fn a_foreign_append_since_the_checked_version_is_not_clean() {
    let mut env = Env::new();
    let checked = env.head();
    let foreign = env.commit(&[info("WRITE", &json!({})), add("f.parquet", true)]);
    match env.append(1, checked, vec![batch(&[1])]) {
        SinkCommit::NotClean(TableCheck::ModifiedExternally { version, .. }) => {
            assert_eq!(version, v(foreign));
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(env.data_files(), 0);
}

#[test]
fn an_append_onto_a_table_with_another_id_is_refused_before_anything_is_written() {
    let env = Env::new();
    let head = env.head();
    let sink = env.sink();
    let err = env
        .rt
        .block_on(sink.append(&group(1), "another-table", v(head), vec![batch(&[1])]))
        .unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::DeltaMetadataChanged, "{err}");
    assert_eq!(env.data_files(), 0, "nothing was written");
    assert_eq!(env.head(), head, "nothing was committed");
}

#[test]
fn a_foreign_append_racing_the_commit_fails_it() {
    let mut env = Env::new();
    let head = env.head();
    env.commit(&[info("WRITE", &json!({})), add("f.parquet", true)]);
    let sink = env.sink();
    let err = env
        .rt
        .block_on(sink.append(&group(1), TABLE_ID, v(head), vec![batch(&[1])]))
        .unwrap_err();
    assert_eq!(
        err.error_class(),
        ErrorClass::DeltaConcurrentAppendWithoutHint,
        "{err}"
    );
    // A known conflict landed nothing: the staged file is deleted.
    assert_eq!(env.data_files(), 0);
}

#[test]
fn a_compaction_racing_the_commit_is_rebased_over() {
    let mut env = Env::new();
    let head = env.head();
    let compacted = env.commit(&[
        info("OPTIMIZE", &json!({})),
        remove("own-0.parquet", false),
        add("compacted.parquet", false),
    ]);
    let sink = env.sink();
    let made = env
        .rt
        .block_on(sink.append(&group(1), TABLE_ID, v(head), vec![batch(&[1])]))
        .unwrap();
    assert_eq!(made, v(compacted + 1));
}

#[test]
fn the_same_group_landing_first_makes_the_append_a_duplicate() {
    let mut env = Env::new();
    let head = env.head();
    env.own_commit(3);
    env.sync();
    let latest = env.head();
    let sink = env.sink();
    let made = env
        .rt
        .block_on(sink.append(&group(3), TABLE_ID, v(head), vec![batch(&[1])]))
        .unwrap();
    assert_eq!(made, v(latest));
    assert!(!env.has_commit(latest + 1), "no commit was made");
    assert_eq!(env.data_files(), 0, "the duplicate's files are deleted");
}

#[test]
fn a_batch_the_table_cannot_take_fails_and_leaves_no_files() {
    let env = Env::new();
    let wrong = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new("k", DataType::Utf8, true)])),
        vec![Arc::new(StringArray::from(vec!["x"]))],
    )
    .unwrap();
    let sink = env.sink();
    let head = env.head();
    let result =
        env.rt
            .block_on(sink.append(&group(1), TABLE_ID, v(head), vec![batch(&[1]), wrong]));
    assert!(result.is_err());
    assert_eq!(env.head(), head);
    assert_eq!(env.data_files(), 0);
}

#[test]
fn a_checks_only_table_and_a_wrong_version_kind_are_internal_errors() {
    let env = Env::new();
    let head = env.head();
    let err = env
        .rt
        .block_on(
            env.mv
                .append(&group(1), TABLE_ID, v(head), vec![batch(&[1])]),
        )
        .unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::InternalError);
    let sink = env.sink();
    let iceberg = TableVersion::Iceberg {
        ref_name: "main".to_owned(),
        snapshot_id: None,
        table_uuid: String::new(),
    };
    let err = env
        .rt
        .block_on(sink.append(&group(1), TABLE_ID, iceberg, vec![batch(&[1])]))
        .unwrap_err();
    assert_eq!(err.error_class(), ErrorClass::InternalError);
}

#[test]
fn the_newest_own_commit_names_its_writer_and_another_run_is_refused() {
    let env = Env::new();
    let sink = env.sink();
    let writer = SinkWriter::new(None, 7, 1).unwrap();
    let append = |epoch, writer: &SinkWriter| {
        let group = group(epoch).with_writer(SinkLineage::new(writer.clone()));
        let rows = vec![batch(&[1])];
        env.rt
            .block_on(commit_append(&sink, &group, v(env.head()), TABLE_ID, rows))
    };
    let made = committed(&append(1, &writer).unwrap());
    let own = env.rt.block_on(sink.newest_own_commit(&own())).unwrap();
    assert_eq!(
        own.and_then(|o| o.writer),
        Some(StoredWriter::DeltaStamp(writer.delta_stamp()))
    );
    let files = env.data_files();
    let other = SinkWriter::new(None, 8, 1).unwrap();
    // A replay's epoch and the next one.
    for epoch in [1, 2] {
        let err = append(epoch, &other).unwrap_err();
        assert_eq!(
            err.error_class(),
            ErrorClass::KrishivSinkWriterConflict,
            "{err}"
        );
    }
    assert!(!env.has_commit(made + 1), "nothing was committed");
    assert_eq!(env.data_files(), files, "nothing was written");
}
