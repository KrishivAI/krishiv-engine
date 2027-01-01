// SPDX-License-Identifier: Apache-2.0
//! `DeltaMvTable` on hand-written logs (design `0.4-M3-lake-mvs.md` §10 item 21): the check's
//! order, the MV allow-list per kind and the sink mark lookup. The commits name files that
//! are never written: the check reads only the log.

use std::path::PathBuf;
use std::sync::Arc;

use krishiv_exec::CancellationToken;
use krishiv_exec::mv_table::{
    ConstraintChange, MetadataChange, MvTable, OwnCommit, SinkMark, TableCheck, TableVersion,
};
use krishiv_io::{IoConfig, IoScheduler, StoreId};
use krishiv_memory::{MemoryConfig, MemoryPool, TreePool};
use serde_json::{Value, json};
use url::Url;

use super::DeltaMvTable;
use crate::engine::pool::LogPool;
use crate::engine::{DeltaEngine, DeltaLimits};

const TABLE_ID: &str = "8f0b4c1e-0000-4000-8000-000000000001";

struct Env {
    _tmp: tempfile::TempDir,
    log: PathBuf,
    rt: tokio::runtime::Runtime,
    mv: DeltaMvTable,
    pool: Arc<dyn MemoryPool>,
    next: u64,
}

fn schema(fields: &Value) -> String {
    json!({"type": "struct", "fields": fields}).to_string()
}

fn field(name: &str, nullable: bool) -> Value {
    json!({"name": name, "type": "long", "nullable": nullable, "metadata": {}})
}

fn base_fields() -> Value {
    json!([field("k", true), field("v", true)])
}

fn metadata(id: &str, fields: &Value, partitions: &[&str], config: &Value) -> Value {
    json!({"metaData": {
        "id": id,
        "format": {"provider": "parquet", "options": {}},
        "schemaString": schema(fields),
        "partitionColumns": partitions,
        "configuration": config,
        "createdTime": 1_700_000_000_000_i64,
    }})
}

fn mv_config() -> Value {
    json!({
        "delta.enableDeletionVectors": "true",
        "delta.enableChangeDataFeed": "false",
        "delta.appendOnly": "false",
        "delta.setTransactionRetentionDuration": "interval 7 days",
    })
}

/// The properties of a stream's table: [`mv_config`] without the retention of `txn`s, under which
/// a restore is refused.
fn stream_config() -> Value {
    let mut config = mv_config();
    let _ = (config.as_object_mut().unwrap()).remove("delta.setTransactionRetentionDuration");
    config
}

fn protocol(features: &[&str]) -> Value {
    json!({"protocol": {
        "minReaderVersion": 3,
        "minWriterVersion": 7,
        "readerFeatures": ["deletionVectors"],
        "writerFeatures": features,
    }})
}

fn info(op: &str, tags: &Value) -> Value {
    json!({"commitInfo": {"timestamp": 1_700_000_000_000_i64, "operation": op, "tags": tags}})
}

fn add(path: &str, data_change: bool) -> Value {
    json!({"add": {
        "path": path, "partitionValues": {}, "size": 10,
        "modificationTime": 1_700_000_000_000_i64, "dataChange": data_change,
    }})
}

fn remove(path: &str, data_change: bool) -> Value {
    json!({"remove": {"path": path, "deletionTimestamp": 1_700_000_000_000_i64, "dataChange": data_change}})
}

/// Now, in ms: delta_kernel drops a `txn` whose `lastUpdated` is older than the table's
/// `delta.setTransactionRetentionDuration`.
fn now_ms() -> i64 {
    let since = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    i64::try_from(since.as_millis()).unwrap()
}

fn txn(mark: &SinkMark, epoch: i64) -> Value {
    json!({"txn": {"appId": mark.delta_app_id(), "version": epoch, "lastUpdated": now_ms()}})
}

fn own() -> SinkMark {
    SinkMark::new("11111111-1111-4111-8111-111111111111", "s0").unwrap()
}

fn other() -> SinkMark {
    SinkMark::new("22222222-2222-4222-8222-222222222222", "s0").unwrap()
}

fn v(version: u64) -> TableVersion {
    TableVersion::Delta { version }
}

impl Env {
    /// A table at version 0 as the MV's first refresh creates it, then the MV's own commit 1
    /// (epoch 0).
    fn new() -> Self {
        let mut env = Self::bare();
        env.own_commit(0);
        env
    }

    /// A table at version 0 as the MV's first refresh creates it, no file yet.
    fn bare() -> Self {
        Self::bare_with(&mv_config())
    }

    /// A stream's table at version 0, no file yet.
    fn stream() -> Self {
        Self::bare_with(&stream_config())
    }

    fn bare_with(config: &Value) -> Self {
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("t");
        std::fs::create_dir_all(dir.join("_delta_log")).unwrap();
        let mut env = Self::over(tmp, &dir);
        env.commit(&[
            info("CREATE TABLE", &json!({})),
            protocol(&["deletionVectors"]),
            metadata(TABLE_ID, &base_fields(), &[], config),
        ]);
        env
    }

    /// The table at `dir` (inside `tmp`), as it is.
    fn over(tmp: tempfile::TempDir, dir: &std::path::Path) -> Self {
        let log = dir.join("_delta_log");
        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let sched = IoScheduler::new(IoConfig::default());
        let id = StoreId::new("file");
        sched.register_whole_listing_store(id.clone(), Arc::new(crate::TestLocalStore::new()));
        let process: Arc<dyn MemoryPool> = TreePool::new(&MemoryConfig::default());
        sched.attach_memory(&process);
        let pool: &'static LogPool = Box::leak(Box::new(LogPool::new(2)));
        let engine = DeltaEngine::new(
            sched.context().with_memory(Arc::clone(&process)),
            id,
            Url::from_directory_path(dir).unwrap(),
            rt.handle().clone(),
            DeltaLimits::default(),
            Arc::new(CancellationToken::new()),
            pool,
        )
        .unwrap();
        let mut env = Self {
            _tmp: tmp,
            log,
            rt,
            mv: DeltaMvTable::new(engine),
            pool: process,
            next: 0,
        };
        env.sync_next();
        env
    }

    /// `next` past the last commit file.
    fn sync_next(&mut self) {
        while self.log.join(format!("{:020}.json", self.next)).exists() {
            self.next += 1;
        }
    }

    /// Writes the next commit file; returns its version.
    fn commit(&mut self, actions: &[Value]) -> u64 {
        let text: String = actions.iter().map(|a| format!("{a}\n")).collect();
        let version = self.next;
        std::fs::write(self.log.join(format!("{version:020}.json")), text).unwrap();
        self.next += 1;
        version
    }

    fn own_commit(&mut self, epoch: i64) -> u64 {
        let tags =
            json!({"krishiv.writeId": format!("w{epoch}"), "krishiv.mv.sourceVersions": "{}"});
        self.commit(&[
            info("MERGE", &tags),
            txn(&own(), epoch),
            add(&format!("own-{epoch}.parquet"), true),
        ])
    }

    fn check(&self, since: u64) -> TableCheck {
        self.check_id(since, TABLE_ID)
    }

    fn check_id(&self, since: u64, id: &str) -> TableCheck {
        let mark = own();
        self.rt
            .block_on(self.mv.check(v(since), &mark, id))
            .unwrap()
    }

    /// The newest commit file on disk (read from the log, not the cached `next`, so a commit
    /// the code under test made without this fixture is seen).
    fn head(&self) -> u64 {
        std::fs::read_dir(&self.log)
            .unwrap()
            .filter_map(|e| {
                let name = e.unwrap().file_name().into_string().unwrap();
                let digits = name.strip_suffix(".json")?;
                (digits.len() == 20).then(|| digits.parse::<u64>().unwrap())
            })
            .max()
            .unwrap()
    }

    /// Whether the log on disk has a commit file at `version` (the cached `head` is not read).
    fn has_commit(&self, version: u64) -> bool {
        self.log.join(format!("{version:020}.json")).exists()
    }

    /// A foreign metadata-only commit with `fields` and `config`.
    fn alter(&mut self, fields: &Value, partitions: &[&str], config: &Value) -> u64 {
        self.commit(&[
            info("SET TBLPROPERTIES", &json!({})),
            metadata(TABLE_ID, fields, partitions, config),
        ])
    }

    fn changed(&self, since: u64) -> (u64, MetadataChange) {
        match self.check(since) {
            TableCheck::MetadataChanged {
                version: TableVersion::Delta { version },
                change,
                ..
            } => (version, change),
            other => panic!("expected MetadataChanged, got {other:?}"),
        }
    }
}

fn with(config: &Value, key: &str, value: &str) -> Value {
    let mut c = config.clone();
    c[key] = Value::from(value);
    c
}

#[test]
fn the_mvs_own_commits_and_compactions_are_clean() {
    let mut env = Env::new();
    env.own_commit(1);
    env.commit(&[
        info("OPTIMIZE", &json!({})),
        remove("own-0.parquet", false),
        remove("own-1.parquet", false),
        add("compacted.parquet", false),
    ]);
    env.own_commit(2);
    let head = env.head();
    assert_eq!(env.check(1), TableCheck::Clean { head: v(head) });
    assert_eq!(env.check(head), TableCheck::Clean { head: v(head) });
}

#[test]
fn another_table_id_is_table_replaced() {
    let mut env = Env::new();
    let replaced = env.commit(&[
        info("CREATE OR REPLACE TABLE", &json!({})),
        metadata("another-id", &base_fields(), &[], &mv_config()),
        remove("own-0.parquet", true),
    ]);
    assert_eq!(
        env.check(1),
        TableCheck::MetadataChanged {
            head: v(replaced),
            version: v(replaced),
            change: MetadataChange::TableReplaced,
            writer: None,
        }
    );
    // The catalog's id is compared with the head before anything else: even with no commit
    // after `since`, another id is a replaced table.
    let env = Env::new();
    assert_eq!(
        env.check_id(1, "the-catalog-id"),
        TableCheck::MetadataChanged {
            head: v(1),
            version: v(1),
            change: MetadataChange::TableReplaced,
            writer: None,
        }
    );
}

#[test]
fn a_foreign_data_change_is_modified_externally() {
    let mut env = Env::new();
    let append = env.commit(&[info("WRITE", &json!({})), add("user.parquet", true)]);
    env.own_commit(1);
    assert_eq!(
        env.check(1),
        TableCheck::ModifiedExternally {
            head: v(env.head()),
            version: v(append),
            writer: None,
        }
    );
    let mut env = Env::new();
    let delete = env.commit(&[info("DELETE", &json!({})), remove("own-0.parquet", true)]);
    assert!(matches!(
        env.check(1),
        TableCheck::ModifiedExternally { version, .. } if version == v(delete)
    ));
    // A `RESTORE` is an ordinary data-changing commit.
    let mut env = Env::new();
    let restore = env.commit(&[
        info("RESTORE", &json!({})),
        remove("own-0.parquet", true),
        add("old.parquet", true),
    ]);
    assert!(matches!(
        env.check(1),
        TableCheck::ModifiedExternally { version, .. } if version == v(restore)
    ));
}

#[test]
fn another_sinks_commit_names_its_writer() {
    let mut env = Env::new();
    let stale = env.commit(&[
        info("MERGE", &json!({})),
        txn(&other(), 4),
        add("stale.parquet", true),
    ]);
    assert_eq!(
        env.check(1),
        TableCheck::ModifiedExternally {
            head: v(stale),
            version: v(stale),
            writer: Some(other()),
        }
    );
    // An abandoned root's overwrite that puts an old schema back: `Schema` with its mark.
    let mut env = Env::new();
    let fields = json!([field("k", true), field("v", true), field("w", true)]);
    let overwrite = env.commit(&[
        info("WRITE", &json!({})),
        txn(&other(), 0),
        metadata(TABLE_ID, &fields, &[], &mv_config()),
        remove("own-0.parquet", true),
        add("stale.parquet", true),
    ]);
    assert_eq!(
        env.check(1),
        TableCheck::MetadataChanged {
            head: v(overwrite),
            version: v(overwrite),
            change: MetadataChange::Schema,
            writer: Some(other()),
        }
    );
    // An idempotency key is not a mark.
    let mut env = Env::new();
    env.commit(&[
        info("WRITE", &json!({})),
        json!({"txn": {"appId": "krishiv.idempotency:a/b", "version": 1}}),
        add("keyed.parquet", true),
    ]);
    assert!(matches!(
        env.check(1),
        TableCheck::ModifiedExternally { writer: None, .. }
    ));
}

#[test]
fn schema_changes_and_constraints() {
    let mut env = Env::new();
    let mut commented = base_fields();
    commented[0]["metadata"] = json!({"comment": "the key"});
    let comment = env.alter(&commented, &[], &mv_config());
    assert_eq!(
        env.check(1),
        TableCheck::Clean { head: v(comment) },
        "a column comment is accepted"
    );

    let added = env.alter(
        &json!([field("k", true), field("v", true), field("extra", true)]),
        &[],
        &mv_config(),
    );
    assert_eq!(env.changed(1), (added, MetadataChange::Schema));

    let mut env = Env::new();
    let not_null = env.alter(
        &json!([field("k", false), field("v", true)]),
        &[],
        &mv_config(),
    );
    assert_eq!(
        env.changed(1),
        (
            not_null,
            MetadataChange::Constraint(ConstraintChange::NotNull {
                column: "k".to_owned()
            })
        )
    );

    let mut env = Env::new();
    let nested = json!([field("k", true), {"name": "s", "type": {"type": "array",
        "elementType": "long", "containsNull": false}, "nullable": true, "metadata": {}}]);
    let before = json!([field("k", true), {"name": "s", "type": {"type": "array",
        "elementType": "long", "containsNull": true}, "nullable": true, "metadata": {}}]);
    env.alter(&before, &[], &mv_config());
    env.own_commit(1);
    let since = env.head();
    let tight = env.alter(&nested, &[], &mv_config());
    assert_eq!(
        env.changed(since),
        (
            tight,
            MetadataChange::Constraint(ConstraintChange::NotNull {
                column: "s.element".to_owned()
            })
        )
    );

    let mut env = Env::new();
    let check = env.alter(
        &base_fields(),
        &[],
        &with(&mv_config(), "delta.constraints.positive", "v > 0"),
    );
    assert_eq!(
        env.changed(1),
        (
            check,
            MetadataChange::Constraint(ConstraintChange::Check {
                name: "positive".to_owned()
            })
        )
    );
}

#[test]
fn properties_follow_the_mv_allow_list() {
    // Accepted when they arrive: a new retention, a user property.
    let mut env = Env::new();
    let mut config = with(
        &mv_config(),
        "delta.setTransactionRetentionDuration",
        "interval 1 days",
    );
    config = with(&config, "owner", "team-a");
    let accepted = env.alter(&base_fields(), &[], &config);
    assert_eq!(env.check(1), TableCheck::Clean { head: v(accepted) });

    for (key, value, expected) in [
        (
            "delta.enableChangeDataFeed",
            "true",
            MetadataChange::Property {
                key: "delta.enableChangeDataFeed".to_owned(),
            },
        ),
        (
            "delta.appendOnly",
            "true",
            MetadataChange::Property {
                key: "delta.appendOnly".to_owned(),
            },
        ),
        (
            "delta.enableDeletionVectors",
            "false",
            MetadataChange::Property {
                key: "delta.enableDeletionVectors".to_owned(),
            },
        ),
        (
            "delta.columnMapping.mode",
            "name",
            MetadataChange::ColumnMapping,
        ),
        (
            "delta.enableRowTracking",
            "true",
            MetadataChange::ProtocolFeature {
                feature: "rowTracking".to_owned(),
            },
        ),
        (
            "delta.universalFormat.enabledFormats",
            "iceberg",
            MetadataChange::Unrecognized {
                what: "property `delta.universalFormat.enabledFormats` changed".to_owned(),
            },
        ),
    ] {
        let mut env = Env::new();
        let at = env.alter(&base_fields(), &[], &with(&mv_config(), key, value));
        assert_eq!(env.changed(1), (at, expected), "{key}");
    }

    let mut env = Env::new();
    let parts = env.alter(&base_fields(), &["k"], &mv_config());
    assert_eq!(env.changed(1), (parts, MetadataChange::Partitioning));
}

#[test]
fn protocol_features_outside_the_list_are_named() {
    let mut env = Env::new();
    let upgraded = env.commit(&[
        info("UPGRADE PROTOCOL", &json!({})),
        protocol(&["deletionVectors", "v2Checkpoint", "domainMetadata"]),
    ]);
    assert_eq!(env.check(1), TableCheck::Clean { head: v(upgraded) });
    let ict = env.commit(&[
        info("UPGRADE PROTOCOL", &json!({})),
        protocol(&[
            "deletionVectors",
            "v2Checkpoint",
            "domainMetadata",
            "inCommitTimestamp",
        ]),
    ]);
    assert_eq!(
        env.changed(1),
        (
            ict,
            MetadataChange::ProtocolFeature {
                feature: "inCommitTimestamp".to_owned()
            }
        )
    );
}

#[test]
fn the_first_foreign_change_decides_and_the_strictest_kind_is_named() {
    let mut env = Env::new();
    let append = env.commit(&[info("WRITE", &json!({})), add("user.parquet", true)]);
    env.alter(&json!([field("k", true)]), &[], &mv_config());
    assert!(matches!(
        env.check(1),
        TableCheck::ModifiedExternally { version, .. } if version == v(append)
    ));
    // One commit with a schema change and a new CHECK constraint names the constraint.
    let mut env = Env::new();
    let both = env.alter(
        &json!([field("k", true)]),
        &[],
        &with(&mv_config(), "delta.constraints.c1", "k > 0"),
    );
    assert_eq!(
        env.changed(1),
        (
            both,
            MetadataChange::Constraint(ConstraintChange::Check {
                name: "c1".to_owned()
            })
        )
    );
}

#[test]
fn a_cleaned_up_since_is_history_expired() {
    let mut env = Env::new();
    env.own_commit(1);
    std::fs::remove_file(env.log.join(format!("{:020}.json", 1))).unwrap();
    assert_eq!(
        env.check(1),
        TableCheck::HistoryExpired {
            head: v(env.head())
        }
    );
}

#[test]
fn the_newest_commit_is_found_from_a_cleaned_up_version() {
    let mut env = Env::new();
    env.own_commit(1);
    env.own_commit(2);
    let head = env.own_commit(3);
    std::fs::remove_file(env.log.join(format!("{:020}.json", 1))).unwrap();
    std::fs::remove_file(env.log.join(format!("{:020}.json", 2))).unwrap();
    // A walk from the missing version 1 would stop at once and report 1.
    assert_eq!(env.rt.block_on(env.mv.last_commit_from(1)).unwrap(), head);
    // Nothing above the head: the version asked about.
    assert_eq!(
        env.rt.block_on(env.mv.last_commit_from(head)).unwrap(),
        head
    );
}

#[test]
fn newest_own_commit_finds_the_mark_its_version_and_tags() {
    let mut env = Env::new();
    env.own_commit(1);
    let newest = env.own_commit(2);
    env.commit(&[info("WRITE", &json!({})), add("user.parquet", true)]);
    let mark = own();
    let found = env.rt.block_on(env.mv.newest_own_commit(&mark)).unwrap();
    assert_eq!(
        found,
        Some(
            OwnCommit::new(
                v(newest),
                2,
                vec![
                    ("krishiv.mv.sourceVersions".to_owned(), "{}".to_owned()),
                    ("krishiv.writeId".to_owned(), "w2".to_owned()),
                ]
            )
            .with_table_id("8f0b4c1e-0000-4000-8000-000000000001")
        )
    );
    let stranger = other();
    assert_eq!(
        env.rt
            .block_on(env.mv.newest_own_commit(&stranger))
            .unwrap(),
        None
    );
}

mod delta_apply;
mod overwrite;
mod restore;
mod restore_interop;
mod sink;
mod source;
mod takeover;
