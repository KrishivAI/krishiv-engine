// SPDX-License-Identifier: Apache-2.0
//! `MERGE INTO` and `UPDATE` on the Iceberg tables of `hive` and `glue` catalogs: each test
//! runs on both, through the same statements and Spark goldens as the REST catalog's tests
//! (`dml_tests.rs`). These catalogs commit by a pointer swap in place of a REST request.

use std::any::Any;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use arrow_array::{ArrayRef, BooleanArray};
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_connectors_iceberg::testing::{WrittenTable, write_table};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::catalog_registry::{CatalogFactory, CatalogSetup};
use krishiv_session::{
    ArgField, EngineRuntime, InvokeContext, NullHandling, ReturnField, ScalarUdf, Session,
    Signature, UdfArg, UdfError, UdfInputType, UdfProperties,
};
use krishiv_types::DataType;
use serde_json::Value;

use super::read_tests::{pairs, rows};

/// One catalog with the table `db.t` of [`write_table`]: rows (1, a), (2, b), (3, c), the last in a
/// file of its own.
struct Lake {
    /// Its name in SQL.
    name: &'static str,
    /// A new session on it, writable or read-only.
    session: Box<dyn Fn(bool) -> Session>,
    /// Where the current metadata file of `db.t` is.
    metadata: Box<dyn Fn() -> String>,
    /// Makes the next table commit take effect with its answer lost.
    lose_answer: Box<dyn Fn()>,
    _held: Box<dyn Any>,
}

impl Lake {
    fn writable(&self) -> Session {
        (self.session)(true)
    }

    /// `sql` with the table's name for `<t>`.
    fn sql(&self, sql: &str) -> String {
        sql.replace("<t>", &format!("{}.db.t", self.name))
    }

    fn run(&self, s: &Session, sql: &str) -> Result<(), KrishivError> {
        run(s, &self.sql(sql))
    }

    /// The rows a session of its own reads, by id and name.
    fn rows(&self) -> Vec<(i64, String)> {
        let mut read = rows(&self.writable(), &self.sql("SELECT id, name FROM <t>"));
        read.sort();
        read
    }

    /// The operations of the snapshots after the two of [`write_table`].
    fn operations(&self) -> Vec<String> {
        let location = (self.metadata)();
        let path = location.strip_prefix("file://").unwrap_or(&location);
        let metadata: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
        // The JSON lists the snapshots in no set order.
        let mut snapshots = metadata["snapshots"].as_array().unwrap().clone();
        snapshots.sort_by_key(|s| s["sequence-number"].as_i64());
        snapshots
            .iter()
            .skip(2)
            .map(|s| s["summary"]["operation"].as_str().unwrap().to_owned())
            .collect()
    }
}

fn run(s: &Session, sql: &str) -> Result<(), KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await }).map(|_| ())
}

/// A session on the one catalog `settings` declares.
fn session(factory: Arc<dyn CatalogFactory>, settings: &[(&str, &str)]) -> Session {
    let mut setup = CatalogSetup::new(DeclMode::Embedded).factory(factory);
    for (key, value) in settings {
        setup = setup.setting(*key, *value);
    }
    let runtime = EngineRuntime::builder().catalogs(setup).build().unwrap();
    Session::builder().runtime(runtime).build().unwrap()
}

#[cfg(feature = "hive-session")]
fn hive_lake(dir: tempfile::TempDir, table: &WrittenTable) -> Lake {
    use crate::hive::fake_metastore::{AlterFault, FakeMetastore, State, iceberg_table};
    use crate::hive::value::TValue;

    let key = ("db".to_owned(), "t".to_owned());
    let mut state = State::default();
    state.tables.insert(
        key.clone(),
        iceberg_table("db", "t", &table.metadata_location, &table.location),
    );
    let fake = Arc::new(FakeMetastore::start(state));
    let uri = format!("thrift://{}", fake.address);
    let lose = Arc::clone(&fake);
    Lake {
        name: "hms",
        session: Box::new(move |write| {
            let mut settings = vec![
                ("krishiv.catalog.hms.type", "hive"),
                ("krishiv.catalog.hms.uri", uri.as_str()),
            ];
            if write {
                settings.push(("krishiv.catalog.hms.option.write", "true"));
            }
            session(Arc::new(super::HiveFactory), &settings)
        }),
        metadata: Box::new(move || {
            let state = fake.state();
            let parameters = state.tables[&key].field(9).and_then(TValue::as_string_map);
            parameters.unwrap()["metadata_location"].clone()
        }),
        lose_answer: Box::new(move || {
            lose.state()
                .alter_faults
                .push_back(AlterFault::LoseAfterApply);
        }),
        _held: Box::new(dir),
    }
}

#[cfg(feature = "glue-session")]
fn glue_lake(dir: tempfile::TempDir, table: &WrittenTable) -> Lake {
    use super::glue_commit_tests::{FakeGlue, Fault, iceberg_entry};

    let secret = super::glue_write_tests::secret_file(dir.path());
    let entry = iceberg_entry(&table.metadata_location, &serde_json::json!({}));
    let fake = Arc::new(FakeGlue::start(entry));
    let (read, lose) = (Arc::clone(&fake), Arc::clone(&fake));
    Lake {
        name: "gl",
        session: Box::new(move |write| {
            let mut settings = super::glue_write_tests::settings(&fake, &secret);
            if write {
                settings.push(("krishiv.catalog.gl.option.write", "true"));
            }
            session(Arc::new(super::GlueFactory), &settings)
        }),
        metadata: Box::new(move || read.parameter("metadata_location").unwrap()),
        lose_answer: Box::new(move || lose.state().faults.push_back(Fault::LoseAfterApply)),
        _held: Box::new(dir),
    }
}

/// The catalogs of this build, each new and with a `db.t` of its own that has the table
/// properties `properties`.
fn lakes_with(properties: &[(&str, &str)]) -> Vec<Lake> {
    let build: &[fn(tempfile::TempDir, &WrittenTable) -> Lake] = &[
        #[cfg(feature = "hive-session")]
        hive_lake,
        #[cfg(feature = "glue-session")]
        glue_lake,
    ];
    build
        .iter()
        .map(|build| {
            let dir = tempfile::tempdir().unwrap();
            let mut table = write_table(dir.path()).unwrap();
            if !properties.is_empty() {
                for (key, value) in properties {
                    table.metadata["properties"][*key] = Value::from(*value);
                }
                let path = table.metadata_location.strip_prefix("file://").unwrap();
                std::fs::write(path, serde_json::to_vec(&table.metadata).unwrap()).unwrap();
            }
            build(dir, &table)
        })
        .collect()
}

fn lakes() -> Vec<Lake> {
    lakes_with(&[])
}

fn golden() -> Value {
    serde_json::from_str(include_str!(
        "../../../../tests/spark-golden/iceberg-oracle/merge.json"
    ))
    .unwrap()
}

/// The golden's rows `{id, p, v}` as this table holds them: without `p`, and x, y, z as a, b, c.
fn golden_rows(rows: &Value) -> Vec<(i64, String)> {
    let mut rows: Vec<(i64, String)> = rows
        .as_array()
        .unwrap()
        .iter()
        .map(|r| {
            let r: Value = serde_json::from_str(r.as_str().unwrap()).unwrap();
            let name = match r["v"].as_str().unwrap() {
                "x" => "a",
                "y" => "b",
                "z" => "c",
                other => other,
            };
            (r["id"].as_i64().unwrap(), name.to_owned())
        })
        .collect();
    rows.sort();
    rows
}

fn golden_operations(snapshots: &Value) -> Vec<String> {
    snapshots
        .as_array()
        .unwrap()
        .iter()
        .map(|s| s["operation"].as_str().unwrap().to_owned())
        .collect()
}

/// Source rows that match one target row twice (`cardinality` of the golden): the statements
/// Spark refuses fail with its class and change nothing, the others leave Spark's rows and
/// snapshots.
#[test]
fn merge_treats_duplicate_source_rows_as_spark_does() {
    let golden = golden();
    let cases = golden["cardinality"].as_array().unwrap();
    assert!(cases.len() >= 14, "{}", cases.len());
    for case in cases {
        let sql = case["merge"]
            .as_str()
            .unwrap()
            .replace("'a' AS p, 'q' AS v", "'q' AS name")
            .replace(", 'a', 'r'", ", 'r'")
            .replace("SET v = ", "SET name = ")
            .replace("s.v", "s.name");
        for lake in lakes() {
            let name = format!("{} {}", lake.name, case["name"]);
            let result = lake.run(&lake.writable(), &sql);
            if case["result"]["ok"] == true {
                assert_eq!(result.map_err(|e| e.to_string()), Ok(()), "{name}");
            } else {
                let e = result.expect_err(&name);
                let error = &case["result"]["error"];
                assert_eq!(e.error_class().name(), error["class"], "{name}: {e}");
                assert_eq!(e.sql_state(), error["sqlstate"].as_str(), "{name}");
            }
            assert_eq!(lake.rows(), golden_rows(&case["rows"]), "{name}");
            assert_eq!(
                lake.operations(),
                golden_operations(&case["snapshots"]),
                "{name}"
            );
        }
    }
}

/// The golden's `slow`: true for every row. Its first call commits another writer's statement and
/// returns after that, so the commit falls between the `MERGE`'s read and its own.
#[derive(Debug)]
struct Slow {
    rival: Mutex<Option<Rival>>,
    committed: Arc<AtomicUsize>,
}

struct Rival {
    session: Session,
    sql: String,
}

impl std::fmt::Debug for Rival {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.sql)
    }
}

impl ScalarUdf for Slow {
    fn name(&self) -> &str {
        "slow"
    }

    fn version(&self) -> u32 {
        1
    }

    fn signature(&self) -> &Signature {
        static SIGNATURE: OnceLock<Signature> = OnceLock::new();
        SIGNATURE.get_or_init(|| Signature::Exact(vec![UdfInputType::Exact(DataType::Long)]))
    }

    fn return_field(&self, _: &[ArgField]) -> Result<ReturnField, UdfError> {
        Ok(ReturnField {
            data_type: DataType::Boolean,
            nullable: true,
        })
    }

    fn properties(&self) -> UdfProperties {
        UdfProperties {
            deterministic: true,
            null_handling: NullHandling::Strict,
        }
    }

    #[expect(clippy::unwrap_in_result, reason = "a failed rival is a broken test")]
    fn invoke(
        &self,
        _: &[UdfArg<'_>],
        rows: usize,
        _: &InvokeContext,
    ) -> Result<ArrayRef, UdfError> {
        let mut rival = self.rival.lock().unwrap();
        if let Some(Rival { session, sql }) = rival.take() {
            // On a thread of its own: this one runs a task of the `MERGE`.
            std::thread::spawn(move || run(&session, &sql))
                .join()
                .unwrap()
                .map_err(|e| UdfError::new(e.to_string()))?;
            self.committed.fetch_add(1, Ordering::SeqCst);
        }
        Ok(Arc::new(BooleanArray::from(vec![true; rows])))
    }
}

/// Two writers of one key (`races` of the golden): the `INSERT` commits between the `MERGE`'s
/// read and its commit. An insert-only `MERGE` appends on top; an upsert fails with Spark's
/// message, and only the `INSERT` stays.
#[test]
fn a_merge_races_an_insert_of_its_key_as_in_spark() {
    let golden = golden();
    let races = golden["races"].as_array().unwrap();
    assert_eq!(races.len(), 2);
    for race in races {
        let sql = |field: &str| {
            race[field]
                .as_str()
                .unwrap()
                .replace("'a' AS p, 'held' AS v", "'held' AS name")
                .replace("(9,'a','other')", "(9,'other')")
                .replace("SET v = s.v", "SET name = s.name")
        };
        for lake in lakes() {
            let name = format!("{} {}", lake.name, race["name"]);
            let committed = Arc::new(AtomicUsize::new(0));
            let s = lake.writable();
            s.register_udf(Slow {
                rival: Mutex::new(Some(Rival {
                    session: lake.writable(),
                    sql: lake.sql(&sql("other")),
                })),
                committed: Arc::clone(&committed),
            })
            .unwrap();
            let result = lake.run(&s, &sql("held"));
            assert_eq!(
                committed.load(Ordering::SeqCst),
                1,
                "{name}: no rival commit during the MERGE ({result:?})"
            );
            if race["held_result"]["ok"] == true {
                assert_eq!(result.map_err(|e| e.to_string()), Ok(()), "{name}");
            } else {
                let e = result.expect_err(&name);
                assert_eq!(
                    e.error_class(),
                    ErrorClass::KrishivIcebergCommitConflict,
                    "{name}: {e}"
                );
                let message = race["held_result"]["error"]["message"].as_str().unwrap();
                let message = message.strip_suffix("<files>").unwrap();
                assert!(e.to_string().contains(message), "{name}: {e}");
            }
            assert_eq!(lake.rows(), golden_rows(&race["rows"]), "{name}");
            assert_eq!(
                lake.operations(),
                golden_operations(&race["snapshots_after_seed"]),
                "{name}"
            );
        }
    }
}

/// An `UPDATE`, then a `MERGE` with all three clauses: each rewrites the files it touches in one
/// snapshot.
#[test]
fn an_update_and_a_merge_rewrite_the_files_they_touch() {
    for lake in lakes() {
        let s = lake.writable();
        lake.run(&s, "UPDATE <t> SET name = 'bb' WHERE id = 2")
            .unwrap();
        assert_eq!(
            lake.rows(),
            pairs(&[(1, "a"), (2, "bb"), (3, "c")]),
            "{}",
            lake.name
        );
        lake.run(
            &s,
            "MERGE INTO <t> t USING (SELECT * FROM VALUES (1L, 'one'), (3L, 'drop'), (4L, 'd') \
             AS v(id, name)) s ON t.id = s.id WHEN MATCHED AND s.name = 'drop' THEN DELETE \
             WHEN MATCHED THEN UPDATE SET name = s.name WHEN NOT MATCHED THEN INSERT *",
        )
        .unwrap();
        assert_eq!(
            lake.rows(),
            pairs(&[(1, "one"), (2, "bb"), (4, "d")]),
            "{}",
            lake.name
        );
        assert_eq!(
            lake.operations(),
            ["overwrite", "overwrite"],
            "{}",
            lake.name
        );
    }
}

/// E34: the append of an insert-only `MERGE` and the rewrite of an upsert each record the key, and
/// a retry writes nothing.
#[test]
fn a_merge_repeated_with_the_same_idempotency_key_applies_once() {
    let source = "MERGE INTO <t> t USING (SELECT 4L AS id, 'd' AS name) s ON t.id = s.id";
    for lake in lakes() {
        let s = lake.writable();
        for (key, clauses, expected, commits) in [
            ("ins", "WHEN NOT MATCHED THEN INSERT *", "d", vec!["append"]),
            (
                "ups",
                "WHEN MATCHED THEN UPDATE SET name = concat(t.name, 'x') \
                 WHEN NOT MATCHED THEN INSERT *",
                "dx",
                vec!["append", "overwrite"],
            ),
        ] {
            s.conf().set("krishiv.write.idempotencyKey", key).unwrap();
            for attempt in ["first", "retry"] {
                let at = format!("{} {key} {attempt}", lake.name);
                lake.run(&s, &format!("{source} {clauses}")).unwrap();
                assert_eq!(
                    lake.rows(),
                    pairs(&[(1, "a"), (2, "b"), (3, "c"), (4, expected)]),
                    "{at}"
                );
                assert_eq!(lake.operations(), commits, "{at}");
            }
        }
    }
}

/// A `MERGE` whose commit took effect with its answer lost is found done, and applied once.
#[test]
fn a_merge_whose_answer_is_lost_is_found_done() {
    for lake in lakes() {
        let s = lake.writable();
        (lake.lose_answer)();
        lake.run(
            &s,
            "MERGE INTO <t> t USING (SELECT 3L AS id, 'x' AS name) s ON t.id = s.id \
             WHEN MATCHED THEN UPDATE SET name = concat(t.name, s.name)",
        )
        .unwrap();
        assert_eq!(
            lake.rows(),
            pairs(&[(1, "a"), (2, "b"), (3, "cx")]),
            "{}",
            lake.name
        );
        assert_eq!(lake.operations(), ["overwrite"], "{}", lake.name);
    }
}

/// A read-only catalog and a merge-on-read table refuse a `MERGE` before anything is written.
#[test]
fn a_merge_that_cannot_be_done_changes_nothing() {
    let merge =
        "MERGE INTO <t> t USING (SELECT 3L AS id) s ON t.id = s.id WHEN MATCHED THEN DELETE";
    let unchanged = |lake: &Lake, before: &str| {
        assert_eq!((lake.metadata)(), before, "{}", lake.name);
        assert_eq!(
            lake.rows(),
            pairs(&[(1, "a"), (2, "b"), (3, "c")]),
            "{}",
            lake.name
        );
    };
    for lake in lakes() {
        let before = (lake.metadata)();
        let read_only = lake.run(&(lake.session)(false), merge);
        assert!(read_only.is_err(), "{}", lake.name);
        unchanged(&lake, &before);
    }
    for lake in lakes_with(&[("write.merge.mode", "merge-on-read")]) {
        let before = (lake.metadata)();
        let e = lake.run(&lake.writable(), merge).expect_err(lake.name);
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivUnsupportedFeature,
            "{}: {e}",
            lake.name
        );
        assert!(
            e.to_string().contains("merge-on-read"),
            "{}: {e}",
            lake.name
        );
        unchanged(&lake, &before);
    }
}
