// SPDX-License-Identifier: Apache-2.0
//! `MERGE INTO` and `UPDATE` on the Iceberg tables of a `sql` catalog (design
//! `0.4-sql-catalog-writes`), through the same statements and Spark goldens as the REST
//! catalog's tests (`dml_tests.rs`). The catalog commits by a pointer swap in its row.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};

use arrow_array::{ArrayRef, BooleanArray};
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_session::catalog_decl::DeclMode;
use krishiv_session::{
    ArgField, InvokeContext, NullHandling, ReturnField, ScalarUdf, Session, Signature, UdfArg,
    UdfError, UdfInputType, UdfProperties,
};
use krishiv_types::DataType;
use serde_json::Value;

use super::read_tests::{pairs, rows};
use super::sql_ddl_tests::{metadata, warehouse};
use super::sql_tests::{session, uri};

/// The declared catalog `lake` over a new SQLite file, with the table `db.t`.
struct Lake {
    dir: tempfile::TempDir,
}

impl Lake {
    /// `db.t` of `dml_tests.rs`: rows (1, a), (2, b), (3, c), the last in a file of its own.
    fn new() -> Self {
        let lake = Self {
            dir: tempfile::tempdir().unwrap(),
        };
        let s = lake.writable();
        for sql in [
            "CREATE SCHEMA lake.db",
            "CREATE TABLE <t> (id BIGINT, name STRING) USING iceberg",
            "INSERT INTO <t> VALUES (1, 'a'), (2, 'b')",
            "INSERT INTO <t> VALUES (3, 'c')",
        ] {
            lake.run(&s, sql).unwrap();
        }
        lake
    }

    fn writable(&self) -> Session {
        let dir = self.dir.path();
        super::sql_ddl_tests::lake(dir, Some(&warehouse(dir)))
    }

    fn read_only(&self) -> Session {
        let dir = self.dir.path();
        session(
            DeclMode::Embedded,
            &[
                ("krishiv.catalog.lake.type", "sql"),
                ("krishiv.catalog.lake.uri", uri(dir).as_str()),
                ("krishiv.catalog.lake.warehouse", warehouse(dir).as_str()),
            ],
            &[],
        )
    }

    /// `sql` with the table's name for `<t>`.
    fn sql(&self, sql: &str) -> String {
        sql.replace("<t>", "lake.db.t")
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

    /// The operations of the snapshots after the two seeds.
    fn operations(&self) -> Vec<String> {
        let location = metadata(self.dir.path(), &["db"], "t");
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
        let lake = Lake::new();
        let name = case["name"].to_string();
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

    #[expect(
        clippy::unwrap_in_result,
        reason = "a failed step is the test's failure"
    )]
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
        let lake = Lake::new();
        let name = race["name"].to_string();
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

/// An `UPDATE`, then a `MERGE` with all three clauses: each rewrites the files it touches in one
/// snapshot.
#[test]
fn an_update_and_a_merge_rewrite_the_files_they_touch() {
    let lake = Lake::new();
    let s = lake.writable();
    lake.run(&s, "UPDATE <t> SET name = 'bb' WHERE id = 2")
        .unwrap();
    assert_eq!(lake.rows(), pairs(&[(1, "a"), (2, "bb"), (3, "c")]));
    lake.run(
        &s,
        "MERGE INTO <t> t USING (SELECT * FROM VALUES (1L, 'one'), (3L, 'drop'), (4L, 'd') \
             AS v(id, name)) s ON t.id = s.id WHEN MATCHED AND s.name = 'drop' THEN DELETE \
             WHEN MATCHED THEN UPDATE SET name = s.name WHEN NOT MATCHED THEN INSERT *",
    )
    .unwrap();
    assert_eq!(lake.rows(), pairs(&[(1, "one"), (2, "bb"), (4, "d")]));
    assert_eq!(lake.operations(), ["overwrite", "overwrite"]);
}

/// E34: the append of an insert-only `MERGE` and the rewrite of an upsert each record the key, and
/// a retry writes nothing.
#[test]
fn a_merge_repeated_with_the_same_idempotency_key_applies_once() {
    let source = "MERGE INTO <t> t USING (SELECT 4L AS id, 'd' AS name) s ON t.id = s.id";
    let lake = Lake::new();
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
            let at = format!("{key} {attempt}");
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

/// A merge-on-read table and a read-only catalog refuse a `MERGE` before anything is written.
#[test]
fn a_merge_that_cannot_be_done_changes_nothing() {
    let merge =
        "MERGE INTO <t> t USING (SELECT 3L AS id) s ON t.id = s.id WHEN MATCHED THEN DELETE";
    let lake = Lake::new();

    let read_only = lake.run(&lake.read_only(), merge);
    assert!(read_only.is_err());
    assert!(lake.operations().is_empty());

    let s = lake.writable();
    for sql in [
        "CREATE TABLE <t>_mor (id BIGINT, name STRING) USING iceberg \
             TBLPROPERTIES ('write.merge.mode' = 'merge-on-read')",
        "INSERT INTO <t>_mor VALUES (3L, 'c'), (4L, 'd')",
    ] {
        lake.run(&s, sql).unwrap();
    }
    let e = lake.run(&s, &merge.replace("<t>", "<t>_mor")).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{e}"
    );
    assert!(e.to_string().contains("merge-on-read"), "{e}");
    assert_eq!(
        rows(&s, "SELECT id, name FROM lake.db.t_mor"),
        pairs(&[(3, "c"), (4, "d")])
    );
}
