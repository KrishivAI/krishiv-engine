// SPDX-License-Identifier: Apache-2.0
//! Writes to Hudi tables through the session (feature `hudi`), against Spark 4.1.0 with Hudi 1.2.1
//! (`tests/fixtures/hudi-1.2.1/WRITES.json`, made by `tests/scripts/gen_hudi_writes.py`): the rows after each
//! step of each case, and a refusal where Spark refuses.
//!
//! With `KRISHIV_HUDI_KEEP=<folder>` the tables stay there, for `gen_hudi_writes.py` to read with Spark.
#![cfg(test)]

use arrow_array::types::Int32Type;
use std::path::{Path, PathBuf};

use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_session::Session;
use krishiv_session::functions::{col, lit};
use serde_json::Value;

fn session() -> Session {
    let s = Session::builder().build().unwrap();
    run(&s, "SET spark.sql.session.timeZone=UTC").unwrap();
    s
}

fn run(s: &Session, sql: &str) -> Result<Vec<arrow_array::RecordBatch>, KrishivError> {
    block_on(async { s.sql(sql).await?.collect().await })
}

/// The cases of the fixture whose name starts with `prefix`.
fn cases(prefix: &str) -> Vec<Value> {
    let file = "../../tests/fixtures/hudi-1.2.1/WRITES.json";
    let text = std::fs::read(Path::new(env!("CARGO_MANIFEST_DIR")).join(file)).unwrap();
    let mut cases: Vec<Value> = serde_json::from_slice(&text).unwrap();
    cases.retain(|c| c["case"].as_str().unwrap().starts_with(prefix));
    cases
}

/// The rows of the table at `path` as Spark's recorder saves them.
#[expect(
    clippy::unwrap_in_result,
    reason = "a test helper: a bad fixture or cast is a test failure"
)]
fn rows(s: &Session, path: &Path, keyed: bool) -> Result<Vec<String>, KrishivError> {
    let mut hidden = vec![
        "_hoodie_commit_time",
        "_hoodie_commit_seqno",
        "_hoodie_file_name",
    ];
    if !keyed {
        hidden.push("_hoodie_record_key");
    }
    let table = s.read().format("hudi").load([path.to_string_lossy()]);
    let batches = block_on(
        table
            .drop(hidden)
            .select_expr(["to_json(struct(*))"])?
            .collect(),
    )?;
    let mut rows = Vec::new();
    for b in &batches {
        let column = arrow_cast::cast(b.column(0), &arrow_schema::DataType::Utf8).unwrap();
        let column = column.as_string::<i32>().iter();
        rows.extend(column.map(|v| v.unwrap().to_owned()));
    }
    rows.sort();
    Ok(rows)
}

/// Runs a step on the table at `path`, which the catalog has as `name` when a statement made it.
fn step(
    s: &Session,
    path: &Path,
    name: Option<&str>,
    common: &Value,
    step: &Value,
) -> Result<(), KrishivError> {
    if let Some(sql) = step["sql"].as_str() {
        let folder = path.display().to_string();
        let table = name.map_or_else(|| format!("hudi.`{folder}`"), str::to_owned);
        return run(s, &sql.replace("{t}", &table).replace("{p}", &folder)).map(drop);
    }
    let save = &step["save"];
    let df = block_on(s.sql(save["query"].as_str().unwrap()))?;
    let mut writer = df
        .write()
        .format("hudi")
        .mode(save["mode"].as_str().unwrap());
    for options in [common, &save["options"]] {
        for (k, v) in options.as_object().unwrap() {
            writer = writer.option(k, v.as_str().unwrap());
        }
    }
    block_on(writer.save(&path.to_string_lossy()))
}

/// Whether this is a MERGE that we refuse because Spark with Hudi 1.2.1 can leave or update the rows its DELETE
/// clause matched. It deletes them when that clause is the only MATCHED one and has no condition, on a
/// copy-on-write table with an ordering column, and `ON` equates only record keys: Spark deletes by key, also a
/// row the rest of `ON` excludes.
fn delete_is_refused(step: &Value, case: &Value) -> bool {
    let sql = step["sql"].as_str().unwrap_or_default();
    let alone =
        sql.matches("WHEN MATCHED").count() == 1 && sql.contains("WHEN MATCHED THEN DELETE");
    let create = case["steps"][0]["sql"].as_str().unwrap_or_default();
    let options = &case["options"];
    let ordered =
        options.get("hoodie.table.ordering.fields").is_some() || create.contains("orderingFields");
    let mor = options["hoodie.datasource.write.table.type"] == "MERGE_ON_READ"
        || create.contains("'mor'");
    sql.starts_with("MERGE")
        && sql.contains("THEN DELETE")
        && !(alone && ordered && !mor && !sql.contains("AND t.ts"))
}

/// Whether we refuse this step because Spark with Hudi 1.2.1 loses a row without an error in it: a change of one of
/// two rows with the same record key, and a row inserted under a key that a table with an ordering column has.
fn a_row_would_be_lost(name: &str, i: usize, step: &Value) -> bool {
    if step.get("sql").is_none() {
        return false;
    }
    name.ends_with("_one_of_two")
        || (i == 2
            && name.ends_with("_sql_merge_taken_key")
            && (name.contains("_ordered_") || name.contains("_partitioned_")))
}

/// The rows we must have after a MERGE that Hudi 1.2.1 has not built for merge-on-read tables, new values made
/// from the stored ones: those Spark has in the same case on a copy-on-write table.
#[expect(
    clippy::unwrap_in_result,
    reason = "a test helper: a bad fixture or cast is a test failure"
)]
fn only_we_can(name: &str, i: usize, step: &Value) -> Option<Vec<String>> {
    let error = step["error"].as_str()?;
    if !error.contains("cannot be the right-value of the update clause for MOR table") {
        return None;
    }
    let twin = name.replacen("mor_", "cow_", 1);
    let case = cases(&twin).into_iter().find(|c| c["case"] == *twin);
    let case = case.unwrap_or_else(|| panic!("no case {twin}"));
    let rows = case["steps"][i]["rows"].as_array().unwrap().iter();
    Some(rows.map(|r| r.as_str().unwrap().to_owned()).collect())
}

fn as_spark(prefix: &str) {
    let tmp = tempfile::tempdir().unwrap();
    let folder = std::env::var_os("KRISHIV_HUDI_KEEP")
        .map_or_else(|| tmp.path().to_path_buf(), PathBuf::from);
    let s = session();
    let (mut wrong, mut steps) = (Vec::new(), 0);
    let cases = cases(prefix);
    assert!(!cases.is_empty(), "no case starts with {prefix}");
    for case in cases {
        let name = case["case"].as_str().unwrap();
        let (path, options) = (folder.join(name), &case["options"]);
        let keyed = options
            .get("hoodie.datasource.write.recordkey.field")
            .is_some();
        let table = case["catalog"]
            .as_bool()
            .unwrap_or_default()
            .then_some(name);
        // The rows the table holds after the last step run here, for `read-back`.
        let mut last = Vec::<String>::new();
        for (i, spark) in case["steps"].as_array().unwrap().iter().enumerate() {
            steps += 1;
            let at = format!("{name} step {i}");
            if delete_is_refused(spark, &case) || a_row_would_be_lost(name, i, spark) {
                let before = rows(&s, &path, keyed).unwrap();
                let got = step(&s, &path, table, options, spark).map_err(|e| e.error_class());
                if got != Err(ErrorClass::KrishivUnsupportedFeature) {
                    wrong.push(format!("{at}: not refused, {got:?}"));
                }
                if rows(&s, &path, keyed).unwrap() != before {
                    wrong.push(format!("{at}: refused, but it changed the table"));
                }
                last = before;
                // The next steps start from what Spark left.
                break;
            }
            if let Some(want) = only_we_can(name, i, spark) {
                let got =
                    step(&s, &path, table, options, spark).and_then(|()| rows(&s, &path, keyed));
                if !matches!(&got, Ok(got) if *got == want) {
                    wrong.push(format!("{at}:\n  copy-on-write {want:?}\n  here  {got:?}"));
                }
                last = want;
                // The next steps start from what Spark left.
                break;
            }
            match (
                spark["error"].as_str(),
                step(&s, &path, table, options, spark),
            ) {
                (None, Ok(())) => {}
                // Spark's Hudi writer reports the write it was told to leave out as a failed one.
                (Some(_), Ok(())) if spark["save"]["mode"] == "ignore" => {}
                (Some(_), Err(e)) if e.error_class() != ErrorClass::InternalError => {}
                (Some(e), got) => wrong.push(format!("{at}: Spark fails with {e}, here {got:?}")),
                (None, Err(e)) => {
                    // The next steps would start from other rows.
                    wrong.push(format!("{at}: {e}"));
                    break;
                }
            }
            let want: Vec<&str> = spark["rows"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| r.as_str().unwrap())
                .collect();
            match rows(&s, &path, keyed) {
                Ok(got) if got == want => last = got,
                got => {
                    wrong.push(format!("{at}:\n  Spark {want:?}\n  here  {got:?}"));
                    break;
                }
            }
        }
        if std::env::var_os("KRISHIV_HUDI_KEEP").is_some() {
            let kept = folder.join(format!("{name}.rows.json"));
            std::fs::write(kept, serde_json::to_string(&last).unwrap()).unwrap();
        }
    }
    assert!(
        wrong.is_empty(),
        "{} differences in {steps} steps\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

macro_rules! as_spark {
    ($($name:ident)*) => { $(#[test] fn $name() { as_spark(concat!(stringify!($name), "_")); })* };
}

as_spark! {
    cow_plain cow_ordered cow_partitioned cow_hive_two_keys cow_keyless
    mor_plain mor_ordered mor_partitioned mor_hive_two_keys mor_keyless
    ddl
}

const KEY: (&str, &str) = ("hoodie.datasource.write.recordkey.field", "id");

fn save(
    s: &Session,
    path: &Path,
    query: &str,
    mode: &str,
    options: &[(&str, &str)],
) -> Result<(), KrishivError> {
    save_unkeyed(s, path, query, mode, &[&[KEY], options].concat())
}

fn save_unkeyed(
    s: &Session,
    path: &Path,
    query: &str,
    mode: &str,
    options: &[(&str, &str)],
) -> Result<(), KrishivError> {
    let df = block_on(s.sql(query))?;
    let mut writer = df.write().format("hudi").mode(mode);
    for (k, v) in [("hoodie.table.name", "t")].iter().chain(options) {
        writer = writer.option(k, v);
    }
    block_on(writer.save(&path.to_string_lossy()))
}

fn count(s: &Session, path: &Path) -> usize {
    rows(s, path, true).unwrap().len()
}

/// Appends at the same time each take their turn: no commit is lost and none fails.
#[test]
fn concurrent_writers_all_commit() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("t");
    save(
        &session(),
        &path,
        "SELECT -1 AS id, 'x' AS v",
        "append",
        &[],
    )
    .unwrap();
    std::thread::scope(|scope| {
        for writer in 0..4 {
            let path = &path;
            scope.spawn(move || {
                // A session with a runtime of its own shares nothing with the others, as another process.
                let s = session();
                for i in 0..3 {
                    let query = format!("SELECT {} AS id, 'x' AS v", writer * 10 + i);
                    save(&s, path, &query, "append", &[]).unwrap();
                }
            });
        }
    });
    assert_eq!(count(&session(), &path), 13);
}

/// A save whose query is over while it waits for another writer does not commit when that one is done.
#[test]
fn a_cancelled_save_does_not_commit_later() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("t");
    save(&session(), &path, "SELECT 1 AS id, 'x' AS v", "append", &[]).unwrap();
    // The lock of a writer that works, as another process.
    let locks = path.join(".hoodie").join(".krishiv_lock");
    let newest = |locks: &Path| {
        let names = std::fs::read_dir(locks).unwrap();
        names.map(|f| f.unwrap().path()).max().unwrap()
    };
    let lock = newest(&locks);
    std::fs::write(&lock, "another 1").unwrap();
    let limited = Session::builder()
        .config("krishiv.query.maxExecutionTime", "2s")
        .build()
        .unwrap();
    let error = save(&limited, &path, "SELECT 2 AS id, 'x' AS v", "append", &[]).unwrap_err();
    assert_eq!(error.sql_state(), Some("HY008"), "{error}");
    // Longer than the save would wait before it looks at the lock again.
    std::thread::sleep(std::time::Duration::from_secs(1));
    std::fs::write(&lock, "released").unwrap();
    std::thread::sleep(std::time::Duration::from_secs(2));
    assert_eq!(newest(&locks), lock, "the cancelled save took the lock");
    assert_eq!(count(&session(), &path), 1);
    save(&session(), &path, "SELECT 3 AS id, 'x' AS v", "append", &[]).unwrap();
    assert_eq!(count(&session(), &path), 2);
}

/// Saves that find no table at the same time: one makes it, the others follow their save mode.
#[test]
fn a_first_save_keeps_its_mode_against_another() {
    for (mode, succeed) in [("errorifexists", 1), ("ignore", 4)] {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("t");
        let start = std::sync::Barrier::new(4);
        let done: Vec<_> = std::thread::scope(|scope| {
            let writers: Vec<_> = (0..4)
                .map(|i| {
                    let (path, start) = (&path, &start);
                    scope.spawn(move || {
                        let s = session();
                        let query = format!("SELECT {i} AS id, 'x' AS v");
                        start.wait();
                        save(&s, path, &query, mode, &[])
                    })
                })
                .collect();
            writers.into_iter().map(|w| w.join().unwrap()).collect()
        });
        let ok = done.iter().filter(|r| r.is_ok()).count();
        assert_eq!(ok, succeed, "{mode}: {done:?}");
        for e in done.iter().filter_map(|r| r.as_ref().err()) {
            assert_eq!(
                e.error_class(),
                ErrorClass::PathAlreadyExists,
                "{mode}: {e}"
            );
        }
        assert_eq!(count(&session(), &path), 1, "{mode}");
    }
}

/// Two statements that read the same version: the second to commit fails, and its rows are not written.
#[test]
fn updates_at_the_same_time_lose_nothing() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path().join("t");
    save(&session(), &path, "SELECT 1 AS id, 0L AS n", "append", &[]).unwrap();
    let done: usize = std::thread::scope(|scope| {
        let writers: Vec<_> = (0..4)
            .map(|_| {
                let path = &path;
                scope.spawn(move || {
                    let s = session();
                    let sql = format!("UPDATE hudi.`{}` SET n = n + 1", path.display());
                    let mut done = 0;
                    for _ in 0..3 {
                        match run(&s, &sql) {
                            Ok(_) => done += 1,
                            Err(e) => {
                                assert_eq!(
                                    e.error_class(),
                                    ErrorClass::KrishivConcurrentCommit,
                                    "{e}"
                                );
                            }
                        }
                    }
                    done
                })
            })
            .collect();
        writers.into_iter().map(|w| w.join().unwrap()).sum()
    });
    let row = rows(&session(), &path, true).unwrap().concat();
    assert!(done > 0);
    assert!(
        row.contains(&format!(r#""n":{done}}}"#)),
        "{done} updates, {row}"
    );
}

/// `DEFAULT` for a table named by its path: a Hudi column has none, so it is NULL.
#[test]
fn an_update_by_path_takes_default() {
    let tmp = tempfile::tempdir().unwrap();
    let s = session();
    let path = tmp.path().join("t");
    save(&s, &path, "SELECT 1 AS id, 'a' AS v", "append", &[]).unwrap();
    run(
        &s,
        &format!("UPDATE HUDI.`{}` SET v = DEFAULT", path.display()),
    )
    .unwrap();
    let row = rows(&s, &path, true).unwrap().concat();
    assert!(
        row.contains(r#""id":1"#) && !row.contains(r#""v""#),
        "{row}"
    );
}

/// A write that never finished: its marker files stay, readers do not see it and the next write works.
#[test]
fn an_unfinished_write_is_not_seen_and_does_not_block() {
    let tmp = tempfile::tempdir().unwrap();
    let s = session();
    let path = tmp.path().join("t");
    save(&s, &path, "SELECT 1 AS id, 'a' AS v", "append", &[]).unwrap();
    save(&s, &path, "SELECT 2 AS id, 'b' AS v", "append", &[]).unwrap();
    // The commit file is the last thing a write makes.
    let timeline = path.join(".hoodie/timeline");
    let mut commits: Vec<_> = std::fs::read_dir(&timeline)
        .unwrap()
        .map(|f| f.unwrap().path())
        .filter(|p| p.extension().is_some_and(|e| e == "commit"))
        .collect();
    commits.sort();
    std::fs::remove_file(commits.pop().unwrap()).unwrap();
    assert_eq!(count(&s, &path), 1);
    save(&s, &path, "SELECT 3 AS id, 'c' AS v", "append", &[]).unwrap();
    assert_eq!(count(&s, &path), 2);
}

#[test]
fn what_a_hudi_write_refuses() {
    let tmp = tempfile::tempdir().unwrap();
    let s = session();
    let path = tmp.path().join("t");
    let class = |query: &str, mode: &str, options: &[(&str, &str)]| {
        save(&s, &path, query, mode, options)
            .map_err(|e| e.error_class())
            .unwrap_err()
    };
    let row = "SELECT 1 AS id, 'a' AS v";
    let unsupported = ErrorClass::KrishivUnsupportedFeature;
    assert_eq!(
        class(row, "append", &[("hoodie.table.cdc.enabled", "true")]),
        unsupported
    );
    assert_eq!(
        class(
            row,
            "append",
            &[("hoodie.datasource.write.partitionpath.field", "no")]
        ),
        ErrorClass::UnsupportedFeatureTableOperation
    );
    let keyed = [("krishiv.write.idempotencyKey", "k1")];
    assert_eq!(class(row, "append", &keyed), unsupported);
    assert!(!path.exists(), "a refused write leaves nothing");
    save(&s, &path, row, "errorifexists", &[]).unwrap();
    assert_eq!(
        class(row, "errorifexists", &[]),
        ErrorClass::PathAlreadyExists
    );
    // What the table is does not change with a write.
    let merge = [("hoodie.datasource.write.table.type", "MERGE_ON_READ")];
    assert_eq!(
        class(row, "append", &merge),
        ErrorClass::KrishivInvalidFormatOptionValue
    );
    assert_eq!(count(&s, &path), 1);
}

/// The MERGE statements in which Spark with Hudi 1.2.1 loses a change without an error: nothing is written.
#[test]
fn a_merge_that_hudi_would_lose_changes_in_is_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let s = session();
    for kind in ["COPY_ON_WRITE", "MERGE_ON_READ"] {
        let path = tmp.path().join(kind);
        let options = [
            KEY,
            ("hoodie.datasource.write.partitionpath.field", "p"),
            ("hoodie.datasource.write.table.type", kind),
        ];
        let query = "SELECT * FROM VALUES (1, 'a', 'x'), (2, 'b', 'x') AS v(id, v, p)";
        save(&s, &path, query, "errorifexists", &options).unwrap();
        let before = rows(&s, &path, true).unwrap();
        let merge = format!(
            "MERGE INTO hudi.`{}` t USING (SELECT 2 AS id, 'b' AS v, 'y' AS p) s",
            path.display()
        );
        let keyless = tmp.path().join(format!("keyless_{kind}"));
        save_unkeyed(
            &s,
            &keyless,
            query,
            "errorifexists",
            &[options[1], options[2]],
        )
        .unwrap();
        let own = std::fs::read_to_string(keyless.join(".hoodie/hoodie.properties")).unwrap();
        assert!(!own.contains("hoodie.table.recordkey.fields="), "{own}");
        let moved = merge.replace(&path.display().to_string(), &keyless.display().to_string());
        let moved = format!("{moved} ON t.id = s.id WHEN MATCHED THEN UPDATE SET *");
        let e = run(&s, &moved).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivUnsupportedFeature,
            "{e}"
        );
        assert_eq!(rows(&s, &keyless, false).unwrap().len(), 2);
        for clauses in [
            // Another partition, another key.
            "ON t.id = s.id WHEN MATCHED THEN UPDATE SET *",
            "ON t.v = s.v WHEN MATCHED THEN UPDATE SET id = 5",
            "ON t.id = s.id WHEN MATCHED THEN DELETE",
            "ON t.id = s.id WHEN MATCHED AND s.p = 'y' THEN DELETE WHEN MATCHED THEN UPDATE SET v = s.v",
            "ON t.id = s.id WHEN NOT MATCHED BY SOURCE THEN DELETE",
        ] {
            let e = run(&s, &format!("{merge} {clauses}")).unwrap_err();
            let class = e.error_class();
            assert_eq!(
                class,
                ErrorClass::KrishivUnsupportedFeature,
                "{clauses}: {e}"
            );
            assert_eq!(rows(&s, &path, true).unwrap(), before, "{clauses}");
        }
    }
}

/// Two rows with one record key, which an `insert` save makes: a statement that changes both is done, one that
/// changes one of them is refused, and so is a MERGE that would put a row in the place of another.
#[test]
fn rows_with_the_same_record_key_are_changed_together_or_not_at_all() {
    let tmp = tempfile::tempdir().unwrap();
    let s = session();
    let insert = ("hoodie.datasource.write.operation", "insert");
    for kind in ["COPY_ON_WRITE", "MERGE_ON_READ"] {
        for ordered in [false, true] {
            let path = tmp.path().join(format!("{kind}_{ordered}"));
            let mut options = vec![insert, ("hoodie.datasource.write.table.type", kind)];
            if ordered {
                options.push(("hoodie.table.ordering.fields", "ts"));
            }
            let first = "SELECT * FROM VALUES (1, 'a', 1L), (2, 'b', 1L) AS v(id, v, ts)";
            save(&s, &path, first, "append", &options).unwrap();
            save(
                &s,
                &path,
                "SELECT 1 AS id, 'a2' AS v, 2L AS ts",
                "append",
                &options,
            )
            .unwrap();
            let before = rows(&s, &path, true).unwrap();
            assert_eq!(before.len(), 3, "{before:?}");
            let t = format!("hudi.`{}`", path.display());
            let merge = |source: &str, clauses: &str| {
                format!(
                    "MERGE INTO {t} t USING (SELECT {source}) s ON t.id = s.id AND t.v = 'b' {clauses}"
                )
            };
            let mut refused = vec![
                format!("DELETE FROM {t} WHERE v = 'a'"),
                format!("UPDATE {t} SET ts = 9 WHERE v = 'a2'"),
                // Key 1 is taken by rows the condition leaves out.
                merge(
                    "1 AS id, 'n' AS v, 5L AS ts",
                    "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *",
                ),
            ];
            if ordered {
                refused.push(merge(
                    "2 AS id, 'n' AS v, 5L AS ts",
                    "AND s.v = 'none' WHEN NOT MATCHED THEN INSERT *",
                ));
            }
            // However the rewrite of an insert-only MERGE is planned.
            for short in [true, false] {
                let conf = "spark.databricks.delta.merge.optimizeInsertOnlyMerge.enabled";
                run(&s, &format!("SET {conf}={short}")).unwrap();
                for sql in &refused {
                    let e = run(&s, sql).map(drop).unwrap_err();
                    let class = e.error_class();
                    assert_eq!(class, ErrorClass::KrishivUnsupportedFeature, "{sql}: {e}");
                    assert_eq!(rows(&s, &path, true).unwrap(), before, "{sql}");
                }
            }
            run(&s, &format!("DELETE FROM {t} WHERE id = 1")).unwrap();
            assert_eq!(count(&s, &path), 1, "{kind} {ordered}");
        }
    }
}

/// Without an ordering column an insert-only MERGE adds its rows, whatever their keys are and however its
/// rewrite is planned: a stored row never goes.
#[test]
fn a_merge_that_only_inserts_adds_rows() {
    let tmp = tempfile::tempdir().unwrap();
    let s = session();
    for kind in ["COPY_ON_WRITE", "MERGE_ON_READ"] {
        for short in [true, false] {
            let conf = "spark.databricks.delta.merge.optimizeInsertOnlyMerge.enabled";
            run(&s, &format!("SET {conf}={short}")).unwrap();
            let path = tmp.path().join(format!("{kind}_{short}"));
            let options = [("hoodie.datasource.write.table.type", kind)];
            let first = "SELECT * FROM VALUES (1, 'a'), (2, 'b') AS v(id, v)";
            save(&s, &path, first, "append", &options).unwrap();
            let t = format!("hudi.`{}`", path.display());
            let sql = format!(
                "MERGE INTO {t} t USING (SELECT * FROM VALUES (2, 'n'), (3, 'n') AS v(id, v)) s \
                 ON t.id = s.id AND t.v = 'none' WHEN NOT MATCHED THEN INSERT *"
            );
            run(&s, &sql).unwrap();
            let batches = run(&s, &format!("SELECT id FROM {t} WHERE v <> 'n'")).unwrap();
            let old: usize = batches.iter().map(arrow_array::RecordBatch::num_rows).sum();
            assert_eq!((old, count(&s, &path)), (2, 4), "{kind} {short}");
        }
    }
}

/// A new key goes in with an ordering column too, and a MERGE that updates and inserts replaces the row that has
/// the key already, as Spark does.
#[test]
fn a_merge_that_also_updates_upserts_a_taken_key() {
    let tmp = tempfile::tempdir().unwrap();
    let s = session();
    for kind in ["COPY_ON_WRITE", "MERGE_ON_READ"] {
        let path = tmp.path().join(kind);
        let options = [
            ("hoodie.datasource.write.table.type", kind),
            ("hoodie.table.ordering.fields", "ts"),
        ];
        let first = "SELECT * FROM VALUES (1, 'a', 1L), (2, 'b', 1L) AS v(id, v, ts)";
        save(&s, &path, first, "append", &options).unwrap();
        let t = format!("hudi.`{}`", path.display());
        run(
            &s,
            &format!(
                "MERGE INTO {t} t USING (SELECT * FROM VALUES (2, 'n', 5L), (3, 'n', 5L) AS v(id, v, ts)) s \
                 ON t.id = s.id AND t.v = 'none' WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
            ),
        )
        .unwrap();
        let batches = run(&s, &format!("SELECT id FROM {t} WHERE v = 'n'")).unwrap();
        let new: usize = batches.iter().map(arrow_array::RecordBatch::num_rows).sum();
        assert_eq!((new, count(&s, &path)), (2, 3), "{kind}");
    }
}

/// A column of the table that has the name of an address column stays what it is.
#[test]
fn a_column_named_as_a_row_address_is_data() {
    let tmp = tempfile::tempdir().unwrap();
    let s = session();
    for (i, name) in [
        "_krishiv_row_file",
        "_krishiv_row_index",
        "__krishiv_row_write",
    ]
    .into_iter()
    .enumerate()
    {
        let path = tmp.path().join(i.to_string());
        let query = format!("SELECT * FROM VALUES (1, 'a'), (2, 'b') AS v(id, {name})");
        save(&s, &path, &query, "append", &[]).unwrap();
        let t = format!("hudi.`{}`", path.display());
        let before = rows(&s, &path, true).unwrap();
        match run(&s, &format!("DELETE FROM {t} WHERE id = 1")) {
            Ok(_) => assert_eq!(rows(&s, &path, true).unwrap(), before[1..]),
            Err(e) => {
                assert_ne!(e.error_class(), ErrorClass::InternalError, "{e}");
                assert_eq!(rows(&s, &path, true).unwrap(), before, "{e}");
            }
        }
    }
}

/// A managed table: its columns with Hudi's own, a second table over the same files, and DROP.
#[test]
fn a_catalog_table_is_the_hudi_table_at_its_location() {
    let tmp = tempfile::tempdir().unwrap();
    let s = session();
    let at = tmp.path().join("t");
    let at = at.display();
    run(
        &s,
        &format!(
            "CREATE TABLE t (id INT, v STRING) USING hudi LOCATION '{at}' TBLPROPERTIES (primaryKey = 'id')"
        ),
    )
    .unwrap();
    // It has columns before its first commit.
    let rows = |sql: &str| -> usize {
        let batches = run(&s, sql).unwrap();
        batches.iter().map(arrow_array::RecordBatch::num_rows).sum()
    };
    assert_eq!(rows("SELECT _hoodie_record_key, id, v FROM t"), 0);
    run(&s, "INSERT INTO t VALUES (1, 'a'), (2, 'b')").unwrap();
    assert_eq!(rows("SELECT _hoodie_record_key, id, v FROM t"), 2);
    // The table that is there gives its columns.
    run(&s, &format!("CREATE TABLE u USING hudi LOCATION '{at}'")).unwrap();
    run(&s, "INSERT INTO u VALUES (3, 'c')").unwrap();
    assert_eq!(rows("SELECT id FROM t"), 3);
    let class = |sql: &str| run(&s, sql).unwrap_err().error_class();
    let refused = ErrorClass::UnsupportedFeatureTableOperation;
    let other = format!("CREATE TABLE w (id STRING) USING hudi LOCATION '{at}'");
    assert_eq!(class(&other), refused);
    assert_eq!(class("ALTER TABLE t ADD COLUMNS (w INT)"), refused);
    run(&s, "DROP TABLE t").unwrap();
    assert_eq!(
        rows("SELECT id FROM u"),
        3,
        "an external table keeps its files"
    );
}

/// A table over the files of a partitioned one, and the files by their path, have its partition columns: an
/// overwrite of some partitions leaves the others alone.
#[test]
fn an_overwrite_through_an_adopted_table_keeps_the_other_partitions() {
    let tmp = tempfile::tempdir().unwrap();
    let s = session();
    // The partition column is not the last one, which a catalog table's would be.
    let partitions = ("hoodie.datasource.write.partitionpath.field", "p");
    let three = "SELECT * FROM VALUES (1, 'x', 'a'), (2, 'y', 'b'), (3, 'z', 'c') AS v(id, p, v)";
    let stored = |path: &Path| -> Vec<String> {
        let sql = format!(
            "SELECT concat_ws('|', id, p, v) AS r FROM hudi.`{}` ORDER BY r",
            path.display()
        );
        let batches = run(&s, &sql).unwrap();
        let text = |b: &arrow_array::RecordBatch| {
            let text = arrow_cast::cast(b.column(0), &arrow_schema::DataType::Utf8).unwrap();
            let text = text.as_string::<i32>().iter();
            text.map(|v| v.unwrap().to_owned()).collect::<Vec<_>>()
        };
        batches.iter().flat_map(text).collect()
    };
    for (i, kind) in ["COPY_ON_WRITE", "MERGE_ON_READ"].into_iter().enumerate() {
        let path = tmp.path().join(kind);
        let options = [partitions, ("hoodie.datasource.write.table.type", kind)];
        save(&s, &path, three, "errorifexists", &options).unwrap();
        let at = path.display();
        let by_path = format!("hudi.`{at}`");
        let adopted = format!("adopted_{i}");
        run(
            &s,
            &format!("CREATE TABLE {adopted} USING hudi LOCATION '{at}'"),
        )
        .unwrap();
        let mut expected = ["1|x|a", "2|y|b", "3|z|c"].map(str::to_owned);
        for (round, target) in [adopted.as_str(), &by_path].into_iter().enumerate() {
            run(&s, "SET spark.sql.sources.partitionOverwriteMode=dynamic").unwrap();
            run(
                &s,
                &format!("INSERT OVERWRITE {target} SELECT 4, 'y', 'dynamic{round}'"),
            )
            .unwrap();
            expected[1] = format!("4|y|dynamic{round}");
            let mut now = expected.to_vec();
            now.sort();
            assert_eq!(stored(&path), now, "{kind} {target}");
            run(&s, "SET spark.sql.sources.partitionOverwriteMode=static").unwrap();
            run(
                &s,
                &format!("INSERT OVERWRITE {target} PARTITION (p = 'x') SELECT 5, 'named{round}'"),
            )
            .unwrap();
            expected[0] = format!("5|x|named{round}");
            let mut now = expected.to_vec();
            now.sort();
            assert_eq!(stored(&path), now, "{kind} {target}");
        }
        // Partition columns that the table does not have are refused, its own are not.
        let declare = |name: &str, by: &str| {
            run(
                &s,
                &format!(
                    "CREATE TABLE {name}_{i} (id INT, p STRING, v STRING) USING hudi PARTITIONED BY ({by}) LOCATION '{at}'"
                ),
            )
        };
        declare("same", "p").unwrap();
        assert_eq!(
            declare("other", "v").unwrap_err().error_class(),
            ErrorClass::UnsupportedFeatureTableOperation
        );
        // The whole table still goes when the overwrite says so.
        run(
            &s,
            &format!("INSERT OVERWRITE {adopted} SELECT 6, 'w', 'd'"),
        )
        .unwrap();
        assert_eq!(stored(&path), ["6|w|d"]);
    }
}

/// Partition columns that a property names are the table's: a dynamic overwrite keeps the other partitions.
#[test]
fn a_table_partitioned_by_a_property_keeps_the_other_partitions() {
    let tmp = tempfile::tempdir().unwrap();
    let s = session();
    run(&s, "SET spark.sql.sources.partitionOverwriteMode=dynamic").unwrap();
    for (i, property) in [
        "hoodie.datasource.write.partitionpath.field",
        "hoodie.table.partition.fields",
    ]
    .into_iter()
    .enumerate()
    {
        let create = |name: &str, by: &str| {
            let at = tmp.path().join(name);
            run(
                &s,
                &format!(
                    "CREATE TABLE {name} (id INT, v STRING, p STRING) USING hudi {by} LOCATION '{}' \
                     TBLPROPERTIES (primaryKey = 'id', '{property}' = 'p')",
                    at.display()
                ),
            )
        };
        let t = format!("t{i}");
        create(&t, "").unwrap();
        run(
            &s,
            &format!("INSERT INTO {t} VALUES (1, 'a', 'x'), (2, 'b', 'y')"),
        )
        .unwrap();
        run(&s, &format!("INSERT OVERWRITE {t} VALUES (3, 'c', 'y')")).unwrap();
        let batches = run(&s, &format!("SELECT id FROM {t} WHERE id IN (1, 3)")).unwrap();
        let kept: usize = batches.iter().map(arrow_array::RecordBatch::num_rows).sum();
        assert_eq!(
            (kept, count(&s, &tmp.path().join(&t))),
            (2, 2),
            "{property}"
        );
        let other = format!("other{i}");
        let e = create(&other, "PARTITIONED BY (v)").unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::UnsupportedFeatureTableOperation,
            "{e}"
        );
        assert!(!tmp.path().join(&other).exists());
        create(&format!("same{i}"), "PARTITIONED BY (p)").unwrap();
    }
}

/// An INSERT through a catalog entry whose table has other columns since: refused, nothing is written.
#[test]
fn an_insert_into_a_table_with_other_columns_by_now_is_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let s = session();
    let path = tmp.path().join("t");
    let at = path.display();
    run(
        &s,
        &format!("CREATE TABLE t (id INT, v INT) USING hudi LOCATION '{at}' TBLPROPERTIES (primaryKey = 'id')"),
    )
    .unwrap();
    run(&s, "INSERT INTO t VALUES (1, 1)").unwrap();
    // Another writer makes the table anew.
    std::fs::remove_dir_all(&path).unwrap();
    save(
        &session(),
        &path,
        "SELECT 1 AS id, 'text' AS v",
        "append",
        &[],
    )
    .unwrap();
    let before = rows(&s, &path, true).unwrap();
    let e = run(&s, "INSERT INTO t VALUES (2, 2)").unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivConcurrentCommit, "{e}");
    assert_eq!(rows(&session(), &path, true).unwrap(), before);
}

/// Columns that differ only in case are two columns: their order counts, and each keeps its own default.
#[test]
fn columns_that_differ_in_case_are_not_confused() {
    let tmp = tempfile::tempdir().unwrap();
    let sensitive = || {
        let s = session();
        run(&s, "SET spark.sql.caseSensitive=true").unwrap();
        s
    };
    let s = sensitive();
    let path = tmp.path().join("t");
    let create = |s: &Session, columns: &str| {
        let at = path.display();
        let sql = format!(
            "CREATE TABLE t ({columns}) USING hudi LOCATION '{at}' TBLPROPERTIES (primaryKey = 'id')"
        );
        run(s, &sql).unwrap();
    };
    let stored = |s: &Session| -> Vec<(i32, i32)> {
        let batches = run(
            s,
            &format!("SELECT a, A FROM hudi.`{}` ORDER BY id", path.display()),
        );
        let batches = batches.unwrap();
        let rows = batches.iter().flat_map(|b| {
            let of = |i: usize| b.column(i).as_primitive::<Int32Type>().values().to_vec();
            of(0).into_iter().zip(of(1))
        });
        rows.collect()
    };
    create(&s, "id INT, a INT DEFAULT 1, A INT DEFAULT 2");
    run(&s, "INSERT INTO t (id) VALUES (1)").unwrap();
    assert_eq!(stored(&s), [(1, 2)]);
    // Another writer makes the table anew, with the two in the other order.
    std::fs::remove_dir_all(&path).unwrap();
    let other = sensitive();
    create(&other, "id INT, A INT, a INT");
    run(&other, "INSERT INTO t VALUES (1, 20, 10)").unwrap();
    let e = run(&s, "INSERT INTO t VALUES (2, 1, 2)").unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivConcurrentCommit, "{e}");
    assert_eq!(stored(&other), [(10, 20)]);
}

/// An UPDATE or MERGE would set `a` with `A`, so neither runs. A DELETE sets nothing.
#[test]
fn a_table_with_columns_that_differ_in_case_is_not_updated() {
    let tmp = tempfile::tempdir().unwrap();
    let at = tmp.path().join("t");
    let at = at.display();
    let s = session();
    run(&s, "SET spark.sql.caseSensitive=true").unwrap();
    let sql = format!(
        "CREATE TABLE t (id INT, a INT, A INT) USING hudi LOCATION '{at}' TBLPROPERTIES (primaryKey = 'id')"
    );
    run(&s, &sql).unwrap();
    run(&s, "INSERT INTO t VALUES (1, 10, 20), (2, 11, 21)").unwrap();
    let stored = || -> Vec<Vec<i32>> {
        let batches = run(&s, "SELECT id, a, A FROM t ORDER BY id").unwrap();
        let rows = batches.iter().flat_map(|b| {
            let of = |r: usize| {
                let columns = b.columns().iter();
                columns
                    .map(|c| c.as_primitive::<Int32Type>().value(r))
                    .collect()
            };
            (0..b.num_rows()).map(of).collect::<Vec<Vec<i32>>>()
        });
        rows.collect()
    };
    let before = stored();
    assert_eq!(before, [[1, 10, 20], [2, 11, 21]]);
    for sql in ["UPDATE t SET A = A + 1", "UPDATE t SET a = 5 WHERE id = 1"] {
        let e = run(&s, sql).unwrap_err();
        let refused = ErrorClass::UnsupportedFeatureTableOperation;
        assert_eq!(e.error_class(), refused, "{sql}: {e}");
        assert!(e.to_string().contains("differ only in case"), "{sql}: {e}");
        assert_eq!(stored(), before, "{sql}");
    }
    // With the setting no MERGE runs at all, and without it the two names are one.
    for sensitive in [true, false] {
        run(&s, &format!("SET spark.sql.caseSensitive={sensitive}")).unwrap();
        for action in [
            "WHEN MATCHED THEN UPDATE SET A = 5",
            "WHEN NOT MATCHED THEN INSERT (id, A) VALUES (k, 5)",
        ] {
            let source = "(SELECT explode(array(1, 3)) AS k)";
            let sql = format!("MERGE INTO t USING {source} s ON t.id = s.k {action}");
            run(&s, &sql).unwrap_err();
            run(&s, "SET spark.sql.caseSensitive=true").unwrap();
            assert_eq!(stored(), before, "{sql}");
            run(&s, &format!("SET spark.sql.caseSensitive={sensitive}")).unwrap();
        }
    }
    run(&s, "SET spark.sql.caseSensitive=true").unwrap();
    run(&s, "DELETE FROM t WHERE A = 20").unwrap();
    assert_eq!(stored(), [[2, 11, 21]]);
}

/// A table at the location has `a` and `A`, and a default is declared for `a` only.
#[test]
fn a_declared_default_is_for_one_of_two_columns_that_differ_in_case() {
    let tmp = tempfile::tempdir().unwrap();
    let at = tmp.path().join("t");
    let at = at.display();
    let sensitive = || {
        let s = session();
        run(&s, "SET spark.sql.caseSensitive=true").unwrap();
        s
    };
    let create = |s: &Session, columns: &str| {
        let sql = format!(
            "CREATE TABLE t ({columns}) USING hudi LOCATION '{at}' TBLPROPERTIES (primaryKey = 'id')"
        );
        run(s, &sql).unwrap();
    };
    create(&sensitive(), "id INT, a INT, A INT");
    let s = sensitive();
    create(&s, "id INT, a INT DEFAULT 1");
    run(&s, "INSERT INTO t (id) VALUES (1)").unwrap();
    let batches = run(&s, "SELECT a, A FROM t").unwrap();
    let rows = batches.iter().flat_map(|b| {
        let of = |i: usize| {
            let values = b.column(i).as_primitive::<Int32Type>();
            values.iter().collect::<Vec<_>>()
        };
        of(0).into_iter().zip(of(1))
    });
    assert_eq!(rows.collect::<Vec<_>>(), [(Some(1), None)]);
}

/// A declaration that fits no single column of the table at the location is refused, not dropped with its default.
#[test]
fn a_declaration_that_could_be_for_two_columns_is_refused() {
    let tmp = tempfile::tempdir().unwrap();
    let create = |s: &Session, at: &str, name: &str, columns: &str, rest: &str| {
        let sql = format!(
            "CREATE TABLE {name} ({columns}) USING hudi {rest} LOCATION '{}' TBLPROPERTIES (primaryKey = 'id')",
            tmp.path().join(at).display()
        );
        run(s, &sql)
    };
    let sensitive = session();
    run(&sensitive, "SET spark.sql.caseSensitive=true").unwrap();
    let part = "PARTITIONED BY (ab)";
    create(&sensitive, "two", "two", "id INT, ab INT, AB INT", "").unwrap();
    create(
        &sensitive,
        "types",
        "types",
        "id INT, ab STRING, AB INT",
        "",
    )
    .unwrap();
    create(&sensitive, "one", "one", "id INT, ab INT", "").unwrap();
    create(&sensitive, "parts", "parts", "id INT, AB INT, ab INT", part).unwrap();
    let by = "PARTITIONED BY (AB)";
    for (at, columns, rest) in [
        ("two", "id INT, Ab INT DEFAULT 1", ""),
        ("types", "id INT, ab INT DEFAULT 1", ""),
        ("one", "id INT, ab INT, AB INT DEFAULT 1", ""),
        ("parts", "id INT, ab INT, AB INT", by),
    ] {
        let e = create(&sensitive, at, "t", columns, rest).expect_err(at);
        assert_eq!(
            e.error_class(),
            ErrorClass::UnsupportedFeatureTableOperation,
            "{at}: {e}"
        );
    }
    // The options of a save name the columns too: `AB` is not the partition column `ab`.
    let (path, row) = (tmp.path().join("parts"), "SELECT 1 AS id, 2 AS AB, 3 AS ab");
    let field = "hoodie.datasource.write.partitionpath.field";
    let key = ("hoodie.datasource.write.recordkey.field", "id");
    let name = ("hoodie.table.name", "parts");
    let e = save(
        &sensitive,
        &path,
        row,
        "append",
        &[name, key, (field, "AB")],
    )
    .unwrap_err();
    assert!(
        e.to_string().contains("hoodie.table.partition.fields"),
        "{e}"
    );
    save(
        &sensitive,
        &path,
        row,
        "append",
        &[name, key, (field, "ab")],
    )
    .unwrap();
    assert!(path.join("ab=3").is_dir() || path.join("3").is_dir());
    let s = session();
    let e = create(&s, "two", "t", "id INT, Ab INT DEFAULT 1", "").unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::UnsupportedFeatureTableOperation,
        "{e}"
    );
    create(&s, "one", "t", "ID INT, Ab INT DEFAULT 1", "").unwrap();
    run(&s, "INSERT INTO t (id) VALUES (1)").unwrap();
    let batches = run(&s, "SELECT ab FROM t").unwrap();
    assert_eq!(batches[0].column(0).as_primitive::<Int32Type>().value(0), 1);
}

/// Spark 4.1.0 with Hudi 1.2.1 read these tables and added a row to each (`KRISHIV_HUDI_KEEP`).
#[test]
fn a_table_with_decimals_takes_every_write() {
    let tmp = tempfile::tempdir().unwrap();
    let folder = std::env::var_os("KRISHIV_HUDI_KEEP")
        .map_or_else(|| tmp.path().to_path_buf(), PathBuf::from);
    let s = session();
    for kind in ["COPY_ON_WRITE", "MERGE_ON_READ"] {
        let path = folder.join(format!("decimals_{kind}"));
        let options = [("hoodie.datasource.write.table.type", kind)];
        let row = |id: i32, v: &str| {
            format!(
                "SELECT {id} AS id, CAST('{v}' AS DECIMAL(19,2)) AS a, CAST('{v}' AS DECIMAL(25,5)) AS b, \
                 CAST('{v}' AS DECIMAL(38,10)) AS c, array(CAST('{v}' AS DECIMAL(20,5))) AS d"
            )
        };
        save(&s, &path, &row(1, "1.5"), "append", &options).unwrap();
        save(&s, &path, &row(2, "2.5"), "append", &options).unwrap();
        let t = format!("hudi.`{}`", path.display());
        for sql in [
            format!("INSERT INTO {t} {}", row(3, "3.5")),
            format!("UPDATE {t} SET b = 7.25 WHERE id = 1"),
            format!(
                "MERGE INTO {t} t USING ({}) s ON t.id = s.id WHEN MATCHED THEN UPDATE SET b = s.b",
                row(2, "8.25")
            ),
            format!("DELETE FROM {t} WHERE id = 3"),
        ] {
            run(&s, &sql).unwrap_or_else(|e| panic!("{kind}: {sql}: {e}"));
        }
        let sql = format!("SELECT CAST(b * 100 AS INT) AS b FROM {t} ORDER BY id");
        let batches = run(&s, &sql).unwrap();
        let b = batches.iter();
        let b = b.flat_map(|b| b.column(0).as_primitive::<Int32Type>().values().to_vec());
        assert_eq!(b.collect::<Vec<_>>(), [725, 825], "{kind}");
    }
}

/// Spark with Hudi 1.2.1 reads the files the library makes of a short decimal, and then fails to write to them.
#[test]
fn a_table_with_short_decimals_is_not_written() {
    let tmp = tempfile::tempdir().unwrap();
    let s = session();
    let refused = |e: &KrishivError| {
        assert_eq!(
            e.error_class(),
            ErrorClass::UnsupportedFeatureTableOperation,
            "{e}"
        );
        assert!(e.to_string().contains("fewer than 19 digits"), "{e}");
    };
    for (n, value) in [
        "CAST(1 AS DECIMAL(5,2))",
        "CAST(1 AS DECIMAL(18,2))",
        "array(CAST(1 AS DECIMAL(10,5)))",
        "map('k', named_struct('f', CAST(1 AS DECIMAL(10,5))))",
    ]
    .iter()
    .enumerate()
    {
        let path = tmp.path().join(n.to_string());
        let rows = format!("SELECT 1 AS id, {value} AS a");
        refused(&save(&s, &path, &rows, "append", &[]).unwrap_err());
        assert!(!path.exists(), "{value}");
    }
    let path = tmp.path().join("t");
    let sql = format!(
        "CREATE TABLE t (id INT, a DECIMAL(5,2)) USING hudi LOCATION '{}'",
        path.display()
    );
    refused(&run(&s, &sql).unwrap_err());
    assert!(!path.exists());
}

/// What a declared column has beside its type stays, and what has no Hudi table or write behind it is refused.
#[test]
fn a_catalog_table_keeps_its_declaration_and_refuses_what_it_cannot_do() {
    let tmp = tempfile::tempdir().unwrap();
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", tmp.path().to_str().unwrap())
        .build()
        .unwrap();
    run(
        &s,
        "CREATE TABLE t (id INT COMMENT 'the key', v VARCHAR(3)) USING hudi TBLPROPERTIES (primaryKey = 'id')",
    )
    .unwrap();
    run(&s, "INSERT INTO t VALUES (1, 'abc')").unwrap();
    let described = run(&s, "DESCRIBE TABLE t").unwrap();
    let text = |b: &arrow_array::RecordBatch, r: usize| -> Vec<String> {
        let columns = b.columns().iter();
        columns
            .map(|c| arrow_cast::display::array_value_to_string(c, r).unwrap())
            .collect()
    };
    let described = described.iter();
    let described = described.flat_map(|b| (0..b.num_rows()).flat_map(move |r| text(b, r)));
    let described = described.collect::<Vec<_>>().join("|");
    assert!(
        described.contains("the key") && described.contains("varchar(3)"),
        "{described}"
    );
    let e = run(&s, "INSERT INTO t VALUES (2, 'abcd')").unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::ExceedLimitLength, "{e}");
    let refused = ErrorClass::UnsupportedFeatureTableOperation;
    let merge = "MERGE INTO t USING (SELECT 1 AS id, 'x' AS v) s ON t.id = s.id";
    for sql in [
        "CREATE TABLE l LIKE t".to_owned(),
        format!("{merge} WHEN MATCHED THEN UPDATE SET _hoodie_record_key = 'z'"),
        format!("{merge} WHEN NOT MATCHED THEN INSERT (id, _hoodie_commit_time) VALUES (1, 'z')"),
    ] {
        let e = run(&s, &sql).unwrap_err();
        assert_eq!(e.error_class(), refused, "{sql}: {e}");
    }
    run(&s, "SELECT * FROM l").unwrap_err();
    // A table from a query is a write, which the session's key does not guard.
    run(&s, "SET krishiv.write.idempotencyKey=k1").unwrap();
    let e = run(&s, "CREATE TABLE c USING hudi AS SELECT 1 AS id").unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivUnsupportedFeature,
        "{e}"
    );
    assert!(!tmp.path().join("c").join(".hoodie").exists());
}

#[test]
fn a_managed_table_does_not_adopt_what_is_at_its_location() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("warehouse");
    std::fs::create_dir_all(dir.join("t")).unwrap();
    let s = Session::builder()
        .config("spark.sql.warehouse.dir", dir.to_str().unwrap())
        .build()
        .unwrap();
    let e = run(&s, "CREATE TABLE t (id INT) USING hudi").unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::LocationAlreadyExists);
    assert!(dir.join("t").exists(), "what was there stays");
}

/// Compaction merges the log files, keeps the rows, and has nothing to do the second time.
#[test]
fn a_call_compacts_the_log_files() {
    let tmp = tempfile::tempdir().unwrap();
    let s = session();
    let path = tmp.path().join("t");
    let at = path.display();
    run(
        &s,
        &format!(
            "CREATE TABLE t (id INT, v STRING) USING hudi LOCATION '{at}' TBLPROPERTIES (type = 'mor', primaryKey = 'id')"
        ),
    )
    .unwrap();
    run(&s, "INSERT INTO t VALUES (1, 'a'), (2, 'b')").unwrap();
    run(&s, "UPDATE t SET v = 'c' WHERE id = 1").unwrap();
    let before = rows(&s, &path, true).unwrap();
    let base_only = || {
        let read = s
            .read()
            .format("hudi")
            .option("hoodie.datasource.query.type", "read_optimized");
        let frame = read
            .load([path.to_string_lossy()])
            .filter(col("v").eq(lit("c")));
        let batches = block_on(frame.collect()).unwrap();
        batches
            .iter()
            .map(arrow_array::RecordBatch::num_rows)
            .sum::<usize>()
    };
    assert_eq!(base_only(), 0, "the update is in a log file");
    let call = |target: &str| {
        let sql = format!("CALL run_compaction(op => 'run', {target})");
        let batches = run(&s, &sql).unwrap();
        batches
            .iter()
            .map(arrow_array::RecordBatch::num_rows)
            .sum::<usize>()
    };
    let compacted = run(&s, "CALL run_compaction(op => 'run', table => 't')").unwrap();
    let [row] = compacted.as_slice() else {
        panic!("one batch: {compacted:?}");
    };
    assert_eq!(row.num_rows(), 1);
    let column = |name| row.column_by_name(name).unwrap();
    let text = |name| arrow_cast::cast(column(name), &arrow_schema::DataType::Utf8).unwrap();
    assert!(!text("timestamp").as_string::<i32>().value(0).is_empty());
    assert_eq!(
        column("operation_size")
            .as_primitive::<Int32Type>()
            .value(0),
        1
    );
    assert_eq!(text("state").as_string::<i32>().value(0), "COMPLETED");
    assert_eq!(base_only(), 1);
    assert_eq!(rows(&s, &path, true).unwrap(), before);
    assert_eq!(call(&format!("path => '{at}'")), 0);
    let refused = run(&s, "CALL run_compaction(op => 'schedule', table => 't')");
    assert_eq!(
        refused.unwrap_err().error_class(),
        ErrorClass::KrishivUnsupportedFeature
    );
}
