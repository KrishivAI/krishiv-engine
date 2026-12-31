// SPDX-License-Identifier: Apache-2.0
//! The derived names of Python data source loads: who holds them, what users cannot do to them, and
//! what is cached over them (design P3-T040 part 2 §5.2).

use std::sync::atomic::{AtomicUsize, Ordering};

use arrow_array::cast::AsArray as _;
use arrow_array::{Int32Array, RecordBatch, types::Int64Type};
use arrow_schema::{DataType, Field, Schema};

use super::*;
use crate::memory_table::BatchSource;
use krishiv_plan::analyzer::Securable;

/// A source of the rows `0..rows` that counts its reads.
struct Counted {
    rows: i32,
    reads: Arc<AtomicUsize>,
}

impl Counted {
    fn new(rows: i32) -> Self {
        Self {
            rows,
            reads: Arc::default(),
        }
    }

    fn reads(&self) -> usize {
        self.reads.load(Ordering::SeqCst)
    }

    fn put(&self, session: &Session, name: &str) -> SourceGuard {
        let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
        let (s, reads, rows) = (Arc::clone(&schema), Arc::clone(&self.reads), self.rows);
        let source: BatchSource = Arc::new(move || {
            reads.fetch_add(1, Ordering::SeqCst);
            let keys = Arc::new(Int32Array::from((0..rows).collect::<Vec<_>>()));
            Ok(vec![
                RecordBatch::try_new(Arc::clone(&s), vec![keys]).unwrap(),
            ])
        });
        session
            .put_source_provider(name, "demo", schema, source, None)
            .unwrap()
    }
}

fn load(n: u64) -> String {
    identity("demo", b"v1").table_name(SourceLoad::Counter(n))
}

fn identity<'a>(registration: &'a str, class_digest: &'a [u8]) -> PythonSourceIdentity<'a> {
    PythonSourceIdentity {
        registration,
        class_digest,
        options: &[],
        user_schema: None,
    }
}

async fn rows(session: &Session, name: &str) -> u64 {
    session.table(name).count().await.unwrap()
}

async fn class_of(session: &Session, sql: &str) -> String {
    let done = match session.sql(sql).await {
        Ok(frame) => frame.collect().await.map(drop),
        Err(e) => Err(e),
    };
    done.map_or_else(
        |e| e.error_class().name().to_owned(),
        |()| "none".to_owned(),
    )
}

#[test]
fn a_name_follows_what_was_loaded_and_shows_no_option() {
    let options = |v: &str| {
        vec![
            ("b".to_owned(), v.to_owned()),
            ("a".to_owned(), "1".to_owned()),
        ]
    };
    let (secret, other) = (options("hunter2"), options("hunter3"));
    let mut swapped = secret.clone();
    swapped.reverse();
    let of = |options, user_schema| {
        PythonSourceIdentity {
            options,
            user_schema,
            ..identity("Demo", b"v1")
        }
        .table_name(SourceLoad::Plan(7))
    };
    let name = of(&secret, None);
    assert!(is_python_source_name(&name) && is_python_source_name(&name.to_uppercase()));
    assert!(!name.contains("hunter2"));
    assert_eq!(name, of(&swapped, None), "the options' order is no part");
    assert_ne!(name, of(&other, None));
    assert_ne!(name, of(&secret, Some("k INT")));
    assert_ne!(of(&[], None), of(&[], Some("")));
    let demo = identity("demo", b"v1");
    assert_eq!(
        of(&[], None),
        demo.table_name(SourceLoad::Plan(7)),
        "a registration is found in any letter case"
    );
    assert_ne!(
        demo.table_name(SourceLoad::Plan(7)),
        demo.table_name(SourceLoad::Counter(7))
    );
    let reregistered = identity("demo", b"v2").table_name(SourceLoad::Plan(7));
    assert_ne!(demo.table_name(SourceLoad::Plan(7)), reregistered);
}

#[tokio::test]
async fn the_first_holder_puts_the_table_and_the_last_removes_it() {
    let session = Session::new().unwrap();
    let before = session.state.catalog.entry_count();
    let (first, second) = (Counted::new(3), Counted::new(9));
    let a = first.put(&session, &load(1));
    let b = second.put(&session, &load(1));
    assert_eq!(rows(&session, &load(1)).await, 3);
    drop(a);
    assert_eq!(rows(&session, &load(1)).await, 3, "b still holds it");
    assert_eq!(second.reads(), 0);
    drop(b);
    assert_eq!(session.state.catalog.entry_count(), before);
    assert_eq!(session.state.catalog.sources_held(), 0);
    let error = session.table(&load(1)).count().await.unwrap_err();
    assert_eq!(error.error_class().name(), "TABLE_OR_VIEW_NOT_FOUND");
}

#[test]
fn many_loads_keep_no_state() {
    let session = Session::new().unwrap();
    let before = session.state.catalog.entry_count();
    let source = Counted::new(1);
    for n in 0..10_000 {
        drop(source.put(&session, &load(n)));
    }
    assert_eq!(session.state.catalog.entry_count(), before);
    assert_eq!(session.state.catalog.sources_held(), 0);
}

#[test]
fn provider_count_and_catalog_move_together() {
    let session = Session::new().unwrap();
    std::thread::scope(|scope| {
        for _ in 0..2 {
            scope.spawn(|| {
                let source = Counted::new(1);
                for _ in 0..10_000 {
                    let _guard = source.put(&session, &load(1));
                    assert!(session.state.catalog.get(&load(1), true).is_some());
                }
            });
        }
    });
    assert_eq!(session.state.catalog.sources_held(), 0);
    assert!(session.state.catalog.get(&load(1), true).is_none());
}

#[tokio::test]
async fn derived_names_are_reserved() {
    let session = Session::new().unwrap();
    let source = Counted::new(3);
    let name = load(1);
    let _guard = source.put(&session, &name);
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
    let reserved = "KRISHIV_RESERVED_TEMP_VIEW_NAME";

    let refused = session
        .register_batches(&name, Arc::clone(&schema), Vec::new())
        .unwrap_err();
    assert_eq!(refused.error_class().name(), reserved);
    assert!(
        refused.to_string().contains("`__krishiv_pysrc_`"),
        "{refused}"
    );
    let empty: BatchSource = Arc::new(|| Ok(Vec::new()));
    let refused = session
        .register_batch_source(&name, "demo", schema, empty)
        .unwrap_err();
    assert_eq!(refused.error_class().name(), reserved);
    let frame = session.sql("SELECT 1 AS k").await.unwrap();
    let refused = frame.create_or_replace_temp_view(&name).await.unwrap_err();
    assert_eq!(refused.error_class().name(), reserved);
    for sql in [
        format!("CREATE OR REPLACE TEMPORARY VIEW {name} AS SELECT 1 AS k"),
        format!("CREATE OR REPLACE TEMPORARY VIEW {name} USING parquet OPTIONS (path '/none')"),
    ] {
        assert_eq!(class_of(&session, &sql).await, reserved, "{sql}");
    }
    frame.create_or_replace_temp_view("v").await.unwrap();
    let sql = format!("ALTER VIEW v RENAME TO {}", load(2));
    assert_eq!(class_of(&session, &sql).await, reserved);

    assert!(!session.drop_temp_view(&name));
    for sql in [
        format!("DROP VIEW {name}"),
        format!("DROP TABLE {name}"),
        format!("ALTER VIEW {name} RENAME TO mine"),
    ] {
        assert_eq!(
            class_of(&session, &sql).await,
            "TABLE_OR_VIEW_NOT_FOUND",
            "{sql}"
        );
    }
    assert_eq!(session.temp_table_names(), ["v"]);
    assert_eq!(rows(&session, &name).await, 3, "the load still reads");
}

/// A stored view or table of a load's derived name shadows nothing: the load still reads its source and no
/// result of it is kept, and a `DROP TABLE` of the name drops the stored table alone, after an analysis that
/// lists the directory the run deletes (design §5.2).
#[tokio::test]
async fn a_stored_relation_of_a_derived_name_leaves_the_load_alone() {
    let name = load(1);
    for create in [
        format!("CREATE VIEW {name} AS SELECT 9 AS k"),
        format!("CREATE TABLE {name} (k INT) USING parquet"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        let session = Session::builder()
            .config("spark.sql.warehouse.dir", dir.path().to_str().unwrap())
            .config("krishiv.resultCache.enabled", "true")
            .build()
            .unwrap();
        session.sql(&create).await.unwrap().collect().await.unwrap();
        let source = Counted::new(3);
        let _guard = source.put(&session, &name);
        for read in 1..=2 {
            assert_eq!(rows(&session, &name).await, 3, "{create}");
            assert_eq!(source.reads(), read, "not result-cached: {create}");
        }
        if create.starts_with("CREATE VIEW") {
            continue;
        }
        let drop_it = format!("DROP TABLE {name}");
        let listed = session.analyze(&drop_it).await.unwrap();
        let deleted: Vec<String> = listed
            .info
            .securables
            .iter()
            .filter(|u| matches!(u.securable, Securable::Path(_)))
            .map(|u| format!("{} {}", u.privilege, u.securable))
            .collect();
        assert_eq!(deleted.len(), 1, "{deleted:?}");
        assert_eq!(
            deleted[0],
            format!("MODIFY path 'file:{}'", dir.path().join(&name).display()),
            "the directory the drop deletes"
        );
        assert_eq!(class_of(&session, &drop_it).await, "none");
        assert!(!dir.path().join(&name).exists(), "the stored table is gone");
        assert_eq!(
            class_of(&session, &drop_it).await,
            "TABLE_OR_VIEW_NOT_FOUND"
        );
        assert_eq!(session.state.catalog.sources_held(), 1);
        assert_eq!(rows(&session, &name).await, 3, "the load still reads");
    }
}

#[tokio::test]
async fn one_load_is_cached_once_and_outlives_its_holder() {
    let session = Session::new().unwrap();
    let source = Counted::new(3);
    let guard = source.put(&session, &load(1));
    let _ = session.table(&load(1)).cache();
    assert_eq!(rows(&session, &load(1)).await, 3);
    assert_eq!(source.reads(), 1);
    drop(guard);
    // The next request of the same DataFrame puts the table again and finds the cached rows.
    let guard = source.put(&session, &load(1));
    assert_eq!(rows(&session, &load(1)).await, 3);
    assert_eq!(source.reads(), 1, "served from the cache");
    // Another load of the same source reads again.
    let other = source.put(&session, &load(2));
    assert_eq!(rows(&session, &load(2)).await, 3);
    assert_eq!(source.reads(), 2);
    session.clear_cache();
    assert_eq!(rows(&session, &load(1)).await, 3);
    assert_eq!(source.reads(), 3);
    drop((guard, other));
}

#[tokio::test]
async fn a_view_keeps_its_source_and_a_clone_gets_no_derived_name() {
    let session = Session::new().unwrap();
    let source = Counted::new(3);
    let before = session.state.catalog.entry_count();
    let guard = source.put(&session, &load(1));
    let view = session.table(&load(1));
    view.create_or_replace_temp_view("v").await.unwrap();
    let clone = session.clone_session().unwrap();
    assert!(clone.state.catalog.get(&load(1), true).is_none());
    drop(guard);
    for s in [&session, &clone] {
        let batches = s.sql("SELECT count(*) FROM v").await.unwrap();
        let batches = batches.collect().await.unwrap();
        let count = batches[0].column(0).as_primitive::<Int64Type>().value(0);
        assert_eq!(count, 3);
    }
    session.sql("DROP VIEW v").await.unwrap();
    assert_eq!(session.state.catalog.entry_count(), before);
    assert_eq!(rows(&clone, "v").await, 3);
}

#[test]
fn only_a_derived_name_is_held() {
    let session = Session::new().unwrap();
    let schema = Arc::new(Schema::empty());
    let empty: BatchSource = Arc::new(|| Ok(Vec::new()));
    let refused = session
        .put_source_provider("t", "demo", schema, empty, None)
        .unwrap_err();
    assert_eq!(refused.error_class().name(), "INTERNAL_ERROR");
}

/// A source whose closure owns the guard of another derived name: dropping the outer guard drops the closure,
/// hence the inner guard, from inside the removal of the outer entry. It used to wait on its own lock.
#[test]
fn dropping_a_source_that_owns_another_sources_guard_does_not_deadlock() {
    let session = Session::builder().build().unwrap();
    let inner = Counted::new(1).put(&session, &load(2));
    let schema = Arc::new(Schema::new(vec![Field::new("k", DataType::Int32, true)]));
    let source: BatchSource = Arc::new(move || {
        let _owned = &inner;
        Ok(Vec::new())
    });
    let outer = session
        .put_source_provider(&load(1), "outer", schema, source, None)
        .unwrap();
    assert_eq!(session.state.catalog.sources_held(), 2);
    let (done, finished) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        drop(outer);
        let _ = done.send(());
    });
    finished
        .recv_timeout(std::time::Duration::from_secs(30))
        .expect("the drop of the outer guard finished");
    assert_eq!(session.state.catalog.sources_held(), 0);
}
