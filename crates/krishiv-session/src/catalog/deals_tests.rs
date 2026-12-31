// SPDX-License-Identifier: Apache-2.0
//! Lake tables shared by the tasks of a stage ([`super::deals`]): the tasks of a Delta path read,
//! a Delta session table and a declared catalog's Delta table give together the rows of the
//! query; builds and subqueries over them are read whole. (The refusal of vended credentials is
//! in `declared_tests.rs`, the Iceberg scan's deal in the Iceberg crate.)
#![cfg(feature = "delta")]

use std::sync::{Arc, Mutex};

use krishiv_common::error::KrishivError;
use krishiv_exec::physical::{ScanSplits, TaskSpec};
use krishiv_exec::planner::TableProvider;
use krishiv_plan::TableVersion;
use krishiv_plan::analyzer::{BoxFuture, NameForm, TableColumn, TableIdent, TableKind, TableMeta};
use krishiv_types::DataType;

use super::*;
use crate::catalog_decl::{CatalogDecl, CatalogType, DeclMode};
use crate::catalog_registry::{
    CallerCatalog, CatalogCaller, CatalogDeps, CatalogFactory, CatalogSetup, DeclaredTable,
    LoadedDeclared, ScanInputs,
};
use crate::{EngineRuntime, Session};

fn rt() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn run(rt: &tokio::runtime::Runtime, s: &Session, sql: &str) -> Vec<String> {
    lines(
        &rt.block_on(async { s.sql(sql).await?.collect().await })
            .unwrap(),
    )
}

/// One line per row, sorted.
fn lines(batches: &[arrow_array::RecordBatch]) -> Vec<String> {
    let mut out = Vec::new();
    for b in batches {
        for r in 0..b.num_rows() {
            let cells: Vec<String> = b
                .columns()
                .iter()
                .map(|c| arrow_cast::display::array_value_to_string(c, r).unwrap())
                .collect();
            out.push(cells.join("|"));
        }
    }
    out.sort();
    out
}

/// The rows of `sql` run as `tasks` tasks (each run twice, as a retry is), or the refusal of the
/// deal, with how many files each task was dealt.
fn tasks_of(
    rt: &tokio::runtime::Runtime,
    s: &Session,
    sql: &str,
    tasks: usize,
) -> Result<(Vec<String>, Vec<usize>), KrishivError> {
    let df = rt.block_on(s.sql(sql))?;
    let analysis = rt.block_on(df.analysis())?;
    let (_, physical) = rt.block_on(s.physical(&analysis.analyzed, &analysis.env))?;
    let specs = analysis.env.catalog.task_specs(&physical, tasks, 2)?;
    let mut batches = Vec::new();
    for spec in &specs {
        let out = rt.block_on(s.run_task(&physical, &analysis.env, spec))?;
        let again = rt.block_on(s.run_task(&physical, &analysis.env, spec))?;
        assert_eq!(lines(&out), lines(&again), "{sql}: a task run again");
        batches.extend(out);
    }
    Ok((lines(&batches), specs.iter().map(files_dealt).collect()))
}

fn files_dealt(spec: &TaskSpec) -> usize {
    spec.scans
        .values()
        .map(|s| match s {
            ScanSplits::Files { partitions, .. } => partitions.iter().map(|p| p.splits.len()).sum(),
            _ => 0,
        })
        .sum()
}

/// The tasks give together what the query gives.
fn check(rt: &tokio::runtime::Runtime, s: &Session, sql: &str) -> Vec<Vec<usize>> {
    let whole = run(rt, s, sql);
    assert!(!whole.is_empty(), "{sql}");
    [1, 3, 8]
        .into_iter()
        .map(|tasks| {
            let (rows, dealt) =
                tasks_of(rt, s, sql, tasks).unwrap_or_else(|e| panic!("{sql}, {tasks}: {e}"));
            assert_eq!(rows, whole, "{sql}, {tasks} tasks");
            dealt
        })
        .collect()
}

/// A Delta table of three files, ids 0 to 5, at `dir`: version 0 creates it, 1 to 3 append.
fn delta_at(rt: &tokio::runtime::Runtime, s: &Session, dir: &std::path::Path) -> String {
    let path = dir.join("d").to_string_lossy().into_owned();
    run(
        rt,
        s,
        &format!("CREATE TABLE d (id INT) USING delta LOCATION '{path}'"),
    );
    for i in [0, 2, 4] {
        run(
            rt,
            s,
            &format!(
                "INSERT INTO d SELECT /*+ COALESCE(1) */ * FROM VALUES ({i}), ({}) AS v(id)",
                i + 1
            ),
        );
    }
    path
}

#[test]
fn the_tasks_of_a_delta_table_give_its_rows_together() {
    let (rt, tmp) = (rt(), tempfile::tempdir().unwrap());
    let s = Session::new().unwrap();
    let path = delta_at(&rt, &s, tmp.path());
    for table in ["d".to_owned(), format!("delta.`{path}`")] {
        for sql in [
            format!("SELECT id FROM {table}"),
            format!("SELECT id FROM {table} WHERE id > 2"),
        ] {
            let dealt = check(&rt, &s, &sql);
            let files: usize = dealt[0].iter().sum();
            assert!(files >= 3, "{sql}: {dealt:?}");
            // Every file once, no task with all of them.
            for tasks in &dealt[1..] {
                assert_eq!(tasks.iter().sum::<usize>(), files, "{sql}: {dealt:?}");
                assert!(tasks.iter().all(|n| *n < files), "{sql}: {dealt:?}");
            }
        }
    }
    // One table at two versions: each scan is dealt the files of its own.
    check(
        &rt,
        &s,
        "SELECT id FROM d VERSION AS OF 1 UNION ALL SELECT id FROM d",
    );
}

/// A build side and a subquery read the whole table in every task.
#[test]
fn a_delta_build_side_or_subquery_is_read_whole() {
    let (rt, tmp) = (rt(), tempfile::tempdir().unwrap());
    let s = Session::new().unwrap();
    delta_at(&rt, &s, tmp.path());
    let probe = tmp.path().join("p").to_string_lossy().into_owned();
    run(
        &rt,
        &s,
        &format!("CREATE TABLE p (id INT) USING delta LOCATION '{probe}'"),
    );
    for i in [1, 3, 5] {
        run(&rt, &s, &format!("INSERT INTO p VALUES ({i})"));
    }
    check(
        &rt,
        &s,
        "SELECT /*+ BROADCAST(d) */ p.id FROM p JOIN d ON p.id = d.id",
    );
    check(
        &rt,
        &s,
        "SELECT id FROM p WHERE id > (SELECT max(id) - 3 FROM d)",
    );
}

/// A change feed has no deal, so a union with one needs a stage of one task.
#[test]
fn a_union_with_a_scan_without_a_deal_needs_one_task() {
    let (rt, tmp) = (rt(), tempfile::tempdir().unwrap());
    let s = Session::new().unwrap();
    let path = tmp.path().join("f").to_string_lossy().into_owned();
    run(
        &rt,
        &s,
        &format!(
            "CREATE TABLE f (id INT) USING delta LOCATION '{path}' \
             TBLPROPERTIES (delta.enableChangeDataFeed = true)"
        ),
    );
    run(&rt, &s, "INSERT INTO f VALUES (1), (2)");
    let sql = "SELECT id FROM f UNION ALL SELECT id FROM table_changes('f', 0)";
    let (rows, _) = tasks_of(&rt, &s, sql, 1).unwrap();
    assert_eq!(rows, ["1", "1", "2", "2"]);
    let e = tasks_of(&rt, &s, sql, 3).unwrap_err();
    assert!(e.to_string().contains("a scan without splits"), "{e}");
}

/// A catalog whose `db.t (id INT)` opens as the provider it holds.
#[derive(Debug, Default)]
struct Lake(Arc<Mutex<Option<Arc<dyn TableProvider>>>>);

#[derive(Debug)]
struct Opened(Arc<dyn TableProvider>);

impl DeclaredTable for Opened {
    fn open(
        self: Arc<Self>,
        _inputs: ScanInputs,
    ) -> BoxFuture<'static, Result<Arc<dyn TableProvider>, KrishivError>> {
        Box::pin(async move { Ok(Arc::clone(&self.0)) })
    }
}

impl CallerCatalog for Lake {
    fn epoch(&self) -> u64 {
        0
    }

    fn load_table<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        version: Option<TableVersion>,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        Box::pin(async move {
            Ok(self
                .load_declared(caller, id, version, form)
                .await?
                .map(|l| l.meta))
        })
    }

    fn load_declared<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        id: &'a TableIdent,
        _version: Option<TableVersion>,
        _form: NameForm,
    ) -> BoxFuture<'a, Result<Option<LoadedDeclared>, KrishivError>> {
        let provider = self.0.lock().unwrap().clone();
        Box::pin(async move {
            let Some(provider) = provider.filter(|_| id.namespace == ["db"] && id.name == "t")
            else {
                return Ok(None);
            };
            let meta = TableMeta {
                ident: TableIdent {
                    catalog: "lake".to_owned(),
                    namespace: id.namespace.clone(),
                    name: id.name.clone(),
                },
                columns: vec![TableColumn::new("id", DataType::Integer, true)],
                version: Some(TableVersion(3)),
                kind: TableKind::Table,
                file_metadata: Default::default(),
                column_comments: Default::default(),
            };
            Ok(Some(LoadedDeclared::new(
                meta,
                Some(Arc::new(Opened(provider))),
            )))
        })
    }

    fn refresh<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        _id: &'a TableIdent,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async { Ok(false) })
    }
}

#[derive(Debug)]
struct Factory(Arc<Lake>);

impl CatalogFactory for Factory {
    fn kind(&self) -> CatalogType {
        CatalogType::Memory
    }

    fn build(
        &self,
        _decl: &CatalogDecl,
        _deps: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        Ok(Arc::clone(&self.0) as Arc<dyn CallerCatalog>)
    }
}

/// A declared table whose scan deals (here a Delta table's): dealt under `allowed-prefixes`,
/// refused under `vended` although it could be.
#[test]
fn the_tasks_of_a_declared_table_share_its_own_deal() {
    let (rt, tmp) = (rt(), tempfile::tempdir().unwrap());
    for storage in ["allowed-prefixes", "vended"] {
        let lake = Arc::new(Lake::default());
        let setup = CatalogSetup::new(DeclMode::Embedded)
            .factory(Arc::new(Factory(Arc::clone(&lake))))
            .setting("krishiv.catalog.lake.type", "memory")
            .setting("krishiv.catalog.lake.storage", storage);
        let runtime = EngineRuntime::builder().catalogs(setup).build().unwrap();
        let s = Session::builder().runtime(runtime).build().unwrap();
        delta_at(&rt, &s, &tmp.path().join(storage));
        // The Delta table as another query opened it.
        let df = rt.block_on(s.sql("SELECT id FROM d")).unwrap();
        let analysis = rt.block_on(df.analysis()).unwrap();
        let (_, physical) = rt
            .block_on(s.physical(&analysis.analyzed, &analysis.env))
            .unwrap();
        let scan = streaming_scans(physical.root())[0].scan.clone();
        *lake.0.lock().unwrap() = Some(analysis.env.catalog.provider(&scan).unwrap());

        let sql = "SELECT id FROM lake.db.t WHERE id <> 3";
        if storage == "vended" {
            assert_eq!(run(&rt, &s, sql).len(), 5);
            for tasks in [1, 3] {
                let e = tasks_of(&rt, &s, sql, tasks).unwrap_err();
                assert!(e.to_string().contains("vended credentials"), "{e}");
            }
        } else {
            let dealt = check(&rt, &s, sql);
            assert!(dealt[1].iter().filter(|n| **n > 0).count() > 1, "{dealt:?}");
        }
    }
}
