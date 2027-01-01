// SPDX-License-Identifier: Apache-2.0
//! `migrate` against a session catalog of file tables: the Spark + Iceberg 1.12.0 goldens
//! (`tests/fixtures/iceberg-1.12.0/snapshot-migrate/`) replayed as `snapshot_golden_tests.rs` replays `snapshot`'s, and
//! what a call leaves when its commit fails, has no answer, or is dropped.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use iceberg::spec::TableMetadata;
use iceberg::{TableRequirement, TableUpdate};
use krishiv_common::error::{ErrorClass, InternalError, KrishivError};
use krishiv_plan::analyzer::BoxFuture;
use krishiv_plan::procedure::ProcedureSource;
use serde_json::{Map, Value, json};
use tokio::sync::Notify;

use super::add_files_golden_tests::{arguments, fixtures, result_rows};
use super::commit::{CommitOutcome, CommitTable};
use super::maintenance::migrate::{BackUp, BackedUp, MigrateTables};
use super::maintenance::snapshot::NewTable;
use super::maintenance::{ProcedureTables, SiblingLocations, procedure};
use super::procedure_golden_tests::{Hadoop, copy_dir, real};
use super::snapshot_golden_tests::{Staging, compare_table, context, expected_error, source};
use super::table::IcebergTable;

/// A failure of the catalog itself.
fn internal(message: &str) -> KrishivError {
    KrishivError::from(InternalError {
        message: message.to_owned(),
    })
}

/// The folder of the tables whose location the catalog chooses.
const MANAGED: &str = "file:/wh/spark/";

/// The file tables of the session catalog by lower-case name, and what was done to them.
#[derive(Debug)]
struct Entries {
    root: PathBuf,
    tables: Mutex<BTreeMap<String, ProcedureSource>>,
    /// Restoring and dropping a backup fail.
    broken: AtomicBool,
    restores: AtomicUsize,
    restored: Notify,
}

impl Entries {
    fn names(&self) -> Vec<String> {
        self.tables.lock().unwrap().keys().cloned().collect()
    }

    fn get(&self, name: &str) -> Option<ProcedureSource> {
        self.tables.lock().unwrap().get(name).cloned()
    }

    /// Moves a managed table's files to the folder of `name`.
    fn moved(&self, mut table: ProcedureSource, name: &str) -> ProcedureSource {
        if !table.location.starts_with(MANAGED) {
            return table;
        }
        let to = format!("{MANAGED}{name}");
        let (old, new) = (real(&self.root, &table.location), real(&self.root, &to));
        // The old folder may hold a failed call's metadata: the entries move, not the folder.
        std::fs::create_dir_all(&new).unwrap();
        for entry in std::fs::read_dir(&old).unwrap() {
            let entry = entry.unwrap();
            std::fs::rename(entry.path(), new.join(entry.file_name())).unwrap();
        }
        std::fs::remove_dir(&old).unwrap();
        for (_, folder) in &mut table.partitions {
            *folder = folder.replacen(&table.location, &to, 1);
        }
        table.location = to;
        table
    }
}

/// A backup of `src`.
#[derive(Debug)]
struct Backup {
    entries: Arc<Entries>,
    name: String,
    table: ProcedureSource,
}

impl BackedUp for Backup {
    fn source(&self) -> &ProcedureSource {
        &self.table
    }

    fn restore(&self) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(async {
            self.entries.restores.fetch_add(1, Ordering::SeqCst);
            if self.entries.broken.load(Ordering::SeqCst) {
                return Err(internal("the catalog is away"));
            }
            let table = self.entries.moved(self.table.clone(), "src");
            let mut tables = self.entries.tables.lock().unwrap();
            assert!(!tables.contains_key("src"), "a table has the old name");
            tables.remove(&self.name).expect("the backup");
            tables.insert("src".to_owned(), table);
            self.entries.restored.notify_one();
            Ok(())
        })
    }

    fn drop_entry(&self) -> BoxFuture<'_, Result<(), KrishivError>> {
        Box::pin(async {
            if self.entries.broken.load(Ordering::SeqCst) {
                return Err(internal("the catalog is away"));
            }
            self.entries.tables.lock().unwrap().remove(&self.name);
            Ok(())
        })
    }
}

#[derive(Debug)]
struct Renames(Arc<Entries>);

impl MigrateTables for Renames {
    fn back_up<'a>(
        &'a self,
        _source: &'a ProcedureSource,
        backup: &'a str,
    ) -> BoxFuture<'a, Result<BackUp, KrishivError>> {
        Box::pin(async move {
            let name = backup.to_lowercase();
            let mut tables = self.0.tables.lock().unwrap();
            if tables.contains_key(&name) {
                return Ok(BackUp::Exists);
            }
            let Some(table) = tables.remove("src") else {
                return Ok(BackUp::Missing);
            };
            let table = self.0.moved(table, &name);
            tables.insert(name.clone(), table.clone());
            Ok(BackUp::Done(Arc::new(Backup {
                entries: Arc::clone(&self.0),
                name,
                table,
            })))
        })
    }
}

/// What the catalog of the new table does with a call.
#[derive(Debug, Clone, Copy, PartialEq)]
enum Answer {
    /// Applies the commit.
    Applies,
    /// Applies the commit, but the answer is lost.
    Lost,
    /// No answer, and the commit is not applied as far as anyone sees.
    Unknown,
    Refused,
    Conflict,
    /// The table's metadata cannot be loaded.
    NoLoad,
    /// Loading never ends.
    LoadHangs,
    /// The commit never ends.
    CommitHangs,
}

struct Answers {
    table: Arc<Hadoop>,
    answer: Answer,
    reached: Arc<Notify>,
}

#[async_trait]
impl CommitTable for Answers {
    fn name(&self) -> String {
        self.table.name()
    }

    async fn commit(
        &self,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> CommitOutcome {
        match self.answer {
            Answer::Lost => {
                self.table.commit(requirements, updates).await;
                CommitOutcome::Unknown("the connection was closed".to_owned())
            }
            Answer::Unknown => CommitOutcome::Unknown("the connection was closed".to_owned()),
            Answer::Refused => CommitOutcome::Refused {
                class: "NOT_TODAY".to_owned(),
                status: 400,
            },
            Answer::Conflict => CommitOutcome::Conflict {
                stale: false,
                class: None,
            },
            Answer::CommitHangs => {
                self.reached.notify_one();
                std::future::pending().await
            }
            _ => self.table.commit(requirements, updates).await,
        }
    }

    async fn load(&self, all_snapshots: bool) -> Result<TableMetadata, KrishivError> {
        match self.answer {
            Answer::NoLoad => Err(internal("no metadata today")),
            Answer::LoadHangs => {
                self.reached.notify_one();
                std::future::pending().await
            }
            _ => self.table.load(all_snapshots).await,
        }
    }

    async fn load_located(
        &self,
        all_snapshots: bool,
    ) -> Result<(TableMetadata, Option<String>), KrishivError> {
        self.table.load_located(all_snapshots).await
    }
}

/// A session catalog: file tables, and Iceberg tables made by staging.
#[derive(Debug)]
struct SessionCatalog {
    staging: Arc<Staging>,
    entries: Arc<Entries>,
    answer: Answer,
    /// Told when a call reached the point where it hangs.
    reached: Arc<Notify>,
}

impl SessionCatalog {
    fn new(answer: Answer) -> Arc<Self> {
        let staging = Staging::new();
        let entries = Arc::new(Entries {
            root: staging.root.clone(),
            tables: Mutex::new(BTreeMap::new()),
            broken: AtomicBool::new(false),
            restores: AtomicUsize::new(0),
            restored: Notify::new(),
        });
        Arc::new(Self {
            staging,
            entries,
            answer,
            reached: Arc::new(Notify::new()),
        })
    }

    /// With the source table `setup` makes as `src`.
    fn with_source(answer: Answer, setup: &[&str]) -> Arc<Self> {
        let catalog = Self::new(answer);
        let setup: Vec<Value> = setup.iter().map(|l| json!(l)).collect();
        let table = source(&setup, "ns", &catalog.staging.root).unwrap();
        catalog.add("src", table);
        catalog
    }

    fn add(&self, name: &str, table: ProcedureSource) {
        let mut tables = self.entries.tables.lock().unwrap();
        tables.insert(name.to_owned(), table);
    }

    /// Runs `sql`; a table it made is then the catalog's `src`.
    fn call(self: &Arc<Self>, sql: &str, ns: &str) -> Result<Value, KrishivError> {
        let result = self.staging.env.rt.block_on(self.start(sql, ns));
        if result.is_ok() {
            let made = self.staging.created().expect("a table was made");
            let table = ProcedureSource::new(made.location(), Some("iceberg".to_owned()));
            let table = table.with_definition(
                format!("{ns}.src"),
                Vec::new(),
                BTreeMap::new(),
                BTreeMap::new(),
            );
            self.add("src", table);
        }
        result
    }

    fn start(
        self: &Arc<Self>,
        sql: &str,
        ns: &str,
    ) -> impl Future<Output = Result<Value, KrishivError>> + use<> {
        let p = procedure("migrate", Arc::clone(self) as Arc<dyn ProcedureTables>).unwrap();
        let args = arguments(sql, p.as_ref());
        let ctx = context(sql, &args, self.entries.get("src").as_ref(), ns);
        async move { Ok(result_rows(&p.call(&ctx, args).await?)) }
    }

    fn restores(&self) -> usize {
        self.entries.restores.load(Ordering::SeqCst)
    }
}

impl ProcedureTables for SessionCatalog {
    fn open<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<IcebergTable, KrishivError>> {
        self.staging.open(name)
    }

    fn sibling_locations<'a>(
        &'a self,
        name: &'a str,
    ) -> BoxFuture<'a, Result<Option<SiblingLocations>, KrishivError>> {
        self.staging.sibling_locations(name)
    }

    fn stage_table<'a>(
        &'a self,
        name: &'a str,
        table: NewTable,
    ) -> BoxFuture<'a, Result<IcebergTable, KrishivError>> {
        Box::pin(async move {
            let staged = self.staging.stage_table(name, table).await?;
            Ok(staged.with_committer(Arc::new(Answers {
                table: self.staging.staged().expect("the staged table"),
                answer: self.answer,
                reached: Arc::clone(&self.reached),
            })))
        })
    }

    fn migration(&self) -> Option<Arc<dyn MigrateTables>> {
        Some(Arc::new(Renames(Arc::clone(&self.entries))))
    }
}

fn scenario(name: &str, golden: &Value, report: &mut Vec<String>) {
    let ns = golden["namespace"].as_str().unwrap();
    let catalog = SessionCatalog::new(Answer::Applies);
    let (backups, setup): (Vec<Value>, Vec<Value>) = golden["setup"]
        .as_array()
        .unwrap()
        .iter()
        .cloned()
        .partition(|l| l.as_str().unwrap().contains(".src_BACKUP_ ("));
    if let Some(table) = source(&setup, ns, &catalog.staging.root) {
        catalog.add("src", table);
    }
    if !backups.is_empty() {
        let other = ProcedureSource::new("file:/wh/other".to_owned(), Some("parquet".to_owned()));
        catalog.add("src_backup_", other);
    }
    let mut migrated = false;
    for (i, call) in golden["calls"].as_array().unwrap().iter().enumerate() {
        let sql = call["sql"].as_str().unwrap();
        // A catalog of Iceberg tables only refuses the call: `add_files_golden_tests.rs`.
        if !sql.starts_with("CALL spark_catalog.system.migrate(") {
            continue;
        }
        // Spark 3.5's parser refuses a `NULL` argument; this test calls the procedure itself.
        if call["error"]["java_class"]
            .as_str()
            .is_some_and(|c| c.ends_with("IcebergParseException"))
        {
            return;
        }
        let sql = sql
            .replace("$s", "/wh/src")
            .replace("$w", "/wh")
            .replace("$n", ns);
        let want = match call["error"]["message"].as_str() {
            // Spark fails with `None.get`.
            Some(_) if name == "migrate_view" => Err("it is a view, not a table".to_owned()),
            // Spark 3.5 has no call with both.
            Some(e) if e.contains("Named and positional arguments cannot be mixed") => return,
            Some(e) => Err(expected_error(e, ns)),
            None => Ok(&call["rows"]),
        };
        migrated |= want.is_ok();
        let at = format!("{name} call {i}");
        match (catalog.call(&sql, ns), want) {
            (Ok(got), Ok(want)) if got == *want => {}
            (Ok(got), Ok(want)) => report.push(format!("{at}: rows {got} (Java {want})")),
            (Ok(got), Err(want)) => report.push(format!("{at}: rows {got} (error `{want}`)")),
            (Err(e), Ok(want)) => report.push(format!("{at}: error `{e}` (Java {want})")),
            (Err(e), Err(want)) if e.to_string().contains(&want) => {}
            (Err(e), Err(want)) => report.push(format!("{at}: error `{e}` (expected `{want}`)")),
        }
    }
    // Its one migration runs in a catalog of Iceberg tables.
    if name == "migrate_names" {
        return;
    }
    let names = json!(catalog.entries.names());
    if names != golden["tables"] {
        let want = &golden["tables"];
        report.push(format!("{name}: tables {names} (Java {want})"));
    }
    match catalog.staging.created() {
        Some(_) if !migrated => report.push(format!("{name}: a table was made")),
        None if migrated => report.push(format!("{name}: no table was made")),
        // The rows of a later `INSERT`.
        Some(_) if name == "migrate_then_write" => {}
        Some(table) => {
            let after = &golden["after"]["spark_catalog.$n.src"];
            compare_table(name, after, &catalog.staging, &table, report);
        }
        None => {}
    }
}

fn check(version: &str) {
    let path = fixtures().join(format!(
        "../snapshot-migrate/snapshot-migrate-spark-{version}.json"
    ));
    let goldens: Map<String, Value> =
        serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    let mut report = Vec::new();
    let mut replayed = 0;
    for (name, golden) in &goldens {
        // `migrate_managed` has a file Spark writes: `a_managed_table_moves_its_folder_first`.
        if name.starts_with("migrate_") && name != "migrate_managed" {
            scenario(name, golden, &mut report);
            replayed += 1;
        }
    }
    assert!(replayed > 25, "only {replayed} scenarios");
    assert!(
        report.is_empty(),
        "{} differences:\n{}",
        report.len(),
        report.join("\n")
    );
}

#[test]
fn migrate_matches_spark_3_5() {
    check("3.5.9");
}

#[test]
fn migrate_matches_spark_4_0() {
    check("4.0.0");
}

#[test]
fn migrate_matches_spark_4_1() {
    check("4.1.0");
}

const FLAT: [&str; 1] =
    ["CREATE TABLE spark_catalog.$n.src (id bigint, v string) USING parquet LOCATION '$s/flat_1'"];
const MANAGED_FLAT: [&str; 1] =
    ["CREATE TABLE spark_catalog.$n.src (id bigint, v string) USING parquet"];
const CALL: &str = "CALL spark_catalog.system.migrate('spark_catalog.ns.src')";
const CALL_AND_DROP: &str =
    "CALL spark_catalog.system.migrate('spark_catalog.ns.src', drop_backup => true)";

/// A catalog whose `src` is a managed table with files.
fn managed(answer: Answer) -> Arc<SessionCatalog> {
    let catalog = SessionCatalog::with_source(answer, &MANAGED_FLAT);
    copy_dir(
        &fixtures().join("source").join("flat"),
        &real(&catalog.staging.root, "file:/wh/spark/src"),
    );
    catalog
}

fn data_files(catalog: &SessionCatalog, folder: &str) -> usize {
    std::fs::read_dir(real(&catalog.staging.root, folder))
        .unwrap()
        .filter(|f| {
            let name = f.as_ref().unwrap().file_name();
            name.to_str().unwrap().ends_with(".parquet")
        })
        .count()
}

#[test]
fn a_managed_table_moves_its_folder_first() {
    let catalog = managed(Answer::Applies);
    assert_eq!(catalog.call(CALL, "ns").unwrap(), json!([[1]]));
    let table = catalog.staging.created().unwrap();
    assert_eq!(table.location(), "file:/wh/spark/src");
    let listed = super::add_files_golden_tests::files(&catalog.staging.env, &table);
    let path = listed[0][0].as_str().unwrap();
    assert!(path.contains("/wh/spark/src_backup_/"), "{path}");
    assert_eq!(data_files(&catalog, "file:/wh/spark/src_backup_"), 1);
}

#[test]
fn a_call_that_fails_before_or_without_a_commit_gives_the_name_back() {
    for (answer, class) in [
        (Answer::NoLoad, ErrorClass::InternalError),
        (Answer::Refused, ErrorClass::KrishivIcebergCommitRefused),
        (Answer::Conflict, ErrorClass::KrishivIcebergCommitFailed),
    ] {
        let catalog = managed(answer);
        let before = catalog.entries.get("src");
        let error = catalog.call(CALL_AND_DROP, "ns").unwrap_err();
        assert_eq!(error.error_class(), class, "{answer:?}: {error}");
        assert_eq!(catalog.entries.names(), ["src"], "{answer:?}");
        assert_eq!(catalog.restores(), 1, "{answer:?}");
        let after = catalog.entries.get("src");
        assert_eq!(format!("{after:?}"), format!("{before:?}"), "{answer:?}");
        assert_eq!(data_files(&catalog, "file:/wh/spark/src"), 1, "{answer:?}");
        assert!(catalog.staging.created().is_none(), "{answer:?}");
    }
}

#[test]
fn an_unknown_outcome_keeps_the_backup_and_names_it() {
    let catalog = SessionCatalog::with_source(Answer::Unknown, &FLAT);
    let error = catalog.call(CALL_AND_DROP, "ns").unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivIcebergCommitStateUnknown,
        "{error}"
    );
    let text = error.to_string();
    assert!(text.contains("kept as ns.src_BACKUP_"), "{text}");
    assert!(text.contains("the connection was closed"), "{text}");
    assert_eq!(catalog.entries.names(), ["src_backup_"]);
    assert_eq!(catalog.restores(), 0);
}

#[test]
fn a_lost_answer_of_an_applied_commit_is_a_success() {
    let catalog = SessionCatalog::with_source(Answer::Lost, &FLAT);
    assert_eq!(catalog.call(CALL_AND_DROP, "ns").unwrap(), json!([[1]]));
    assert_eq!(catalog.entries.names(), ["src"]);
    assert_eq!(catalog.restores(), 0);
}

#[test]
fn a_backup_that_cannot_be_dropped_does_not_fail_the_call() {
    let catalog = SessionCatalog::with_source(Answer::Applies, &FLAT);
    catalog.entries.broken.store(true, Ordering::SeqCst);
    assert_eq!(catalog.call(CALL_AND_DROP, "ns").unwrap(), json!([[1]]));
    assert_eq!(catalog.entries.names(), ["src", "src_backup_"]);
    assert_eq!(catalog.restores(), 0);
}

#[test]
fn a_name_that_cannot_be_given_back_is_in_the_error() {
    let catalog = SessionCatalog::with_source(Answer::Refused, &FLAT);
    catalog.entries.broken.store(true, Ordering::SeqCst);
    let error = catalog.call(CALL, "ns").unwrap_err();
    assert_eq!(
        error.error_class(),
        ErrorClass::KrishivIcebergMigrateNotRestored,
        "{error}"
    );
    let text = error.to_string();
    for part in ["NOT_TODAY", "ns.src_BACKUP_", "the catalog is away"] {
        assert!(text.contains(part), "{part}: {text}");
    }
    assert_eq!(catalog.entries.names(), ["src_backup_"]);
}

/// Starts a migration and drops it where it hangs.
fn drop_midway(catalog: &Arc<SessionCatalog>) {
    let call = catalog.start(CALL, "ns");
    let reached = Arc::clone(&catalog.reached);
    catalog.staging.env.rt.block_on(async move {
        tokio::select! {
            result = call => panic!("the call ended: {result:?}"),
            () = reached.notified() => {}
        }
    });
}

#[test]
fn a_call_dropped_before_its_commit_gives_the_name_back() {
    let catalog = SessionCatalog::with_source(Answer::LoadHangs, &FLAT);
    drop_midway(&catalog);
    let rt = &catalog.staging.env.rt;
    rt.block_on(catalog.entries.restored.notified());
    assert_eq!(catalog.entries.names(), ["src"]);
    assert_eq!(catalog.restores(), 1);
}

#[test]
fn a_call_dropped_during_its_commit_keeps_the_backup() {
    let catalog = SessionCatalog::with_source(Answer::CommitHangs, &FLAT);
    drop_midway(&catalog);
    // Nothing was started, so there is nothing to wait for.
    assert_eq!(catalog.restores(), 0);
    assert_eq!(catalog.entries.names(), ["src_backup_"]);
}
