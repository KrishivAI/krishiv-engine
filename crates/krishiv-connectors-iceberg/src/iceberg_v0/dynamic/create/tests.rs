// SPDX-License-Identifier: Apache-2.0
//! Tests of table creation and schema changes against a catalog in memory that can lose answers.

use std::collections::{BTreeSet, VecDeque};
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};

use iceberg::spec::{FormatVersion, TableMetadataBuilder, Transform};
use iceberg::{TableCreation, TableRequirement, TableUpdate};
use krishiv_types::{DataType, StructField};

use super::super::super::commit_tests::TestClock;
use super::super::partition_by;
use super::*;

/// How the catalog treats one request; without one it does what was asked.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Answer {
    Conflict,
    /// Done, but the answer is lost.
    Applied,
    /// Neither done nor answered.
    Dropped,
    /// Refused with a class of the catalog.
    Refused,
    /// Another writer creates a table with the column `id` first.
    Faster,
    /// Another writer replaces the table, and the request does not match any more.
    Replaced,
}

struct Table {
    metadata: Mutex<TableMetadata>,
    answers: Mutex<VecDeque<Answer>>,
    commits: AtomicI64,
}

fn metadata(new: &NewTableSpec) -> TableMetadata {
    let creation = TableCreation::builder()
        .name("t".into())
        .location("memory:///t".into())
        .schema(new.schema.clone())
        .partition_spec(new.partition.clone())
        .properties(new.properties.clone())
        .format_version(FormatVersion::V2)
        .build();
    let builder = TableMetadataBuilder::from_table_creation(creation).unwrap();
    builder.build().unwrap().metadata
}

impl Table {
    fn new(new: &NewTableSpec) -> Arc<Self> {
        Arc::new(Self {
            metadata: Mutex::new(metadata(new)),
            answers: Mutex::default(),
            commits: AtomicI64::new(0),
        })
    }

    fn columns(&self) -> Vec<String> {
        let metadata = self.metadata.lock().unwrap();
        let fields = metadata.current_schema().as_struct().fields();
        fields.iter().map(|f| f.name.clone()).collect()
    }
}

#[async_trait::async_trait]
impl CommitTable for Table {
    fn name(&self) -> String {
        "lake.t".into()
    }

    async fn commit(
        &self,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> CommitOutcome {
        self.commits.fetch_add(1, Ordering::SeqCst);
        let answer = self.answers.lock().unwrap().pop_front();
        let mut metadata = self.metadata.lock().unwrap();
        match answer {
            Some(Answer::Conflict) => {
                return CommitOutcome::Conflict {
                    stale: true,
                    class: None,
                };
            }
            Some(Answer::Dropped) => return CommitOutcome::Unknown("timed out".into()),
            Some(Answer::Replaced) => {
                *metadata = self::metadata(&plain(&[("id", DataType::Long)]));
                return CommitOutcome::Conflict {
                    stale: true,
                    class: None,
                };
            }
            Some(Answer::Refused) => {
                return CommitOutcome::Refused {
                    class: "LOCATION_REFUSED".into(),
                    status: 400,
                };
            }
            Some(Answer::Applied) | None => {}
            Some(Answer::Faster) => unreachable!("for creations only"),
        }
        for requirement in &requirements {
            if requirement.check(Some(&metadata)).is_err() {
                return CommitOutcome::Conflict {
                    stale: true,
                    class: None,
                };
            }
        }
        let mut builder = TableMetadataBuilder::new_from_metadata(metadata.clone(), None);
        for update in updates {
            builder = update.apply(builder).unwrap();
        }
        *metadata = builder.build().unwrap().metadata;
        if answer.is_some() {
            CommitOutcome::Unknown("timed out".into())
        } else {
            CommitOutcome::Committed(Box::new(metadata.clone()))
        }
    }

    async fn load(&self, _all_snapshots: bool) -> Result<TableMetadata, KrishivError> {
        Ok(self.metadata.lock().unwrap().clone())
    }
}

#[derive(Default)]
struct Memory {
    namespaces: Mutex<BTreeSet<Vec<String>>>,
    tables: Mutex<HashMap<Target, Arc<Table>>>,
    view: AtomicBool,
    /// The answers to the next creations of tables.
    tables_script: Mutex<VecDeque<Answer>>,
    /// The answers to the next creations of namespaces.
    namespaces_script: Mutex<VecDeque<Answer>>,
    /// Every creation that was asked for.
    asked: Mutex<Vec<String>>,
}

#[async_trait::async_trait]
impl Catalog for Arc<Memory> {
    async fn open(&self, name: &Target) -> Result<Opened, KrishivError> {
        if self.view.load(Ordering::SeqCst) {
            return Ok(Opened::View);
        }
        let found = self.tables.lock().unwrap().get(name).cloned();
        Ok(found.map_or(Opened::Missing, |t| Opened::Table(t)))
    }

    async fn create_table(
        &self,
        name: &Target,
        table: &NewTableSpec,
    ) -> Result<Created, KrishivError> {
        self.asked.lock().unwrap().push(full_name(name));
        let answer = self.tables_script.lock().unwrap().pop_front();
        if !self.namespaces.lock().unwrap().contains(&name.namespace) {
            return Ok(Created::Missing);
        }
        let mut tables = self.tables.lock().unwrap();
        if answer == Some(Answer::Dropped) {
            return Ok(Created::Unknown("timed out".into()));
        }
        if answer == Some(Answer::Faster) {
            let other = Table::new(&plain(&[("id", DataType::Long)]));
            tables.insert(name.clone(), other);
        }
        if tables.contains_key(name) {
            return Ok(Created::Exists);
        }
        tables.insert(name.clone(), Table::new(table));
        Ok(match answer {
            Some(Answer::Applied) => Created::Unknown("timed out".into()),
            _ => Created::Done,
        })
    }

    async fn create_namespace(&self, namespace: &[String]) -> Result<Created, KrishivError> {
        self.asked.lock().unwrap().push(namespace.join("."));
        let answer = self.namespaces_script.lock().unwrap().pop_front();
        if answer == Some(Answer::Dropped) {
            return Ok(Created::Unknown("timed out".into()));
        }
        let mut all = self.namespaces.lock().unwrap();
        let above = &namespace[..namespace.len() - 1];
        if !above.is_empty() && !all.contains(above) {
            return Ok(Created::Missing);
        }
        Ok(if !all.insert(namespace.to_vec()) {
            Created::Exists
        } else if answer == Some(Answer::Applied) {
            Created::Unknown("timed out".into())
        } else {
            Created::Done
        })
    }
}

fn rows(columns: &[(&str, DataType)]) -> StructType {
    let fields = columns.iter();
    let fields = fields.map(|(name, ty)| StructField::new(*name, ty.clone(), true));
    StructType::new(fields.collect::<Vec<_>>())
}

const RULES: Rules = Rules {
    case_sensitive: false,
    max_columns: 1_000,
};

/// A table with these columns, no partitions and no properties.
fn plain(columns: &[(&str, DataType)]) -> NewTableSpec {
    let columns = created(&rows(columns), RULES).unwrap_or_else(|_| panic!("fits"));
    let schema = new_schema(&columns).unwrap();
    NewTableSpec {
        partition: new_spec("t", &schema, &[], false).unwrap(),
        schema,
        properties: HashMap::new(),
    }
}

fn target(namespace: &[&str]) -> Target {
    Target {
        namespace: namespace.iter().map(|&n| n.to_owned()).collect(),
        table: "t".into(),
    }
}

/// A changer over a catalog that has the sink's own namespace `lake`.
struct Setup {
    catalog: Arc<Memory>,
    clock: Arc<TestClock>,
    creates: Arc<Creates>,
    changer: TableChanger<Arc<Memory>>,
}

fn setup(max_tables: usize, change: impl FnOnce(&mut Policy)) -> Setup {
    let catalog = Arc::new(Memory::default());
    let own = vec!["lake".to_owned()];
    catalog.namespaces.lock().unwrap().insert(own);
    let clock = Arc::new(TestClock {
        now: AtomicI64::new(0),
        waits: Mutex::default(),
        max_jitter: AtomicBool::new(false),
    });
    let creates = Arc::new(Creates::new(300, max_tables));
    let mut policy = Policy {
        namespace: vec!["lake".to_owned()],
        dead_letter: None,
        create_tables: true,
        evolve: true,
        partition_by: Vec::new(),
        properties: BTreeMap::new(),
        required: None,
        rules: RULES,
    };
    change(&mut policy);
    let changer = TableChanger::new(
        Arc::clone(&catalog),
        Arc::<TestClock>::clone(&clock),
        Arc::clone(&creates),
        policy,
    );
    Setup {
        catalog,
        clock,
        creates,
        changer,
    }
}

impl Setup {
    /// Puts a table with these columns at `lake.t`.
    fn table(&self, columns: &[(&str, DataType)]) -> Arc<Table> {
        let table = Table::new(&plain(columns));
        let mut tables = self.catalog.tables.lock().unwrap();
        tables.insert(target(&["lake"]), Arc::clone(&table));
        table
    }

    fn found(&self, name: &Target) -> Arc<Table> {
        Arc::clone(&self.catalog.tables.lock().unwrap()[name])
    }

    fn asked(&self) -> Vec<String> {
        std::mem::take(&mut *self.catalog.asked.lock().unwrap())
    }

    /// Changes `lake.t` for rows with these columns.
    async fn change(&self, columns: &[(&str, DataType)]) -> Result<(), Refusal> {
        self.changer
            .change(&target(&["lake"]), &rows(columns))
            .await
    }

    fn has_room(&self) -> bool {
        self.creates.table().is_some()
    }
}

const ID: (&str, DataType) = ("id", DataType::Long);
const NAME: (&str, DataType) = ("name", DataType::Integer);

#[track_caller]
fn conflicts(result: Result<(), Refusal>, text: &str) {
    match result {
        Err(Refusal::Conflict(e)) => assert!(e.to_string().contains(text), "{e}"),
        Err(Refusal::Failed(e)) => panic!("failed: {e}"),
        Ok(()) => panic!("no conflict"),
    }
}

#[track_caller]
fn fails(result: Result<(), Refusal>, text: &str) {
    match result {
        Err(Refusal::Failed(e)) => assert!(e.to_string().contains(text), "{e}"),
        Err(Refusal::Conflict(e)) => panic!("conflict: {e}"),
        Ok(()) => panic!("no failure"),
    }
}

#[tokio::test]
async fn a_new_table_has_the_columns_partitions_and_properties() {
    let s = setup(1, |p| {
        p.partition_by = partition_by::parse("bucket(16, ID), truncate(2, name)").unwrap();
        p.properties.insert("owner".into(), "etl".into());
    });
    s.change(&[ID, NAME]).await.unwrap();
    let table = s.found(&target(&["lake"]));
    assert_eq!(table.columns(), ["id", "name"]);
    let metadata = table.metadata.lock().unwrap().clone();
    let fields = metadata.default_partition_spec().fields();
    assert_eq!(fields.len(), 2);
    assert_eq!(fields[0].name, "id_bucket");
    assert_eq!(fields[0].transform, Transform::Bucket(16));
    assert_eq!(fields[1].name, "name_trunc");
    assert_eq!(fields[1].transform, Transform::Truncate(2));
    assert_eq!(metadata.properties()["owner"], "etl");
    assert!(!s.has_room());
}

#[tokio::test]
async fn the_dead_letter_table_is_created_without_the_rules_for_data_tables() {
    let columns = super::super::dead_letter::schema();
    for namespace in [&["lake"][..], &["lake", "bad"], &["ops"], &["ops", "bad"]] {
        let dead = target(namespace);
        let s = setup(0, |p| {
            p.dead_letter = Some(dead.clone());
            p.partition_by = partition_by::parse("bucket(16, id)").unwrap();
            p.rules.max_columns = 1;
            p.properties.insert("owner".into(), "etl".into());
        });
        let script = &s.catalog.tables_script;
        script.lock().unwrap().push_back(Answer::Dropped);
        s.changer
            .change(&dead, &columns)
            .await
            .unwrap_or_else(|_| panic!("{namespace:?}"));
        let table = s.found(&dead);
        assert_eq!(
            table.columns(),
            ["table_name", "reason", "payload", "epoch", "ts"]
        );
        let metadata = table.metadata.lock().unwrap().clone();
        assert!(metadata.default_partition_spec().fields().is_empty());
        assert_eq!(metadata.properties()["owner"], "etl");
        // The limit still holds for the tables that the rows name.
        let other = target(&["lake", "other"]);
        conflicts(
            s.changer.change(&other, &rows(&[ID])).await,
            "dynamicMaxTables",
        );
    }
}

#[tokio::test]
async fn a_dead_letter_table_gets_its_missing_columns_past_the_limit() {
    let s = setup(1, |p| {
        p.dead_letter = Some(target(&["lake"]));
        p.rules.max_columns = 1;
    });
    let table = s.table(&[("reason", DataType::String)]);
    let columns = super::super::dead_letter::schema();
    let changed = s.changer.change(&target(&["lake"]), &columns).await;
    changed.unwrap();
    assert_eq!(
        table.columns(),
        ["reason", "table_name", "payload", "epoch", "ts"]
    );
}

#[tokio::test]
async fn a_faster_writer_s_table_is_changed_to_fit_and_does_not_count() {
    let s = setup(1, |_| {});
    let script = &s.catalog.tables_script;
    script.lock().unwrap().push_back(Answer::Faster);
    s.change(&[ID, NAME]).await.unwrap();
    let table = s.found(&target(&["lake"]));
    assert_eq!(table.columns(), ["id", "name"]);
    assert!(s.has_room());
}

#[tokio::test]
async fn a_lost_creation_that_worked_is_found_and_counts() {
    let s = setup(1, |_| {});
    let script = &s.catalog.tables_script;
    script.lock().unwrap().push_back(Answer::Applied);
    s.change(&[ID]).await.unwrap();
    assert_eq!(s.asked(), ["lake.t"]);
    assert_eq!(*s.clock.waits.lock().unwrap(), [100]);
    assert!(!s.has_room());
}

#[tokio::test]
async fn a_lost_creation_that_did_not_work_is_asked_for_again() {
    let s = setup(1, |_| {});
    let script = &s.catalog.tables_script;
    script.lock().unwrap().extend([Answer::Dropped; 2]);
    s.change(&[ID]).await.unwrap();
    assert_eq!(s.asked(), ["lake.t"; 3]);
    assert_eq!(*s.clock.waits.lock().unwrap(), [100, 200]);
    assert!(!s.has_room());
}

#[tokio::test]
async fn creations_whose_answers_are_always_lost_end() {
    let s = setup(1, |_| {});
    let script = &s.catalog.tables_script;
    script.lock().unwrap().extend([Answer::Dropped; 20]);
    fails(s.change(&[ID]).await, "timed out");
    assert_eq!(s.asked().len(), 6);
}

#[tokio::test]
async fn missing_namespaces_are_created_from_the_top() {
    let s = setup(1, |_| {});
    let name = target(&["lake", "eu", "shop"]);
    let script = &s.catalog.namespaces_script;
    script.lock().unwrap().push_back(Answer::Applied);
    s.changer.change(&name, &rows(&[ID])).await.unwrap();
    assert_eq!(
        s.asked(),
        [
            "lake.eu.shop.t",
            "lake.eu",
            "lake.eu.shop.t",
            "lake.eu",
            "lake.eu.shop",
            "lake.eu.shop.t",
        ]
    );
    assert_eq!(s.found(&name).columns(), ["id"]);
    assert!(!s.has_room());
}

#[tokio::test]
async fn the_sink_s_own_namespace_is_never_created() {
    let s = setup(1, |_| {});
    s.catalog.namespaces.lock().unwrap().clear();
    fails(s.change(&[ID]).await, "dynamicNamespace does not exist");
    assert_eq!(s.asked(), ["lake.t"]);
    let below = target(&["lake", "eu"]);
    let result = s.changer.change(&below, &rows(&[ID])).await;
    fails(result, "dynamicNamespace does not exist");
    assert_eq!(s.asked(), ["lake.eu.t", "lake.eu"]);
    assert!(s.catalog.namespaces.lock().unwrap().is_empty());
}

#[tokio::test]
async fn what_the_user_does_not_allow_is_a_conflict() {
    let s = setup(1, |_| {});
    s.catalog.view.store(true, Ordering::SeqCst);
    conflicts(s.change(&[ID]).await, "a view");

    let s = setup(1, |p| p.create_tables = false);
    conflicts(s.change(&[ID]).await, "dynamicCreateTables");
    assert!(s.asked().is_empty());

    let s = setup(0, |_| {});
    conflicts(s.change(&[ID]).await, "dynamicMaxTables");
    assert!(s.asked().is_empty());

    let s = setup(1, |p| p.evolve = false);
    let table = s.table(&[ID]);
    s.change(&[ID]).await.unwrap();
    conflicts(s.change(&[ID, NAME]).await, "a change of name");
    assert_eq!(table.commits.load(Ordering::SeqCst), 0);

    let s = setup(1, |p| {
        p.required = Some(("krishiv.sink".into(), "yes".into()));
    });
    s.table(&[ID]);
    conflicts(s.change(&[ID]).await, "krishiv.sink=yes");
}

#[tokio::test]
async fn a_partition_column_that_the_rows_lack_is_a_conflict() {
    let s = setup(1, |p| {
        p.partition_by = partition_by::parse("days(ts)").unwrap();
    });
    conflicts(s.change(&[ID]).await, "Cannot find field 'ts'");
    assert!(s.asked().is_empty());
    assert!(s.has_room());
}

#[tokio::test]
async fn a_schema_change_that_meets_another_commit_is_made_again() {
    let s = setup(1, |_| {});
    let table = s.table(&[ID]);
    table.answers.lock().unwrap().push_back(Answer::Conflict);
    s.change(&[ID, NAME]).await.unwrap();
    assert_eq!(table.columns(), ["id", "name"]);
    assert_eq!(table.commits.load(Ordering::SeqCst), 2);
    assert_eq!(s.clock.waits.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn endless_commit_conflicts_end() {
    let s = setup(1, |_| {});
    let table = s.table(&[ID]);
    table.answers.lock().unwrap().extend([Answer::Conflict; 50]);
    let result = s.change(&[ID, NAME]).await;
    assert!(matches!(result, Err(Refusal::Failed(_))));
    assert_eq!(table.columns(), ["id"]);
    assert!(table.commits.load(Ordering::SeqCst) < 50);
}

#[tokio::test]
async fn a_schema_change_with_a_lost_answer_is_never_sent_again() {
    let s = setup(1, |_| {});
    let table = s.table(&[ID]);
    table.answers.lock().unwrap().push_back(Answer::Applied);
    s.change(&[ID, NAME]).await.unwrap();
    assert_eq!(table.columns(), ["id", "name"]);
    assert_eq!(table.commits.load(Ordering::SeqCst), 1);

    let s = setup(1, |_| {});
    let table = s.table(&[ID]);
    table.answers.lock().unwrap().push_back(Answer::Dropped);
    fails(s.change(&[ID, NAME]).await, "timed out");
    assert_eq!(table.commits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_schema_change_that_the_catalog_refuses_is_final() {
    let s = setup(1, |_| {});
    let table = s.table(&[ID]);
    table.answers.lock().unwrap().push_back(Answer::Refused);
    fails(s.change(&[ID, NAME]).await, "LOCATION_REFUSED");
    assert_eq!(table.columns(), ["id"]);
    assert_eq!(table.commits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_table_that_is_replaced_meanwhile_is_opened_again() {
    let s = setup(1, |_| {});
    let table = s.table(&[ID]);
    table.answers.lock().unwrap().push_back(Answer::Replaced);
    s.change(&[ID, NAME]).await.unwrap();
    assert_eq!(table.columns(), ["id", "name"]);
    assert_eq!(table.commits.load(Ordering::SeqCst), 2);
}
