// SPDX-License-Identifier: Apache-2.0
//! Tests of a task's kept tables.

use iceberg::spec::{NestedField, PrimitiveType, Type};
use krishiv_types::{DataType, StructField};

use super::*;

const HOUR: Duration = Duration::from_secs(3600);

/// A table's uuid and columns.
type Entry = (String, Vec<(String, PrimitiveType)>);

/// The catalog's tables: a uuid and columns per name.
#[derive(Default)]
struct Catalog {
    tables: Mutex<HashMap<String, Entry>>,
    loads: Mutex<Vec<String>>,
    changes: Mutex<Vec<String>>,
    /// Whether changes are answered but not made.
    idle: bool,
    /// Whether loads fail.
    down: Mutex<bool>,
    /// Whether changes are refused as conflicts.
    refuse: bool,
    /// The tables that the sink may not write.
    closed: Mutex<HashSet<String>>,
}

impl Catalog {
    fn put(&self, name: &str, uuid: &str, columns: &[(&str, PrimitiveType)]) {
        let columns = columns.iter().map(|(n, t)| ((*n).to_owned(), t.clone()));
        lock(&self.tables).insert(name.to_owned(), (uuid.to_owned(), columns.collect()));
    }

    fn loads(&self) -> usize {
        lock(&self.loads).len()
    }

    fn changes(&self) -> usize {
        lock(&self.changes).len()
    }
}

#[async_trait::async_trait]
impl Loader for Arc<Catalog> {
    type Table = usize;

    /// The table is the number of its load.
    async fn load(&self, name: &Target) -> Result<Option<Found<usize>>, KrishivError> {
        tokio::task::yield_now().await;
        lock(&self.loads).push(name.table.clone());
        if *lock(&self.down) {
            return Err(table_failed(&name.table, "down"));
        }
        let tables = lock(&self.tables);
        Ok(tables.get(&name.table).map(|(uuid, columns)| Found {
            uuid: uuid.clone(),
            refused: lock(&self.closed)
                .contains(&name.table)
                .then(|| table_failed(&name.table, "closed")),
            schema: TableStruct::new(
                (1..)
                    .zip(columns)
                    .map(|(id, (n, t))| {
                        NestedField::optional(id, n, Type::Primitive(t.clone())).into()
                    })
                    .collect(),
            ),
            table: self.loads(),
        }))
    }
}

#[async_trait::async_trait]
impl Changer for Arc<Catalog> {
    async fn change(&self, name: &Target, rows: &StructType) -> Result<(), Refusal> {
        tokio::task::yield_now().await;
        lock(&self.changes).push(name.table.clone());
        if self.refuse {
            return Err(Refusal::Conflict(table_failed(&name.table, "refused")));
        }
        if self.idle {
            return Ok(());
        }
        let mut tables = lock(&self.tables);
        let next = format!("uuid-{}", tables.len());
        let (_, columns) = tables
            .entry(name.table.clone())
            .or_insert_with(|| (next, Vec::new()));
        for field in rows.fields() {
            let ty = primitive(field.data_type());
            match columns.iter_mut().find(|(n, _)| n == field.name()) {
                Some((_, old)) => *old = ty,
                None => columns.push((field.name().to_owned(), ty)),
            }
        }
        Ok(())
    }
}

fn primitive(t: &DataType) -> PrimitiveType {
    match t {
        DataType::Integer => PrimitiveType::Int,
        DataType::Long => PrimitiveType::Long,
        DataType::Timestamp => PrimitiveType::Timestamptz,
        _ => PrimitiveType::String,
    }
}

fn resolver(catalog: &Arc<Catalog>, refresh: Duration) -> Resolver<Arc<Catalog>, Arc<Catalog>> {
    let rules = Rules {
        case_sensitive: false,
        max_columns: 100,
    };
    Resolver::new(
        Arc::clone(catalog),
        Arc::clone(catalog),
        rules,
        None,
        refresh,
    )
}

fn target(name: &str) -> Target {
    Target {
        namespace: vec!["ns".to_owned()],
        table: name.to_owned(),
    }
}

fn rows(columns: &[(&str, DataType)]) -> Arc<StructType> {
    let field = |(n, t): &(&str, DataType)| StructField::new(*n, t.clone(), true);
    Arc::new(StructType::new(
        columns.iter().map(field).collect::<Vec<_>>(),
    ))
}

fn is_conflict<T>(answer: &Result<T, Refusal>) -> bool {
    matches!(answer, Err(Refusal::Conflict(_)))
}

#[tokio::test]
async fn the_limit_on_columns_is_not_for_the_dead_letter_table() {
    let catalog = Arc::new(Catalog::default());
    // Made by hand, with some of the columns.
    catalog.put("old", "u", &[("reason", PrimitiveType::String)]);
    let columns = Arc::new(super::super::dead_letter::schema());
    let rules = Rules {
        case_sensitive: false,
        max_columns: 1,
    };
    for name in ["dead", "old"] {
        let dead = Some(target(name));
        let (loader, changer) = (Arc::clone(&catalog), Arc::clone(&catalog));
        let tables = Resolver::new(loader, changer, rules, dead, HOUR);
        let found = tables.resolve(&target(name), &columns).await.unwrap();
        assert_eq!(found.columns.len(), 5, "{name}");
        // It still holds for the tables that the rows name.
        assert!(is_conflict(&tables.resolve(&target("t"), &columns).await));
    }
    assert_eq!(*lock(&catalog.changes), ["dead", "old"]);
}

#[tokio::test]
async fn a_known_row_type_needs_no_call() {
    let catalog = Arc::new(Catalog::default());
    catalog.put(
        "t",
        "u",
        &[("a", PrimitiveType::Long), ("b", PrimitiveType::Long)],
    );
    let tables = resolver(&catalog, HOUR);
    let first = tables
        .resolve(&target("t"), &rows(&[("b", DataType::Long)]))
        .await
        .unwrap();
    let from: Vec<_> = first.columns.iter().map(|c| c.from).collect();
    assert_eq!((&*first.uuid, from), ("u", vec![None, Some(0)]));
    // An equal type from another batch, and another type that fits.
    for columns in [[("b", DataType::Long)], [("a", DataType::Integer)]] {
        tables.resolve(&target("t"), &rows(&columns)).await.unwrap();
    }
    assert_eq!((catalog.loads(), catalog.changes()), (1, 0));
}

#[tokio::test]
async fn a_missing_table_is_created() {
    let catalog = Arc::new(Catalog::default());
    let tables = resolver(&catalog, HOUR);
    let made = tables
        .resolve(&target("t"), &rows(&[("a", DataType::Long)]))
        .await
        .unwrap();
    assert_eq!((made.columns.len(), *made.table), (1, 2));
    assert_eq!((catalog.loads(), catalog.changes()), (2, 1));
}

#[tokio::test]
async fn a_change_by_another_task_is_seen_before_asking() {
    let catalog = Arc::new(Catalog::default());
    catalog.put("t", "u", &[("a", PrimitiveType::Int)]);
    let tables = resolver(&catalog, HOUR);
    let narrow = rows(&[("a", DataType::Integer)]);
    tables.resolve(&target("t"), &narrow).await.unwrap();
    catalog.put("t", "u", &[("a", PrimitiveType::Long)]);
    let wide = rows(&[("a", DataType::Long)]);
    tables.resolve(&target("t"), &wide).await.unwrap();
    assert_eq!((catalog.loads(), catalog.changes()), (2, 0));
    // The narrow rows are fitted to the new schema: a cast now.
    let cast = tables.resolve(&target("t"), &narrow).await.unwrap();
    assert_ne!(cast.columns[0].convert, super::super::evolve::Convert::Keep);
    assert_eq!(catalog.loads(), 2);
}

#[tokio::test]
async fn new_columns_change_the_table() {
    let catalog = Arc::new(Catalog::default());
    catalog.put("t", "u", &[("a", PrimitiveType::Long)]);
    let tables = resolver(&catalog, HOUR);
    let wider = rows(&[("a", DataType::Long), ("b", DataType::Long)]);
    let answer = tables.resolve(&target("t"), &wider).await.unwrap();
    assert_eq!(answer.columns.len(), 2);
    assert_eq!((catalog.loads(), catalog.changes()), (2, 1));
}

#[tokio::test]
async fn a_change_that_never_shows_ends_with_an_error() {
    let catalog = Arc::new(Catalog {
        idle: true,
        ..Catalog::default()
    });
    let tables = resolver(&catalog, HOUR);
    let answer = tables
        .resolve(&target("t"), &rows(&[("a", DataType::Long)]))
        .await;
    let Err(Refusal::Failed(error)) = answer else {
        panic!("{answer:?}");
    };
    assert!(error.to_string().contains("ns.t"), "{error}");
    assert_eq!(catalog.changes(), MAX_CHANGES);
}

#[tokio::test]
async fn a_conflict_is_kept_and_looked_at_once_per_epoch() {
    let catalog = Arc::new(Catalog::default());
    catalog.put("t", "u", &[("a", PrimitiveType::Long)]);
    let tables = resolver(&catalog, HOUR);
    let bad = rows(&[("a", DataType::Boolean)]);
    let worse = rows(&[("a", DataType::Boolean), ("b", DataType::Long)]);
    for _ in 0..3 {
        assert!(is_conflict(&tables.resolve(&target("t"), &bad).await));
    }
    assert_eq!((catalog.loads(), catalog.changes()), (1, 0));
    tables.start_epoch(Instant::now());
    for _ in 0..3 {
        assert!(is_conflict(&tables.resolve(&target("t"), &worse).await));
    }
    assert_eq!((catalog.loads(), catalog.changes()), (2, 0));
    // Good rows still go to the table.
    let good = rows(&[("a", DataType::Long)]);
    tables.resolve(&target("t"), &good).await.unwrap();
    assert_eq!(catalog.loads(), 2);
}

#[tokio::test]
async fn a_table_that_may_not_be_written_is_looked_at_once_per_epoch() {
    let catalog = Arc::new(Catalog::default());
    catalog.put("t", "u", &[("a", PrimitiveType::Long)]);
    lock(&catalog.closed).insert("t".to_owned());
    let tables = resolver(&catalog, HOUR);
    let fits = rows(&[("a", DataType::Long)]);
    let wider = rows(&[("a", DataType::Long), ("b", DataType::Long)]);
    for loads in 1..=2 {
        for rows in [&fits, &wider, &fits] {
            assert!(is_conflict(&tables.resolve(&target("t"), rows).await));
        }
        // It gets no new column either.
        assert_eq!((catalog.loads(), catalog.changes()), (loads, 0));
        tables.start_epoch(Instant::now());
    }
    lock(&catalog.closed).clear();
    tables.resolve(&target("t"), &fits).await.unwrap();
    assert_eq!((catalog.loads(), catalog.changes()), (3, 0));
}

#[tokio::test]
async fn a_conflict_from_the_catalog_is_kept() {
    let catalog = Arc::new(Catalog {
        refuse: true,
        ..Catalog::default()
    });
    catalog.put("t", "u", &[("a", PrimitiveType::Long)]);
    let tables = resolver(&catalog, HOUR);
    let wider = rows(&[("a", DataType::Long), ("b", DataType::Long)]);
    for _ in 0..3 {
        assert!(is_conflict(&tables.resolve(&target("t"), &wider).await));
    }
    assert_eq!((catalog.loads(), catalog.changes()), (1, 1));
    // The catalog is asked once more in the next epoch.
    tables.start_epoch(Instant::now());
    for _ in 0..3 {
        assert!(is_conflict(&tables.resolve(&target("t"), &wider).await));
    }
    assert_eq!(catalog.changes(), 2);
}

#[tokio::test]
async fn a_conflict_ends_when_the_table_is_changed_to_fit() {
    let catalog = Arc::new(Catalog::default());
    catalog.put("t", "u", &[("a", PrimitiveType::Long)]);
    let tables = resolver(&catalog, HOUR);
    let bad = rows(&[("a", DataType::Boolean)]);
    for loads in 1..=3 {
        for _ in 0..3 {
            assert!(is_conflict(&tables.resolve(&target("t"), &bad).await));
        }
        assert_eq!((catalog.loads(), catalog.changes()), (loads, 0));
        tables.start_epoch(Instant::now());
    }
    catalog.put("t", "u", &[("a", PrimitiveType::Boolean)]);
    tables.resolve(&target("t"), &bad).await.unwrap();
    assert_eq!((catalog.loads(), catalog.changes()), (4, 0));
}

#[tokio::test]
async fn columns_that_no_table_can_have_need_no_change() {
    let catalog = Arc::new(Catalog::default());
    let tables = resolver(&catalog, HOUR);
    let twice = rows(&[("a", DataType::Long), ("A", DataType::Long)]);
    assert!(is_conflict(&tables.resolve(&target("t"), &twice).await));
    assert_eq!((catalog.loads(), catalog.changes()), (1, 0));
}

#[tokio::test]
async fn a_failed_load_is_not_kept() {
    let catalog = Arc::new(Catalog::default());
    catalog.put("t", "u", &[("a", PrimitiveType::Long)]);
    *lock(&catalog.down) = true;
    let tables = resolver(&catalog, HOUR);
    let good = rows(&[("a", DataType::Long)]);
    let answer = tables.resolve(&target("t"), &good).await;
    assert!(matches!(answer, Err(Refusal::Failed(_))), "{answer:?}");
    assert_eq!(catalog.changes(), 0);
    *lock(&catalog.down) = false;
    tables.resolve(&target("t"), &good).await.unwrap();
}

#[tokio::test]
async fn an_epoch_drops_only_old_tables() {
    let catalog = Arc::new(Catalog::default());
    catalog.put("t", "u", &[("a", PrimitiveType::Long)]);
    let tables = resolver(&catalog, HOUR);
    let good = rows(&[("a", DataType::Long)]);
    tables.resolve(&target("t"), &good).await.unwrap();
    tables.start_epoch(Instant::now());
    tables.resolve(&target("t"), &good).await.unwrap();
    assert_eq!(catalog.loads(), 1);
    tables.start_epoch(Instant::now() + HOUR);
    {
        let kept = lock(&tables.kept);
        assert!(kept.uuids.is_empty() && kept.tables.is_empty() && kept.turns.is_empty());
    }
    tables.resolve(&target("t"), &good).await.unwrap();
    assert_eq!(catalog.loads(), 2);
}

#[tokio::test]
async fn two_names_of_one_table_share_it() {
    let catalog = Arc::new(Catalog::default());
    catalog.put("t", "u", &[("a", PrimitiveType::Long)]);
    catalog.put("T", "u", &[("a", PrimitiveType::Long)]);
    let tables = resolver(&catalog, HOUR);
    let good = rows(&[("a", DataType::Long)]);
    let lower = tables.resolve(&target("t"), &good).await.unwrap();
    let upper = tables.resolve(&target("T"), &good).await.unwrap();
    assert_eq!(lower.uuid, upper.uuid);
    assert_eq!(lock(&tables.kept).tables.len(), 1);
}

#[tokio::test]
async fn a_replaced_table_is_forgotten() {
    let catalog = Arc::new(Catalog::default());
    catalog.put("t", "old", &[("a", PrimitiveType::Long)]);
    let tables = resolver(&catalog, HOUR);
    let long = rows(&[("a", DataType::Long)]);
    tables.resolve(&target("t"), &long).await.unwrap();
    catalog.put("t", "new", &[("b", PrimitiveType::Long)]);
    let other = rows(&[("b", DataType::Long)]);
    let answer = tables.resolve(&target("t"), &other).await.unwrap();
    assert_eq!(&*answer.uuid, "new");
    let kept = lock(&tables.kept);
    assert_eq!(kept.tables.len(), 1);
}

#[tokio::test]
async fn concurrent_requests_for_a_new_table_make_one_change() {
    let catalog = Arc::new(Catalog::default());
    let tables = Arc::new(resolver(&catalog, HOUR));
    let asked: Vec<_> = (0..50)
        .map(|_| {
            let tables = Arc::clone(&tables);
            let task = async move {
                let good = rows(&[("a", DataType::Long)]);
                tables.resolve(&target("t"), &good).await.map(|r| r.uuid)
            };
            tokio::spawn(task)
        })
        .collect();
    for task in asked {
        assert_eq!(&*task.await.unwrap().unwrap(), "uuid-0");
    }
    assert_eq!((catalog.loads(), catalog.changes()), (2, 1));
}

#[tokio::test]
async fn only_the_last_used_row_types_are_kept() {
    let catalog = Arc::new(Catalog::default());
    let names: Vec<String> = (0..=MAX_ROW_TYPES).map(|i| format!("c{i}")).collect();
    let columns: Vec<_> = names
        .iter()
        .map(|n| (n.as_str(), PrimitiveType::Long))
        .collect();
    catalog.put("t", "u", &columns);
    let tables = resolver(&catalog, HOUR);
    let one = |i: usize| rows(&[(names[i].as_str(), DataType::Long)]);
    for i in 0..MAX_ROW_TYPES {
        tables.resolve(&target("t"), &one(i)).await.unwrap();
    }
    // The first is used again, so the second is the one that goes.
    tables.resolve(&target("t"), &one(0)).await.unwrap();
    let last = one(MAX_ROW_TYPES);
    tables.resolve(&target("t"), &last).await.unwrap();
    let kept = |i: usize| tables.known(&target("t"), &one(i)).is_some();
    assert_eq!((kept(0), kept(1), kept(2)), (true, false, true));
    assert_eq!(catalog.loads(), 1);
}
