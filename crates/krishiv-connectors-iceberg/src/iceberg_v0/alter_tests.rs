// SPDX-License-Identifier: Apache-2.0
//! `ALTER TABLE` on Iceberg tables (`maintenance/alter.rs`, design note `0.4-iceberg-alter.md`):
//! every golden statement of a real Spark run with Iceberg 1.12.0
//! (`tests/fixtures/iceberg-1.12.0/alter-spark-*.json`) is parsed, applied to the metadata Spark
//! started from and compared with the metadata Spark left (schemas with their field ids, specs,
//! sort orders, properties, whether anything was committed) or with Spark's error. Then the commit
//! loop: a change resolved again after a conflict, the retry budget, an unknown answer and a
//! replaced table.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::Path;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicI64};

use async_trait::async_trait;
use iceberg::io::FileIO;
use iceberg::spec::{
    NullOrder, SortDirection, SortField, SortOrder, TableMetadata, TableMetadataBuilder, Transform,
    UnboundPartitionSpec,
};
use iceberg::{TableRequirement, TableUpdate};
use krishiv_common::error::KrishivIcebergAlterUnsupported;
use krishiv_common::error::{ErrorClass, KrishivError};
use krishiv_plan::analyzer::{ColumnPosition, TableChange};
use krishiv_sql::ast::{
    AlterColumnAction, AlterTableAction, ChangeColumnAction, ColumnDef, ColumnName, Expr, ExprKind,
    Literal, Statement,
};
use krishiv_types::DataType;
use serde_json::{Value, json};

use super::commit::{CommitContext, CommitOutcome, CommitTable};
use super::commit_tests::TestClock;
use super::maintenance::alter::alter_table;

mod fields;
mod name_tests;

const UUID: &str = "9c12d441-03fe-4693-9a96-a0705ddf69c1";

/// What happens to a request before the table answers it.
enum Before {
    /// Another writer commits these updates first.
    Other(Vec<TableUpdate>),
    /// The answer is lost and the request did not land.
    Unknown,
    /// The table is dropped and created again.
    Replaced,
    /// The catalog refuses the request.
    Failed,
}

/// A table in memory that answers requests as a catalog does.
struct Memory {
    meta: Mutex<TableMetadata>,
    script: Mutex<VecDeque<Before>>,
    requests: Mutex<u32>,
    io: FileIO,
}

impl Memory {
    fn new(meta: TableMetadata) -> Self {
        Self {
            meta: Mutex::new(meta),
            script: Mutex::default(),
            requests: Mutex::default(),
            io: FileIO::new_with_memory(),
        }
    }

    fn then(self, before: Before) -> Self {
        self.script.lock().unwrap().push_back(before);
        self
    }

    fn metadata(&self) -> TableMetadata {
        self.meta.lock().unwrap().clone()
    }

    fn requests(&self) -> u32 {
        *self.requests.lock().unwrap()
    }
}

fn updated(meta: &TableMetadata, updates: Vec<TableUpdate>) -> TableMetadata {
    let refused = |spec: &UnboundPartitionSpec| {
        two_times_of_a_column(spec) || void_under_a_column_name(meta, spec)
    };
    let odd = refused(
        &meta
            .default_partition_spec()
            .as_ref()
            .clone()
            .into_unbound(),
    ) || updates
        .iter()
        .any(|u| matches!(u, TableUpdate::AddSpec { spec } if refused(spec)));
    if odd {
        return updated_past_the_builder(meta, updates);
    }
    let mut b = TableMetadataBuilder::new_from_metadata(meta.clone(), None);
    for u in updates {
        b = u.apply(b).unwrap();
    }
    b.build().unwrap().metadata
}

/// Whether iceberg-rust's builder refuses a `void` field named as a column (a dropped v1 identity field); Java's
/// catalogs take it.
fn void_under_a_column_name(meta: &TableMetadata, spec: &UnboundPartitionSpec) -> bool {
    spec.fields().iter().any(|f| {
        f.transform == Transform::Void && meta.current_schema().field_by_name(&f.name).is_some()
    })
}

/// Whether iceberg-rust's builder refuses the spec as redundant; Java's catalogs take it.
fn two_times_of_a_column(spec: &UnboundPartitionSpec) -> bool {
    let mut seen = HashSet::new();
    let time = |t: Transform| {
        matches!(
            t,
            Transform::Year | Transform::Month | Transform::Day | Transform::Hour
        )
    };
    spec.fields()
        .iter()
        .any(|f| time(f.transform) && !seen.insert(f.source_id))
}

/// `updated` for a table that has, or gets, a spec the builder refuses. The builder checks the
/// default spec whenever it builds, so it works on an unpartitioned stand-in, and the specs are written into the JSON
/// form of its result.
fn updated_past_the_builder(meta: &TableMetadata, updates: Vec<TableUpdate>) -> TableMetadata {
    const STAND_IN: i32 = -5;
    let mut default = meta.default_partition_spec_id();
    let mut last = meta.last_partition_id();
    let mut added: Vec<UnboundPartitionSpec> = Vec::new();
    let mut json = serde_json::to_value(meta).unwrap();
    let specs = json["partition-specs"].as_array_mut().unwrap();
    specs.push(json!({ "spec-id": STAND_IN, "fields": [] }));
    json["default-spec-id"] = json!(STAND_IN);
    let stand_in = serde_json::from_value(json).unwrap();
    let mut b = TableMetadataBuilder::new_from_metadata(stand_in, None);
    for u in updates {
        match u {
            TableUpdate::AddSpec { spec } => added.push(spec),
            TableUpdate::SetDefaultSpec { spec_id: -1 } => {
                default = added.last().unwrap().spec_id().unwrap();
            }
            TableUpdate::SetDefaultSpec { spec_id } => default = spec_id,
            u => b = u.apply(b).unwrap(),
        }
    }
    let mut json = serde_json::to_value(b.build().unwrap().metadata).unwrap();
    let specs = json["partition-specs"].as_array_mut().unwrap();
    specs.retain(|s| s["spec-id"] != STAND_IN);
    for spec in &added {
        last = last.max(
            spec.fields()
                .iter()
                .filter_map(|f| f.field_id)
                .max()
                .unwrap_or(0),
        );
        specs.push(serde_json::to_value(spec).unwrap());
    }
    json["default-spec-id"] = json!(default);
    json["last-partition-id"] = json!(last);
    serde_json::from_value(json).unwrap()
}

#[async_trait]
impl CommitTable for Memory {
    fn name(&self) -> String {
        "cat.db.t".to_owned()
    }

    async fn commit(
        &self,
        requirements: Vec<TableRequirement>,
        updates: Vec<TableUpdate>,
    ) -> CommitOutcome {
        *self.requests.lock().unwrap() += 1;
        let mut meta = self.meta.lock().unwrap();
        match self.script.lock().unwrap().pop_front() {
            None => {}
            Some(Before::Other(other)) => *meta = updated(&meta, other),
            Some(Before::Unknown) => return CommitOutcome::Unknown("a reset".to_owned()),
            Some(Before::Failed) => {
                let e = KrishivIcebergAlterUnsupported {
                    table: "cat.db.t".to_owned(),
                    message: "forbidden".to_owned(),
                };
                return CommitOutcome::Failed(e.into());
            }
            Some(Before::Replaced) => {
                let mut json = serde_json::to_value(&*meta).unwrap();
                json["table-uuid"] = json!("00000000-0000-4000-8000-000000000001");
                *meta = serde_json::from_value(json).unwrap();
            }
        }
        if requirements.iter().any(|r| r.check(Some(&meta)).is_err()) {
            return CommitOutcome::Conflict {
                stale: false,
                class: None,
            };
        }
        *meta = updated(&meta, updates);
        CommitOutcome::Committed(Box::new(meta.clone()))
    }

    async fn load(&self, _all_snapshots: bool) -> Result<TableMetadata, KrishivError> {
        Ok(self.metadata())
    }
}

fn run(on: &Memory, changes: &[TableChange]) -> Result<(), KrishivError> {
    run_with(on, changes, false)
}

fn run_with(
    on: &Memory,
    changes: &[TableChange],
    case_sensitive: bool,
) -> Result<(), KrishivError> {
    let clock = TestClock {
        now: AtomicI64::new(0),
        waits: Mutex::default(),
        max_jitter: AtomicBool::new(false),
    };
    let cx = CommitContext {
        io: &on.io,
        clock: &clock,
        max_metadata_bytes: 1 << 20,
    };
    futures::executor::block_on(alter_table(on, cx, changes, case_sensitive))
}

/// Table metadata of a golden state, which records only what `ALTER TABLE` can change.
fn metadata_of(state: &Value) -> TableMetadata {
    let mut json = state.clone();
    let map = json.as_object_mut().unwrap();
    for (key, value) in [
        ("table-uuid", json!(UUID)),
        ("location", json!("file:/wh/db/t")),
        ("last-sequence-number", json!(0)),
        ("last-updated-ms", json!(1000)),
        ("snapshots", json!([])),
        ("snapshot-log", json!([])),
        ("metadata-log", json!([])),
        ("refs", json!({})),
    ] {
        map.insert(key.to_owned(), value);
    }
    if state["format-version"] == 3 {
        map.insert("next-row-id".to_owned(), json!(0));
    }
    serde_json::from_value(json).unwrap()
}

/// The parts of the metadata that the goldens compare.
fn state_of(meta: &TableMetadata) -> BTreeMap<&'static str, Value> {
    let json = serde_json::to_value(meta).unwrap();
    [
        ("format-version", ""),
        ("last-column-id", ""),
        ("current-schema-id", ""),
        ("schemas", "schema-id"),
        ("default-spec-id", ""),
        ("partition-specs", "spec-id"),
        ("last-partition-id", ""),
        ("default-sort-order-id", ""),
        ("sort-orders", "order-id"),
        ("properties", ""),
    ]
    .into_iter()
    .map(|(key, id)| {
        let mut value = json[key].clone();
        if let Some(list) = value.as_array_mut() {
            list.sort_by_key(|v| v[id].as_i64());
        }
        (key, value)
    })
    .collect()
}

/// An error's text without its class and SQLSTATE; Spark's without its plan too.
fn text(message: &str) -> &str {
    let m = match message.split_once("] ") {
        Some((class, m)) if class.starts_with('[') => m,
        _ => message,
    };
    let m = m.split(" SQLSTATE").next().unwrap_or(m);
    m.split("; line 1 pos").next().unwrap_or(m)
}

fn path_of(column: &ColumnName) -> Vec<String> {
    match column {
        ColumnName::Ident(i) => vec![i.value.clone()],
        ColumnName::Path(parts) => parts.iter().map(|p| p.value.clone()).collect(),
        other => panic!("{other:?}"),
    }
}

fn leaf_of(column: &ColumnName) -> String {
    path_of(column).pop().unwrap()
}

fn position_of(action: &ChangeColumnAction) -> ColumnPosition {
    match action {
        ChangeColumnAction::First => ColumnPosition::First,
        ChangeColumnAction::After(c) => ColumnPosition::After(leaf_of(c)),
        other => panic!("{other:?}"),
    }
}

fn add(def: &ColumnDef, position: Option<&ChangeColumnAction>, sql: &str) -> TableChange {
    let (data_type, declared) = def.data_type.to_column_type().unwrap();
    TableChange::AddColumn {
        path: path_of(&def.name),
        data_type,
        declared,
        nullable: !def.not_null,
        comment: def.comment.clone(),
        position: position.map(position_of),
        default: def.default.as_ref().map(|e| source(e, sql)),
    }
}

fn source(e: &Expr, sql: &str) -> String {
    sql[e.span.start..e.span.end].to_owned()
}

/// The changes a golden statement asks for, as the session translates them (its own tests cover
/// that translation); `None` for a statement that this release does not send to the connector.
fn changes_of(sql: &str) -> Option<Vec<TableChange>> {
    if let Some(changes) = unparsed(sql) {
        return Some(changes);
    }
    let options = krishiv_sql::ParserOptions::default();
    let Statement::AlterTable(alter) = krishiv_sql::parse_statement(sql, &options).ok()? else {
        return None;
    };
    changes_of_action(&alter.action, sql)
}

fn changes_of_action(action: &AlterTableAction, sql: &str) -> Option<Vec<TableChange>> {
    let nullability = |path, nullable| TableChange::UpdateColumnNullability { path, nullable };
    let comment_on = |path, comment: &String| TableChange::UpdateColumnComment {
        path,
        comment: Some(comment.clone()),
    };
    let key_of = |o: &krishiv_sql::ast::TableOption| {
        let parts: Vec<&str> = o.key.parts.iter().map(|p| p.value.as_str()).collect();
        parts.join(".")
    };
    Some(match action {
        AlterTableAction::AddColumns(defs, positions) => defs
            .iter()
            .zip(positions)
            .map(|(def, position)| add(def, position.as_ref(), sql))
            .collect(),
        AlterTableAction::DropColumns(columns, if_exists) => columns
            .iter()
            .map(|c| TableChange::DeleteColumn {
                path: path_of(c),
                if_exists: *if_exists,
            })
            .collect(),
        AlterTableAction::RenameColumn { from, to, .. } => vec![TableChange::RenameColumn {
            path: path_of(from),
            new_name: leaf_of(to),
        }],
        AlterTableAction::ChangeColumn { name, action, .. } => {
            let path = path_of(name);
            let retype = |path, spec: &krishiv_sql::ast::DataTypeSpec| {
                let (data_type, declared) = spec.to_column_type().unwrap();
                TableChange::UpdateColumnType {
                    path,
                    data_type,
                    declared,
                }
            };
            if let ChangeColumnAction::Hive {
                data_type,
                comment,
                position,
            } = action
            {
                let mut changes = vec![retype(path.clone(), data_type)];
                changes.extend(comment.as_ref().map(|c| comment_on(path.clone(), c)));
                changes.extend(position.as_deref().map(|place| {
                    TableChange::UpdateColumnPosition {
                        path,
                        position: position_of(place),
                    }
                }));
                return Some(changes);
            }
            vec![match action {
                ChangeColumnAction::Type(spec) => retype(path, spec),
                ChangeColumnAction::Comment(c) => comment_on(path, c),
                ChangeColumnAction::SetNotNull => nullability(path, false),
                ChangeColumnAction::DropNotNull => nullability(path, true),
                place => TableChange::UpdateColumnPosition {
                    path,
                    position: position_of(place),
                },
            }]
        }
        AlterTableAction::AlterColumn { name, action, .. } => {
            let path = path_of(name);
            vec![match action {
                AlterColumnAction::Comment(c) => comment_on(path, c),
                AlterColumnAction::SetNotNull => nullability(path, false),
                AlterColumnAction::DropNotNull => nullability(path, true),
                AlterColumnAction::SetDefault(e) => TableChange::UpdateColumnDefault {
                    path,
                    default: Some(source(e, sql)),
                },
                AlterColumnAction::DropDefault => TableChange::UpdateColumnDefault {
                    path,
                    default: None,
                },
                _ => return None,
            }]
        }
        AlterTableAction::SetTblProperties(options) => options
            .iter()
            .map(|o| TableChange::SetProperty {
                key: key_of(o),
                value: o
                    .value
                    .as_ref()
                    .map_or_else(String::new, |v| match &v.kind {
                        ExprKind::Literal(Literal::String(s)) => s.clone(),
                        _ => source(v, sql),
                    }),
            })
            .collect(),
        AlterTableAction::UnsetTblProperties { keys, .. } => keys
            .iter()
            .map(|o| TableChange::RemoveProperty { key: key_of(o) })
            .collect(),
        AlterTableAction::SetComment(comment) => {
            vec![set("comment", comment.as_deref().unwrap_or_default())]
        }
        AlterTableAction::AlterColumns(actions) => {
            let changes: Option<Vec<_>> =
                actions.iter().map(|a| changes_of_action(a, sql)).collect();
            changes?.concat()
        }
        AlterTableAction::ReplaceColumns(defs) => std::iter::once(TableChange::DeleteAllColumns)
            .chain(defs.iter().map(|def| add(def, None, sql)))
            .collect(),
        AlterTableAction::PartitionField(change) => vec![fields::partition_field(change, sql)],
        AlterTableAction::WriteOrder(spec) => fields::write_order(spec, sql),
        AlterTableAction::IdentifierFields(f) => vec![fields::identifier_fields(f)],
        _ => return None,
    })
}

/// The changes of golden statements whose grammar the parser lacks (#1459, PR B): the connector answers them all the
/// same.
fn unparsed(sql: &str) -> Option<Vec<TableChange>> {
    let path = |dotted: &str| dotted.split('.').map(str::to_owned).collect::<Vec<_>>();
    let drop = |dotted, if_exists| TableChange::DeleteColumn {
        path: path(dotted),
        if_exists,
    };
    let rename = |from, to: &str| TableChange::RenameColumn {
        path: path(from),
        new_name: to.to_owned(),
    };
    Some(match sql.strip_prefix("ALTER TABLE cat.db.t ")? {
        "DROP COLUMN IF EXISTS nope" => vec![drop("nope", true)],
        "DROP COLUMNS IF EXISTS (nope, n)" => vec![drop("nope", true), drop("n", true)],
        "DROP COLUMN p.x" => vec![drop("p.x", false)],
        "DROP COLUMN e.element" => vec![drop("e.element", false)],
        "DROP COLUMN l.element.a" => vec![drop("l.element.a", false)],
        "RENAME COLUMN p.x TO xx" => vec![rename("p.x", "xx")],
        "RENAME COLUMN p.x TO w" => vec![rename("p.x", "w")],
        _ => return None,
    })
}

/// Golden cases that are not the connector's to answer, each with the reason.
fn left_out(profile: &str, id: &str) -> Option<&'static str> {
    Some(match id {
        "alter.several" if profile == "3.5.9" => "Spark 3.5's parser refuses the statement",
        "part.void" => "the session refuses ADD and DROP PARTITION",
        "part.v1-drop" => "iceberg-rust refuses a void field named as its source column",
        "comment.on-column" | "props.spark-reserved" => "Spark's parser refuses the statement",
        "missing.table" => "the session finds no table",
        "location.set" => "the refusal of a Hadoop catalog only",
        _ => return None,
    })
}

fn golden(profile: &str) -> Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
        "../../tests/fixtures/iceberg-1.12.0/alter-spark-{profile}.json"
    ));
    serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap()
}

/// Where Krishiv's refusal deliberately reads another way than Spark's (MAP.md, `ALTER TABLE`):
/// Spark's text turned into the one Krishiv must give.
fn expected(spark: &str, changes: &[TableChange]) -> String {
    // The object hash of a Java class: Krishiv names the column instead.
    if spark.starts_with("Cannot apply unknown table change: ")
        && spark.contains("TableChange$UpdateColumnDefaultValue@")
        && let [TableChange::UpdateColumnDefault { path, .. }] = changes
    {
        return format!(
            "Cannot apply unknown table change: the default value of column {}",
            path.join(".")
        );
    }
    spark
        // Krishiv reads and writes format versions up to 3.
        .replace(
            "unsupported format version: v9 (supported: v4)",
            "unsupported format version: v9 (supported: v3)",
        )
        // Spark 3.5's wording of `COLUMN_ALREADY_EXISTS`, which it follows with the plan.
        .split(".;\nAddColumns ")
        .next()
        .unwrap_or_default()
        .replace("Consider to choose another name", "Choose another name")
}

/// 3.5 ends some messages without the period that 4.x writes (`expected` cuts them at the plan).
fn without_period(message: &str) -> &str {
    message.strip_suffix('.').unwrap_or(message)
}

/// One golden step on the state before it: the first difference from Spark, if any.
fn difference(before: &Value, step: &Value, changes: &[TableChange]) -> Option<String> {
    let table = Memory::new(metadata_of(before));
    let got = run(&table, changes);
    let committed = table.requests() > 0;
    let Some(error) = step.get("error") else {
        if let Err(e) = got {
            return Some(format!("refused: {e}"));
        }
        if committed != step["committed"] {
            return Some(format!("committed: {committed}"));
        }
        let want = state_of(&metadata_of(step.get("after").unwrap_or(before)));
        return state_of(&table.metadata())
            .into_iter()
            .find(|(key, value)| want[key] != *value)
            .map(|(key, value)| format!("{key}: {value}\n    Spark: {}", want[key]));
    };
    let Err(e) = got else {
        return Some(format!("not refused, Spark: {}", error["message"]));
    };
    let shown = e.to_string();
    let spark = text(error["message"].as_str().unwrap_or_default());
    let same = match error["condition"].as_str() {
        // The class registry is the union of Spark 4.2.1 and 4.3.0, so 3.5's older names give their successors;
        // 3.5 prints the struct without `NOT NULL`.
        Some("FIELDS_ALREADY_EXISTS") => {
            shown.starts_with("[FIELD_ALREADY_EXISTS]")
                && text(&shown).replace(" NOT NULL", "") == spark
        }
        Some("_LEGACY_ERROR_TEMP_1331") => {
            let last = spark
                .strip_prefix("Missing field ")
                .and_then(|m| m.split(" in table").next())
                .and_then(|name| name.rsplit('.').next());
            let Some(last) = last else {
                return Some(format!("no field name in Spark's message: {spark}"));
            };
            shown.starts_with("[UNRESOLVED_COLUMN.WITH_SUGGESTION]")
                && shown.contains(&format!("`{last}`"))
        }
        Some(class) if !class.starts_with("_LEGACY") || class == "_LEGACY_ERROR_TEMP_2330" => {
            // A legacy class is not shown before its message.
            let named = if class.starts_with("_LEGACY") {
                e.error_class().name() == class
            } else {
                shown.starts_with(&format!("[{class}]"))
            };
            named && without_period(text(&shown)) == without_period(&expected(spark, changes))
        }
        _ => {
            let spark = spark
                .strip_prefix("Unsupported table change: ")
                .unwrap_or(spark);
            e.error_class() == ErrorClass::KrishivIcebergAlterUnsupported
                && text(&shown).ends_with(&format!(": {}", expected(spark, changes)))
        }
    };
    (!same || committed).then(|| format!("{shown}\n    Spark: {spark}"))
}

/// Replays a profile's cases; every difference is listed, not only the first.
fn replay(profile: &str) {
    let golden = golden(profile);
    let (mut wrong, mut replayed) = (Vec::new(), 0);
    for case in golden["cases"].as_array().unwrap() {
        let id = case["id"].as_str().unwrap();
        if left_out(profile, id).is_some() {
            continue;
        }
        let mut before = &case["before"];
        for step in case["steps"].as_array().unwrap() {
            let sql = step["sql"].as_str().unwrap();
            if !sql.starts_with("SELECT") {
                match changes_of(sql) {
                    Some(changes) => {
                        replayed += 1;
                        if let Some(d) = difference(before, step, &changes) {
                            wrong.push(format!("{id}: {sql}\n    {d}"));
                        }
                    }
                    None => wrong.push(format!("{id}: {sql}\n    not translated")),
                }
            }
            before = step.get("after").unwrap_or(before);
        }
    }
    assert!(
        wrong.is_empty(),
        "{profile}: {} of {replayed} differ\n{}",
        wrong.len(),
        wrong.join("\n")
    );
    assert!(replayed > 80, "{profile}: only {replayed} steps replayed");
}

#[test]
fn spark_3_5_goldens() {
    replay("3.5.9");
}

#[test]
fn spark_4_0_goldens() {
    replay("4.0.0");
}

#[test]
fn spark_4_1_goldens() {
    replay("4.1.0");
}

fn set(key: &str, value: &str) -> TableChange {
    TableChange::SetProperty {
        key: key.to_owned(),
        value: value.to_owned(),
    }
}

fn add_int(name: &str) -> TableChange {
    TableChange::AddColumn {
        path: vec![name.to_owned()],
        data_type: DataType::Integer,
        declared: None,
        nullable: true,
        comment: None,
        position: None,
        default: None,
    }
}

/// The table most golden cases start from.
fn base() -> TableMetadata {
    let golden = golden("4.1.0");
    let cases = golden["cases"].as_array().unwrap();
    let case = cases.iter().find(|c| c["id"] == "add.one").unwrap();
    metadata_of(&case["before"])
}

/// The updates another writer's `changes` would commit on `meta`.
fn others(meta: &TableMetadata, changes: &[TableChange]) -> Before {
    let request = super::maintenance::alter::resolve("cat.db.t", meta, changes, false).unwrap();
    Before::Other(request.unwrap().1)
}

/// `ALTER COLUMN .. TYPE` with a nested or interval type is refused with Spark's class for that
/// type, whatever the column's type is, and nothing is sent to the catalog.
#[test]
fn a_column_does_not_take_a_nested_or_interval_type() {
    for (to, class) in [
        ("struct<x: int>", "CANNOT_UPDATE_FIELD.STRUCT_TYPE"),
        ("array<bigint>", "CANNOT_UPDATE_FIELD.ARRAY_TYPE"),
        ("map<string, int>", "CANNOT_UPDATE_FIELD.MAP_TYPE"),
        ("interval day", "CANNOT_UPDATE_FIELD.INTERVAL_TYPE"),
        ("interval year", "CANNOT_UPDATE_FIELD.INTERVAL_TYPE"),
        ("interval", "CANNOT_UPDATE_FIELD.INTERVAL_TYPE"),
    ] {
        let sql = format!("ALTER TABLE cat.db.t ALTER COLUMN id TYPE {to}");
        let table = Memory::new(base());
        let e = run(&table, &changes_of(&sql).unwrap()).unwrap_err();
        assert_eq!(e.error_class().name(), class, "{to}");
        assert_eq!(e.sql_state(), Some("0A000"), "{to}");
        assert_eq!(table.requests(), 0, "{to}");
    }
}

/// A column added by another writer between the load and the commit keeps its id: the change is
/// resolved again on the new schema.
#[test]
fn a_conflict_resolves_the_change_again() {
    let table = Memory::new(base()).then(others(&base(), &[add_int("theirs")]));
    run(&table, &[add_int("ours")]).unwrap();
    assert_eq!(table.requests(), 2);
    let meta = table.metadata();
    let schema = meta.current_schema();
    let last = base().last_column_id();
    assert_eq!(schema.field_by_name("theirs").unwrap().id, last + 1);
    assert_eq!(schema.field_by_name("ours").unwrap().id, last + 2);
    assert_eq!(meta.last_column_id(), last + 2);
}

/// A statement that leaves the schema as it is still writes the name mapping, from the schema it
/// read: another writer's new column makes it conflict, and stays in the mapping.
#[test]
fn a_rewritten_name_mapping_keeps_another_writers_column() {
    let key = "schema.name-mapping.default";
    let mapping = json!([{"field-id": 1, "names": ["id"]}]).to_string();
    let Before::Other(updates) = others(&base(), &[set(key, &mapping)]) else {
        unreachable!()
    };
    let meta = updated(&base(), updates);
    let table = Memory::new(meta.clone()).then(others(&meta, &[add_int("theirs")]));
    let same = TableChange::UpdateColumnComment {
        path: vec!["id".to_owned()],
        comment: None,
    };
    run(&table, &[same]).unwrap();
    // The refused one: the other writer rewrote the mapping too, so the second resolve has nothing left to write.
    assert_eq!(table.requests(), 1);
    let after = table.metadata();
    let theirs = after.current_schema().field_by_name("theirs").unwrap().id;
    let mapping: Value = serde_json::from_str(&after.properties()[key]).unwrap();
    let kept = mapping.as_array().unwrap().iter();
    assert!(
        kept.clone()
            .any(|f| f["field-id"] == theirs && f["names"] == json!(["theirs"])),
        "{mapping}"
    );
}

/// The same column added by both: the second one is refused, as it would be run after the first.
#[test]
fn a_conflict_can_make_the_change_invalid() {
    let table = Memory::new(base()).then(others(&base(), &[add_int("c")]));
    let e = run(&table, &[add_int("c")]).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::FieldAlreadyExists);
    assert_eq!(table.requests(), 1);
}

/// Another writer's property does not disturb this one's.
#[test]
fn properties_of_two_writers_are_both_kept() {
    let table = Memory::new(base()).then(others(&base(), &[set("theirs", "1")]));
    run(&table, &[set("ours", "2")]).unwrap();
    assert_eq!(table.requests(), 1);
    assert_eq!(table.metadata().properties()["theirs"], "1");
    assert_eq!(table.metadata().properties()["ours"], "2");
}

#[test]
fn the_later_of_two_writers_of_one_property_wins() {
    let table = Memory::new(base()).then(others(&base(), &[set("k", "theirs")]));
    run(&table, &[set("k", "ours")]).unwrap();
    assert_eq!(table.metadata().properties()["k"], "ours");
}

#[test]
fn the_retry_budget_ends_the_loop() {
    let mut meta = base();
    let mut table = Memory::new(meta.clone());
    for i in 0..6 {
        let change = [add_int(&format!("c{i}"))];
        let other = others(&meta, &change);
        let Before::Other(updates) = &other else {
            unreachable!()
        };
        meta = updated(&meta, updates.clone());
        table = table.then(other);
    }
    let e = run(&table, &[add_int("ours")]).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivIcebergAlterCommitFailed);
    assert_eq!(e.sql_state(), Some("40001"));
    // `commit.retry.num-retries` is 4: the first request and four more.
    assert_eq!(table.requests(), 5);
}

#[test]
fn an_unknown_answer_is_not_sent_again() {
    let table = Memory::new(base()).then(Before::Unknown);
    let e = run(&table, &[set("k", "v")]).unwrap_err();
    assert_eq!(
        e.error_class(),
        ErrorClass::KrishivIcebergAlterCommitStateUnknown
    );
    assert_eq!(e.sql_state(), Some("40003"));
    assert_eq!(table.requests(), 1);
}

#[test]
fn a_replaced_table_is_not_changed() {
    let table = Memory::new(base()).then(Before::Replaced);
    let e = run(&table, &[set("k", "v")]).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivCatalogTableUnsupported);
    assert_eq!(table.requests(), 1);
    assert!(!table.metadata().properties().contains_key("k"));
}

/// A refusal of the catalog is returned as it is, after one request.
#[test]
fn a_refused_request_is_returned() {
    let table = Memory::new(base()).then(Before::Failed);
    let e = run(&table, &[set("k", "v")]).unwrap_err();
    assert!(e.to_string().contains("forbidden"), "{e}");
    assert_eq!(table.requests(), 1);
}

fn drop_n() -> TableChange {
    TableChange::DeleteColumn {
        path: vec!["n".to_owned()],
        if_exists: false,
    }
}

/// The id of column `n` in [`base`].
fn n_id() -> i32 {
    base().current_schema().field_by_name("n").unwrap().id
}

/// Another writer partitions by a column while this one drops it: the drop is resolved again and refused.
#[test]
fn a_column_another_writer_partitions_by_is_not_dropped() {
    let spec = UnboundPartitionSpec::builder()
        .add_partition_field(n_id(), "n", Transform::Identity)
        .unwrap()
        .build();
    let table = Memory::new(base()).then(Before::Other(vec![
        TableUpdate::AddSpec { spec },
        TableUpdate::SetDefaultSpec { spec_id: -1 },
    ]));
    let e = run(&table, &[drop_n()]).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivIcebergAlterUnsupported);
    assert_eq!(table.requests(), 1);
    let meta = table.metadata();
    assert!(meta.current_schema().field_by_name("n").is_some());
}

/// The same with a write order.
#[test]
fn a_column_another_writer_sorts_by_is_not_dropped() {
    let sort_order = SortOrder::builder()
        .with_order_id(1)
        .with_sort_field(
            SortField::builder()
                .source_id(n_id())
                .transform(Transform::Identity)
                .direction(SortDirection::Ascending)
                .null_order(NullOrder::First)
                .build(),
        )
        .build_unbound()
        .unwrap();
    let table = Memory::new(base()).then(Before::Other(vec![
        TableUpdate::AddSortOrder { sort_order },
        TableUpdate::SetDefaultSortOrder { sort_order_id: -1 },
    ]));
    let e = run(&table, &[drop_n()]).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivIcebergAlterUnsupported);
    assert_eq!(table.requests(), 1);
    let meta = table.metadata();
    assert!(meta.current_schema().field_by_name("n").is_some());
}

/// A `VARIANT` column, at the top or nested, is refused before any request.
#[test]
fn a_variant_column_is_not_added() {
    for sql in [
        "ALTER TABLE cat.db.t ADD COLUMN v VARIANT",
        "ALTER TABLE cat.db.t ADD COLUMN v ARRAY<VARIANT>",
    ] {
        let table = Memory::new(base());
        let e = run(&table, &changes_of(sql).unwrap()).unwrap_err();
        assert_eq!(
            e.error_class(),
            ErrorClass::KrishivIcebergAlterUnsupported,
            "{sql}"
        );
        assert_eq!(table.requests(), 0, "{sql}");
    }
}

/// Iceberg 1.12.0 widens no `date`, whatever the format version: the change is refused before any request.
#[test]
fn a_date_column_does_not_become_a_timestamp() {
    let day = TableChange::AddColumn {
        path: vec!["day".to_owned()],
        data_type: DataType::Date,
        declared: None,
        nullable: true,
        comment: None,
        position: None,
        default: None,
    };
    for (to, name) in [
        (DataType::Timestamp, "timestamptz"),
        (DataType::TimestampNtz, "timestamp"),
    ] {
        let table = Memory::new(base());
        run(&table, std::slice::from_ref(&day)).unwrap();
        let before = table.requests();
        let change = TableChange::UpdateColumnType {
            path: vec!["day".to_owned()],
            data_type: to,
            declared: None,
        };
        let e = run(&table, &[change]).unwrap_err().to_string();
        let expected = format!("Cannot change column type: day: date -> {name}");
        assert!(e.contains(&expected), "{e}");
        assert_eq!(table.requests(), before, "{name}");
    }
}

/// A retry property that is not a number fails other writes, not the statement that removes it.
#[test]
fn an_invalid_retry_property_can_be_removed() {
    let key = "commit.retry.num-retries";
    let bad = HashMap::from([(key.to_owned(), "many".to_owned())]);
    let meta = updated(&base(), vec![TableUpdate::SetProperties { updates: bad }]);
    let table = Memory::new(meta);
    run(
        &table,
        &[TableChange::RemoveProperty {
            key: key.to_owned(),
        }],
    )
    .unwrap();
    assert!(!table.metadata().properties().contains_key(key));
}

/// A renamed column's metrics mode replaces one left under the new name, as in Java.
#[test]
fn a_renamed_column_takes_its_metrics_mode_along() {
    let key = |c: &str| format!("write.metadata.metrics.column.{c}");
    let modes = HashMap::from([(key("n"), "full".to_owned()), (key("m"), "none".to_owned())]);
    let meta = updated(&base(), vec![TableUpdate::SetProperties { updates: modes }]);
    let table = Memory::new(meta);
    let rename = TableChange::RenameColumn {
        path: vec!["n".to_owned()],
        new_name: "m".to_owned(),
    };
    run(&table, &[rename]).unwrap();
    let meta = table.metadata();
    assert_eq!(meta.properties().get(&key("m")).unwrap(), "full");
    assert!(!meta.properties().contains_key(&key("n")));
}
