// SPDX-License-Identifier: Apache-2.0
//! A read's time-travel clause through analysis (D1 part B, ADR 0037 §4): what the catalog is asked
//! for (a version as written, a constant `TIMESTAMP AS OF` as micros, cast with ANSI off in the
//! session zone), the refusal of what does not fold, and the pins by table and resolved selector.
//! The `timestampAsOf` option text takes the same cast.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use krishiv_common::error::{ErrorClass, KrishivError, KrishivTimeTravelNotFound};
use krishiv_types::DataType;

use super::analyzer::{resolved_ids, run};
use super::dsl::{add, c, date, f, int, s};
use crate::analyzer::testing::context;
use crate::analyzer::{
    AccessDecision, AccessPolicy, AnalysisContext, AnalysisError, AnalyzedPlan, BoxFuture, Catalog,
    CatalogResolver, MemoryCatalog, NameForm, PolicyVersion, Principal, Privilege, ResolutionConf,
    RowColumnPolicy, Securable, SessionZone, TableColumn, TableIdent, TableMeta,
    pin_without_time_travel, timestamp_micros,
};
use crate::{
    Canonical, Expr, JoinCondition, JoinKind, Literal, LogicalPlan, Pin, PlanNode, ReadSource,
    TableRead, TableVersion, TableVersionSpec, TimeTravel, TimeTravelOption, WriteBranchRequest,
};

/// 2024-01-01 00:00:00 UTC.
const NEW_YEAR_UTC: i64 = 1_704_067_200_000_000;
const HOUR: i64 = 3_600_000_000;

fn memory() -> MemoryCatalog {
    MemoryCatalog::new("spark_catalog").with_table(
        &["default"],
        "t",
        vec![TableColumn::new("a".to_owned(), DataType::Integer, true)],
        None,
    )
}

/// The table `t` with time travel: `main` is its current state (snapshot 7, schema 2), `b` a branch
/// at snapshot 5, `tag` and every timestamp snapshot 5 with its own schema 1, a number that
/// snapshot. Every request is recorded.
/// `t.branch_<b>` selects a branch of it, and only `b` exists; `t.branch_real` is a table of its own and
/// `t.branch_gone` is answered with no table, as Iceberg answers a missing tag before Spark 4.1.
struct Travelling {
    table: MemoryCatalog,
    asked: Mutex<Vec<TableRead>>,
}

impl Travelling {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            table: memory(),
            asked: Mutex::new(Vec::new()),
        })
    }

    fn asked(&self) -> Vec<TableRead> {
        self.asked.lock().unwrap().clone()
    }
}

fn pin(version: i64, schema: i32) -> Pin {
    Pin {
        version: TableVersion(version),
        schema_id: Some(schema),
    }
}

impl Catalog for Travelling {
    fn name(&self) -> &str {
        self.table.name()
    }

    fn epoch(&self) -> u64 {
        self.table.epoch()
    }

    fn base_tables(&self, id: &TableIdent) -> Vec<TableIdent> {
        let Some((name, namespace)) = id.namespace.split_last() else {
            return Vec::new();
        };
        let selects = !namespace.is_empty()
            && (id.name.starts_with("branch_") || id.name.eq_ignore_ascii_case("files"));
        let base = selects.then(|| TableIdent {
            catalog: id.catalog.clone(),
            namespace: namespace.to_vec(),
            name: name.clone(),
        });
        base.into_iter().collect()
    }

    fn load_table<'a>(
        &'a self,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        self.asked.lock().unwrap().push(read.clone());
        if let Some(base) = self.base_tables(id).pop() {
            return Box::pin(async move {
                if id.name.eq_ignore_ascii_case("files") {
                    // Derived from the version asked for, as the table itself answers it.
                    let meta = self.load_table(&base, read, form).await?;
                    return Ok(meta.map(|m| TableMeta {
                        canonical: Canonical::Metadata {
                            table: "files".to_owned(),
                            of: Box::new(m.canonical.clone()),
                        },
                        columns: vec![m.columns[0].clone()],
                        ..m
                    }));
                }
                let meta = self
                    .table
                    .load_table(&base, TableRead::Current, form)
                    .await?;
                match (meta, id.name.as_str()) {
                    (None, _) | (_, "branch_gone") => Ok(None),
                    (Some(m), "branch_b") => Ok(Some(TableMeta {
                        pin: Some(pin(5, 2)),
                        canonical: Canonical::Branch("b".to_owned()),
                        ..m
                    })),
                    (Some(m), "branch_real") => Ok(Some(TableMeta {
                        ident: id.clone(),
                        ..m
                    })),
                    _ => Err(KrishivTimeTravelNotFound {
                        message: "no such branch".to_owned(),
                    }
                    .into()),
                }
            });
        }
        let (canonical, pin) = match read {
            TableRead::Current | TableRead::WriteBranch(_) | TableRead::SessionBranch(_) => {
                (Canonical::Current, pin(7, 2))
            }
            // The selector behind a pin is not known here.
            TableRead::Pinned(pin) => (Canonical::Current, pin),
            TableRead::Spec(TableVersionSpec::TimestampMicros(_)) => {
                (Canonical::Snapshot(5), pin(5, 1))
            }
            TableRead::Spec(TableVersionSpec::Version(v)) => match v.as_str() {
                "main" => (Canonical::Current, pin(7, 2)),
                "b" => (Canonical::Branch(v), pin(5, 2)),
                "tag" => (Canonical::Snapshot(5), pin(5, 1)),
                n => {
                    let n = n.parse().unwrap();
                    (Canonical::Snapshot(n), pin(n, 1))
                }
            },
            TableRead::Spec(TableVersionSpec::ReaderOptions { .. }) => {
                unreachable!("no test here reads through reader options")
            }
        };
        Box::pin(async move {
            let meta = self.table.load_table(id, TableRead::Current, form).await?;
            Ok(meta.map(|m| TableMeta {
                pin: Some(pin),
                canonical,
                ..m
            }))
        })
    }
}

struct Only(Arc<Travelling>, Vec<String>);

impl CatalogResolver for Only {
    fn current_catalog(&self) -> &str {
        self.0.name()
    }

    fn current_namespace(&self) -> &[String] {
        &self.1
    }

    fn catalog(&self, name: &str) -> Option<Arc<dyn Catalog>> {
        (name == self.0.name()).then(|| Arc::clone(&self.0) as Arc<dyn Catalog>)
    }

    fn epoch(&self) -> u64 {
        0
    }
}

fn travelling(catalog: &Arc<Travelling>, conf: ResolutionConf) -> AnalysisContext {
    let mut ctx = context(memory(), conf);
    ctx.catalogs = Arc::new(Only(Arc::clone(catalog), vec!["default".to_owned()]));
    ctx
}

fn read(travel: Option<TimeTravel>) -> LogicalPlan {
    LogicalPlan::new(PlanNode::Read(ReadSource::Table {
        time_travel: travel,
        name: vec!["t".to_owned()],
        options: BTreeMap::new(),
    }))
}

fn version(v: &str) -> Option<TimeTravel> {
    Some(TimeTravel::Spec(TableVersionSpec::Version(v.to_owned())))
}

/// A cross join of a read of `t` per clause, analyzed over [`Travelling`].
fn joined(travels: Vec<Option<TimeTravel>>) -> (AnalyzedPlan, Vec<TableRead>) {
    let catalog = Travelling::new();
    let plan = travels
        .into_iter()
        .map(read)
        .reduce(|l, r| l.join(r, JoinKind::Cross, JoinCondition::None))
        .unwrap();
    let analyzed = run(plan, &travelling(&catalog, ResolutionConf::default())).unwrap();
    (analyzed, catalog.asked())
}

fn pins(a: &AnalyzedPlan) -> Vec<(Canonical, Pin)> {
    a.pins
        .iter()
        .map(|(k, p)| (k.canonical.clone(), *p))
        .collect()
}

/// `spark.wap.branch` reaches the catalog with a read that selects no version, and only with it.
#[test]
fn the_session_branch_is_asked_for_only_without_a_version() {
    let asked = |travel| {
        let catalog = Travelling::new();
        let mut ctx = travelling(&catalog, ResolutionConf::default());
        ctx.wap_branch = Some("b".into());
        run(read(travel), &ctx).unwrap();
        catalog.asked()
    };
    assert_eq!(asked(None), [TableRead::SessionBranch("b".into())]);
    assert!(matches!(
        asked(version("1")).as_slice(),
        [TableRead::Spec(_)]
    ));
}

/// A branch is known by its name as written: `t.branch_b.a` and `branch_b.a` resolve, `t.a` does
/// not. A table of its own, or a version clause, keeps the table's name.
#[test]
fn a_selector_in_the_name_qualifies_the_columns() {
    let select = |name: &[&str], travel, column| {
        let plan = LogicalPlan::new(PlanNode::Read(ReadSource::Table {
            time_travel: travel,
            name: name.iter().map(|&p| p.to_owned()).collect(),
            options: BTreeMap::new(),
        }));
        let ctx = travelling(&Travelling::new(), ResolutionConf::default());
        run(plan.project(vec![c(column)]), &ctx).map_err(|e| e.error.error_class().name())
    };
    let unresolved = "UNRESOLVED_COLUMN.WITH_SUGGESTION";
    for name in [
        &["default", "t", "branch_b"][..],
        &["spark_catalog", "default", "t", "branch_b"],
    ] {
        for column in [
            "a",
            "branch_b.a",
            "t.branch_b.a",
            "default.t.branch_b.a",
            "spark_catalog.default.t.branch_b.a",
        ] {
            let resolved = select(name, None, column).map(|p| p.output[0].name.clone());
            assert_eq!(resolved.as_deref(), Ok("a"), "{name:?} {column}");
        }
        for column in ["t.a", "default.t.a", "spark_catalog.default.t.a"] {
            let class = select(name, None, column).err();
            assert_eq!(class, Some(unresolved), "{name:?} {column}");
        }
    }
    // What resolves is the scan's own `a`, name, type and nullability.
    let real = ["default", "t", "branch_real"];
    let version_read: &[&str] = &["t"];
    for (name, travel, column) in [
        (&["default", "t", "branch_b"][..], None, "branch_b.a"),
        (&real[..], None, "t.branch_real.a"),
        (version_read, version("b"), "t.a"),
    ] {
        let attribute = |p: AnalyzedPlan| {
            let a = &p.output[0];
            (a.name.clone(), a.data_type.clone(), a.nullable)
        };
        let scanned = select(name, travel.clone(), "a").map(attribute);
        assert!(scanned.is_ok(), "{name:?}: {scanned:?}");
        let qualified = select(name, travel, column);
        assert_eq!(qualified.clone().map(attribute), scanned);
        // And it is bound to that scan's attribute, not to another one that looks the same.
        let plan = qualified.expect("resolved");
        let PlanNode::Project { input, exprs } = &plan.plan.root().node else {
            panic!("{name:?}: {:?}", plan.plan.root().node);
        };
        let mut node = &input.node;
        while let PlanNode::SubqueryAlias { input, .. } = node {
            node = &input.node;
        }
        let PlanNode::Scan(scan) = node else {
            panic!("{name:?}: {node:?}");
        };
        let a = scan.output.iter().find(|o| &*o.name == "a").expect("a");
        assert_eq!(resolved_ids(&exprs[0]), vec![a.id], "{name:?}");
    }
    assert_eq!(select(&real, None, "t.a").err(), Some(unresolved));
    let class = select(&["t"], version("b"), "branch_b.a").err();
    assert_eq!(class, Some(unresolved));
}

/// The spec the catalog was asked for by a read with `travel`, `None` when the clause was refused.
fn analyzed_travel(travel: TimeTravel, zone: SessionZone) -> Option<TimeTravel> {
    analyzed_travel_ansi(travel, zone, true)
}

fn analyzed_travel_ansi(travel: TimeTravel, zone: SessionZone, ansi: bool) -> Option<TimeTravel> {
    let conf = ResolutionConf {
        session_zone: Some(zone),
        ansi,
        ..ResolutionConf::default()
    };
    let catalog = Travelling::new();
    match run(read(Some(travel)), &travelling(&catalog, conf)) {
        Ok(_) => match catalog.asked().as_slice() {
            [TableRead::Spec(spec)] => Some(TimeTravel::Spec(spec.clone())),
            other => panic!("expected one request for a version, got {other:?}"),
        },
        Err(e) => {
            assert_time_travel_refused(&e);
            // Never asked for a version the clause does not name.
            assert_eq!(catalog.asked(), [TableRead::Current]);
            None
        }
    }
}

fn assert_time_travel_refused(e: &AnalysisError) {
    assert_eq!(
        e.error.error_class().name(),
        "UNSUPPORTED_FEATURE.TIME_TRAVEL",
        "{e:?}"
    );
}

fn timestamp(e: Expr) -> TimeTravel {
    TimeTravel::Timestamp(Arc::new(e))
}

fn micros(m: i64) -> Option<TimeTravel> {
    Some(TimeTravel::Spec(TableVersionSpec::TimestampMicros(m)))
}

#[test]
fn a_version_reaches_the_catalog_as_written_and_the_scan_holds_its_answer() {
    let (a, asked) = joined(vec![version("tag")]);
    assert_eq!(
        asked,
        [TableRead::Spec(TableVersionSpec::Version("tag".to_owned()))]
    );
    let PlanNode::Scan(scan) = &a.plan.root().node else {
        panic!("expected a scan, got {}", a.plan.root());
    };
    assert_eq!(scan.version, Some(pin(5, 1)));
    let ReadSource::Table { time_travel, .. } = &scan.source else {
        panic!("expected a table scan, got {:?}", scan.source);
    };
    assert_eq!(
        *time_travel,
        Some(TimeTravel::Resolved(Canonical::Snapshot(5)))
    );
}

#[test]
fn a_table_is_pinned_once_per_resolved_selector() {
    // The table, a branch, and the snapshot at the branch's head: three states.
    let (a, asked) = joined(vec![None, version("b"), version("tag"), None, version("b")]);
    assert_eq!(
        pins(&a),
        [
            (Canonical::Current, pin(7, 2)),
            (Canonical::Branch("b".to_owned()), pin(5, 2)),
            (Canonical::Snapshot(5), pin(5, 1)),
        ]
    );
    assert_eq!(asked.len(), 3, "one request per spelling: {asked:?}");
}

#[test]
fn spellings_of_one_state_share_a_pin() {
    let (a, _) = joined(vec![None, version("main")]);
    assert_eq!(pins(&a), [(Canonical::Current, pin(7, 2))]);
    let (a, _) = joined(vec![
        version("tag"),
        version("5"),
        Some(timestamp(s("2024-01-01"))),
    ]);
    assert_eq!(pins(&a), [(Canonical::Snapshot(5), pin(5, 1))]);
}

#[test]
fn an_analyzed_plan_with_versions_is_a_fixed_point() {
    let (first, _) = joined(vec![None, version("b"), version("tag")]);
    let catalog = Travelling::new();
    let ctx = travelling(&catalog, ResolutionConf::default());
    let again = run(LogicalPlan::clone(first.plan.root()), &ctx).unwrap();
    assert_eq!(again.plan.root(), first.plan.root());
    assert_eq!(again.pins, first.pins);
}

fn files(travel: Option<TimeTravel>) -> LogicalPlan {
    LogicalPlan::new(PlanNode::Read(ReadSource::Table {
        time_travel: travel,
        name: ["default", "t", "files"].map(str::to_owned).to_vec(),
        options: BTreeMap::new(),
    }))
}

/// The metadata table of a table is read at the version the query holds of the table: one pin for
/// both, and a scan that says which of the two it reads.
#[test]
fn a_metadata_table_shares_the_pin_of_its_table() {
    let catalog = Travelling::new();
    let ctx = travelling(&catalog, ResolutionConf::default());
    let plan = read(None)
        .join(files(None), JoinKind::Cross, JoinCondition::None)
        .join(files(version("tag")), JoinKind::Cross, JoinCondition::None);
    let first = run(plan, &ctx).unwrap();
    assert_eq!(
        pins(&first),
        [
            (Canonical::Current, pin(7, 2)),
            (Canonical::Snapshot(5), pin(5, 1)),
        ]
    );
    let printed = first.plan.root().to_string();
    assert!(printed.contains("default.t.files"), "{printed}");
    assert!(printed.contains("t.files VERSION AS OF '5'"), "{printed}");
    // Bound again, each scan finds the same table and pin.
    let again = run(LogicalPlan::clone(first.plan.root()), &ctx).unwrap();
    assert_eq!(again.plan.root(), first.plan.root());
    assert_eq!(again.pins, first.pins);
}

#[test]
fn a_catalog_without_time_travel_names_the_table() {
    let ctx = context(memory(), ResolutionConf::default());
    for travel in [version("5"), Some(timestamp(s("2024-01-01")))] {
        let e = run(read(travel), &ctx).unwrap_err();
        assert_time_travel_refused(&e);
        assert!(e.to_string().contains("`t`"), "{e}");
    }
}

#[test]
fn a_catalog_without_branches_refuses_only_a_branch_the_writer_names() {
    let id = TableIdent {
        catalog: "c".into(),
        namespace: vec!["s".into()],
        name: "t".into(),
    };
    let ask = |option: Option<&str>, wap: Option<&str>| {
        let request = WriteBranchRequest {
            option: option.map(str::to_owned),
            wap_branch: wap.map(str::to_owned),
            wap_id: None,
        };
        pin_without_time_travel(&id, &request.into_read())
    };
    let e = ask(Some("dev"), None).unwrap_err();
    assert_eq!(e.error_class(), ErrorClass::KrishivUnsupportedFeature);
    assert!(e.to_string().contains("branch `dev`"), "{e}");
    // The session setting counts only for a table that enables it, which this catalog's never do.
    assert_eq!(ask(None, Some("audit")).unwrap(), None);
    assert_eq!(ask(None, None).unwrap(), None);
}

#[test]
fn a_constant_timestamp_folds_in_the_session_zone() {
    let utc = SessionZone::Fixed(0);
    let plus_one = SessionZone::Fixed(3600);
    let text = || timestamp(s("2024-01-01 00:00:00"));
    assert_eq!(analyzed_travel(text(), utc), micros(NEW_YEAR_UTC));
    assert_eq!(
        analyzed_travel(text(), plus_one),
        micros(NEW_YEAR_UTC - HOUR)
    );
    // A text with its own offset ignores the session zone.
    assert_eq!(
        analyzed_travel(timestamp(s("2024-01-01T00:00:00Z")), plus_one),
        micros(NEW_YEAR_UTC)
    );
    // A typed literal and an expression over a date (midnight in the session zone).
    assert_eq!(
        analyzed_travel(
            timestamp(s("2024-01-01 00:00:00").cast(DataType::Timestamp)),
            utc
        ),
        micros(NEW_YEAR_UTC)
    );
    // The peeled cast is applied again in the session zone.
    assert_eq!(
        analyzed_travel(
            timestamp(s("2024-01-01 00:00:00").cast(DataType::Timestamp)),
            plus_one
        ),
        micros(NEW_YEAR_UTC - HOUR)
    );
    // A number is seconds since the epoch (the ANSI cast takes numbers to timestamps).
    assert_eq!(
        analyzed_travel(timestamp(int(1_704_067_200)), plus_one),
        micros(NEW_YEAR_UTC)
    );
    assert_eq!(
        analyzed_travel(
            timestamp(f("date_sub", vec![date("2024-01-02"), int(1)])),
            plus_one
        ),
        micros(NEW_YEAR_UTC - HOUR)
    );
}

#[test]
fn what_does_not_fold_is_refused() {
    let utc = SessionZone::Fixed(0);
    for e in [
        s("not a timestamp"),
        Literal::Null(Some(DataType::String)).into(),
        // A column: no relation is in scope for the clause.
        c("a"),
        // Types the ANSI cast does not take to a timestamp: Spark's `.INPUT` (the legacy cast would
        // make `true` one microsecond).
        Literal::Boolean(true).into(),
        Literal::Binary(b"2024-01-01".to_vec()).into(),
        // Valid in Spark (`ComputeCurrentTime` makes it constant first), but this folder has no
        // query start: unevaluated, not invalid.
        f("current_timestamp", vec![]),
    ] {
        let travel = timestamp(e);
        assert_eq!(analyzed_travel(travel.clone(), utc), None, "{travel:?}");
    }
    assert_eq!(analyzed_travel(TimeTravel::Unlowered, utc), None);
}

#[test]
fn reader_options_map_to_the_same_spec() {
    let options =
        |pairs: &[(&str, &str)]| -> BTreeMap<String, krishiv_common::secret::OptionValue> {
            pairs
                .iter()
                .map(|(k, v)| {
                    (
                        (*k).to_owned(),
                        krishiv_common::secret::OptionValue::Plain((*v).to_owned()),
                    )
                })
                .collect()
        };
    let utc = |t: &str| timestamp_micros(t, Some(SessionZone::Fixed(0)));
    let spec = |o: &[(&str, &str)]| TableVersionSpec::from_reader_options(&options(o), utc);
    assert_eq!(spec(&[]), None);
    assert_eq!(spec(&[("path", "/x")]), None);
    assert_eq!(
        spec(&[("versionAsOf", "5")]),
        Some(TimeTravelOption::Spec(TableVersionSpec::Version(
            "5".to_owned()
        )))
    );
    assert_eq!(
        spec(&[("TIMESTAMPASOF", "2024-01-01 00:00:00")]),
        Some(TimeTravelOption::Spec(TableVersionSpec::TimestampMicros(
            NEW_YEAR_UTC
        )))
    );
    assert_eq!(
        spec(&[("timestampAsOf", "yesterday-ish")]),
        Some(TimeTravelOption::InvalidTimestamp(
            "yesterday-ish".to_owned()
        ))
    );
    assert_eq!(
        spec(&[("versionAsOf", "5"), ("timestampAsOf", "2024-01-01")]),
        Some(TimeTravelOption::Both)
    );
    assert_eq!(
        timestamp_micros("2024-01-01 00:00:00", Some(SessionZone::Fixed(3600))),
        Some(NEW_YEAR_UTC - HOUR)
    );
    assert_eq!(
        timestamp_micros("2024-01-01 00:00:00", None),
        Some(NEW_YEAR_UTC)
    );
}

#[test]
fn the_expression_folds_under_the_session_ansi_mode() {
    let utc = SessionZone::Fixed(0);
    let overflow = || timestamp(add(int(i32::MAX), int(1)));
    // ANSI on: `ARITHMETIC_OVERFLOW` in Spark; the fold fails, so the clause is refused.
    assert_eq!(analyzed_travel_ansi(overflow(), utc, true), None);
    // ANSI off: the sum wraps and the outer cast takes it.
    assert_eq!(
        analyzed_travel_ansi(overflow(), utc, false),
        micros(i64::from(i32::MIN) * 1_000_000)
    );
}

/// Refuses the tables named; records what it is asked, told it refused and given as a hint.
#[derive(Default)]
struct Grants {
    refused: Vec<&'static str>,
    /// Decides reads by column: `refused` names whole tables, and every column may be read.
    by_column: bool,
    /// Every read goes through a row filter.
    filtered: bool,
    denied: Mutex<Vec<String>>,
    hinted: Mutex<Vec<String>>,
}

impl AccessPolicy for Grants {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let asked = !self.by_column || privilege == Privilege::Select;
        let decision = if asked && self.refused.contains(&securable.to_string().as_str()) {
            AccessDecision::Deny {
                reason: String::new(),
            }
        } else if self.filtered {
            AccessDecision::AllowWith(RowColumnPolicy {
                row_filter: Some(Arc::new(Expr::literal(Literal::Boolean(true)))),
                ..RowColumnPolicy::default()
            })
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }

    fn column_level(&self) -> bool {
        self.by_column
    }

    fn denied(&self, _: &Principal, securable: &Securable, _: Privilege) {
        self.denied.lock().unwrap().push(securable.to_string());
    }

    fn prefetch<'a>(
        &'a self,
        _: &'a Principal,
        items: &'a [(Securable, Privilege)],
    ) -> BoxFuture<'a, ()> {
        let names = items.iter().map(|(s, _)| s.to_string());
        self.hinted.lock().unwrap().extend(names);
        Box::pin(std::future::ready(()))
    }
}

const T: &str = "table `spark_catalog`.`default`.`t`";
const BRANCH_B: &str = "table `spark_catalog`.`default`.`t`.`branch_b`";
const BRANCH_X: &str = "table `spark_catalog`.`default`.`t`.`branch_x`";
const BRANCH_REAL: &str = "table `spark_catalog`.`default`.`t`.`branch_real`";

/// `SELECT * FROM default.t.<name>` with `refused` tables: the error class, if any, and the policy.
fn select_branch(name: &str, refused: &[&'static str]) -> (Option<&'static str>, Arc<Grants>) {
    let policy = Arc::new(Grants {
        refused: refused.to_vec(),
        ..Grants::default()
    });
    let mut ctx = travelling(&Travelling::new(), ResolutionConf::default());
    ctx.policy = Arc::clone(&policy) as Arc<dyn AccessPolicy>;
    let plan = LogicalPlan::new(PlanNode::Read(ReadSource::Table {
        time_travel: None,
        name: ["default", "t", name].map(str::to_owned).to_vec(),
        options: BTreeMap::new(),
    }));
    let class = run(plan, &ctx).err().map(|e| e.error.error_class().name());
    (class, policy)
}

const DENIED: Option<&str> = Some("KRISHIV_INSUFFICIENT_PERMISSIONS");

#[test]
fn a_grant_on_the_table_covers_the_names_of_its_branches() {
    let (class, policy) = select_branch("branch_b", &[BRANCH_B]);
    assert_eq!(class, None);
    assert_eq!(
        *policy.denied.lock().unwrap(),
        [""; 0],
        "nothing was refused"
    );
}

#[test]
fn a_refused_table_is_refused_by_the_names_of_its_branches() {
    for refused in [&[T][..], &[T, BRANCH_B]] {
        let (class, policy) = select_branch("branch_b", refused);
        assert_eq!(class, DENIED, "{refused:?}");
        assert_eq!(policy.denied.lock().unwrap().len(), 1, "{refused:?}");
    }
}

#[test]
fn a_missing_branch_is_told_only_to_who_may_read_the_table() {
    let not_found = Some("KRISHIV_TIME_TRAVEL_NOT_FOUND");
    assert_eq!(select_branch("branch_x", &[]).0, not_found);
    assert_eq!(select_branch("branch_x", &[BRANCH_X]).0, not_found);
    assert_eq!(select_branch("branch_x", &[T]).0, DENIED);
    assert_eq!(select_branch("branch_x", &[T, BRANCH_X]).0, DENIED);
    let no_table = Some("TABLE_OR_VIEW_NOT_FOUND");
    assert_eq!(select_branch("branch_gone", &[]).0, no_table);
    assert_eq!(select_branch("branch_gone", &[T]).0, DENIED);
}

#[test]
fn a_table_whose_name_looks_like_a_branch_has_its_own_grant() {
    assert_eq!(select_branch("branch_real", &[T]).0, None);
    let (class, policy) = select_branch("branch_real", &[BRANCH_REAL]);
    assert_eq!(class, DENIED);
    assert_eq!(*policy.denied.lock().unwrap(), [BRANCH_REAL]);
}

#[test]
fn the_policy_is_told_the_table_behind_a_branch_ahead_of_the_checks() {
    let (_, policy) = select_branch("branch_b", &[]);
    let hinted = policy.hinted.lock().unwrap();
    for name in [T, BRANCH_B] {
        assert!(hinted.iter().any(|h| h == name), "{name} in {hinted:?}");
    }
}

/// The class `plan` fails with under `policy`, and the policy.
fn under(policy: Grants, plan: LogicalPlan) -> (Option<&'static str>, Arc<Grants>) {
    let policy = Arc::new(policy);
    let mut ctx = travelling(&Travelling::new(), ResolutionConf::default());
    ctx.policy = Arc::clone(&policy) as Arc<dyn AccessPolicy>;
    let class = run(plan, &ctx).err().map(|e| e.error.error_class().name());
    (class, policy)
}

/// A row filter does not reach the paths, counts and bounds a metadata table holds, so a filtered
/// reader of the table is refused its metadata tables.
#[test]
fn a_filtered_table_has_no_metadata_tables() {
    let filtered = || Grants {
        filtered: true,
        ..Grants::default()
    };
    assert_eq!(under(filtered(), read(None)).0, None);
    let (class, policy) = under(filtered(), files(None));
    assert_eq!(class, DENIED);
    assert_eq!(*policy.denied.lock().unwrap(), [T]);
}

/// A metadata table tells of every column, so a policy that decides columns is asked about the whole
/// table, whatever columns of the metadata table are read.
#[test]
fn a_metadata_table_needs_a_grant_on_the_whole_table() {
    let by_column = || Grants {
        refused: vec![T],
        by_column: true,
        ..Grants::default()
    };
    let of_a = |input: LogicalPlan| {
        LogicalPlan::new(PlanNode::Project {
            input: Arc::new(input),
            exprs: vec![Arc::new(c("a"))],
        })
    };
    assert_eq!(under(by_column(), of_a(read(None))).0, None);
    let (class, policy) = under(by_column(), of_a(files(None)));
    assert_eq!(class, DENIED);
    assert_eq!(*policy.denied.lock().unwrap(), [T]);
}

/// One snapshot read under its own schema and under another are two pins; a current or branch read
/// is keyed by its selector alone.
#[test]
fn only_a_snapshot_pin_is_keyed_by_its_schema() {
    let t = TableIdent {
        catalog: "spark_catalog".to_owned(),
        namespace: vec!["default".to_owned()],
        name: "t".to_owned(),
    };
    let meta = crate::analyzer::testing::block_on(memory().load_table(
        &t,
        TableRead::Current,
        NameForm {
            case_sensitive: false,
            qualified: true,
            temporary_only: false,
        },
    ))
    .unwrap()
    .unwrap();
    let key = |canonical: Canonical, schema: i32| {
        TableMeta {
            canonical,
            pin: Some(pin(5, schema)),
            ..meta.clone()
        }
        .pin_key()
    };
    assert_ne!(
        key(Canonical::Snapshot(5), 1),
        key(Canonical::Snapshot(5), 2)
    );
    for canonical in [Canonical::Current, Canonical::Branch("b".to_owned())] {
        assert_eq!(key(canonical.clone(), 1), key(canonical, 2));
    }
    // A metadata table is keyed as the version of its table.
    for of in [Canonical::Current, Canonical::Snapshot(5)] {
        let files = Canonical::Metadata {
            table: "files".to_owned(),
            of: Box::new(of.clone()),
        };
        assert_eq!(key(files, 1), key(of, 1));
    }
}
