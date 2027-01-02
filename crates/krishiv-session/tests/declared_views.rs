// SPDX-License-Identifier: Apache-2.0
//! Views a declared catalog stores (design `0.4-iceberg-views.md`): how a session resolves,
//! authorizes and drops them. The catalog here is a fake; the answers of the Iceberg catalogs
//! against Spark's are in `krishiv-catalogs` (`declared/view_session_tests.rs`).
#![cfg(test)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use arrow_array::cast::AsArray;
use arrow_array::types::Int32Type;
use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{
    BoxFuture, Catalog, CatalogWrite, CreateMode, NameForm, NamespaceChange, NamespaceInfo,
    PolicyVersion, StoredView, TableChange, TableColumn, TableIdent, TableInfo, TableKind,
    TableMeta, ViewCatalog, ViewDraft, ViewText,
};
use krishiv_plan::{Canonical, TableRead, TableVersion};
use krishiv_session::auth::{Role, RolePolicy};
use krishiv_session::catalog_decl::{CatalogDecl, CatalogType, DeclMode};
use krishiv_session::catalog_registry::{
    CallerCatalog, CallerSqlViews, CatalogCaller, CatalogDeps, CatalogFactory, CatalogSetup,
    ServerIdentity,
};
use krishiv_session::grants::{Grants, GrantsPolicy, MemoryGrantStore};
use krishiv_session::{
    AccessDecision, AccessPolicy, AllowAll, EngineRuntime, Principal, PrincipalKind, Privilege,
    Securable, Session, StatementCheck,
};
use krishiv_types::DataType;

const DENIED: &str = "KRISHIV_INSUFFICIENT_PERMISSIONS";

/// What the catalog `lake` holds in its namespace `db`: the table `t (x INT)` and `views` (name to
/// text, each with the one column `n INT`).
#[derive(Debug, Default)]
struct State {
    views: Mutex<BTreeMap<String, String>>,
    /// The view names loaded, in order.
    view_loads: Mutex<Vec<String>>,
    no_views: bool,
    read_only: bool,
}

impl State {
    fn with(views: &[(&str, &str)]) -> Self {
        Self {
            views: Mutex::new(
                views
                    .iter()
                    .map(|(n, sql)| ((*n).to_owned(), (*sql).to_owned()))
                    .collect(),
            ),
            ..Self::default()
        }
    }

    fn names(&self) -> Vec<String> {
        self.views.lock().unwrap().keys().cloned().collect()
    }
}

/// The key of a view in [`State::views`]: its name, after the namespace when that is not `db`.
fn key(id: &TableIdent) -> String {
    if id.namespace == ["db"] {
        id.name.clone()
    } else {
        format!("{}.{}", id.namespace.join("."), id.name)
    }
}

#[derive(Debug)]
struct Lake(Arc<State>);

impl Catalog for Lake {
    fn name(&self) -> &str {
        "lake"
    }

    fn epoch(&self) -> u64 {
        0
    }

    fn load_table<'a>(
        &'a self,
        id: &'a TableIdent,
        _version: TableRead,
        _form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        Box::pin(async move {
            Ok(
                (id.namespace == ["db"] && id.name == "t").then(|| TableMeta {
                    ident: id.clone(),
                    columns: vec![TableColumn::new("x", DataType::Integer, true)],
                    pin: None,
                    canonical: Canonical::Current,
                    kind: TableKind::Table,
                    file_metadata: Default::default(),
                    column_comments: Default::default(),
                    identity: None,
                }),
            )
        })
    }

    fn as_sql_views(&self) -> Option<&dyn ViewCatalog> {
        (!self.0.no_views).then_some(self)
    }

    fn as_write(&self) -> Option<&dyn CatalogWrite> {
        (!self.0.read_only).then_some(self)
    }
}

impl ViewCatalog for Lake {
    fn writes_views(&self) -> bool {
        true
    }

    fn load_view<'a>(
        &'a self,
        id: &'a TableIdent,
        _form: NameForm,
    ) -> BoxFuture<'a, Result<Option<StoredView>, KrishivError>> {
        Box::pin(async move {
            let sql = self.0.views.lock().unwrap().get(&key(id)).cloned();
            self.0.view_loads.lock().unwrap().push(id.name.clone());
            Ok(sql.map(|sql| {
                let columns = vec![TableColumn::new("n", DataType::Integer, true)];
                let mut view = StoredView::new(id.clone(), columns, format!("uuid-{}", id.name));
                view.texts = vec![ViewText {
                    sql,
                    dialect: "spark".to_owned(),
                }];
                view.default_namespace = vec!["db".to_owned()];
                view
            }))
        })
    }

    fn list_views<'a>(
        &'a self,
        namespace: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<String>>, KrishivError>> {
        Box::pin(async move { Ok((namespace == ["db"]).then(|| self.0.names())) })
    }

    fn drop_view<'a>(&'a self, id: &'a TableIdent) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move { Ok(self.0.views.lock().unwrap().remove(&key(id)).is_some()) })
    }

    fn create_view<'a>(
        &'a self,
        id: &'a TableIdent,
        draft: &'a ViewDraft,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            let sql = draft.text.sql.clone();
            self.0.views.lock().unwrap().insert(key(id), sql);
            Ok(())
        })
    }

    fn replace_view<'a>(
        &'a self,
        id: &'a TableIdent,
        draft: &'a ViewDraft,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            let sql = draft.text.sql.clone();
            self.0.views.lock().unwrap().insert(key(id), sql);
            Ok(())
        })
    }

    fn alter_view_properties<'a>(
        &'a self,
        _id: &'a TableIdent,
        _set: &'a BTreeMap<String, String>,
        _unset: &'a [String],
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        unreachable!("no test writes a view here")
    }

    fn rename_view<'a>(
        &'a self,
        from: &'a TableIdent,
        to: &'a TableIdent,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move {
            let mut views = self.0.views.lock().unwrap();
            let Some(sql) = views.remove(&key(from)) else {
                return Ok(false);
            };
            views.insert(key(to), sql);
            Ok(true)
        })
    }
}

/// `DROP VIEW` goes through [`ViewCatalog`]; nothing here may be called.
impl CatalogWrite for Lake {
    fn create_namespace<'a>(
        &'a self,
        _namespace: &'a [String],
        _info: NamespaceInfo,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        unreachable!("no test creates a namespace")
    }

    fn alter_namespace<'a>(
        &'a self,
        _namespace: &'a [String],
        _changes: &'a [NamespaceChange],
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        unreachable!("no test alters a namespace")
    }

    fn drop_namespace<'a>(
        &'a self,
        _namespace: &'a [String],
        _cascade: bool,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        unreachable!("no test drops a namespace")
    }

    fn create_table(
        &self,
        _table: TableInfo,
        _mode: CreateMode,
    ) -> BoxFuture<'_, Result<bool, KrishivError>> {
        unreachable!("no test creates a table")
    }

    fn alter_table<'a>(
        &'a self,
        _id: &'a TableIdent,
        _base: TableVersion,
        _changes: &'a [TableChange],
    ) -> BoxFuture<'a, Result<TableMeta, KrishivError>> {
        unreachable!("no test alters a table")
    }

    fn drop_table<'a>(
        &'a self,
        _id: &'a TableIdent,
        _purge: bool,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        unreachable!("DROP VIEW never drops a table")
    }

    fn rename_table<'a>(
        &'a self,
        _from: &'a TableIdent,
        _to: &'a TableIdent,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        unreachable!("no test renames a table")
    }
}

#[derive(Debug)]
struct LakeFactory(Arc<State>);

impl CatalogFactory for LakeFactory {
    fn kind(&self) -> CatalogType {
        CatalogType::Memory
    }

    fn build(
        &self,
        _decl: &CatalogDecl,
        _deps: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        Ok(Arc::new(ServerIdentity(Arc::new(Lake(Arc::clone(
            &self.0,
        ))))))
    }
}

/// A runtime that declares `lake` over `state`, with `settings` more.
fn root(state: &Arc<State>, settings: &[(&str, &str)]) -> Session {
    let mut setup = CatalogSetup::new(DeclMode::Embedded)
        .factory(Arc::new(LakeFactory(Arc::clone(state))))
        .setting("krishiv.catalog.lake.type", "memory");
    for (key, value) in settings {
        setup = setup.setting(*key, *value);
    }
    let runtime = EngineRuntime::builder().catalogs(setup).build().unwrap();
    Session::builder().runtime(runtime).build().unwrap()
}

fn user(tenant: Option<&str>) -> Principal {
    let mut principal = Principal::new("u", PrincipalKind::User);
    principal.tenant = tenant.map(Into::into);
    principal
}

fn role(root: &Session, role: Role) -> Session {
    root.new_session_as(
        user(None),
        Arc::new(RolePolicy::new(Some(role), Role::Admin, PolicyVersion(1))),
    )
}

fn admin(state: &Arc<State>) -> Session {
    role(&root(state, &[]), Role::Admin)
}

/// The first column of the first row of `sql`, an `INT`.
fn int(s: &Session, sql: &str) -> i32 {
    let batches = block_on(async { s.sql(sql).await?.collect().await })
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
    let batch = batches.iter().find(|b| b.num_rows() > 0).unwrap();
    batch.column(0).as_primitive::<Int32Type>().value(0)
}

fn run(s: &Session, sql: &str) {
    block_on(async { s.sql(sql).await?.collect().await })
        .map(drop)
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// The failure of `sql`, analyzed only: a fake table has nothing to scan.
fn failure(s: &Session, sql: &str) -> KrishivError {
    block_on(async { s.sql(sql).await?.schema().await })
        .map(drop)
        .expect_err(sql)
}

fn class(s: &Session, sql: &str) -> String {
    failure(s, sql).error_class().name().to_owned()
}

fn analyzes(s: &Session, sql: &str) {
    block_on(async { s.sql(sql).await?.schema().await })
        .map(drop)
        .unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// Denies the securables of these names (their last part) and records what it was asked.
#[derive(Debug, Default)]
struct Deny {
    names: Vec<&'static str>,
    asked: Mutex<Vec<String>>,
}

impl AccessPolicy for Deny {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _principal: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let denied = match securable {
            Securable::Table(id) | Securable::View(id) => {
                self.asked
                    .lock()
                    .unwrap()
                    .push(format!("{privilege} {securable}"));
                self.names.contains(&id.name.as_str())
            }
            Securable::Namespace(_) => {
                self.asked
                    .lock()
                    .unwrap()
                    .push(format!("{privilege} {securable}"));
                false
            }
            _ => false,
        };
        let decision = if denied {
            AccessDecision::Deny {
                reason: "the test says so".to_owned(),
            }
        } else {
            AccessDecision::Allow
        };
        Box::pin(std::future::ready(Ok(decision)))
    }
}

#[test]
fn drop_view_takes_a_qualified_and_a_bare_name() {
    let state = Arc::new(State::with(&[
        ("a", "SELECT 1 AS n"),
        ("b", "SELECT 2 AS n"),
        ("c", "SELECT 3 AS n"),
    ]));
    let s = admin(&state);
    run(&s, "DROP VIEW lake.db.a");
    assert_eq!(state.names(), ["b", "c"]);
    run(&s, "USE lake.db");
    run(&s, "DROP VIEW b");
    assert_eq!(state.names(), ["c"]);
    run(&s, "DROP VIEW IF EXISTS db.c");
    assert_eq!(state.names(), Vec::<String>::new());
}

/// A statement check of a bare `DROP VIEW` in a declared catalog lists the view its run drops.
#[test]
fn a_check_lists_the_declared_view_a_bare_drop_names() {
    let state = Arc::new(State::with(&[("v", "SELECT 1 AS n")]));
    let policy = Arc::new(Deny::default());
    let s = root(&state, &[]).new_session_as(user(None), Arc::<Deny>::clone(&policy));
    let request = StatementCheck {
        sql: "DROP VIEW v".to_owned(),
        catalog: "lake".to_owned(),
        namespace: "db".to_owned(),
        ..StatementCheck::default()
    };
    let caller = Principal::new("statements", PrincipalKind::Service);
    let a = block_on(s.check_statement(caller, request, ())).unwrap();
    assert!(a.complete(), "{a:?}");
    let listed: Vec<String> = a
        .objects
        .iter()
        .map(|o| format!("{} {} {}", o.privilege, o.kind, o.name.join(".")))
        .collect();
    assert_eq!(listed, ["DROP view lake.db.v"]);

    run(&s, "USE lake.db");
    // The two other lists of a statement's objects give the same one.
    let info = block_on(s.statement_info("DROP VIEW v")).unwrap();
    let analysis = block_on(s.analyze("DROP VIEW v")).unwrap();
    for securables in [&info.securables, &analysis.info.securables] {
        let listed: Vec<String> = securables
            .iter()
            .map(|u| format!("{} {}", u.privilege, u.securable))
            .collect();
        assert_eq!(listed, ["DROP view `lake`.`db`.`v`"]);
    }
    assert_eq!(state.names(), ["v"]);

    policy.asked.lock().unwrap().clear();
    run(&s, "DROP VIEW v");
    assert_eq!(state.names(), Vec::<String>::new());
    let asked = policy.asked.lock().unwrap();
    assert!(asked.iter().any(|a| a.starts_with("DROP ")), "{asked:?}");
}

/// The sessions of an admin and of `bob` over one grant store, on a runtime that declares `lake`.
fn granted(state: &Arc<State>) -> (Session, Session) {
    let runtime = Arc::clone(root(state, &[]).runtime());
    let grants = Grants::new(Arc::new(MemoryGrantStore::new()));
    let session = |name: &str, admin: bool| {
        let policy = Arc::new(GrantsPolicy::new(
            Arc::clone(&grants),
            Arc::new(AllowAll),
            admin,
        ));
        Session::builder()
            .runtime(Arc::clone(&runtime))
            .principal(Principal::new(name, PrincipalKind::User))
            .access_policy(Arc::clone(&policy) as Arc<dyn AccessPolicy>)
            .grants(policy)
            .build()
            .unwrap()
    };
    (session("root", true), session("bob", false))
}

/// Dropping a temporary view leaves the grants of the declared catalog's view that the same words
/// would name.
#[test]
fn a_drop_of_a_temporary_view_keeps_the_grants_of_a_declared_one() {
    let state = Arc::new(State::with(&[("session.v", "SELECT 2 AS n")]));
    let (admin, bob) = granted(&state);
    let read = "SELECT * FROM lake.session.v";
    assert_eq!(class(&bob, read), DENIED);
    run(&admin, "GRANT SELECT ON VIEW lake.session.v TO user:bob");
    analyzes(&bob, read);
    let kept = admin
        .new_read_only_session_with_profile(admin.spark_profile())
        .kept_for_statements();
    for s in [admin, kept] {
        run(&s, "USE lake.db");
        run(&s, "CREATE TEMPORARY VIEW v AS SELECT 3 AS n");
        run(&s, "DROP VIEW session.v");
        assert_eq!(state.names(), ["session.v"]);
        analyzes(&bob, read);
    }
}

/// The records of a declared catalog's view follow its rename, its creator owns it, and replacing
/// one that exists needs more than `CREATE` in its namespace.
#[test]
fn a_declared_view_has_the_records_of_any_object() {
    let state = Arc::new(State::with(&[("v", "SELECT 1 AS n")]));
    let (admin, bob) = granted(&state);
    run(&admin, "GRANT SELECT ON VIEW lake.db.v TO user:bob");
    run(&admin, "ALTER VIEW lake.db.v RENAME TO lake.db.w");
    analyzes(&bob, "SELECT * FROM lake.db.w");

    run(&admin, "GRANT CREATE ON SCHEMA lake.db TO user:bob");
    run(&bob, "CREATE VIEW lake.db.mine AS SELECT 1 AS n");
    analyzes(&bob, "SELECT * FROM lake.db.mine");
    run(&bob, "CREATE OR REPLACE VIEW lake.db.mine AS SELECT 2 AS n");
    let other = "CREATE OR REPLACE VIEW lake.db.w AS SELECT 2 AS n";
    assert_eq!(class(&bob, other), DENIED);
    run(&bob, "DROP VIEW lake.db.mine");
}

/// With a declared catalog current, a view renamed into `global_temp` goes to that catalog's own
/// namespace: the check names it there, and the grants follow.
#[test]
fn a_rename_into_global_temp_stays_in_the_declared_catalog() {
    let state = Arc::new(State::with(&[("v", "SELECT 1 AS n")]));
    let policy = Arc::new(Deny::default());
    let s = root(&state, &[]).new_session_as(user(None), Arc::<Deny>::clone(&policy));
    run(&s, "USE lake.db");
    policy.asked.lock().unwrap().clear();
    run(&s, "ALTER VIEW db.v RENAME TO global_temp.w");
    assert_eq!(state.names(), ["global_temp.w"]);
    let asked = policy.asked.lock().unwrap().clone();
    assert!(
        asked
            .iter()
            .any(|a| a.starts_with("CREATE ") && a.contains("`lake`.`global_temp`")),
        "{asked:?}"
    );
    assert!(
        !asked.iter().any(|a| a.contains("spark_catalog")),
        "{asked:?}"
    );

    let state = Arc::new(State::with(&[("v", "SELECT 1 AS n")]));
    let (admin, bob) = granted(&state);
    run(&admin, "GRANT SELECT ON VIEW lake.db.v TO user:bob");
    run(&admin, "USE lake.db");
    run(&admin, "ALTER VIEW db.v RENAME TO global_temp.w");
    analyzes(&bob, "SELECT * FROM lake.global_temp.w");
}

#[test]
fn drop_view_of_a_missing_name_or_a_table_finds_no_view() {
    let state = Arc::new(State::with(&[("v", "SELECT 1 AS n")]));
    let s = admin(&state);
    for name in ["nope", "t"] {
        let e = failure(&s, &format!("DROP VIEW lake.db.{name}"));
        assert_eq!(e.error_class().name(), "VIEW_NOT_FOUND");
        assert!(e.to_string().contains(&format!("`db`.`{name}`")), "{e}");
        run(&s, &format!("DROP VIEW IF EXISTS lake.db.{name}"));
    }
    assert_eq!(state.names(), ["v"]);
    analyzes(&s, "SELECT * FROM lake.db.t");
}

#[test]
fn a_catalog_that_cannot_drop_views_refuses_the_statement() {
    let views = [("v", "SELECT 1 AS n")];
    let read_only = Arc::new(State {
        read_only: true,
        ..State::with(&views)
    });
    let e = failure(&admin(&read_only), "DROP VIEW lake.db.v");
    assert_eq!(e.error_class().name(), "KRISHIV_UNSUPPORTED_FEATURE");
    assert!(e.to_string().contains("option.write"), "{e}");
    assert_eq!(read_only.names(), ["v"]);

    let no_views = Arc::new(State {
        no_views: true,
        ..State::default()
    });
    let e = failure(&admin(&no_views), "DROP VIEW IF EXISTS lake.db.v");
    assert_eq!(e.error_class().name(), "MISSING_CATALOG_ABILITY.VIEWS");
}

#[test]
fn a_role_without_ddl_drops_nothing() {
    let state = Arc::new(State::with(&[("v", "SELECT 1 AS n")]));
    let root = root(&state, &[]);
    let s = role(&root, Role::Operator);
    // The same answer for a view that is there and one that is not.
    for sql in [
        "DROP VIEW lake.db.v",
        "DROP VIEW lake.db.nope",
        "DROP VIEW IF EXISTS lake.db.nope",
    ] {
        assert_eq!(class(&s, sql), DENIED, "{sql}");
    }
    assert_eq!(state.names(), ["v"]);
    assert_eq!(int(&s, "SELECT n FROM lake.db.v"), 1);
}

#[test]
fn a_view_hidden_from_a_tenant_answers_as_an_undeclared_catalog() {
    let state = Arc::new(State::with(&[("v", "SELECT 1 AS n")]));
    let root = root(&state, &[("krishiv.catalog.lake.tenants", "acme")]);
    let as_tenant = |tenant| {
        root.new_session_as(
            user(Some(tenant)),
            Arc::new(RolePolicy::new(
                Some(Role::Admin),
                Role::Admin,
                PolicyVersion(1),
            )),
        )
    };
    let other = as_tenant("other");
    for sql in ["SELECT * FROM {}.db.v", "DROP VIEW {}.db.v"] {
        let hidden = failure(&other, &sql.replace("{}", "lake"));
        let undeclared = failure(&other, &sql.replace("{}", "pond"));
        assert_eq!(
            hidden.to_string(),
            undeclared.to_string().replace("pond", "lake"),
            "{sql}"
        );
    }
    assert_eq!(state.names(), ["v"]);
    assert!(state.view_loads.lock().unwrap().is_empty());
    assert_eq!(int(&as_tenant("acme"), "SELECT n FROM lake.db.v"), 1);
}

#[test]
fn a_denied_view_is_refused_before_its_text_is_used() {
    // Were the text used first, its failure would tell the reader that the view exists.
    let state = Arc::new(State::with(&[("v", "this is not SQL")]));
    let policy = Arc::new(Deny {
        names: vec!["v", "gone"],
        ..Deny::default()
    });
    let s = root(&state, &[]).new_session_as(user(None), policy);
    let there = failure(&s, "SELECT * FROM lake.db.v");
    let missing = failure(&s, "SELECT * FROM lake.db.gone");
    assert_eq!(there.error_class().name(), DENIED);
    assert_eq!(
        there.to_string(),
        missing.to_string().replace("gone", "v"),
        "the two answers differ in the name only"
    );
}

#[test]
fn a_table_under_a_view_is_checked_as_the_reader() {
    let state = Arc::new(State::with(&[("v", "SELECT x FROM t")]));
    let root = root(&state, &[]);
    let denies = Arc::new(Deny {
        names: vec!["t"],
        ..Deny::default()
    });
    let s = root.new_session_as(user(None), denies);
    assert_eq!(class(&s, "SELECT * FROM lake.db.v"), DENIED);

    let allows = Arc::new(Deny::default());
    let s = root.new_session_as(user(None), Arc::<Deny>::clone(&allows));
    analyzes(&s, "SELECT * FROM lake.db.v");
    let asked = allows.asked.lock().unwrap().clone();
    let position = |name: &str| {
        asked
            .iter()
            .position(|a| a.contains(name))
            .unwrap_or_else(|| panic!("{name} not in {asked:?}"))
    };
    assert!(position("`db`.`v`") < position("`db`.`t`"), "{asked:?}");
}

#[test]
fn a_view_is_loaded_once_per_query() {
    let state = Arc::new(State::with(&[
        ("v", "SELECT 1 AS n"),
        ("w", "SELECT a.n FROM v a JOIN v b ON a.n = b.n"),
    ]));
    let s = admin(&state);
    let sql = "SELECT w.n FROM lake.db.w JOIN lake.db.v ON w.n = v.n";
    assert_eq!(int(&s, sql), 1);
    let mut loads = std::mem::take(&mut *state.view_loads.lock().unwrap());
    loads.sort();
    assert_eq!(loads, ["v", "w"]);
}

#[test]
fn views_of_the_session_and_of_the_catalog_nest() {
    let state = Arc::new(State::with(&[
        ("v", "SELECT 7 AS n"),
        ("over", "SELECT n FROM spark_catalog.default.stored"),
    ]));
    let s = admin(&state);
    run(&s, "CREATE VIEW stored AS SELECT n + 1 AS n FROM lake.db.v");
    assert_eq!(int(&s, "SELECT n FROM stored"), 8);
    assert_eq!(int(&s, "SELECT n FROM lake.db.over"), 8);
}

/// `v0` reads `v1`, and so on up to `v{count - 1}`, which reads no view.
fn chain(count: usize) -> State {
    let views: Vec<(String, String)> = (0..count)
        .map(|i| {
            let sql = if i + 1 == count {
                "SELECT 7 AS n".to_owned()
            } else {
                format!("SELECT n FROM v{}", i + 1)
            };
            (format!("v{i}"), sql)
        })
        .collect();
    let views: Vec<(&str, &str)> = views.iter().map(|(n, q)| (&**n, &**q)).collect();
    State::with(&views)
}

#[test]
fn views_nest_up_to_the_depth_limit_only() {
    let state = Arc::new(chain(101));
    let s = admin(&state);
    assert_eq!(
        class(&s, "SELECT n FROM lake.db.v0"),
        "VIEW_EXCEED_MAX_NESTED_DEPTH"
    );
    assert_eq!(int(&s, "SELECT n FROM lake.db.v1"), 7);
}

#[test]
fn a_cycle_that_spells_a_view_another_way_is_found_at_once() {
    let state = Arc::new(State::with(&[
        ("a", "SELECT n FROM A"),
        ("A", "SELECT n FROM a"),
    ]));
    let s = admin(&state);
    let message = failure(&s, "SELECT n FROM lake.db.a").to_string();
    assert!(
        message.contains("`A`") || message.contains(".A"),
        "{message}"
    );
}

#[test]
fn a_replacement_that_reads_itself_by_a_bare_name_is_refused() {
    let state = Arc::new(State::with(&[("v", "SELECT 7 AS n")]));
    let s = admin(&state);
    run(&s, "USE lake.db");
    assert_eq!(
        class(&s, "CREATE OR REPLACE VIEW v AS SELECT n FROM v"),
        "RECURSIVE_VIEW"
    );
    assert_eq!(int(&s, "SELECT n FROM v"), 7);
}

#[test]
fn a_view_of_the_current_namespace_waits_for_earlier_sql_path_entries() {
    let state = Arc::new(State::with(&[("v", "SELECT 7 AS n")]));
    let s = admin(&state);
    run(&s, "USE lake.db");
    run(&s, "SET spark.sql.path.enabled = true");
    run(&s, "SET PATH = lake.other, lake.db, system.builtin");
    assert_eq!(class(&s, "SELECT n FROM v"), "TABLE_OR_VIEW_NOT_FOUND");
    run(&s, "SET PATH = system.builtin, lake.db");
    assert_eq!(int(&s, "SELECT n FROM v"), 7);
}

#[test]
fn a_temporary_view_of_the_name_wins_outside_a_view_only() {
    let state = Arc::new(State::with(&[
        ("v", "SELECT 1 AS n"),
        ("w", "SELECT n FROM v"),
    ]));
    let s = admin(&state);
    run(&s, "USE lake.db");
    assert_eq!(int(&s, "SELECT n FROM v"), 1);
    run(&s, "CREATE TEMPORARY VIEW v AS SELECT 2 AS n");
    assert_eq!(int(&s, "SELECT n FROM v"), 2);
    assert_eq!(int(&s, "SELECT n FROM lake.db.v"), 1);
    // The text of `w` never sees the reader's temporary view.
    assert_eq!(int(&s, "SELECT n FROM w"), 1);
    // `DROP VIEW` of the bare name drops the temporary view first, as Spark does.
    run(&s, "DROP VIEW v");
    assert_eq!(state.names(), ["v", "w"]);
    assert_eq!(int(&s, "SELECT n FROM v"), 1);
}

#[test]
fn the_name_of_a_view_inside_is_read_in_the_namespace_of_the_view() {
    let state = Arc::new(State::with(&[
        ("v", "SELECT 5 AS n"),
        ("w", "SELECT n FROM v"),
    ]));
    let s = admin(&state);
    run(&s, "CREATE VIEW v AS SELECT 6 AS n");
    // The reader is in `spark_catalog.default`, which has its own `v`.
    assert_eq!(int(&s, "SELECT n FROM lake.db.w"), 5);
    assert_eq!(int(&s, "SELECT n FROM v"), 6);
}

/// A view has no versions of its own: the clause and the read options are refused alike, never dropped.
#[test]
fn time_travel_on_a_view_is_refused_by_clause_and_by_option() {
    let state = Arc::new(State::with(&[("v", "SELECT 1 AS n")]));
    let s = admin(&state);
    let refused = "UNSUPPORTED_FEATURE.TIME_TRAVEL";
    assert_eq!(
        class(&s, "SELECT * FROM lake.db.v VERSION AS OF 1"),
        refused
    );
    for (key, value) in [("versionAsOf", "1"), ("timestampAsOf", "2024-01-01")] {
        let error = block_on(async {
            s.read()
                .option(key, value)
                .table("lake.db.v")
                .schema()
                .await
        })
        .map(drop)
        .expect_err(key);
        assert_eq!(error.error_class().name(), refused, "{key}");
    }
    assert_eq!(int(&s, "SELECT n FROM lake.db.v"), 1);
}

/// Spark plans the command, which has no columns, and fails on the view's first one (golden
/// `view-spark-4.1.0.json`); the command never runs.
#[test]
fn a_view_whose_text_is_a_command_has_no_column_to_read() {
    let state = Arc::new(State::with(&[
        ("v", "DROP VIEW lake.db.other"),
        ("other", "SELECT 1 AS n"),
    ]));
    let e = failure(&admin(&state), "SELECT * FROM lake.db.v");
    assert_eq!(e.error_class().name(), "COLUMN_ORDINAL_OUT_OF_BOUNDS");
    assert!(
        e.to_string().contains(
            "The number of columns in the table is 0, but the column ordinal is 0.\n\
             Attributes are the following: ."
        ),
        "{e}"
    );
    assert_eq!(state.names(), ["other", "v"]);
}

/// The stored column is an `INT` and the text gives a `BIGINT`: `BINDING` (the default) only up-casts,
/// `COMPENSATION` casts to the stored type.
#[test]
fn the_schema_binding_mode_decides_whether_a_wider_column_is_read() {
    let state = Arc::new(State::with(&[("v", "SELECT CAST(7 AS BIGINT) AS n")]));
    let s = admin(&state);
    let sql = "SELECT n FROM lake.db.v";
    let key = "krishiv.iceberg.view.schemaBindingMode";
    assert_eq!(class(&s, sql), "CANNOT_UP_CAST_DATATYPE");
    s.conf().set(key, "COMPENSATION").unwrap();
    assert_eq!(int(&s, sql), 7);
    s.conf().set(key, "BINDING").unwrap();
    assert_eq!(class(&s, sql), "CANNOT_UP_CAST_DATATYPE");
}

/// A session asks `as_sql_views` first; a caller that does not gets Spark's refusal, never an empty answer.
#[test]
fn listing_or_dropping_views_where_none_are_stored_names_the_missing_ability() {
    let lake = ServerIdentity(Arc::new(Lake(Arc::new(State {
        no_views: true,
        ..State::default()
    }))));
    let caller = CatalogCaller::server("lake");
    let id = TableIdent {
        catalog: "lake".to_owned(),
        namespace: vec!["db".to_owned()],
        name: "v".to_owned(),
    };
    let listed = block_on(CallerSqlViews::list_views(&lake, &caller, &id.namespace)).unwrap_err();
    let dropped = block_on(CallerSqlViews::drop_view(&lake, &caller, &id)).unwrap_err();
    for e in [listed, dropped] {
        assert_eq!(e.error_class().name(), "MISSING_CATALOG_ABILITY.VIEWS");
        assert!(e.to_string().contains("lake"), "{e}");
    }
}
