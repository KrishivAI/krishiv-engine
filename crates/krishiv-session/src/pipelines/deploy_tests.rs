// SPDX-License-Identifier: Apache-2.0
//! `Session::pipelines().deploy` end to end: a session with a temporary warehouse, real tables and a storage folder.

use std::collections::BTreeMap;
use std::future::Future;
use std::path::Path;
use std::sync::Arc;

use krishiv_common::config::Config;
use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{
    AccessDecision, AccessPolicy, AllowAll, DenyAll, PolicyVersion, Principal, PrincipalKind,
    Privilege, RowColumnPolicy, Securable,
};

use crate::Session;
use crate::catalog::CATALOG;
use crate::grants::{Grants, GrantsPolicy, MemoryGrantStore};
use crate::pipelines::deploy::{GATE, Gate, Point};
use crate::pipelines::durable;
use crate::pipelines::store::DeployNames;
use crate::pipelines::{
    DatasetName, Decision, Definition, DeployPlan, DeployRequest, Effect, FlowSpec, MemberClass,
    MemberKind, MemberSpec, PipelineGraph, PipelineKey, Surface,
};

/// A session over its own warehouse, and the folder the pipelines of the test live in.
pub(in crate::pipelines) struct Fixture {
    pub(in crate::pipelines) dir: tempfile::TempDir,
    pub(in crate::pipelines) session: Session,
}

impl Fixture {
    pub(in crate::pipelines) async fn new() -> Self {
        Self::with_root(None).await
    }

    /// A fixture whose server has the managed storage root `<dir>/<name>`.
    pub(in crate::pipelines) async fn managed(name: &str) -> Self {
        Self::with_root(Some(name)).await
    }

    async fn with_root(root: Option<&str>) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let warehouse = dir.path().join("warehouse");
        std::fs::create_dir_all(&warehouse).unwrap();
        let mut builder =
            Session::builder().config("spark.sql.warehouse.dir", warehouse.to_str().unwrap());
        if let Some(name) = root {
            builder = builder.config(
                "krishiv.pipeline.managedStorageRoot",
                format!("file://{}", dir.path().join(name).display()),
            );
        }
        let session = builder
            .principal(Principal::new("owner", PrincipalKind::User))
            .build()
            .unwrap();
        let fixture = Self { dir, session };
        fixture
            .sql("CREATE TABLE src (k INT, v STRING) USING parquet")
            .await;
        fixture
            .sql("INSERT INTO src VALUES (1, 'a'), (2, 'b')")
            .await;
        fixture
    }

    pub(in crate::pipelines) async fn sql(&self, text: &str) {
        self.session
            .sql(text)
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
    }

    pub(in crate::pipelines) fn storage(&self, name: &str) -> String {
        format!("file://{}", self.dir.path().join(name).display())
    }

    pub(in crate::pipelines) fn request(
        &self,
        name: &str,
        members: Vec<MemberSpec>,
    ) -> DeployRequest {
        request(
            PipelineKey::Storage(self.storage(name)),
            Surface::Sdp,
            members,
        )
    }

    /// Every file below the test's folder with its bytes.
    pub(in crate::pipelines) fn files(&self) -> BTreeMap<String, Vec<u8>> {
        let mut out = BTreeMap::new();
        walk(self.dir.path(), &mut out);
        out
    }

    /// Another user's session over the same tables and catalog.
    pub(in crate::pipelines) fn as_user(
        &self,
        name: &str,
        denied: &[(&'static str, Privilege)],
    ) -> Session {
        self.session.new_session_as(
            Principal::new(name, PrincipalKind::User),
            Arc::new(Denied(denied.to_vec())),
        )
    }
}

fn walk(dir: &Path, out: &mut BTreeMap<String, Vec<u8>>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            out.insert(format!("{}/", path.display()), Vec::new());
            walk(&path, out);
        } else {
            out.insert(path.display().to_string(), std::fs::read(&path).unwrap());
        }
    }
}

/// Allows everything but the listed privileges on securables whose text contains the listed words.
struct Denied(Vec<(&'static str, Privilege)>);

impl AccessPolicy for Denied {
    fn version(&self) -> PolicyVersion {
        AllowAll.version()
    }

    fn check<'a>(
        &'a self,
        principal: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> futures::future::BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let text = format!("{securable:?}");
        if self
            .0
            .iter()
            .any(|(word, denied)| *denied == privilege && text.contains(word))
        {
            DenyAll.check(principal, securable, privilege)
        } else {
            AllowAll.check(principal, securable, privilege)
        }
    }
}

/// Allows everything, but reads of securables whose text contains the word only to members of the group.
struct ReadThroughGroup(&'static str, &'static str);

impl AccessPolicy for ReadThroughGroup {
    fn version(&self) -> PolicyVersion {
        AllowAll.version()
    }

    fn check<'a>(
        &'a self,
        principal: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> futures::future::BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let Self(word, group) = *self;
        let guarded = privilege == Privilege::Select && format!("{securable:?}").contains(word);
        if guarded && !principal.groups.iter().any(|g| g == group) {
            DenyAll.check(principal, securable, privilege)
        } else {
            AllowAll.check(principal, securable, privilege)
        }
    }
}

/// Puts a row filter on reads of securables whose text contains the word: for members of the
/// group, or for everyone when there is none.
struct Filtered(&'static str, Option<&'static str>);

impl AccessPolicy for Filtered {
    fn version(&self) -> PolicyVersion {
        AllowAll.version()
    }

    fn check<'a>(
        &'a self,
        principal: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> futures::future::BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let Self(word, group) = *self;
        let filtered = privilege == Privilege::Select
            && format!("{securable:?}").contains(word)
            && group.is_none_or(|group| principal.groups.iter().any(|g| g == group));
        if filtered {
            Box::pin(std::future::ready(Ok(AccessDecision::AllowWith(
                RowColumnPolicy::default(),
            ))))
        } else {
            AllowAll.check(principal, securable, privilege)
        }
    }
}

fn in_groups(name: &str, groups: &[&str]) -> Principal {
    let mut principal = Principal::new(name, PrincipalKind::User);
    principal.groups = groups.iter().map(|g| (*g).to_owned()).collect();
    principal
}

pub(in crate::pipelines) fn dataset(name: &str) -> DatasetName {
    vec![CATALOG.to_owned(), "default".to_owned(), name.to_owned()]
}

pub(in crate::pipelines) fn mv(name: &str, sql: &str) -> MemberSpec {
    let mut member = MemberSpec::new(dataset(name), MemberKind::MaterializedView);
    member.source = Some(Definition::Sql(sql.to_owned()));
    member
}

pub(in crate::pipelines) fn view(name: &str, sql: &str) -> MemberSpec {
    let mut member = MemberSpec::new(vec![name.to_owned()], MemberKind::TemporaryView);
    member.source = Some(Definition::Sql(sql.to_owned()));
    member
}

pub(in crate::pipelines) fn table(name: &str, sql: &str) -> MemberSpec {
    let mut member = MemberSpec::new(dataset(name), MemberKind::StreamingTable);
    member.flows = vec![FlowSpec::new(
        dataset(name),
        Definition::Sql(sql.to_owned()),
    )];
    member
}

fn request(key: PipelineKey, surface: Surface, members: Vec<MemberSpec>) -> DeployRequest {
    DeployRequest::new(key, surface, PipelineGraph { members })
}

pub(in crate::pipelines) async fn deploy(session: &Session, request: DeployRequest) -> DeployPlan {
    session.pipelines().deploy(request).await.unwrap()
}

/// The deploy fails with `class`.
async fn refused(session: &Session, request: DeployRequest, class: &str) -> String {
    let error = session.pipelines().deploy(request).await.unwrap_err();
    assert_eq!(error.error_class().name(), class, "{error}");
    error.to_string()
}

fn member<'a>(plan: &'a DeployPlan, name: &str) -> &'a crate::pipelines::MemberPlan {
    plan.members
        .iter()
        .find(|m| m.name.last().unwrap() == name)
        .unwrap()
}

#[tokio::test]
async fn a_first_deploy_records_every_member_and_the_same_graph_again_is_a_noop() {
    let f = Fixture::new().await;
    let graph = || {
        vec![
            mv("totals", "SELECT k, count(*) AS n FROM cleaned GROUP BY k"),
            view("cleaned", "SELECT k, v FROM src WHERE k > 0"),
            table("events", "SELECT * FROM STREAM src"),
        ]
    };
    let first = deploy(&f.session, f.request("p", graph())).await;
    assert_eq!(first.version, Some(1));
    assert!(first.pipeline_id.is_some());
    assert_eq!(first.members.len(), 3);
    assert_eq!(member(&first, "totals").class, MemberClass::Added);
    assert_eq!(member(&first, "totals").effect, Effect::Initial);
    let schema = member(&first, "totals").schema.clone().unwrap();
    assert_eq!(
        schema
            .fields()
            .iter()
            .map(krishiv_types::StructField::name)
            .collect::<Vec<_>>(),
        ["k", "n"]
    );

    let again = deploy(&f.session, f.request("p", graph())).await;
    assert_eq!(again.pipeline_id, first.pipeline_id);
    assert_eq!(again.version, Some(1));
    assert!(
        again
            .members
            .iter()
            .all(|m| m.class == MemberClass::Unchanged)
    );
    // No run has filled the tables yet, so the next one still does their first refresh.
    assert_eq!(member(&again, "totals").effect, Effect::Initial);
    assert_eq!(member(&again, "events").effect, Effect::Initial);
    assert_eq!(member(&again, "cleaned").effect, Effect::None);
}

#[tokio::test]
async fn deploy_dry_run_no_state_change() {
    let f = Fixture::new().await;
    let before = f.files();
    let mut dry = f.request("p", vec![mv("m", "SELECT k FROM src")]);
    dry.dry_run = true;
    let plan = deploy(&f.session, dry.clone()).await;
    assert_eq!((plan.pipeline_id, plan.version), (None, None));
    assert_eq!(f.files(), before);

    // Nothing was recorded either: the real deploy is the first one, and writes no file.
    assert_eq!(
        deploy(
            &f.session,
            f.request("p", vec![mv("m", "SELECT k FROM src")])
        )
        .await
        .version,
        Some(1)
    );
    assert_eq!(f.files(), before);

    // A dry run of a change reports it and leaves version 1 current.
    let mut change = f.request("p", vec![mv("m", "SELECT k, v FROM src")]);
    change.dry_run = true;
    let plan = deploy(&f.session, change).await;
    assert_eq!(member(&plan, "m").class, MemberClass::DefinitionChanged);
    let same = deploy(
        &f.session,
        f.request("p", vec![mv("m", "SELECT k FROM src")]),
    )
    .await;
    assert_eq!(
        (same.version, member(&same, "m").class),
        (Some(1), MemberClass::Unchanged)
    );
    assert_eq!(f.files(), before);
}

#[tokio::test]
async fn a_dry_run_names_each_members_kind_reads_and_what_it_was_compared_with() {
    let f = Fixture::new().await;
    let mut dry = f.request(
        "p",
        vec![
            view("cleaned", "SELECT k, v FROM src WHERE k > 0"),
            mv(
                "totals",
                "SELECT c.k, count(*) AS n FROM cleaned c JOIN src s ON c.k = s.k GROUP BY c.k",
            ),
        ],
    );
    dry.dry_run = true;
    let plan = deploy(&f.session, dry).await;
    assert_eq!(plan.compared_version, None);
    assert!(!plan.graph_fingerprint.is_empty());
    let src = dataset("src");
    assert_eq!(member(&plan, "cleaned").kind, MemberKind::TemporaryView);
    assert_eq!(member(&plan, "cleaned").reads, vec![src.clone()]);
    assert_eq!(member(&plan, "totals").kind, MemberKind::MaterializedView);
    assert_eq!(
        member(&plan, "totals").reads,
        vec![vec!["cleaned".to_owned()], src.clone()]
    );

    let graph = vec![table("events", "SELECT * FROM STREAM src")];
    let first = deploy(&f.session, f.request("p", graph.clone())).await;
    let mut dry = f.request("p", vec![mv("m", "SELECT k FROM src")]);
    dry.dry_run = true;
    let changed = deploy(&f.session, dry).await;
    assert_eq!(changed.compared_version, first.version);
    assert_ne!(changed.graph_fingerprint, first.graph_fingerprint);
    // A removed member keeps the kind it was deployed as, and reads nothing.
    assert_eq!(member(&changed, "events").class, MemberClass::Removed);
    assert_eq!(member(&changed, "events").kind, MemberKind::StreamingTable);
    assert!(member(&changed, "events").reads.is_empty());
    assert_eq!(member(&changed, "m").reads, vec![src]);

    let again = deploy(&f.session, f.request("p", graph)).await;
    assert_eq!(again.graph_fingerprint, first.graph_fingerprint);
    assert_eq!(again.compared_version, first.version);
}

#[tokio::test]
async fn a_dry_run_with_a_selection_has_effects_only_for_it_and_its_readers() {
    let f = Fixture::new().await;
    let mut dry = f.request(
        "p",
        vec![
            mv("a", "SELECT k FROM src"),
            mv("reader", "SELECT k FROM a"),
            mv("other", "SELECT v FROM src"),
        ],
    );
    dry.dry_run = true;
    dry.selection = vec![dataset("a")];
    let plan = deploy(&f.session, dry).await;
    assert_eq!(member(&plan, "a").effect, Effect::Initial);
    assert_eq!(member(&plan, "reader").effect, Effect::Initial);
    assert_eq!(member(&plan, "other").effect, Effect::None);
}

#[tokio::test]
async fn deploy_dry_run_stores_no_evolved_view_schema() {
    let f = Fixture::new().await;
    f.sql("CREATE TABLE base (k INT) USING parquet").await;
    f.sql("CREATE VIEW ev WITH SCHEMA EVOLUTION AS SELECT * FROM base")
        .await;
    f.sql("DROP TABLE base").await;
    f.sql("CREATE TABLE base (k INT, added STRING) USING parquet")
        .await;
    let stored = || {
        crate::store::CatalogStore::table(&*f.session.state.catalog.store, "default", "ev")
            .unwrap()
            .columns
            .len()
    };

    // A principal with groups makes the deploy analyse as the caller and again as the owner.
    let session = f
        .session
        .new_session_as(in_groups("owner", &["g"]), Arc::new(AllowAll));
    let mut dry = f.request("p", vec![mv("m", "SELECT k FROM ev")]);
    dry.dry_run = true;
    deploy(&session, dry).await;
    assert_eq!(stored(), 1);

    // An ordinary query still stores the evolved schema.
    f.sql("SELECT * FROM ev").await;
    assert_eq!(stored(), 2);
}

#[tokio::test]
async fn deploy_full_refresh_records_definition_changed() {
    let f = Fixture::new().await;
    let graph = |filter: &str| {
        vec![
            mv("up", &format!("SELECT k, v FROM src WHERE k > {filter}")),
            mv("down", "SELECT k FROM up"),
        ]
    };
    deploy(&f.session, f.request("p", graph("0"))).await;
    let plan = deploy(&f.session, f.request("p", graph("1"))).await;
    assert_eq!(plan.version, Some(2));
    let up = member(&plan, "up");
    assert_eq!(
        (up.class, up.decision),
        (MemberClass::DefinitionChanged, Some(Decision::FullRefresh))
    );
    assert!(!up.refresh_reasons.is_empty());
    assert_eq!(member(&plan, "down").class, MemberClass::Unchanged);
    assert_eq!(member(&plan, "down").effect, Effect::Initial);
}

#[tokio::test]
async fn the_pipelines_own_configuration_decides_changes_before_the_sessions() {
    const KEY: &str = "krishiv.pipeline.onDefinitionChange";
    let f = Fixture::new().await;
    let graph = |sql: &str, rule: Option<&str>| {
        let mut request = f.request("p", vec![mv("m", sql)]);
        if let Some(rule) = rule {
            request
                .analysis
                .conf
                .insert(KEY.to_owned(), rule.to_owned());
        }
        request
    };
    deploy(&f.session, graph("SELECT k FROM src", None)).await;
    refused(
        &f.session,
        graph("SELECT v FROM src", Some("error")),
        "KRISHIV_PIPELINE_DEFINITION_CHANGED",
    )
    .await;
    let error = refused(
        &f.session,
        graph("SELECT v FROM src", Some("maybe")),
        "KRISHIV_INVALID_CONFIG_VALUE",
    )
    .await;
    assert!(error.contains(KEY), "{error}");

    f.sql(&format!("SET {KEY}=error")).await;
    refused(
        &f.session,
        graph("SELECT v FROM src", None),
        "KRISHIV_PIPELINE_DEFINITION_CHANGED",
    )
    .await;
    let plan = deploy(&f.session, graph("SELECT v FROM src", Some("spark"))).await;
    assert_eq!(plan.version, Some(2));
}

#[tokio::test]
async fn deploy_changed_mv_error_default_api() {
    let f = Fixture::new().await;
    let graph = |sql: &str| {
        request(
            PipelineKey::Name("daily".to_owned()),
            Surface::Api,
            vec![mv("m", sql)],
        )
    };
    deploy(&f.session, graph("SELECT k FROM src")).await;
    let error = refused(
        &f.session,
        graph("SELECT v FROM src"),
        "KRISHIV_PIPELINE_DEFINITION_CHANGED",
    )
    .await;
    assert!(error.contains('m'));
    let mut decided = graph("SELECT v FROM src");
    decided
        .decisions
        .insert(dataset("m"), Decision::FullRefresh);
    assert_eq!(deploy(&f.session, decided).await.version, Some(2));
}

#[tokio::test]
async fn deploy_concurrent_cas() {
    let f = Fixture::new().await;
    let (a, b) = (f.session.pipelines(), f.session.pipelines());
    let (a, b) = tokio::join!(
        a.deploy(f.request("p", vec![mv("m", "SELECT k FROM src")])),
        b.deploy(f.request("p", vec![mv("m", "SELECT k FROM src")])),
    );
    // The loser either lost the race with its own class, or retried and found its own graph deployed.
    let plans: Vec<_> = [a, b]
        .into_iter()
        .filter_map(|r| match r {
            Ok(plan) => Some(plan),
            Err(error) => {
                assert!(
                    error
                        .to_string()
                        .contains("KRISHIV_PIPELINE_CONCURRENT_DEPLOY"),
                    "{error}"
                );
                None
            }
        })
        .collect();
    assert!(!plans.is_empty());
    assert!(
        plans
            .iter()
            .all(|p| p.version == Some(1) && p.pipeline_id == plans[0].pipeline_id)
    );
}

#[tokio::test]
async fn first_deploy_requires_storage_write() {
    let f = Fixture::new().await;
    let user = f.as_user("ann", &[("Path", Privilege::Modify)]);
    let mut dry = f.request("p", vec![mv("m", "SELECT no_such_column FROM src")]);
    // Refused before the graph is looked at, in a dry run too.
    refused(&user, dry.clone(), "KRISHIV_PIPELINE_STORAGE_ACCESS_DENIED").await;
    dry.dry_run = true;
    refused(&user, dry, "KRISHIV_PIPELINE_STORAGE_ACCESS_DENIED").await;
}

#[tokio::test]
async fn a_non_owner_without_manage_sees_the_storage_error() {
    let f = Fixture::new().await;
    deploy(
        &f.session,
        f.request("p", vec![mv("m", "SELECT k FROM src")]),
    )
    .await;
    let user = f.as_user("ann", &[("System", Privilege::Manage)]);
    let request = f.request("p", vec![mv("m", "SELECT k FROM src")]);
    refused(&user, request, "KRISHIV_PIPELINE_STORAGE_ACCESS_DENIED").await;
}

#[tokio::test]
async fn deployer_cannot_read_through_owner() {
    let f = Fixture::new().await;
    f.sql("CREATE TABLE secret_rows (k INT) USING parquet")
        .await;
    deploy(
        &f.session,
        f.request("p", vec![mv("m", "SELECT k FROM src")]),
    )
    .await;
    let user = f.as_user("ann", &[("secret_rows", Privilege::Select)]);
    let request = f.request("p", vec![mv("m", "SELECT k FROM secret_rows")]);
    refused(&user, request, "KRISHIV_INSUFFICIENT_PERMISSIONS").await;
    let same = deploy(
        &f.session,
        f.request("p", vec![mv("m", "SELECT k FROM src")]),
    )
    .await;
    assert_eq!(same.version, Some(1));
}

#[tokio::test]
async fn deployer_cannot_write_through_owner() {
    let f = Fixture::new().await;
    deploy(
        &f.session,
        f.request("p", vec![mv("m", "SELECT k FROM src")]),
    )
    .await;
    let user = f.as_user(
        "ann",
        &[
            ("Namespace", Privilege::Create),
            ("Schema", Privilege::Create),
        ],
    );
    let request = f.request(
        "p",
        vec![
            mv("m", "SELECT k FROM src"),
            mv("extra", "SELECT k FROM src"),
        ],
    );
    refused(&user, request, "KRISHIV_INSUFFICIENT_PERMISSIONS").await;
}

#[tokio::test]
async fn owner_group_change_keeps_ownership() {
    let f = Fixture::new().await;
    // Without MANAGE only the owner gets through, so the second deploy shows who the owner is.
    let session = |groups: &[&str]| {
        let policy = Arc::new(Denied(vec![("System", Privilege::Manage)]));
        f.session.new_session_as(in_groups("ann", groups), policy)
    };
    let first = deploy(
        &session(&["a"]),
        f.request("p", vec![mv("m", "SELECT k FROM src")]),
    )
    .await;
    for groups in [&["b", "c"][..], &[]] {
        let same = deploy(
            &session(groups),
            f.request("p", vec![mv("m", "SELECT k FROM src")]),
        )
        .await;
        assert_eq!(
            (&same.pipeline_id, same.version),
            (&first.pipeline_id, Some(1))
        );
    }
    let changed = f.request("p", vec![mv("m", "SELECT v FROM src")]);
    assert_eq!(deploy(&session(&["b"]), changed).await.version, Some(2));
}

#[tokio::test]
async fn deploy_owner_analysis_matches_run_view() {
    let f = Fixture::new().await;
    f.sql("CREATE TABLE shared_rows (k INT) USING parquet")
        .await;
    let session = f.session.new_session_as(
        in_groups("ann", &["readers"]),
        Arc::new(ReadThroughGroup("shared_rows", "readers")),
    );
    // The caller reads the table through a group; the run has no groups, so the deploy is refused.
    session
        .sql("SELECT k FROM shared_rows")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let request = f.request("p", vec![mv("m", "SELECT k FROM shared_rows")]);
    let error = refused(&session, request, "KRISHIV_PIPELINE_GRAPH_INVALID").await;
    assert!(error.contains("only through a group"), "{error}");
    deploy(&session, f.request("p", vec![mv("m", "SELECT k FROM src")])).await;
}

#[tokio::test]
async fn deploy_refuses_owner_filters_that_runs_would_not_apply() {
    let f = Fixture::new().await;
    f.sql("CREATE TABLE shared_rows (k INT) USING parquet")
        .await;
    let ann = |group| {
        f.session.new_session_as(
            in_groups("ann", &["readers"]),
            Arc::new(Filtered("shared_rows", group)),
        )
    };
    let request = || f.request("p", vec![mv("m", "SELECT k FROM shared_rows")]);
    let error = refused(
        &ann(Some("readers")),
        request(),
        "KRISHIV_UNSUPPORTED_FEATURE",
    )
    .await;
    assert!(error.contains("would not apply"), "{error}");
    // A filter the runs get too is no reason to refuse.
    deploy(&ann(None), request()).await;
}

#[tokio::test]
async fn storage_with_foreign_checkpoints_refused_unless_adopted() {
    let f = Fixture::new().await;
    std::fs::create_dir_all(f.dir.path().join("p/checkpoints/m")).unwrap();
    std::fs::write(f.dir.path().join("p/checkpoints/m/metadata"), "{}").unwrap();
    let mut request = f.request("p", vec![mv("m", "SELECT k FROM src")]);
    refused(
        &f.session,
        request.clone(),
        "KRISHIV_PIPELINE_STORAGE_NOT_EMPTY",
    )
    .await;
    request.adopt = true;
    assert_eq!(deploy(&f.session, request).await.version, Some(1));
}

#[tokio::test]
async fn a_marker_in_or_above_the_storage_is_refused_even_when_adopting() {
    let f = Fixture::new().await;
    std::fs::create_dir_all(f.dir.path().join("p")).unwrap();
    std::fs::write(f.dir.path().join("p/_krishiv_pipeline"), "x").unwrap();
    for name in ["p", "p/inner"] {
        let mut request = f.request(name, vec![mv("m", "SELECT k FROM src")]);
        request.adopt = true;
        refused(&f.session, request, "KRISHIV_PIPELINE_STORAGE_NOT_EMPTY").await;
    }
}

#[tokio::test]
async fn not_empty_check_finds_marker_below() {
    let f = Fixture::new().await;
    let below = f.dir.path().join("p/checkpoints/x");
    std::fs::create_dir_all(&below).unwrap();
    std::fs::write(below.join("_krishiv_pipeline"), "x").unwrap();
    let mut request = f.request("p", vec![mv("m", "SELECT k FROM src")]);
    request.adopt = true;
    refused(&f.session, request, "KRISHIV_PIPELINE_STORAGE_NOT_EMPTY").await;
}

#[tokio::test]
async fn nested_and_parent_storage_refused() {
    let f = Fixture::new().await;
    deploy(
        &f.session,
        f.request("a/b", vec![mv("m", "SELECT k FROM src")]),
    )
    .await;
    for name in ["a", "a/b/c"] {
        refused(
            &f.session,
            f.request(name, vec![mv("n", "SELECT k FROM src")]),
            "KRISHIV_PIPELINE_IDENTITY_CONFLICT",
        )
        .await;
    }
    deploy(
        &f.session,
        f.request("a/bc", vec![mv("n", "SELECT k FROM src")]),
    )
    .await;
}

#[tokio::test]
async fn dataset_owned_by_other_pipeline_refused() {
    let f = Fixture::new().await;
    deploy(
        &f.session,
        f.request("one", vec![mv("m", "SELECT k FROM src")]),
    )
    .await;
    let request = f.request("two", vec![mv("m", "SELECT k FROM src")]);
    refused(&f.session, request, "KRISHIV_PIPELINE_DATASET_OWNED").await;
}

#[tokio::test]
async fn a_table_no_pipeline_made_is_adopted_with_its_rows_untouched() {
    let f = Fixture::new().await;
    let lint = "a table with this name exists; the first run replaces its rows";
    let before = f.files();
    let first = f.request("p", vec![mv("src", "SELECT 1 AS other")]);
    let mut dry = first.clone();
    dry.dry_run = true;
    let plan = deploy(&f.session, dry).await;
    assert_eq!(member(&plan, "src").lints, [lint]);
    let plan = deploy(&f.session, first.clone()).await;
    assert_eq!(plan.version, Some(1));
    assert_eq!(member(&plan, "src").lints, [lint]);
    assert_eq!(f.files(), before);

    // Still so before the first run: nothing has replaced the rows.
    let plan = deploy(&f.session, first).await;
    assert_eq!(plan.version, Some(1));
    assert_eq!(member(&plan, "src").lints, [lint]);
    // The table belongs to the pipeline now.
    let other = f.request("two", vec![mv("src", "SELECT 1 AS other")]);
    refused(&f.session, other, "KRISHIV_PIPELINE_DATASET_OWNED").await;
}

#[tokio::test]
async fn a_reader_of_an_adopted_table_sees_the_definition() {
    let f = Fixture::new().await;
    let members = |column: &str| {
        vec![
            mv("src", "SELECT 1 AS other"),
            mv("reader", &format!("SELECT {column} FROM src")),
        ]
    };
    deploy(&f.session, f.request("p", members("other"))).await;
    refused(
        &f.session,
        f.request("p", members("v")),
        "UNRESOLVED_COLUMN.WITH_SUGGESTION",
    )
    .await;
}

#[tokio::test]
async fn adopting_a_table_needs_modify_and_gives_no_read_of_it() {
    let f = Fixture::new().await;
    f.sql("CREATE TABLE secret_rows (k INT) USING parquet")
        .await;
    let adopt = || mv("secret_rows", "SELECT 1 AS k");
    let user = f.as_user("ann", &[("secret_rows", Privilege::Modify)]);
    refused(
        &user,
        f.request("p", vec![adopt()]),
        "KRISHIV_INSUFFICIENT_PERMISSIONS",
    )
    .await;
    // Reading the table through another member needs the grant its old rows need.
    let user = f.as_user("ann", &[("secret_rows", Privilege::Select)]);
    let reader = mv("reader", "SELECT k FROM secret_rows");
    refused(
        &user,
        f.request("p", vec![adopt(), reader]),
        "KRISHIV_INSUFFICIENT_PERMISSIONS",
    )
    .await;
    deploy(&user, f.request("p", vec![adopt()])).await;
}

#[tokio::test]
async fn a_view_or_a_table_of_an_unknown_pipeline_is_not_adopted() {
    let f = Fixture::new().await;
    f.sql("CREATE VIEW shown AS SELECT 1 AS k").await;
    f.sql(
        "CREATE TABLE theirs (k INT) USING parquet \
         TBLPROPERTIES ('krishiv.pipeline.id' = 'another')",
    )
    .await;
    for name in ["shown", "theirs"] {
        let request = f.request("p", vec![mv(name, "SELECT 1 AS k")]);
        refused(&f.session, request, "KRISHIV_PIPELINE_TARGET_EXISTS").await;
    }
}

#[tokio::test]
async fn format_change_refused() {
    let f = Fixture::new().await;
    deploy(
        &f.session,
        f.request("p", vec![mv("m", "SELECT k FROM src")]),
    )
    .await;
    let mut changed = mv("m", "SELECT k FROM src");
    changed.format = Some("iceberg".to_owned());
    refused(
        &f.session,
        f.request("p", vec![changed]),
        "KRISHIV_PIPELINE_FORMAT_CHANGED",
    )
    .await;
}

#[tokio::test]
async fn deploy_refuses_session_scoped_reference() {
    let f = Fixture::new().await;
    f.sql("CREATE TEMPORARY VIEW mine AS SELECT 1 AS k").await;
    let request = f.request("p", vec![mv("m", "SELECT k FROM mine")]);
    refused(
        &f.session,
        request,
        "KRISHIV_PIPELINE_SESSION_SCOPED_REFERENCE",
    )
    .await;
}

#[tokio::test]
async fn deploy_refuses_secret_literal() {
    let f = Fixture::new().await;
    let mut secret = mv("m", "SELECT k FROM src");
    secret
        .table_properties
        .insert("password".to_owned(), "hunter2".to_owned());
    let error = refused(
        &f.session,
        f.request("p", vec![secret]),
        "KRISHIV_PIPELINE_SECRET_LITERAL",
    )
    .await;
    assert!(!error.contains("hunter2"));
}

#[tokio::test]
async fn persisted_output_without_storage_refused() {
    let f = Fixture::new().await;
    let request = request(
        PipelineKey::Name("p".to_owned()),
        Surface::Sdp,
        vec![mv("m", "SELECT k FROM src")],
    );
    refused(&f.session, request, "KRISHIV_PIPELINE_STORAGE_REQUIRED").await;
}

#[tokio::test]
async fn members_reading_each_other_in_a_circle_are_refused() {
    let f = Fixture::new().await;
    let graph = vec![mv("a", "SELECT k FROM b"), mv("b", "SELECT k FROM a")];
    refused(
        &f.session,
        f.request("p", graph),
        "KRISHIV_PIPELINE_GRAPH_INVALID",
    )
    .await;
}

/// `STREAM t` is a read of `t`: the member that streams from another one has its columns, and
/// comes after it.
#[tokio::test]
async fn a_stream_of_a_member_is_a_read_of_it() {
    let f = Fixture::new().await;
    let graph = vec![
        table("st", "SELECT * FROM STREAM a"),
        mv("a", "SELECT 1 AS k"),
    ];
    let plan = deploy(&f.session, f.request("p", graph)).await;
    let schema = member(&plan, "st").schema.clone().unwrap();
    let names = schema.fields().iter().map(krishiv_types::StructField::name);
    assert_eq!(names.collect::<Vec<_>>(), ["k"]);

    let circle = vec![
        table("c", "SELECT k FROM STREAM d"),
        mv("d", "SELECT k FROM c"),
    ];
    refused(
        &f.session,
        f.request("q", circle),
        "KRISHIV_PIPELINE_GRAPH_INVALID",
    )
    .await;
}

#[tokio::test]
async fn a_with_name_like_a_member_is_not_a_read_of_it() {
    let f = Fixture::new().await;
    let graph = vec![
        // Each `WITH` name is the other member's, or the member's own.
        mv("a", "WITH B AS (SELECT k FROM src) SELECT k FROM b"),
        mv("b", "WITH b AS (SELECT k FROM a) SELECT k FROM b"),
    ];
    deploy(&f.session, f.request("p", graph)).await;
}

#[tokio::test]
async fn client_code_is_refused_with_its_own_class_for_a_user_who_is_not_the_owner() {
    let f = Fixture::new().await;
    deploy(
        &f.session,
        f.request("p", vec![mv("m", "SELECT k FROM src")]),
    )
    .await;
    // The name an unregistered Python function is called under.
    let udf = crate::python_udfs::PythonUdfDef {
        name: "mine".to_owned(),
        eval_type: krishiv_plan::PythonEvalType::ArrowBatched,
        return_type: krishiv_types::DataType::Integer,
        deterministic: true,
        thread_safe: false,
    };
    let version = crate::python_udfs::ANONYMOUS_VERSION_BIT | 1;
    let call = crate::python_udfs::anonymous_call_name(&udf, version).unwrap();
    let sql = format!("SELECT session.`{call}`(k) AS k FROM src");
    let request = f.request("p", vec![mv("m", &sql)]);
    let user = f.as_user("ann", &[]);
    refused(
        &user,
        request.clone(),
        "KRISHIV_PIPELINE_USER_CODE_REQUIRES_OWNER",
    )
    .await;
    // No run can start client code yet, whoever deploys it.
    refused(&f.session, request, "KRISHIV_UNSUPPORTED_FEATURE").await;
}

/// A Python runtime that counts the `analyze` calls it is asked for and runs nothing.
#[derive(Debug, Default)]
struct CountsAnalyze(std::sync::atomic::AtomicUsize);

impl krishiv_exec::python_eval::UdfRuntime for CountsAnalyze {
    fn prepare(
        &self,
        spec: &krishiv_exec::python_eval::UdfCallSpec,
    ) -> krishiv_exec::Result<Arc<dyn krishiv_exec::python_eval::PreparedUdf>> {
        Err(not_available(&spec.name, spec.version))
    }

    fn analyze_udtf(
        &self,
        spec: &krishiv_exec::python_udtf::UdtfAnalyzeSpec,
    ) -> futures::future::BoxFuture<
        'static,
        krishiv_exec::Result<krishiv_exec::python_udtf::UdtfAnalysis>,
    > {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        let error = not_available(&spec.name, spec.version);
        Box::pin(std::future::ready(Err(error)))
    }
}

fn not_available(name: &str, version: u32) -> KrishivError {
    krishiv_common::error::KrishivUdfNotAvailable {
        name: name.to_owned(),
        version: version.to_string(),
    }
    .into()
}

#[tokio::test]
async fn non_owner_deploy_with_udtf_analyze_runs_no_code() {
    let f = Fixture::new().await;
    deploy(
        &f.session,
        f.request("p", vec![mv("m", "SELECT k FROM src")]),
    )
    .await;
    // Without a return type the function's own `analyze` gives the schema.
    let udtf = crate::python_udfs::PythonUdtfDef {
        name: "mine".to_owned(),
        eval_type: krishiv_plan::PythonEvalType::TableUdf,
        return_type: None,
        deterministic: true,
    };
    let version = crate::python_udfs::ANONYMOUS_VERSION_BIT | 1;
    let call = crate::python_udfs::anonymous_udtf_name(&udtf, version).unwrap();
    let sql = format!("SELECT * FROM session.`{call}`(1)");
    let user = f.as_user("ann", &[]);
    let runtime = Arc::new(CountsAnalyze::default());
    let count = || runtime.0.load(std::sync::atomic::Ordering::SeqCst);
    user.set_python_udf_runtime(Arc::<CountsAnalyze>::clone(&runtime));

    refused(
        &user,
        f.request("p", vec![mv("m", &sql)]),
        "KRISHIV_PIPELINE_USER_CODE_REQUIRES_OWNER",
    )
    .await;
    assert_eq!(count(), 0, "the refused deploy ran `analyze`");

    // The same text in a query of the same session does reach `analyze`.
    let frame = user.sql(&sql).await;
    if let Ok(frame) = frame {
        frame.schema().await.unwrap_err();
    }
    assert_eq!(count(), 1, "the query did not run `analyze`");
}

#[tokio::test]
async fn versions_past_the_deployment_retention_are_dropped() {
    let f = Fixture::new().await;
    let versions = |plan: &DeployPlan| -> Vec<u64> {
        let id = plan.pipeline_id.as_deref().unwrap();
        let store = &f.session.state.runtime.catalog_store;
        store.pipelines(|catalog| catalog.versions(id).collect())
    };
    let graph = |filter: u32| {
        f.request(
            "p",
            vec![mv("m", &format!("SELECT k FROM src WHERE k > {filter}"))],
        )
    };
    deploy(&f.session, graph(0)).await;
    deploy(&f.session, graph(1)).await;
    let plan = deploy(&f.session, graph(2)).await;
    assert_eq!(versions(&plan), [1, 2, 3], "100 versions are kept unset");

    f.sql("SET krishiv.pipeline.deploymentRetention=2").await;
    let plan = deploy(&f.session, graph(3)).await;
    assert_eq!(versions(&plan), [3, 4]);

    // The pipeline's own configuration wins over the session's.
    let mut own = graph(4);
    own.analysis.conf.insert(
        "krishiv.pipeline.deploymentRetention".to_owned(),
        "1".to_owned(),
    );
    let plan = deploy(&f.session, own).await;
    assert_eq!(versions(&plan), [5]);
}

#[tokio::test]
async fn an_admin_who_is_not_the_owner_is_refused_where_the_owner_has_no_grant() {
    let f = Fixture::new().await;
    deploy(
        &f.session,
        f.request("p", vec![mv("m", "SELECT k FROM src")]),
    )
    .await;
    // Nothing is granted to anybody: only the admin role reads anything.
    let admin = f.session.new_session_as(
        Principal::new("root", PrincipalKind::User),
        Arc::new(GrantsPolicy::new(
            Grants::new(Arc::new(MemoryGrantStore::new())),
            Arc::new(AllowAll),
            true,
        )),
    );
    admin
        .sql("SELECT v FROM src")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let request = f.request("p", vec![mv("m", "SELECT v FROM src")]);
    let error = refused(&admin, request, "KRISHIV_PIPELINE_GRAPH_INVALID").await;
    assert!(
        error.contains("the owner of the pipeline cannot read"),
        "{error}"
    );
}

/// A deploy of one member into `<test folder>/<storage>`.
fn into(f: &Fixture, storage: &str) -> DeployRequest {
    f.request(storage, vec![mv("m", "SELECT k FROM src")])
}

#[tokio::test]
async fn a_child_of_the_managed_root_needs_no_write_files() {
    let f = Fixture::managed("root").await;
    let ann = f.as_user("ann", &[("Path", Privilege::Modify)]);
    deploy(&ann, into(&f, "root/p")).await;
}

#[tokio::test]
async fn storage_that_is_no_direct_child_of_the_managed_root_keeps_the_check() {
    let f = Fixture::managed("root").await;
    let ann = f.as_user("ann", &[("Path", Privilege::Modify)]);
    for storage in ["root", "root/a/b", "rootother", "outside"] {
        let class = "KRISHIV_PIPELINE_STORAGE_ACCESS_DENIED";
        refused(&ann, into(&f, storage), class).await;
    }
    refused(
        &ann,
        into(&f, "root/x/../../outside"),
        "KRISHIV_PIPELINE_STORAGE_INVALID",
    )
    .await;
    // Without the setting no folder is managed.
    let plain = Fixture::new().await;
    let ann = plain.as_user("ann", &[("Path", Privilege::Modify)]);
    refused(
        &ann,
        into(&plain, "root/p"),
        "KRISHIV_PIPELINE_STORAGE_ACCESS_DENIED",
    )
    .await;
}

#[tokio::test]
async fn another_pipelines_managed_folder_still_needs_manage() {
    let f = Fixture::managed("root").await;
    deploy(&f.session, into(&f, "root/p")).await;
    let ann = f.as_user(
        "ann",
        &[("Path", Privilege::Modify), ("System", Privilege::Manage)],
    );
    let class = "KRISHIV_PIPELINE_STORAGE_ACCESS_DENIED";
    refused(&ann, into(&f, "root/p"), class).await;
}

#[test]
fn a_managed_root_that_is_no_location_stops_the_start() {
    let error = Session::builder()
        .config("krishiv.pipeline.managedStorageRoot", "not a location")
        .build()
        .err()
        .unwrap();
    assert_eq!(
        error.error_class().name(),
        "KRISHIV_INVALID_CONFIG_VALUE",
        "{error}"
    );
}

#[test]
fn a_catalog_location_that_cannot_be_used_stops_the_start() {
    let root = "file:///srv/pipelines";
    for location in [
        "not a location",
        "file:/srv/pipelines/",
        "file:///srv",
        "file:///srv/pipelines/catalog",
    ] {
        let error = Session::builder()
            .config("krishiv.pipeline.managedStorageRoot", root)
            .config("krishiv.pipeline.catalogLocation", location)
            .build()
            .err()
            .unwrap();
        assert_eq!(
            error.error_class().name(),
            "KRISHIV_INVALID_CONFIG_VALUE",
            "{error}"
        );
        assert!(!error.to_string().contains(location), "{error}");
    }
}

/// Where the local file store cannot keep sessions out of a folder, the catalog has to be in an object store.
#[test]
fn a_local_catalog_needs_a_store_that_keeps_sessions_out() {
    let config = |location: &str| {
        let mut config = Config::new();
        config
            .set("krishiv.pipeline.catalogLocation", location)
            .unwrap();
        config
    };
    #[cfg(unix)]
    {
        let dir = tempfile::tempdir().unwrap();
        let folder = dir.path().canonicalize().unwrap().join("catalog");
        let local = config(&format!("file://{}", folder.display()));
        assert!(durable::place_where(&local, true).unwrap().is_some());
    }
    let local = config("file:///srv/pipelines/catalog");
    let error = durable::place_where(&local, false).err().unwrap();
    assert_eq!(
        error.error_class().name(),
        "KRISHIV_INVALID_CONFIG_VALUE",
        "{error}"
    );
    let error = error.to_string();
    assert!(error.contains("object store"), "{error}");
    assert!(!error.contains("/srv/pipelines"), "{error}");

    let remote = config("s3://bucket/krishiv/pipelines");
    for keeps_out in [true, false] {
        assert!(durable::place_where(&remote, keeps_out).unwrap().is_some());
    }
    assert!(
        durable::place_where(&Config::new(), false)
            .unwrap()
            .is_none()
    );
}

/// A request for one materialized view filtered by `filter`, with the deploy keys of the graph.
fn keyed(f: &Fixture, filter: u32, id: Option<&str>, parent: Option<&str>) -> DeployRequest {
    let sql = format!("SELECT k FROM src WHERE k > {filter}");
    let mut request = f.request("p", vec![mv("m", &sql)]);
    for (key, value) in [
        ("krishiv.pipelines.deployId", id),
        ("krishiv.pipelines.expectedParentVersion", parent),
    ] {
        if let Some(value) = value {
            let conf = &mut request.analysis.conf;
            conf.insert(key.to_owned(), value.to_owned());
        }
    }
    request
}

#[tokio::test]
async fn the_same_deploy_id_returns_the_version_it_made() {
    let f = Fixture::new().await;
    let first = deploy(&f.session, keyed(&f, 0, Some("a"), Some("0"))).await;
    assert_eq!(first.version, Some(1));
    // Sent again, the expected parent is stale by now and the answer is still version 1.
    let again = deploy(&f.session, keyed(&f, 0, Some("a"), Some("0"))).await;
    assert_eq!(again.version, Some(1));
    assert_eq!(again.pipeline_id, first.pipeline_id);
    assert!(again.members.is_empty());
    // Also after a later version replaced it.
    let second = deploy(&f.session, keyed(&f, 1, Some("b"), Some("1"))).await;
    assert_eq!(second.version, Some(2));
    let again = deploy(&f.session, keyed(&f, 0, Some("a"), None)).await;
    assert_eq!(again.version, Some(1));
    // Neither key stays in the recorded configuration.
    let store = &f.session.state.runtime.catalog_store;
    let id = first.pipeline_id.unwrap();
    store.pipelines(|catalog| {
        let record = catalog.deployment(&id, 2).unwrap();
        assert_eq!(record.deploy_id.as_deref(), Some("b"));
        assert_eq!(record.expected_parent_version, Some(1));
        let text = format!("{}", serde_json::to_value(&**record).unwrap());
        assert!(!text.contains("krishiv.pipelines."), "{text}");
    });
}

#[tokio::test]
async fn an_unchanged_deploy_registers_a_new_display_name() {
    let f = Fixture::new().await;
    deploy(&f.session, keyed(&f, 0, None, None)).await;
    let mut request = keyed(&f, 0, None, None);
    request.display_name = Some("daily".to_owned());
    let unchanged = deploy(&f.session, request).await;
    assert_eq!(unchanged.version, Some(1));
    let store = &f.session.state.runtime.catalog_store;
    let named = store.pipelines(|catalog| catalog.id_of_name_or_alias("daily").map(str::to_owned));
    assert_eq!(named, unchanged.pipeline_id);
}

#[tokio::test]
async fn the_deploy_id_of_an_unchanged_deploy_is_kept() {
    let f = Fixture::new().await;
    deploy(&f.session, keyed(&f, 0, None, None)).await;
    let unchanged = deploy(&f.session, keyed(&f, 0, Some("a"), None)).await;
    assert_eq!(unchanged.version, Some(1));
    deploy(&f.session, keyed(&f, 1, Some("b"), None)).await;
    // Sent again, it does not bring the old graph back.
    let again = deploy(&f.session, keyed(&f, 0, Some("a"), None)).await;
    assert_eq!(again.version, Some(1));
    assert!(again.members.is_empty());
    let id = again.pipeline_id.unwrap();
    let store = &f.session.state.runtime.catalog_store;
    let current = store.pipelines(|catalog| catalog.row(&id).unwrap().current_version);
    assert_eq!(current, 2);
}

#[tokio::test]
async fn a_first_deploy_sent_twice_at_once_makes_one_pipeline() {
    let f = Fixture::new().await;
    let request = || {
        let mut request = keyed(&f, 0, Some("a"), Some("0"));
        request.key = PipelineKey::Name("daily".to_owned());
        request.surface = Surface::Api;
        request
    };
    let (a, b) = (f.session.pipelines(), f.session.pipelines());
    let (a, b) = tokio::join!(a.deploy(request()), b.deploy(request()));
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!((a.version, b.version), (Some(1), Some(1)));
    assert_eq!(a.pipeline_id, b.pipeline_id);
}

/// Runs `held` until it reaches `at`, then `other` to its end, then the rest of `held`.
pub(in crate::pipelines) async fn overtaken<T, U>(
    at: Point,
    held: impl Future<Output = T>,
    other: impl Future<Output = U>,
) -> (T, U) {
    let gate = Arc::new(Gate {
        at,
        reached: tokio::sync::Notify::new(),
        release: tokio::sync::Notify::new(),
    });
    tokio::join!(GATE.scope(Arc::clone(&gate), held), async {
        tokio::time::timeout(std::time::Duration::from_secs(60), gate.reached.notified())
            .await
            .expect("the held deploy arrives");
        let done = other.await;
        gate.release.notify_one();
        done
    })
}

#[tokio::test]
async fn a_first_deploy_overtaken_by_its_repeat_returns_that_version() {
    for at in [Point::AfterSnapshot, Point::BeforeWrite] {
        let f = Fixture::new().await;
        let request = || {
            let mut request = keyed(&f, 0, Some("a"), Some("0"));
            request.key = PipelineKey::Name("daily".to_owned());
            request.surface = Surface::Api;
            request
        };
        let (held, first) = overtaken(
            at,
            Box::pin(deploy(&f.session, request())),
            Box::pin(deploy(&f.session, request())),
        )
        .await;
        assert_eq!((held.version, first.version), (Some(1), Some(1)));
        assert_eq!(held.pipeline_id, first.pipeline_id);
        assert!(held.members.is_empty());
    }
}

#[tokio::test]
async fn an_unchanged_deploy_answers_with_the_version_recorded_for_its_id() {
    let f = Fixture::new().await;
    deploy(&f.session, keyed(&f, 0, None, None)).await;
    let (held, ()) = overtaken(
        Point::BeforeWrite,
        Box::pin(deploy(&f.session, keyed(&f, 0, Some("x"), None))),
        async {
            Box::pin(deploy(&f.session, keyed(&f, 1, None, None))).await;
            Box::pin(deploy(&f.session, keyed(&f, 1, Some("x"), None))).await;
        },
    )
    .await;
    assert_eq!(held.version, Some(2));
}

#[tokio::test]
async fn an_unchanged_deploy_overtaken_by_a_transfer_records_nothing() {
    let f = Fixture::new().await;
    let first = deploy(&f.session, keyed(&f, 0, None, None)).await;
    let id = first.pipeline_id.unwrap();
    let owner = f.as_user("owner", &[("cluster", Privilege::Manage)]);
    let key = PipelineKey::Id(id.clone());
    let (held, ()) = overtaken(
        Point::BeforeWrite,
        Box::pin(owner.pipelines().deploy(keyed(&f, 0, Some("x"), None))),
        async {
            let pipelines = f.session.pipelines();
            let moved = pipelines.transfer(&key, PrincipalKind::User, "heir").await;
            assert_eq!(moved.unwrap().owner, "heir");
        },
    )
    .await;
    let class = held.unwrap_err().error_class().name();
    assert_eq!(class, "KRISHIV_PIPELINE_STORAGE_ACCESS_DENIED");
    let names = DeployNames {
        deploy_id: Some("x".to_owned()),
        writer: None,
    };
    let store = &f.session.state.runtime.catalog_store;
    assert_eq!(store.pipelines(|c| c.version_of_deploy(&id, &names)), None);
}

#[tokio::test]
async fn a_stale_expected_parent_version_is_refused() {
    let f = Fixture::new().await;
    let class = "KRISHIV_PIPELINE_STALE_PARENT";
    refused(&f.session, keyed(&f, 0, None, Some("1")), class).await;
    deploy(&f.session, keyed(&f, 0, None, Some("0"))).await;
    refused(&f.session, keyed(&f, 1, None, Some("0")), class).await;
    // An unchanged graph is checked too.
    refused(&f.session, keyed(&f, 0, None, Some("2")), class).await;
    let plan = deploy(&f.session, keyed(&f, 1, None, Some("1"))).await;
    assert_eq!(plan.version, Some(2));
}

#[tokio::test]
async fn a_malformed_deploy_key_is_refused() {
    let f = Fixture::new().await;
    let class = "KRISHIV_PIPELINE_GRAPH_INVALID";
    refused(&f.session, keyed(&f, 0, Some(""), None), class).await;
    refused(&f.session, keyed(&f, 0, None, Some("-1")), class).await;
    refused(&f.session, keyed(&f, 0, None, Some("one")), class).await;
}

/// A streaming table that the changes in `src` are applied to, by `key` in the order of `sequence`.
#[cfg(feature = "streaming")]
fn applied(name: &str, key: &str, sequence: &str) -> MemberSpec {
    use crate::pipeline_graph::{AutoCdcSpec, CdcExpr, ScdType};

    let spec = AutoCdcSpec {
        source: "STREAM src".to_owned(),
        keys: vec![key.to_owned()],
        sequence_by: CdcExpr::Sql(sequence.to_owned()),
        delete_when: Some(CdcExpr::Sql("v = 'gone'".to_owned())),
        columns: None,
        scd_type: ScdType::Type1,
        track_history: None,
        case_sensitive: false,
    };
    let mut member = MemberSpec::new(dataset(name), MemberKind::StreamingTable);
    member.flows = vec![FlowSpec::new(
        dataset(name),
        Definition::AutoCdc(Box::new(spec)),
    )];
    member
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn an_auto_cdc_flow_deploys_a_table_with_its_metadata_column() {
    let f = Fixture::new().await;
    let graph = vec![applied("customers", "k", "k")];
    let first = deploy(&f.session, f.request("p", graph.clone())).await;
    let customers = member(&first, "customers");
    assert!(customers.auto_cdc);
    let flow = first.to_json()["members"][0]["auto_cdc_flow"].clone();
    let helper = format!("{CATALOG}.default.__spark_autocdc_aux_state_customers");
    let told = |key: &str| {
        serde_json::json!({
            "scd_type": 1, "helper_table": helper, "keys": [key], "sequence_by": "k",
        })
    };
    assert_eq!(flow, told("k"));
    assert_eq!(customers.reads, vec![dataset("src")]);
    let schema = customers.schema.clone().unwrap();
    let names = schema.fields().iter().map(krishiv_types::StructField::name);
    assert_eq!(
        names.collect::<Vec<_>>(),
        ["k", "v", "__spark_autocdc_metadata"]
    );

    let again = deploy(&f.session, f.request("p", graph)).await;
    assert_eq!(again.graph_fingerprint, first.graph_fingerprint);
    // The source and its columns are the same; only the key is another.
    let mut dry = f.request("p", vec![applied("customers", "v", "k")]);
    dry.dry_run = true;
    let changed = deploy(&f.session, dry).await;
    assert_ne!(changed.graph_fingerprint, first.graph_fingerprint);
    assert_eq!(changed.to_json()["members"][0]["auto_cdc_flow"], told("v"));

    // A removed member keeps saying what was deployed.
    let removed = deploy(
        &f.session,
        f.request("p", vec![mv("other", "SELECT k FROM src")]),
    )
    .await;
    let customers = member(&removed, "customers");
    assert_eq!(customers.class, MemberClass::Removed);
    assert_eq!(customers.auto_cdc_flow.as_ref().unwrap().keys, ["k"]);
    assert_eq!(member(&removed, "other").auto_cdc_flow, None);
}

/// A replay after a failure must give the same sequence and the same deletes.
#[cfg(feature = "streaming")]
#[tokio::test]
async fn an_auto_cdc_flow_with_a_nondeterministic_expression_is_refused() {
    use crate::pipeline_graph::{CdcExpr, ScdType};

    let f = Fixture::new().await;
    let mut deletes = applied("customers", "k", "k");
    if let Definition::AutoCdc(spec) = &mut deletes.flows[0].source {
        spec.delete_when = Some(CdcExpr::Sql("rand() > 0.5".to_owned()));
    }
    for member in [applied("customers", "k", "k + rand()"), deletes] {
        for scd_type in [ScdType::Type1, ScdType::Type2] {
            let mut member = member.clone();
            if let Definition::AutoCdc(spec) = &mut member.flows[0].source {
                spec.scd_type = scd_type;
            }
            let request = f.request("p", vec![member]);
            let text = refused(&f.session, request, "KRISHIV_UNSUPPORTED_FEATURE").await;
            assert!(text.contains("nondeterministic"), "{scd_type:?}: {text}");
        }
    }
}

#[cfg(feature = "streaming")]
#[tokio::test]
async fn an_auto_cdc_flow_shares_its_table_with_no_other_flow_and_reads_only_its_source() {
    let f = Fixture::new().await;
    let mut shared = applied("customers", "k", "k");
    shared.flows.push(FlowSpec::new(
        dataset("more"),
        Definition::Sql("SELECT * FROM STREAM src".to_owned()),
    ));
    let text = refused(
        &f.session,
        f.request("p", vec![shared]),
        "AUTOCDC_MULTIPLE_FLOWS_TO_TARGET",
    )
    .await;
    assert!(text.contains("more"), "{text}");

    let reading = applied("customers", "k", "(SELECT max(k) FROM src)");
    refused(
        &f.session,
        f.request("p", vec![reading]),
        "KRISHIV_UNSUPPORTED_FEATURE",
    )
    .await;
}
