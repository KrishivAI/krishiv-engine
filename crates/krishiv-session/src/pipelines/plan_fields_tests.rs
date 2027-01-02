// SPDX-License-Identifier: Apache-2.0
//! What a plan says of a member: user code, checks and what it uses outside the catalog.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use krishiv_common::secret::OptionValue;
use krishiv_plan::analyzer::{
    BuiltinFunctions, FunctionLookup, FunctionRegistry, Privilege, SparkProfile,
};
use krishiv_plan::{FunctionId, LogicalPlan, PlanNode, ReadSource};

use super::{CHECKS_NOT_EVALUATED, Facts, connections};
use crate::Session;
use crate::pipelines::deploy::tests::{Fixture, dataset, deploy, mv, table, view};
use crate::pipelines::{
    Definition, DeployPlan, FlowSpec, MemberClass, MemberKind, MemberPlan, MemberSpec,
};

const INVALID: &str = "KRISHIV_PIPELINE_CHECK_INVALID";

fn member<'a>(plan: &'a DeployPlan, name: &str) -> &'a MemberPlan {
    plan.members
        .iter()
        .find(|m| m.name.last().is_some_and(|last| last == name))
        .unwrap()
}

/// The four fields of a member.
fn fields(member: &MemberPlan) -> (bool, bool, Vec<&str>, Vec<&str>) {
    (
        member.user_code,
        member.auto_cdc,
        member.check_actions.iter().map(String::as_str).collect(),
        member.connections.iter().map(String::as_str).collect(),
    )
}

fn with_properties(mut member: MemberSpec, properties: &[(&str, &str)]) -> MemberSpec {
    member.table_properties = properties
        .iter()
        .map(|(key, value)| ((*key).to_owned(), (*value).to_owned()))
        .collect();
    member
}

fn sink(name: &str, format: &str, query: &str) -> MemberSpec {
    let mut member = MemberSpec::new(vec![name.to_owned()], MemberKind::Sink);
    member.format = Some(format.to_owned());
    member.flows = vec![FlowSpec::new(
        vec![name.to_owned()],
        Definition::Sql(query.to_owned()),
    )];
    member
}

#[tokio::test]
async fn members_over_catalog_tables_report_nothing() {
    let f = Fixture::new().await;
    let graph = vec![
        mv("m", "SELECT k, upper(v) AS v FROM src"),
        view("v", "SELECT k FROM src"),
        table("t", "SELECT * FROM src"),
    ];
    let plan = deploy(&f.session, f.request("p", graph)).await;
    assert_eq!(plan.members.len(), 3);
    for member in &plan.members {
        assert_eq!(fields(member), (false, false, vec![], vec![]), "{member:?}");
    }
}

#[tokio::test]
async fn a_read_by_path_is_reported_also_through_views() {
    let f = Fixture::new().await;
    let files = f.storage("files");
    f.sql(&format!(
        "INSERT OVERWRITE DIRECTORY '{files}' USING parquet SELECT * FROM src"
    ))
    .await;
    f.sql(&format!(
        "CREATE VIEW stored AS SELECT * FROM parquet.`{files}`"
    ))
    .await;
    let graph = vec![
        mv("direct", &format!("SELECT k FROM PARQUET.`{files}`")),
        mv("through_stored", "SELECT k FROM stored"),
        view("temporary", &format!("SELECT k FROM parquet.`{files}`")),
        mv("through_temporary", "SELECT k FROM temporary"),
        // A view that is the read and nothing more is kept as a file table, not as a query.
        view("whole", &format!("FROM parquet.`{files}`")),
        mv("through_whole", "SELECT k FROM whole"),
        view("over_whole", "SELECT k FROM whole"),
        mv("through_two", "SELECT k FROM over_whole"),
        mv(
            "in_subquery",
            &format!("SELECT k FROM src WHERE k IN (SELECT k FROM parquet.`{files}`)"),
        ),
        mv("catalog_only", "SELECT k FROM src"),
        // What a dataset of the graph reads is reported there.
        mv("downstream", "SELECT k FROM direct"),
    ];
    let plan = deploy(&f.session, f.request("p", graph)).await;
    for name in [
        "direct",
        "through_stored",
        "temporary",
        "through_temporary",
        "whole",
        "through_whole",
        "over_whole",
        "through_two",
        "in_subquery",
    ] {
        assert_eq!(member(&plan, name).connections, ["parquet"], "{name}");
    }
    for name in ["catalog_only", "downstream"] {
        assert!(member(&plan, name).connections.is_empty(), "{name}");
    }
}

#[tokio::test]
async fn a_sink_reports_its_format() {
    let f = Fixture::new().await;
    let graph = vec![sink("out", "Kafka", "SELECT * FROM src")];
    let mut request = f.request("p", graph);
    request.dry_run = true;
    let plan = deploy(&f.session, request).await;
    assert_eq!(
        fields(member(&plan, "out")),
        (false, false, vec![], vec!["kafka"])
    );
}

#[test]
fn a_secret_is_reported_by_its_scope_only() {
    let options = BTreeMap::from([
        (
            "sasl.password".to_owned(),
            OptionValue::reference("vault", "the_key"),
        ),
        (
            "password".to_owned(),
            OptionValue::from_user("password", "hunter2"),
        ),
        ("topic".to_owned(), OptionValue::from_user("topic", "t")),
    ]);
    let read = |source| connections(&LogicalPlan::new(PlanNode::Read(source)), &[]);
    let set = |names: &[&str]| -> BTreeSet<String> {
        names.iter().map(|name| (*name).to_owned()).collect()
    };
    assert_eq!(
        read(ReadSource::table(vec!["t".to_owned()], options.clone())),
        set(&["vault"])
    );
    let files = ReadSource::files(
        "JDBC".to_owned(),
        vec![OptionValue::reference("paths", "the_key")],
        options,
    );
    assert_eq!(read(files.clone()), set(&["jdbc", "paths", "vault"]));
    // The same read behind a temporary view, which the plan names as a table.
    let view = ReadSource::table(vec!["v".to_owned()], BTreeMap::new());
    assert_eq!(
        connections(&LogicalPlan::new(PlanNode::Read(view)), &[files]),
        set(&["jdbc", "paths", "vault"])
    );
}

#[tokio::test]
async fn declared_checks_are_reported() {
    let f = Fixture::new().await;
    let checked = with_properties(
        mv("checked", "SELECT k FROM src"),
        &[
            ("krishiv.check.known.expr", "k IS NOT NULL"),
            ("krishiv.check.known.action", " Warn "),
            // A name may have dots.
            ("krishiv.check.a.b.expr", "k > 0"),
            ("krishiv.check.a.b.action", "fail"),
            ("krishiv.check.again.expr", "k < 9"),
            ("krishiv.check.again.action", "warn"),
            ("owner_team", "x"),
        ],
    );
    let graph = vec![checked, mv("plain", "SELECT k FROM src")];
    let plan = deploy(&f.session, f.request("p", graph)).await;
    let checked = member(&plan, "checked");
    assert_eq!(checked.check_actions, ["fail", "warn"]);
    let plain = member(&plan, "plain");
    assert!(plain.check_actions.is_empty());
}

/// A run does not refresh a streaming table yet, so its checks test nothing, and the plan says so.
#[tokio::test]
async fn only_checks_no_run_applies_are_said_not_to_be_evaluated() {
    let f = Fixture::new().await;
    let check = [
        ("krishiv.check.known.expr", "k IS NOT NULL"),
        ("krishiv.check.known.action", "drop"),
    ];
    let graph = vec![
        with_properties(mv("view", "SELECT k FROM src"), &check),
        with_properties(table("stream", "SELECT * FROM src"), &check),
        table("plain", "SELECT * FROM src"),
    ];
    let plan = deploy(&f.session, f.request("p", graph)).await;
    let said = |name| {
        let lints = &member(&plan, name).lints;
        lints.iter().any(|lint| lint == CHECKS_NOT_EVALUATED)
    };
    assert!(said("stream"));
    // A run refuses a materialized view of the session catalog.
    assert!(said("view"));
    assert!(!said("plain"));
}

/// A check's expression is analysed as the deployer, as the dataset's query is.
#[tokio::test]
async fn a_check_uses_only_what_the_deployer_may() {
    let f = Fixture::new().await;
    f.session
        .sql("CREATE FUNCTION guarded(x BIGINT) RETURNS BOOLEAN RETURN x > 0")
        .await
        .unwrap()
        .collect()
        .await
        .unwrap();
    let graph = |name: &str, check: &str| {
        vec![with_properties(
            mv(name, "SELECT CAST(k AS BIGINT) AS k FROM src"),
            &[
                ("krishiv.check.c.expr", check),
                ("krishiv.check.c.action", "drop"),
            ],
        )]
    };
    let user = f.as_user("bob", &[("guarded", Privilege::Select)]);
    let pipelines = user.pipelines();
    let error = pipelines
        .deploy(f.request("p", graph("m", "guarded(k)")))
        .await
        .unwrap_err();
    assert_eq!(error.sql_state(), Some("42501"), "{error}");
    pipelines
        .deploy(f.request("p", graph("m", "k > 0")))
        .await
        .unwrap();
    // One who may call it may use it.
    deploy(&f.session, f.request("q", graph("other", "guarded(k)"))).await;
}

#[tokio::test]
async fn a_malformed_check_is_refused() {
    let f = Fixture::new().await;
    for properties in [
        &[("krishiv.check.c.expr", "k > 0")][..],
        &[("krishiv.check.c.action", "warn")],
        &[
            ("krishiv.check.c.expr", "k > 0"),
            ("krishiv.check.c.action", "ignore"),
        ],
        &[
            ("krishiv.check.c.expr", "k > 0"),
            ("krishiv.check.c.actions", "warn"),
        ],
        &[
            ("Krishiv.Check.c.expr", "k > 0"),
            ("Krishiv.Check.c.action", "warn"),
        ],
        &[
            ("krishiv.check..expr", "k > 0"),
            ("krishiv.check..action", "warn"),
        ],
        &[("krishiv.check.expr", "k > 0")],
    ] {
        let graph = vec![with_properties(mv("m", "SELECT k FROM src"), properties)];
        let error = f
            .session
            .pipelines()
            .deploy(f.request("p", graph))
            .await
            .unwrap_err();
        assert_eq!(
            error.error_class().name(),
            INVALID,
            "{properties:?}: {error}"
        );
    }
}

#[tokio::test]
async fn a_removed_member_has_every_field() {
    let f = Fixture::new().await;
    let checked = with_properties(
        mv("gone", "SELECT k FROM src"),
        &[
            ("krishiv.check.known.expr", "k > 0"),
            ("krishiv.check.known.action", "drop"),
        ],
    );
    let kept = || mv("kept", "SELECT k FROM src");
    deploy(&f.session, f.request("p", vec![checked, kept()])).await;
    let plan = deploy(&f.session, f.request("p", vec![kept()])).await;
    let gone = member(&plan, "gone");
    assert_eq!(gone.class, MemberClass::Removed);
    assert_eq!(fields(gone), (false, false, vec!["drop"], vec![]));
}

/// The built-ins and `my_udf`, a function a user wrote.
struct WithUserFunction(BuiltinFunctions);

impl FunctionRegistry for WithUserFunction {
    fn lookup(&self, name: &[String], profile: SparkProfile) -> FunctionLookup {
        if let [only] = name
            && only.eq_ignore_ascii_case("my_udf")
            && let FunctionLookup::Found(mut entry) = self.0.lookup(&["abs".to_owned()], profile)
        {
            entry.id = FunctionId::Udf {
                name: "my_udf".to_owned(),
                version: 1,
            };
            return FunctionLookup::Found(entry);
        }
        self.0.lookup(name, profile)
    }

    fn version(&self) -> u64 {
        1
    }
}

#[tokio::test]
async fn a_user_function_is_reported_where_it_runs() {
    let f = Fixture::new().await;
    let session = Session::builder()
        .functions(Arc::new(WithUserFunction(BuiltinFunctions::new())))
        .build()
        .unwrap();
    let graph = vec![
        mv("direct", "SELECT my_udf(1) AS a"),
        view("temporary", "SELECT my_udf(2) AS a"),
        mv("through_view", "SELECT a FROM temporary"),
        mv("nested", "SELECT (SELECT max(my_udf(3))) AS a"),
        mv("plain", "SELECT abs(1) AS a"),
    ];
    let mut request = f.request("p", graph);
    request.dry_run = true;
    let plan = deploy(&session, request).await;
    let running: BTreeSet<_> = plan
        .members
        .iter()
        .filter(|m| m.user_code)
        .filter_map(|m| m.name.last().map(String::as_str))
        .collect();
    assert_eq!(
        running,
        BTreeSet::from(["direct", "nested", "temporary", "through_view"])
    );
}

/// A function of the caller's session is not part of a deploy: the graph that calls it is refused,
/// so its code never passes unreported.
#[tokio::test]
async fn a_function_of_the_session_is_not_deployed() {
    let f = Fixture::new().await;
    f.sql("CREATE TEMPORARY FUNCTION mine(x INT) RETURNS INT RETURN x + 1")
        .await;
    let graph = vec![mv("m", "SELECT mine(k) AS k FROM src")];
    let error = f
        .session
        .pipelines()
        .deploy(f.request("p", graph))
        .await
        .unwrap_err();
    assert_eq!(error.error_class().name(), "UNRESOLVED_ROUTINE", "{error}");
}

#[test]
fn a_member_nothing_is_known_about_reports_everything() {
    let facts = Facts::unknown();
    assert!(facts.user_code && facts.auto_cdc);
    assert!(!facts.check_actions.is_empty() && !facts.connections.is_empty());
    let mut sink = MemberSpec::new(dataset("s"), MemberKind::Sink);
    sink.format = None;
    let facts = Facts::requested(&sink, Vec::new(), false, BTreeSet::new());
    assert_eq!(facts.connections, BTreeSet::from(["unknown".to_owned()]));
}
