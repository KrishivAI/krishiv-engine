// SPDX-License-Identifier: Apache-2.0
//! What a catalog restricts of a table (`TableMeta::restriction`) on every read, on every Spark profile, and through
//! the prefix cache. `analyzer/restriction/tests.rs` has the shape of the filter and masks, and their refusals.

use std::collections::BTreeMap;

use super::*;
use crate::analyzer::{
    Catalog, ColumnMask, NameForm, PredicateOp, ReadRestriction, RowPredicate, TableIdent,
    TableMeta,
};
use crate::tests::dsl::exists;
use crate::{Canonical, Pin, PolicyRef, TableRead, TableVersionSpec, TimeTravel};

/// The rows with `a > n`, and `b` as NULL.
fn above(n: i32) -> ReadRestriction {
    ReadRestriction {
        row_filter: Some(RowPredicate::Compare {
            op: PredicateOp::Gt,
            column: "a".to_owned(),
            value: Literal::Integer(n),
        }),
        masks: [("b".to_owned(), ColumnMask::Null)].into(),
    }
}

/// `ctx` with the table `t` under `r`.
fn restrict(mut ctx: AnalysisContext, r: ReadRestriction) -> AnalysisContext {
    ctx.catalogs = Arc::new(crate::analyzer::testing::OneCatalog(
        Arc::new(catalog().with_restriction(&["default"], "t", r)),
        vec!["default".to_owned()],
    ));
    ctx
}

/// The operators of the resolved plan, outermost first: the barrier hides what is below it from
/// the plan's text, so they are read from the nodes.
fn operators(a: &AnalyzedPlan) -> Vec<&'static str> {
    let mut out = Vec::new();
    let _ = visit_distinct(Node::Plan(a.plan.root()), |n| {
        if let Node::Plan(p) = n {
            out.push(match &p.node {
                PlanNode::SecurityBarrier { .. } => "barrier",
                PlanNode::Filter { .. } => "filter",
                PlanNode::Project { .. } => "project",
                PlanNode::Scan(_) => "scan",
                _ => "other",
            });
        }
        ControlFlow::Continue(())
    });
    out
}

#[test]
fn a_catalogs_restriction_guards_every_read() {
    let ctx = restrict(ctx(), above(1));
    let t = || LogicalPlan::table(["t"]);
    let a = run(t(), &ctx).unwrap();
    assert_eq!(operators(&a), ["barrier", "project", "filter", "scan"]);

    let joined = run(t().join(t(), JoinKind::Cross, JoinCondition::None), &ctx).unwrap();
    let ops = operators(&joined);
    let count = |what| ops.iter().filter(|o| **o == what).count();
    assert!(
        count("barrier") >= 1 && count("barrier") == count("scan"),
        "{ops:?}"
    );
}

#[test]
fn a_restriction_applies_on_every_profile() {
    for profile in [
        SparkProfile::V3_5,
        SparkProfile::V4_0,
        SparkProfile::V4_1,
        SparkProfile::V4_2,
        SparkProfile::V4_3,
    ] {
        let mut ctx = restrict(ctx(), above(1));
        ctx.profile = profile;
        let a = run(LogicalPlan::table(["t"]), &ctx).unwrap();
        assert_eq!(
            operators(&a),
            ["barrier", "project", "filter", "scan"],
            "{profile:?}"
        );
    }
}

#[test]
fn a_warm_prefix_does_not_outlive_a_change_of_the_restriction() {
    let cache = crate::analyzer::CachingAnalyzer::new();
    let plan = Plan::try_new(LogicalPlan::table(["t"])).unwrap();
    let mut seen = Vec::new();
    for ctx in [
        ctx(),
        restrict(ctx(), above(1)),
        restrict(ctx(), above(2)),
        ctx(),
    ] {
        let warm = block_on(cache.analyze(&plan, &ctx)).unwrap();
        let cold = block_on(DefaultAnalyzer.analyze(&plan, &ctx)).unwrap();
        assert!(warm.plan.structurally_eq(&cold.plan));
        seen.push(warm.plan);
    }
    // The three answers differ, so a stale one would have shown.
    assert!(!seen[0].structurally_eq(&seen[1]));
    assert!(!seen[1].structurally_eq(&seen[2]));
    assert!(seen[0].structurally_eq(&seen[3]));
}

/// Decides columns: every read is allowed but the column `.0`.
struct Not(&'static str);

impl AccessPolicy for Not {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        _: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let decision = match securable {
            Securable::Column { column, .. } if column == self.0 => AccessDecision::Deny {
                reason: "not granted".to_owned(),
            },
            _ => AccessDecision::Allow,
        };
        Box::pin(std::future::ready(Ok(decision)))
    }

    fn column_level(&self) -> bool {
        true
    }
}

/// `input` under a barrier a plan came with, which names `t` as the analyzer's own would.
fn barrier(input: LogicalPlan) -> LogicalPlan {
    input.security_barrier(PolicyRef::new(
        Securable::Table(TableIdent {
            catalog: "spark_catalog".to_owned(),
            namespace: vec!["default".to_owned()],
            name: "t".to_owned(),
        }),
        krishiv_common::PrincipalKey::of(&ctx().principal),
        1,
    ))
}

/// The filter a catalog puts under its barrier is not the query's read. The
/// expressions under a barrier the plan came with are, whatever guards the table itself.
#[test]
fn only_the_analyzers_own_barrier_hides_a_column_read() {
    let t = || LogicalPlan::table(["t"]);
    let with_a = || gt(c("a"), int(1));
    let refused = REFUSED;
    for restricted in [false, true] {
        let mut ctx = ctx();
        if restricted {
            ctx = restrict(ctx, above(1));
        }
        ctx.policy = Arc::new(Not("a"));
        let class = |p: LogicalPlan| class(&run(p.project(vec![c("c")]), &ctx));
        let of = format!("restricted {restricted}");
        assert_eq!(class(t()), "OK", "{of}");
        assert_eq!(class(barrier(t())), "OK", "{of}");
        assert_eq!(class(t().filter(with_a())), refused, "{of}");
        assert_eq!(class(barrier(t().filter(with_a()))), refused, "{of}");
        let twice = barrier(barrier(t().filter(with_a())));
        assert_eq!(class(twice), refused, "{of}");
        let computed = t().project(vec![c("c"), with_a()]);
        assert_eq!(class(barrier(computed)), refused, "{of}");
        let subquery = t().filter(exists(t().filter(with_a())));
        assert_eq!(class(barrier(subquery)), refused, "{of}");
    }
}

/// Answers a read of `t` with a row filter on `a`. Such a policy does not decide columns: those a
/// query reads are only reported.
struct RowsAbove;

impl AccessPolicy for RowsAbove {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        _: &'a Securable,
        _: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let decision = AccessDecision::AllowWith(RowColumnPolicy {
            row_filter: Some(Arc::new(gt(c("a"), int(1)))),
            ..RowColumnPolicy::default()
        });
        Box::pin(std::future::ready(Ok(decision)))
    }
}

/// The columns an analysis reports as read leave out a row policy's filter, and hold what is under
/// a barrier the plan came with.
#[test]
fn a_row_policys_filter_is_not_reported_as_read() {
    let mut ctx = ctx();
    ctx.policy = Arc::new(RowsAbove);
    let t = || LogicalPlan::table(["t"]);
    let read = |p: LogicalPlan| {
        let a = run(p.project(vec![c("c")]), &ctx).unwrap();
        let ops = operators(&a);
        assert!(
            ops.ends_with(&["barrier", "filter", "scan"]),
            "the policy's own barrier: {ops:?}"
        );
        let columns: Vec<String> = a.securables[0].columns.iter().cloned().collect();
        assert_eq!(a.securables.len(), 1);
        columns
    };
    assert_eq!(read(t()), ["c"]);
    assert_eq!(read(barrier(t())), ["c"]);
    let with_a = || t().filter(gt(c("a"), int(1)));
    assert_eq!(read(with_a()), ["a", "c"]);
    assert_eq!(read(barrier(with_a())), ["a", "c"]);
}

/// `t` with time travel: every older version is under [`above`]`(1)`, and the current one (version 7)
/// only when it is read by name and `.0` is set.
struct Versions(bool);

impl Catalog for Versions {
    fn name(&self) -> &str {
        "spark_catalog"
    }

    fn epoch(&self) -> u64 {
        0
    }

    fn load_table<'a>(
        &'a self,
        id: &'a TableIdent,
        read: TableRead,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<TableMeta>, KrishivError>> {
        let (canonical, version, restricted) = match read {
            TableRead::Spec(TableVersionSpec::Version(v)) => {
                let n = v.parse().unwrap();
                (Canonical::Snapshot(n), n, true)
            }
            TableRead::Pinned(pin) => (Canonical::Current, pin.version.0, false),
            _ => (Canonical::Current, 7, self.0),
        };
        Box::pin(async move {
            let table = catalog().load_table(id, TableRead::Current, form).await?;
            Ok(table.map(|t| TableMeta {
                canonical,
                pin: Some(Pin {
                    version: TableVersion(version),
                    schema_id: None,
                }),
                restriction: restricted.then(|| Arc::new(above(1))),
                ..t
            }))
        })
    }
}

/// [`ctx`] over [`Versions`].
fn versions(current_restricted: bool) -> AnalysisContext {
    let mut ctx = ctx();
    ctx.catalogs = Arc::new(crate::analyzer::testing::OneCatalog(
        Arc::new(Versions(current_restricted)),
        vec!["default".to_owned()],
    ));
    ctx
}

/// Decides columns: only the column `.0` of a table may be read, so a read of whole rows is refused.
struct Only(&'static str);

impl AccessPolicy for Only {
    fn version(&self) -> PolicyVersion {
        PolicyVersion(1)
    }

    fn check<'a>(
        &'a self,
        _: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        let allowed = match securable {
            Securable::Column { column, .. } => column == self.0,
            Securable::Table(_) => privilege == Privilege::Browse,
            _ => true,
        };
        let decision = if allowed {
            AccessDecision::Allow
        } else {
            AccessDecision::Deny {
                reason: "not granted".to_owned(),
            }
        };
        Box::pin(std::future::ready(Ok(decision)))
    }

    fn column_level(&self) -> bool {
        true
    }
}

fn older() -> LogicalPlan {
    LogicalPlan::new(PlanNode::Read(ReadSource::Table {
        time_travel: Some(TimeTravel::Spec(TableVersionSpec::Version("5".to_owned()))),
        name: vec!["t".to_owned()],
        options: BTreeMap::new(),
    }))
}

fn cross(left: LogicalPlan, right: LogicalPlan) -> LogicalPlan {
    left.join(right, JoinKind::Cross, JoinCondition::None)
}

const REFUSED: &str = "KRISHIV_INSUFFICIENT_PERMISSIONS";

/// One version of a table is restricted and another is not: the restriction's filter is not the
/// query's read of the first, whatever the query reads of the second.
#[test]
fn a_restricted_version_is_told_from_an_unrestricted_one() {
    let count = || older().aggregate(vec![], vec![count_star()]);
    let of = |p: LogicalPlan, column| p.project(vec![c(column)]);
    let current = || LogicalPlan::table(["t"]);
    let class = |p: LogicalPlan, granted| {
        let mut ctx = versions(false);
        ctx.policy = Arc::new(Only(granted));
        class(&run(p, &ctx))
    };
    // `count(*)` reads whole rows: the filter on `a` does not make it a read of `a`.
    assert_eq!(class(count(), "a"), REFUSED);
    assert_eq!(class(cross(count(), of(current(), "a")), "a"), REFUSED);
    assert_eq!(class(cross(of(current(), "a"), count()), "a"), REFUSED);
    // Nor is `a` asked of who reads `c` of both.
    let both = |column| cross(of(older(), column), of(current(), column));
    assert_eq!(class(both("c"), "c"), "OK");
    assert_eq!(class(both("a"), "a"), "OK");
    assert_eq!(class(both("a"), "c"), REFUSED);
    // The unrestricted version's own filter is the query's.
    let filtered = of(current().filter(gt(c("a"), int(1))), "c");
    assert_eq!(class(cross(of(older(), "c"), filtered), "c"), REFUSED);
}

/// A scan resolved before, accepted as unrestricted, and a read by name of the same version that the
/// catalog now restricts: nothing tells the two scans apart, so the whole table is asked, and every column
/// an expression over either scan reads.
#[test]
fn one_version_answered_both_ways_is_asked_whole_and_by_column() {
    let t = || LogicalPlan::table(["t"]);
    let analyzed = run(t(), &versions(false)).unwrap();
    let before = LogicalPlan::clone(analyzed.plan.root());
    let of = |p: LogicalPlan, column| p.project(vec![c(column)]);
    let class = |p: LogicalPlan, policy: Arc<dyn AccessPolicy>| {
        let mut ctx = versions(true);
        ctx.policy = policy;
        class(&run(p, &ctx))
    };
    // The catalog's filter on `a` must not pass for a read of `a` by `count(*)`.
    let count = t().aggregate(vec![], vec![count_star()]);
    let counted = || cross(count.clone(), of(before.clone(), "a"));
    assert_eq!(class(counted(), Arc::new(Only("a"))), REFUSED);
    // Nor the plan's own filter on `a`, under its own barrier, for the catalog's.
    let filtered = barrier(before.clone().filter(gt(c("a"), int(1))));
    let hidden = || cross(of(t(), "c"), of(filtered.clone(), "c"));
    assert_eq!(class(hidden(), Arc::new(Only("c"))), REFUSED);
    // Each column is asked too, of who may read the table. Nothing of the catalog's looks at `b` (it
    // masks it as NULL), so only the query can have read it.
    let not_b = |p: LogicalPlan| class(p, Arc::new(Not("b")));
    assert_eq!(not_b(cross(of(t(), "c"), of(before.clone(), "c"))), "OK");
    // By its filter, under its own barrier.
    let filtered = barrier(before.clone().filter(gt(c("b"), c("b"))));
    assert_eq!(not_b(cross(of(t(), "c"), of(filtered, "c"))), REFUSED);
    // By the output of the catalog's mask.
    assert_eq!(not_b(cross(of(t(), "b"), of(before.clone(), "c"))), REFUSED);
    // A projection of its own, as wide as the table but of other columns, reads what it names and no more.
    let picked = barrier(before.clone().project(vec![c("a"), c("c"), int(0)]));
    assert_eq!(not_b(cross(of(t(), "c"), of(picked, "c"))), "OK");
    let picked = barrier(before.clone().project(vec![c("a"), c("b"), int(0)]));
    assert_eq!(not_b(cross(of(t(), "c"), of(picked, "b"))), REFUSED);
    // Both run for who may read the table.
    let all: Arc<dyn AccessPolicy> = Arc::new(crate::analyzer::AllowAll);
    assert_eq!(class(counted(), Arc::clone(&all)), "OK");
    assert_eq!(class(hidden(), all), "OK");
}
