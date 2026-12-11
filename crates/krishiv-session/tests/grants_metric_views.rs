// SPDX-License-Identifier: Apache-2.0
//! Metric views under the `grants` provider (review of the metric-view read, finding 3 of the
//! delta review): a column-level grant over an aggregate of a metric view asks only the columns
//! the query uses, a leftover read asks whole rows, and a metric view nested in a
//! `SQL SECURITY DEFINER` view is pinned like any stored view the definer view reaches.
#![cfg(test)]

use std::sync::Arc;

use futures::executor::block_on;
use krishiv_common::error::KrishivError;
use krishiv_session::grants::{Grants, GrantsPolicy, MemoryGrantStore};
use krishiv_session::{AccessPolicy, AllowAll, EngineRuntime, Principal, PrincipalKind, Session};

struct World {
    rt: Arc<EngineRuntime>,
    grants: Arc<Grants>,
    _dir: tempfile::TempDir,
}

impl World {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let rt = EngineRuntime::builder()
            .config(
                "spark.sql.warehouse.dir",
                dir.path().join("wh").to_str().unwrap(),
            )
            .build()
            .unwrap();
        Self {
            rt,
            grants: Grants::new(Arc::new(MemoryGrantStore::new())),
            _dir: dir,
        }
    }

    fn session(&self, p: Principal, admin: bool) -> Session {
        let policy = Arc::new(GrantsPolicy::new(
            Arc::clone(&self.grants),
            Arc::new(AllowAll),
            admin,
        ));
        Session::builder()
            .runtime(Arc::clone(&self.rt))
            .principal(p)
            .access_policy(Arc::clone(&policy) as Arc<dyn AccessPolicy>)
            .grants(policy)
            .build()
            .unwrap()
    }

    fn user(&self, name: &str) -> Session {
        self.session(Principal::new(name, PrincipalKind::User), false)
    }

    fn admin(&self) -> Session {
        self.session(Principal::new("root", PrincipalKind::User), true)
    }
}

fn ok(s: &Session, sql: &str) {
    block_on(async { s.sql(sql).await?.collect().await }).unwrap_or_else(|e| panic!("{sql}: {e}"));
}

/// Every row of `sql`, its columns joined by `|`.
fn rows(s: &Session, sql: &str) -> Result<Vec<String>, KrishivError> {
    block_on(async {
        let batches = s.sql(sql).await?.collect().await?;
        let mut out = Vec::new();
        for b in &batches {
            for r in 0..b.num_rows() {
                let row: Vec<String> = b
                    .columns()
                    .iter()
                    .map(|c| arrow_cast::display::array_value_to_string(c, r).unwrap())
                    .collect();
                out.push(row.join("|"));
            }
        }
        Ok(out)
    })
}

fn read(s: &Session, sql: &str) -> Vec<String> {
    rows(s, sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// A refusal of a definer's read as its reader sees it: 42501, every parameter redacted, none of
/// `hidden` shown.
#[track_caller]
fn assert_redacted(s: &Session, sql: &str, hidden: &[&str]) {
    let e = match rows(s, sql) {
        Err(e) => e.to_string(),
        Ok(r) => panic!("{sql}: expected a refusal, got {r:?}"),
    };
    assert!(
        e.contains(krishiv_common::secret::REDACTED) && e.contains("42501"),
        "{sql}: {e}"
    );
    for h in hidden {
        assert!(!e.contains(h), "{sql}: {h}: {e}");
    }
}

/// root's table `t` (ana, carl) and `secret`, both granted to ana and bob; bob may create in
/// `ns2`, ana in `default` and may use `ns2`.
fn base(w: &World) -> (Session, Session, Session, Session) {
    let (root, ana, bob, carl) = (w.admin(), w.user("ana"), w.user("bob"), w.user("carl"));
    ok(&root, "CREATE TABLE t (owner STRING, a INT) USING parquet");
    ok(&root, "INSERT INTO t VALUES ('ana', 1), ('carl', 5)");
    ok(&root, "CREATE TABLE secret (s STRING) USING parquet");
    ok(&root, "INSERT INTO secret VALUES ('S3CRET')");
    ok(&root, "CREATE NAMESPACE ns2");
    ok(&root, "GRANT CREATE ON SCHEMA default TO user:ana");
    ok(&root, "GRANT CREATE ON SCHEMA ns2 TO user:bob");
    ok(&root, "GRANT USAGE ON SCHEMA ns2 TO user:ana");
    for u in ["ana", "bob"] {
        ok(&root, &format!("GRANT SELECT ON TABLE t TO user:{u}"));
        ok(&root, &format!("GRANT SELECT ON TABLE secret TO user:{u}"));
    }
    (root, ana, bob, carl)
}

/// ana's definer view `default.{v}` over `q`, readable by bob and carl.
fn definer_view(ana: &Session, v: &str, q: &str) {
    ok(
        ana,
        &format!("CREATE VIEW default.{v} SQL SECURITY DEFINER AS {q}"),
    );
    for u in ["bob", "carl"] {
        ok(
            ana,
            &format!("GRANT SELECT ON VIEW default.{v} TO user:{u}"),
        );
    }
}

/// `CREATE VIEW {name} WITH METRICS` over `source`: dimension `owner`, measures `total` =
/// `sum(a)` and `secrets` = `count(secret_col)` when `secret` is set.
fn metric_view(name: &str, source: &str, secret: bool) -> String {
    let extra = if secret {
        "\n  - name: secrets\n    expr: count(secret_col)"
    } else {
        ""
    };
    format!(
        "CREATE VIEW {name} WITH METRICS LANGUAGE YAML AS $$\nversion: 0.1\nsource: {source}\n\
         dimensions:\n  - name: owner\n    expr: owner\nmeasures:\n  - name: total\n    expr: sum(a){extra}\n$$"
    )
}

/// root's `pm (owner STRING, a INT, secret_col STRING)`; bob may read only `owner` and `a`, and
/// may read root's metric view `mv` over it.
#[test]
fn a_column_grant_is_asked_only_the_columns_a_metric_view_aggregate_uses() {
    let w = World::new();
    let (root, _ana, bob, _carl) = base(&w);
    ok(
        &root,
        "CREATE TABLE pm (owner STRING, a INT, secret_col STRING) USING parquet",
    );
    ok(&root, "INSERT INTO pm VALUES ('ana', 1, 'TOPSECRET')");
    ok(&root, "GRANT SELECT (owner, a) ON pm TO user:bob");
    ok(&root, &metric_view("default.mv", "default.pm", true));
    ok(&root, "GRANT SELECT ON VIEW default.mv TO user:bob");
    assert_eq!(
        read(
            &bob,
            "SELECT owner, measure(total) FROM default.mv GROUP BY owner"
        ),
        ["ana|1"]
    );
    // A measure over `secret_col` is asked of `secret_col`.
    let e = rows(&bob, "SELECT measure(secrets) FROM default.mv").unwrap_err();
    assert_eq!(
        e.error_class().name(),
        "KRISHIV_INSUFFICIENT_PERMISSIONS",
        "{e}"
    );
    assert!(!e.to_string().contains("TOPSECRET"), "{e}");
    // A leftover read (no aggregate) is asked whole rows of the source, `secret_col` included;
    // with the whole table it fails only later, as unplannable.
    let e = rows(&bob, "SELECT owner FROM default.mv").unwrap_err();
    assert_eq!(
        e.error_class().name(),
        "KRISHIV_INSUFFICIENT_PERMISSIONS",
        "{e}"
    );
    let e = rows(&root, "SELECT owner FROM default.mv").unwrap_err();
    assert_ne!(
        e.error_class().name(),
        "KRISHIV_INSUFFICIENT_PERMISSIONS",
        "{e}"
    );
}

/// ana's definer view over bob's metric view pins it: once bob drops and re-creates it, the
/// definer view is refused, redacted, for every reader until ana alters it.
#[test]
fn a_metric_view_recreated_by_another_principal_fails_the_definer_view_closed() {
    let w = World::new();
    let (_root, ana, bob, carl) = base(&w);
    ok(&bob, &metric_view("ns2.bmv", "default.t", false));
    ok(&bob, "GRANT SELECT ON VIEW ns2.bmv TO user:ana");
    let q = "SELECT owner, measure(total) AS total FROM ns2.bmv GROUP BY owner";
    definer_view(&ana, "dmv", q);
    let mut got = read(&carl, "SELECT * FROM default.dmv");
    got.sort();
    assert_eq!(got, ["ana|1", "carl|5"]);
    ok(&bob, "DROP VIEW ns2.bmv");
    ok(&bob, &metric_view("ns2.bmv", "default.t", false));
    ok(&bob, "GRANT SELECT ON VIEW ns2.bmv TO user:ana");
    for s in [&carl, &bob, &ana] {
        assert_redacted(s, "SELECT * FROM default.dmv", &["bmv", "bob", "ns2"]);
    }
    ok(&ana, &format!("ALTER VIEW default.dmv AS {q}"));
    let mut got = read(&carl, "SELECT * FROM default.dmv");
    got.sort();
    assert_eq!(got, ["ana|1", "carl|5"]);
}
