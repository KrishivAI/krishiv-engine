// SPDX-License-Identifier: Apache-2.0
//! The `writes` that a statement's target checks gather ([`super::Session::authorize_statement`]).

use futures::executor::block_on;
use krishiv_plan::analyzer::SparkProfile;

use crate::Session;

/// The names of the objects the checks of `sql` list as writes.
fn writes(s: &Session, sql: &str) -> Vec<String> {
    let env = s.query_env();
    let statement = krishiv_sql::parse_statement(sql, &env.parser).unwrap();
    let class = s.statement_class(&statement, &env);
    block_on(s.authorize_statement(&statement, class, &env)).unwrap();
    env.used
        .snapshot()
        .writes
        .iter()
        .map(|w| w.name.clone())
        .collect()
}

#[test]
fn a_name_the_checks_ask_twice_is_one_write() {
    let s = Session::builder().build().unwrap();
    for sql in ["DROP TABLE T", "DROP TABLE t", "INSERT INTO T SELECT 1"] {
        let names = writes(&s, sql);
        let [name] = names.as_slice() else {
            panic!("{sql}: {names:?}");
        };
        assert!(name.ends_with("`t`"), "{sql}: {name}");
    }
}

#[test]
fn a_sessions_own_temporary_view_is_no_write() {
    let s = Session::builder()
        .profile(SparkProfile::V4_3)
        .build()
        .unwrap();
    let view = "CREATE TEMPORARY VIEW v AS SELECT 1 AS x";
    block_on(block_on(s.sql(view)).unwrap().collect()).unwrap();
    for sql in [
        "DROP TABLE v",
        "DROP TABLE session.V",
        "DROP VIEW session.v",
        "DROP VIEW system.session.v",
        "INSERT INTO session.v SELECT 1",
    ] {
        assert_eq!(writes(&s, sql), Vec::<String>::new(), "{sql}");
    }
    // The same names with no such view are stored objects.
    for sql in [
        "DROP TABLE w",
        "DROP TABLE session.w",
        "DROP VIEW session.w",
    ] {
        assert_eq!(writes(&s, sql).len(), 1, "{sql}");
    }
}
