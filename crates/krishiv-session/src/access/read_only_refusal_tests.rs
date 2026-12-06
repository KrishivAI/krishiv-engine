// SPDX-License-Identifier: Apache-2.0
//! ON-E1: the text of a read-only session's refusals (`Session::read_only_refusal`).

use krishiv_plan::analyzer::{Privilege, Securable, insufficient_permissions};
use krishiv_sql::StatementClass;

use super::read_only_statement;
use crate::session::Session;

/// The refusal names what to change: the privilege a read needs, or that it reads by path;
/// the bare class only for a statement that is not a read.
#[test]
fn a_refused_read_says_why() {
    let base = Session::new().unwrap();
    let s = base.new_read_only_session_with_profile(base.spark_profile());
    let principal = std::sync::Arc::clone(&s.state.principal);
    let system = Securable::System("queries".to_owned());
    let path = Securable::Path(krishiv_common::secret::OptionValue::Plain(
        "file:/data/p".to_owned(),
    ));
    let text = |class, securable: &Securable, privilege| {
        let e = insufficient_permissions(&principal, securable, privilege);
        s.read_only_refusal(class, e).to_string()
    };
    let monitor = text(StatementClass::Read, &system, Privilege::Monitor);
    assert!(
        monitor.contains("is of class READ, but it needs MONITOR."),
        "{monitor}"
    );
    let by_path = text(StatementClass::Read, &path, Privilege::Select);
    assert!(
        by_path.contains("is of class READ, but it reads by path."),
        "{by_path}"
    );
    let ddl = text(StatementClass::Ddl, &system, Privilege::Monitor);
    assert!(ddl.contains("is of class DDL."), "{ddl}");
    // A read the inner policy denies keeps its own class.
    let denied = text(StatementClass::Read, &system, Privilege::Select);
    assert!(
        denied.contains("KRISHIV_INSUFFICIENT_PERMISSIONS"),
        "{denied}"
    );
    // The other session passes every error as it is.
    let e = insufficient_permissions(&principal, &system, Privilege::Monitor);
    let plain = base.read_only_refusal(StatementClass::Read, e).to_string();
    assert!(
        plain.contains("KRISHIV_INSUFFICIENT_PERMISSIONS"),
        "{plain}"
    );
}

/// The statement check before the policy (`authorize_statement`): a read that needs a privilege
/// outside `Select` and `Browse` says which; no SQL statement reaches it today (review of
/// ffce13d63), so its text is pinned here.
#[test]
fn a_read_needing_more_than_select_says_which() {
    let text = |class, privileges: &[Privilege]| {
        read_only_statement(class, privileges.iter().copied()).map_err(|e| e.to_string())
    };
    assert!(
        text(
            StatementClass::Read,
            &[Privilege::Select, Privilege::Browse]
        )
        .is_ok()
    );
    let manage = text(
        StatementClass::Read,
        &[Privilege::Select, Privilege::Manage],
    )
    .unwrap_err();
    assert!(
        manage.contains("KRISHIV_MCP_STATEMENT_NOT_ALLOWED"),
        "{manage}"
    );
    assert!(
        manage.contains("is of class READ, but it needs MANAGE."),
        "{manage}"
    );
    let write = text(StatementClass::Write, &[]).unwrap_err();
    assert!(write.contains("is of class WRITE."), "{write}");
}

/// The refusals made around the policy: a target the statement check refuses itself (`check_targets`),
/// a directory that cannot be placed (`canonical_dir`) and a path that cannot be resolved
/// (`unresolved`); in a read-only session a path is refused by the read-only rule.
#[test]
fn refusals_around_the_policy() {
    let base = Session::new().unwrap();
    let e = futures::executor::block_on(base.sql("DROP TABLE system.queries"))
        .err()
        .unwrap();
    assert_eq!(e.error_class().name(), "KRISHIV_RESERVED_NAME", "{e}");

    let s = base.new_read_only_session_with_profile(base.spark_profile());
    let relative = super::canonical_dir(
        &s,
        std::path::Path::new("relative/dir"),
        Privilege::Select,
        StatementClass::Read,
    )
    .err()
    .unwrap();
    assert!(
        relative.to_string().contains("relative paths"),
        "{relative}"
    );

    let unresolved = super::unresolved(&s, StatementClass::Read, "file:/gone/p", Privilege::Select);
    assert_eq!(
        unresolved.error_class().name(),
        "KRISHIV_MCP_STATEMENT_NOT_ALLOWED",
        "{unresolved}"
    );
    assert!(
        unresolved.to_string().contains("but it reads by path."),
        "{unresolved}"
    );

    // A configuration handle that outlived its read-only session still refuses a change.
    let conf = s.conf();
    drop(s);
    let after = conf.set("a", "b").err().unwrap();
    assert_eq!(
        after.error_class().name(),
        "KRISHIV_MCP_STATEMENT_NOT_ALLOWED",
        "{after}"
    );
}
