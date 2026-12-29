// SPDX-License-Identifier: Apache-2.0
//! ON-E1: the text of a read-only session's refusals (`Session::read_only_refusal`).

use arrow_array::cast::AsArray as _;
use krishiv_plan::analyzer::{AccessDecision, Privilege, Securable, insufficient_permissions};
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

/// A target the statement check refuses itself (`check_targets`) keeps its own class.
#[test]
fn a_reserved_target_is_refused_before_the_policy() {
    let base = Session::new().unwrap();
    let e = futures::executor::block_on(base.sql("DROP TABLE system.queries"))
        .err()
        .unwrap();
    assert_eq!(e.error_class().name(), "KRISHIV_RESERVED_NAME", "{e}");
}

/// A directory that cannot be placed (`canonical_dir` of a relative path) keeps its own class in a
/// read-only session: it is no refusal of the read-only rule.
#[test]
fn a_relative_directory_keeps_its_class() {
    let base = Session::new().unwrap();
    let s = base.new_read_only_session_with_profile(base.spark_profile());
    let relative = super::canonical_dir(
        &s,
        std::path::Path::new("relative/dir"),
        Privilege::Select,
        StatementClass::Read,
    )
    .err()
    .unwrap();
    assert_eq!(
        relative.error_class().name(),
        "KRISHIV_UNSUPPORTED_FEATURE",
        "{relative}"
    );
    assert!(
        relative.to_string().contains("relative paths"),
        "{relative}"
    );
}

/// A path that cannot be resolved (`unresolved`) in a read-only session is the read-only rule's
/// refusal: every path is.
#[test]
fn an_unresolved_path_is_a_read_only_refusal() {
    let base = Session::new().unwrap();
    let s = base.new_read_only_session_with_profile(base.spark_profile());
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
}

/// A configuration handle that outlived its read-only session still refuses a change (the branch
/// with no session left to audit in).
#[test]
fn a_conf_handle_after_its_read_only_session_still_refuses() {
    let base = Session::new().unwrap();
    let s = base.new_read_only_session_with_profile(base.spark_profile());
    let conf = s.conf();
    assert!(conf.read_only_session_alive());
    drop(s);
    assert!(!conf.read_only_session_alive(), "the session is gone");
    let after = conf.set("a", "b").err().unwrap();
    assert_eq!(
        after.error_class().name(),
        "KRISHIV_MCP_STATEMENT_NOT_ALLOWED",
        "{after}"
    );
    assert_eq!(conf.get("a"), None, "nothing was set");
}

/// Every session derived from a read-only one only reads: a clone, a new session and a new
/// session for another principal under a writable policy (review of f6f3f692e, nit 1).
#[test]
fn a_session_derived_from_a_read_only_one_only_reads() {
    use krishiv_common::principal::{Principal, PrincipalKind};

    let base = Session::new().unwrap();
    assert!(!base.is_read_only());
    let s = base.new_read_only_session_with_profile(base.spark_profile());
    let as_other = s.new_session_as(
        Principal::new("grace", PrincipalKind::User),
        std::sync::Arc::clone(&base.state.policy),
    );
    let derived = [
        ("clone_session", s.clone_session().unwrap()),
        ("new_session", s.new_session()),
        ("new_session_as", as_other),
    ];
    for (how, d) in derived {
        assert!(d.is_read_only(), "{how}");
        let e = futures::executor::block_on(d.sql("CREATE TEMPORARY VIEW v AS SELECT 1 AS x"))
            .err()
            .unwrap_or_else(|| panic!("{how}: the write ran"));
        assert_eq!(
            e.error_class().name(),
            "KRISHIV_MCP_STATEMENT_NOT_ALLOWED",
            "{how}: {e}"
        );
    }
    // A writable base still gives writable sessions.
    let w = base.new_session_as(
        Principal::new("grace", PrincipalKind::User),
        std::sync::Arc::clone(&base.state.policy),
    );
    assert!(!w.is_read_only());
}

/// The class of the refusal of `privilege` on `securable` in `s`, after the session's own rules.
fn refused_class(s: &Session, securable: &Securable, privilege: Privilege) -> String {
    let e = insufficient_permissions(&s.state.principal, securable, privilege);
    s.read_only_refusal(StatementClass::Read, e)
        .error_class()
        .name()
        .to_owned()
}

/// Whether the policy of `s` denies `privilege` on `securable`.
fn denied(s: &Session, securable: &Securable, privilege: Privilege) -> bool {
    let decision = futures::executor::block_on(s.state.policy.check(
        &s.state.principal,
        securable,
        privilege,
    ));
    matches!(decision, Ok(AccessDecision::Deny { .. }))
}

#[test]
fn a_data_only_refusal_names_the_setting_unless_the_mode_refuses_first() {
    const DATA_ONLY: &str = "KRISHIV_IMPERSONATION_DATA_ONLY";
    const READ_ONLY: &str = "KRISHIV_MCP_STATEMENT_NOT_ALLOWED";
    const NO_PATHS: &str = "KRISHIV_SESSION_MODE_NOT_ALLOWED";
    let base = Session::new().unwrap();
    let data_only = base.new_data_only_session_with_profile(base.spark_profile());
    let read_only = data_only.new_read_only_session_with_profile(base.spark_profile());
    let no_paths = data_only.new_no_paths_session_with_profile(base.spark_profile());
    // `manage`: what `Manage` is refused as, which no-paths alone does not refuse.
    for (how, s, mode, manage) in [
        ("alone", &data_only, DATA_ONLY, DATA_ONLY),
        ("read-only", &read_only, READ_ONLY, READ_ONLY),
        ("no-paths", &no_paths, NO_PATHS, DATA_ONLY),
    ] {
        assert!(s.is_data_only(), "{how}");
        for (securable, privilege) in [
            (Securable::System("udf".to_owned()), Privilege::Usage),
            (Securable::System("queries".to_owned()), Privilege::Monitor),
            (Securable::System("queries".to_owned()), Privilege::Operate),
            (Securable::System("queries".to_owned()), Privilege::Manage),
        ] {
            assert!(
                denied(s, &securable, privilege),
                "{how}: {securable:?} {privilege:?}"
            );
            let expected = if privilege == Privilege::Manage {
                manage
            } else {
                mode
            };
            assert_eq!(
                refused_class(s, &securable, privilege),
                expected,
                "{how}: {securable:?} {privilege:?}"
            );
        }
    }
    // Without the setting the refusal is the plain one.
    assert_ne!(
        refused_class(
            &base,
            &Securable::System("udf".to_owned()),
            Privilege::Usage
        ),
        "KRISHIV_IMPERSONATION_DATA_ONLY"
    );
}

#[test]
fn sessions_derived_from_a_data_only_session_stay_data_only() {
    use krishiv_common::principal::{Principal, PrincipalKind};
    let base = Session::new().unwrap();
    let s = base.new_data_only_session_with_profile(base.spark_profile());
    for (how, d) in [
        ("clone", s.clone_session().unwrap()),
        ("new", s.new_session()),
        (
            "as",
            s.new_session_as(
                Principal::new("grace", PrincipalKind::User),
                std::sync::Arc::clone(&base.state.policy),
            ),
        ),
        (
            "read-only",
            s.new_read_only_session_with_profile(base.spark_profile()),
        ),
    ] {
        assert!(d.is_data_only(), "{how}");
        assert!(
            denied(&d, &Securable::System("udf".to_owned()), Privilege::Usage),
            "{how}"
        );
        let read =
            futures::executor::block_on(async { d.sql("SELECT 1 AS one").await?.collect().await })
                .unwrap_or_else(|e| panic!("{how}: data stays readable: {e}"));
        let ones: Vec<i32> = read
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_primitive::<arrow_array::types::Int32Type>()
                    .values()
                    .to_vec()
            })
            .collect();
        assert_eq!(ones, [1], "{how}");
    }
    assert!(!base.is_data_only());
}

#[test]
fn a_session_derived_from_a_built_ins_only_one_stays_built_ins_only() {
    use crate::session::SessionMode;
    use krishiv_common::principal::{Principal, PrincipalKind};
    let base = Session::new().unwrap();
    let user = || Principal::new("grace", PrincipalKind::User);
    let policy = || std::sync::Arc::clone(&base.state.policy);
    let profile = base.spark_profile();
    let s = base.new_built_ins_only_session_as_with_profile(user(), policy(), profile);
    let data_only = s.new_data_only_session_with_profile(profile);
    for (how, d, is_data_only) in [
        ("as", s.new_session_as(user(), policy()), false),
        (
            "read-only as",
            s.new_read_only_session_as_with_profile(user(), policy(), profile),
            false,
        ),
        (
            "no-paths as",
            s.new_no_paths_session_as_with_profile(user(), policy(), profile),
            false,
        ),
        (
            "data-only as",
            data_only.new_session_as(user(), policy()),
            true,
        ),
        ("data-only", data_only, true),
    ] {
        assert_eq!(d.state.mode, SessionMode::ReadOnlyBuiltins, "{how}");
        assert_eq!(d.is_data_only(), is_data_only, "{how}");
    }
}

#[test]
fn a_session_derived_from_a_built_ins_only_no_paths_one_keeps_both_limits() {
    use crate::session::SessionMode;
    use krishiv_common::principal::{Principal, PrincipalKind};
    let base = Session::new().unwrap();
    let user = || Principal::new("grace", PrincipalKind::User);
    let policy = || std::sync::Arc::clone(&base.state.policy);
    let profile = base.spark_profile();
    let s = base.new_built_ins_only_no_paths_session_as_with_profile(user(), policy(), profile);
    let data_only = s.new_data_only_session_with_profile(profile);
    let reads = base.new_read_only_session_as_with_profile(user(), policy(), profile);
    let (no_paths, read_only) = (SessionMode::NoPathsBuiltins, SessionMode::ReadOnlyBuiltins);
    for (how, d, mode, is_data_only) in [
        ("as", s.new_session_as(user(), policy()), no_paths, false),
        (
            "no-paths as",
            s.new_no_paths_session_as_with_profile(user(), policy(), profile),
            no_paths,
            false,
        ),
        (
            "no-paths",
            s.new_no_paths_session_with_profile(profile),
            no_paths,
            false,
        ),
        (
            "read-only as",
            s.new_read_only_session_as_with_profile(user(), policy(), profile),
            read_only,
            false,
        ),
        (
            "data-only as",
            data_only.new_session_as(user(), policy()),
            no_paths,
            true,
        ),
        ("data-only", data_only, no_paths, true),
        (
            "from a read-only session",
            reads.new_built_ins_only_no_paths_session_as_with_profile(user(), policy(), profile),
            read_only,
            false,
        ),
    ] {
        assert_eq!(d.state.mode, mode, "{how}");
        assert_eq!(d.is_data_only(), is_data_only, "{how}");
    }
}
