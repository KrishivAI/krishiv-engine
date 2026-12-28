// SPDX-License-Identifier: Apache-2.0
//! The access-control commands (P3-T062, design note §2.2): `GRANT`, `REVOKE`, `SHOW GRANTS` and
//! the role statements, as the front ends hand them to the session. A Krishiv extension: open
//! Spark has no grammar for them (its parser refuses `GRANT` as an unsupported Hive command), so
//! there is no Spark golden; the syntax follows the Unity Catalog form.
//!
//! Names are as written (unresolved): the session locates them the way analysis locates a read
//! (`table_ident`, `namespace_parts` of `krishiv_plan::analyzer`) before it builds a `Securable`.

use std::fmt;

use crate::secret::OptionValue;

/// A privilege.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum Privilege {
    /// Read rows.
    Select,
    /// Insert, overwrite, update or delete rows; write files under a path.
    Modify,
    /// Create an object in a namespace or catalog, or files at a new path.
    Create,
    /// Drop (or replace) the object.
    Drop,
    /// Read other principals' rows in `system.*` tables (ADR 0046 §4: the
    /// cluster-scope statements of the `ADMIN` class moved to [`Self::Manage`]).
    Monitor,
    /// Use a secret or connection without reading its value: the engine
    /// resolves it on the principal's behalf (E12). On `System("udf")`: send code the server
    /// runs (Python UDFs, data sources, artifacts; ADR 0046 §4).
    Usage,
    /// See that an object exists and its schema, without its rows (ADR 0046 §4, Unity
    /// Catalog's `BROWSE`). `Select` implies it: `krishiv_plan::analyzer::authorize` asks
    /// for `Select` when a policy does not allow `Browse`, so providers that answer only
    /// `Select` keep working.
    Browse,
    /// Act on other principals' running work: cancel their queries, kill their sessions
    /// (ADR 0046 §4; on `System("queries")` / `System("sessions")`).
    Operate,
    /// Change the server: cluster-scope statements, drain, config, resource groups (ADR 0046
    /// §4; on `System("cluster")`).
    Manage,
    /// Assert another principal's identity (ADR 0046 §5; on `System("principals")`). Never part
    /// of a role.
    Impersonate,
}

impl Privilege {
    /// Every privilege, in declaration order.
    pub const ALL: [Self; 10] = [
        Self::Select,
        Self::Modify,
        Self::Create,
        Self::Drop,
        Self::Monitor,
        Self::Usage,
        Self::Browse,
        Self::Operate,
        Self::Manage,
        Self::Impersonate,
    ];

    /// Whether the privilege changes data or objects (`Modify`, `Create`,
    /// `Drop`): a principal whose reads of the securable are filtered is
    /// never granted one (see `krishiv_plan::analyzer::authorize`).
    #[must_use]
    pub const fn changes(self) -> bool {
        matches!(self, Self::Modify | Self::Create | Self::Drop)
    }

    /// The name, as errors and grants print it (`SELECT`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Select => "SELECT",
            Self::Modify => "MODIFY",
            Self::Create => "CREATE",
            Self::Drop => "DROP",
            Self::Monitor => "MONITOR",
            Self::Usage => "USAGE",
            Self::Browse => "BROWSE",
            Self::Operate => "OPERATE",
            Self::Manage => "MANAGE",
            Self::Impersonate => "IMPERSONATE",
        }
    }
}

impl fmt::Display for Privilege {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Who a grant is for: `user:<name>`, `group:<name>` or `role:<name>`.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum Grantee {
    /// A user or service principal, by its authenticated name.
    User(String),
    /// A group the authenticator asserts for a principal.
    Group(String),
    /// A role created with `CREATE ROLE`.
    Role(String),
}

impl Grantee {
    /// `user`, `group` or `role`.
    #[must_use]
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::User(_) => "user",
            Self::Group(_) => "group",
            Self::Role(_) => "role",
        }
    }

    /// The name, without the kind.
    #[must_use]
    pub fn name(&self) -> &str {
        match self {
            Self::User(n) | Self::Group(n) | Self::Role(n) => n,
        }
    }
}

impl fmt::Display for Grantee {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}", self.kind(), self.name())
    }
}

/// What a grant is on, as written (`<securable>` of note §2.2).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum GrantObject {
    /// `CATALOG c`.
    Catalog(String),
    /// `SCHEMA | NAMESPACE | DATABASE n`: the name parts as written.
    Namespace(Vec<String>),
    /// `[TABLE] t`.
    Table(Vec<String>),
    /// `VIEW v`.
    View(Vec<String>),
    /// `FUNCTION f`.
    Function(Vec<String>),
    /// `VOLUME | PATH 'url'`: credentials in the URL stay typed (never printed).
    Path(OptionValue),
    /// `CONNECTION c`.
    Connection(String),
    /// `SECRET SCOPE s`.
    SecretScope(String),
}

impl GrantObject {
    /// The object kind as `SHOW GRANTS` prints it.
    #[must_use]
    pub const fn kind(&self) -> &'static str {
        match self {
            Self::Catalog(_) => "CATALOG",
            Self::Namespace(_) => "NAMESPACE",
            Self::Table(_) => "TABLE",
            Self::View(_) => "VIEW",
            Self::Function(_) => "FUNCTION",
            Self::Path(_) => "PATH",
            Self::Connection(_) => "CONNECTION",
            Self::SecretScope(_) => "SECRET SCOPE",
        }
    }

    /// Whether column privileges (`SELECT (a, b)`) may name it.
    #[must_use]
    pub const fn has_columns(&self) -> bool {
        matches!(self, Self::Table(_) | Self::View(_))
    }
}

/// One privilege of a `GRANT` / `REVOKE` list, with the columns of `SELECT (a, b)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrantPrivilege {
    /// The privilege.
    pub privilege: Privilege,
    /// The columns it is limited to; empty for the whole object.
    pub columns: Vec<String>,
}

/// The privileges of a `GRANT` / `REVOKE`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum GrantPrivileges {
    /// `ALL [PRIVILEGES]`: every privilege [`GRANTABLE`] lists.
    All,
    /// A list, each once.
    List(Vec<GrantPrivilege>),
}

/// The privileges `GRANT` accepts by name (note §2.1), in the order `ALL PRIVILEGES` expands to.
/// The `System(..)` privileges (`OPERATE`, `MANAGE`, `IMPERSONATE`) are the role matrix's and
/// never granted (ADR 0046 §7).
pub const GRANTABLE: [Privilege; 7] = [
    Privilege::Select,
    Privilege::Modify,
    Privilege::Create,
    Privilege::Drop,
    Privilege::Monitor,
    Privilege::Usage,
    Privilege::Browse,
];

/// The privilege named `word` (any case) in a `GRANT` list.
#[must_use]
pub fn grantable_privilege(word: &str) -> Option<Privilege> {
    GRANTABLE
        .into_iter()
        .find(|p| p.to_string().eq_ignore_ascii_case(word))
}

/// An access-control command.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AccessCommand {
    /// `GRANT privs ON object TO grantees [WITH GRANT OPTION]`.
    Grant {
        /// The privileges.
        privileges: GrantPrivileges,
        /// The object.
        object: GrantObject,
        /// The grantees, at least one.
        grantees: Vec<Grantee>,
        /// `WITH GRANT OPTION`.
        with_grant_option: bool,
    },
    /// `REVOKE [GRANT OPTION FOR] privs ON object FROM grantees`.
    Revoke {
        /// `GRANT OPTION FOR`: only the right to grant is taken back.
        grant_option_only: bool,
        /// The privileges.
        privileges: GrantPrivileges,
        /// The object.
        object: GrantObject,
        /// The grantees, at least one.
        grantees: Vec<Grantee>,
    },
    /// `SHOW GRANTS [ON object] [TO grantee]`.
    ShowGrants {
        /// Only grants on this object.
        object: Option<GrantObject>,
        /// Only this grantee's grants; none: the caller's effective grants.
        grantee: Option<Grantee>,
    },
    /// `CREATE ROLE r`.
    CreateRole {
        /// The role.
        name: String,
    },
    /// `DROP ROLE r`.
    DropRole {
        /// The role.
        name: String,
    },
    /// `GRANT ROLE r TO grantees`.
    GrantRole {
        /// The role.
        role: String,
        /// The members added.
        grantees: Vec<Grantee>,
    },
    /// `REVOKE ROLE r FROM grantees`.
    RevokeRole {
        /// The role.
        role: String,
        /// The members removed.
        grantees: Vec<Grantee>,
    },
}

impl AccessCommand {
    /// The statement's name in errors and audit records (`GRANT`, `SHOW GRANTS`, ...).
    #[must_use]
    pub const fn name(&self) -> &'static str {
        match self {
            Self::Grant { .. } => "GRANT",
            Self::Revoke { .. } => "REVOKE",
            Self::ShowGrants { .. } => "SHOW GRANTS",
            Self::CreateRole { .. } => "CREATE ROLE",
            Self::DropRole { .. } => "DROP ROLE",
            Self::GrantRole { .. } => "GRANT ROLE",
            Self::RevokeRole { .. } => "REVOKE ROLE",
        }
    }

    /// Whether the command only reads (`SHOW GRANTS`).
    #[must_use]
    pub const fn is_read(&self) -> bool {
        matches!(self, Self::ShowGrants { .. })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An exhaustive match: a new variant does not compile until it is listed.
    #[test]
    fn all_lists_every_privilege_once_in_order() {
        let listed = |p: Privilege| match p {
            Privilege::Select
            | Privilege::Modify
            | Privilege::Create
            | Privilege::Drop
            | Privilege::Monitor
            | Privilege::Usage
            | Privilege::Browse
            | Privilege::Operate
            | Privilege::Manage
            | Privilege::Impersonate => Privilege::ALL.contains(&p),
        };
        assert!(Privilege::ALL.into_iter().all(listed));
        assert!(Privilege::ALL.is_sorted_by(|a, b| a < b));
        for p in Privilege::ALL {
            assert_eq!(p.as_str(), p.to_string());
        }
    }

    #[test]
    fn names_and_privileges() {
        assert_eq!(Grantee::Role("r".to_owned()).to_string(), "role:r");
        assert_eq!(grantable_privilege("select"), Some(Privilege::Select));
        assert_eq!(grantable_privilege("Browse"), Some(Privilege::Browse));
        // The role matrix's privileges are never granted.
        for word in ["MANAGE", "OPERATE", "IMPERSONATE", "ALL", ""] {
            assert_eq!(grantable_privilege(word), None, "{word}");
        }
        assert!(GrantObject::Table(vec!["t".to_owned()]).has_columns());
        assert!(!GrantObject::Catalog("c".to_owned()).has_columns());
        let path = GrantObject::Path(OptionValue::from_user("path", "s3://u:pw@b/p"));
        assert!(!format!("{path:?}").contains("pw"), "{path:?}");
    }

    #[test]
    fn a_grantee_shows_its_kind_and_name() {
        for (grantee, shown) in [
            (Grantee::User("ann".to_owned()), "user:ann"),
            (Grantee::Group("ops".to_owned()), "group:ops"),
            (Grantee::Role("reader".to_owned()), "role:reader"),
        ] {
            assert_eq!(grantee.to_string(), shown);
        }
    }

    #[test]
    fn only_tables_and_views_take_column_privileges() {
        let name = || vec!["a".to_owned()];
        let one = || "a".to_owned();
        for (object, kind, columns) in [
            (GrantObject::Catalog(one()), "CATALOG", false),
            (GrantObject::Namespace(name()), "NAMESPACE", false),
            (GrantObject::Table(name()), "TABLE", true),
            (GrantObject::View(name()), "VIEW", true),
            (GrantObject::Function(name()), "FUNCTION", false),
            (
                GrantObject::Path(OptionValue::from_user("path", one())),
                "PATH",
                false,
            ),
            (GrantObject::Connection(one()), "CONNECTION", false),
            (GrantObject::SecretScope(one()), "SECRET SCOPE", false),
        ] {
            assert_eq!(object.kind(), kind);
            assert_eq!(object.has_columns(), columns, "{kind}");
        }
    }
}
