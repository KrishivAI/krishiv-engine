// SPDX-License-Identifier: Apache-2.0
//! The names that belong to the engine: a statement that would create, replace, drop or write something in the
//! `system` catalog or in `information_schema` is refused, whoever the principal is.

use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{Privilege, Securable};
use krishiv_sql::ast::{DdlName, Statement};

/// `KRISHIV_RESERVED_NAME` for a statement that creates, replaces, drops or
/// writes something in the `system` catalog (P2-T126) or the session catalog's `information_schema`
/// namespace: those tables belong to the engine, whoever the principal is.
pub(super) fn reject_system_write(
    securable: &Securable,
    privilege: Privilege,
) -> Result<(), KrishivError> {
    if !matches!(
        privilege,
        Privilege::Create | Privilege::Drop | Privilege::Modify
    ) {
        return Ok(());
    }
    let (name, kind) = match securable {
        Securable::Table(t) | Securable::View(t) if crate::system::is_system(&t.catalog) => {
            (t.to_string(), "tables")
        }
        Securable::Table(t) | Securable::View(t)
            if t.catalog.eq_ignore_ascii_case(crate::catalog::CATALOG)
                && matches!(t.namespace.as_slice(), [n] if crate::information_schema::is_namespace(n)) =>
        {
            (t.to_string(), "tables")
        }
        Securable::Namespace(parts)
            if parts.first().is_some_and(|c| crate::system::is_system(c))
                || matches!(parts.as_slice(), [c, n] if c.eq_ignore_ascii_case(crate::catalog::CATALOG)
                    && crate::information_schema::is_namespace(n)) =>
        {
            (parts.join("."), "namespaces")
        }
        _ => return Ok(()),
    };
    Err(krishiv_common::error::KrishivReservedName {
        name,
        kind: kind.to_owned(),
    }
    .into())
}

/// `CREATE|DROP DATABASE|SCHEMA|NAMESPACE system`: the name itself is
/// reserved, not only what would be created inside it.
pub(super) fn reject_system_namespace(statement: &Statement) -> Result<(), KrishivError> {
    let name = match statement {
        Statement::CreateNamespace(n) => &n.name,
        Statement::DropNamespace(n) => &n.name,
        _ => return Ok(()),
    };
    match name {
        // `system` or `spark_catalog.system`: the same database, however
        // it is spelled.
        DdlName::Parts(o)
            if match o.parts.as_slice() {
                [first, second] => {
                    crate::system::is_system(&first.value)
                        || (first.value.eq_ignore_ascii_case("spark_catalog")
                            && (crate::system::is_system(&second.value)
                                || crate::information_schema::is_namespace(&second.value)))
                }
                [only] => {
                    crate::system::is_system(&only.value)
                        || crate::information_schema::is_namespace(&only.value)
                }
                parts => parts
                    .first()
                    .is_some_and(|p| crate::system::is_system(&p.value)),
            } =>
        {
            Err(krishiv_common::error::KrishivReservedName {
                name: o
                    .parts
                    .iter()
                    .map(|p| p.value.as_str())
                    .collect::<Vec<_>>()
                    .join("."),
                kind: "namespaces".to_owned(),
            }
            .into())
        }
        _ => Ok(()),
    }
}
