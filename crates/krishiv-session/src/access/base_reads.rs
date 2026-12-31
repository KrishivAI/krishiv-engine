// SPDX-License-Identifier: Apache-2.0
//! The read of a name that selects a version of another table (`t.branch_x`): that table's to decide.

use krishiv_common::error::ErrorClass;
use krishiv_plan::TableRead;
use krishiv_plan::analyzer::{
    NameForm, Principal, Privilege, Securable, TableIdent, authorize_read, told_of,
};

use super::QuietPolicy;
use crate::session::QueryEnv;

/// Whether `securable`, a table's name refused to `principal` as written, is a version of a table it may read, or
/// one that such a table lacks. `false` when the name itself may be read, and for every other answer of the
/// catalog, so the caller asks about the name as written and a refusal tells nothing of what was found.
///
/// The catalog is asked only for a principal who may read a table the name could be a version of.
pub(super) async fn reads_base(
    env: &QueryEnv,
    principal: &Principal,
    securable: &Securable,
    privilege: Privilege,
) -> bool {
    let Securable::Table(ident) = securable else {
        return false;
    };
    let Some(catalog) = env.analysis.catalogs.catalog(&ident.catalog) else {
        return false;
    };
    let bases = catalog.base_tables(ident);
    if bases.is_empty() {
        return false;
    }
    let policy = QuietPolicy::new(std::sync::Arc::clone(&env.analysis.policy));
    // A row filter or a column mask is no refusal: Bind places it over the read.
    let may = async |table: &TableIdent| {
        let table = Securable::Table(table.clone());
        authorize_read(&policy, principal, &table, privilege, privilege)
            .await
            .is_ok()
    };
    if may(ident).await {
        return false;
    }
    let mut may_base = false;
    for base in &bases {
        may_base = may_base || may(base).await;
    }
    if !may_base {
        return false;
    }
    let form = NameForm {
        case_sensitive: env.analysis.conf.case_sensitive,
        qualified: true,
        temporary_only: false,
    };
    match catalog.load_table(ident, TableRead::Current, form).await {
        Ok(Some(meta)) => {
            meta.ident.namespace.len() < ident.namespace.len() && may(&meta.ident).await
        }
        Err(e) if e.error_class() != ErrorClass::KrishivTimeTravelNotFound => false,
        Ok(None) | Err(_) => {
            for base in told_of(&*catalog, bases, form).await {
                if !may(&base).await {
                    return false;
                }
            }
            true
        }
    }
}
