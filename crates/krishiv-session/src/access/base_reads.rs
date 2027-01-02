// SPDX-License-Identifier: Apache-2.0
//! The read of a name that selects a version of another table (`t.branch_x`): that table's to decide.

use krishiv_common::error::ErrorClass;
use krishiv_plan::TableRead;
use krishiv_plan::analyzer::{
    NameForm, Principal, Privilege, Securable, TableIdent, allowed, authorize_read, told_of,
};

use super::{QuietPolicy, folded};
use crate::session::QueryEnv;

/// Whether `securable`, a table's name refused to `principal` as written, is a version of a table it may read, or
/// one that such a table lacks. `false` when the name itself may be read, and for every other answer of the
/// catalog, so the caller asks about the name as written and a refusal tells nothing of what was found.
///
/// A metadata table (`t.files`) needs its whole table, as Bind and Resolve ask: refused only there, a later table
/// of the statement would be refused first and tell that no table of that name exists. `written` is the name
/// `securable` is a spelling of.
///
/// The catalog is asked only for a principal who may read a table the name could be a version of.
pub(super) async fn reads_base(
    env: &QueryEnv,
    principal: &Principal,
    written: &TableIdent,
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
    // The table a metadata table is of, without a row filter or a column mask, as written and folded. Its schema
    // alone needs no more than the table's.
    let select = env.analysis.mode.read_privilege() == Privilege::Select;
    let may_whole = async |table: &TableIdent| {
        if !may(table).await {
            return false;
        }
        if !select {
            return true;
        }
        let as_written = spelled_as(table, written);
        let mut spellings = vec![as_written.clone()];
        if !env.analysis.conf.case_sensitive {
            spellings.push(folded(&as_written));
        }
        for table in spellings {
            if !allowed(
                &policy,
                principal,
                &Securable::Table(table),
                Privilege::Select,
            )
            .await
            {
                return false;
            }
        }
        true
    };
    // `t` for `t.files.branch_x` can be what the name is of only through its metadata table.
    let may_as = async |base: &TableIdent| {
        if base.namespace.len() + 1 < ident.namespace.len() {
            may_whole(base).await
        } else {
            may(base).await
        }
    };
    let mut may_base = false;
    for base in &bases {
        may_base = may_base || may_as(base).await;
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
        Ok(Some(meta)) if meta.canonical.metadata_table().is_some() => may_whole(&meta.ident).await,
        Ok(Some(meta)) => {
            meta.ident.namespace.len() < ident.namespace.len() && may(&meta.ident).await
        }
        Err(e) if e.error_class() != ErrorClass::KrishivTimeTravelNotFound => false,
        Ok(None) | Err(_) => {
            for base in told_of(&*catalog, bases, form).await {
                if !may_as(&base).await {
                    return false;
                }
            }
            true
        }
    }
}

/// `table`, a table that `name` is a version or a metadata table of, in the letter case of `name`.
fn spelled_as(table: &TableIdent, name: &TableIdent) -> TableIdent {
    let depth = table.namespace.len();
    match name.namespace.get(depth) {
        Some(last) => TableIdent {
            catalog: name.catalog.clone(),
            namespace: name.namespace[..depth].to_vec(),
            name: last.clone(),
        },
        None => table.clone(),
    }
}
