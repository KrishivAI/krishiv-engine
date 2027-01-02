// SPDX-License-Identifier: Apache-2.0
//! Which table an answer without a table tells about, when a name may select a version of several.

use super::{Catalog, NameForm, TableIdent};
use crate::TableRead;

/// The tables of `bases` ([`Catalog::base_tables`]) that `catalog`'s failure to answer a name with a table tells
/// about: the first that exists, else the last. All of them when that cannot be told, so whoever may learn of the
/// failure must be allowed every one.
///
/// Call it only for a caller who may use one of `bases`: it loads them.
pub async fn told_of(
    catalog: &dyn Catalog,
    mut bases: Vec<TableIdent>,
    form: NameForm,
) -> Vec<TableIdent> {
    let count = bases.len();
    for i in 0..count.saturating_sub(1) {
        let base = &bases[i];
        let real = match catalog.load_table(base, TableRead::Current, form).await {
            // `db.t.files` answered from `db.t` is its metadata table, no table of that name.
            Ok(Some(m)) => m.ident.namespace.len() >= base.namespace.len(),
            Ok(None) => false,
            Err(_) => return bases,
        };
        if real {
            return vec![bases.swap_remove(i)];
        }
    }
    bases.pop().into_iter().collect()
}
