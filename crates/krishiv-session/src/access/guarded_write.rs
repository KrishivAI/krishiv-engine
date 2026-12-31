// SPDX-License-Identifier: Apache-2.0
//! The write guards of row filters and column masks (QOD-R1 (b), E14), and of a table whose catalog restricts
//! its reads (I7).

use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{
    AnalyzedPlan, Privilege, Securable, TableMeta, insufficient_permissions,
};

use crate::session::Session;

/// QOD-R1 (b), E14: a query that reads any table through a row filter or column mask (a scan
/// under a security barrier) writes nothing, wherever it would write: rows a principal sees only
/// filtered or masked never land in a table or a directory others read whole. Audited as a
/// `Modify` refusal on `system`.`filtered_read`.
///
/// `analyzed` is the query as analyzed, before a cached subplan is replaced by its snapshot and
/// before a `MERGE` copies its source: the plan that runs may read the rows without the barrier.
pub(crate) fn refuse_guarded_write(
    session: &Session,
    analyzed: &AnalyzedPlan,
) -> Result<(), KrishivError> {
    if !analyzed.plan.root().reads_through_barrier() {
        return Ok(());
    }
    let securable = Securable::System("filtered_read".to_owned());
    session
        .state
        .policy
        .denied(&session.state.principal, &securable, Privilege::Modify);
    Err(insufficient_permissions(
        &session.state.principal,
        &securable,
        Privilege::Modify,
    ))
}

/// A write that replaces, changes or removes rows of `target` is refused when the catalog restricts what this
/// principal reads of it (I7, `TableMeta::restrictions`): it would act on rows the principal does not see, or write
/// masked values back over the real ones. Audited as a `Modify` refusal on the table. A plain append is not asked
/// here: it reads and replaces nothing.
pub(crate) fn refuse_restricted_target(
    session: &Session,
    target: &TableMeta,
) -> Result<(), KrishivError> {
    if target.restrictions.is_none() {
        return Ok(());
    }
    let securable = Securable::Table(target.ident.clone());
    session
        .state
        .policy
        .denied(&session.state.principal, &securable, Privilege::Modify);
    Err(insufficient_permissions(
        &session.state.principal,
        &securable,
        Privilege::Modify,
    ))
}
