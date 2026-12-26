// SPDX-License-Identifier: Apache-2.0
//! The write guard of row filters and column masks (QOD-R1 (b), E14).

use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{AnalyzedPlan, Privilege, Securable, insufficient_permissions};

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
