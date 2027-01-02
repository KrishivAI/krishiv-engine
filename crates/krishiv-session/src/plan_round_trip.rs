// SPDX-License-Identifier: Apache-2.0
//! The serialize-through mode (`krishiv.exec.debug.planRoundTrip`, P2-T173,
//! design P2-T171 section 8.1): with it on, every query's physical plan is
//! encoded to `krishiv.plan.v1` and decoded before it runs, as a worker
//! would receive it.

use krishiv_common::config::{Config, ConfigValue, EXEC_DEBUG_PLAN_ROUND_TRIP};
use krishiv_common::error::{InternalError, KrishivError};
use krishiv_exec::physical::PhysicalPlan;

/// `plan` as a worker receives it in the serialize-through mode: encoded
/// and decoded again, or `None` when the mode is off.
///
/// # Errors
/// `INTERNAL_ERROR` when the format cannot carry the plan or it decodes to
/// a different plan.
pub(crate) fn round_trip(
    plan: &PhysicalPlan,
    config: &Config,
) -> Result<Option<PhysicalPlan>, KrishivError> {
    let on = config
        .get(&EXEC_DEBUG_PLAN_ROUND_TRIP)
        .and_then(ConfigValue::as_bool)
        .unwrap_or(false);
    if !on {
        return Ok(None);
    }
    if plan.has_decided_scan() {
        return Err(krishiv_common::error::KrishivUnsupportedFeature {
            feature: "a Python data source, or a table its catalog plans, in a distributed plan"
                .to_owned(),
        }
        .into());
    }
    let fail = |what: String| -> KrishivError {
        InternalError {
            message: format!("plan round trip: {what}"),
        }
        .into()
    };
    // The codec does not carry the guarded-scan set (coordinator-side, design
    // `P3-E14-security-barrier.md` §6) nor a connector scan's decision (it goes with the splits),
    // nor predicate transfer steps (they run in the planning process only): all three are taken
    // off the plan that is sent.
    let mut sent = plan.clone().without_transfers().without_guarded();
    let decisions = sent.take_connector_decisions();
    // An SDK connector's options may hold secrets, which go to a task beside the plan's bytes.
    let (bytes, secrets) =
        krishiv_plan_codec::encode_with_secrets(&sent).map_err(|e| fail(e.to_string()))?;
    let mut back = krishiv_plan_codec::decode_with_secrets(
        &bytes,
        &krishiv_plan_codec::Limits::default(),
        &krishiv_plan_codec::ReaderFeatures::all(),
        &secrets,
    )
    .map_err(|e| fail(e.to_string()))?;
    if back != sent {
        return Err(fail(
            "the decoded plan differs from the encoded one".to_owned(),
        ));
    }
    // It runs in this process, whose resolver holds the scans bound by those decisions.
    back.put_connector_decisions(&decisions);
    // Their scan errors stay withheld in this mode too.
    Ok(Some(back.with_guarded_of(plan)))
}
