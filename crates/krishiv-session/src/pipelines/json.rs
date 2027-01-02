// SPDX-License-Identifier: Apache-2.0
//! The JSON every surface answers for a plan, a status and a run: the CLI's `--json`, the Node.js addon
//! and the admin API. Field names are the attribute names of the Python API.

use krishiv_common::names::{NameRule, quote_if_needed};
use krishiv_types::{DataType, StructType};
use serde_json::{Value, json};

use super::{
    AutoCdcPlan, Decision, DeployPlan, MemberPlan, MemberRun, PipelineStatus, RefreshKind,
    RunRecord,
};
use crate::pipeline_graph::{CdcExpr, ScdType};

/// A name as every surface shows it: dotted, its parts quoted as Spark quotes them.
pub(super) fn dotted(parts: &[String]) -> String {
    let quoted = parts.iter().map(|p| quote_if_needed(p, NameRule::Spark4));
    quoted.collect::<Vec<_>>().join(".")
}

fn schema_json(schema: &StructType) -> Value {
    let text = DataType::Struct(schema.clone()).json();
    serde_json::from_str(&text).unwrap_or(Value::String(text))
}

fn member_plan_json(m: &MemberPlan) -> Value {
    json!({
        "name": dotted(&m.name),
        "change": m.class.as_str(),
        "decision": m.decision.map(Decision::as_str),
        "effect": m.effect.as_str(),
        "refresh_reasons": m.refresh_reasons,
        "lints": m.lints,
        "schema": m.schema.as_ref().map(schema_json),
        "downstream": m.downstream,
        "user_code": m.user_code,
        "auto_cdc": m.auto_cdc,
        "auto_cdc_flow": m.auto_cdc_flow.as_ref().map(AutoCdcPlan::to_json),
        "check_actions": m.check_actions,
        "connections": m.connections,
    })
}

fn member_run_json(m: &MemberRun) -> Value {
    json!({
        "member": dotted(&m.member),
        "status": m.status.as_str(),
        "refresh_id": m.refresh_id,
        "refresh_kind": m.refresh_kind.map(RefreshKind::as_str),
        "refresh_reasons": m.refresh_reasons,
        "error_class": m.error_class,
        "downstream": m.downstream,
    })
}

impl AutoCdcPlan {
    /// `scd_type` is 1 or 2; `sequence_by` is null when a client sent it as an expression and not as SQL text.
    pub(crate) fn to_json(&self) -> Value {
        let scd_type = match self.scd_type {
            ScdType::Type1 => 1,
            ScdType::Type2 => 2,
        };
        let sequence_by = match &self.sequence_by {
            CdcExpr::Sql(text) => Some(text),
            CdcExpr::Connect { .. } => None,
        };
        json!({
            "scd_type": scd_type,
            "helper_table": dotted(&self.helper_table),
            "keys": self.keys,
            "sequence_by": sequence_by,
        })
    }
}

impl DeployPlan {
    /// The plan as JSON, with the field names of the Python API. Names are dotted and quoted as Spark
    /// quotes them; a schema is Spark's schema JSON.
    #[must_use]
    pub fn to_json(&self) -> Value {
        let members: Vec<Value> = self.members.iter().map(member_plan_json).collect();
        json!({"pipeline_id": self.pipeline_id, "version": self.version, "members": members})
    }
}

impl PipelineStatus {
    /// The status as JSON, with the field names of the Python API.
    #[must_use]
    pub fn to_json(&self) -> Value {
        let stale: Vec<String> = self.stale_members.iter().map(|m| dotted(m)).collect();
        json!({
            "pipeline_id": self.pipeline_id,
            "name": self.name,
            "storage": self.storage,
            "owner": self.owner,
            "state": self.state.as_str(),
            "awaiting_owner": self.awaiting_owner,
            "version": self.version,
            "graph_fingerprint": self.graph_fingerprint,
            "members": self.members,
            "updated_at": self.updated_at,
            "last_run": self.last_run.as_ref().map(RunRecord::to_json),
            "last_epoch": self.last_epoch,
            "stale_members": stale,
        })
    }
}

impl RunRecord {
    /// The run as JSON, with the field names of the Python API.
    #[must_use]
    pub fn to_json(&self) -> Value {
        let members: Vec<Value> = self.members.iter().map(member_run_json).collect();
        json!({
            "run_id": self.run_id,
            "pipeline_id": self.pipeline_id,
            "version": self.version,
            "trigger": self.trigger.as_str(),
            "triggered_by": self.triggered_by,
            "run_as": self.run_as,
            "started_at": self.started_at,
            "ended_at": self.ended_at,
            "status": self.status.as_str(),
            "continuous": self.continuous,
            "error_class": self.error_class,
            "sqlstate": self.sqlstate,
            "epoch": self.epoch,
            "members": members,
        })
    }
}
