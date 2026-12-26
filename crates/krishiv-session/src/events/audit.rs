// SPDX-License-Identifier: Apache-2.0
//! Audit events (design `P3-E9-query-events.md` §3.2, plan row SN3): what happened outside any one query's
//! rows (a sign-in, an impersonation, a refused check, an admin action), on the same bus and sinks as the
//! query events, as [`EngineEvent::Audit`](super::EngineEvent::Audit).
//!
//! What is never carried: a credential, the name a failed sign-in presented, an error message. A securable is
//! printed as a denial's text prints it (`Securable`'s `Display`: a path's credentials redacted, ADR 0038).

use serde_json::{Value, json};

use super::{EventKindTag, SCHEMA_NAME, SchemaVersion};

/// One audit event.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct AuditEvent {
    /// The schema version.
    pub version: SchemaVersion,
    /// From the bus's one counter, shared with the query events.
    pub seq: u64,
    /// When it was emitted, milliseconds since the epoch.
    pub emitted_at_ms: i64,
    /// `krishiv.compute.id` of the runtime that emitted it.
    pub compute_id: String,
    /// What happened.
    pub kind: AuditEventKind,
}

/// What an audit event records.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum AuditEventKind {
    /// A server authenticated a caller. At most one a minute per surface, method and principal (a client
    /// authenticates every request).
    AuthSucceeded {
        /// The listener: `connect`, `flight_sql`, `http`, ...
        surface: String,
        /// How: `token`, `oidc`, `mtls`, `basic`, ...
        method: String,
        /// The principal it authenticated as.
        principal: String,
    },
    /// A server refused a credential. Never the name it presented.
    AuthFailed {
        /// The listener.
        surface: String,
        /// The method tried.
        method: String,
        /// `missing`, `invalid`, `expired`, `throttled` or `unavailable`.
        reason: String,
    },
    /// A service asked to act for another principal.
    Impersonation {
        /// The authenticated caller (the service).
        service: String,
        /// The principal it asked to act for.
        principal: String,
        /// `allowed` or `denied`.
        decision: String,
    },
    /// An access check refused a principal (one per refusal the session's denial record writes).
    AccessDenied {
        /// The session's principal.
        principal: String,
        /// The principal the check was for when not the session's: the definer of a `SQL SECURITY DEFINER`
        /// view the session read, quoted as the denial names it.
        acting_as: Option<String>,
        /// The service acting for the session's principal, if any.
        delegated_by: Option<String>,
        /// The securable, printed as the denial's text prints it.
        securable: String,
        /// The privilege refused.
        privilege: String,
        /// Who refused: `roles`, `grants`, `external`, ... (the denial counter's label).
        provider: String,
        /// The refusal's error class: `KRISHIV_INSUFFICIENT_PERMISSIONS` for a refused privilege, or
        /// `KRISHIV_UNSUPPORTED_FEATURE` when the check failed closed because it could not name what the
        /// statement touches (then `securable` and `privilege` are empty).
        error_class: String,
        /// The session it was refused in, if any.
        session_id: Option<String>,
        /// The query the check was for, when its statement had one.
        query_id: Option<String>,
    },
    /// An operator or admin action through the admin API: a mutating call that reached it, or any call it
    /// refused (a read RPC such as `GetConfig` or `GetDrainStatus` too: that refusal's one audit event; it
    /// makes no `access_denied`).
    AdminOperation {
        /// Who asked.
        principal: String,
        /// The `krishiv.admin.v1` RPC: `Drain`, `ResumeServing`, `CancelQuery`, `KillSession`, ...
        operation: String,
        /// What it acted on (session or query ids, a tag selector, an etag or key changes), as the
        /// `krishiv::admin_action` record names it; `None` when empty.
        target: Option<String>,
        /// `allowed`, `denied` or `failed`.
        outcome: String,
    },
}

impl AuditEventKind {
    /// The tag of this kind.
    #[must_use]
    pub const fn tag(&self) -> EventKindTag {
        match self {
            Self::AuthSucceeded { .. } => EventKindTag::AuthSucceeded,
            Self::AuthFailed { .. } => EventKindTag::AuthFailed,
            Self::Impersonation { .. } => EventKindTag::Impersonation,
            Self::AccessDenied { .. } => EventKindTag::AccessDenied,
            Self::AdminOperation { .. } => EventKindTag::AdminOperation,
        }
    }

    fn body(&self) -> Value {
        match self {
            Self::AuthSucceeded {
                surface,
                method,
                principal,
            } => json!({"surface": surface, "method": method, "principal": principal}),
            Self::AuthFailed {
                surface,
                method,
                reason,
            } => json!({"surface": surface, "method": method, "reason": reason}),
            Self::Impersonation {
                service,
                principal,
                decision,
            } => json!({"service": service, "principal": principal, "decision": decision}),
            Self::AccessDenied {
                principal,
                acting_as,
                delegated_by,
                securable,
                privilege,
                provider,
                error_class,
                session_id,
                query_id,
            } => json!({
                "principal": principal,
                "acting_as": acting_as,
                "delegated_by": delegated_by,
                "securable": securable,
                "privilege": privilege,
                "provider": provider,
                "error_class": error_class,
                "session_id": session_id,
                "query_id": query_id,
            }),
            Self::AdminOperation {
                principal,
                operation,
                target,
                outcome,
            } => json!({
                "principal": principal,
                "operation": operation,
                "target": target,
                "outcome": outcome,
            }),
        }
    }
}

impl AuditEvent {
    /// The event as the `krishiv.event.v1` JSON document: no `query` member; `compute_id` at the top.
    #[must_use]
    pub fn to_json(&self) -> Value {
        let mut doc = json!({
            "schema": SCHEMA_NAME,
            "minor": self.version.minor,
            "seq": self.seq,
            "emitted_at_ms": self.emitted_at_ms,
            "kind": self.kind.tag().name(),
            "compute_id": self.compute_id,
        });
        if let (Some(doc), Value::Object(body)) = (doc.as_object_mut(), self.kind.body()) {
            doc.extend(body);
        }
        doc
    }
}
