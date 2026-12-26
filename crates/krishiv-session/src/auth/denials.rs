// SPDX-License-Identifier: Apache-2.0
//! The denial counter of a server (`krishiv_auth_denied_total{surface, privilege}`, ADR 0046
//! §8): one count per access check refused with `KRISHIV_INSUFFICIENT_PERMISSIONS`, by the
//! listener the caller came in on and the privilege asked for. A server shares one
//! [`DeniedCounts`] between its listeners' guards and its sessions
//! ([`crate::Session::count_denials`]). A guard's own refusal (no session: a caller with no role,
//! a route's role check, act-as on a listener that decides none) also goes out as an audit event
//! through it ([`DeniedCounts::refused`], [`DeniedCounts::impersonation_refused`]); a session's
//! denial sends its own (`access::log_denial`).

use std::sync::atomic::{AtomicU64, Ordering};

use std::sync::{Arc, OnceLock};

use krishiv_common::principal::Principal;
use krishiv_plan::analyzer::{Privilege, Securable};

use crate::events::{AuditEventKind, EventBus};

use super::Surface;

/// Every privilege, in counter order (a closed set: the label stays bounded).
const PRIVILEGES: [Privilege; 10] = [
    Privilege::Select,
    Privilege::Modify,
    Privilege::Create,
    Privilege::Drop,
    Privilege::Monitor,
    Privilege::Usage,
    Privilege::Browse,
    Privilege::Operate,
    Privilege::Manage,
    Privilege::Impersonate,
];

/// One denial counter.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct DeniedCount {
    /// The listener.
    pub surface: Surface,
    /// The privilege asked for.
    pub privilege: Privilege,
    /// Denials so far.
    pub count: u64,
}

/// The denial counters of one server.
#[derive(Debug)]
pub struct DeniedCounts {
    /// Indexed by `surface * PRIVILEGES.len() + privilege`.
    counts: [AtomicU64; Surface::ALL.len() * PRIVILEGES.len()],
    /// The runtime's event bus, once the server hands it over ([`crate::auth::ServerAuth::send_events_to`]).
    events: OnceLock<Arc<EventBus>>,
}

impl Default for DeniedCounts {
    fn default() -> Self {
        Self {
            counts: std::array::from_fn(|_| AtomicU64::new(0)),
            events: OnceLock::new(),
        }
    }
}

impl DeniedCounts {
    /// Counters at zero.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Counts one denial of `privilege` on `surface`.
    pub fn record(&self, surface: Surface, privilege: Privilege) {
        if let Some(i) = index(surface, privilege) {
            self.counts[i].fetch_add(1, Ordering::Relaxed);
        }
    }

    /// Sends the audit events of guard refusals to `bus` from now on (normally through
    /// [`crate::auth::ServerAuth::send_events_to`]). Set once; a second call changes nothing and returns `false`.
    pub fn send_events_to(&self, bus: Arc<EventBus>) -> bool {
        self.events.set(bus).is_ok()
    }

    /// A guard's refusal of `privilege` on `securable` to `principal`, outside any session: counted
    /// as [`Self::record`] does, and sent as an `access_denied` audit event (provider `roles`, no
    /// session or query) when a bus with a sink is set.
    pub fn refused(
        &self,
        surface: Surface,
        principal: &Principal,
        securable: &Securable,
        privilege: Privilege,
    ) {
        self.record(surface, privilege);
        if let Some(bus) = self.events.get().filter(|b| b.is_active()) {
            // The securable and privilege as the 42501 denial's text names them.
            let denial =
                krishiv_plan::analyzer::insufficient_permissions(principal, securable, privilege);
            let param = |name: &str| {
                denial
                    .message_parameters()
                    .iter()
                    .find(|(n, _)| *n == name)
                    .map(|(_, v)| v.clone())
                    .unwrap_or_default()
            };
            bus.audit(AuditEventKind::AccessDenied {
                principal: principal.name.clone(),
                acting_as: None,
                delegated_by: principal.delegated_by.clone(),
                securable: param("securable"),
                privilege: param("privilege"),
                provider: "roles".to_owned(),
                error_class: denial.error_class().name().to_owned(),
                session_id: None,
                query_id: None,
            });
        }
    }

    /// A transport's refusal of act-as metadata it decides nothing about (authentication off, or no
    /// impersonation configured), by `service`: an `impersonation` audit event with decision
    /// `denied` and no end user (the metadata was never read). Not counted: no privilege was asked.
    /// Sent only once a bus with a sink is set ([`Self::send_events_to`]); with none, nothing goes out.
    pub fn impersonation_refused(&self, service: &str) {
        if let Some(bus) = self.events.get().filter(|b| b.is_active()) {
            bus.audit(AuditEventKind::Impersonation {
                service: service.to_owned(),
                principal: String::new(),
                decision: "denied".to_owned(),
            });
        }
    }

    /// Counts one denial on `surface` of the privilege named as `Privilege`'s `Display` writes it
    /// (the `privilege` parameter of `KRISHIV_INSUFFICIENT_PERMISSIONS`); an unknown name counts
    /// nothing.
    pub(crate) fn record_named(&self, surface: Surface, privilege: &str) {
        if let Some(p) = PRIVILEGES.iter().find(|p| p.to_string() == privilege) {
            self.record(surface, *p);
        }
    }

    /// Every counter, by surface then privilege.
    #[must_use]
    pub fn counts(&self) -> Vec<DeniedCount> {
        let mut out = Vec::with_capacity(self.counts.len());
        for surface in Surface::ALL {
            for privilege in PRIVILEGES {
                if let Some(i) = index(surface, privilege) {
                    out.push(DeniedCount {
                        surface,
                        privilege,
                        count: self.counts[i].load(Ordering::Relaxed),
                    });
                }
            }
        }
        out
    }
}

fn index(surface: Surface, privilege: Privilege) -> Option<usize> {
    let s = Surface::ALL.iter().position(|x| *x == surface)?;
    let p = PRIVILEGES.iter().position(|x| *x == privilege)?;
    Some(s * PRIVILEGES.len() + p)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn each_surface_and_privilege_counts_on_its_own() {
        let d = DeniedCounts::new();
        d.record(Surface::Connect, Privilege::Modify);
        d.record(Surface::Connect, Privilege::Modify);
        d.record_named(Surface::Ui, "OPERATE");
        d.record_named(Surface::Ui, "NOT_A_PRIVILEGE");
        let counts = d.counts();
        assert_eq!(counts.len(), Surface::ALL.len() * PRIVILEGES.len());
        let get = |s, p| {
            counts
                .iter()
                .find(|c| c.surface == s && c.privilege == p)
                .map(|c| c.count)
        };
        assert_eq!(get(Surface::Connect, Privilege::Modify), Some(2));
        assert_eq!(get(Surface::Ui, Privilege::Operate), Some(1));
        assert_eq!(get(Surface::Admin, Privilege::Modify), Some(0));
        assert_eq!(counts.iter().map(|c| c.count).sum::<u64>(), 3);
    }

    #[test]
    fn every_privilege_has_a_counter() {
        // A new `Privilege` variant must be added to `PRIVILEGES` (and the metric's label).
        for p in PRIVILEGES {
            assert!(index(Surface::Connect, p).is_some());
        }
        let names: Vec<String> = PRIVILEGES.iter().map(ToString::to_string).collect();
        assert_eq!(
            names,
            [
                "SELECT",
                "MODIFY",
                "CREATE",
                "DROP",
                "MONITOR",
                "USAGE",
                "BROWSE",
                "OPERATE",
                "MANAGE",
                "IMPERSONATE"
            ]
        );
    }
}
