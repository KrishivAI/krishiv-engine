// SPDX-License-Identifier: Apache-2.0
//! The `MONITOR` decision behind the per-principal `system` tables.

use std::sync::{Arc, OnceLock};

use krishiv_plan::analyzer::{AccessDecision, AccessPolicy, Principal, Privilege, Securable};

/// Whether one query's principal holds `MONITOR` on the `system` securable,
/// which shows every principal's rows in `system.queries` and
/// `system.operators` (ADR 0036 update 2026-11-05). Asked once per query,
/// when analysis loads one of those tables; until then, and when the policy
/// says anything but a plain allow, the principal sees its own rows only.
pub(crate) struct Monitor {
    principal: Arc<Principal>,
    policy: Arc<dyn AccessPolicy>,
    decided: OnceLock<bool>,
    manages: OnceLock<bool>,
}

impl std::fmt::Debug for Monitor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Monitor")
            .field("decided", &self.decided.get())
            .finish_non_exhaustive()
    }
}

impl Monitor {
    pub(crate) fn new(principal: Arc<Principal>, policy: Arc<dyn AccessPolicy>) -> Self {
        Self {
            principal,
            policy,
            decided: OnceLock::new(),
            manages: OnceLock::new(),
        }
    }

    /// Asks the policy, once.
    pub(crate) async fn decide(&self) {
        if self.decided.get().is_some() {
            return;
        }
        let securable = Securable::System(crate::system::SYSTEM.to_owned());
        let allowed = matches!(
            self.policy
                .check(&self.principal, &securable, Privilege::Monitor)
                .await,
            Ok(AccessDecision::Allow)
        );
        let _ = self.decided.set(allowed);
    }

    /// Asks the policy whether the principal holds `MANAGE` on the cluster, once. It shows every
    /// pipeline in `system.pipelines` and `system.pipeline_runs`, as it does in `Pipelines::list`.
    pub(crate) async fn decide_manage(&self) {
        if self.manages.get().is_some() {
            return;
        }
        let securable = Securable::System("cluster".to_owned());
        let allowed = matches!(
            self.policy
                .check(&self.principal, &securable, Privilege::Manage)
                .await,
            Ok(AccessDecision::Allow)
        );
        let _ = self.manages.set(allowed);
    }

    /// Whether every pipeline shows.
    pub(crate) fn manages(&self) -> bool {
        self.manages.get().copied().unwrap_or(false)
    }

    /// The asking principal's ownership key ([`crate::sessions::owner_key`]).
    pub(crate) fn owner(&self) -> String {
        crate::sessions::owner_key(&self.principal)
    }

    /// Whether the asking principal, acting for itself, is `owner`.
    pub(crate) fn is(&self, owner: &crate::mv::store::MvOwner) -> bool {
        let p = &self.principal;
        p.delegated_by.is_none()
            && *owner == crate::mv::store::MvOwner::new(p.name.clone(), p.tenant.clone(), p.kind)
    }

    /// Whether every principal's rows show.
    pub(crate) fn sees_all(&self) -> bool {
        self.decided.get().copied().unwrap_or(false)
    }
}
