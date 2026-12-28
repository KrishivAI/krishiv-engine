// SPDX-License-Identifier: Apache-2.0
//! The policy of a trial analysis: it decides as the session's policy does, and is never told of a
//! refusal.

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{
    AccessDecision, AccessPolicy, BoxFuture, PolicyVersion, Principal, Privilege, Securable,
};

/// The policy of a trial analysis ([`crate::session::QueryEnv::set_quiet_denials`], P3 PR-14d):
/// decides exactly as `inner` does, but is never told of a refusal, so a trial's read denials,
/// which are answers and not refusals, leave no count or audit record in the provider
/// (T063 review R2-1). Never a session's policy: only a trial analysis' `AnalysisContext` holds it.
pub(crate) struct QuietPolicy {
    inner: Arc<dyn AccessPolicy>,
}

impl QuietPolicy {
    /// `inner`, quiet.
    pub(crate) fn new(inner: Arc<dyn AccessPolicy>) -> Self {
        Self { inner }
    }
}

impl AccessPolicy for QuietPolicy {
    fn version(&self) -> PolicyVersion {
        self.inner.version()
    }

    fn check<'a>(
        &'a self,
        principal: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        self.inner.check(principal, securable, privilege)
    }

    fn column_level(&self) -> bool {
        self.inner.column_level()
    }

    // `denied` keeps the default: told nothing.

    fn prefetch<'a>(
        &'a self,
        principal: &'a Principal,
        items: &'a [(Securable, Privilege)],
    ) -> BoxFuture<'a, ()> {
        self.inner.prefetch(principal, items)
    }

    fn decides(&self, securable: &Securable) -> bool {
        self.inner.decides(securable)
    }

    fn refusal_label(&self) -> Option<&'static str> {
        self.inner.refusal_label()
    }
}
