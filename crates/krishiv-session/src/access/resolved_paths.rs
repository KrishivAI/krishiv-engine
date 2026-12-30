// SPDX-License-Identifier: Apache-2.0
//! `ResolvedPaths`: the session's policy is asked about a local path with its links resolved.

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_common::secret::OptionValue;
use krishiv_plan::analyzer::{
    AccessDecision, AccessPolicy, BoxFuture, PolicyVersion, Principal, Privilege, Securable,
};

/// Wraps the policy a session is given. A table's path reaches a check from the catalog as written,
/// so a link in it would otherwise be asked about under its own name. A local path that cannot be
/// resolved is denied without asking a policy that decides it.
pub(crate) struct ResolvedPaths(Arc<dyn AccessPolicy>);

impl ResolvedPaths {
    pub(crate) fn wrap(inner: Arc<dyn AccessPolicy>) -> Arc<dyn AccessPolicy> {
        Arc::new(Self(inner))
    }
}

/// The securable the policy is asked about: `None` for a local path that cannot be resolved.
fn resolved(securable: &Securable) -> Option<Securable> {
    let Securable::Path(value) = securable else {
        return Some(securable.clone());
    };
    let Some(path) = value.as_plain().filter(|path| path.starts_with("file:")) else {
        return Some(securable.clone());
    };
    let parts = super::canonical_parts(&krishiv_exec::files::native_path(path))?;
    let path = format!("file:/{}", parts.join("/"));
    Some(Securable::Path(OptionValue::from_user("path", &path)))
}

impl AccessPolicy for ResolvedPaths {
    fn version(&self) -> PolicyVersion {
        self.0.version()
    }

    fn check<'a>(
        &'a self,
        principal: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        Box::pin(async move {
            match resolved(securable) {
                Some(asked) => self.0.check(principal, &asked, privilege).await,
                None if !self.0.decides(securable) => {
                    self.0.check(principal, securable, privilege).await
                }
                None => Ok(AccessDecision::Deny {
                    reason: "the path cannot be resolved".to_owned(),
                }),
            }
        })
    }

    fn column_level(&self) -> bool {
        self.0.column_level()
    }

    fn denied(&self, principal: &Principal, securable: &Securable, privilege: Privilege) {
        let asked = resolved(securable);
        self.0
            .denied(principal, asked.as_ref().unwrap_or(securable), privilege);
    }

    fn prefetch<'a>(
        &'a self,
        principal: &'a Principal,
        items: &'a [(Securable, Privilege)],
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let asked: Vec<_> = items
                .iter()
                .filter_map(|(securable, privilege)| Some((resolved(securable)?, *privilege)))
                .collect();
            self.0.prefetch(principal, &asked).await;
        })
    }

    fn decides(&self, securable: &Securable) -> bool {
        self.0.decides(securable)
    }

    fn refusal_label(&self) -> Option<&'static str> {
        self.0.refusal_label()
    }
}
