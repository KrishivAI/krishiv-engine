// SPDX-License-Identifier: Apache-2.0
//! The policy an overwrite condition is bound under: writing a table does not need reading it.

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{
    AccessDecision, AccessPolicy, BoxFuture, PolicyVersion, Principal, Privilege, Securable,
    TableIdent,
};

/// The policy of the analysis that binds an overwrite's condition against its own target: the read
/// of `target` and of its columns is allowed, because the statement is already authorized to
/// `Modify` it, and the `LIMIT 0` query returns no row of it. Spark asks no `Select` for `REPLACE
/// WHERE` or a static `PARTITION`. Under a policy that decides columns the caller asks `inner` for
/// the columns a written condition reads (`Session::overwrite_filter`). Everything else is
/// `inner`'s answer. Never a session's policy.
pub(crate) struct WriteTargetPolicy {
    inner: Arc<dyn AccessPolicy>,
    target: TableIdent,
}

impl WriteTargetPolicy {
    /// `inner`, with the read of `target` and its columns allowed.
    pub(crate) fn new(inner: Arc<dyn AccessPolicy>, target: TableIdent) -> Self {
        Self { inner, target }
    }
}

impl AccessPolicy for WriteTargetPolicy {
    fn version(&self) -> PolicyVersion {
        self.inner.version()
    }

    fn check<'a>(
        &'a self,
        principal: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        if matches!(privilege, Privilege::Select | Privilege::Browse)
            && matches!(
                securable,
                Securable::Table(t) | Securable::Column { table: t, .. } if *t == self.target
            )
        {
            return Box::pin(std::future::ready(Ok(AccessDecision::Allow)));
        }
        self.inner.check(principal, securable, privilege)
    }

    fn column_level(&self) -> bool {
        self.inner.column_level()
    }

    fn denied(&self, principal: &Principal, securable: &Securable, privilege: Privilege) {
        self.inner.denied(principal, securable, privilege);
    }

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

#[cfg(test)]
mod tests {
    use krishiv_plan::analyzer::PrincipalKind;

    use super::*;

    #[derive(Debug)]
    struct DenyAll;

    impl AccessPolicy for DenyAll {
        fn version(&self) -> PolicyVersion {
            PolicyVersion(1)
        }

        fn check<'a>(
            &'a self,
            _: &'a Principal,
            _: &'a Securable,
            _: Privilege,
        ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
            let reason = "no grant".to_owned();
            Box::pin(std::future::ready(Ok(AccessDecision::Deny { reason })))
        }
    }

    #[test]
    fn only_the_read_of_the_target_is_allowed() {
        let ident = |name: &str| TableIdent {
            catalog: "c".to_owned(),
            namespace: vec!["n".to_owned()],
            name: name.to_owned(),
        };
        let policy = WriteTargetPolicy::new(Arc::new(DenyAll), ident("t"));
        let principal = Principal::new("ana", PrincipalKind::User);
        let allowed = |name: &str, privilege| {
            let table = Securable::Table(ident(name));
            let column = Securable::Column {
                table: ident(name),
                column: "a".to_owned(),
            };
            let [table, column] = [table, column].map(|on| {
                let decision =
                    futures::executor::block_on(policy.check(&principal, &on, privilege));
                matches!(decision, Ok(AccessDecision::Allow))
            });
            assert_eq!(table, column, "{name} {privilege:?}");
            table
        };
        assert!(allowed("t", Privilege::Select));
        assert!(allowed("t", Privilege::Browse));
        assert!(!allowed("t", Privilege::Modify));
        assert!(!allowed("other", Privilege::Select));
    }
}
