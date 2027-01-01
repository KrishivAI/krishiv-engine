// SPDX-License-Identifier: Apache-2.0
//! The access policy a deploy analyses its members under: the session's own, except that the
//! datasets this deploy adds may be read by the members that name them. They have no catalog
//! entry yet, so no grant on them can exist.

use std::collections::BTreeSet;
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_common::principal::Principal;
use krishiv_plan::analyzer::{
    AccessDecision, AccessPolicy, BoxFuture, PolicyVersion, Privilege, Securable, TableIdent,
};

use super::DatasetName;

/// `inner`, with reads of `added` allowed.
pub(crate) struct AddedMembers {
    inner: Arc<dyn AccessPolicy>,
    added: BTreeSet<DatasetName>,
}

impl AddedMembers {
    /// `added` holds full names, as the catalog spells them. Only a dataset with no catalog entry
    /// may be among them: an existing table keeps the grants it has.
    pub(crate) fn new(inner: Arc<dyn AccessPolicy>, added: BTreeSet<DatasetName>) -> Self {
        Self { inner, added }
    }

    fn is_added(&self, table: &TableIdent) -> bool {
        self.added.contains(&table.parts())
    }

    fn allows(&self, securable: &Securable, privilege: Privilege) -> bool {
        matches!(privilege, Privilege::Select | Privilege::Browse)
            && match securable {
                Securable::Table(table) | Securable::Column { table, .. } => self.is_added(table),
                _ => false,
            }
    }
}

/// `inner`, with every path below one folder allowed: a pipeline's flows keep their checkpoints in the storage the
/// engine manages, which no grant names.
#[cfg(feature = "streaming")]
pub(super) struct OwnFolder {
    inner: Arc<dyn AccessPolicy>,
    /// As the policy is asked about paths, without a `/` at the end.
    folder: String,
}

#[cfg(feature = "streaming")]
impl OwnFolder {
    pub(super) fn new(inner: Arc<dyn AccessPolicy>, folder: String) -> Self {
        Self { inner, folder }
    }

    fn holds(&self, securable: &Securable) -> bool {
        let Securable::Path(path) = securable else {
            return false;
        };
        path.as_plain()
            .and_then(|path| path.strip_prefix(&self.folder))
            .and_then(|below| below.strip_prefix('/'))
            .is_some_and(|below| !below.split('/').any(|part| part == ".."))
    }
}

#[cfg(feature = "streaming")]
impl AccessPolicy for OwnFolder {
    fn version(&self) -> PolicyVersion {
        self.inner.version()
    }

    fn check<'a>(
        &'a self,
        principal: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        if self.holds(securable) {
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
        wanted: &'a [(Securable, Privilege)],
    ) -> BoxFuture<'a, ()> {
        self.inner.prefetch(principal, wanted)
    }

    fn decides(&self, securable: &Securable) -> bool {
        self.inner.decides(securable)
    }

    fn refusal_label(&self) -> Option<&'static str> {
        self.inner.refusal_label()
    }
}

impl AccessPolicy for AddedMembers {
    fn version(&self) -> PolicyVersion {
        self.inner.version()
    }

    fn check<'a>(
        &'a self,
        principal: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        if self.allows(securable, privilege) {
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
        wanted: &'a [(Securable, Privilege)],
    ) -> BoxFuture<'a, ()> {
        self.inner.prefetch(principal, wanted)
    }

    fn decides(&self, securable: &Securable) -> bool {
        self.inner.decides(securable)
    }

    fn refusal_label(&self) -> Option<&'static str> {
        self.inner.refusal_label()
    }
}
