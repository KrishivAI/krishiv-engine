// SPDX-License-Identifier: Apache-2.0
//! [`ReadOnlyPolicy`]: the wrapper that enforces a read-only or a no-paths session's own rules before
//! the principal's policy decides.

use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{
    AccessDecision, AccessPolicy, BoxFuture, PolicyVersion, Principal, Privilege, Securable,
};

use super::own_refusals::OwnRefusals;
#[cfg(doc)]
use super::{READ_ONLY_PRIVILEGES, authorize};

/// A policy that allows `Select` as `inner` decides and denies every other
/// privilege: the read-only surfaces (the MCP server) enforce read-only
/// through the same [`authorize`] path as every other check, even if a
/// statement classifier missed a write.
///
/// ```
/// use std::sync::Arc;
/// use krishiv_session::{AllowAll, ReadOnlyPolicy, Session};
///
/// let s = Session::builder().access_policy(Arc::new(ReadOnlyPolicy::new(Arc::new(AllowAll)))).build()?;
/// let e = futures::executor::block_on(s.sql("CREATE TABLE t (a INT)")).unwrap_err();
/// assert_eq!(e.error_class().name(), "KRISHIV_INSUFFICIENT_PERMISSIONS");
/// # Ok::<(), krishiv_common::error::KrishivError>(())
/// ```
#[derive(Clone)]
pub struct ReadOnlyPolicy {
    pub(super) inner: Arc<dyn AccessPolicy>,
    /// A read-only session's wrapper ([`Self::for_session`]): every question about a path is refused
    /// too, so an agent's session reads no file the compute can reach (ON-E1).
    pub(super) refuse_paths: bool,
    /// Whether every privilege but those of [`READ_ONLY_PRIVILEGES`] is refused: not so for a
    /// no-paths session ([`Self::for_no_paths_session`]), which writes under `inner`'s grants and is
    /// refused only [`WATCHES_OTHERS`](super::no_paths::WATCHES_OTHERS) of them.
    pub(super) reads_only: bool,
    /// A no-paths and a data-only session also refuse client code: any privilege on `System("udf")`.
    pub(super) refuse_client_code: bool,
    /// A data-only session's wrapper ([`Self::for_data_only_session`]): `Manage` is refused too.
    pub(super) data_only: bool,
    /// A no-paths session's managed table directories, which it still lets its inner policy decide
    /// (the engine asks about them for every table it creates, writes or drops).
    pub(super) managed: Option<Arc<crate::grants::ManagedDirs>>,
    /// A session of [`Session::clone_read_only`](crate::Session::clone_read_only) also refuses every
    /// question about the query history ([`is_query_history`]).
    pub(super) refuse_history: bool,
    /// The same session keeps the embedder's sources: `Usage` on `System("udf")` is `inner`'s to decide. The
    /// copy has no user function and takes no registration, so only a read of such a source asks it.
    pub(super) keeps_sources: bool,
    /// Its own read-only refusals: never told to `inner`, labelled `roles` (G6 review of 7f535d472).
    pub(super) own: OwnRefusals,
}

impl std::fmt::Debug for ReadOnlyPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReadOnlyPolicy").finish_non_exhaustive()
    }
}

impl ReadOnlyPolicy {
    /// Read-only over `inner`, which decides every `Select` and `Browse`.
    #[must_use]
    pub fn new(inner: Arc<dyn AccessPolicy>) -> Self {
        Self {
            inner,
            refuse_paths: false,
            reads_only: true,
            refuse_client_code: false,
            data_only: false,
            managed: None,
            refuse_history: false,
            keeps_sources: false,
            own: OwnRefusals::default(),
        }
    }

    /// The policy of a read-only session (ON-E1): [`Self::new`] that also refuses every privilege on a
    /// path (a SQL read of `parquet` over a path, `spark.read.parquet(p)`, a descriptor file), whatever
    /// `inner` would allow. The MCP server's setup lock keeps [`Self::new`], whose `--data` views read
    /// files.
    #[must_use]
    pub(crate) fn for_session(inner: Arc<dyn AccessPolicy>) -> Self {
        Self {
            refuse_paths: true,
            ..Self::new(inner)
        }
    }

    /// The policy of a read-only copy ([`crate::Session::clone_read_only`]): [`Self::for_session`] that
    /// also refuses the query history, whose statement texts are the user's and not the copy's to read, and
    /// leaves the right to run a source's code to `inner`: the copy has the tables over the user's sources.
    #[must_use]
    pub(crate) fn for_copy(inner: Arc<dyn AccessPolicy>) -> Self {
        Self {
            refuse_history: true,
            keeps_sources: true,
            ..Self::for_session(inner)
        }
    }

    /// The policy of a data-only session (`krishiv.auth.principals.<name>.impersonationDataOnly`):
    /// `inner` decides everything, paths included, except that client code (`System("udf")`) and the
    /// privileges `Monitor`, `Operate` and `Manage` are refused whatever the role gives. The wrappers of
    /// the session modes go on top of this one and only take more away.
    #[must_use]
    pub(crate) fn for_data_only_session(inner: Arc<dyn AccessPolicy>) -> Self {
        Self {
            reads_only: false,
            refuse_client_code: true,
            data_only: true,
            ..Self::new(inner)
        }
    }
}

/// The `system` tables that hold statement texts.
pub(super) const HISTORY_TABLES: [&str; 2] = ["queries", "query_history"];

/// Whether `securable` is the query history: `system.queries`, `system.query_history` or a column of
/// one, in any letter case. They are the `system` tables that hold statement texts: a stream's `error`
/// holds none, by the contract of [`crate::streams::StreamInfo::error`].
pub(super) fn is_query_history(securable: &Securable) -> bool {
    matches!(
        securable,
        Securable::Table(t) | Securable::View(t) | Securable::Column { table: t, .. }
            if crate::system::is_system(&t.catalog)
                && HISTORY_TABLES
                    .iter()
                    .any(|name| t.name.eq_ignore_ascii_case(name))
    )
}

impl AccessPolicy for ReadOnlyPolicy {
    fn version(&self) -> PolicyVersion {
        self.inner.version()
    }

    fn check<'a>(
        &'a self,
        principal: &'a Principal,
        securable: &'a Securable,
        privilege: Privilege,
    ) -> BoxFuture<'a, Result<AccessDecision, KrishivError>> {
        // `Browse` (metadata) reads nothing a `Select` would not; the inner policy decides both.
        if self.refuses(securable, privilege) {
            self.own.refused(securable, privilege);
            return Box::pin(std::future::ready(Ok(AccessDecision::Deny {
                reason: if self.refuse_history && is_query_history(securable) {
                    "the session may not read the query history"
                } else if self.reads_only {
                    "the session is read-only"
                } else if self.data_only {
                    "impersonationDataOnly: the session may not run client code, or monitor, operate or manage"
                } else {
                    "the session may not use paths or client code, or see or stop other principals' work"
                }
                .to_owned(),
            })));
        }
        self.own.passed_on();
        self.inner.check(principal, securable, privilege)
    }

    fn column_level(&self) -> bool {
        self.inner.column_level()
    }

    fn denied(&self, principal: &Principal, securable: &Securable, privilege: Privilege) {
        // A read-only refusal is this policy's own, not `inner`'s.
        if self.own.take(securable, privilege) {
            return;
        }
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
        if self.own.latest() {
            return None;
        }
        self.inner.refusal_label()
    }
}
