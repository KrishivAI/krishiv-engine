// SPDX-License-Identifier: Apache-2.0
//! `CloneSession` (design P3-T011a §3.11, threat model T-Z6; Spark's
//! `SparkConnectSessionManager.cloneSession` and
//! `validateCloneTargetSession`, `SM.scala` v4.3.0 lines 145-205, read: the
//! order source lookup, observed-id check, format, closed, exists; no session
//! cap). That Spark's `cloneSession` copies artifacts
//! (`SparkSession.scala:295`, `BaseSessionStateBuilder.scala:468`) is from
//! the design's reading, not re-read here: **unverified** in this PR.
//!
//! The source is looked up only (by the handler, its server-side id
//! checked); the clone belongs to the caller's principal, which is the
//! source's (only its owner can look it up). The target id must be a UUID
//! (`INVALID_CLONE_SESSION_REQUEST.TARGET_SESSION_ID_FORMAT`), not a released
//! one (`..._ALREADY_CLOSED`) and not a live one (`..._ALREADY_EXISTS`); an id
//! another principal holds is `INVALID_HANDLE.SESSION_NOT_FOUND`, as on
//! every create. The clone counts against `krishiv.connect.maxSessions` and
//! `maxSessionsPerPrincipal` (Spark checks no cap here).
//!
//! **The copy.** The engine's `Session::clone_session` is not atomic
//! against statements running on the source, so the source's statement gate
//! is held exclusively while the session is copied, its Python UDF state
//! copied and its artifacts listed (all synchronous, no `await` under the
//! guard). The artifacts
//! listed are then copied without the gate, on the blocking pool, charged to
//! the clone's quota and to the server-wide `maxTotalBytes`; a copy that does
//! not fit fails, and the clone, never published, is closed (its directory
//! removed, its quota returned). The clone enters the map only once it is
//! complete.

use std::sync::Arc;
use std::sync::atomic::Ordering;

use krishiv_common::error::{
    InternalError, InvalidCloneSessionRequestTargetSessionIdAlreadyClosed,
    InvalidCloneSessionRequestTargetSessionIdAlreadyExists,
    InvalidCloneSessionRequestTargetSessionIdFormat, InvalidHandleSessionClosed, KrishivError,
};
use krishiv_session::auth::{Authenticated, Method, Surface};
use krishiv_session::{QueryId, Transport};

use super::{Inner, Key, SessionEntry, SessionLimits, SessionManager, audit_foreign};
use crate::artifacts::ArtifactStore;

/// A clone not yet in the map: closed if dropped (a failure, or the handler
/// dropped by its client), so nothing of it is left behind.
struct Unpublished(Option<Arc<SessionEntry>>);

impl Unpublished {
    fn publish(mut self) -> Option<Arc<SessionEntry>> {
        self.0.take()
    }
}

impl Drop for Unpublished {
    fn drop(&mut self) {
        if let Some(entry) = self.0.take() {
            entry.close();
        }
    }
}

/// Whether two answers for one confirmed program's caller give a session the same rights (the order of the
/// groups does not matter).
fn same_answer(before: &Authenticated, now: &Authenticated) -> bool {
    let groups = |a: &Authenticated| {
        a.principal
            .groups
            .iter()
            .cloned()
            .collect::<std::collections::BTreeSet<_>>()
    };
    before.role == now.role
        && before.principal.tenant == now.principal.tenant
        && groups(before) == groups(now)
}

impl SessionManager {
    /// Clones `source` (a live session of `caller`, looked up by it) as the
    /// session `target` of `caller`.
    ///
    /// # Errors
    /// `INVALID_CLONE_SESSION_REQUEST.TARGET_SESSION_ID_FORMAT`,
    /// `..._ALREADY_CLOSED` or `..._ALREADY_EXISTS` for the target id;
    /// `INVALID_HANDLE.SESSION_NOT_FOUND` for an id another owner holds
    /// (audited, ADR 0046 §3b);
    /// `KRISHIV_SESSION_LIMIT` past a session cap;
    /// `INVALID_HANDLE.SESSION_CLOSED` when the source is released meanwhile
    /// or the server shuts down; `KRISHIV_ARTIFACT_LIMIT` when its artifacts
    /// do not fit the clone's or the server's quota; with a session-open gate set, the gate's
    /// `KRISHIV_COMPUTE_RUN_REQUIRED` or `KRISHIV_COMPUTE_ACCESS_CHECK_UNAVAILABLE`.
    pub async fn clone_session(
        &self,
        store: &Arc<ArtifactStore>,
        caller: &Authenticated,
        source: &Arc<SessionEntry>,
        target: &str,
    ) -> Result<Arc<SessionEntry>, KrishivError> {
        if QueryId::parse(target).is_err() {
            return Err(InvalidCloneSessionRequestTargetSessionIdFormat {
                target_session_id: target.to_owned(),
            }
            .into());
        }
        let key = Self::key(caller, target);
        // Checked before anything is built, and again when it is inserted.
        Self::check_clone_locked(&mut self.lock(), &key, &self.limits)
            .map_err(|e| audit_foreign(caller, "session", Surface::Connect, e))?;
        // MCP-E3 (review of r-next, finding 2): a clone is a new session, so the platform's
        // session-open check is asked for it as for any create (an allowed answer kept for the
        // caller makes it no call).
        let admitted = if let Some(gate) = &self.open_gate {
            let admitted = gate.admit(caller, target).await?;
            // The clone keeps the source's policy and principal. For a confirmed program those are an
            // earlier answer: one that names another tenant, other groups or another role now needs a
            // new session, not a copy of the old one.
            if caller.program.is_some() && !same_answer(source.caller(), &admitted.identity) {
                return Err(gate.deny(caller, target, "answer_changed", None));
            }
            Some(admitted)
        } else {
            super::refuse_unchecked_program(caller)?;
            None
        };
        let (admitted, guard) = admitted.map_or((None, None), |a| (Some(a.identity), a.guard));
        let identity = admitted.as_ref().unwrap_or(caller);
        let source_closed = || -> KrishivError {
            InvalidHandleSessionClosed {
                handle: source.session().id().to_owned(),
            }
            .into()
        };
        let (session, snapshot, python) = {
            let _gate = source.exclusive().await;
            let session = source.session().clone_session()?;
            // Fail closed as on create: a data-only caller's clone is data-only.
            let session = if identity.data_only && !session.is_data_only() {
                session.new_data_only_session_with_profile(session.spark_profile())
            } else {
                session
            };
            // ON-E1, fail closed as on create: a read-only caller's clone only reads, even if a
            // future key change let it reach a writable source.
            let session = if caller.read_only && !session.is_read_only() {
                session.new_read_only_session_with_profile(session.spark_profile())
            } else if caller.no_paths && !session.is_restricted() {
                session.new_no_paths_session_with_profile(session.spark_profile())
            } else {
                session
            };
            crate::auth::app::ensure_kept(identity, &session)?;
            let snapshot = source.artifacts().snapshot();
            // The clone's own Python UDF runtime, never the source's (its workers serve one
            // owner), taken under the same gate as the registry: a `DROP FUNCTION` or a new
            // registration on the source between the two would leave the clone's registry naming
            // a payload it never got.
            let python = source.python().copy_for(
                &super::principal_id(identity),
                identity.principal.tenant.as_deref(),
                identity.method != Method::None,
                &session,
            );
            (session, snapshot, python)
        };
        let entry = self.new_entry(
            identity,
            session,
            (source.client_user_id(), target),
            python,
            Transport::Connect,
        );
        // The clone's own grant, never the source's.
        if let Some(guard) = guard {
            entry.session().attach_grant(guard);
        }
        let pending = Unpublished(Some(Arc::clone(&entry)));
        let snapshot = snapshot.ok_or_else(source_closed)?;
        if !snapshot.is_empty() {
            let artifacts = Arc::clone(entry.artifacts());
            let store = Arc::clone(store);
            let pool = entry.session().runtime().memory();
            tokio::task::spawn_blocking(move || artifacts.copy_from(&snapshot, &store, &pool))
                .await
                .map_err(|e| -> KrishivError {
                    InternalError {
                        message: format!("CloneSession: {e}"),
                    }
                    .into()
                })??;
            // The clone's workers get the copied `pyfiles/` and `archives/` (its own paths).
            entry.python().sync_artifacts(entry.artifacts());
        }
        // Its copied views read their Python data sources on its own workers, with those files.
        entry.python().adopt_sources(entry.session());
        {
            let mut inner = self.lock();
            Self::check_clone_locked(&mut inner, &key, &self.limits)
                .map_err(|e| audit_foreign(caller, "session", Surface::Connect, e))?;
            // The idle clock starts now, not before the copy (review L3): a
            // copy longer than the idle timeout must not get the clone
            // swept as soon as it is published.
            entry.last_access.store(self.now_ms(), Ordering::Relaxed);
            Self::add_locked(&mut inner, &key, &entry);
        }
        let _published = pending.publish();
        Ok(entry)
    }

    /// Spark's `validateCloneTargetSession` (the format is checked by the
    /// caller), then the checks of every create.
    fn check_clone_locked(
        inner: &mut Inner,
        key: &Key,
        limits: &SessionLimits,
    ) -> Result<(), KrishivError> {
        if !inner.shut {
            if inner.closed.contains(key) {
                return Err(InvalidCloneSessionRequestTargetSessionIdAlreadyClosed {
                    target_session_id: key.session_id.clone(),
                }
                .into());
            }
            if inner.live.contains_key(key) {
                return Err(InvalidCloneSessionRequestTargetSessionIdAlreadyExists {
                    target_session_id: key.session_id.clone(),
                }
                .into());
            }
        }
        // Shut down, another owner's id, the caps.
        Self::check_create_locked(inner, key, limits)
    }
}
