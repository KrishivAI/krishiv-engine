// SPDX-License-Identifier: Apache-2.0
//! The statements a process knows (ADR 0067 §2): each one's owner, state, result and the session
//! to interrupt; the per-caller admission count; waiting for a final state; and the sweep that
//! removes a kept result at its age and forgets a statement a day after it finished.
//!
//! Lock order: the registry's map, then a record's (never the reverse); no lock is held across an
//! `await`.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, SystemTime};

use krishiv_common::error::{KrishivError, KrishivStatementTooMany};
use krishiv_session::Session;
use serde_json::{Value, json};
use tokio::sync::watch;
use tokio::time::Instant;

use super::model::{ErrorBody, Format, Manifest, State};
use crate::auth::SessionOwner;

/// How long a finished statement's record is kept (ADR 0067 §2).
pub(crate) const FORGET_AFTER: Duration = Duration::from_secs(24 * 3600);

/// How long an `Idempotency-Key` answers with its first statement (HQ12): at most this, and no
/// longer than the process lives (a compute keeps no state across a replacement).
pub(crate) const IDEMPOTENCY_TTL: Duration = Duration::from_secs(24 * 3600);

/// What [`Registry::admit_keyed`] decided.
#[derive(Debug)]
pub(crate) enum Admitted {
    /// A new statement, to run.
    New(Arc<Record>),
    /// The key's first statement, answered again; nothing runs.
    Replay(Arc<Record>),
    /// The key was used with a different request.
    Conflict,
}

/// The first statement of one `(caller, Idempotency-Key)`.
#[derive(Debug)]
struct Keyed {
    id: String,
    fingerprint: u64,
    at: Instant,
}

/// What a statement is now.
#[derive(Debug, Clone)]
pub(crate) struct Snapshot {
    /// The state.
    pub(crate) state: State,
    /// When it reached a final state.
    pub(crate) finished_at: Option<SystemTime>,
    /// When it reached a final state, on the process's clock.
    pub(crate) finished: Option<Instant>,
    /// The error of a failed or cancelled statement.
    pub(crate) error: Option<ErrorBody>,
    /// The manifest of a succeeded one.
    pub(crate) manifest: Option<Arc<Manifest>>,
    /// Bytes its kept result takes in the store.
    pub(crate) result_bytes: u64,
}

/// One statement.
#[derive(Debug)]
pub(crate) struct Record {
    /// Its id: 32 lowercase hex digits.
    pub(crate) id: String,
    /// Its owner.
    pub(crate) owner: SessionOwner,
    /// The result format asked for.
    pub(crate) format: Format,
    /// When it was submitted.
    pub(crate) created_at: SystemTime,
    state: watch::Sender<Snapshot>,
    cancel_requested: AtomicBool,
    session: Mutex<Option<Session>>,
    /// The whole result as JSON rows, once read (format `json`, small results).
    pub(crate) inline: OnceLock<Option<Arc<Value>>>,
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

impl Record {
    /// What it is now.
    #[must_use]
    pub(crate) fn snapshot(&self) -> Snapshot {
        self.state.borrow().clone()
    }

    /// Whether a cancel was asked.
    #[must_use]
    pub(crate) fn cancel_requested(&self) -> bool {
        self.cancel_requested.load(Ordering::Acquire)
    }

    /// Records the session the statement runs in, so a cancel can interrupt it. Returns false
    /// when a cancel was already asked (the caller stops).
    pub(crate) fn attach_session(&self, session: &Session) -> bool {
        *lock(&self.session) = Some(session.clone());
        !self.cancel_requested()
    }

    /// Forgets the session (the statement is done with it).
    pub(crate) fn detach_session(&self) {
        *lock(&self.session) = None;
    }

    /// Asks the statement to stop: interrupts its session's queries. Nothing for a finished one.
    pub(crate) fn cancel(&self) {
        if self.snapshot().state.is_final() {
            return;
        }
        self.cancel_requested.store(true, Ordering::Release);
        let session = lock(&self.session).clone();
        if let Some(s) = session {
            s.interrupt_all();
        }
    }

    fn update(&self, f: impl FnOnce(&mut Snapshot)) {
        self.state.send_modify(f);
    }

    /// Marks it running (from pending only).
    pub(crate) fn set_running(&self) {
        self.update(|s| {
            if s.state == State::Pending {
                s.state = State::Running;
            }
        });
    }

    /// Waits at most `timeout` for a final state and returns what it is then.
    pub(crate) async fn wait_final(&self, timeout: Duration) -> Snapshot {
        let mut rx = self.state.subscribe();
        let _ = tokio::time::timeout(timeout, rx.wait_for(|s| s.state.is_final())).await;
        self.snapshot()
    }

    /// The statement object (ADR 0067 §3), `ttl` after the finish being when its result goes.
    #[must_use]
    pub(crate) fn to_json(&self, ttl: Duration) -> Value {
        let s = self.snapshot();
        let manifest = match (&s.manifest, s.state) {
            (Some(m), State::Succeeded) => m.to_json(),
            _ => Value::Null,
        };
        let expires_at = match s.state {
            State::Succeeded => s.finished_at.map(|f| rfc3339(f + ttl)),
            _ => None,
        };
        let result = match (s.state, self.inline.get()) {
            (State::Succeeded, Some(Some(rows))) => json!({"rows": rows.as_ref()}),
            _ => Value::Null,
        };
        json!({
            "statement_id": self.id,
            "state": s.state.as_str(),
            "created_at": rfc3339(self.created_at),
            "finished_at": s.finished_at.map(rfc3339),
            "expires_at": expires_at,
            "error": s.error.as_ref().map(ErrorBody::to_json),
            "manifest": manifest,
            "result": result,
        })
    }
}

/// `t` as `YYYY-MM-DDTHH:MM:SS.mmmZ`.
#[must_use]
pub(crate) fn rfc3339(t: SystemTime) -> String {
    let millis = match t.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_millis()).unwrap_or(i64::MAX),
        Err(e) => -i64::try_from(e.duration().as_millis()).unwrap_or(i64::MAX),
    };
    let base = super::json::iso_micros(millis.div_euclid(1000) * 1_000_000);
    format!("{base}.{:03}Z", millis.rem_euclid(1000))
}

/// 128 random bits as 32 lowercase hex digits.
///
/// # Errors
/// `INTERNAL_ERROR` when the OS has no randomness to give.
pub(crate) fn new_id() -> Result<String, KrishivError> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes).map_err(|e| {
        KrishivError::from(krishiv_common::error::InternalError {
            message: format!("no randomness for a statement id: {e}"),
        })
    })?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

#[derive(Debug, Default)]
struct Inner {
    records: HashMap<String, Arc<Record>>,
    active: HashMap<SessionOwner, usize>,
    keyed: HashMap<(SessionOwner, String), Keyed>,
}

/// Every statement of the process.
#[derive(Debug)]
pub(crate) struct Registry {
    inner: Mutex<Inner>,
    max_active: usize,
}

impl Registry {
    /// A registry admitting at most `max_active` pending or running statements per caller.
    #[must_use]
    pub(crate) fn new(max_active: usize) -> Self {
        Self {
            inner: Mutex::new(Inner::default()),
            max_active: max_active.max(1),
        }
    }

    /// Admits a new statement of `owner`, or refuses it past the caller's limit.
    ///
    /// # Errors
    /// `KRISHIV_STATEMENT_TOO_MANY` past the limit; `INTERNAL_ERROR` without randomness.
    pub(crate) fn admit(
        &self,
        owner: SessionOwner,
        format: Format,
    ) -> Result<Arc<Record>, KrishivError> {
        let mut inner = lock(&self.inner);
        self.admit_locked(&mut inner, owner, format)
    }

    /// [`Self::admit`] for a request with an `Idempotency-Key`: the lookup and the admission are one
    /// step under the registry's lock, so two requests with one key never both run. The key holds for
    /// [`IDEMPOTENCY_TTL`] from its first request; a key is the caller's own, and a request that
    /// differs from the first (`fingerprint`) is a [`Admitted::Conflict`].
    ///
    /// # Errors
    /// As [`Self::admit`].
    pub(crate) fn admit_keyed(
        &self,
        owner: SessionOwner,
        format: Format,
        key: &str,
        fingerprint: u64,
        now: Instant,
    ) -> Result<Admitted, KrishivError> {
        let mut inner = lock(&self.inner);
        let slot = (owner.cap_key(), key.to_owned());
        if let Some(first) = inner.keyed.get(&slot) {
            let live = now.saturating_duration_since(first.at) < IDEMPOTENCY_TTL;
            if live && let Some(record) = inner.records.get(&first.id).cloned() {
                return Ok(if first.fingerprint == fingerprint {
                    Admitted::Replay(record)
                } else {
                    Admitted::Conflict
                });
            }
            inner.keyed.remove(&slot);
        }
        let record = self.admit_locked(&mut inner, owner, format)?;
        inner.keyed.insert(
            slot,
            Keyed {
                id: record.id.clone(),
                fingerprint,
                at: now,
            },
        );
        Ok(Admitted::New(record))
    }

    fn admit_locked(
        &self,
        inner: &mut Inner,
        owner: SessionOwner,
        format: Format,
    ) -> Result<Arc<Record>, KrishivError> {
        let id = new_id()?;
        let key = owner.cap_key();
        let active = inner.active.get(&key).copied().unwrap_or(0);
        if active >= self.max_active {
            return Err(KrishivStatementTooMany {
                active: active.to_string(),
            }
            .into());
        }
        let (state, _) = watch::channel(Snapshot {
            state: State::Pending,
            finished_at: None,
            finished: None,
            error: None,
            manifest: None,
            result_bytes: 0,
        });
        let record = Arc::new(Record {
            id: id.clone(),
            owner,
            format,
            created_at: SystemTime::now(),
            state,
            cancel_requested: AtomicBool::new(false),
            session: Mutex::new(None),
            inline: OnceLock::new(),
        });
        *inner.active.entry(key).or_default() += 1;
        inner.records.insert(id, Arc::clone(&record));
        Ok(record)
    }

    /// Ends `record` in `state` (succeeded, failed or cancelled) once: frees its caller's slot.
    pub(crate) fn finish(
        &self,
        record: &Record,
        state: State,
        error: Option<ErrorBody>,
        manifest: Option<Manifest>,
        result_bytes: u64,
    ) {
        let mut first = false;
        record.update(|s| {
            if !s.state.is_final() {
                first = true;
                s.state = state;
                s.finished_at = Some(SystemTime::now());
                s.finished = Some(Instant::now());
                s.error = error;
                s.manifest = manifest.map(Arc::new);
                s.result_bytes = result_bytes;
            }
        });
        record.detach_session();
        if first {
            let key = record.owner.cap_key();
            let mut inner = lock(&self.inner);
            if let Some(n) = inner.active.get_mut(&key) {
                *n = n.saturating_sub(1);
                if *n == 0 {
                    inner.active.remove(&key);
                }
            }
        }
    }

    /// `owner`'s statement `id`; `None` for an unknown id or another caller's (one answer).
    #[must_use]
    pub(crate) fn get(&self, id: &str, owner: &SessionOwner) -> Option<Arc<Record>> {
        let inner = lock(&self.inner);
        inner
            .records
            .get(id)
            .filter(|r| r.owner.cap_key() == owner.cap_key())
            .cloned()
    }

    /// One sweep at `now`: succeeded statements older than `ttl` become `closed` and their results
    /// are handed back for removal `(id, bytes)`; statements finished more than [`FORGET_AFTER`]
    /// ago are forgotten.
    pub(crate) fn sweep(&self, now: Instant, ttl: Duration) -> Vec<(String, u64)> {
        let records: Vec<Arc<Record>> = lock(&self.inner).records.values().cloned().collect();
        let mut expired = Vec::new();
        let mut forget = Vec::new();
        for r in records {
            let s = r.snapshot();
            let Some(finished) = s.finished else {
                continue;
            };
            let age = now.saturating_duration_since(finished);
            if s.state == State::Succeeded && age >= ttl {
                r.update(|s| s.state = State::Closed);
                expired.push((r.id.clone(), s.result_bytes));
            }
            if age >= FORGET_AFTER {
                forget.push(r.id.clone());
            }
        }
        if !forget.is_empty() {
            let mut inner = lock(&self.inner);
            for id in forget {
                inner.records.remove(&id);
            }
        }
        {
            let mut inner = lock(&self.inner);
            let Inner { records, keyed, .. } = &mut *inner;
            keyed.retain(|_, k| {
                now.saturating_duration_since(k.at) < IDEMPOTENCY_TTL && records.contains_key(&k.id)
            });
        }
        expired
    }

    /// Every statement still pending or running (for shutdown).
    #[must_use]
    pub(crate) fn unfinished(&self) -> Vec<Arc<Record>> {
        lock(&self.inner)
            .records
            .values()
            .filter(|r| !r.snapshot().state.is_final())
            .cloned()
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::ErrorClass;
    use krishiv_common::principal::{Principal, PrincipalKind};
    use krishiv_session::auth::{Authenticated, Method, Role};

    use super::*;

    fn owner(name: &str) -> SessionOwner {
        SessionOwner::of(&Authenticated::new(
            Principal::new(name, PrincipalKind::User),
            Some(Role::Operator),
            Method::Token,
        ))
    }

    #[test]
    fn ids_are_32_hex_digits_and_differ() {
        let a = new_id().unwrap();
        let b = new_id().unwrap();
        assert_eq!(a.len(), 32);
        assert!(
            a.bytes()
                .all(|c| c.is_ascii_hexdigit() && !c.is_ascii_uppercase())
        );
        assert_ne!(a, b);
    }

    #[test]
    fn a_statement_belongs_to_its_caller() {
        let r = Registry::new(5);
        let s = r.admit(owner("alice"), Format::ArrowStream).unwrap();
        assert!(r.get(&s.id, &owner("alice")).is_some());
        assert!(r.get(&s.id, &owner("bob")).is_none());
        assert!(r.get("0".repeat(32).as_str(), &owner("alice")).is_none());
    }

    #[test]
    fn the_per_caller_limit_counts_only_unfinished_statements() {
        let r = Registry::new(2);
        let a = r.admit(owner("alice"), Format::ArrowStream).unwrap();
        let _b = r.admit(owner("alice"), Format::ArrowStream).unwrap();
        let e = r.admit(owner("alice"), Format::ArrowStream).unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivStatementTooMany);
        assert!(
            r.admit(owner("bob"), Format::ArrowStream).is_ok(),
            "another caller has its own count"
        );
        r.finish(&a, State::Failed, None, None, 0);
        r.finish(&a, State::Failed, None, None, 0);
        assert!(r.admit(owner("alice"), Format::ArrowStream).is_ok());
        assert!(
            r.admit(owner("alice"), Format::ArrowStream).is_err(),
            "a second finish frees nothing"
        );
    }

    #[test]
    fn a_finished_state_is_never_replaced() {
        let r = Registry::new(2);
        let a = r.admit(owner("alice"), Format::ArrowStream).unwrap();
        a.set_running();
        assert_eq!(a.snapshot().state, State::Running);
        r.finish(&a, State::Cancelled, None, None, 0);
        r.finish(&a, State::Succeeded, None, None, 0);
        a.set_running();
        assert_eq!(a.snapshot().state, State::Cancelled);
        assert_eq!(a.to_json(Duration::from_secs(1))["state"], "cancelled");
    }

    #[tokio::test(start_paused = true)]
    #[expect(
        clippy::disallowed_methods,
        reason = "#[tokio::test] blocks on its own runtime"
    )]
    async fn the_sweep_closes_old_results_and_forgets_old_statements() {
        let r = Registry::new(2);
        let a = r.admit(owner("alice"), Format::ArrowStream).unwrap();
        r.finish(&a, State::Succeeded, None, None, 42);
        let ttl = Duration::from_secs(3600);
        assert!(r.sweep(Instant::now(), ttl).is_empty());
        tokio::time::advance(ttl).await;
        assert_eq!(r.sweep(Instant::now(), ttl), [(a.id.clone(), 42)]);
        assert_eq!(a.snapshot().state, State::Closed);
        assert!(r.sweep(Instant::now(), ttl).is_empty(), "removed once");
        assert!(r.get(&a.id, &owner("alice")).is_some());
        tokio::time::advance(FORGET_AFTER).await;
        r.sweep(Instant::now(), ttl);
        assert!(r.get(&a.id, &owner("alice")).is_none());
    }

    fn keyed(r: &Registry, who: &str, key: &str, fp: u64, now: Instant) -> Admitted {
        r.admit_keyed(owner(who), Format::ArrowStream, key, fp, now)
            .unwrap()
    }

    #[test]
    fn a_key_replays_its_first_statement_and_a_different_request_conflicts() {
        let r = Registry::new(5);
        let now = Instant::now();
        let Admitted::New(first) = keyed(&r, "alice", "k", 1, now) else {
            panic!("a new key admits");
        };
        let Admitted::Replay(again) = keyed(&r, "alice", "k", 1, now) else {
            panic!("the same request replays");
        };
        assert_eq!(again.id, first.id);
        assert!(matches!(
            keyed(&r, "alice", "k", 2, now),
            Admitted::Conflict
        ));
        // Neither the replay nor the conflict took a slot or made a record.
        assert_eq!(lock(&r.inner).active.get(&owner("alice")).copied(), Some(1));
        assert_eq!(lock(&r.inner).records.len(), 1);
        // The key is the caller's own, and another key is another statement.
        assert!(matches!(keyed(&r, "bob", "k", 1, now), Admitted::New(_)));
        assert!(matches!(keyed(&r, "alice", "k2", 1, now), Admitted::New(_)));
    }

    #[test]
    fn a_refused_admission_records_no_key() {
        let r = Registry::new(1);
        let now = Instant::now();
        let _held = r.admit(owner("alice"), Format::ArrowStream).unwrap();
        assert!(
            r.admit_keyed(owner("alice"), Format::ArrowStream, "k", 1, now)
                .is_err()
        );
        assert!(lock(&r.inner).keyed.is_empty());
    }

    #[test]
    fn a_key_expires_after_its_ttl_and_when_its_statement_is_forgotten() {
        let r = Registry::new(5);
        let t0 = Instant::now();
        let Admitted::New(first) = keyed(&r, "alice", "k", 1, t0) else {
            panic!("new");
        };
        let almost = t0 + IDEMPOTENCY_TTL - Duration::from_secs(1);
        assert!(matches!(
            keyed(&r, "alice", "k", 1, almost),
            Admitted::Replay(_)
        ));
        let Admitted::New(second) = keyed(&r, "alice", "k", 1, t0 + IDEMPOTENCY_TTL) else {
            panic!("an expired key admits a new statement");
        };
        assert_ne!(second.id, first.id);
        // A record the sweep forgot no longer answers its key (even with a different request).
        let t1 = t0 + IDEMPOTENCY_TTL;
        r.finish(&second, State::Succeeded, None, None, 0);
        lock(&r.inner).records.remove(&second.id);
        let Admitted::New(third) = keyed(&r, "alice", "k", 9, t1) else {
            panic!("a forgotten statement admits a new one");
        };
        assert_ne!(third.id, second.id);
    }

    #[tokio::test(start_paused = true)]
    #[expect(
        clippy::disallowed_methods,
        reason = "#[tokio::test] blocks on its own runtime"
    )]
    async fn the_sweep_drops_expired_keys_and_keys_of_forgotten_statements() {
        let r = Registry::new(5);
        let ttl = Duration::from_secs(3600);
        let Admitted::New(a) = keyed(&r, "alice", "old", 1, Instant::now()) else {
            panic!("new");
        };
        r.finish(&a, State::Failed, None, None, 0);
        assert!(matches!(
            keyed(&r, "alice", "live", 1, Instant::now()),
            Admitted::New(_)
        ));
        r.sweep(Instant::now(), ttl);
        assert_eq!(lock(&r.inner).keyed.len(), 2, "nothing is old yet");
        tokio::time::advance(IDEMPOTENCY_TTL).await;
        r.sweep(Instant::now(), ttl);
        assert!(
            lock(&r.inner).keyed.is_empty(),
            "both keys are past their ttl"
        );
    }

    #[tokio::test(start_paused = true)]
    #[expect(
        clippy::disallowed_methods,
        reason = "#[tokio::test] blocks on its own runtime"
    )]
    async fn waiting_returns_at_the_final_state_or_the_timeout() {
        let r = Arc::new(Registry::new(2));
        let a = r.admit(owner("alice"), Format::ArrowStream).unwrap();
        let s = a.wait_final(Duration::from_secs(5)).await;
        assert_eq!(s.state, State::Pending);
        let (r2, a2) = (Arc::clone(&r), Arc::clone(&a));
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(1)).await;
            r2.finish(&a2, State::Failed, None, None, 0);
        });
        let start = Instant::now();
        let s = a.wait_final(Duration::from_secs(30)).await;
        assert_eq!(s.state, State::Failed);
        assert!(start.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn rfc3339_has_milliseconds_and_z() {
        let t = SystemTime::UNIX_EPOCH + Duration::from_millis(1_734_000_000_123);
        assert_eq!(rfc3339(t), "2024-12-12T10:40:00.123Z");
    }
}
