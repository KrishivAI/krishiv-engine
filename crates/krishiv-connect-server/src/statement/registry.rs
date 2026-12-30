// SPDX-License-Identifier: Apache-2.0
//! The statements a process knows (ADR 0067 §2): each one's owner, state, result and the session
//! to interrupt; the per-caller admission count; waiting for a final state; the cancel signal
//! every await of a running statement watches; and the sweep that removes a kept result at its age
//! and forgets a statement a day after it finished. A caller keeps at most
//! [`FINISHED_KEPT_PER_CALLER`] finished statements: past it the oldest is forgotten first.
//!
//! Lock order: the registry's map, then a record's (never the reverse); no lock is held across an
//! `await`.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock};
use std::time::{Duration, SystemTime};

use krishiv_common::error::{
    KrishivError, KrishivServerDraining, KrishivStatementTooMany, KrishivStatementTooManyKeys,
};
use krishiv_session::{QueryId, Session};
use serde_json::{Value, json};
use tokio::sync::watch;
use tokio::time::Instant;

use super::model::{ErrorBody, Format, Manifest, State};
use super::remote::Stored;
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
    /// The key's first statement is no longer kept (its record was forgotten, or only the key
    /// is left): nothing runs, because running it again could repeat its effects. Carries its id.
    Expired(String),
}

/// The most live `Idempotency-Key`s one caller holds. Past it a keyed request is refused (`429`)
/// until older keys age out: a live key is never dropped to make room, since that would let its
/// retry run the statement again. At most 255 bytes of key plus a cloned `SessionOwner` and a
/// statement id per entry: some tens of MB per caller at the bound, for 24 hours, unaccounted.
pub(crate) const MAX_KEYS_PER_CALLER: usize = 100_000;

/// The first statement of one `(caller, Idempotency-Key)`.
#[derive(Debug)]
struct Keyed {
    id: String,
    /// Who sent the key: the slot is shared by everyone under one cap, the answer is not.
    owner: SessionOwner,
    fingerprint: u64,
    at: Instant,
}

/// The most finished statements a caller's records keep (ADR 0067 §2): past it the oldest is
/// forgotten and its result removed.
pub(crate) const FINISHED_KEPT_PER_CALLER: usize = 1000;

/// A kept result to remove: the statement's id and the bytes it takes in the store.
pub(crate) type Removal = (String, u64);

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
    /// Set once by a cancel; every await of the running statement watches it.
    cancel: watch::Sender<bool>,
    /// The running statement's session, and whether it is a kept one.
    session: Mutex<Option<(Session, bool)>>,
    /// A kept session's id and server-side id (NB-E1).
    kept: OnceLock<(String, String)>,
    /// `relation` or `command` (NB-E4), once known.
    kind: OnceLock<&'static str>,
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
        *self.cancel.borrow()
    }

    /// Resolves once a cancel was asked (at once when it already was): no cancel between two
    /// checks is lost, since the flag stays set.
    pub(crate) async fn cancelled(&self) {
        let mut rx = self.cancel.subscribe();
        // The sender lives as long as the record, which outlives this borrow.
        let _ = rx.wait_for(|c| *c).await;
    }

    /// Records the session the statement runs in, so a cancel can interrupt it. Returns false
    /// when a cancel was already asked (the caller stops).
    pub(crate) fn attach_session(&self, session: &Session, kept: bool) -> bool {
        *lock(&self.session) = Some((session.clone(), kept));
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
        self.cancel.send_replace(true);
        self.interrupt();
    }

    /// Interrupts the queries of the statement's session: all of a session of its own, only this
    /// statement's in a kept one.
    pub(crate) fn interrupt(&self) {
        let session = lock(&self.session).clone();
        match session {
            Some((s, false)) => {
                s.interrupt_all();
            }
            Some((s, true)) => {
                if let Ok(id) = QueryId::parse(&self.operation_id()) {
                    s.cancel(&id);
                }
            }
            None => {}
        }
    }

    /// The statement id written as a UUID: its queries' operation id in a kept session.
    pub(crate) fn operation_id(&self) -> String {
        let part = |from, to| self.id.get(from..to).unwrap_or_default();
        format!(
            "{}-{}-{}-{}-{}",
            part(0, 8),
            part(8, 12),
            part(12, 16),
            part(16, 20),
            part(20, 32)
        )
    }

    /// Records the kept session every answer about this statement names.
    pub(crate) fn set_kept(&self, ids: (String, String)) {
        let _ = self.kept.set(ids);
    }

    /// Records whether the statement is a query or a command.
    pub(crate) fn set_kind(&self, kind: &'static str) {
        let _ = self.kind.set(kind);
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

    /// `succeeded` becomes `closed` here and nowhere else: the result's bytes are handed back once,
    /// to the one caller that made the change (two sweeps, or a sweep and the per-caller cap, never
    /// both remove it).
    #[must_use]
    pub(crate) fn close_result(&self) -> Option<Removal> {
        let mut bytes = None;
        self.update(|s| {
            if s.state == State::Succeeded {
                s.state = State::Closed;
                bytes = Some(s.result_bytes);
            }
        });
        bytes.map(|b| (self.id.clone(), b))
    }

    /// Waits at most `timeout` for a final state and returns what it is then.
    pub(crate) async fn wait_final(&self, timeout: Duration) -> Snapshot {
        let mut rx = self.state.subscribe();
        let _ = tokio::time::timeout(timeout, rx.wait_for(|s| s.state.is_final())).await;
        self.snapshot()
    }

    /// The statement object (ADR 0067 §3) as of `s`, `ttl` after the finish being when its result
    /// goes; `rows` is the inline result of a `json` statement read while `s` was `succeeded`.
    #[must_use]
    pub(crate) fn to_json(&self, s: &Snapshot, ttl: Duration, rows: Option<Value>) -> Value {
        let manifest = match (&s.manifest, s.state) {
            (Some(m), State::Succeeded) => m.to_json(),
            _ => Value::Null,
        };
        let expires_at = match s.state {
            // The sweep forgets (and so closes) a statement [`FORGET_AFTER`] after its finish
            // whatever the TTL, so that bounds the expiry and a `Duration::MAX` TTL cannot overflow.
            State::Succeeded => s
                .finished_at
                .and_then(|f| f.checked_add(ttl.min(FORGET_AFTER)))
                .map(rfc3339),
            _ => None,
        };
        let result = match (s.state, rows) {
            (State::Succeeded, Some(rows)) => json!({ "rows": rows }),
            _ => Value::Null,
        };
        let mut object = json!({
            "statement_id": self.id,
            "state": s.state.as_str(),
            "created_at": rfc3339(self.created_at),
            "finished_at": s.finished_at.map(rfc3339),
            "expires_at": expires_at,
            "error": s.error.as_ref().map(ErrorBody::to_json),
            "manifest": manifest,
            "result": result,
            "statement_kind": self.kind.get(),
        });
        if let (Some((id, server)), Some(map)) = (self.kept.get(), object.as_object_mut()) {
            map.insert("session_id".to_owned(), Value::from(id.as_str()));
            map.insert(
                "server_side_session_id".to_owned(),
                Value::from(server.as_str()),
            );
        }
        object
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

/// The id of statement `id`'s query in `system.queries`: the same 32 digits, in a UUID's groups
/// (the engine names queries by UUIDs, ADR 0067 §3 a statement by its digits alone).
#[must_use]
pub(crate) fn query_id(id: &str) -> String {
    let mut out = String::with_capacity(36);
    for (i, c) in id.chars().enumerate() {
        if matches!(i, 8 | 12 | 16 | 20) {
            out.push('-');
        }
        out.push(c);
    }
    out
}

#[derive(Debug, Default)]
struct Inner {
    records: HashMap<String, Arc<Record>>,
    active: HashMap<SessionOwner, usize>,
    /// By [`SessionOwner::key_owner`]: a person's key and their app's are different keys.
    keyed: HashMap<(SessionOwner, String), Keyed>,
    /// Live keys per caller, for [`MAX_KEYS_PER_CALLER`].
    key_counts: HashMap<SessionOwner, usize>,
    /// Each caller's finished statements, oldest first.
    finished: HashMap<SessionOwner, VecDeque<String>>,
    /// Set at shutdown ([`Registry::close`]): nothing more is admitted.
    closed: bool,
}

/// Every statement of the process.
#[derive(Debug)]
pub(crate) struct Registry {
    inner: Mutex<Inner>,
    max_active: usize,
    finished_kept: usize,
}

impl Registry {
    /// A registry admitting at most `max_active` pending or running statements per caller.
    #[must_use]
    pub(crate) fn new(max_active: usize) -> Self {
        Self::with_finished_kept(max_active, FINISHED_KEPT_PER_CALLER)
    }

    /// [`Self::new`] keeping at most `finished_kept` finished statements per caller.
    #[must_use]
    pub(crate) fn with_finished_kept(max_active: usize, finished_kept: usize) -> Self {
        Self {
            inner: Mutex::new(Inner::default()),
            max_active: max_active.max(1),
            finished_kept: finished_kept.max(1),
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
        let cap = owner.cap_key();
        let slot = (owner.key_owner(), key.to_owned());
        if let Some(first) = inner.keyed.get(&slot) {
            if now.saturating_duration_since(first.at) < IDEMPOTENCY_TTL {
                let id = first.id.clone();
                if first.fingerprint != fingerprint
                    || first.owner.statement_key() != owner.statement_key()
                {
                    return Ok(Admitted::Conflict);
                }
                return Ok(match inner.records.get(&id).cloned() {
                    Some(record) => Admitted::Replay(record),
                    None => Admitted::Expired(id),
                });
            }
            inner.keyed.remove(&slot);
            Self::uncount(&mut inner, &cap);
        }
        if inner.key_counts.get(&cap).copied().unwrap_or(0) >= MAX_KEYS_PER_CALLER {
            return Err(KrishivStatementTooManyKeys {
                keys: MAX_KEYS_PER_CALLER.to_string(),
            }
            .into());
        }
        let record = self.admit_locked(&mut inner, owner.clone(), format)?;
        inner.keyed.insert(
            slot,
            Keyed {
                id: record.id.clone(),
                owner,
                fingerprint,
                at: now,
            },
        );
        *inner.key_counts.entry(cap).or_default() += 1;
        Ok(Admitted::New(record))
    }

    /// What a key already decided, without admitting anything: `None` when the key is new (or
    /// past its time), so the caller goes on to [`Self::admit_keyed`]. A lookup before the work of
    /// opening a session; the answer can still change before `admit_keyed`, which decides again.
    pub(crate) fn peek_keyed(
        &self,
        owner: &SessionOwner,
        key: &str,
        fingerprint: u64,
        now: Instant,
    ) -> Option<Admitted> {
        let inner = lock(&self.inner);
        let first = inner.keyed.get(&(owner.key_owner(), key.to_owned()))?;
        if now.saturating_duration_since(first.at) >= IDEMPOTENCY_TTL {
            return None;
        }
        if first.fingerprint != fingerprint || first.owner.statement_key() != owner.statement_key()
        {
            return Some(Admitted::Conflict);
        }
        Some(match inner.records.get(&first.id).cloned() {
            Some(record) => Admitted::Replay(record),
            None => Admitted::Expired(first.id.clone()),
        })
    }

    fn uncount(inner: &mut Inner, cap: &SessionOwner) {
        if let Some(n) = inner.key_counts.get_mut(cap) {
            *n = n.saturating_sub(1);
            if *n == 0 {
                inner.key_counts.remove(cap);
            }
        }
    }

    fn admit_locked(
        &self,
        inner: &mut Inner,
        owner: SessionOwner,
        format: Format,
    ) -> Result<Arc<Record>, KrishivError> {
        let id = new_id()?;
        let key = owner.cap_key();
        // Under the map's lock: a statement is either admitted before the shutdown closed the
        // registry (and so cancelled and waited for by it) or refused.
        if inner.closed {
            return Err(KrishivServerDraining {}.into());
        }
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
            cancel: watch::Sender::new(false),
            session: Mutex::new(None),
            kept: OnceLock::new(),
            kind: OnceLock::new(),
        });
        *inner.active.entry(key).or_default() += 1;
        inner.records.insert(id, Arc::clone(&record));
        Ok(record)
    }

    /// Ends `record` in `state` (succeeded, failed or cancelled) once: frees its caller's slot and
    /// counts it among the caller's finished statements. Returns the results of the statements that
    /// pushed out of [`FINISHED_KEPT_PER_CALLER`] (forgotten here), for the caller to remove.
    #[must_use]
    pub(crate) fn finish(
        &self,
        record: &Record,
        state: State,
        error: Option<ErrorBody>,
        manifest: Option<Manifest>,
        result_bytes: u64,
    ) -> Vec<Removal> {
        self.finish_taken(record, state, error, manifest, result_bytes)
            .1
    }

    /// [`Self::finish`], also saying whether this call ended the statement (`false`: it had
    /// already ended, for example cancelled by the cancel route, and `manifest`'s result is the
    /// caller's to remove).
    #[must_use]
    pub(crate) fn finish_taken(
        &self,
        record: &Record,
        state: State,
        error: Option<ErrorBody>,
        manifest: Option<Manifest>,
        result_bytes: u64,
    ) -> (bool, Vec<Removal>) {
        let key = record.owner.cap_key();
        let mut forgotten = Vec::new();
        let first = {
            // The map's lock is held while the final state is published (lock order: map, then
            // record), so a caller that sees the statement end also finds its slot free.
            let mut inner = lock(&self.inner);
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
            if first {
                if let Some(n) = inner.active.get_mut(&key) {
                    *n = n.saturating_sub(1);
                    if *n == 0 {
                        inner.active.remove(&key);
                    }
                }
                forgotten = self.count_finished(&mut inner, key, record.id.clone());
            }
            first
        };
        record.detach_session();
        if !first {
            return (false, Vec::new());
        }
        // Outside the map's lock (lock order: map, then record).
        (
            true,
            forgotten.iter().filter_map(|r| r.close_result()).collect(),
        )
    }

    /// Counts `id` as `key`'s newest finished statement and forgets the oldest past the limit,
    /// returning their records.
    fn count_finished(&self, inner: &mut Inner, key: SessionOwner, id: String) -> Vec<Arc<Record>> {
        let done = inner.finished.entry(key).or_default();
        done.push_back(id);
        let over = done.len().saturating_sub(self.finished_kept);
        let out: Vec<String> = done.drain(..over).collect();
        out.iter()
            .filter_map(|id| inner.records.remove(id))
            .collect()
    }

    /// Whether `id` is a statement of this process, whoever its owner.
    #[must_use]
    pub(crate) fn knows(&self, id: &str) -> bool {
        lock(&self.inner).records.contains_key(id)
    }

    /// Puts back a succeeded statement an earlier process uploaded, `age` after it finished.
    /// `None` at shutdown; the record already there when another request restored it first
    /// (the flag says whether this call added it). A record added counts among its caller's
    /// finished statements as the newest; the results it pushed out of
    /// [`FINISHED_KEPT_PER_CALLER`] are the caller's to remove.
    pub(crate) fn restore(
        &self,
        id: &str,
        owner: SessionOwner,
        stored: Stored,
        age: Duration,
    ) -> Option<(Arc<Record>, bool, Vec<Removal>)> {
        let mut inner = lock(&self.inner);
        if inner.closed {
            return None;
        }
        if let Some(there) = inner.records.get(id) {
            return (there.owner.statement_key() == owner.statement_key())
                .then(|| (Arc::clone(there), false, Vec::new()));
        }
        let now = Instant::now();
        let format = stored.manifest.format;
        let (state, _) = watch::channel(Snapshot {
            state: State::Succeeded,
            finished_at: Some(stored.finished_at),
            finished: Some(now.checked_sub(age).unwrap_or(now)),
            error: None,
            result_bytes: stored.manifest.total_bytes(),
            manifest: Some(Arc::new(stored.manifest)),
        });
        let record = Arc::new(Record {
            id: id.to_owned(),
            owner,
            format,
            created_at: stored.created_at,
            state,
            cancel: watch::Sender::new(false),
            session: Mutex::new(None),
            // Not stored: the kept session ended with the process that ran the statement.
            kept: OnceLock::new(),
            kind: OnceLock::new(),
        });
        inner.records.insert(id.to_owned(), Arc::clone(&record));
        let forgotten = self.count_finished(&mut inner, record.owner.cap_key(), id.to_owned());
        drop(inner);
        // Outside the map's lock (lock order: map, then record).
        let removals = forgotten.iter().filter_map(|r| r.close_result()).collect();
        Some((record, true, removals))
    }

    /// Admits nothing more (`KRISHIV_SERVER_DRAINING`), at shutdown: every statement admitted
    /// before is in [`Self::unfinished`] or finished.
    pub(crate) fn close(&self) {
        lock(&self.inner).closed = true;
    }

    /// `owner`'s statement `id`; `None` for an unknown id or another caller's (one answer). An
    /// app of a person is another caller than the person.
    #[must_use]
    pub(crate) fn get(&self, id: &str, owner: &SessionOwner) -> Option<Arc<Record>> {
        let inner = lock(&self.inner);
        inner
            .records
            .get(id)
            .filter(|r| r.owner.statement_key() == owner.statement_key())
            .cloned()
    }

    /// One sweep at `now`: succeeded statements older than `ttl` become `closed` and their results
    /// are handed back for removal `(id, bytes)`; statements finished more than [`FORGET_AFTER`]
    /// ago are forgotten, and closed first: a `ttl` above [`FORGET_AFTER`] never leaves a result
    /// on disk, counted against the store, after its statement is gone.
    pub(crate) fn sweep(&self, now: Instant, ttl: Duration) -> Vec<Removal> {
        let records: Vec<Arc<Record>> = lock(&self.inner).records.values().cloned().collect();
        let mut expired = Vec::new();
        let mut forget = Vec::new();
        for r in records {
            let Some(finished) = r.snapshot().finished else {
                continue;
            };
            let age = now.saturating_duration_since(finished);
            let forgotten = age >= FORGET_AFTER;
            if (age >= ttl || forgotten)
                && let Some(removal) = r.close_result()
            {
                expired.push(removal);
            }
            if forgotten {
                forget.push(r);
            }
        }
        if !forget.is_empty() {
            let mut inner = lock(&self.inner);
            for r in forget {
                inner.records.remove(&r.id);
                let key = r.owner.cap_key();
                if let Some(done) = inner.finished.get_mut(&key) {
                    done.retain(|id| *id != r.id);
                    if done.is_empty() {
                        inner.finished.remove(&key);
                    }
                }
            }
        }
        {
            let mut inner = lock(&self.inner);
            let Inner {
                keyed, key_counts, ..
            } = &mut *inner;
            // Only the age decides: a key outlives its record, so a retry never runs it again.
            keyed.retain(|(owner, _), k| {
                let live = now.saturating_duration_since(k.at) < IDEMPOTENCY_TTL;
                if !live && let Some(n) = key_counts.get_mut(&owner.cap_key()) {
                    *n = n.saturating_sub(1);
                }
                live
            });
            key_counts.retain(|_, n| *n > 0);
        }
        expired
    }

    /// Every statement the registry holds (for shutdown).
    #[must_use]
    pub(crate) fn all(&self) -> Vec<Arc<Record>> {
        lock(&self.inner).records.values().cloned().collect()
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

    /// `name`'s session opened by `app`.
    fn app_owner(name: &str, app: &str) -> SessionOwner {
        SessionOwner::of(&Authenticated::new(
            Principal::new(name, PrincipalKind::User).with_acting_app(app),
            Some(Role::Operator),
            Method::Token,
        ))
    }

    #[test]
    fn an_app_and_its_person_do_not_share_statements() {
        let r = Registry::new(5);
        let person = r.admit(owner("alice"), Format::ArrowStream).unwrap();
        let app = r
            .admit(app_owner("alice", "a"), Format::ArrowStream)
            .unwrap();
        assert!(r.get(&person.id, &owner("alice")).is_some());
        assert!(r.get(&app.id, &app_owner("alice", "a")).is_some());
        assert!(r.get(&person.id, &app_owner("alice", "a")).is_none());
        assert!(r.get(&app.id, &owner("alice")).is_none());
        assert!(r.get(&app.id, &app_owner("alice", "b")).is_none());
    }

    #[test]
    fn an_app_never_replays_its_persons_key() {
        let r = Registry::new(5);
        let now = Instant::now();
        let app = || app_owner("alice", "a");
        assert!(matches!(keyed(&r, "alice", "k", 1, now), Admitted::New(_)));
        assert!(r.peek_keyed(&app(), "k", 1, now).is_none());
        // Another text under the same key is no conflict either: it would tell the app the key.
        assert!(matches!(
            r.admit_keyed(app(), Format::ArrowStream, "k", 2, now),
            Ok(Admitted::New(_))
        ));
        assert!(matches!(
            r.peek_keyed(&app(), "k", 2, now),
            Some(Admitted::Replay(_))
        ));
        // Both count against the person.
        assert_eq!(
            lock(&r.inner).key_counts.get(&owner("alice").cap_key()),
            Some(&2)
        );
        let _ = r.sweep(now + IDEMPOTENCY_TTL, Duration::MAX);
        assert!(lock(&r.inner).key_counts.is_empty());
    }

    #[test]
    fn a_statement_belongs_to_the_full_caller_not_to_its_cap() {
        let r = Registry::new(5);
        let writable = owner("alice");
        let mut reading = Authenticated::new(
            Principal::new("alice", PrincipalKind::User),
            Some(Role::Operator),
            Method::Token,
        );
        reading.read_only = true;
        let read_only = SessionOwner::of(&reading);
        assert_eq!(writable.cap_key(), read_only.cap_key());
        let now = Instant::now();
        let Ok(Admitted::New(a)) =
            r.admit_keyed(writable.clone(), Format::ArrowStream, "k", 1, now)
        else {
            panic!("a new key admits");
        };
        assert!(r.get(&a.id, &writable).is_some());
        assert!(r.get(&a.id, &read_only).is_none());
        assert!(matches!(
            r.peek_keyed(&read_only, "k", 1, now),
            Some(Admitted::Conflict)
        ));
        assert!(matches!(
            r.admit_keyed(read_only, Format::ArrowStream, "k", 1, now),
            Ok(Admitted::Conflict)
        ));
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
    fn a_query_id_is_the_statement_id_in_uuid_groups() {
        assert_eq!(
            query_id("00112233445566778899aabbccddeeff"),
            "00112233-4455-6677-8899-aabbccddeeff"
        );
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
        assert!(r.finish(&a, State::Failed, None, None, 0).is_empty());
        assert!(r.finish(&a, State::Failed, None, None, 0).is_empty());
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
        assert!(r.finish(&a, State::Cancelled, None, None, 0).is_empty());
        assert!(r.finish(&a, State::Succeeded, None, None, 0).is_empty());
        a.set_running();
        assert_eq!(a.snapshot().state, State::Cancelled);
        assert_eq!(
            a.to_json(&a.snapshot(), Duration::from_secs(1), None)["state"],
            "cancelled"
        );
    }

    #[tokio::test(start_paused = true)]
    #[expect(
        clippy::disallowed_methods,
        reason = "#[tokio::test] blocks on its own runtime"
    )]
    async fn the_sweep_closes_old_results_and_forgets_old_statements() {
        let r = Registry::new(2);
        let a = r.admit(owner("alice"), Format::ArrowStream).unwrap();
        assert!(r.finish(&a, State::Succeeded, None, None, 42).is_empty());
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
    fn a_key_expires_after_its_ttl_only() {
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
    }

    #[test]
    fn a_key_outlives_its_forgotten_record_and_never_runs_the_statement_again() {
        // One finished statement is kept per caller: the next one pushes the first out.
        let r = Registry::with_finished_kept(5, 1);
        let now = Instant::now();
        let Admitted::New(first) = keyed(&r, "alice", "k", 1, now) else {
            panic!("new");
        };
        assert!(r.finish(&first, State::Succeeded, None, None, 0).is_empty());
        for i in 0..3 {
            let other = r.admit(owner("alice"), Format::ArrowStream).unwrap();
            let _ = r.finish(&other, State::Succeeded, None, None, i);
        }
        assert!(!lock(&r.inner).records.contains_key(&first.id));
        // The same request: answered as expired with the first id; a different one: a conflict.
        match keyed(&r, "alice", "k", 1, now) {
            Admitted::Expired(id) => assert_eq!(id, first.id),
            other => panic!("a forgotten record must not admit again: {other:?}"),
        }
        assert!(matches!(
            keyed(&r, "alice", "k", 2, now),
            Admitted::Conflict
        ));
        assert!(matches!(
            r.peek_keyed(&owner("alice"), "k", 1, now),
            Some(Admitted::Expired(_))
        ));
        assert!(r.peek_keyed(&owner("alice"), "new", 1, now).is_none());
    }

    #[test]
    fn a_caller_holds_a_bounded_number_of_keys() {
        let r = Registry::new(usize::MAX);
        let now = Instant::now();
        let Admitted::New(first) = keyed(&r, "alice", "held", 1, now) else {
            panic!("new");
        };
        {
            let mut inner = lock(&r.inner);
            inner
                .key_counts
                .insert(owner("alice").cap_key(), MAX_KEYS_PER_CALLER);
        }
        let e = r
            .admit_keyed(owner("alice"), Format::ArrowStream, "k", 1, now)
            .unwrap_err();
        assert_eq!(e.error_class(), ErrorClass::KrishivStatementTooManyKeys);
        // A live key is never dropped to make room: an existing one still answers.
        match keyed(&r, "alice", "held", 1, now) {
            Admitted::Replay(record) => assert_eq!(record.id, first.id),
            other => panic!("the held key must replay: {other:?}"),
        }
        // Another caller is unaffected, and a request without a key is still admitted.
        assert!(matches!(keyed(&r, "bob", "k", 1, now), Admitted::New(_)));
        assert!(r.admit(owner("alice"), Format::ArrowStream).is_ok());
    }

    #[tokio::test(start_paused = true)]
    #[expect(
        clippy::disallowed_methods,
        reason = "#[tokio::test] blocks on its own runtime"
    )]
    async fn the_sweep_drops_keys_by_age_only() {
        let r = Registry::new(5);
        let ttl = Duration::from_secs(3600);
        let Admitted::New(a) = keyed(&r, "alice", "old", 1, Instant::now()) else {
            panic!("new");
        };
        assert!(r.finish(&a, State::Failed, None, None, 0).is_empty());
        assert!(matches!(
            keyed(&r, "alice", "live", 1, Instant::now()),
            Admitted::New(_)
        ));
        let _ = r.sweep(Instant::now(), ttl);
        assert_eq!(lock(&r.inner).keyed.len(), 2, "nothing is old yet");
        // The record goes, the key stays (its count too) until its own time.
        lock(&r.inner).records.remove(&a.id);
        let _ = r.sweep(Instant::now(), ttl);
        assert_eq!(lock(&r.inner).keyed.len(), 2);
        tokio::time::advance(IDEMPOTENCY_TTL).await;
        let _ = r.sweep(Instant::now(), ttl);
        assert!(
            lock(&r.inner).keyed.is_empty(),
            "both keys are past their ttl"
        );
        assert!(lock(&r.inner).key_counts.is_empty());
    }

    #[tokio::test(start_paused = true)]
    #[expect(
        clippy::disallowed_methods,
        reason = "#[tokio::test] blocks on its own runtime"
    )]
    async fn a_forgotten_statement_hands_back_its_result_whatever_the_ttl() {
        let r = Registry::new(2);
        let a = r.admit(owner("alice"), Format::ArrowStream).unwrap();
        assert!(r.finish(&a, State::Succeeded, None, None, 42).is_empty());
        let ttl = FORGET_AFTER * 2;
        tokio::time::advance(FORGET_AFTER - Duration::from_secs(1)).await;
        assert!(r.sweep(Instant::now(), ttl).is_empty());
        tokio::time::advance(Duration::from_secs(1)).await;
        assert_eq!(r.sweep(Instant::now(), ttl), [(a.id.clone(), 42)]);
        assert_eq!(a.snapshot().state, State::Closed);
        assert!(r.get(&a.id, &owner("alice")).is_none());
        // Its `expires_at` says when that is, and a TTL past what a time holds does not overflow.
        let finished = a.snapshot().finished_at.unwrap();
        for ttl in [FORGET_AFTER * 2, Duration::MAX] {
            let mut s = a.snapshot();
            s.state = State::Succeeded;
            assert_eq!(
                a.to_json(&s, ttl, None)["expires_at"],
                rfc3339(finished + FORGET_AFTER)
            );
        }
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
            assert!(r2.finish(&a2, State::Failed, None, None, 0).is_empty());
        });
        let start = Instant::now();
        let s = a.wait_final(Duration::from_secs(30)).await;
        assert_eq!(s.state, State::Failed);
        assert!(start.elapsed() < Duration::from_secs(2));
    }

    #[test]
    fn a_result_is_closed_and_handed_back_once() {
        let r = Registry::new(2);
        let a = r.admit(owner("alice"), Format::ArrowStream).unwrap();
        assert!(r.finish(&a, State::Succeeded, None, None, 7).is_empty());
        assert_eq!(a.close_result(), Some((a.id.clone(), 7)));
        assert_eq!(a.close_result(), None, "a second sweep releases nothing");
        assert_eq!(a.snapshot().state, State::Closed);
    }

    #[tokio::test(start_paused = true)]
    #[expect(
        clippy::disallowed_methods,
        reason = "#[tokio::test] blocks on its own runtime"
    )]
    async fn two_sweeps_at_once_remove_a_result_once() {
        let r = Arc::new(Registry::new(2));
        let a = r.admit(owner("alice"), Format::ArrowStream).unwrap();
        assert!(r.finish(&a, State::Succeeded, None, None, 9).is_empty());
        let ttl = Duration::from_secs(1);
        tokio::time::advance(ttl).await;
        let now = Instant::now();
        let (r1, r2) = (Arc::clone(&r), Arc::clone(&r));
        let one = std::thread::spawn(move || r1.sweep(now, ttl));
        let two = std::thread::spawn(move || r2.sweep(now, ttl));
        let mut all = one.join().unwrap();
        all.extend(two.join().unwrap());
        assert_eq!(all, [(a.id.clone(), 9)]);
    }

    #[test]
    fn a_caller_keeps_its_newest_finished_statements_only() {
        let r = Registry::with_finished_kept(5, 2);
        let a = r.admit(owner("alice"), Format::ArrowStream).unwrap();
        let b = r.admit(owner("alice"), Format::ArrowStream).unwrap();
        let c = r.admit(owner("alice"), Format::ArrowStream).unwrap();
        let other = r.admit(owner("bob"), Format::ArrowStream).unwrap();
        assert!(r.finish(&other, State::Succeeded, None, None, 1).is_empty());
        assert!(r.finish(&a, State::Succeeded, None, None, 10).is_empty());
        assert!(r.finish(&b, State::Failed, None, None, 0).is_empty());
        let removed = r.finish(&c, State::Succeeded, None, None, 30);
        assert_eq!(
            removed,
            [(a.id.clone(), 10)],
            "the oldest goes with its result"
        );
        assert!(r.get(&a.id, &owner("alice")).is_none());
        assert_eq!(a.snapshot().state, State::Closed);
        assert!(r.get(&b.id, &owner("alice")).is_some());
        assert!(r.get(&c.id, &owner("alice")).is_some());
        assert!(
            r.get(&other.id, &owner("bob")).is_some(),
            "another caller's count"
        );
    }

    /// A result restored from the object store counts toward its caller's limit (#1388).
    #[test]
    fn a_restored_record_is_evicted_like_any_finished_one() {
        let r = Registry::with_finished_kept(5, 1);
        let a = r.admit(owner("alice"), Format::ArrowStream).unwrap();
        assert!(r.finish(&a, State::Succeeded, None, None, 10).is_empty());
        let stored = Stored {
            owner: "o".to_owned(),
            role: None,
            policy_version: 0,
            created_at: SystemTime::now(),
            finished_at: SystemTime::now(),
            manifest: Manifest {
                format: Format::ArrowStream,
                columns: Vec::new(),
                chunks: Vec::new(),
            },
        };
        let id = new_id().unwrap();
        let (restored, added, removals) = r
            .restore(&id, owner("alice"), stored, Duration::ZERO)
            .unwrap();
        assert!(added);
        assert_eq!(removals, [(a.id.clone(), 10)]);
        assert!(r.get(&a.id, &owner("alice")).is_none());

        let b = r.admit(owner("alice"), Format::ArrowStream).unwrap();
        assert_eq!(
            r.finish(&b, State::Succeeded, None, None, 1),
            [(id.clone(), 0)]
        );
        assert!(r.get(&id, &owner("alice")).is_none());
        assert_eq!(restored.snapshot().state, State::Closed);
    }

    #[tokio::test]
    #[expect(
        clippy::disallowed_methods,
        reason = "#[tokio::test] blocks on its own runtime"
    )]
    async fn a_cancel_before_the_wait_is_seen() {
        let r = Registry::new(2);
        let a = r.admit(owner("alice"), Format::ArrowStream).unwrap();
        a.cancel();
        tokio::time::timeout(Duration::from_secs(5), a.cancelled())
            .await
            .unwrap();
        assert!(a.cancel_requested());
    }

    #[test]
    fn rfc3339_has_milliseconds_and_z() {
        let t = SystemTime::UNIX_EPOCH + Duration::from_millis(1_734_000_000_123);
        assert_eq!(rfc3339(t), "2024-12-12T10:40:00.123Z");
    }
}
