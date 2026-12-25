// SPDX-License-Identifier: Apache-2.0
//! The revocation list of the process: the credentials every server surface refuses before they expire
//! (`design/0.4-revocation-and-load.md` part A, `design/0.4-mcp-http.md` §4.3).
//!
//! Memory is the authority, so a revocation holds from the next request on. The file is there for restarts only.
//! Each server process has its own list.

use std::collections::BTreeMap;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use krishiv_common::error::KrishivError;
use serde_json::{Map, Value, json};

use super::jose;
#[cfg(feature = "oidc")]
use super::mcp::McpCaller;
use super::secret_ref::invalid;
use crate::durable_file;

/// Names the format, not the surface: the list covers every one, and files written before it did keep opening.
const FORMAT_NAME: &str = "krishiv-mcp-revocations";

/// The current version of the file format. Version 1 had no end on a principal's entry.
const FORMAT_VERSION: u64 = 2;

/// The largest list kept, in bytes of its file format.
const MAX_FILE_BYTES: usize = 16 << 20;

/// What a revocation refuses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Revoke<'a> {
    /// The token with this `jti`.
    Token(&'a str),
    /// Every token of this principal issued up to now, and its credentials without an issue time (a static token, a
    /// client certificate) until the entry ends or is lifted.
    Principal(&'a str),
}

impl<'a> Revoke<'a> {
    /// The name, when a credential can carry it.
    fn name(self) -> Result<&'a str, RevokeError> {
        let (name, label) = match self {
            Self::Token(name) => (name, "token id"),
            Self::Principal(name) => (name, "principal"),
        };
        if jose::is_name(name) {
            Ok(name)
        } else {
            Err(RevokeError::Name(label))
        }
    }
}

/// Why a revoke or lift command failed.
#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum RevokeError {
    /// No credential can carry this name, so nothing was changed.
    Name(&'static str),
    /// The list is at its size limit, so nothing was revoked.
    Full,
    /// The revocation holds in this process. Whether the file holds it too is not known: the write can fail after the
    /// new file is in place.
    NotSaved(String),
    /// The shorter list could not be saved, so the entries still hold.
    NotLifted(String),
}

impl std::fmt::Display for RevokeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Name(what) => write!(
                f,
                "the {what} is empty, too long, or has a control or format character: nothing was changed"
            ),
            Self::Full => f.write_str(
                "the revocation list is full (16 MiB): nothing was revoked; lift entries that are no longer needed",
            ),
            Self::NotSaved(why) => write!(
                f,
                "the revocation is active now, but it could not be confirmed as saved, so do not rely on it after a restart: {why}"
            ),
            Self::NotLifted(why) => {
                write!(f, "the list could not be saved, so nothing was lifted: {why}")
            }
        }
    }
}

impl std::error::Error for RevokeError {}

/// The kind of a [`RevokedEntry`], in the order [`list`](super::ServerAuth::revocations) gives them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum RevokedKind {
    /// A token id (`jti`).
    Token,
    /// A principal.
    Principal,
}

/// One entry of the revocation list. It never holds a token.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RevokedEntry {
    /// What `name` is.
    pub kind: RevokedKind,
    /// The token id or the principal.
    pub name: String,
    /// When it was revoked, in Unix seconds.
    pub revoked_at: u64,
    /// When the entry ends, in Unix seconds; `None` for one that holds until it is lifted.
    pub until: Option<u64>,
}

/// A credential that was verified, as the list sees it.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Presented<'a> {
    pub(crate) principal: &'a str,
    pub(crate) token_id: Option<&'a str>,
    /// `None` for a credential that has no issue time: any entry of its principal refuses it.
    pub(crate) issued_at: Option<f64>,
}

/// A principal's entry, in Unix seconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct PrincipalEntry {
    /// Tokens issued up to here are refused.
    at: u64,
    /// Credentials without an issue time are refused until here; `None` is until lifted.
    until: Option<u64>,
}

impl PrincipalEntry {
    /// The stricter of both: revoking again, or a clock that stepped back, never shortens a revocation.
    fn or_stricter(self, other: Self) -> Self {
        Self {
            at: self.at.max(other.at),
            until: self.until.zip(other.until).map(|(a, b)| a.max(b)),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Lists {
    /// When each token id was revoked.
    tokens: BTreeMap<String, u64>,
    principals: BTreeMap<String, PrincipalEntry>,
}

impl Lists {
    /// Drops the entries that no accepted credential can match any more.
    fn purge(&mut self, now: u64, keep_secs: u64) {
        let live = |at: u64| now <= at.saturating_add(keep_secs);
        self.tokens.retain(|_, at| live(*at));
        self.principals
            .retain(|_, e| live(e.at) || e.until.is_none_or(|until| now < until));
    }

    fn add_token(&mut self, name: String, at: u64) {
        let entry = self.tokens.entry(name).or_insert(at);
        *entry = at.max(*entry);
    }

    fn add_principal(&mut self, name: String, new: PrincipalEntry) {
        let entry = self.principals.entry(name).or_insert(new);
        *entry = entry.or_stricter(new);
    }
}

/// The file the list is saved in.
#[derive(Debug)]
struct ListFile {
    /// The config key that named it.
    key: &'static str,
    path: PathBuf,
    /// The exclusive lock on `<file>.lock`: the file has one writer.
    _lock: std::fs::File,
}

/// The revoked tokens and principals.
#[derive(Debug)]
pub(crate) struct Revocations {
    skew_secs: u64,
    keep_secs: u64,
    lists: RwLock<Lists>,
    /// Held while the file is written, so that an older list never replaces a newer one. Taken before `lists`.
    file: Mutex<Option<ListFile>>,
}

impl Revocations {
    /// An empty list in memory, for tokens that live at most `max_lifetime_secs` and are checked with `skew_secs`.
    pub(crate) fn new(skew_secs: u64, max_lifetime_secs: u64) -> Self {
        Self {
            skew_secs,
            // `iat` may be one skew ahead of the revocation, `exp` is honoured one skew late, and the second of the
            // revocation counts in full.
            keep_secs: skew_secs
                .saturating_mul(2)
                .saturating_add(max_lifetime_secs)
                .saturating_add(1),
            lists: RwLock::default(),
            file: Mutex::new(None),
        }
    }

    /// Adds the entries of the file at `path` and saves the list there from now on, creating the file when there is
    /// none. `key` is the config key that names it.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` when the file is unreadable, malformed, of a newer format version, writable by
    /// group or others, or open in another process, and when another key already named another file.
    pub(crate) fn open_file(
        &self,
        key: &'static str,
        path: &Path,
        now: u64,
    ) -> Result<(), KrishivError> {
        let shown = path.display().to_string();
        let refuse = |reason: &str| invalid(key, &shown, reason);
        let mut file = self.file.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(open) = file.as_ref() {
            if open.path == path {
                return Ok(());
            }
            return Err(refuse(&format!(
                "a server has one revocation list, so this must be the same path as {}",
                open.key
            )));
        }
        let lock = durable_file::lock_beside(path).map_err(|e| {
            if e.kind() == std::io::ErrorKind::WouldBlock {
                refuse("the file is in use by another server")
            } else {
                refuse(&format!("its lock file cannot be opened: {}", e.kind()))
            }
        })?;
        let saved = match read(path) {
            Ok(Some(bytes)) => decode(&bytes, self.keep_secs).map_err(refuse)?,
            Ok(None) => {
                durable_file::replace(path, &encode(&Lists::default()))
                    .map_err(|e| refuse(&format!("cannot be created: {}", e.kind())))?;
                tracing::warn!(
                    target: "krishiv::auth",
                    file = %shown,
                    "no revocation file was found, so an empty one was created: earlier revocations, if any, are not \
                     in force"
                );
                Lists::default()
            }
            Err(reason) => return Err(refuse(&reason)),
        };
        let mut lists = self.lists.write().unwrap_or_else(PoisonError::into_inner);
        for (name, at) in saved.tokens {
            lists.add_token(name, at);
        }
        for (name, entry) in saved.principals {
            lists.add_principal(name, entry);
        }
        lists.purge(now, self.keep_secs);
        *file = Some(ListFile {
            key,
            path: path.to_owned(),
            _lock: lock,
        });
        Ok(())
    }

    /// Whether the list refuses `credential` at `now`.
    #[expect(
        clippy::cast_precision_loss,
        reason = "Unix seconds are far below 2^53, where f64 is exact"
    )]
    pub(crate) fn refuses(&self, credential: Presented<'_>, now: u64) -> bool {
        let lists = self.lists.read().unwrap_or_else(PoisonError::into_inner);
        if credential
            .token_id
            .is_some_and(|id| lists.tokens.contains_key(id))
        {
            return true;
        }
        let Some(entry) = lists.principals.get(credential.principal) else {
            return false;
        };
        match credential.issued_at {
            // `at` is a whole second and `iat` may have a fraction: all of that second counts as before. Written so
            // that an `iat` that cannot be compared is refused.
            Some(iat) => {
                let accepted_from = entry.at.saturating_add(self.skew_secs).saturating_add(1);
                iat.partial_cmp(&(accepted_from as f64))
                    .is_none_or(std::cmp::Ordering::is_lt)
            }
            None => entry.until.is_none_or(|until| now < until),
        }
    }

    /// Whether the token `id` itself is revoked, whoever it names.
    pub(crate) fn refuses_token(&self, id: &str) -> bool {
        let lists = self.lists.read().unwrap_or_else(PoisonError::into_inner);
        lists.tokens.contains_key(id)
    }

    /// Whether `caller`'s token is revoked.
    #[cfg(feature = "oidc")]
    pub(crate) fn is_revoked(&self, caller: &McpCaller) -> bool {
        self.refuses(
            Presented {
                principal: &caller.principal,
                token_id: Some(&caller.token_id),
                issued_at: Some(caller.issued_at),
            },
            0, // Not read for a credential with an issue time.
        )
    }

    /// The seconds from `now` until a token issued to `principal` is no longer covered by its
    /// revocation; `None` when one issued now is accepted.
    #[cfg(feature = "oidc")]
    pub(crate) fn principal_wait(&self, principal: &str, now: u64) -> Option<u64> {
        let lists = self.lists.read().unwrap_or_else(PoisonError::into_inner);
        let entry = lists.principals.get(principal)?;
        let accepted = entry.at.saturating_add(self.skew_secs).saturating_add(1);
        accepted.checked_sub(now).filter(|wait| *wait > 0)
    }

    /// Refuses `what` from now on for as long as a token issued before now can live, then saves the list.
    ///
    /// # Errors
    /// As [`revoke_all`](Self::revoke_all).
    #[cfg(feature = "oidc")]
    pub(crate) fn revoke(&self, what: Revoke<'_>, now: u64) -> Result<(), RevokeError> {
        self.revoke_all(&[what], Some(now.saturating_add(self.keep_secs)), now)
    }

    /// Refuses all of `what` from now on, then saves the list. `until` ends the entries of principals for credentials
    /// without an issue time; `None` holds until they are lifted.
    ///
    /// # Errors
    /// [`RevokeError::Name`] and [`RevokeError::Full`] when nothing was revoked, [`RevokeError::NotSaved`] when only
    /// the write failed.
    pub(crate) fn revoke_all(
        &self,
        what: &[Revoke<'_>],
        until: Option<u64>,
        now: u64,
    ) -> Result<(), RevokeError> {
        for item in what {
            item.name()?;
        }
        {
            // In force before the wait for the file, so a slow disk never delays a revocation.
            let mut lists = self.lists.write().unwrap_or_else(PoisonError::into_inner);
            let mut next = lists.clone();
            next.purge(now, self.keep_secs);
            for item in what {
                match *item {
                    Revoke::Token(name) => next.add_token(name.to_owned(), now),
                    Revoke::Principal(name) => {
                        next.add_principal(name.to_owned(), PrincipalEntry { at: now, until });
                    }
                }
            }
            if encode(&next).len() > MAX_FILE_BYTES {
                return Err(RevokeError::Full);
            }
            *lists = next;
        }
        let file = self.file.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(file) = file.as_ref() else {
            return Ok(());
        };
        let bytes = encode(&self.lists.read().unwrap_or_else(PoisonError::into_inner));
        durable_file::replace(&file.path, &bytes)
            .map_err(|e| RevokeError::NotSaved(e.kind().to_string()))
    }

    /// Removes the entries of `what` and returns how many there were. The file is written first, so a lifted entry
    /// never comes back with a restart.
    ///
    /// # Errors
    /// [`RevokeError::Name`] and [`RevokeError::NotLifted`]; nothing was lifted.
    pub(crate) fn lift(&self, what: &[Revoke<'_>], now: u64) -> Result<usize, RevokeError> {
        for item in what {
            item.name()?;
        }
        let file = self.file.lock().unwrap_or_else(PoisonError::into_inner);
        let before = self
            .lists
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some(file) = file.as_ref() {
            let mut next = before.clone();
            next.purge(now, self.keep_secs);
            for item in what {
                match *item {
                    Revoke::Token(name) => drop(next.tokens.remove(name)),
                    Revoke::Principal(name) => drop(next.principals.remove(name)),
                }
            }
            durable_file::replace(&file.path, &encode(&next))
                .map_err(|e| RevokeError::NotLifted(e.kind().to_string()))?;
        }
        // An entry revoked again since `before` stays: that command waits for the file and saves it after this one.
        let mut lists = self.lists.write().unwrap_or_else(PoisonError::into_inner);
        let mut lifted = 0;
        for item in what {
            let removed = match *item {
                Revoke::Token(name) => {
                    lists.tokens.get(name) == before.tokens.get(name)
                        && lists.tokens.remove(name).is_some()
                }
                Revoke::Principal(name) => {
                    lists.principals.get(name) == before.principals.get(name)
                        && lists.principals.remove(name).is_some()
                }
            };
            lifted += usize::from(removed);
        }
        Ok(lifted)
    }

    /// Up to `limit` entries after `after`, tokens before principals and each by name, without those that ended.
    pub(crate) fn list(
        &self,
        after: Option<(RevokedKind, &str)>,
        limit: usize,
        now: u64,
    ) -> Vec<RevokedEntry> {
        let from = |kind: RevokedKind| match after {
            Some((k, name)) if k == kind => Some(Bound::Excluded(name)),
            Some((k, _)) if k > kind => None,
            _ => Some(Bound::Unbounded),
        };
        let lists = self.lists.read().unwrap_or_else(PoisonError::into_inner);
        let tokens = from(RevokedKind::Token)
            .into_iter()
            .flat_map(|start| lists.tokens.range::<str, _>((start, Bound::Unbounded)))
            .map(|(name, at)| RevokedEntry {
                kind: RevokedKind::Token,
                name: name.clone(),
                revoked_at: *at,
                until: Some(at.saturating_add(self.keep_secs)),
            });
        let principals = from(RevokedKind::Principal)
            .into_iter()
            .flat_map(|start| lists.principals.range::<str, _>((start, Bound::Unbounded)))
            .map(|(name, entry)| RevokedEntry {
                kind: RevokedKind::Principal,
                name: name.clone(),
                revoked_at: entry.at,
                until: entry
                    .until
                    .map(|until| until.max(entry.at.saturating_add(self.keep_secs))),
            });
        tokens
            .chain(principals)
            .filter(|e| e.until.is_none_or(|until| now <= until))
            .take(limit)
            .collect()
    }
}

/// The file's contents, `None` when there is no file, or why it is refused.
fn read(path: &Path) -> Result<Option<Vec<u8>>, String> {
    use std::io::Read as _;
    let unreadable = |e: std::io::Error| format!("cannot be read: {}", e.kind());
    // Checked before it is opened, so a FIFO cannot block startup; checked again on the open file.
    match std::fs::metadata(path) {
        Ok(meta) => check_file(&meta)?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(e) => return Err(unreadable(e)),
    }
    let file = std::fs::File::open(path).map_err(unreadable)?;
    check_file(&file.metadata().map_err(unreadable)?)?;
    let mut bytes = Vec::new();
    file.take(MAX_FILE_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(unreadable)?;
    if bytes.len() > MAX_FILE_BYTES {
        return Err("the file is larger than 16 MiB".to_owned());
    }
    Ok(Some(bytes))
}

fn check_file(meta: &std::fs::Metadata) -> Result<(), String> {
    if !meta.is_file() {
        return Err("not a regular file".to_owned());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        if meta.permissions().mode() & 0o022 != 0 {
            return Err(
                "the file is writable by group or others, who could remove a revocation; make it mode 0600".to_owned(),
            );
        }
    }
    Ok(())
}

fn encode(lists: &Lists) -> Vec<u8> {
    let principals: Map<String, Value> = lists
        .principals
        .iter()
        .map(|(name, e)| (name.clone(), json!({"at": e.at, "until": e.until})))
        .collect();
    json!({
        "format": FORMAT_NAME,
        "version": FORMAT_VERSION,
        "tokens": lists.tokens,
        "principals": principals,
    })
    .to_string()
    .into_bytes()
}

/// Reads the file format, refusing anything it does not know: a dropped entry would accept a revoked credential.
/// `keep_secs` ends the principals of a version 1 file, whose entries had no end of their own.
fn decode(bytes: &[u8], keep_secs: u64) -> Result<Lists, &'static str> {
    const MALFORMED: &str = "the file is not a krishiv revocation list";
    let Ok(Value::Object(mut file)) = serde_json::from_slice(bytes) else {
        return Err(MALFORMED);
    };
    if file.remove("format").as_ref().and_then(Value::as_str) != Some(FORMAT_NAME) {
        return Err(MALFORMED);
    }
    let version = match file.remove("version").as_ref().and_then(Value::as_u64) {
        Some(version @ 1..=FORMAT_VERSION) => version,
        Some(version) if version > FORMAT_VERSION => {
            return Err("the file was written by a newer krishiv version");
        }
        _ => return Err(MALFORMED),
    };
    let mut entries = |name: &str| match file.remove(name) {
        Some(Value::Object(map)) => Some(map),
        _ => None,
    };
    let (Some(tokens), Some(principals)) = (entries("tokens"), entries("principals")) else {
        return Err(MALFORMED);
    };
    if !file.is_empty() {
        return Err(MALFORMED);
    }
    let tokens = tokens
        .into_iter()
        .map(|(name, at)| Some((name, at.as_u64()?)))
        .collect::<Option<_>>();
    let principals = principals
        .into_iter()
        .map(|(name, entry)| {
            let entry = if version == 1 {
                let at = entry.as_u64()?;
                PrincipalEntry {
                    at,
                    until: Some(at.saturating_add(keep_secs)),
                }
            } else {
                principal_entry(entry)?
            };
            Some((name, entry))
        })
        .collect::<Option<_>>();
    match (tokens, principals) {
        (Some(tokens), Some(principals)) => Ok(Lists { tokens, principals }),
        _ => Err(MALFORMED),
    }
}

/// `{"at": seconds, "until": seconds or null}`, with both fields and no other.
fn principal_entry(entry: Value) -> Option<PrincipalEntry> {
    let Value::Object(mut entry) = entry else {
        return None;
    };
    let at = entry.remove("at")?.as_u64()?;
    let until = match entry.remove("until")? {
        Value::Null => None,
        until => Some(until.as_u64()?),
    };
    entry.is_empty().then_some(PrincipalEntry { at, until })
}

/// Seconds since the Unix epoch now (0 before 1970, which no token is valid at).
#[must_use]
pub(crate) fn unix_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}
