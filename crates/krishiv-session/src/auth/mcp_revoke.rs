// SPDX-License-Identifier: Apache-2.0
//! The revocation list of the MCP HTTP endpoint (`design/0.4-mcp-http.md` §4.3).
//!
//! Memory is the authority, so a revocation holds from the next request on. The file is there for restarts only.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Mutex, PoisonError, RwLock};

use krishiv_common::error::KrishivError;
use serde_json::{Map, Value, json};

use super::jose;
use super::mcp::{MAX_LIFETIME_SECS, McpCaller};
use super::secret_ref::invalid;
use crate::durable_file;

/// The config key of the file.
const FILE_KEY: &str = "krishiv.mcp.revocation.file";

const FORMAT_NAME: &str = "krishiv-mcp-revocations";

/// The current version of the file format.
const FORMAT_VERSION: u64 = 1;

/// The largest file read or written.
const MAX_FILE_BYTES: usize = 16 << 20;

/// What a revocation refuses.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Revoke<'a> {
    /// The token with this `jti`.
    Token(&'a str),
    /// Every token of this principal issued up to now.
    Principal(&'a str),
}

/// Why a revoke command failed.
#[derive(Debug, thiserror::Error)]
pub enum RevokeError {
    /// No token can carry this name, so nothing was revoked.
    #[error(
        "the {0} is empty, too long, or has a control or format character: nothing was revoked"
    )]
    Name(&'static str),
    /// The revocation holds in this process. Whether the file holds it too is not known: the write
    /// can fail after the new file is in place.
    #[error(
        "the revocation is active now, but it could not be confirmed as saved, so do not rely on it after a restart: {0}"
    )]
    NotSaved(String),
}

/// When each entry was revoked, in Unix seconds.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct Lists {
    tokens: BTreeMap<String, u64>,
    principals: BTreeMap<String, u64>,
}

impl Lists {
    /// Drops the entries that no accepted token can match any more.
    fn purge(&mut self, now: u64, keep_secs: u64) {
        let live = |at: &u64| now <= at.saturating_add(keep_secs);
        self.tokens.retain(|_, at| live(at));
        self.principals.retain(|_, at| live(at));
    }
}

/// The revoked tokens and principals.
#[derive(Debug)]
pub(crate) struct McpRevocations {
    path: PathBuf,
    skew_secs: u64,
    lists: RwLock<Lists>,
    /// Held while the file is written, so that an older list never replaces a newer one.
    writer: Mutex<()>,
    /// The exclusive lock on `<file>.lock`: the file has one writer.
    _lock: std::fs::File,
}

impl McpRevocations {
    /// Opens the list at `path`, creating an empty file when there is none.
    ///
    /// # Errors
    /// `KRISHIV_INVALID_CONFIG_VALUE` when the file is unreadable, malformed, of a newer format version, writable by
    /// group or others, or open in another process.
    pub(crate) fn open(path: &Path, skew_secs: u64, now: u64) -> Result<Self, KrishivError> {
        let shown = path.display().to_string();
        let refuse = |reason: &str| invalid(FILE_KEY, &shown, reason);
        let lock = durable_file::lock_beside(path).map_err(|e| {
            if e.kind() == std::io::ErrorKind::WouldBlock {
                refuse("the file is in use by another server")
            } else {
                refuse(&format!("its lock file cannot be opened: {}", e.kind()))
            }
        })?;
        let mut lists = match read(path) {
            Ok(Some(bytes)) => decode(&bytes).map_err(refuse)?,
            Ok(None) => {
                durable_file::replace(path, &encode(&Lists::default()))
                    .map_err(|e| refuse(&format!("cannot be created: {}", e.kind())))?;
                tracing::warn!(
                    target: "krishiv::auth",
                    file = %shown,
                    "no MCP revocation file was found, so an empty one was created: earlier revocations, if any, are \
                     not in force"
                );
                Lists::default()
            }
            Err(reason) => return Err(refuse(&reason)),
        };
        lists.purge(now, keep_secs(skew_secs));
        Ok(Self {
            path: path.to_owned(),
            skew_secs,
            lists: RwLock::new(lists),
            writer: Mutex::new(()),
            _lock: lock,
        })
    }

    /// Whether `caller`'s token is revoked.
    #[expect(
        clippy::cast_precision_loss,
        reason = "Unix seconds are far below 2^53, where f64 is exact"
    )]
    pub(crate) fn is_revoked(&self, caller: &McpCaller) -> bool {
        let lists = self.lists.read().unwrap_or_else(PoisonError::into_inner);
        lists.tokens.contains_key(&caller.token_id)
            || lists.principals.get(&caller.principal).is_some_and(|at| {
                // `at` is a whole second and `iat` may have a fraction: all of that second counts as before.
                caller.issued_at < at.saturating_add(self.skew_secs).saturating_add(1) as f64
            })
    }

    /// The seconds from `now` until a token issued to `principal` is no longer covered by its
    /// revocation; `None` when one issued now is accepted.
    pub(crate) fn principal_wait(&self, principal: &str, now: u64) -> Option<u64> {
        let lists = self.lists.read().unwrap_or_else(PoisonError::into_inner);
        let at = lists.principals.get(principal)?;
        let accepted = at.saturating_add(self.skew_secs).saturating_add(1);
        accepted.checked_sub(now).filter(|wait| *wait > 0)
    }

    /// Refuses `what` from now on, then saves the list.
    ///
    /// # Errors
    /// [`RevokeError::Name`] when no token can match, [`RevokeError::NotSaved`] when only the write failed.
    pub(crate) fn revoke(&self, what: Revoke<'_>, now: u64) -> Result<(), RevokeError> {
        let (name, label) = match what {
            Revoke::Token(name) => (name, "token id"),
            Revoke::Principal(name) => (name, "principal"),
        };
        if !jose::is_name(name) {
            return Err(RevokeError::Name(label));
        }
        {
            let mut lists = self.lists.write().unwrap_or_else(PoisonError::into_inner);
            lists.purge(now, keep_secs(self.skew_secs));
            let entries = match what {
                Revoke::Token(_) => &mut lists.tokens,
                Revoke::Principal(_) => &mut lists.principals,
            };
            // A clock that stepped back never shortens a revocation.
            let at = entries.entry(name.to_owned()).or_insert(now);
            *at = now.max(*at);
        }
        let _writer = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
        let bytes = encode(&self.lists.read().unwrap_or_else(PoisonError::into_inner));
        if bytes.len() > MAX_FILE_BYTES {
            return Err(RevokeError::NotSaved(
                "the list is larger than 16 MiB".to_owned(),
            ));
        }
        durable_file::replace(&self.path, &bytes)
            .map_err(|e| RevokeError::NotSaved(e.kind().to_string()))
    }
}

/// How long an entry stays: `iat` may be one skew ahead of the revocation, `exp` is honoured one skew late, and the
/// second of the revocation counts in full.
fn keep_secs(skew_secs: u64) -> u64 {
    skew_secs
        .saturating_mul(2)
        .saturating_add(MAX_LIFETIME_SECS + 1)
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
    json!({
        "format": FORMAT_NAME,
        "version": FORMAT_VERSION,
        "tokens": lists.tokens,
        "principals": lists.principals,
    })
    .to_string()
    .into_bytes()
}

/// Reads the file format, refusing anything it does not know: a dropped entry would accept a revoked token.
fn decode(bytes: &[u8]) -> Result<Lists, &'static str> {
    const MALFORMED: &str = "the file is not a krishiv MCP revocation list";
    let Ok(Value::Object(mut file)) = serde_json::from_slice(bytes) else {
        return Err(MALFORMED);
    };
    if file.remove("format").as_ref().and_then(Value::as_str) != Some(FORMAT_NAME) {
        return Err(MALFORMED);
    }
    match file.remove("version").as_ref().and_then(Value::as_u64) {
        Some(FORMAT_VERSION) => {}
        Some(version) if version > FORMAT_VERSION => {
            return Err("the file was written by a newer krishiv version");
        }
        _ => return Err(MALFORMED),
    }
    let mut entries = |name: &str| -> Option<BTreeMap<String, u64>> {
        let Some(Value::Object(map)) = file.remove(name) else {
            return None;
        };
        let read = |map: Map<String, Value>| {
            map.into_iter()
                .map(|(name, at)| Some((name, at.as_u64()?)))
                .collect()
        };
        read(map)
    };
    let (Some(tokens), Some(principals)) = (entries("tokens"), entries("principals")) else {
        return Err(MALFORMED);
    };
    if !file.is_empty() {
        return Err(MALFORMED);
    }
    Ok(Lists { tokens, principals })
}
