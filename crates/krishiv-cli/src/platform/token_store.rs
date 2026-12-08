// SPDX-License-Identifier: Apache-2.0
//! Where `krishiv login` keeps a platform token and where every platform command finds it
//! (design/cli-command-tree.md §3.5).
//!
//! Order: `KRISHIV_TOKEN` (with `KRISHIV_HOST`) signs a CI job in with no file; otherwise the
//! token of the profile is read from the credentials file, `~/.krishiv/credentials.json`
//! (`KRISHIV_CREDENTIALS` moves it), mode 0600. The file is never chosen silently: `login`
//! announces it on stderr. A credentials file readable by others is refused with the `chmod` to
//! run. `KRISHIV_TOKEN_STORAGE=keychain` asks for the operating system's key store, which this
//! build does not have yet: that is an error, never a quiet fall back to the file.

use std::collections::BTreeMap;
use std::fs;
use std::io::Write as _;
use std::path::{Path, PathBuf};

use serde_json::{Map, Value};

/// A token and the platform it was issued by.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct StoredToken {
    /// The platform's address, e.g. `https://krishiv.example.com`.
    pub(crate) host: String,
    /// The opaque CLI token (`kcli_...`).
    pub(crate) token: String,
    /// When the token stops working, RFC 3339 UTC, if the server said.
    pub(crate) expires_at: Option<String>,
}

/// Where a token was found, for `whoami --show-source`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TokenSource {
    /// `KRISHIV_TOKEN` and `KRISHIV_HOST`.
    Environment,
    /// The credentials file at this path.
    File(PathBuf),
}

/// A failure to read or write the stored token.
#[derive(Debug, thiserror::Error)]
pub(crate) enum StoreError {
    /// The credentials file could be read by others.
    #[error(
        "{path} can be read by other users; run `chmod 600 {path}` and try again",
        path = .0.display()
    )]
    Permissions(PathBuf),
    /// Reading or writing the file failed.
    #[error("{path}: {err}", path = .0.display(), err = .1)]
    Io(PathBuf, #[source] std::io::Error),
    /// The file is not the JSON this CLI writes.
    #[error("{path} is not a credentials file: {reason}", path = .0.display(), reason = .1)]
    Malformed(PathBuf, String),
    /// `KRISHIV_TOKEN_STORAGE` named a store this build cannot use.
    #[error(
        "KRISHIV_TOKEN_STORAGE={0}: this build keeps tokens only in a file; unset it or set it to `file`"
    )]
    Storage(String),
    /// `KRISHIV_TOKEN` was set without `KRISHIV_HOST`.
    #[error("KRISHIV_TOKEN is set but KRISHIV_HOST is not; set both")]
    HostMissing,
    /// No home directory to put `~/.krishiv` in.
    #[error("no home directory; set KRISHIV_CREDENTIALS to the credentials file to use")]
    NoHome,
}

/// The environment the store reads, passed in so tests do not touch the process environment.
#[derive(Debug, Clone, Default)]
pub(crate) struct StoreEnv {
    /// `KRISHIV_TOKEN`.
    pub(crate) token: Option<String>,
    /// `KRISHIV_HOST`.
    pub(crate) host: Option<String>,
    /// `KRISHIV_TOKEN_STORAGE`.
    pub(crate) storage: Option<String>,
    /// `KRISHIV_CREDENTIALS`.
    pub(crate) credentials: Option<PathBuf>,
    /// `HOME`.
    pub(crate) home: Option<PathBuf>,
}

impl StoreEnv {
    /// The process environment.
    pub(crate) fn from_process() -> Self {
        let var = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
        Self {
            token: var("KRISHIV_TOKEN"),
            host: var("KRISHIV_HOST"),
            storage: var("KRISHIV_TOKEN_STORAGE"),
            credentials: var("KRISHIV_CREDENTIALS").map(PathBuf::from),
            home: std::env::var_os("HOME")
                .filter(|h| !h.is_empty())
                .map(PathBuf::from),
        }
    }

    /// The credentials file, after checking `KRISHIV_TOKEN_STORAGE` allows a file.
    pub(crate) fn credentials_path(&self) -> Result<PathBuf, StoreError> {
        match self.storage.as_deref() {
            None | Some("file") => {}
            Some(other) => return Err(StoreError::Storage(other.to_owned())),
        }
        if let Some(path) = &self.credentials {
            return Ok(path.clone());
        }
        self.home
            .as_ref()
            .map(|home| home.join(".krishiv").join("credentials.json"))
            .ok_or(StoreError::NoHome)
    }

    /// The token for `profile`: the environment's, else the file's; `None` when signed out.
    pub(crate) fn load(
        &self,
        profile: &str,
    ) -> Result<Option<(StoredToken, TokenSource)>, StoreError> {
        if let Some(token) = &self.token {
            let host = self.host.clone().ok_or(StoreError::HostMissing)?;
            let stored = StoredToken {
                host,
                token: token.clone(),
                expires_at: None,
            };
            return Ok(Some((stored, TokenSource::Environment)));
        }
        let path = self.credentials_path()?;
        let mut all = read_file(&path)?;
        Ok(all.remove(profile).map(|t| (t, TokenSource::File(path))))
    }

    /// Store `token` for `profile`, creating the file with mode 0600; returns the path written.
    pub(crate) fn save(&self, profile: &str, token: StoredToken) -> Result<PathBuf, StoreError> {
        let path = self.credentials_path()?;
        let mut all = read_file(&path)?;
        all.insert(profile.to_owned(), token);
        write_file(&path, &all)?;
        Ok(path)
    }

    /// Forget the token of `profile`; returns the one removed, if there was one.
    pub(crate) fn remove(&self, profile: &str) -> Result<Option<StoredToken>, StoreError> {
        let path = self.credentials_path()?;
        let mut all = read_file(&path)?;
        let removed = all.remove(profile);
        if removed.is_some() {
            write_file(&path, &all)?;
        }
        Ok(removed)
    }
}

fn read_file(path: &Path) -> Result<BTreeMap<String, StoredToken>, StoreError> {
    let text = match fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(e) => return Err(StoreError::Io(path.to_owned(), e)),
    };
    check_private(path)?;
    let malformed = |reason: &str| StoreError::Malformed(path.to_owned(), reason.to_owned());
    let doc: Value = serde_json::from_str(&text).map_err(|e| malformed(&e.to_string()))?;
    let profiles = doc
        .get("profiles")
        .and_then(Value::as_object)
        .ok_or_else(|| malformed("no `profiles` object"))?;
    let mut out = BTreeMap::new();
    for (name, entry) in profiles {
        let field = |key: &str| entry.get(key).and_then(Value::as_str).map(str::to_owned);
        let (Some(host), Some(token)) = (field("host"), field("token")) else {
            return Err(malformed(&format!("profile `{name}` has no host or token")));
        };
        out.insert(
            name.clone(),
            StoredToken {
                host,
                token,
                expires_at: field("expires_at"),
            },
        );
    }
    Ok(out)
}

fn write_file(path: &Path, all: &BTreeMap<String, StoredToken>) -> Result<(), StoreError> {
    let io = |e| StoreError::Io(path.to_owned(), e);
    let mut profiles = Map::new();
    for (name, t) in all {
        let mut entry = Map::new();
        entry.insert("host".into(), Value::String(t.host.clone()));
        entry.insert("token".into(), Value::String(t.token.clone()));
        if let Some(at) = &t.expires_at {
            entry.insert("expires_at".into(), Value::String(at.clone()));
        }
        profiles.insert(name.clone(), Value::Object(entry));
    }
    let mut doc = Map::new();
    doc.insert("version".into(), Value::from(1));
    doc.insert("profiles".into(), Value::Object(profiles));
    let text = serde_json::to_string_pretty(&Value::Object(doc))
        .map_err(|e| StoreError::Malformed(path.to_owned(), e.to_string()))?;
    if let Some(dir) = path.parent() {
        fs::create_dir_all(dir).map_err(io)?;
    }
    // Write a private sibling first and rename it over, so the token is never readable by others
    // and a crash leaves the old file whole.
    let tmp = path.with_extension("json.tmp");
    let mut file = open_private(&tmp).map_err(io)?;
    file.write_all(text.as_bytes()).map_err(io)?;
    file.sync_all().map_err(io)?;
    drop(file);
    fs::rename(&tmp, path).map_err(io)
}

#[cfg(unix)]
fn open_private(path: &Path) -> std::io::Result<fs::File> {
    use std::os::unix::fs::OpenOptionsExt as _;
    let _ = fs::remove_file(path);
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
}

#[cfg(not(unix))]
fn open_private(path: &Path) -> std::io::Result<fs::File> {
    fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(path)
}

#[cfg(unix)]
fn check_private(path: &Path) -> Result<(), StoreError> {
    use std::os::unix::fs::PermissionsExt as _;
    let meta = fs::metadata(path).map_err(|e| StoreError::Io(path.to_owned(), e))?;
    if meta.permissions().mode() & 0o077 != 0 {
        return Err(StoreError::Permissions(path.to_owned()));
    }
    Ok(())
}

#[cfg(not(unix))]
fn check_private(_path: &Path) -> Result<(), StoreError> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(dir: &Path) -> StoreEnv {
        StoreEnv {
            home: Some(dir.to_owned()),
            ..StoreEnv::default()
        }
    }

    fn token(t: &str) -> StoredToken {
        StoredToken {
            host: "https://p.example".into(),
            token: t.into(),
            expires_at: Some("2027-03-09T00:00:00Z".into()),
        }
    }

    #[test]
    fn save_load_remove_round_trip_per_profile() -> Result<(), StoreError> {
        let dir = tempfile::tempdir().map_err(|e| StoreError::Io(PathBuf::new(), e))?;
        let env = env(dir.path());
        assert_eq!(env.load("default")?, None);
        let path = env.save("default", token("kcli_a"))?;
        env.save("other", token("kcli_b"))?;
        assert_eq!(path, dir.path().join(".krishiv/credentials.json"));
        let (got, source) = env.load("default")?.ok_or(StoreError::NoHome)?;
        assert_eq!(got, token("kcli_a"));
        assert_eq!(source, TokenSource::File(path));
        assert_eq!(env.remove("default")?, Some(token("kcli_a")));
        assert_eq!(env.load("default")?, None);
        assert_eq!(env.load("other")?.map(|(t, _)| t), Some(token("kcli_b")));
        assert_eq!(env.remove("default")?, None);
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn file_is_private_and_a_readable_one_is_refused() -> Result<(), StoreError> {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().map_err(|e| StoreError::Io(PathBuf::new(), e))?;
        let env = env(dir.path());
        let path = env.save("default", token("kcli_a"))?;
        let io = |e| StoreError::Io(path.clone(), e);
        assert_eq!(
            fs::metadata(&path).map_err(io)?.permissions().mode() & 0o777,
            0o600
        );
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).map_err(io)?;
        let err = env
            .load("default")
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        assert!(err.contains("chmod 600"), "{err}");
        Ok(())
    }

    #[test]
    fn environment_token_wins_and_needs_a_host() -> Result<(), StoreError> {
        let dir = tempfile::tempdir().map_err(|e| StoreError::Io(PathBuf::new(), e))?;
        let mut env = env(dir.path());
        env.save("default", token("kcli_file"))?;
        env.token = Some("kcli_env".into());
        assert!(matches!(env.load("default"), Err(StoreError::HostMissing)));
        env.host = Some("https://ci.example".into());
        let (got, source) = env.load("default")?.ok_or(StoreError::NoHome)?;
        assert_eq!(
            (got.token.as_str(), got.host.as_str()),
            ("kcli_env", "https://ci.example")
        );
        assert_eq!(source, TokenSource::Environment);
        Ok(())
    }

    #[test]
    fn keychain_storage_is_an_error_not_a_silent_file() {
        let env = StoreEnv {
            storage: Some("keychain".into()),
            ..StoreEnv::default()
        };
        assert!(matches!(env.credentials_path(), Err(StoreError::Storage(s)) if s == "keychain"));
    }

    #[test]
    fn malformed_file_names_the_problem() -> Result<(), StoreError> {
        let dir = tempfile::tempdir().map_err(|e| StoreError::Io(PathBuf::new(), e))?;
        let env = env(dir.path());
        let path = env.save("default", token("kcli_a"))?;
        fs::write(&path, "{\"profiles\": {\"default\": {}}}")
            .map_err(|e| StoreError::Io(path, e))?;
        let err = env
            .load("default")
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        assert!(err.contains("has no host or token"), "{err}");
        Ok(())
    }
}
