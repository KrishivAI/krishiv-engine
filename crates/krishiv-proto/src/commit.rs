// SPDX-License-Identifier: Apache-2.0
//! Exactly-once commits of a query's rows to real files, for X12b.
//!
//! A target directory holds `data/`, the files with the rows, and `_commits/`, one file per version with the write that
//! made it. A commit creates the next version's file and fails when that file exists, so of two writers one wins.
//! The leader saves an [`Intent`] in its log before it commits. The commit files say whether a write is in: every
//! attempt looks for it there before it creates anything, so a new leader can always ask again.

use std::io::{Error, ErrorKind, Result, Write as _};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};

/// The class of a write whose outcome can no longer be found out. Nothing is committed again and no file is deleted.
pub const STATE_UNKNOWN: &str = "KRISHIV_COMMIT_STATE_UNKNOWN";

/// A file with rows.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct DataFile {
    /// Its name in `data/`.
    #[prost(string, tag = "1")]
    pub name: String,
    /// Its rows, one line each.
    #[prost(uint64, tag = "2")]
    pub rows: u64,
    /// Its size.
    #[prost(uint64, tag = "3")]
    pub bytes: u64,
}

/// What a leader is about to commit; saved before every attempt on another version.
#[derive(Clone, PartialEq, Eq, prost::Message)]
pub struct Intent {
    /// The query.
    #[prost(uint64, tag = "1")]
    pub query: u64,
    /// The write's id (see [`write_id`]).
    #[prost(string, tag = "2")]
    pub write: String,
    /// The target's version when this was saved; the commit makes the next one.
    #[prost(uint64, tag = "3")]
    pub base: u64,
    /// The files to commit.
    #[prost(message, repeated, tag = "4")]
    pub files: Vec<DataFile>,
}

/// A write that is in the target.
#[derive(Clone, Copy, PartialEq, Eq, prost::Message)]
pub struct Committed {
    /// The query.
    #[prost(uint64, tag = "1")]
    pub query: u64,
    /// The version it made.
    #[prost(uint64, tag = "2")]
    pub version: u64,
    /// Its rows.
    #[prost(uint64, tag = "3")]
    pub rows: u64,
}

/// What an attempt to commit came to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Attempt {
    /// The write is in, by this attempt or an earlier one.
    Committed {
        /// The version it made.
        version: u64,
        /// The rows of the files that were committed.
        rows: u64,
    },
    /// Another writer moved the target to this version, and this write is not in.
    Moved(u64),
    /// The versions that would tell are gone.
    Unknown(String),
}

/// The id of the write with this client key. It does not come from the query's id: a store that went back to an older
/// state may give that out again.
#[must_use]
pub fn write_id(key: &str) -> String {
    let digest = Sha256::digest(key.as_bytes());
    digest.iter().take(16).map(|b| format!("{b:02x}")).collect()
}

fn data(target: &Path) -> PathBuf {
    target.join("data")
}

fn commits(target: &Path) -> PathBuf {
    target.join("_commits")
}

fn sync_dir(dir: &Path) -> Result<()> {
    std::fs::File::open(dir)?.sync_all()
}

/// Every try has files of its own, so that none can change one that is committed.
fn unique(write: &str, term: u64) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    format!("{write}-{term}-{nanos}")
}

/// A data file that is being written.
#[derive(Debug)]
pub struct DataWriter {
    dir: PathBuf,
    out: std::io::BufWriter<std::fs::File>,
    file: DataFile,
}

impl DataWriter {
    /// Starts a file for `write` in `target`, which is made if it does not exist.
    ///
    /// # Errors
    /// The file system's.
    pub fn new(target: &Path, write: &str, term: u64) -> Result<Self> {
        let dir = data(target);
        std::fs::create_dir_all(&dir)?;
        std::fs::create_dir_all(commits(target))?;
        let name = unique(write, term);
        let out = std::fs::File::create_new(dir.join(&name))?;
        Ok(Self {
            dir,
            out: std::io::BufWriter::new(out),
            file: DataFile {
                name,
                ..DataFile::default()
            },
        })
    }

    /// Adds rows, one line each.
    ///
    /// # Errors
    /// The file system's.
    pub fn add(&mut self, lines: &[String]) -> Result<()> {
        for line in lines {
            writeln!(self.out, "{line}")?;
            self.file.rows += 1;
            self.file.bytes += line.len() as u64 + 1;
        }
        Ok(())
    }

    /// Makes the file durable.
    ///
    /// # Errors
    /// The file system's.
    pub fn finish(self) -> Result<DataFile> {
        let out = self
            .out
            .into_inner()
            .map_err(std::io::IntoInnerError::into_error)?;
        out.sync_all()?;
        sync_dir(&self.dir)?;
        Ok(self.file)
    }
}

/// The target's versions in order.
fn versions(target: &Path) -> Result<Vec<u64>> {
    let mut found = Vec::new();
    for entry in std::fs::read_dir(commits(target))? {
        // Half-written commits have names that are no numbers.
        if let Some(version) = entry?.file_name().to_str().and_then(|n| n.parse().ok()) {
            found.push(version);
        }
    }
    found.sort_unstable();
    Ok(found)
}

fn version_file(target: &Path, version: u64) -> PathBuf {
    commits(target).join(format!("{version:020}"))
}

/// The target's newest version; 0 for a new target.
///
/// # Errors
/// The file system's.
pub fn head(target: &Path) -> Result<u64> {
    Ok(versions(target)?.last().copied().unwrap_or(0))
}

/// The commit of `write` among `versions`, with its version.
fn find(target: &Path, versions: &[u64], write: &str) -> Result<Option<(u64, Value)>> {
    for version in versions {
        let path = version_file(target, *version);
        let commit: Value = serde_json::from_slice(&std::fs::read(&path)?).map_err(|e| {
            let text = format!("{}: {e}", path.display());
            Error::new(ErrorKind::InvalidData, text)
        })?;
        if commit["write"] == write {
            return Ok(Some((*version, commit)));
        }
    }
    Ok(None)
}

fn files_of(commit: &Value) -> impl Iterator<Item = &Value> {
    commit["files"].as_array().into_iter().flatten()
}

/// Commits `intent` as the version after its base, unless it is in already. `fresh` says that no attempt with an
/// unknown outcome was made before: then a gap in the versions hides nothing about this write.
///
/// # Errors
/// The file system's; the outcome is not known, and the next attempt is not `fresh`.
pub fn attempt(target: &Path, intent: &Intent, term: u64, fresh: bool) -> Result<Attempt> {
    let versions = versions(target)?;
    if let Some((version, commit)) = find(target, &versions, &intent.write)? {
        let rows = files_of(&commit).filter_map(|f| f["rows"].as_u64()).sum();
        return Ok(Attempt::Committed { version, rows });
    }
    let head = versions.last().copied().unwrap_or(0);
    if head < intent.base {
        return Ok(Attempt::Unknown(format!(
            "the target is at version {head}, before the write's base {}",
            intent.base
        )));
    }
    let since = versions.iter().filter(|v| **v > intent.base).count() as u64;
    if !fresh && since != head - intent.base {
        return Ok(Attempt::Unknown(format!(
            "versions between {} and {head} are gone",
            intent.base
        )));
    }
    if head > intent.base {
        return Ok(Attempt::Moved(head));
    }
    let version = head + 1;
    let files: Vec<Value> = intent
        .files
        .iter()
        .map(|f| json!({ "name": f.name, "rows": f.rows, "bytes": f.bytes }))
        .collect();
    let commit = json!({ "version": version, "write": intent.write, "term": term, "files": files });
    let part = commits(target).join(format!("{}.part", unique(&intent.write, term)));
    let mut out = std::fs::File::create_new(&part)?;
    out.write_all(commit.to_string().as_bytes())?;
    out.sync_all()?;
    // Unlike a rename, a link fails when the name exists; and the file has all its bytes from the start.
    let linked = std::fs::hard_link(&part, version_file(target, version));
    // A part that stays is only litter, which `clean` deletes.
    let _ = std::fs::remove_file(&part);
    match linked {
        Ok(()) => {}
        Err(e) if e.kind() == ErrorKind::AlreadyExists => return Ok(Attempt::Moved(version)),
        Err(e) => return Err(e),
    }
    sync_dir(&commits(target))?;
    let rows = intent.files.iter().map(|f| f.rows).sum();
    Ok(Attempt::Committed { version, rows })
}

/// Deletes the files of `write` that no commit names. Only for a write that is over: it is in, or no intent was ever
/// saved for it.
///
/// # Errors
/// The file system's.
pub fn clean(target: &Path, write: &str) -> Result<u64> {
    let commit = find(target, &versions(target)?, write)?;
    let kept: Vec<&str> = commit
        .iter()
        .flat_map(|(_, commit)| files_of(commit))
        .filter_map(|f| f["name"].as_str())
        .collect();
    let mut gone = 0;
    for dir in [data(target), commits(target)] {
        for entry in std::fs::read_dir(dir)? {
            let entry = entry?;
            let name = entry.file_name();
            let Some(name) = name.to_str() else { continue };
            if name.starts_with(&format!("{write}-")) && !kept.contains(&name) {
                std::fs::remove_file(entry.path())?;
                gone += 1;
            }
        }
    }
    Ok(gone)
}

#[cfg(test)]
mod tests;
