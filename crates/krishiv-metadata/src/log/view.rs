// SPDX-License-Identifier: Apache-2.0
//! All files of a coordinator's folder, read and not judged yet.

use std::io;
use std::path::{Path, PathBuf};

use super::fs::Fs;
use super::{LAST, LOCK, MARK, RAFT, TEMPORARY, VOLUME_ID, VOTE, segment_index, segment_name};
use crate::LogError;

/// More than any file of this release: a segment ends soon after 16 MB, and
/// `last` has 1 MiB and a slot.
const FILE_LIMIT: u64 = 64 * 1024 * 1024;

/// Where the files are.
#[derive(Debug, Clone)]
pub(crate) struct Names {
    pub dir: PathBuf,
    pub raft: PathBuf,
}

impl Names {
    pub(crate) fn new(dir: &Path) -> Self {
        Self {
            dir: dir.to_path_buf(),
            raft: dir.join(RAFT),
        }
    }

    pub(crate) fn volume_id(&self) -> PathBuf {
        self.dir.join(VOLUME_ID)
    }

    pub(crate) fn mark(&self) -> PathBuf {
        self.dir.join(MARK)
    }

    pub(crate) fn vote(&self) -> PathBuf {
        self.raft.join(VOTE)
    }

    pub(crate) fn last(&self) -> PathBuf {
        self.raft.join(LAST)
    }

    pub(crate) fn segment(&self, first_index: u64) -> PathBuf {
        self.raft.join(segment_name(first_index))
    }
}

/// A segment file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Segment {
    /// The first index, from the name.
    pub first_index: u64,
    pub bytes: Vec<u8>,
}

/// The bytes of all files. `None` is a file that does not exist.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Files {
    pub volume_id: Option<Vec<u8>>,
    pub mark: Option<Vec<u8>>,
    /// Whether the folder `raft` exists.
    pub raft: bool,
    pub vote: Option<Vec<u8>>,
    pub last: Option<Vec<u8>>,
    /// In the order of their first index.
    pub segments: Vec<Segment>,
    /// Unfinished files: a crash left them, nobody reads them.
    pub temporary: Vec<PathBuf>,
    /// A name in the folder that is not the log's.
    pub foreign: Option<String>,
    /// A name in `raft` that this release does not write.
    pub unknown: Option<String>,
}

impl Files {
    pub(crate) fn read(fs: &dyn Fs, names: &Names) -> Result<Self, LogError> {
        let list = |dir: &Path| fs.list(dir).map_err(LogError::io("list", dir));
        let mut files = Self::default();
        for name in list(&names.dir)? {
            match name.as_str() {
                VOLUME_ID => files.volume_id = Some(read(fs, &names.volume_id())?),
                MARK => files.mark = Some(read(fs, &names.mark())?),
                RAFT => files.raft = true,
                // A volume's root folder has `lost+found`.
                LOCK | "lost+found" => {}
                n if is_temporary(n, &[VOLUME_ID, MARK]) => {
                    files.temporary.push(names.dir.join(n));
                }
                _ => files.foreign = Some(name),
            }
        }
        if !files.raft {
            return Ok(files);
        }
        for name in list(&names.raft)? {
            match name.as_str() {
                VOTE => files.vote = Some(read(fs, &names.vote())?),
                LAST => files.last = Some(read(fs, &names.last())?),
                n if is_temporary(n, &[VOTE]) => files.temporary.push(names.raft.join(n)),
                n => match segment_index(n) {
                    Some(first_index) => files.segments.push(Segment {
                        first_index,
                        bytes: read(fs, &names.raft.join(n))?,
                    }),
                    None => files.unknown = Some(name),
                },
            }
        }
        files.segments.sort_by_key(|s| s.first_index);
        Ok(files)
    }
}

fn is_temporary(name: &str, of: &[&str]) -> bool {
    name.strip_suffix(TEMPORARY)
        .is_some_and(|stem| of.contains(&stem))
}

fn read(fs: &dyn Fs, path: &Path) -> Result<Vec<u8>, LogError> {
    fs.read(path, FILE_LIMIT).map_err(|e| {
        if e.kind() == io::ErrorKind::FileTooLarge {
            LogError::damaged(path, e.to_string())
        } else {
            LogError::io("read", path)(e)
        }
    })
}
