// SPDX-License-Identifier: Apache-2.0
//! Why the coordinator's log cannot be used.

use std::io;
use std::path::{Path, PathBuf};

/// Why a start was refused.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum LogError {
    /// The files are not what a start of this release, or a crash of it, can
    /// leave.
    #[error("{} is damaged: {what}", .path.display())]
    Damaged {
        /// The file.
        path: PathBuf,
        /// What is wrong.
        what: String,
    },
    /// Written by a release that knows more than this one.
    #[error("{} was written by a newer release: {what}", .path.display())]
    Newer {
        /// The file.
        path: PathBuf,
        /// What this release does not know.
        what: String,
    },
    /// A log without its mark that is not an unfinished first start.
    #[error(
        "{} holds a log that was in use, but its file `mark` is missing ({what}); \
         the folder may be a partial copy",
        .dir.display()
    )]
    MarkLost {
        /// The folder of the coordinator.
        dir: PathBuf,
        /// Why it is not an unfinished first start.
        what: String,
    },
    /// A first start in a folder that holds other things.
    #[error("{} is not empty: it holds `{name}` and no coordinator log", .dir.display())]
    NotEmpty {
        /// The folder of the coordinator.
        dir: PathBuf,
        /// One of the things in it.
        name: String,
    },
    /// Another server uses the folder.
    #[error("{} is in use by another server{}", .dir.display(), held_by(.holder.as_deref()))]
    Locked {
        /// The folder of the coordinator.
        dir: PathBuf,
        /// The holder's process start number, when it could be read.
        holder: Option<String>,
    },
    /// The operating system refused something.
    #[error("cannot {action} {}: {source}", .path.display())]
    Io {
        /// What was tried.
        action: &'static str,
        /// The file or folder.
        path: PathBuf,
        /// The operating system's error.
        source: io::Error,
    },
}

fn held_by(holder: Option<&str>) -> String {
    holder.map_or_else(String::new, |h| format!(" (process start number {h})"))
}

impl LogError {
    pub(crate) fn damaged(path: impl Into<PathBuf>, what: impl Into<String>) -> Self {
        Self::Damaged {
            path: path.into(),
            what: what.into(),
        }
    }

    pub(crate) fn newer(path: impl Into<PathBuf>, what: impl Into<String>) -> Self {
        Self::Newer {
            path: path.into(),
            what: what.into(),
        }
    }

    pub(crate) fn io(action: &'static str, path: &Path) -> impl FnOnce(io::Error) -> Self {
        let path = path.to_path_buf();
        move |source| Self::Io {
            action,
            path,
            source,
        }
    }

    /// What a person can do about it, as one or two sentences.
    #[must_use]
    pub const fn way_out(&self) -> &'static str {
        match self {
            Self::Damaged { .. } | Self::MarkLost { .. } => {
                "Move the folder away and start again: the server then has a new cluster id. No \
                 table data, functions, query history or checkpoints are lost, because none are \
                 in this log."
            }
            Self::Newer { .. } => {
                "Start the release that wrote it, or use the copy of the folder that the newer \
                 release made before its first write."
            }
            Self::NotEmpty { .. } => "Give the coordinator a folder of its own.",
            Self::Locked { .. } => {
                "Stop the other server, or give this one a folder of its own. Never start two \
                 servers from copies of one volume."
            }
            Self::Io { .. } => {
                "The folder must be on a local disk or a block volume that this process may \
                 write; network file systems are not supported."
            }
        }
    }
}
