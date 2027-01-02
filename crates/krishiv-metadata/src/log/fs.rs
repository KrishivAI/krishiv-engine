// SPDX-License-Identifier: Apache-2.0
//! What the log needs of a file system.
//!
//! The trait keeps two things apart that a crash keeps apart: the contents
//! of a file and its name in the folder. A call that writes contents returns
//! when they are durable. A name is durable only after [`Fs::sync_dir`] of
//! its folder. The crash tests put a model of a disk behind this trait.

use std::fs::{File, OpenOptions};
use std::io::{self, Read as _, Seek as _, SeekFrom, Write as _};
use std::path::Path;

pub(crate) trait Fs {
    /// Makes one folder. Its name is not durable yet.
    fn create_dir(&self, path: &Path) -> io::Result<()>;
    /// The names in a folder.
    fn list(&self, path: &Path) -> io::Result<Vec<String>>;
    /// Whether there is a folder.
    fn is_dir(&self, path: &Path) -> bool;
    /// The bytes of a file. An error when it has more than `limit`.
    fn read(&self, path: &Path, limit: u64) -> io::Result<Vec<u8>>;
    /// Makes a file that does not exist, with these contents, and syncs
    /// them. Its name is not durable yet.
    fn create(&self, path: &Path, bytes: &[u8]) -> io::Result<()>;
    /// Writes into a file that exists, or beyond its end, and syncs it with
    /// its length.
    fn write_at(&self, path: &Path, offset: u64, bytes: &[u8]) -> io::Result<()>;
    /// Cuts a file and syncs it.
    fn truncate(&self, path: &Path, length: u64) -> io::Result<()>;
    /// Syncs a file: a process that was killed may have written to it
    /// without the sync.
    fn sync_file(&self, path: &Path) -> io::Result<()>;
    /// Makes the names in a folder durable.
    fn sync_dir(&self, path: &Path) -> io::Result<()>;
    /// Gives a file another name in its folder, in place of the file that
    /// has it. Not durable yet.
    fn rename(&self, from: &Path, to: &Path) -> io::Result<()>;
    /// Removes a file. Not durable yet.
    fn remove_file(&self, path: &Path) -> io::Result<()>;
}

/// The file system of the operating system.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RealFs;

impl Fs for RealFs {
    fn create_dir(&self, path: &Path) -> io::Result<()> {
        std::fs::create_dir(path)
    }

    fn list(&self, path: &Path) -> io::Result<Vec<String>> {
        std::fs::read_dir(path)?
            .map(|item| Ok(item?.file_name().to_string_lossy().into_owned()))
            .collect()
    }

    fn is_dir(&self, path: &Path) -> bool {
        path.is_dir()
    }

    fn read(&self, path: &Path, limit: u64) -> io::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        File::open(path)?
            .take(limit.saturating_add(1))
            .read_to_end(&mut bytes)?;
        if u64::try_from(bytes.len()).is_ok_and(|len| len <= limit) {
            Ok(bytes)
        } else {
            Err(io::Error::new(
                io::ErrorKind::FileTooLarge,
                format!("it has more than {limit} bytes"),
            ))
        }
    }

    fn create(&self, path: &Path, bytes: &[u8]) -> io::Result<()> {
        let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
        file.write_all(bytes)?;
        file.sync_all()
    }

    fn write_at(&self, path: &Path, offset: u64, bytes: &[u8]) -> io::Result<()> {
        let mut file = OpenOptions::new().write(true).open(path)?;
        file.seek(SeekFrom::Start(offset))?;
        file.write_all(bytes)?;
        file.sync_all()
    }

    fn truncate(&self, path: &Path, length: u64) -> io::Result<()> {
        let file = OpenOptions::new().write(true).open(path)?;
        file.set_len(length)?;
        file.sync_all()
    }

    fn sync_file(&self, path: &Path) -> io::Result<()> {
        OpenOptions::new().write(true).open(path)?.sync_all()
    }

    #[cfg(unix)]
    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        File::open(path)?.sync_all()
    }

    /// Flushes the folder's handle, which needs the right to add to it. The
    /// flag is what lets a folder be opened at all.
    #[cfg(windows)]
    fn sync_dir(&self, path: &Path) -> io::Result<()> {
        use std::os::windows::fs::OpenOptionsExt as _;

        const FILE_ADD_SUBDIRECTORY: u32 = 0x4;
        const SYNCHRONIZE: u32 = 0x0010_0000;
        const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x0200_0000;
        OpenOptions::new()
            .access_mode(FILE_ADD_SUBDIRECTORY | SYNCHRONIZE)
            .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
            .open(path)?
            .sync_all()
    }

    /// No other system runs a server.
    #[cfg(not(any(unix, windows)))]
    fn sync_dir(&self, _path: &Path) -> io::Result<()> {
        Ok(())
    }

    fn rename(&self, from: &Path, to: &Path) -> io::Result<()> {
        std::fs::rename(from, to)
    }

    fn remove_file(&self, path: &Path) -> io::Result<()> {
        std::fs::remove_file(path)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// On every system: the folder itself is opened and flushed.
    #[test]
    fn a_folder_can_be_synced() {
        let tmp = tempfile::tempdir().unwrap();
        RealFs.create(&tmp.path().join("a"), b"1").unwrap();
        RealFs.sync_dir(tmp.path()).unwrap();
        assert!(RealFs.sync_dir(&tmp.path().join("missing")).is_err());
    }
}
