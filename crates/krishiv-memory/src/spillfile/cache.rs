// SPDX-License-Identifier: Apache-2.0
//! Page-cache control for written spill ranges (Linux, through `rustix` and
//! `libc`; no-ops returning `Ok` elsewhere). Advisory: callers log failures and go
//! on, since the data is written either way.
//!
//! `POSIX_FADV_DONTNEED` on Linux starts writeback of the range's dirty
//! pages without waiting, then drops the pages that are clean: called on a
//! range once starts its writeback, called again later drops it.
//! [`sync`] writes the file's dirty pages and waits for that writeback
//! (`sync_file_range`), after which a drop removes everything. It waits for
//! the data only, never a journal commit: spill files are scratch, not
//! durable, and `fdatasync`'s commit of a new file's metadata (about 8-9 ms
//! a file) was most of a spill's wall time (q13 SF10 200m: 824 files).

use std::fs::File;
use std::io;

/// Starts writeback of `[offset, offset + len)` and drops its clean pages.
pub(crate) fn drop_range(file: &File, offset: u64, len: u64) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    if let Some(len) = std::num::NonZeroU64::new(len) {
        rustix::fs::fadvise(file, offset, Some(len), rustix::fs::Advice::DontNeed)?;
    }
    #[cfg(not(target_os = "linux"))]
    let _ = (file, offset, len);
    Ok(())
}

/// Writes the whole file's dirty pages and waits until that writeback is
/// done, so a drop that follows removes every page. Data only: no journal
/// commit and no metadata (see the module docs).
pub(crate) fn sync(file: &File) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        use std::os::fd::AsRawFd;
        // SAFETY: `file` is an open file for the whole call, so its raw fd is
        // valid; offset 0 and length 0 name the whole file; the call takes no
        // pointers and only reads its integer arguments.
        let r = unsafe {
            libc::sync_file_range(
                file.as_raw_fd(),
                0,
                0,
                libc::SYNC_FILE_RANGE_WAIT_BEFORE
                    | libc::SYNC_FILE_RANGE_WRITE
                    | libc::SYNC_FILE_RANGE_WAIT_AFTER,
            )
        };
        if r != 0 {
            return Err(io::Error::last_os_error());
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = file;
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;

    /// A failing call reports the error (for the writer to log); an empty
    /// range is not a call.
    #[cfg(target_os = "linux")]
    #[test]
    fn errors_are_reported_and_empty_ranges_skipped() {
        // A pipe end always refuses `fadvise` and `sync_file_range` (ESPIPE).
        let (r, _w) = std::io::pipe().unwrap();
        let file = File::from(std::os::fd::OwnedFd::from(r));
        assert!(drop_range(&file, 0, 4096).is_err());
        assert!(sync(&file).is_err());
        assert!(drop_range(&file, 0, 0).is_ok(), "empty: nothing to do");
        let dir = tempfile::tempdir().unwrap();
        let f = File::create(dir.path().join("x")).unwrap();
        assert!(sync(&f).is_ok());
        assert!(drop_range(&f, 0, 4096).is_ok());
    }
}
