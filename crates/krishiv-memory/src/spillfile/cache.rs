// SPDX-License-Identifier: Apache-2.0
//! Page-cache control for written spill ranges (Linux, through `rustix` and
//! `libc`; no-ops returning `Ok` elsewhere). Advisory: callers log failures and go
//! on, since the data is written either way.
//!
//! `POSIX_FADV_DONTNEED` on Linux starts writeback of the range's dirty
//! pages without waiting, then drops the pages that are clean: called on a
//! range once starts its writeback, called again later drops it.
//! [`sync`] writes the file's dirty pages and waits for that writeback, after
//! which a drop removes everything. Which call waits depends on the file
//! system (see [`sync`]): on ext4 and xfs `sync_file_range` waits for the data
//! only, never a journal commit (spill files are scratch, not durable, and
//! `fdatasync`'s commit of a new file's metadata was most of a spill's wall
//! time: `design/perf/sf1000-gap-plan.md`, "S1 probe results"); on every other
//! file system `fdatasync`, since `sync_file_range` may write nothing there
//! (overlayfs: it returns at once and the pages stay dirty in the layer below).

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
/// done, so a drop that follows removes every page. On ext4 and xfs, where
/// `sync_file_range` writes the file's own pages (measured on ext4; xfs from
/// the kernel source: its mapping is its own), the data only:
/// no journal commit and no metadata. On any other file system (overlayfs,
/// zfs, btrfs, an unknown one) `fdatasync`, which every file system passes to
/// the pages it holds.
pub(crate) fn sync(file: &File) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        if !range_sync_writes(file) {
            return rustix::fs::fdatasync(file).map_err(io::Error::from);
        }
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

/// `statfs` magic numbers of the file systems whose `sync_file_range` writes
/// and waits for a file's own pages (ext4, also ext2/3; xfs). Others are
/// left out until measured.
#[cfg(target_os = "linux")]
const RANGE_SYNC_FS: [i64; 2] = [0xEF53, 0x5846_5342];

/// Whether `file` is on a file system in [`RANGE_SYNC_FS`]; `false` when
/// `fstatfs` fails, so the wait falls back to `fdatasync`.
#[cfg(target_os = "linux")]
fn range_sync_writes(file: &File) -> bool {
    rustix::fs::fstatfs(file).is_ok_and(|s| range_sync_fs(s.f_type))
}

#[cfg(target_os = "linux")]
/// Generic because `f_type`'s width differs between targets (`c_long`, `u32`).
fn range_sync_fs(magic: impl Into<i64>) -> bool {
    RANGE_SYNC_FS.contains(&magic.into())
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

    /// `sync_file_range` only where it writes the file's pages: ext4 and
    /// xfs; overlayfs, btrfs, zfs, tmpfs and unknown types take `fdatasync`.
    #[test]
    fn the_range_sync_is_chosen_by_file_system() {
        assert!(range_sync_fs(0xEF53), "ext4");
        assert!(range_sync_fs(0x5846_5342), "xfs");
        for other in [0x794C_7630_i64, 0x9123_683E, 0x2FC1_2FC1, 0x0102_1994, 0] {
            assert!(!range_sync_fs(other), "{other:#x}");
        }
    }
}
