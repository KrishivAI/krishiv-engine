// SPDX-License-Identifier: Apache-2.0
//! The open of a secret file that cannot leave the provider's directory: each component is opened
//! from the descriptor of its parent without following a link, and links are read and walked here.
//! No name is looked up twice, so a writer in the directory has nothing to swap between a check
//! and an open. An absolute link is refused, as under `openat2(RESOLVE_BENEATH)`; `openat2`
//! itself is Linux only and often blocked by a seccomp profile, so it would need this walk as well.

use std::fs::File;
use std::io::Read as _;
use std::os::fd::{AsFd, OwnedFd};
use std::path::Path;

use rustix::fs::{Mode, OFlags};
use rustix::io::Errno;

use super::{Layout, MAX_SECRET_FILE_BYTES, PathFailure};

/// Walks tried before a vanished file is reported missing (design §2).
const MAX_TRIES: usize = 3;

/// Links followed in one walk (Linux's own limit).
const MAX_LINKS: usize = 40;

/// How a directory is opened: only to look names up in, so search permission is enough.
#[cfg(any(target_os = "linux", target_os = "android"))]
const DIRECTORY: OFlags = OFlags::PATH.union(OFlags::DIRECTORY).union(OFlags::CLOEXEC);
#[cfg(not(any(target_os = "linux", target_os = "android")))]
const DIRECTORY: OFlags = OFlags::RDONLY
    .union(OFlags::DIRECTORY)
    .union(OFlags::CLOEXEC);

/// How the file is opened. `NONBLOCK`: a FIFO is refused by its type instead of waiting for a
/// writer; it does not change reads of a regular file.
const FILE: OFlags = OFlags::RDONLY
    .union(OFlags::NONBLOCK)
    .union(OFlags::NOCTTY)
    .union(OFlags::CLOEXEC);

/// The value of the valid `key` under `root`.
pub(super) fn read(root: &Path, key: &str, layout: Layout) -> Result<String, PathFailure> {
    let dir = rustix::fs::open(root, DIRECTORY, Mode::empty())
        .map_err(|e| unavailable(&root.display().to_string(), e))?;
    if layout == Layout::Kubernetes && rustix::fs::readlinkat(&dir, "..data", Vec::new()).is_err() {
        return Err(PathFailure::Unavailable(format!(
            "{}: no `..data` link; `provider = kubernetes` is for a kubelet mount",
            root.display()
        )));
    }
    for _ in 0..MAX_TRIES {
        if let Some(file) = open_beneath(&dir, key)? {
            return read_checked(file, layout);
        }
    }
    Err(PathFailure::NotFound)
}

fn unavailable(what: &str, e: Errno) -> PathFailure {
    PathFailure::Unavailable(format!("{what}: {}", std::io::Error::from(e).kind()))
}

/// Opens `key` below `root`; `None` when a component is missing, which is also what a kubelet
/// `..data` swap in the middle of the walk looks like.
fn open_beneath(root: &OwnedFd, key: &str) -> Result<Option<File>, PathFailure> {
    // The directories entered below `root`: `..` goes back to the one held here and is never
    // looked up, so a directory moved elsewhere during the walk does not lead out.
    let mut entered: Vec<OwnedFd> = Vec::new();
    // The components still to walk, the next one last.
    let mut pending = vec![key.as_bytes().to_vec()];
    let mut links = 0;
    while let Some(name) = pending.pop() {
        match name.as_slice() {
            b"" | b"." => continue,
            b".." => {
                if entered.pop().is_none() {
                    return Err(PathFailure::Escapes);
                }
                continue;
            }
            _ => {}
        }
        let parent = entered.last().unwrap_or(root).as_fd();
        let is_last = pending.is_empty();
        let how = if is_last { FILE } else { DIRECTORY };
        let error = match rustix::fs::openat(
            parent,
            name.as_slice(),
            how | OFlags::NOFOLLOW,
            Mode::empty(),
        ) {
            Ok(fd) if is_last => return Ok(Some(File::from(fd))),
            Ok(fd) => {
                entered.push(fd);
                continue;
            }
            Err(Errno::NOENT) => return Ok(None),
            Err(e) => e,
        };
        // The error for a link differs between systems and flags; reading the link settles it.
        let target = match rustix::fs::readlinkat(parent, name.as_slice(), Vec::new()) {
            Ok(target) => target.into_bytes(),
            Err(Errno::NOENT) => return Ok(None),
            // A link at the open that is a file now: it was swapped, so walk again.
            Err(Errno::INVAL) if error == Errno::LOOP => return Ok(None),
            Err(_) => return Err(unavailable(key, error)),
        };
        links += 1;
        if links > MAX_LINKS {
            return Err(unavailable(key, Errno::LOOP));
        }
        if target.starts_with(b"/") {
            return Err(PathFailure::Escapes);
        }
        pending.extend(target.split(|b| *b == b'/').rev().map(<[u8]>::to_vec));
    }
    // The walk ended on a directory (a link to `.` or `x/`).
    Err(PathFailure::Mode("not a regular file".to_owned()))
}

/// Checks the opened file and reads it.
fn read_checked(file: File, layout: Layout) -> Result<String, PathFailure> {
    let failed = |e: std::io::Error| PathFailure::Unavailable(e.kind().to_string());
    check_mode(&file.metadata().map_err(failed)?, layout)?;
    let mut bytes = Vec::new();
    file.take(MAX_SECRET_FILE_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(failed)?;
    if bytes.len() > MAX_SECRET_FILE_BYTES {
        return Err(PathFailure::Content(format!(
            "longer than {MAX_SECRET_FILE_BYTES} bytes"
        )));
    }
    let mut text =
        String::from_utf8(bytes).map_err(|_| PathFailure::Content("not UTF-8".to_owned()))?;
    if text.ends_with('\n') {
        text.pop();
        if text.ends_with('\r') {
            text.pop();
        }
    }
    Ok(text)
}

fn check_mode(meta: &std::fs::Metadata, layout: Layout) -> Result<(), PathFailure> {
    use std::os::unix::fs::PermissionsExt;
    if !meta.is_file() {
        return Err(PathFailure::Mode("not a regular file".to_owned()));
    }
    let mode = meta.permissions().mode();
    match layout {
        Layout::File if mode & 0o077 != 0 => Err(PathFailure::Mode(
            "readable by group or others; make it mode 0600 or 0400".to_owned(),
        )),
        Layout::Kubernetes if mode & 0o027 != 0 => Err(PathFailure::Mode(
            "readable by others or writable by the group; set `defaultMode: 0440` on the volume"
                .to_owned(),
        )),
        _ => Ok(()),
    }
}
