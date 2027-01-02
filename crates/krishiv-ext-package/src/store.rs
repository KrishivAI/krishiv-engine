// SPDX-License-Identifier: Apache-2.0
//! The folder installed packages are kept in, each under the digest of its file.
//!
//! `<directory>/v1/wasm/<name>/<version>/<sha256>.kext`, with the signature bundle next to it as
//! `<sha256>.kext.sigstore.json`. The folder is not trusted: every load repeats every check.

use std::fs::{self, File};
use std::io::{ErrorKind, Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::process;
use std::sync::atomic::{AtomicU64, Ordering};

use crate::check::{CheckedPackage, Request, VerifyBundle, check};
use crate::digest::Digest;
use crate::error::{ExtensionError, Refusal};
use crate::manifest::{check_name, check_version, version_order};
use crate::trust::TrustPolicy;

/// The version of the folder layout.
const LAYOUT: &str = "v1";
const PACKAGE_SUFFIX: &str = ".kext";
const BUNDLE_SUFFIX: &str = ".kext.sigstore.json";
/// The most bytes a signature bundle may have.
pub const MAX_BUNDLE_BYTES: usize = 1 << 20;

/// The local store of installed extensions.
#[derive(Debug, Clone)]
pub struct Store {
    root: PathBuf,
}

/// One package in the store, by its place there. It is not checked: only [`Store::load`] says whether it may be used.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Installed {
    /// The extension's name.
    pub name: String,
    /// Its version.
    pub version: String,
    /// The digest the file was stored under.
    pub digest: Digest,
}

impl Store {
    /// The store below Krishiv's home folder. Nothing is created until the first install.
    #[must_use]
    pub fn new(home: &Path) -> Self {
        Self::at(&home.join("extensions"))
    }

    /// The store in a folder of its own.
    #[must_use]
    pub fn at(directory: &Path) -> Self {
        Self {
            root: directory.join(LAYOUT).join("wasm"),
        }
    }

    /// Checks a package and stores it. Installing the same file again is no error. Another file for an installed
    /// version is refused unless `force` is set, which then replaces it.
    ///
    /// # Errors
    /// [`ExtensionError::Invalid`] when a check refuses the package, [`ExtensionError::NotAvailable`] when it
    /// cannot be written.
    #[expect(
        clippy::too_many_arguments,
        reason = "the inputs of `check` and one switch; the SQL command that calls it will own them"
    )]
    pub fn install(
        &self,
        package: &[u8],
        bundle: Option<&[u8]>,
        request: Request<'_>,
        policy: &TrustPolicy,
        verifier: &dyn VerifyBundle,
        max_bytes: usize,
        force: bool,
    ) -> Result<CheckedPackage, ExtensionError> {
        let checked = check(package, bundle, request, policy, verifier, max_bytes)?;
        let (name, version) = (&checked.manifest().name, &checked.manifest().version);
        let digest = *checked.digest();
        if bundle.is_some_and(|bundle| bundle.len() > MAX_BUNDLE_BYTES) {
            let refusal = Refusal::Signature("the bundle is too large".into());
            return Err(ExtensionError::invalid(name, refusal));
        }
        let folder = self.folder(name, version)?;
        let cannot_store =
            |e| ExtensionError::not_available(name, format!("it cannot be stored: {e}"));
        // Held until the files are written: two installs of different files must not both pass the check below.
        let _lock = lock(&folder, version).map_err(cannot_store)?;
        let installed = installed(&folder).map_err(|e| unreadable(name, &e))?;
        let others: Vec<_> = installed.into_iter().filter(|d| *d != digest).collect();
        if let (Some(other), false) = (others.first(), force) {
            let refusal = Refusal::VersionTaken {
                version: version.clone(),
                installed: *other,
            };
            return Err(ExtensionError::invalid(name, refusal));
        }
        let stored = || -> std::io::Result<()> {
            fs::create_dir_all(&folder)?;
            // The package is written last: a package in the store always has its bundle.
            let bundle_path = folder.join(format!("{digest}{BUNDLE_SUFFIX}"));
            match bundle {
                Some(bundle) => write_whole(&folder, &bundle_path, bundle)?,
                None => remove(&bundle_path)?,
            }
            let package_path = folder.join(format!("{digest}{PACKAGE_SUFFIX}"));
            write_whole(&folder, &package_path, package)?;
            for other in &others {
                remove(&folder.join(format!("{other}{PACKAGE_SUFFIX}")))?;
                remove(&folder.join(format!("{other}{BUNDLE_SUFFIX}")))?;
            }
            Ok(())
        };
        stored().map_err(cannot_store)?;
        Ok(checked)
    }

    /// Reads an installed extension and repeats every check, with the policy of now: a publisher that was removed
    /// from the allow list, or a file that was blocked, no longer loads.
    ///
    /// # Errors
    /// [`ExtensionError::NotAvailable`] when it is not installed or cannot be read, [`ExtensionError::Invalid`]
    /// when a check refuses it.
    pub fn load(
        &self,
        name: &str,
        version: &str,
        policy: &TrustPolicy,
        verifier: &dyn VerifyBundle,
        max_bytes: usize,
    ) -> Result<CheckedPackage, ExtensionError> {
        let folder = self.folder(name, version)?;
        // A forced install replaces these files: read them under its lock. Best effort, so that a read-only
        // store still loads, and nothing is created for a name that is not installed.
        let _lock = folder
            .is_dir()
            .then(|| lock(&folder, version).ok())
            .flatten();
        let expected = match installed(&folder)
            .map_err(|e| unreadable(name, &e))?
            .as_slice()
        {
            [digest] => *digest,
            [] => {
                let reason = format!("version {version} is not installed");
                return Err(ExtensionError::not_available(name, reason));
            }
            _ => {
                let reason =
                    format!("version {version} is stored more than once; install it again");
                return Err(ExtensionError::not_available(name, reason));
            }
        };
        let read = |suffix: &str, limit: usize| {
            read_limited(&folder.join(format!("{expected}{suffix}")), limit)
                .map_err(|e| unreadable(name, &e))
        };
        let package = read(PACKAGE_SUFFIX, max_bytes)?.ok_or_else(|| {
            ExtensionError::not_available(name, format!("version {version} is not installed"))
        })?;
        let found = Digest::of(&package);
        // A file over the limit was cut off while reading; `check` reports its size.
        if package.len() <= max_bytes && found != expected {
            let refusal = Refusal::StoredFileChanged { expected, found };
            return Err(ExtensionError::invalid(name, refusal));
        }
        let bundle = read(BUNDLE_SUFFIX, MAX_BUNDLE_BYTES)?;
        let request = Request {
            shown: name,
            name: Some(name),
            version: Some(version),
        };
        check(
            &package,
            bundle.as_deref(),
            request,
            policy,
            verifier,
            max_bytes,
        )
    }

    /// The newest installed version of an extension, in the order of semantic versioning. Nothing is checked here;
    /// [`Store::load`] does that, and does not fall back to an older version when it refuses this one.
    ///
    /// # Errors
    /// [`ExtensionError::NotAvailable`] when no version is installed or the store cannot be read.
    pub fn newest(&self, name: &str) -> Result<String, ExtensionError> {
        check_name(name).map_err(|reason| ExtensionError::not_available(name, reason))?;
        let folder = self.root.join(name);
        let found = || -> std::io::Result<Option<String>> {
            let mut versions = folders(&folder, check_version)?;
            versions.sort_by_cached_key(|version| version_order(version));
            for version in versions.into_iter().rev() {
                if !installed(&folder.join(&version))?.is_empty() {
                    return Ok(Some(version));
                }
            }
            Ok(None)
        };
        found()
            .map_err(|e| unreadable(name, &e))?
            .ok_or_else(|| ExtensionError::not_available(name, "it is not installed"))
    }

    /// The packages in the store, sorted by name and version (as text). Anything else in the folder is left out.
    ///
    /// # Errors
    /// [`ExtensionError::NotAvailable`] when the store cannot be read.
    pub fn list(&self) -> Result<Vec<Installed>, ExtensionError> {
        let listed = || -> std::io::Result<Vec<Installed>> {
            let mut packages = Vec::new();
            for name in folders(&self.root, check_name)? {
                let folder = self.root.join(&name);
                for version in folders(&folder, check_version)? {
                    for digest in installed(&folder.join(&version))? {
                        packages.push(Installed {
                            name: name.clone(),
                            version: version.clone(),
                            digest,
                        });
                    }
                }
            }
            Ok(packages)
        };
        let mut packages = listed().map_err(|e| unreadable(&self.root.to_string_lossy(), &e))?;
        packages.sort_unstable();
        Ok(packages)
    }

    /// The folder of a version. Name and version are checked first, since they become parts of the path.
    fn folder(&self, name: &str, version: &str) -> Result<PathBuf, ExtensionError> {
        check_name(name)
            .and_then(|()| check_version(version))
            .map_err(|reason| ExtensionError::not_available(name, reason))?;
        Ok(self.root.join(name).join(version))
    }
}

/// Reads the package file at `package` and, when there is one, its signature bundle at `bundle`. Neither is
/// checked here; [`Store::install`] does that. `shown` names the package in errors.
///
/// Reading stops one byte after `max_bytes`, so that the check refuses a larger file without it being read whole.
///
/// # Errors
/// [`ExtensionError::NotAvailable`] when there is no such package file or one of the files cannot be read.
///
/// The paths are the ones the caller authorized, with every link already resolved: on Linux a link met while
/// opening them was put there since, and is refused.
pub fn read_files(
    shown: &str,
    package: &Path,
    bundle: &Path,
    max_bytes: usize,
) -> Result<(Vec<u8>, Option<Vec<u8>>), ExtensionError> {
    let read = |path: &Path, limit: usize| match open_no_links(path) {
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        file => file
            .and_then(|file| read_open(file, limit))
            .map(Some)
            .map_err(|e| ExtensionError::not_available(shown, e.to_string())),
    };
    let found = read(package, max_bytes)?
        .ok_or_else(|| ExtensionError::not_available(shown, "there is no such file"))?;
    Ok((found, read(bundle, MAX_BUNDLE_BYTES)?))
}

fn unreadable(name: &str, e: &std::io::Error) -> ExtensionError {
    ExtensionError::not_available(name, format!("the extension store cannot be read: {e}"))
}

/// The names of the folders in a folder that pass `valid`; none when it does not exist.
fn folders(
    folder: &Path,
    valid: impl Fn(&str) -> Result<(), String>,
) -> std::io::Result<Vec<String>> {
    let entries = match fs::read_dir(folder) {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        entries => entries?,
    };
    let mut names = Vec::new();
    for entry in entries {
        let entry = entry?;
        if let Ok(name) = entry.file_name().into_string()
            && valid(&name).is_ok()
            && entry.path().is_dir()
        {
            names.push(name);
        }
    }
    Ok(names)
}

/// Locks a version against other installs, in this process or another, until the returned file is dropped. The lock
/// file is next to the version's folder and stays there.
fn lock(folder: &Path, version: &str) -> std::io::Result<File> {
    let parent = folder.parent().ok_or(ErrorKind::NotFound)?;
    fs::create_dir_all(parent)?;
    let file = File::options()
        .write(true)
        .create(true)
        .truncate(false)
        .open(parent.join(format!("{version}.lock")))?;
    file.lock()?;
    Ok(file)
}

/// The digests of the packages in a version's folder.
fn installed(folder: &Path) -> std::io::Result<Vec<Digest>> {
    let entries = match fs::read_dir(folder) {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        entries => entries?,
    };
    let mut digests = Vec::new();
    for entry in entries {
        let name = entry?.file_name();
        let digest = name
            .to_str()
            .and_then(|name| name.strip_suffix(PACKAGE_SUFFIX))
            .and_then(|stem| stem.parse::<Digest>().ok());
        digests.extend(digest);
    }
    digests.sort_unstable();
    Ok(digests)
}

/// Opens `path` for reading without following a link anywhere in it (Linux 5.6 or later; older kernels are
/// refused). Opening a named pipe does not wait for its writer.
#[cfg(target_os = "linux")]
fn open_no_links(path: &Path) -> std::io::Result<File> {
    use rustix::fs::{CWD, Mode, OFlags, ResolveFlags, openat2};
    let flags = OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC | OFlags::NOCTTY;
    let resolve = ResolveFlags::NO_SYMLINKS | ResolveFlags::NO_MAGICLINKS;
    Ok(File::from(openat2(
        CWD,
        path,
        flags,
        Mode::empty(),
        resolve,
    )?))
}

/// Opens `path` for reading without following a link anywhere in it: each component is opened from its parent's
/// handle. Opening a named pipe does not wait for its writer. Linux does this in one `openat2` call.
#[cfg(all(unix, any(test, not(target_os = "linux"))))]
pub(crate) fn open_walking(path: &Path) -> std::io::Result<File> {
    use rustix::fs::{CWD, Mode, OFlags, openat};
    let step = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    let last = step | OFlags::NONBLOCK | OFlags::NOCTTY;
    let mut components = path.components().peekable();
    let mut parent: Option<std::os::fd::OwnedFd> = None;
    while let Some(component) = components.next() {
        let flags = if components.peek().is_none() {
            last
        } else {
            step | OFlags::DIRECTORY
        };
        let name = component.as_os_str();
        let opened = match &parent {
            Some(dir) => openat(dir, name, flags, Mode::empty()),
            None => openat(CWD, name, flags, Mode::empty()),
        };
        parent = Some(opened?);
    }
    parent
        .map(File::from)
        .ok_or_else(|| std::io::Error::from(ErrorKind::NotFound))
}

#[cfg(all(unix, not(target_os = "linux")))]
fn open_no_links(path: &Path) -> std::io::Result<File> {
    open_walking(path)
}

/// Opens `path` for reading once no component of it is a link. A link put there between the check and the open
/// is followed.
#[cfg(not(unix))]
fn open_no_links(path: &Path) -> std::io::Result<File> {
    for part in path.ancestors().filter(|part| part.parent().is_some()) {
        if fs::symlink_metadata(part)?.file_type().is_symlink() {
            return Err(std::io::Error::other("it is reached through a link"));
        }
    }
    File::open(path)
}

/// At most `limit` bytes of an open regular file and one more, so that the caller sees that a file is too large
/// without reading it all. The type is checked on the open handle: the path can name another file by now.
fn read_open(file: File, limit: usize) -> std::io::Result<Vec<u8>> {
    if !file.metadata()?.is_file() {
        return Err(std::io::Error::other("it is not a file"));
    }
    let mut bytes = Vec::new();
    let limit = u64::try_from(limit).unwrap_or(u64::MAX).saturating_add(1);
    file.take(limit).read_to_end(&mut bytes)?;
    Ok(bytes)
}

/// [`read_open`] of a file of the store, whose path may run through links; `None` when there is none.
fn read_limited(path: &Path, limit: usize) -> std::io::Result<Option<Vec<u8>>> {
    #[cfg(unix)]
    let opened = {
        use rustix::fs::{Mode, OFlags, open};
        let flags = OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC | OFlags::NOCTTY;
        open(path, flags, Mode::empty())
            .map(File::from)
            .map_err(std::io::Error::from)
    };
    #[cfg(not(unix))]
    let opened = File::open(path);
    match opened {
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(None),
        file => read_open(file?, limit).map(Some),
    }
}

/// Writes a file under a temporary name and renames it, so that no reader sees half of it.
fn write_whole(folder: &Path, path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    let number = NEXT.fetch_add(1, Ordering::Relaxed);
    let temporary = folder.join(format!(".{}-{number}.tmp", process::id()));
    let written = File::create_new(&temporary)
        .and_then(|mut file| {
            file.write_all(bytes)?;
            file.sync_all()
        })
        .and_then(|()| fs::rename(&temporary, path));
    if written.is_err() {
        // The first error is the one to report.
        let _ = fs::remove_file(&temporary);
    }
    written
}

fn remove(path: &Path) -> std::io::Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() == ErrorKind::NotFound => Ok(()),
        removed => removed,
    }
}
