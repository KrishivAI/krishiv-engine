// SPDX-License-Identifier: Apache-2.0
//! Reloads the server's TLS certificate, key and client CA when their files change (feature `server`).
//!
//! Every [`CHECK_EVERY`] the files are looked at, not read: the file a path leads to (symbolic links
//! followed, so the `..data` swap of a mounted Kubernetes Secret is seen), its size and its times.
//! A difference from the last good load loads them all again. Files that do not load, such as a new
//! certificate beside a key not written yet, leave the old ones serving and are tried again at the next
//! check; the same failure of the same files is reported once.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use krishiv_session::auth::{MtlsConfig, ServerTls, TlsConfig};

/// How often the files are looked at. The kubelet updates a mounted Secret about once a minute.
const CHECK_EVERY: Duration = Duration::from_secs(10);

/// What tells one state of a file from another without reading it. On Unix: device, inode, size, mode (a
/// `chmod` that makes a key acceptable), and the times of the last change to the contents and to the inode.
#[cfg(unix)]
type FileState = (u64, u64, u64, u32, (i64, i64), (i64, i64));
#[cfg(not(unix))]
type FileState = (u64, Option<std::time::SystemTime>);

/// The state of the file `path` leads to; `None` when there is none.
fn state(path: &Path) -> Option<FileState> {
    let meta = std::fs::metadata(path).ok()?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt as _;
        Some((
            meta.dev(),
            meta.ino(),
            meta.size(),
            meta.mode(),
            (meta.mtime(), meta.mtime_nsec()),
            (meta.ctime(), meta.ctime_nsec()),
        ))
    }
    #[cfg(not(unix))]
    {
        Some((meta.len(), meta.modified().ok()))
    }
}

/// What one check found.
#[derive(Debug, PartialEq, Eq)]
enum Check {
    /// Nothing to say: no change, or the failure already reported.
    Quiet,
    /// The changed files were loaded.
    Reloaded,
    /// The changed files did not load.
    Failed(String),
}

/// One watch, shared by the file check and the SIGHUP handler, so a load by either is known to both.
pub(crate) type SharedWatch = Arc<Mutex<TlsWatch>>;

/// The TLS files and their state at the last good load.
#[derive(Debug)]
pub(crate) struct TlsWatch {
    files: Vec<PathBuf>,
    loaded: Vec<Option<FileState>>,
    /// The last failure told, and the files it was about.
    reported: Option<(Vec<Option<FileState>>, String)>,
}

impl TlsWatch {
    /// The files of `tls`, and the client CA of `mtls`, as they are now. Call it before they are first
    /// loaded, so a change during that load is seen.
    pub(crate) fn before_load(tls: &TlsConfig, mtls: &MtlsConfig) -> Self {
        let files = tls.cert_file.iter().chain(&tls.key_file);
        Self::of(files.chain(&mtls.client_ca).cloned().collect())
    }

    fn of(files: Vec<PathBuf>) -> Self {
        let loaded = files.iter().map(|f| state(f)).collect();
        Self {
            files,
            loaded,
            reported: None,
        }
    }

    /// Calls `load` whether or not the files changed (SIGHUP), and records what it loaded.
    pub(crate) fn load_now<E>(&mut self, load: impl FnOnce() -> Result<(), E>) -> Result<(), E> {
        // Taken before the load, as in `check`.
        let now: Vec<_> = self.files.iter().map(|f| state(f)).collect();
        load()?;
        self.loaded = now;
        self.reported = None;
        Ok(())
    }

    /// Calls `load` if the files are not as they were at the last good load.
    fn check<E: ToString>(&mut self, load: impl FnOnce() -> Result<(), E>) -> Check {
        // Taken before the load: a change during it differs from this at the next check.
        let now: Vec<_> = self.files.iter().map(|f| state(f)).collect();
        if now == self.loaded {
            self.reported = None;
            return Check::Quiet;
        }
        match load() {
            Ok(()) => {
                self.loaded = now;
                self.reported = None;
                Check::Reloaded
            }
            Err(e) => {
                let failure = (now, e.to_string());
                if self.reported.as_ref() == Some(&failure) {
                    return Check::Quiet;
                }
                let e = failure.1.clone();
                self.reported = Some(failure);
                Check::Failed(e)
            }
        }
    }

    /// Checks the files every [`CHECK_EVERY`] and reloads `tls` when they changed, until aborted.
    #[expect(clippy::print_stderr, reason = "CLI binary: stderr is its interface")]
    pub(crate) async fn run(watch: SharedWatch, tls: ServerTls) {
        loop {
            tokio::time::sleep(CHECK_EVERY).await;
            let (watch, tls) = (Arc::clone(&watch), tls.clone());
            let checked = tokio::task::spawn_blocking(move || {
                let mut watch = watch.lock().unwrap_or_else(PoisonError::into_inner);
                watch.check(|| tls.reload())
            })
            .await;
            let found = match checked {
                Ok(found) => found,
                Err(e) => {
                    eprintln!("krishiv server: the TLS file watch stopped: {e}");
                    return;
                }
            };
            match found {
                Check::Quiet => {}
                Check::Reloaded => {
                    eprintln!("krishiv server: the TLS files changed and were reloaded");
                }
                Check::Failed(e) => eprintln!(
                    "krishiv server: the TLS files changed but do not load, the old files stay in use: {e}"
                ),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok() -> Result<(), String> {
        Ok(())
    }

    fn not_called() -> Result<(), String> {
        panic!("unchanged files were loaded")
    }

    /// Two files holding `a` and `b`, and a watch on them.
    fn pair(dir: &Path) -> (PathBuf, PathBuf, TlsWatch) {
        let (cert, key) = (dir.join("tls.crt"), dir.join("tls.key"));
        std::fs::write(&cert, "a").unwrap();
        std::fs::write(&key, "b").unwrap();
        let watch = TlsWatch::of(vec![cert.clone(), key.clone()]);
        (cert, key, watch)
    }

    #[test]
    fn a_change_loads_once() {
        let dir = tempfile::tempdir().unwrap();
        let (cert, _, mut watch) = pair(dir.path());
        assert_eq!(watch.check(not_called), Check::Quiet);
        std::fs::write(&cert, "longer").unwrap();
        assert_eq!(watch.check(ok), Check::Reloaded);
        assert_eq!(watch.check(not_called), Check::Quiet);
    }

    #[test]
    fn a_load_on_demand_is_recorded_only_if_it_works() {
        let dir = tempfile::tempdir().unwrap();
        let (cert, _, mut watch) = pair(dir.path());
        std::fs::write(&cert, "longer").unwrap();
        assert!(watch.load_now(|| Err("mismatch")).is_err());
        assert_eq!(watch.check(ok), Check::Reloaded);
        std::fs::write(&cert, "longer again").unwrap();
        assert_eq!(watch.load_now(ok), Ok(()));
        assert_eq!(watch.check(not_called), Check::Quiet);
    }

    #[test]
    fn a_failed_load_is_tried_again_and_reported_once() {
        let dir = tempfile::tempdir().unwrap();
        let (cert, key, mut watch) = pair(dir.path());
        std::fs::write(&cert, "longer").unwrap();
        let mismatch = || Err("mismatch".to_owned());
        assert_eq!(watch.check(mismatch), Check::Failed("mismatch".to_owned()));
        assert_eq!(watch.check(mismatch), Check::Quiet);
        std::fs::write(&cert, "changed, and wrong again").unwrap();
        assert_eq!(watch.check(mismatch), Check::Failed("mismatch".to_owned()));
        std::fs::remove_file(&key).unwrap();
        let missing = || Err("missing".to_owned());
        assert_eq!(watch.check(missing), Check::Failed("missing".to_owned()));
        // Loads with no further change to the files: the failure was not taken for a load.
        assert_eq!(watch.check(ok), Check::Reloaded);
    }

    #[test]
    fn a_change_during_the_load_is_loaded_next() {
        let dir = tempfile::tempdir().unwrap();
        let (cert, key, mut watch) = pair(dir.path());
        std::fs::write(&cert, "longer").unwrap();
        let during = || std::fs::write(&key, "longer");
        assert_eq!(watch.check(during), Check::Reloaded);
        assert_eq!(watch.check(ok), Check::Reloaded);
    }

    /// `ServerTls::reload` also reads the client CA, so a rotated CA must be seen.
    #[test]
    fn a_new_client_ca_is_a_change() {
        let dir = tempfile::tempdir().unwrap();
        let (cert, key, _) = pair(dir.path());
        let ca = dir.path().join("ca.crt");
        std::fs::write(&ca, "c").unwrap();
        let mut tls = TlsConfig::default();
        tls.cert_file = Some(cert);
        tls.key_file = Some(key);
        let mut mtls = MtlsConfig::default();
        mtls.client_ca = Some(ca.clone());
        let mut watch = TlsWatch::before_load(&tls, &mtls);
        assert_eq!(watch.check(not_called), Check::Quiet);
        std::fs::write(&ca, "longer").unwrap();
        assert_eq!(watch.check(ok), Check::Reloaded);
    }

    #[cfg(unix)]
    #[test]
    fn a_chmod_is_a_change() {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().unwrap();
        let (_, key, mut watch) = pair(dir.path());
        std::fs::set_permissions(&key, std::fs::Permissions::from_mode(0o400)).unwrap();
        assert_eq!(watch.check(ok), Check::Reloaded);
    }
}
