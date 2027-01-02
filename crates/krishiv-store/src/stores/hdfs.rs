// SPDX-License-Identifier: Apache-2.0
//! `hdfs://` through `hdfs-native`, behind our own [`ObjectStore`] (feature `hdfs`).
//!
//! Embedded sessions only: the client opens its own TCP connections, to addresses the namenode
//! names, and offers no hook to check them. A registry refuses `hdfs://` unless its owner calls
//! [`StoreRegistry::with_local_hdfs`](super::StoreRegistry::with_local_hdfs), and refuses it anyway
//! when its HTTP clients enforce an egress policy.
//!
//! # Settings
//!
//! | Key | Meaning |
//! |---|---|
//! | `fs.hdfs.conf.dir` | directory with `core-site.xml` and `hdfs-site.xml` (a Krishiv key) |
//! | `fs.hdfs.user` | the HDFS user (a Krishiv key; default: the operating-system user); with Kerberos, a user to impersonate |
//! | `fs.hdfs.kerberos.principal`, `.keytab`, `.cache` | the Kerberos login (Krishiv keys) |
//! | `dfs.*`, `hadoop.*`, `ipc.*`, `fs.permissions.umask-mode` | Hadoop client settings of the session; they win over the files |
//!
//! `HADOOP_CONF_DIR`, `HADOOP_HOME`, `HADOOP_USER_NAME` and `HADOOP_PROXY_USER` are not read. The
//! client still reads `HADOOP_TOKEN_FILE_LOCATION`, which it offers no way to turn off.
//! Authentication is `simple` unless the session itself says otherwise: see "Kerberos".
//!
//! # Kerberos
//!
//! With `hadoop.security.authentication = kerberos` in the session, the client loads the system's
//! `libgssapi_krb5` at run time; nothing is linked or shipped, and a missing library is an error
//! that says so. The library reads `krb5.conf` and talks to the KDC itself. Three defaults of the
//! client are closed here: it would trust any service of the realm as the namenode when none is
//! named, a site file could allow an unauthenticated connection, and `HADOOP_PROXY_USER` would
//! impersonate a user nobody asked for.
//!
//! # Writes
//!
//! A file is written under a temporary name in its own directory and renamed, so a reader never
//! sees half a file. `PutMode::Create` is a rename that does not overwrite, which the namenode
//! decides atomically. `PutMode::Update` is refused: HDFS has no compare-and-swap.
//! Listings leave the temporary names out.

use std::collections::BTreeMap;
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, BoxStream};
use futures::{FutureExt, StreamExt, TryStreamExt};
use hadoop_native::HadoopError;
use hadoop_native::security::gssapi::SpnegoSession;
use hadoop_native::security::{ClientAuth, KerberosCredentials};
use hdfs_native::{Client, ClientBuilder, HdfsError, WriteOptions};
use krishiv_common::secret::OptionValue;
use object_store::path::Path;
use object_store::{
    Attributes, CopyMode, CopyOptions, Error, GetOptions, GetResult, GetResultPayload, ListResult,
    MultipartUpload, ObjectMeta, ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload,
    PutResult, RenameOptions, RenameTargetMode, Result, UploadPart,
};
use tokio::sync::{OnceCell, mpsc, oneshot};

use super::{ParsedUrl, invalid_option, plain_session_value, scope_nonce, text};
use crate::error::unsupported;
use crate::{SharedHttpClients, StoreSettings};

/// `fs.hdfs.conf.dir`: the directory of the Hadoop client's XML files.
pub const HDFS_CONF_DIR: &str = "fs.hdfs.conf.dir";
/// `fs.hdfs.user`: the user HDFS sees.
pub const HDFS_USER: &str = "fs.hdfs.user";
/// `fs.hdfs.kerberos.principal`: who logs in, `name@REALM`.
pub const HDFS_KERBEROS_PRINCIPAL: &str = "fs.hdfs.kerberos.principal";
/// `fs.hdfs.kerberos.keytab`: the file with its key.
pub const HDFS_KERBEROS_KEYTAB: &str = "fs.hdfs.kerberos.keytab";
/// `fs.hdfs.kerberos.cache`: the credential cache with its ticket, such as `FILE:/run/krb5cc`.
pub const HDFS_KERBEROS_CACHE: &str = "fs.hdfs.kerberos.cache";
/// The refusal outside an embedded session.
pub(super) const EMBEDDED_ONLY: &str = "hdfs paths outside an embedded session (the HDFS client's \
     connections cannot be checked against a server's egress policy)";
const AUTHENTICATION: &str = "hadoop.security.authentication";
const UMASK: &str = "fs.permissions.umask-mode";
/// Which services may be the namenode, when `dfs.namenode.kerberos.principal` does not name it.
const NAMENODE_PATTERN: &str = "dfs.namenode.kerberos.principal.pattern";
const FALLBACK: &str = "ipc.client.fallback-to-simple-auth-allowed";
const PROXY_USER_VARIABLE: &str = "HADOOP_PROXY_USER";
/// A directory that holds no configuration on any system. The client falls back to
/// `HADOOP_CONF_DIR` and `HADOOP_HOME` when it is given none.
const NO_CONF_DIR: &str = "/dev/null";
const TEMP_PREFIX: &str = ".krishiv-";
const TEMP_SUFFIX: &str = ".tmp";
/// Deletes in flight at once.
const DELETES: usize = 16;

/// Whether `key` is a Hadoop client setting outside `fs.*`, which `hdfs://` stores also read.
pub(super) fn is_client_setting(key: &str) -> bool {
    let lower = key.to_ascii_lowercase();
    ["dfs.", "hadoop.", "ipc."]
        .iter()
        .any(|prefix| lower.starts_with(prefix))
}

/// The store of `url`'s namenode or name service. Nothing connects before the first request.
pub(super) fn hdfs_store(
    config: &dyn StoreSettings,
    options: &BTreeMap<String, OptionValue>,
    url: &ParsedUrl,
    clients: Option<&SharedHttpClients>,
) -> crate::Result<Arc<dyn ObjectStore>> {
    if clients.is_some_and(SharedHttpClients::enforces_egress) {
        return Err(unsupported(EMBEDDED_ONLY));
    }
    let mut settings = BTreeMap::new();
    for key in config.keys() {
        if !is_client_setting(&key) {
            continue;
        }
        if let Some(value) = plain_session_value(config, &key)? {
            settings.insert(key, value);
        }
    }
    if let Some(umask) = text(config, options, UMASK)? {
        settings.insert(UMASK.to_owned(), umask);
    }
    let login = kerberos_login(config, options, &mut settings)?;
    let user = match text(config, options, HDFS_USER)? {
        Some(user) => Some(user),
        None if login.is_some() => {
            refuse_proxy_user(std::env::var_os(PROXY_USER_VARIABLE).is_some())?;
            None
        }
        None => Some(whoami::username().map_err(|e| {
            invalid_option(
                HDFS_USER,
                &format!("the operating-system user is unknown ({e}); set this key"),
            )
        })?),
    };
    Ok(Arc::new(HdfsStore {
        inner: Arc::new(Inner {
            url: format!("hdfs://{}", url.bucket),
            conf_dir: text(config, options, HDFS_CONF_DIR)?,
            user,
            settings,
            login,
            client: OnceCell::new(),
        }),
    }))
}

/// Who logs in with Kerberos, `None` for simple authentication, and the client `settings` that go
/// with it.
fn kerberos_login(
    config: &dyn StoreSettings,
    options: &BTreeMap<String, OptionValue>,
    settings: &mut BTreeMap<String, String>,
) -> crate::Result<Option<KerberosCredentials>> {
    let asked = settings
        .iter()
        .find(|(key, _)| key.eq_ignore_ascii_case(AUTHENTICATION))
        .map_or_else(
            || "simple".to_owned(),
            |(_, v)| v.trim().to_ascii_lowercase(),
        );
    if !matches!(asked.as_str(), "simple" | "kerberos") {
        return Err(unsupported(format!(
            "hdfs paths with {AUTHENTICATION} other than simple and kerberos"
        )));
    }
    let principal = text(config, options, HDFS_KERBEROS_PRINCIPAL)?;
    let keytab = text(config, options, HDFS_KERBEROS_KEYTAB)?;
    let cache = text(config, options, HDFS_KERBEROS_CACHE)?;
    // Set even when absent: it wins over the files, so a site file alone never makes the client
    // load the system's Kerberos library. A Kerberos cluster then answers with its own refusal.
    settings.retain(|key, _| !key.eq_ignore_ascii_case(AUTHENTICATION));
    settings.insert(AUTHENTICATION.to_owned(), asked.clone());
    if asked == "simple" {
        // Else a user who set a login would connect without one.
        for (key, value) in [
            (HDFS_KERBEROS_PRINCIPAL, principal),
            (HDFS_KERBEROS_KEYTAB, keytab),
            (HDFS_KERBEROS_CACHE, cache),
        ] {
            if value.is_some() {
                return Err(invalid_option(
                    key,
                    &format!("it needs {AUTHENTICATION} = kerberos in the session"),
                )
                .into());
            }
        }
        return Ok(None);
    }
    let Some(principal) = principal else {
        return Err(invalid_option(
            HDFS_KERBEROS_PRINCIPAL,
            &format!("{AUTHENTICATION} = kerberos needs this key"),
        )
        .into());
    };
    // Exact names from here on, as the client reads them: another spelling must not count as set.
    // Without a pattern the client takes only the principal that is configured, and else refuses.
    settings.entry(NAMENODE_PATTERN.to_owned()).or_default();
    settings
        .entry(FALLBACK.to_owned())
        .or_insert_with(|| "false".to_owned());
    Ok(Some(KerberosCredentials {
        principal: Some(principal),
        keytab,
        cache,
    }))
}

/// The client would impersonate the user of this variable, which is not one of our settings.
fn refuse_proxy_user(is_set: bool) -> crate::Result<()> {
    if !is_set {
        return Ok(());
    }
    Err(invalid_option(
        HDFS_USER,
        &format!(
            "{PROXY_USER_VARIABLE} is set, and is not read; set this key to impersonate a user, or unset the variable"
        ),
    )
    .into())
}

/// Checks that the system's Kerberos library is there and takes `login`. The client itself only
/// logs why it cannot, and then reports that no mechanism fits.
async fn check_login(login: KerberosCredentials) -> Result<()> {
    let checked = tokio::task::spawn_blocking(move || {
        let login = KerberosCredentials::new(login.principal, login.keytab, login.cache)?;
        // Takes the credentials and is dropped: the name of the service is not used.
        SpnegoSession::with_auth("hdfs", "localhost", login.map(ClientAuth::new)).map(drop)
    })
    .await
    .map_err(generic)?;
    checked.map_err(|e| generic(login_failure(&e)))
}

fn login_failure(error: &HadoopError) -> String {
    match error {
        // The client's own words for it (`libgssapi`, hadoop-native 0.2.0).
        HadoopError::OperationFailed(why) if why.starts_with("Failed to load libgssapi") => {
            "Kerberos needs the system library libgssapi_krb5, which cannot be loaded. Install it: \
             package libgssapi-krb5-2 on Debian and Ubuntu, krb5-libs on Fedora and Red Hat, krb5 \
             on macOS (Homebrew)"
                .to_owned()
        }
        other => format!("the Kerberos login for HDFS cannot start: {other}"),
    }
}

/// One namenode or name service.
#[derive(Clone)]
struct HdfsStore {
    inner: Arc<Inner>,
}

struct Inner {
    url: String,
    conf_dir: Option<String>,
    /// `None`: the user of the Kerberos login.
    user: Option<String>,
    settings: BTreeMap<String, String>,
    login: Option<KerberosCredentials>,
    /// Built by the first request: the client keeps the handle of the runtime it is built in,
    /// and outside of one it would start its own.
    client: OnceCell<Client>,
}

// Neither the settings nor the client's derived `Debug`, which prints its whole configuration.
impl fmt::Debug for HdfsStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HdfsStore")
            .field("url", &self.inner.url)
            .finish_non_exhaustive()
    }
}

impl fmt::Display for HdfsStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "HdfsStore({})", self.inner.url)
    }
}

fn generic(source: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> Error {
    Error::Generic {
        store: "HDFS",
        source: source.into(),
    }
}

fn failed(path: &str, error: HdfsError) -> Error {
    let path = path.to_owned();
    match error {
        HdfsError::FileNotFound(_) => Error::NotFound {
            path,
            source: error.into(),
        },
        HdfsError::AlreadyExists(_) => Error::AlreadyExists {
            path,
            source: error.into(),
        },
        HdfsError::PermissionDenied(_) => Error::PermissionDenied {
            path,
            source: error.into(),
        },
        _ => generic(error),
    }
}

fn not_found(path: &str, why: &'static str) -> Error {
    Error::NotFound {
        path: path.to_owned(),
        source: why.into(),
    }
}

fn absolute(path: &Path) -> String {
    format!("/{path}")
}

/// The directory of `path` (an absolute one), without a trailing slash: empty for the root.
fn parent(path: &str) -> &str {
    path.rsplit_once('/').map_or("", |(dir, _)| dir)
}

fn temporary_beside(path: &str) -> String {
    let dir = parent(path);
    format!("{dir}/{TEMP_PREFIX}{}{TEMP_SUFFIX}", scope_nonce())
}

fn is_temporary(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or_default();
    name.starts_with(TEMP_PREFIX) && name.ends_with(TEMP_SUFFIX)
}

fn object_meta(location: Path, size: u64, modified_ms: u64) -> Result<ObjectMeta> {
    let last_modified = i64::try_from(modified_ms)
        .ok()
        .and_then(chrono::DateTime::from_timestamp_millis)
        .ok_or_else(|| generic(format!("modification time {modified_ms} out of range")))?;
    Ok(ObjectMeta {
        location,
        last_modified,
        size,
        e_tag: Some(e_tag(size, modified_ms)),
        version: None,
    })
}

/// HDFS files have no version; a rewritten file differs in modification time or length.
fn e_tag(size: u64, modified_ms: u64) -> String {
    format!("{modified_ms:x}-{size:x}")
}

/// `inner`, which must deliver exactly `expected` bytes: a short read is an error, never a
/// short file.
fn exactly(
    inner: BoxStream<'static, Result<Bytes>>,
    expected: u64,
) -> BoxStream<'static, Result<Bytes>> {
    stream::try_unfold((inner, expected), |(mut inner, left)| async move {
        match inner.try_next().await? {
            Some(chunk) => match left.checked_sub(chunk.len() as u64) {
                Some(left) => Ok(Some((chunk, (inner, left)))),
                None => Err(generic("a read returned more bytes than were asked for")),
            },
            None if left == 0 => Ok(None),
            None => Err(generic(format!("a read ended {left} bytes early"))),
        }
    })
    .boxed()
}

/// Attributes (content type and the like) have no place in HDFS.
fn refuse_attributes(attributes: &Attributes, operation: &str) -> Result<()> {
    if attributes.is_empty() {
        return Ok(());
    }
    Err(Error::NotImplemented {
        operation: format!("{operation} with attributes"),
        implementer: "HdfsStore".to_owned(),
    })
}

/// Removes the temporary file of a write that was dropped before it ended.
struct DiscardOnDrop {
    store: HdfsStore,
    temp: Option<String>,
}

impl Drop for DiscardOnDrop {
    fn drop(&mut self) {
        let (Some(temp), Ok(runtime)) = (self.temp.take(), tokio::runtime::Handle::try_current())
        else {
            return;
        };
        let store = self.store.clone();
        runtime.spawn(async move { store.discard(&temp).await });
    }
}

/// What identifies a finished temporary file after its rename, which keeps both.
#[derive(Clone, Copy, PartialEq, Eq)]
struct Written {
    size: u64,
    modified_ms: u64,
}

impl HdfsStore {
    async fn client(&self) -> Result<&Client> {
        let inner = &self.inner;
        inner
            .client
            .get_or_try_init(|| async {
                let mut builder = ClientBuilder::new()
                    .with_url(&inner.url)
                    .with_config_dir(inner.conf_dir.as_deref().unwrap_or(NO_CONF_DIR))
                    .with_config(inner.settings.clone());
                if let Some(user) = &inner.user {
                    builder = builder.with_user(user);
                }
                if let Some(login) = &inner.login {
                    check_login(login.clone()).await?;
                    if let Some(principal) = &login.principal {
                        builder = builder.with_kerberos_principal(principal);
                    }
                    if let Some(keytab) = &login.keytab {
                        builder = builder.with_kerberos_keytab(keytab);
                    }
                    if let Some(cache) = &login.cache {
                        builder = builder.with_kerberos_cache(cache);
                    }
                }
                builder.build_async().await.map_err(generic)
            })
            .await
    }

    async fn stat(&self, path: &str) -> Result<Written, HdfsError> {
        let client = self
            .client()
            .await
            .map_err(|e| HdfsError::OperationFailed(e.to_string()))?;
        let status = client.get_file_info(path).await?;
        if status.isdir {
            return Err(HdfsError::FileNotFound(format!("{path} is a directory")));
        }
        Ok(Written {
            size: status.length as u64,
            modified_ms: status.modification_time,
        })
    }

    /// Writes `content` to a temporary file beside `path` and gives it that name.
    async fn write(
        &self,
        path: &str,
        content: BoxStream<'_, Result<Bytes>>,
        overwrite: bool,
    ) -> Result<PutResult> {
        let temp = temporary_beside(path);
        // A cancelled write drops this future with the temporary file in place.
        let mut guard = DiscardOnDrop {
            store: self.clone(),
            temp: Some(temp.clone()),
        };
        // Boxed: the client's writer makes this future about 19 KB.
        let written = match Box::pin(self.fill(&temp, content)).await {
            Ok(written) => written,
            Err(e) => {
                self.discard(&temp).await;
                guard.temp = None;
                return Err(e);
            }
        };
        let published = self.publish(&temp, path, written, overwrite).await;
        guard.temp = None;
        published?;
        Ok(put_result(written))
    }

    async fn fill(&self, temp: &str, mut content: BoxStream<'_, Result<Bytes>>) -> Result<Written> {
        let client = self.client().await?;
        let mut writer = client
            .create(temp, WriteOptions::default())
            .await
            .map_err(|e| failed(temp, e))?;
        let mut size = 0_u64;
        while let Some(chunk) = content.try_next().await? {
            size += chunk.len() as u64;
            writer
                .write_bytes(chunk)
                .await
                .map_err(|e| failed(temp, e))?;
        }
        writer.close().await.map_err(|e| failed(temp, e))?;
        let written = self.stat(temp).await.map_err(|e| failed(temp, e))?;
        if written.size != size {
            return Err(generic(format!(
                "HDFS holds {} of the {size} bytes written",
                written.size
            )));
        }
        Ok(written)
    }

    /// Renames a finished temporary file to `path`. When the answer is an error although the
    /// namenode did the rename (the answer was lost and the call repeated), the file at `path`
    /// is the one written here and the call succeeds. A missing temporary file alone proves
    /// nothing: its directory may be gone.
    async fn publish(
        &self,
        temp: &str,
        path: &str,
        written: Written,
        overwrite: bool,
    ) -> Result<()> {
        let client = self.client().await?;
        let Err(error) = client.rename(temp, path, overwrite).await else {
            return Ok(());
        };
        if matches!(self.stat(temp).await, Err(HdfsError::FileNotFound(_)))
            && self.stat(path).await.is_ok_and(|now| now == written)
        {
            return Ok(());
        }
        self.discard(temp).await;
        Err(failed(path, error))
    }

    /// Removes a temporary file, best effort: the error that led here is the one to report.
    async fn discard(&self, temp: &str) {
        if let Ok(client) = self.client().await {
            let _ = client.delete(temp, false).await;
        }
    }

    async fn delete_file(&self, location: Path) -> Result<Path> {
        let path = absolute(&location);
        let client = self.client().await?;
        // Not recursive, so a directory with files in it is refused by the namenode.
        match client.delete(&path, false).await {
            Ok(true) => Ok(location),
            Ok(false) => Err(not_found(&path, "no such file")),
            Err(e) => Err(failed(&path, e)),
        }
    }

    async fn files(self, prefix: Option<Path>) -> Result<BoxStream<'static, Result<ObjectMeta>>> {
        let root = prefix.as_ref().map(absolute).unwrap_or_else(|| "/".into());
        let mut entries = self
            .client()
            .await?
            .list_status_iter(&root, true)
            .into_stream();
        let first = match entries.next().await {
            // Object stores have no directories: an unknown prefix is an empty one.
            None | Some(Err(HdfsError::FileNotFound(_))) => return Ok(stream::empty().boxed()),
            Some(first) => first,
        };
        Ok(stream::once(async { first })
            .chain(entries)
            .map(move |entry| {
                let status = entry.map_err(|e| failed(&root, e))?;
                // Listing a file gives the file; as a prefix it holds nothing.
                if status.isdir || status.path == root || is_temporary(&status.path) {
                    return Ok(None);
                }
                object_meta(
                    Path::parse(&status.path)?,
                    status.length as u64,
                    status.modification_time,
                )
                .map(Some)
            })
            .try_filter_map(|meta| async move { Ok(meta) })
            .boxed())
    }
}

fn put_result(written: Written) -> PutResult {
    PutResult {
        e_tag: Some(e_tag(written.size, written.modified_ms)),
        version: None,
        extensions: Default::default(),
    }
}

#[async_trait]
impl ObjectStore for HdfsStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        refuse_attributes(&opts.attributes, "put_opts")?;
        let overwrite = match opts.mode {
            PutMode::Overwrite => true,
            PutMode::Create => false,
            PutMode::Update(_) => {
                return Err(Error::NotImplemented {
                    operation: "put_opts with PutMode::Update".to_owned(),
                    implementer: "HdfsStore".to_owned(),
                });
            }
        };
        let content = stream::iter(payload.into_iter().map(Ok)).boxed();
        self.write(&absolute(location), content, overwrite).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        refuse_attributes(&opts.attributes, "put_multipart_opts")?;
        let (parts, queue) = mpsc::unbounded_channel();
        tokio::spawn(upload(self.clone(), absolute(location), queue));
        Ok(Box::new(HdfsUpload { parts }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let path = absolute(location);
        let client = self.client().await?;
        let info = (client.get_file_info(&path).await).map_err(|e| failed(&path, e))?;
        if info.isdir {
            return Err(Error::NotFound {
                path,
                source: Box::new(crate::IsDirectory),
            });
        }
        let status = Written {
            size: info.length as u64,
            modified_ms: info.modification_time,
        };
        let meta = object_meta(location.clone(), status.size, status.modified_ms)?;
        options.check_preconditions(&meta)?;
        let range = match &options.range {
            Some(range) => range.as_range(meta.size).map_err(generic)?,
            None => 0..meta.size,
        };
        let content = if options.head || range.is_empty() {
            stream::empty().boxed()
        } else {
            let reader = client.read(&path).await.map_err(|e| failed(&path, e))?;
            // Replaced between the two calls, also by a file of the same length (the reader
            // tells no modification time, so ask again). Also the client's guard: it panics
            // on a range past the end of the file it opened.
            if reader.file_length() as u64 != meta.size
                || self.stat(&path).await.map_err(|e| failed(&path, e))? != status
            {
                return Err(generic(format!("{path} changed while it was opened")));
            }
            let offset = usize::try_from(range.start).map_err(generic)?;
            let length = usize::try_from(range.end - range.start).map_err(generic)?;
            let bytes = reader
                .read_range_stream(offset, length)
                .map_err(move |e| failed(&path, e))
                .boxed();
            exactly(bytes, range.end - range.start)
        };
        Ok(GetResult {
            payload: GetResultPayload::Stream(content),
            meta,
            range,
            attributes: Attributes::default(),
            extensions: Default::default(),
        })
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let store = self.clone();
        locations
            .map(move |location| {
                let store = store.clone();
                async move { store.delete_file(location?).await }
            })
            .buffered(DELETES)
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.clone()
            .files(prefix.cloned())
            .into_stream()
            .try_flatten()
            .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let root = prefix.map(absolute).unwrap_or_else(|| "/".into());
        let mut result = ListResult {
            common_prefixes: Vec::new(),
            objects: Vec::new(),
            extensions: Default::default(),
        };
        let entries = match self.client().await?.list_status(&root, false).await {
            Ok(entries) => entries,
            Err(HdfsError::FileNotFound(_)) => return Ok(result),
            Err(e) => return Err(failed(&root, e)),
        };
        for status in entries {
            if status.path == root || is_temporary(&status.path) {
                continue;
            }
            let path = Path::parse(&status.path)?;
            if status.isdir {
                result.common_prefixes.push(path);
            } else {
                result.objects.push(object_meta(
                    path,
                    status.length as u64,
                    status.modification_time,
                )?);
            }
        }
        Ok(result)
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        let source = self.get_opts(from, GetOptions::default()).await?;
        let overwrite = matches!(options.mode, CopyMode::Overwrite);
        self.write(&absolute(to), source.into_stream(), overwrite)
            .await?;
        Ok(())
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        let (from, to) = (absolute(from), absolute(to));
        // A directory is not an object: `stat` answers that there is no such file.
        self.stat(&from).await.map_err(|e| failed(&from, e))?;
        let client = self.client().await?;
        // Unlike `create`, a rename does not make the target's directory. The permission is
        // Hadoop's default for directories, before the umask.
        let dir = parent(&to);
        if !dir.is_empty() {
            client
                .mkdirs(dir, 0o777, true)
                .await
                .map_err(|e| failed(dir, e))?;
        }
        let overwrite = matches!(options.target_mode, RenameTargetMode::Overwrite);
        client
            .rename(&from, &to, overwrite)
            .await
            .map_err(|e| failed(&to, e))
    }
}

/// What a multipart upload asks of its writer task.
enum Step {
    Part(PutPayload, oneshot::Sender<Result<()>>),
    Complete(oneshot::Sender<Result<PutResult>>),
    Abort(oneshot::Sender<Result<()>>),
}

/// A multipart upload. HDFS files are written front to back, so one task writes the parts in the
/// order of the `put_part` calls, whatever order the callers wait for them in.
#[derive(Debug)]
struct HdfsUpload {
    parts: mpsc::UnboundedSender<Step>,
}

impl fmt::Debug for Step {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Part(..) => "Part",
            Self::Complete(_) => "Complete",
            Self::Abort(_) => "Abort",
        })
    }
}

fn upload_ended() -> Error {
    generic("the upload has already ended")
}

impl HdfsUpload {
    fn send<T: Send + 'static>(
        &self,
        step: impl FnOnce(oneshot::Sender<Result<T>>) -> Step,
    ) -> futures::future::BoxFuture<'static, Result<T>> {
        let (answer, wait) = oneshot::channel();
        let sent = self.parts.send(step(answer));
        async move {
            sent.map_err(|_| upload_ended())?;
            wait.await.map_err(|_| upload_ended())?
        }
        .boxed()
    }
}

#[async_trait]
impl MultipartUpload for HdfsUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        self.send(|answer| Step::Part(data, answer))
    }

    async fn complete(&mut self) -> Result<PutResult> {
        self.send(Step::Complete).await
    }

    async fn abort(&mut self) -> Result<()> {
        self.send(Step::Abort).await
    }
}

fn lock<T>(slot: &Mutex<T>) -> MutexGuard<'_, T> {
    slot.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The writer task of one upload: ends at `complete`, at `abort`, at the first failure, or when
/// the upload is dropped; every end but a completed one removes the temporary file.
async fn upload(store: HdfsStore, path: String, mut queue: mpsc::UnboundedReceiver<Step>) {
    let temp = temporary_beside(&path);
    let answer = Mutex::new(None);
    // Outside the stream, so that a part whose write fails is told the reason.
    let unacknowledged = Mutex::new(None::<oneshot::Sender<Result<()>>>);
    // The parts as a stream: a part is acknowledged when the writer asks for the next chunk,
    // that is, once all of it was handed to HDFS.
    let content = stream::try_unfold(
        (&mut queue, Vec::<Bytes>::new().into_iter()),
        |(queue, mut chunks)| {
            let (answer, unacknowledged) = (&answer, &unacknowledged);
            async move {
                loop {
                    if let Some(chunk) = chunks.next() {
                        return Ok(Some((chunk, (queue, chunks))));
                    }
                    if let Some(ack) = lock(unacknowledged).take() {
                        let _ = ack.send(Ok(()));
                    }
                    match queue.recv().await {
                        Some(Step::Part(payload, sender)) => {
                            chunks = payload.into_iter().collect::<Vec<_>>().into_iter();
                            *lock(unacknowledged) = Some(sender);
                        }
                        Some(end) => {
                            let complete = matches!(end, Step::Complete(_));
                            *lock(answer) = Some(end);
                            return if complete {
                                Ok(None)
                            } else {
                                Err(upload_ended())
                            };
                        }
                        None => return Err(upload_ended()),
                    }
                }
            }
        },
    )
    .boxed();
    let filled = Box::pin(store.fill(&temp, content)).await;
    let result = match filled {
        Ok(written) => store
            .publish(&temp, &path, written, true)
            .await
            .map(|()| put_result(written)),
        Err(e) => {
            store.discard(&temp).await;
            Err(e)
        }
    };
    if let (Some(ack), Err(error)) = (lock(&unacknowledged).take(), &result) {
        let _ = ack.send(Err(generic(error.to_string())));
    }
    let end = lock(&answer).take();
    match (end, result) {
        (Some(Step::Complete(answer)), result) => {
            let _ = answer.send(result);
        }
        (Some(Step::Abort(answer)), _) => {
            let _ = answer.send(Ok(()));
        }
        (_, Err(error)) => fail_rest(queue, &error).await,
        _ => {}
    }
}

/// After a failed write: every later step gets the reason, until the upload is dropped.
async fn fail_rest(mut queue: mpsc::UnboundedReceiver<Step>, error: &Error) {
    let reason = error.to_string();
    while let Some(step) = queue.recv().await {
        match step {
            Step::Part(_, answer) => drop(answer.send(Err(generic(reason.clone())))),
            Step::Complete(answer) => drop(answer.send(Err(generic(reason.clone())))),
            Step::Abort(answer) => drop(answer.send(Ok(()))),
        }
    }
}

#[cfg(test)]
#[path = "hdfs/tests.rs"]
mod tests;
