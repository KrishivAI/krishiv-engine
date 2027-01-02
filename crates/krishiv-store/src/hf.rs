// SPDX-License-Identifier: Apache-2.0
//! The `hf://` dataset store: ranged reads through the Hub's `resolve` endpoint, listings through its
//! tree API (`api/datasets/<repo>/tree/<revision>`, paged by the `Link` header). Read-only, except
//! the staged store of one write job (`hf_write.rs`).
//!
//! A listing first resolves the revision to its commit and lists that commit. Each listed file
//! carries the commit in its version tag and is read from `resolve/<commit>/`, which cannot change.
//! The tree's object ids are not the HTTP `ETag`s, so they are never sent as a precondition.

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use futures::future::{BoxFuture, FutureExt};
use futures::stream::{self, BoxStream, StreamExt, TryStreamExt};
use object_store::client::{HttpClient, HttpRequestBody};
use object_store::path::Path;
use object_store::{
    CopyOptions, Error, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMode, PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};

use crate::StagedStore;
use crate::TransientError;
use crate::hf_write::{HubUpload, Staged};

const STORE: &str = "hf";
/// Pages of one listing (up to 1,000 entries each) before it is refused.
const MAX_PAGES: usize = 1_000;
/// Bytes of one listing page before it is refused (the Hub sends up to 1,000 short entries).
const MAX_PAGE_BYTES: usize = 16 << 20;
/// Bytes of all the pages of one listing before it is refused.
const MAX_LISTING_BYTES: usize = 256 << 20;
/// Marks the version tag of a listed file: `hf:<commit>:<object id>`.
const TAG: &str = "hf:";

/// The store of one dataset at one revision.
#[derive(Debug, Clone)]
pub(crate) struct HfStore {
    /// `resolve/<revision>/`: reads of a file named in the query.
    files: Arc<dyn ObjectStore>,
    /// `resolve/`: reads of a listed file at its commit.
    commits: Arc<dyn ObjectStore>,
    tree: Arc<Tree>,
    /// `Some` in the store of one write job.
    writes: Option<Arc<Staged>>,
}

#[derive(Debug)]
pub(crate) struct Tree {
    /// Sends the token with every request.
    pub(crate) client: HttpClient,
    /// `<endpoint>/api/datasets/<org>/<name>`.
    pub(crate) api: String,
    /// The revision, percent-encoded.
    pub(crate) revision: String,
}

/// One entry of a tree page.
struct Entry {
    path: Path,
    /// `Some` for a file, `None` for a directory.
    size: Option<u64>,
    /// The git object id: what tells two versions of a listed file apart.
    oid: Option<String>,
}

/// Where a listing stands: the page to ask for next.
struct Cursor {
    commit: String,
    /// What was listed, as errors name it.
    path: String,
    prefix: Option<Path>,
    origin: url::Origin,
    next: Option<String>,
    pages: usize,
    bytes: usize,
}

/// One listing: the commit it was read at, and its entries.
struct Listing {
    commit: String,
    entries: Vec<Entry>,
}

impl HfStore {
    pub(crate) fn new(
        files: Arc<dyn ObjectStore>,
        commits: Arc<dyn ObjectStore>,
        client: HttpClient,
        api: String,
        revision: String,
    ) -> Self {
        let tree = Arc::new(Tree {
            client,
            api,
            revision,
        });
        Self {
            files,
            commits,
            tree,
            writes: None,
        }
    }

    /// This store taking one job's writes, on top of the branch's commit now. `plain` sends no
    /// credentials and `name` is `<org>/<name>`.
    pub(crate) async fn staged(
        mut self,
        plain: HttpClient,
        endpoint: url::Url,
        name: String,
    ) -> Result<Self> {
        if is_commit(&self.tree.revision) {
            return Err(failed("writing needs a branch, not a commit"));
        }
        let parent = self
            .tree
            .commit(&name)
            .await?
            .ok_or_else(|| failed("the dataset has no such branch"))?;
        self.writes = Some(Arc::new(Staged::new(plain, endpoint, name, parent)));
        Ok(self)
    }
}

impl StagedStore for HfStore {
    fn publish(&self) -> BoxFuture<'_, crate::Result<()>> {
        async move {
            let Some(staged) = &self.writes else {
                return Ok(());
            };
            staged
                .commit(&self.tree)
                .await
                .map_err(|e| crate::error::store_failed(&self.to_string(), 1, &e.to_string()))
        }
        .boxed()
    }
}

impl fmt::Display for HfStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "HfStore({}@{})", self.tree.api, self.tree.revision)
    }
}

pub(crate) fn failed(message: impl Into<String>) -> Error {
    Error::Generic {
        store: STORE,
        source: message.into().into(),
    }
}

fn read_only<T>() -> Result<T> {
    Err(Error::NotImplemented {
        operation: "writing to hf://".to_owned(),
        implementer: "HfStore".to_owned(),
    })
}

impl Tree {
    /// The same dataset read at `commit`.
    pub(crate) fn at(&self, commit: &str) -> Self {
        Self {
            client: self.client.clone(),
            api: self.api.clone(),
            revision: commit.to_owned(),
        }
    }

    /// The files directly in `folder`.
    pub(crate) async fn files(&self, folder: Option<&Path>) -> Result<Vec<Path>> {
        let entries = self.entries(folder, false).await?.entries;
        Ok(entries
            .into_iter()
            .filter(|e| e.size.is_some())
            .map(|e| e.path)
            .collect())
    }

    /// One GET of the Hub's API: the `Link` header's next page and the body, or `None` for 404.
    async fn get(&self, url: &str, path: &str) -> Result<Option<(Option<String>, Vec<u8>)>> {
        let request = http::Request::get(url)
            .body(HttpRequestBody::empty())
            .map_err(|e| failed(e.to_string()))?;
        let response = self
            .client
            .execute(request)
            .await
            .map_err(|e| failed(e.to_string()))?;
        let status = response.status();
        let path = path.to_owned();
        match status.as_u16() {
            200 => {}
            404 => return Ok(None),
            // Also the Hub's answer for a repository that does not exist, asked without a token.
            401 => {
                return Err(Error::Unauthenticated {
                    path,
                    source: "the Hub answered 401".into(),
                });
            }
            403 => {
                return Err(Error::PermissionDenied {
                    path,
                    source: "the Hub answered 403".into(),
                });
            }
            // Asked again by the reader, no sooner than the Hub says.
            429 | 502 | 503 | 504 => {
                return Err(Error::Generic {
                    store: STORE,
                    source: Box::new(TransientError {
                        retry_after: retry_after(response.headers()),
                    }),
                });
            }
            _ => return Err(failed(format!("listing: the Hub answered {status}"))),
        }
        let next = response
            .headers()
            .get(http::header::LINK)
            .and_then(|v| v.to_str().ok())
            .and_then(next_link)
            .map(str::to_owned);
        let mut chunks = response.into_body().bytes_stream();
        let mut body = Vec::new();
        while let Some(chunk) = chunks.try_next().await.map_err(|e| failed(e.to_string()))? {
            if body.len() + chunk.len() > MAX_PAGE_BYTES {
                return Err(failed("listing: a page is too large"));
            }
            body.extend_from_slice(&chunk);
        }
        Ok(Some((next, body)))
    }

    /// The commit the revision names now, or `None` when the Hub has no such revision.
    async fn commit(&self, path: &str) -> Result<Option<String>> {
        if is_commit(&self.revision) {
            return Ok(Some(self.revision.clone()));
        }
        let url = format!("{}/revision/{}?expand=sha", self.api, self.revision);
        let Some((_, body)) = self.get(&url, path).await? else {
            return Ok(None);
        };
        let info: serde_json::Value =
            serde_json::from_slice(&body).map_err(|_| failed("listing: not a revision"))?;
        match info.get("sha").and_then(serde_json::Value::as_str) {
            Some(sha) if is_commit(sha) => Ok(Some(sha.to_owned())),
            _ => Err(failed("listing: the revision names no commit")),
        }
    }

    /// Every entry below `prefix`. A prefix the revision does not hold has none.
    async fn entries(&self, prefix: Option<&Path>, recursive: bool) -> Result<Listing> {
        let mut listing = Listing {
            commit: String::new(),
            entries: Vec::new(),
        };
        let Some(mut at) = self.listing_at(prefix, recursive).await? else {
            return Ok(listing);
        };
        listing.commit.clone_from(&at.commit);
        while let Some(mut entries) = self.page(&mut at).await? {
            listing.entries.append(&mut entries);
        }
        Ok(listing)
    }

    /// The start of the listing of `prefix`, or `None` when the Hub has no such revision.
    async fn listing_at(&self, prefix: Option<&Path>, recursive: bool) -> Result<Option<Cursor>> {
        let path = prefix.map(ToString::to_string).unwrap_or_default();
        let Some(commit) = self.commit(&path).await? else {
            return Ok(None);
        };
        let mut url = format!("{}/tree/{commit}", self.api);
        // One encoded segment, slashes included, as `huggingface_hub` writes it.
        if let Some(prefix) = prefix.filter(|p| !p.as_ref().is_empty()) {
            url.push('/');
            let parts = url::form_urlencoded::byte_serialize(prefix.as_ref().as_bytes());
            url.push_str(&parts.collect::<String>().replace('+', "%20"));
        }
        let origin = url::Url::parse(&url)
            .map_err(|e| failed(e.to_string()))?
            .origin();
        url.push_str(if recursive {
            "?recursive=true"
        } else {
            "?recursive=false"
        });
        Ok(Some(Cursor {
            commit,
            path,
            prefix: prefix.cloned(),
            origin,
            next: Some(url),
            pages: 0,
            bytes: 0,
        }))
    }

    /// The entries of the next page of `at`, or `None` after the last one.
    async fn page(&self, at: &mut Cursor) -> Result<Option<Vec<Entry>>> {
        let Some(url) = at.next.take() else {
            return Ok(None);
        };
        if at.pages == MAX_PAGES {
            return Err(failed(format!("listing: more than {MAX_PAGES} pages")));
        }
        let Some((link, body)) = self.get(&url, &at.path).await? else {
            return match at.pages {
                0 => Ok(None),
                _ => Err(failed("listing: a next page is gone")),
            };
        };
        at.pages += 1;
        // The client sends the token with every request: only to the listing's own host.
        if let Some(link) = &link
            && !url::Url::parse(link).is_ok_and(|l| l.origin() == at.origin)
        {
            return Err(failed("listing: the next page is on another host"));
        }
        at.next = link;
        at.bytes += body.len();
        if at.bytes > MAX_LISTING_BYTES {
            return Err(failed("listing: the listing is too large"));
        }
        let mut entries = Vec::new();
        parse_page(&body, &mut entries)?;
        if let Some(prefix) = &at.prefix
            && entries.iter().any(|e| !e.path.prefix_matches(prefix))
        {
            return Err(failed("listing: an entry is outside the listed directory"));
        }
        Ok(Some(entries))
    }
}

/// Whether `revision` is a full commit id, which needs no resolving and cannot move.
fn is_commit(revision: &str) -> bool {
    revision.len() == 40 && revision.bytes().all(|b| b.is_ascii_hexdigit())
}

/// The `rel="next"` target of a `Link` header.
fn next_link(header: &str) -> Option<&str> {
    header.split(',').find_map(|part| {
        let (target, params) = part.split_once(';')?;
        if !params.split(';').any(|p| p.trim() == "rel=\"next\"") {
            return None;
        }
        target.trim().strip_prefix('<')?.strip_suffix('>')
    })
}

fn parse_page(body: &[u8], out: &mut Vec<Entry>) -> Result<()> {
    let bad = || failed("listing: not a tree page");
    let page: serde_json::Value = serde_json::from_slice(body).map_err(|_| bad())?;
    for item in page.as_array().ok_or_else(bad)? {
        let text = |key: &str| item.get(key).and_then(serde_json::Value::as_str);
        let size = match text("type").ok_or_else(bad)? {
            "file" => Some(
                item.get("size")
                    .and_then(serde_json::Value::as_u64)
                    .ok_or_else(bad)?,
            ),
            "directory" => None,
            _ => continue,
        };
        // A name object_store cannot hold (`.`, `..`, an empty segment) is refused, not skipped:
        // skipping would drop rows without a word.
        let path = Path::parse(text("path").ok_or_else(bad)?).map_err(|_| bad())?;
        let oid = text("oid").map(str::to_owned);
        out.push(Entry { path, size, oid });
    }
    Ok(())
}

/// A `Retry-After` in seconds (the Hub sends no date).
fn retry_after(headers: &http::HeaderMap) -> Option<Duration> {
    let value = headers.get(http::header::RETRY_AFTER)?.to_str().ok()?;
    value.trim().parse().ok().map(Duration::from_secs)
}

/// The files among `entries`, listed at `commit`.
fn files_of(entries: Vec<Entry>, commit: &str) -> Vec<ObjectMeta> {
    entries
        .into_iter()
        .filter_map(|e| e.size.map(|size| meta(e.path, size, commit, e.oid)))
        .collect()
}

fn meta(location: Path, size: u64, commit: &str, oid: Option<String>) -> ObjectMeta {
    ObjectMeta {
        location,
        // The tree API gives no modification time without `expand`, which pages by 100 or less.
        last_modified: std::time::SystemTime::UNIX_EPOCH.into(),
        size,
        e_tag: Some(format!("{TAG}{commit}:{}", oid.unwrap_or_default())),
        version: None,
    }
}

#[async_trait]
impl ObjectStore for HfStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult> {
        let Some(staged) = &self.writes else {
            return read_only();
        };
        // The Hub has no create-if-absent.
        if !matches!(options.mode, PutMode::Overwrite) {
            return Err(Error::NotImplemented {
                operation: "a conditional put to hf://".to_owned(),
                implementer: "HfStore".to_owned(),
            });
        }
        crate::hf_write::check_file_size(payload.content_length())?;
        staged
            .put(&self.tree, location, Bytes::from(payload))
            .await?;
        Ok(PutResult {
            e_tag: None,
            version: None,
            extensions: Default::default(),
        })
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        _: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let Some(staged) = &self.writes else {
            return read_only();
        };
        Ok(Box::new(HubUpload {
            staged: Arc::clone(staged),
            tree: Arc::clone(&self.tree),
            path: location.clone(),
            parts: Vec::new(),
            held: 0,
        }))
    }

    async fn get_opts(&self, location: &Path, mut options: GetOptions) -> Result<GetResult> {
        let listed = options
            .if_match
            .as_deref()
            .and_then(|tag| tag.strip_prefix(TAG)?.split_once(':'))
            .map(|(commit, _)| commit.to_owned());
        if let Some(commit) = listed.filter(|c| is_commit(c)) {
            options.if_match = None;
            let at = std::iter::once(commit.into()).chain(location.parts());
            let mut result = self.commits.get_opts(&Path::from_iter(at), options).await?;
            result.meta.location = location.clone();
            return Ok(result);
        }
        let head = options.head;
        match self.files.get_opts(location, options).await {
            // The Hub answers a `resolve` of a directory with 403. A listing that fails as well
            // keeps the refusal of the file.
            Err(Error::PermissionDenied { path, source }) if head => {
                match self.tree.entries(Some(location), false).await {
                    Ok(listing) if !listing.entries.is_empty() => {
                        Err(Error::NotFound { path, source })
                    }
                    _ => Err(Error::PermissionDenied { path, source }),
                }
            }
            other => other,
        }
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let writes = self.writes.clone();
        locations
            .map(move |location| {
                let Some(staged) = &writes else {
                    return read_only();
                };
                let location = location?;
                staged.delete(location.clone());
                Ok(location)
            })
            .boxed()
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let tree = Arc::clone(&self.tree);
        let prefix = prefix.cloned();
        // A write job's listing lays its staged files over the whole of the branch's.
        if let Some(staged) = self.writes.clone() {
            return stream::once(async move {
                let Listing { commit, entries } = tree.entries(prefix.as_ref(), true).await?;
                let mut files = files_of(entries, &commit);
                staged.overlay(prefix.as_ref(), &mut files);
                Ok::<_, Error>(stream::iter(files.into_iter().map(Ok)))
            })
            .try_flatten()
            .boxed();
        }
        // Page by page, so that the reader charges and cancels as the entries arrive.
        stream::once(async move {
            let at = tree.listing_at(prefix.as_ref(), true).await?;
            Ok::<_, Error>(stream::try_unfold(
                (tree, at),
                |(tree, mut at)| async move {
                    let Some(cursor) = at.as_mut() else {
                        return Ok::<_, Error>(None);
                    };
                    let Some(entries) = tree.page(cursor).await? else {
                        return Ok(None);
                    };
                    let files = files_of(entries, &cursor.commit);
                    Ok(Some((stream::iter(files.into_iter().map(Ok)), (tree, at))))
                },
            ))
        })
        .try_flatten()
        .try_flatten()
        .boxed()
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let mut objects = Vec::new();
        let mut common_prefixes = Vec::new();
        let Listing { commit, entries } = self.tree.entries(prefix, false).await?;
        for entry in entries {
            match entry.size {
                Some(size) => objects.push(meta(entry.path, size, &commit, entry.oid)),
                None => common_prefixes.push(entry.path),
            }
        }
        Ok(ListResult {
            common_prefixes,
            objects,
            extensions: Default::default(),
        })
    }

    async fn copy_opts(&self, _: &Path, _: &Path, _: CopyOptions) -> Result<()> {
        read_only()
    }
}

#[cfg(test)]
mod retry_after_tests {
    use super::*;

    #[test]
    fn seconds_are_read_and_anything_else_is_not() {
        let mut headers = http::HeaderMap::new();
        assert_eq!(retry_after(&headers), None);
        headers.insert(
            http::header::RETRY_AFTER,
            http::HeaderValue::from_static("30"),
        );
        assert_eq!(retry_after(&headers), Some(Duration::from_secs(30)));
        headers.insert(
            http::header::RETRY_AFTER,
            http::HeaderValue::from_static("soon"),
        );
        assert_eq!(retry_after(&headers), None);
    }
}
