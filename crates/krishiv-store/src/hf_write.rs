// SPDX-License-Identifier: Apache-2.0
//! Writes to an `hf://` dataset: one Hub commit per write job.
//!
//! A staged store takes the puts and deletes of one job. A large file's content is uploaded at its
//! put, through Git LFS; nothing is visible until [`StagedStore::publish`](crate::StagedStore::publish) creates the commit, with
//! the branch's commit at the start of the job as its parent, so a branch that moved meanwhile
//! refuses it. A job that is not published changes nothing.
//!
//! The protocol is the one `huggingface_hub` speaks: `preupload` chooses inline or LFS, the LFS
//! batch API gives the upload URLs, `commit` takes NDJSON. Requests are not retried. A data file
//! is held in memory while it is uploaded.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use bytes::Bytes;
use futures::future::FutureExt;
use futures::stream::TryStreamExt;
use object_store::client::{HttpClient, HttpRequestBody};
use object_store::path::Path;
use object_store::{Error, MultipartUpload, ObjectMeta, PutPayload, PutResult, Result, UploadPart};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::hf::{Tree, failed};

/// Media type of the Git LFS API.
const LFS_JSON: &str = "application/vnd.git-lfs+json";
/// Bytes of one answer of the Hub or the upload host before it is refused.
const MAX_ANSWER_BYTES: usize = 4 << 20;

/// What a job did to one path.
#[derive(Debug, Clone)]
enum Op {
    /// A file sent inside the commit.
    Inline(Bytes),
    /// A file already uploaded through LFS.
    Lfs {
        oid: String,
        size: u64,
    },
    Delete,
}

impl Op {
    fn size(&self) -> Option<u64> {
        match self {
            Self::Inline(bytes) => Some(bytes.len() as u64),
            Self::Lfs { size, .. } => Some(*size),
            Self::Delete => None,
        }
    }
}

/// The changes of one write job.
pub(crate) struct Staged {
    /// Sends no credentials: the upload URLs the Hub hands out carry their own.
    plain: HttpClient,
    endpoint: url::Url,
    /// `<org>/<name>`.
    name: String,
    /// The branch's commit when the job began.
    parent: String,
    ops: Mutex<BTreeMap<Path, Op>>,
}

impl fmt::Debug for Staged {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Staged({} on {})", self.name, self.parent)
    }
}

/// One answer: its status, headers and body.
struct Answer {
    headers: http::HeaderMap,
    body: Vec<u8>,
}

impl Answer {
    fn json(&self, what: &str) -> Result<Value> {
        serde_json::from_slice(&self.body)
            .map_err(|_| failed(format!("{what}: the answer is not JSON")))
    }
}

/// One request. The error names `what` and the status, never the URL: an upload URL carries its
/// signature.
async fn send(
    client: &HttpClient,
    method: http::Method,
    url: &str,
    headers: &[(&str, &str)],
    body: Bytes,
    what: &str,
) -> Result<Answer> {
    let mut request = http::Request::builder().method(method).uri(url);
    for (name, value) in headers {
        request = request.header(*name, *value);
    }
    let request = request
        .body(HttpRequestBody::from(body))
        .map_err(|_| failed(format!("{what}: not a request")))?;
    let response = client
        .execute(request)
        .await
        .map_err(|_| failed(format!("{what}: the request failed")))?;
    let status = response.status();
    let path = what.to_owned();
    match status.as_u16() {
        200..=299 => {}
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
        409 | 412 => {
            return Err(failed(format!(
                "{what}: the branch changed while this write ran ({status})"
            )));
        }
        _ => return Err(failed(format!("{what}: the answer is {status}"))),
    }
    let headers = response.headers().clone();
    let mut chunks = response.into_body().bytes_stream();
    let mut body = Vec::new();
    while let Some(chunk) = chunks
        .try_next()
        .await
        .map_err(|_| failed(format!("{what}: the answer was cut off")))?
    {
        if body.len() + chunk.len() > MAX_ANSWER_BYTES {
            return Err(failed(format!("{what}: the answer is too large")));
        }
        body.extend_from_slice(&chunk);
    }
    Ok(Answer { headers, body })
}

impl Staged {
    pub(crate) fn new(plain: HttpClient, endpoint: url::Url, name: String, parent: String) -> Self {
        Self {
            plain,
            endpoint,
            name,
            parent,
            ops: Mutex::default(),
        }
    }

    fn ops(&self) -> MutexGuard<'_, BTreeMap<Path, Op>> {
        self.ops.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The client for a URL the Hub handed out: the token goes only to the Hub's own origin.
    fn client_for<'a>(&'a self, tree: &'a Tree, href: &str) -> &'a HttpClient {
        let same = url::Url::parse(href).is_ok_and(|u| u.origin() == self.endpoint.origin());
        if same { &tree.client } else { &self.plain }
    }

    /// Stages the file at `path`.
    pub(crate) async fn put(&self, tree: &Tree, path: &Path, data: Bytes) -> Result<()> {
        let op = if !data.is_empty() && self.is_lfs(tree, path, &data).await? {
            let oid = hex(&Sha256::digest(&data));
            let size = data.len() as u64;
            self.upload(tree, &oid, data).await?;
            Op::Lfs { oid, size }
        } else {
            Op::Inline(data)
        };
        self.ops().insert(path.clone(), op);
        Ok(())
    }

    pub(crate) fn delete(&self, path: Path) {
        self.ops().insert(path, Op::Delete);
    }

    /// Adds the staged files below `prefix` to a listing and drops the staged deletes from it.
    pub(crate) fn overlay(&self, prefix: Option<&Path>, listed: &mut Vec<ObjectMeta>) {
        let ops = self.ops();
        listed.retain(|m| !ops.contains_key(&m.location));
        for (path, op) in ops.iter() {
            let below = prefix.is_none_or(|p| p.as_ref().is_empty() || path.prefix_matches(p));
            if let Some(size) = op.size().filter(|_| below) {
                listed.push(ObjectMeta {
                    location: path.clone(),
                    last_modified: std::time::SystemTime::UNIX_EPOCH.into(),
                    size,
                    e_tag: None,
                    version: None,
                });
            }
        }
    }

    /// Whether the Hub wants this file in LFS.
    async fn is_lfs(&self, tree: &Tree, path: &Path, data: &Bytes) -> Result<bool> {
        let what = "preparing the upload";
        let sample = base64(&data[..data.len().min(512)]);
        let request = json!({"files": [{
            "path": path.as_ref(), "sample": sample, "size": data.len(),
        }]});
        let url = format!("{}/preupload/{}", tree.api, tree.revision);
        let answer = send(
            &tree.client,
            http::Method::POST,
            &url,
            &[("content-type", "application/json")],
            request.to_string().into(),
            what,
        )
        .await?
        .json(what)?;
        let file = &answer["files"][0];
        // Skipping an ignored file would lose its rows without a word.
        if file["shouldIgnore"].as_bool() == Some(true) {
            return Err(failed(
                "the dataset's .gitignore excludes a file of this write",
            ));
        }
        match file["uploadMode"].as_str() {
            Some("lfs") => Ok(true),
            Some("regular") => Ok(false),
            _ => Err(failed(format!("{what}: no upload mode"))),
        }
    }

    /// Uploads one object through the LFS batch API, unless the Hub has it already.
    async fn upload(&self, tree: &Tree, oid: &str, data: Bytes) -> Result<()> {
        let what = "uploading a file";
        let size = data.len() as u64;
        let request = json!({
            "operation": "upload",
            "transfers": ["basic", "multipart"],
            "objects": [{"oid": oid, "size": size}],
            "hash_algo": "sha256",
            "ref": {"name": tree.revision},
        });
        let url = format!(
            "{}/datasets/{}.git/info/lfs/objects/batch",
            self.endpoint.as_str().trim_end_matches('/'),
            self.name
        );
        let lfs = [("accept", LFS_JSON), ("content-type", LFS_JSON)];
        let answer = send(
            &tree.client,
            http::Method::POST,
            &url,
            &lfs,
            request.to_string().into(),
            what,
        )
        .await?
        .json(what)?;
        let object = &answer["objects"][0];
        if !object["error"].is_null() || object["oid"].as_str() != Some(oid) {
            return Err(failed(format!("{what}: the Hub refused the object")));
        }
        let upload = &object["actions"]["upload"];
        if upload.is_null() {
            return Ok(());
        }
        let href = upload["href"]
            .as_str()
            .ok_or_else(|| failed(format!("{what}: no upload URL")))?;
        match chunk_size(&upload["header"])? {
            None => {
                send(&self.plain, http::Method::PUT, href, &[], data, what).await?;
            }
            Some(chunk) => {
                let urls = part_urls(&upload["header"], size.div_ceil(chunk))?;
                let mut parts = Vec::with_capacity(urls.len());
                let chunk = usize::try_from(chunk).map_err(|_| failed("a part is too large"))?;
                for (index, url) in urls.iter().enumerate() {
                    let start = index * chunk;
                    let part = data.slice(start..data.len().min(start + chunk));
                    let answer = send(&self.plain, http::Method::PUT, url, &[], part, what).await?;
                    let etag = answer
                        .headers
                        .get(http::header::ETAG)
                        .and_then(|v| v.to_str().ok())
                        .ok_or_else(|| failed(format!("{what}: a part has no ETag")))?;
                    parts.push(json!({"partNumber": index + 1, "etag": etag}));
                }
                let done = json!({"oid": oid, "parts": parts});
                send(
                    self.client_for(tree, href),
                    http::Method::POST,
                    href,
                    &lfs,
                    done.to_string().into(),
                    what,
                )
                .await?;
            }
        }
        if let Some(verify) = object["actions"]["verify"]["href"].as_str() {
            let request = json!({"oid": oid, "size": size});
            send(
                self.client_for(tree, verify),
                http::Method::POST,
                verify,
                &[("content-type", "application/json")],
                request.to_string().into(),
                what,
            )
            .await?;
        }
        Ok(())
    }

    /// The staged deletes of files the parent commit holds: the Hub refuses a delete of a missing
    /// one.
    async fn held(&self, tree: &Tree, deletes: &[Path]) -> Result<Vec<Path>> {
        let at = tree.at(&self.parent);
        let folders: BTreeSet<Path> = deletes.iter().map(parent_of).collect();
        let mut files = BTreeSet::new();
        for folder in &folders {
            files.extend(at.files(Some(folder)).await?);
        }
        Ok(deletes
            .iter()
            .filter(|p| files.contains(*p))
            .cloned()
            .collect())
    }

    /// Creates the commit holding every staged change. A job that changed nothing makes none.
    pub(crate) async fn commit(&self, tree: &Tree) -> Result<()> {
        let ops = self.ops().clone();
        let deletes: Vec<Path> = ops
            .iter()
            .filter(|(_, op)| matches!(op, Op::Delete))
            .map(|(p, _)| p.clone())
            .collect();
        let deletes = self.held(tree, &deletes).await?;
        let mut lines = vec![json!({"key": "header", "value": {
            "summary": "Write from Krishiv",
            "description": "",
            "parentCommit": self.parent,
        }})];
        for (path, op) in &ops {
            let path = path.as_ref();
            match op {
                Op::Inline(bytes) => lines.push(json!({"key": "file", "value": {
                    "path": path, "content": base64(bytes), "encoding": "base64",
                }})),
                Op::Lfs { oid, size } => lines.push(json!({"key": "lfsFile", "value": {
                    "path": path, "algo": "sha256", "oid": oid, "size": size,
                }})),
                Op::Delete => {}
            }
        }
        lines.extend(
            deletes
                .iter()
                .map(|p| json!({"key": "deletedFile", "value": {"path": p.as_ref()}})),
        );
        if lines.len() == 1 {
            return Ok(());
        }
        let body: String = lines.iter().map(|l| format!("{l}\n")).collect();
        let url = format!("{}/commit/{}", tree.api, tree.revision);
        send(
            &tree.client,
            http::Method::POST,
            &url,
            &[("content-type", "application/x-ndjson")],
            body.into(),
            "committing",
        )
        .await?;
        self.ops().clear();
        Ok(())
    }
}

/// A multipart upload of one staged file: the parts are joined and staged at `complete`.
pub(crate) struct HubUpload {
    pub(crate) staged: Arc<Staged>,
    pub(crate) tree: Arc<Tree>,
    pub(crate) path: Path,
    pub(crate) parts: Vec<Bytes>,
    /// Bytes of `parts`.
    pub(crate) held: usize,
}

/// A file is held in memory while it is uploaded; a larger one is refused.
const MAX_FILE_BYTES: usize = 1 << 30;

/// Refuses a file of `bytes` that is over [`MAX_FILE_BYTES`].
pub(crate) fn check_file_size(bytes: usize) -> Result<()> {
    if bytes > MAX_FILE_BYTES {
        return Err(failed(
            "writing a file over 1 GiB to hf:// is not supported",
        ));
    }
    Ok(())
}

impl fmt::Debug for HubUpload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "HubUpload({})", self.path)
    }
}

#[async_trait]
impl MultipartUpload for HubUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let held = self.held.saturating_add(data.content_length());
        if let Err(refused) = check_file_size(held) {
            return futures::future::ready(Err(refused)).boxed();
        }
        self.held = held;
        self.parts.push(data.into());
        futures::future::ready(Ok(())).boxed()
    }

    async fn complete(&mut self) -> Result<PutResult> {
        let data = Bytes::from(std::mem::take(&mut self.parts).concat());
        self.staged.put(&self.tree, &self.path, data).await?;
        Ok(PutResult {
            e_tag: None,
            version: None,
            extensions: Default::default(),
        })
    }

    async fn abort(&mut self) -> Result<()> {
        self.parts.clear();
        self.held = 0;
        Ok(())
    }
}

fn parent_of(path: &Path) -> Path {
    let mut parts: Vec<_> = path.parts().collect();
    parts.pop();
    parts.into_iter().collect()
}

/// `header.chunk_size` of an upload action: set for a multipart upload.
fn chunk_size(header: &Value) -> Result<Option<u64>> {
    let value = &header["chunk_size"];
    if value.is_null() {
        return Ok(None);
    }
    value
        .as_u64()
        .or_else(|| value.as_str()?.parse().ok())
        .filter(|size| *size > 0)
        .map(Some)
        .ok_or_else(|| failed("uploading a file: a bad part size"))
}

/// The part URLs of a multipart upload: the header's all-digit keys, in numeric order.
fn part_urls(header: &Value, expected: u64) -> Result<Vec<String>> {
    let mut urls = BTreeMap::new();
    for (key, value) in header.as_object().into_iter().flatten() {
        if let (Ok(number), Some(url)) = (key.parse::<u64>(), value.as_str()) {
            urls.insert(number, url.to_owned());
        }
    }
    if urls.len() as u64 != expected {
        return Err(failed(
            "uploading a file: the part URLs do not fit its size",
        ));
    }
    Ok(urls.into_values().collect())
}

fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    bytes
        .iter()
        .flat_map(|b| [DIGITS[usize::from(b >> 4)], DIGITS[usize::from(b & 15)]])
        .map(char::from)
        .collect()
}

/// Standard base64 with padding.
fn base64(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let mut group = [0; 4];
        group[1..1 + chunk.len()].copy_from_slice(chunk);
        let group = u32::from_be_bytes(group);
        for index in 0..4 {
            if index <= chunk.len() {
                let digit = (group >> (18 - 6 * index)) & 63;
                out.push(char::from(DIGITS[digit as usize]));
            } else {
                out.push('=');
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn base64_and_hex() {
        for (text, encoded) in [
            ("", ""),
            ("f", "Zg=="),
            ("go", "Z28="),
            ("foo", "Zm9v"),
            ("foobar", "Zm9vYmFy"),
        ] {
            assert_eq!(base64(text.as_bytes()), encoded);
        }
        assert_eq!(hex(&[0, 15, 255]), "000fff");
    }

    #[test]
    fn part_urls_are_in_numeric_order_and_complete() {
        let header = json!({"chunk_size": "5", "10": "c", "2": "b", "1": "a"});
        assert_eq!(chunk_size(&header).unwrap(), Some(5));
        assert_eq!(part_urls(&header, 3).unwrap(), ["a", "b", "c"]);
        assert!(part_urls(&header, 2).is_err());
    }
}
