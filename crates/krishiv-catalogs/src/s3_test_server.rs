// SPDX-License-Identifier: Apache-2.0
//! A loopback S3 stand-in for tests (vended credentials, design P3-T067 §4.1): path-style objects in memory behind
//! real HTTP/1.1 over TCP, a thread per connection, `Connection: close` on every answer. It takes `PUT` (with
//! `If-None-Match: *`), `GET` (whole or one `Range`), ListObjectsV2 (`GET ?list-type=2`: `prefix`, `delimiter`,
//! `start-after`, one page), `HEAD`, `DELETE`, DeleteObjects (`POST ?delete`) and multipart uploads (create, part,
//! complete with `If-None-Match: *`, abort); anything else is a 501 the test sees.
//! It checks no signature: it records the SigV4 access key id (`Credential=<id>/`) of every request, so a test can
//! say which credential each request was signed with. `deny` makes a key id get 403 `AccessDenied`, `expire` 403
//! `ExpiredToken` (what S3 answers for a revoked or expired session credential; the store retries it once), `fail_next`
//! one 503.

use std::collections::{BTreeMap, BTreeSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;

/// One request as the stand-in saw it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct S3Seen {
    /// `GET`, `PUT`, ...
    pub method: String,
    /// `bucket/key`, without the query.
    pub object: String,
    /// The SigV4 access key id, or `None` for an unsigned request.
    pub key_id: Option<String>,
    /// The query as sent, empty without one.
    pub query: String,
}

#[derive(Debug, Default)]
struct State {
    objects: BTreeMap<String, Vec<u8>>,
    seen: Vec<S3Seen>,
    denied: BTreeSet<String>,
    expired: BTreeSet<String>,
    /// The parts of every open multipart upload, by upload id and part number.
    uploads: BTreeMap<String, BTreeMap<u32, Vec<u8>>>,
    /// Uploads created so far.
    created: u32,
    /// The method whose next request gets a 503.
    failing: Option<String>,
}

/// A running stand-in ([`serve_s3`]); it serves until the process ends. Clones share it.
#[derive(Debug, Clone)]
pub struct S3Server {
    /// `http://127.0.0.1:<port>`, the `fs.s3a.endpoint`.
    pub endpoint: String,
    state: Arc<Mutex<State>>,
}

impl S3Server {
    /// Every request since the start or the last [`Self::clear_seen`], in arrival order.
    #[must_use]
    pub fn seen(&self) -> Vec<S3Seen> {
        self.state.lock().unwrap().seen.clone()
    }

    /// Forgets the requests seen so far.
    pub fn clear_seen(&self) {
        self.state.lock().unwrap().seen.clear();
    }

    /// Requests signed with `key_id` get 403 from now on.
    pub fn deny(&self, key_id: &str) {
        self.state.lock().unwrap().denied.insert(key_id.to_owned());
    }

    /// Requests signed with `key_id` get 403 `ExpiredToken` from now on (all but HEAD, see `handle`).
    pub fn expire(&self, key_id: &str) {
        self.state.lock().unwrap().expired.insert(key_id.to_owned());
    }

    /// The next `method` request gets 503 and changes nothing.
    pub fn fail_next(&self, method: &str) {
        self.state.lock().unwrap().failing = Some(method.to_owned());
    }

    /// The access key ids the requests since the last [`Self::clear_seen`] were signed with.
    #[must_use]
    pub fn key_ids(&self) -> BTreeSet<Option<String>> {
        self.seen().into_iter().map(|s| s.key_id).collect()
    }

    /// Holds `bytes` at `object` (`bucket/key`), as an unsigned `PUT` would, without a request.
    pub fn put(&self, object: &str, bytes: Vec<u8>) {
        self.state
            .lock()
            .unwrap()
            .objects
            .insert(object.to_owned(), bytes);
    }

    /// The `bucket/key` of every object held.
    #[must_use]
    pub fn objects(&self) -> Vec<String> {
        self.state.lock().unwrap().objects.keys().cloned().collect()
    }

    /// The bytes held at `object` (`bucket/key`), without a request.
    #[must_use]
    pub fn size(&self, object: &str) -> Option<usize> {
        self.state.lock().unwrap().objects.get(object).map(Vec::len)
    }
}

struct Request {
    method: String,
    target: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Request {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k == name)
            .map(|(_, v)| v.as_str())
    }

    fn key_id(&self) -> Option<String> {
        let auth = self.header("authorization")?;
        let rest = &auth[auth.find("Credential=")? + "Credential=".len()..];
        Some(rest[..rest.find('/')?].to_owned())
    }
}

fn read_request(stream: &TcpStream) -> Option<Request> {
    let mut reader = BufReader::new(stream.try_clone().ok()?);
    let mut line = String::new();
    reader.read_line(&mut line).ok()?;
    let mut parts = line.split_whitespace();
    let method = parts.next()?.to_owned();
    let target = parts.next()?.to_owned();
    let mut headers = Vec::new();
    loop {
        let mut h = String::new();
        reader.read_line(&mut h).ok()?;
        let h = h.trim_end();
        if h.is_empty() {
            break;
        }
        let (k, v) = h.split_once(':')?;
        headers.push((k.trim().to_ascii_lowercase(), v.trim().to_owned()));
    }
    let len = headers
        .iter()
        .find(|(k, _)| k == "content-length")
        .and_then(|(_, v)| v.parse::<usize>().ok())
        .unwrap_or(0);
    let mut body = vec![0; len];
    reader.read_exact(&mut body).ok()?;
    Some(Request {
        method,
        target,
        headers,
        body,
    })
}

/// `bytes=a-b`, `bytes=a-` or `bytes=-n` over an object of `len` bytes, as a half-open range.
fn range(spec: &str, len: usize) -> Option<(usize, usize)> {
    let (a, b) = spec.strip_prefix("bytes=")?.split_once('-')?;
    let (start, end) = if a.is_empty() {
        let n: usize = b.parse().ok()?;
        (len.saturating_sub(n), len)
    } else {
        let start: usize = a.parse().ok()?;
        let end = if b.is_empty() {
            len
        } else {
            b.parse::<usize>().ok()?.saturating_add(1).min(len)
        };
        (start, end)
    };
    (start < end).then_some((start, end))
}

const MODIFIED: &str = "Wed, 18 Nov 2026 00:00:00 GMT";

fn answer(stream: &mut TcpStream, status: &str, headers: &[(String, String)], body: &[u8]) {
    let mut head = format!(
        "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n",
        body.len()
    );
    for (k, v) in headers {
        head.push_str(&format!("{k}: {v}\r\n"));
    }
    head.push_str("\r\n");
    let _ = stream.write_all(head.as_bytes());
    let _ = stream.write_all(body);
    let _ = stream.flush();
}

fn object_headers(bytes: &[u8]) -> Vec<(String, String)> {
    vec![
        ("ETag".to_owned(), format!("\"{:x}\"", fingerprint(bytes))),
        ("Last-Modified".to_owned(), MODIFIED.to_owned()),
        ("Accept-Ranges".to_owned(), "bytes".to_owned()),
    ]
}

fn fingerprint(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0xcbf2_9ce4_8422_2325, |h, b| {
        (h ^ u64::from(*b)).wrapping_mul(0x0100_0000_01b3)
    })
}

fn handle(mut stream: TcpStream, state: &Mutex<State>) {
    let Some(r) = read_request(&stream) else {
        return;
    };
    let object = r
        .target
        .split('?')
        .next()
        .unwrap_or_default()
        .trim_start_matches('/')
        .to_owned();
    let query = r.target.split_once('?').map_or("", |(_, q)| q).to_owned();
    let key_id = r.key_id();
    let mut st = state.lock().unwrap();
    st.seen.push(S3Seen {
        method: r.method.clone(),
        object: object.clone(),
        key_id: key_id.clone(),
        query: query.clone(),
    });
    if st.failing.as_ref() == Some(&r.method) {
        st.failing = None;
        drop(st);
        answer(&mut stream, "503 Service Unavailable", &[], b"");
        return;
    }
    // A HEAD answer has no body, so it cannot name `ExpiredToken`: real S3 answers a bare 403 there, which the
    // store retries once with a fresh credential (`RefreshingStore`).
    if key_id.as_ref().is_some_and(|k| st.expired.contains(k)) {
        drop(st);
        if r.method == "HEAD" {
            answer(&mut stream, "403 Forbidden", &[], b"");
            return;
        }
        let body =
            b"<Error><Code>ExpiredToken</Code><Message>The provided token has expired.</Message></Error>";
        answer(&mut stream, "403 Forbidden", &[], body);
        return;
    }
    if key_id.as_ref().is_some_and(|k| st.denied.contains(k)) {
        drop(st);
        let body = b"<Error><Code>AccessDenied</Code><Message>denied</Message></Error>";
        answer(&mut stream, "403 Forbidden", &[], body);
        return;
    }
    if r.method == "GET"
        && let Some(query) = r.target.split_once('?').map(|(_, q)| q)
        && query.split('&').any(|p| p == "list-type=2")
    {
        let body = list_v2(&st.objects, &object, query);
        drop(st);
        let headers = [("Content-Type".to_owned(), "application/xml".to_owned())];
        answer(&mut stream, "200 OK", &headers, body.as_bytes());
        return;
    }
    if let Some((status, headers, body)) = multipart(&mut st, &r, &object, &query) {
        drop(st);
        answer(&mut stream, status, &headers, body.as_bytes());
        return;
    }
    match r.method.as_str() {
        "PUT" => {
            if r.header("if-none-match") == Some("*") && st.objects.contains_key(&object) {
                drop(st);
                answer(&mut stream, "412 Precondition Failed", &[], b"");
                return;
            }
            let headers = object_headers(&r.body);
            st.objects.insert(object, r.body);
            drop(st);
            answer(&mut stream, "200 OK", &headers, b"");
        }
        "GET" | "HEAD" => {
            let Some(bytes) = st.objects.get(&object).cloned() else {
                drop(st);
                let body = b"<Error><Code>NoSuchKey</Code><Message>no</Message></Error>";
                answer(&mut stream, "404 Not Found", &[], body);
                return;
            };
            drop(st);
            let mut headers = object_headers(&bytes);
            if r.method == "HEAD" {
                // Content-Length is the object's; no body follows.
                let head = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n{}\r\n",
                    bytes.len(),
                    headers
                        .iter()
                        .map(|(k, v)| format!("{k}: {v}\r\n"))
                        .collect::<String>()
                );
                let _ = stream.write_all(head.as_bytes());
                return;
            }
            match r.header("range").and_then(|s| range(s, bytes.len())) {
                Some((start, end)) => {
                    headers.push((
                        "Content-Range".to_owned(),
                        format!("bytes {start}-{}/{}", end - 1, bytes.len()),
                    ));
                    answer(
                        &mut stream,
                        "206 Partial Content",
                        &headers,
                        &bytes[start..end],
                    );
                }
                None => answer(&mut stream, "200 OK", &headers, &bytes),
            }
        }
        "DELETE" => {
            st.objects.remove(&object);
            drop(st);
            answer(&mut stream, "204 No Content", &[], b"");
        }
        "POST"
            if r.target
                .split_once('?')
                .is_some_and(|(_, q)| q.starts_with("delete")) =>
        {
            let body = delete_objects(&mut st.objects, &object, &r.body);
            drop(st);
            let headers = [("Content-Type".to_owned(), "application/xml".to_owned())];
            answer(&mut stream, "200 OK", &headers, body.as_bytes());
        }
        _ => {
            drop(st);
            answer(&mut stream, "501 Not Implemented", &[], b"");
        }
    }
}

/// A status line, headers and body.
type Answer = (&'static str, Vec<(String, String)>, String);

/// The answer to a request of a multipart upload, `None` for any other request.
fn multipart(st: &mut State, r: &Request, object: &str, query: &str) -> Option<Answer> {
    let param = |name: &str| {
        query
            .split('&')
            .find_map(|p| p.strip_prefix(name)?.strip_prefix('='))
    };
    let xml = || vec![("Content-Type".to_owned(), "application/xml".to_owned())];
    if r.method == "POST" && query.split('&').any(|p| p == "uploads" || p == "uploads=") {
        st.created += 1;
        let id = format!("upload-{}", st.created);
        st.uploads.insert(id.clone(), BTreeMap::new());
        let body = format!(
            "<InitiateMultipartUploadResult><UploadId>{id}</UploadId></InitiateMultipartUploadResult>"
        );
        return Some(("200 OK", xml(), body));
    }
    let id = param("uploadId")?;
    if !st.uploads.contains_key(id) {
        let body = "<Error><Code>NoSuchUpload</Code><Message>no</Message></Error>";
        return Some(("404 Not Found", xml(), body.to_owned()));
    }
    match r.method.as_str() {
        "PUT" => {
            let number = param("partNumber")?.parse().ok()?;
            let headers = object_headers(&r.body);
            st.uploads.get_mut(id)?.insert(number, r.body.clone());
            Some(("200 OK", headers, String::new()))
        }
        "POST" => {
            if r.header("if-none-match") == Some("*") && st.objects.contains_key(object) {
                return Some(("412 Precondition Failed", Vec::new(), String::new()));
            }
            let bytes = match completed(&st.uploads[id], &r.body) {
                Ok(bytes) => bytes,
                Err(code) => {
                    let body = format!("<Error><Code>{code}</Code><Message>no</Message></Error>");
                    return Some(("400 Bad Request", xml(), body));
                }
            };
            st.uploads.remove(id);
            let etag = format!("{:x}", fingerprint(&bytes));
            st.objects.insert(object.to_owned(), bytes);
            let body = format!(
                "<CompleteMultipartUploadResult><ETag>{etag}</ETag></CompleteMultipartUploadResult>"
            );
            Some(("200 OK", xml(), body))
        }
        "DELETE" => {
            st.uploads.remove(id);
            Some(("204 No Content", Vec::new(), String::new()))
        }
        _ => None,
    }
}

/// CompleteMultipartUpload: the bytes of the parts `request` lists, or S3's error code. The list is in ascending
/// order, and each part in it was uploaded and has the ETag of its upload.
fn completed(parts: &BTreeMap<u32, Vec<u8>>, request: &[u8]) -> Result<Vec<u8>, &'static str> {
    let request = String::from_utf8_lossy(request);
    let mut bytes = Vec::new();
    let mut last = 0;
    for part in request.split("<Part>").skip(1) {
        let field = |name: &str| {
            let (_, rest) = part.split_once(&format!("<{name}>"))?;
            Some(rest.split_once(&format!("</{name}>"))?.0)
        };
        let number = field("PartNumber").and_then(|n| n.trim().parse::<u32>().ok());
        let (Some(number), Some(etag)) = (number, field("ETag")) else {
            return Err("MalformedXML");
        };
        if number <= last {
            return Err("InvalidPartOrder");
        }
        last = number;
        let etag = etag.replace("&quot;", "\"");
        let part = parts.get(&number).ok_or("InvalidPart")?;
        if etag.trim().trim_matches('"') != format!("{:x}", fingerprint(part)) {
            return Err("InvalidPart");
        }
        bytes.extend_from_slice(part);
    }
    if last == 0 {
        return Err("MalformedXML");
    }
    Ok(bytes)
}

/// DeleteObjects: removes every `<Key>` of `request` from `bucket` and lists each as deleted. Keys with XML
/// escapes are not decoded.
fn delete_objects(objects: &mut BTreeMap<String, Vec<u8>>, bucket: &str, request: &[u8]) -> String {
    let mut deleted = String::new();
    for part in String::from_utf8_lossy(request).split("<Key>").skip(1) {
        let Some((key, _)) = part.split_once("</Key>") else {
            continue;
        };
        objects.remove(&format!("{bucket}/{key}"));
        deleted.push_str(&format!("<Deleted><Key>{key}</Key></Deleted>"));
    }
    format!("<DeleteResult>{deleted}</DeleteResult>")
}

/// `%XX` decoding of a query value (`+` is not a space in S3's query).
fn decoded(v: &str) -> String {
    let bytes = v.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        let hex = bytes
            .get(i + 1..i + 3)
            .and_then(|h| std::str::from_utf8(h).ok())
            .and_then(|h| u8::from_str_radix(h, 16).ok());
        match (bytes[i], hex) {
            (b'%', Some(b)) => {
                out.push(b);
                i += 3;
            }
            (b, _) => {
                out.push(b);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn xml_text(v: &str) -> String {
    v.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

/// A ListObjectsV2 answer for `bucket` (`prefix`, `delimiter`, `start-after`; one page, never truncated).
fn list_v2(objects: &BTreeMap<String, Vec<u8>>, bucket: &str, query: &str) -> String {
    let param = |name: &str| {
        query
            .split('&')
            .find_map(|p| p.strip_prefix(name)?.strip_prefix('='))
            .map(decoded)
    };
    let prefix = param("prefix").unwrap_or_default();
    let delimiter = param("delimiter").filter(|d| !d.is_empty());
    let after = param("start-after").unwrap_or_default();
    let own = format!("{bucket}/");
    let keys: Vec<(&str, usize)> = objects
        .iter()
        .filter_map(|(k, v)| Some((k.strip_prefix(&own)?, v.len())))
        .filter(|(k, _)| k.starts_with(&prefix) && *k > after.as_str())
        .collect();
    let mut contents = String::new();
    let mut common = BTreeSet::new();
    for (key, size) in keys {
        if let Some(d) = &delimiter
            && let Some(at) = key[prefix.len()..].find(d.as_str())
        {
            common.insert(key[..prefix.len() + at + d.len()].to_owned());
            continue;
        }
        contents.push_str(&format!(
            "<Contents><Key>{}</Key><LastModified>2026-11-18T00:00:00.000Z</LastModified><ETag>\"e\"</ETag><Size>{size}</Size><StorageClass>STANDARD</StorageClass></Contents>",
            xml_text(key)
        ));
    }
    for p in common {
        contents.push_str(&format!(
            "<CommonPrefixes><Prefix>{}</Prefix></CommonPrefixes>",
            xml_text(&p)
        ));
    }
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult><Name>{}</Name><Prefix>{}</Prefix><KeyCount>0</KeyCount><MaxKeys>1000</MaxKeys><IsTruncated>false</IsTruncated>{contents}</ListBucketResult>",
        xml_text(bucket),
        xml_text(&prefix)
    )
}

/// Starts a stand-in on a loopback port that serves until the process ends.
///
/// # Panics
/// When no loopback port can be bound (test code only).
#[must_use]
pub fn serve_s3() -> S3Server {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let state = Arc::new(Mutex::new(State::default()));
    let shared = Arc::clone(&state);
    thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(stream) = stream else { break };
            let state = Arc::clone(&shared);
            thread::spawn(move || handle(stream, &state));
        }
    });
    S3Server { endpoint, state }
}

/// `krishiv_connectors_iceberg::testing::write_table`'s table written under `warehouse` (an `s3://bucket/...` URL) on
/// `s3`, every request signed with the access key id `key_id`. Call it off any async runtime: the writer runs one of
/// its own.
///
/// # Panics
/// When the write fails (test code only).
#[must_use]
pub fn write_s3_table(
    s3: &S3Server,
    warehouse: &str,
    key_id: &str,
) -> krishiv_connectors_iceberg::testing::WrittenTable {
    let mut settings = BTreeMap::new();
    for (k, v) in [
        ("fs.s3a.endpoint", s3.endpoint.as_str()),
        ("fs.s3a.region", "us-east-1"),
        ("fs.s3a.access.key", key_id),
        ("fs.s3a.secret.key", "writer-secret"),
    ] {
        settings.insert(k.to_owned(), v.to_owned());
    }
    krishiv_connectors_iceberg::testing::write_table_with(warehouse, move |sched| {
        std::sync::Arc::new(krishiv_exec::files::ObjectPaths::new(
            krishiv_store::StoreId::new("file://"),
            "/",
            Arc::clone(sched),
            Arc::new(krishiv_store::StoreRegistry::new(Arc::new(settings))),
        ))
    })
    .unwrap()
}

/// Whether this process has an S3 endpoint variable, which would stand in for the one a test leaves out and win over
/// the one it sets. Then this runs the test binary's test `name` again without them, and the caller returns; this
/// process's environment is never changed.
#[cfg(test)]
pub(crate) fn reran_without_s3_endpoint(name: &str) -> bool {
    let set: Vec<_> = std::env::vars_os()
        .map(|(key, _)| key)
        .filter(|key| {
            let key = key.to_string_lossy().to_ascii_uppercase();
            matches!(
                &*key,
                "AWS_ENDPOINT" | "AWS_ENDPOINT_URL" | "AWS_ENDPOINT_URL_S3"
            )
        })
        .collect();
    if set.is_empty() {
        return false;
    }
    let mut child = std::process::Command::new(std::env::current_exe().unwrap());
    for key in set {
        child.env_remove(key);
    }
    let out = child
        .args(["--exact", name, "--nocapture"])
        .output()
        .unwrap();
    let text = format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(out.status.success(), "{text}");
    assert!(text.contains("1 passed"), "the child ran nothing: {text}");
    true
}

#[cfg(test)]
#[test]
fn completion_takes_only_the_parts_it_lists() {
    let parts = BTreeMap::from([(1, b"a".to_vec()), (2, b"b".to_vec()), (3, b"c".to_vec())]);
    let complete = |listed: &[(u32, &[u8])]| {
        let part = |(n, bytes): &(u32, &[u8])| {
            let etag = format!("&quot;{:x}&quot;", fingerprint(bytes));
            format!("<Part><ETag>{etag}</ETag><PartNumber>{n}</PartNumber></Part>")
        };
        let listed: String = listed.iter().map(part).collect();
        completed(&parts, listed.as_bytes())
    };
    assert_eq!(complete(&[(1, b"a"), (3, b"c")]), Ok(b"ac".to_vec()));
    assert_eq!(complete(&[(2, b"b"), (1, b"a")]), Err("InvalidPartOrder"));
    assert_eq!(complete(&[(1, b"b")]), Err("InvalidPart"));
    assert_eq!(complete(&[(4, b"d")]), Err("InvalidPart"));
    assert_eq!(complete(&[]), Err("MalformedXML"));
}

#[cfg(test)]
#[test]
fn ranges() {
    assert_eq!(range("bytes=0-3", 10), Some((0, 4)));
    assert_eq!(range("bytes=4-", 10), Some((4, 10)));
    assert_eq!(range("bytes=-3", 10), Some((7, 10)));
    assert_eq!(range("bytes=8-20", 10), Some((8, 10)));
    assert_eq!(range("bytes=10-", 10), None);
}
