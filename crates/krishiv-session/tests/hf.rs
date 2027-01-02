// SPDX-License-Identifier: Apache-2.0
//! `hf://` against a loopback Hub: named files, directories, globs and `@~parquet` listed through the
//! tree API (with its `Link` paging), and `PATH_NOT_FOUND` for what is not there. A write is one
//! commit: `preupload`, the LFS upload, then `commit` with the branch's commit as its parent.

#![cfg(test)]
#![cfg(feature = "cloud")]

use std::io::{BufRead, BufReader, Read, Write};
use std::sync::{Arc, Mutex};

use arrow_array::cast::AsArray;
use futures::executor::block_on;
use krishiv_common::error::ErrorClass;
use krishiv_session::Session;

const FILES: [(&str, &str); 4] = [
    ("data/a.csv", "1\n2\n"),
    ("data/b.csv", "3\n"),
    ("data/sub dir/c.csv", "4\n"),
    ("other.csv", "9\n"),
];

fn decode(text: &str) -> String {
    text.replace("%2F", "/").replace("%20", " ")
}

/// The commit every branch of `acme/tiny` is at.
const COMMIT: &str = "0123456789abcdef0123456789abcdef01234567";
const MODIFIED: &str = "Tue, 01 Dec 2026 00:00:00 GMT";

/// The headers of a request that change the answer.
#[derive(Default)]
struct Asked {
    range: Option<String>,
    if_match: Option<String>,
    if_unmodified_since: Option<String>,
    body: Vec<u8>,
}

/// The write side of the Hub: CSV files go through LFS, the rest inline in the commit. A commit
/// to the branch `moved` finds it changed.
fn write_answer(port: u16, path: &str, body: &[u8]) -> (u16, String, Vec<u8>) {
    let ok = |json: String| (200, String::new(), json.into_bytes());
    let text = String::from_utf8_lossy(body);
    if let Some(answer) = odd_answer(port, path, &text) {
        return answer;
    }
    if path.contains("/preupload/") {
        let mode = if text.contains(".csv\"") {
            "lfs"
        } else {
            "regular"
        };
        return ok(format!("{{\"files\":[{{\"uploadMode\":\"{mode}\"}}]}}"));
    }
    if path.ends_with("/info/lfs/objects/batch") {
        let oid = text
            .split_once("\"oid\":\"")
            .and_then(|(_, rest)| rest.split_once('"'))
            .map_or("", |(oid, _)| oid);
        return ok(format!(
            "{{\"objects\":[{{\"oid\":\"{oid}\",\"actions\":{{\"upload\":\
             {{\"href\":\"http://127.0.0.1:{port}/upload\"}}}}}}]}}"
        ));
    }
    if path == "/upload" {
        return ok(String::new());
    }
    match path.strip_prefix("/api/datasets/acme/tiny/commit/") {
        Some("moved") => (412, String::new(), Vec::new()),
        Some(_) => ok("{}".to_owned()),
        None => (404, String::new(), Vec::new()),
    }
}

/// The datasets `acme/{kind}`, whose LFS answers are the unusual ones.
fn odd_answer(port: u16, path: &str, text: &str) -> Option<(u16, String, Vec<u8>)> {
    let ok = |json: String| Some((200, String::new(), json.into_bytes()));
    let base = format!("http://127.0.0.1:{port}");
    if let Some(part) = path.strip_prefix("/part/") {
        let etag = if part.starts_with("noetag") {
            String::new()
        } else {
            "ETag: \"e\"\r\n".to_owned()
        };
        return Some((200, etag, Vec::new()));
    }
    if path == "/complete" || path == "/verify" {
        return ok("{}".to_owned());
    }
    let (kind, rest) = path
        .strip_prefix("/api/datasets/acme/")
        .or_else(|| path.strip_prefix("/datasets/acme/"))?
        .split_once('/')?;
    let kind = kind.trim_end_matches(".git");
    if kind == "tiny" {
        return None;
    }
    if rest.starts_with("commit/") {
        return ok("{}".to_owned());
    }
    if rest.starts_with("preupload/") {
        return ok(match kind {
            "ignored" => "{\"files\":[{\"shouldIgnore\":true}]}".to_owned(),
            "nomode" => "{\"files\":[{}]}".to_owned(),
            "garbled" => "not json".to_owned(),
            _ => "{\"files\":[{\"uploadMode\":\"lfs\"}]}".to_owned(),
        });
    }
    let oid = text
        .split_once("\"oid\":\"")
        .and_then(|(_, rest)| rest.split_once('"'))
        .map_or("", |(oid, _)| oid);
    let actions = match kind {
        // Two parts of the two bytes of `7\n`, then a verification.
        "parts" | "noetag" => format!(
            "{{\"upload\":{{\"href\":\"{base}/complete\",\"header\":{{\"chunk_size\":\"1\",\
             \"1\":\"{base}/part/{kind}-1\",\"2\":\"{base}/part/{kind}-2\"}}}},\
             \"verify\":{{\"href\":\"{base}/verify\"}}}}"
        ),
        "badsize" => format!(
            "{{\"upload\":{{\"href\":\"{base}/complete\",\"header\":{{\"chunk_size\":\"x\"}}}}}}"
        ),
        "nourl" => "{\"upload\":{}}".to_owned(),
        // The Hub holds the object already.
        "held" => "{}".to_owned(),
        _ => return ok("{\"objects\":[{\"error\":{\"code\":422}}]}".to_owned()),
    };
    ok(format!(
        "{{\"objects\":[{{\"oid\":\"{oid}\",\"actions\":{actions}}}]}}"
    ))
}

/// The status, extra headers and body of one request.
fn answer(port: u16, method: &str, target: &str, asked: &Asked) -> (u16, String, Vec<u8>) {
    let none = (404, String::new(), Vec::new());
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
    if method == "POST" || method == "PUT" {
        return write_answer(port, path, &asked.body);
    }
    // Listing refusals, and a next page on another host.
    if let Some(rest) = path.strip_prefix("/api/datasets/acme/") {
        let other = "Link: <http://localhost:1/next>; rel=\"next\"\r\n".to_owned();
        match rest.split('/').next() {
            Some("locked") => return (401, String::new(), Vec::new()),
            Some("gated") => return (403, String::new(), Vec::new()),
            Some("leaky") if path.contains("/tree/") => return (200, other, b"[]".to_vec()),
            _ => {}
        }
    }
    if path.starts_with("/api/datasets/acme/") && path.contains("/revision/") {
        let body = format!("{{\"sha\":\"{COMMIT}\"}}");
        return (200, String::new(), body.into_bytes());
    }
    if let Some(rest) = path.strip_prefix("/api/datasets/acme/tiny/tree/") {
        let (_, dir) = rest.split_once('/').unwrap_or((rest, ""));
        let dir = decode(dir);
        let recursive = query.contains("recursive=true");
        let mut entries: Vec<(String, Option<usize>)> = Vec::new();
        for (file, body) in FILES {
            let Some(below) = (if dir.is_empty() {
                Some(file)
            } else {
                file.strip_prefix(&dir).and_then(|r| r.strip_prefix('/'))
            }) else {
                continue;
            };
            let base = &file[..file.len() - below.len()];
            let parts: Vec<&str> = below.split('/').collect();
            for depth in 1..parts.len() {
                if recursive || depth == 1 {
                    entries.push((format!("{base}{}", parts[..depth].join("/")), None));
                }
            }
            if recursive || parts.len() == 1 {
                entries.push((file.to_owned(), Some(body.len())));
            }
        }
        entries.sort();
        entries.dedup();
        if entries.is_empty() {
            return none;
        }
        // One entry to a page.
        let at: usize = query
            .split_once("&cursor=")
            .map_or(0, |(_, c)| c.parse().unwrap());
        let (name, size) = &entries[at];
        let kind = match size {
            Some(size) => format!("\"type\":\"file\",\"size\":{size},\"oid\":\"{name}\""),
            None => "\"type\":\"directory\"".to_owned(),
        };
        let link = if at + 1 < entries.len() {
            let query = query.split("&cursor=").next().unwrap();
            format!(
                "Link: <http://127.0.0.1:{port}{path}?{query}&cursor={}>; rel=\"next\"\r\n",
                at + 1
            )
        } else {
            String::new()
        };
        let body = format!("[{{{kind},\"path\":\"{name}\"}}]");
        return (200, link, body.into_bytes());
    }
    let Some(rest) = path.strip_prefix("/datasets/acme/tiny/resolve/") else {
        return none;
    };
    let Some((_, file)) = rest.split_once('/') else {
        return none;
    };
    let file = decode(file);
    if file == "secret.csv" {
        return (403, String::new(), Vec::new());
    }
    let Some((_, body)) = FILES.iter().find(|(name, _)| *name == file) else {
        // The real Hub answers a directory with 403.
        let dir = format!("{file}/");
        if FILES.iter().any(|(name, _)| name.starts_with(&dir)) {
            return (403, String::new(), Vec::new());
        }
        return none;
    };
    let body = body.as_bytes();
    // Preconditions as the Hub's CDN applies them: its `ETag` is not the tree's object id.
    let etag = format!("\"{}\"", body.len());
    let stale = asked.if_match.as_ref().is_some_and(|tag| *tag != etag)
        || asked
            .if_unmodified_since
            .as_ref()
            .is_some_and(|since| since != MODIFIED);
    if stale {
        return (412, String::new(), Vec::new());
    }
    let modified = format!("Last-Modified: {MODIFIED}\r\nETag: {etag}\r\n");
    match asked
        .range
        .as_deref()
        .and_then(|r| r.strip_prefix("bytes="))
    {
        Some(range) if method == "GET" => {
            let (from, to) = range.split_once('-').unwrap();
            let from: usize = from.parse().unwrap();
            let to = to
                .parse::<usize>()
                .unwrap_or(usize::MAX)
                .min(body.len() - 1);
            let head = format!(
                "{modified}Content-Range: bytes {from}-{to}/{}\r\n",
                body.len()
            );
            (206, head, body[from..=to].to_vec())
        }
        _ => (200, modified, body.to_vec()),
    }
}

/// A loopback Hub; logs the request lines.
fn serve() -> (u16, Arc<Mutex<Vec<String>>>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let log = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&log);
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let seen = Arc::clone(&seen);
            std::thread::spawn(move || {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).unwrap_or(0) == 0 {
                        return;
                    }
                    let request = line.trim().to_owned();
                    let mut asked = Asked::default();
                    let mut length = 0;
                    loop {
                        let mut h = String::new();
                        if reader.read_line(&mut h).unwrap_or(0) == 0 || h.trim().is_empty() {
                            break;
                        }
                        if let Some((name, value)) = h.split_once(':') {
                            if name.eq_ignore_ascii_case("content-length") {
                                length = value.trim().parse().unwrap();
                            }
                            let field = match name.to_ascii_lowercase().as_str() {
                                "range" => &mut asked.range,
                                "if-match" => &mut asked.if_match,
                                "if-unmodified-since" => &mut asked.if_unmodified_since,
                                _ => continue,
                            };
                            *field = Some(value.trim().to_owned());
                        }
                    }
                    asked.body = vec![0; length];
                    if reader.read_exact(&mut asked.body).is_err() {
                        return;
                    }
                    // A request line, then the body of what was sent.
                    let sent = String::from_utf8_lossy(&asked.body);
                    seen.lock().unwrap().push(format!("{request}\n{sent}"));
                    let mut words = request.split(' ');
                    let method = words.next().unwrap();
                    let target = words.next().unwrap();
                    let (status, headers, body) = answer(port, method, target, &asked);
                    let head = format!(
                        "HTTP/1.1 {status} X\r\n{headers}Content-Length: {}\r\n\r\n",
                        body.len()
                    );
                    let body = if method == "HEAD" { &[][..] } else { &body };
                    if stream.write_all(head.as_bytes()).is_err() || stream.write_all(body).is_err()
                    {
                        return;
                    }
                }
            });
        }
    });
    (port, log)
}

fn session(port: u16) -> Session {
    Session::builder()
        .config("fs.hf.endpoint", format!("http://127.0.0.1:{port}"))
        .build()
        .unwrap()
}

/// The values of the one column of the CSV files at `path`, sorted.
fn values(s: &Session, path: &str) -> Vec<String> {
    let batches = block_on(s.read().csv([path]).collect()).unwrap();
    let mut values = Vec::new();
    for batch in &batches {
        let column = batch.column(0);
        match column.as_string_view_opt() {
            // A null row is a wrong row: fail on it.
            Some(c) => values.extend(c.iter().map(|v| v.unwrap().to_owned())),
            None => values.extend(
                column
                    .as_string::<i32>()
                    .iter()
                    .map(|v| v.unwrap().to_owned()),
            ),
        }
    }
    values.sort();
    values
}

#[test]
fn a_directory_a_glob_and_the_parquet_branch_are_listed() {
    let (port, log) = serve();
    let s = session(port);
    assert_eq!(values(&s, "hf://datasets/acme/tiny/data/a.csv"), ["1", "2"]);
    assert_eq!(
        values(&s, "hf://datasets/acme/tiny/data/*.csv"),
        ["1", "2", "3"]
    );
    assert_eq!(values(&s, "hf://datasets/acme/tiny/data/sub dir"), ["4"]);
    assert_eq!(
        values(&s, "hf://datasets/acme/tiny@~parquet/data/"),
        ["1", "2", "3"]
    );
    let seen = log.lock().unwrap();
    assert!(
        seen.iter()
            .any(|r| r.contains("/revision/refs%2Fconvert%2Fparquet?expand=sha")),
        "{seen:?}"
    );
    // A listed file is read at the listed commit, not at the branch, which can move.
    let pinned = format!("/resolve/{COMMIT}/data/b.csv");
    assert!(seen.iter().any(|r| r.contains(&pinned)), "{seen:?}");
}

#[test]
fn a_missing_hf_path_is_path_not_found_in_any_scheme_case() {
    let (port, _) = serve();
    let s = session(port);
    for path in [
        "hf://datasets/acme/tiny/missing.parquet",
        "HF://datasets/acme/tiny/missing.parquet",
        "hf://datasets/acme/tiny/nodir/",
    ] {
        let err = block_on(s.read().parquet([path]).collect()).unwrap_err();
        assert_eq!(err.error_class(), ErrorClass::PathNotFound, "{path}: {err}");
    }
}

#[test]
fn a_refused_listing_missing_or_private_and_a_next_page_on_another_host_are_errors() {
    let (port, log) = serve();
    let s = session(port);
    for (name, needle) in [
        // A refusal names its kind only; the status and path are logged.
        ("locked", "KRISHIV_OBJECT_STORE_ACCESS_DENIED"),
        ("gated", "KRISHIV_OBJECT_STORE_ACCESS_DENIED"),
        ("leaky", "another host"),
    ] {
        let path = format!("hf://datasets/acme/{name}/data/");
        let err = block_on(s.read().csv([path.as_str()]).collect()).unwrap_err();
        assert!(err.to_string().contains(needle), "{name}: {err}");
    }
    let seen = log.lock().unwrap();
    assert!(seen.iter().all(|r| !r.contains("/next")), "{seen:?}");
}

fn write(s: &Session, mode: &str, path: &str) -> Result<(), krishiv_common::error::KrishivError> {
    block_on(async {
        let df = s.sql("SELECT 7 AS a").await?;
        let writer = df.write().option("fs.hf.token", "t").mode(mode);
        writer.csv(path).await
    })
}

/// The body of each commit, in order.
fn commits(log: &Mutex<Vec<String>>) -> Vec<String> {
    let seen = log.lock().unwrap();
    seen.iter()
        .filter_map(|r| r.split_once('\n'))
        .filter(|(line, _)| line.contains("/commit/"))
        .map(|(_, body)| body.to_owned())
        .collect()
}

#[test]
fn a_write_is_one_commit_on_the_commit_it_started_from() {
    let (port, log) = serve();
    let s = session(port);
    write(&s, "append", "hf://datasets/acme/tiny/out").unwrap();
    let sent = commits(&log);
    assert_eq!(sent.len(), 1, "{sent:?}");
    assert!(
        sent[0].contains(&format!("\"parentCommit\":\"{COMMIT}\"")),
        "{sent:?}"
    );
    assert!(sent[0].contains("\"lfsFile\""), "{sent:?}");
    assert!(sent[0].contains("out/_SUCCESS"), "{sent:?}");
    assert!(!sent[0].contains("deletedFile"), "{sent:?}");
}

#[test]
fn an_overwrite_deletes_the_old_files_in_the_same_commit() {
    let (port, log) = serve();
    let s = session(port);
    write(&s, "overwrite", "hf://datasets/acme/tiny/data").unwrap();
    let sent = commits(&log);
    assert_eq!(sent.len(), 1, "{sent:?}");
    for old in ["data/a.csv", "data/b.csv", "data/sub dir/c.csv"] {
        let deleted = format!("\"deletedFile\",\"value\":{{\"path\":\"{old}\"}}");
        assert!(sent[0].contains(&deleted), "{old}: {sent:?}");
    }
    assert!(!sent[0].contains("\"path\":\"other.csv\""), "{sent:?}");
}

#[test]
fn a_branch_that_moved_fails_the_write() {
    let (port, _) = serve();
    let s = session(port);
    let err = write(&s, "append", "hf://datasets/acme/tiny@moved/out").unwrap_err();
    assert!(err.to_string().contains("branch changed"), "{err}");
}

#[test]
fn a_large_file_goes_up_in_parts_and_is_verified() {
    let (port, log) = serve();
    let s = session(port);
    write(&s, "append", "hf://datasets/acme/parts/out").unwrap();
    let seen = log.lock().unwrap();
    for line in ["PUT /part/parts-1", "PUT /part/parts-2", "POST /verify"] {
        assert!(seen.iter().any(|r| r.starts_with(line)), "{line}: {seen:?}");
    }
    let done = seen.iter().find(|r| r.starts_with("POST /complete"));
    assert!(done.unwrap().contains("\"partNumber\":2"), "{seen:?}");
}

#[test]
fn a_file_the_hub_holds_is_committed_without_an_upload() {
    let (port, log) = serve();
    let s = session(port);
    write(&s, "append", "hf://datasets/acme/held/out").unwrap();
    assert!(commits(&log)[0].contains("\"lfsFile\""));
    let seen = log.lock().unwrap();
    assert!(seen.iter().all(|r| !r.starts_with("PUT ")), "{seen:?}");
}

#[test]
fn an_upload_the_hub_answers_wrongly_fails_without_a_commit() {
    let (port, log) = serve();
    let s = session(port);
    for (kind, needle) in [
        ("ignored", ".gitignore"),
        ("nomode", "no upload mode"),
        ("garbled", "not JSON"),
        ("noetag", "no ETag"),
        ("badsize", "bad part size"),
        ("nourl", "no upload URL"),
        ("refused", "refused the object"),
    ] {
        let path = format!("hf://datasets/acme/{kind}/out");
        let err = write(&s, "append", &path).unwrap_err();
        assert!(format!("{err:?}").contains(needle), "{kind}: {err:?}");
    }
    assert!(commits(&log).is_empty());
}
