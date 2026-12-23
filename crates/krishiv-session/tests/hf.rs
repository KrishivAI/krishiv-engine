// SPDX-License-Identifier: Apache-2.0
//! `hf://` against a loopback Hub: named files, directories, globs and `@~parquet` listed through the
//! tree API (with its `Link` paging), and `PATH_NOT_FOUND` for what is not there.

#![cfg(test)]
#![cfg(feature = "cloud")]

use std::io::{BufRead, BufReader, Write};
use std::sync::{Arc, Mutex};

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
}

/// The status, extra headers and body of one request.
fn answer(port: u16, method: &str, target: &str, asked: &Asked) -> (u16, String, Vec<u8>) {
    let none = (404, String::new(), Vec::new());
    let (path, query) = target.split_once('?').unwrap_or((target, ""));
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
                    loop {
                        let mut h = String::new();
                        if reader.read_line(&mut h).unwrap_or(0) == 0 || h.trim().is_empty() {
                            break;
                        }
                        if let Some((name, value)) = h.split_once(':') {
                            let field = match name.to_ascii_lowercase().as_str() {
                                "range" => &mut asked.range,
                                "if-match" => &mut asked.if_match,
                                "if-unmodified-since" => &mut asked.if_unmodified_since,
                                _ => continue,
                            };
                            *field = Some(value.trim().to_owned());
                        }
                    }
                    seen.lock().unwrap().push(request.clone());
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

fn rows(s: &Session, path: &str) -> usize {
    let batches = block_on(s.read().csv([path]).collect()).unwrap();
    batches.iter().map(arrow_array::RecordBatch::num_rows).sum()
}

#[test]
fn a_directory_a_glob_and_the_parquet_branch_are_listed() {
    let (port, log) = serve();
    let s = session(port);
    assert_eq!(rows(&s, "hf://datasets/acme/tiny/data/a.csv"), 2);
    assert_eq!(rows(&s, "hf://datasets/acme/tiny/data/*.csv"), 3);
    assert_eq!(rows(&s, "hf://datasets/acme/tiny/data/sub dir"), 1);
    assert_eq!(rows(&s, "hf://datasets/acme/tiny@~parquet/data/"), 3);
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
        ("locked", "401"),
        ("gated", "403"),
        ("leaky", "another host"),
    ] {
        let path = format!("hf://datasets/acme/{name}/data/");
        let err = block_on(s.read().csv([path.as_str()]).collect()).unwrap_err();
        assert!(err.to_string().contains(needle), "{name}: {err}");
    }
    let seen = log.lock().unwrap();
    assert!(seen.iter().all(|r| !r.contains("/next")), "{seen:?}");
}
