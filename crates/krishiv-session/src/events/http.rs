// SPDX-License-Identifier: Apache-2.0
//! EN-B1: the HTTP sender of the event file (experimental; design `P3-EN-B-usage-delivery.md` §3).
//!
//! The sender adds no memory queue. It follows the segments [`super::JsonLinesSink`] writes under
//! `krishiv.events.file.path` and posts their lines in order, so a receiver that is down or an engine restart
//! loses nothing still on disk. A cursor `(ring, segment, offset)` moves after a `2xx`; every request names the
//! byte range it carries (`Krishiv-Ring`, `Krishiv-From`, `Krishiv-To`) so the receiver can tell a repeat from
//! a gap. Nothing here runs on a query's thread and nothing is shared with the event bus but the segment files.
//!
//! * [`Settings`] reads and validates the keys at startup.
//! * [`Cursor`] and [`next_batch`] read the segments; [`Sender`] holds the retry rules and talks to a
//!   [`Transport`] (a `reqwest` client in production, a fake in the tests).
//! * [`HttpSink`] is the bus's handle: it accepts no event and stops the thread when the bus shuts down.

use std::io::{Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::thread::JoinHandle;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use krishiv_common::config::{self as c, Config, ConfigValue};
use krishiv_common::error::{KrishivError, KrishivInvalidConfigValue};
use sha2::{Digest, Sha256};

use super::{EngineEvent, EventKindTag, EventSink, list_segments, segment_file};

/// Most events in one request.
const MAX_EVENTS: usize = 500;
/// Most bytes in one request.
const MAX_BODY: usize = 4 << 20;
/// How often the end of the newest segment is looked at again.
const POLL: Duration = Duration::from_secs(1);
/// The first retry delay; it doubles up to [`BACKOFF_MAX`].
const BACKOFF_START: Duration = Duration::from_secs(1);
const BACKOFF_MAX: Duration = Duration::from_secs(60);
/// Longest wait a `Retry-After` can ask for.
const RETRY_AFTER_MAX: Duration = Duration::from_secs(600);
/// Single refused lines skipped in a row before the sender holds the cursor instead.
const MAX_SKIPS_IN_A_ROW: u32 = 3;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// Version of the cursor file.
const CURSOR_VERSION: u64 = 1;

/// Which events are posted.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Kinds {
    /// `finished`, `cancelled` and `progress`.
    Usage,
    /// Every event.
    All,
}

impl Kinds {
    fn wants(self, kind: &str) -> bool {
        match self {
            Self::All => true,
            Self::Usage => matches!(kind, "finished" | "cancelled" | "progress"),
        }
    }
}

/// The validated keys of the sender.
#[derive(Debug, Clone)]
pub(crate) struct Settings {
    pub(crate) endpoint: String,
    pub(crate) token_file: PathBuf,
    pub(crate) ca_file: Option<PathBuf>,
    pub(crate) kinds: Kinds,
    /// `krishiv.events.file.path`, the segments the sender follows.
    pub(crate) prefix: PathBuf,
}

fn bad(key: &str, value: &str, reason: impl Into<String>) -> KrishivError {
    KrishivError::from(KrishivInvalidConfigValue {
        value: format!("'{value}'"),
        key: format!("\"{key}\""),
        reason: reason.into(),
    })
}

fn string_of(config: &Config, entry: &'static c::ConfigEntry) -> Option<String> {
    config
        .get(entry)
        .and_then(|v| v.as_str().map(str::to_owned))
        .filter(|s| !s.is_empty())
}

impl Settings {
    /// The sender's settings, or `None` when `krishiv.experimental.events.http` is off.
    ///
    /// # Errors
    /// The gate is on and the endpoint, the token file or the event file prefix is missing or refused.
    pub(crate) fn from_config(config: &Config) -> Result<Option<Self>, KrishivError> {
        if !krishiv_common::experimental::is_enabled(config, "events.http") {
            return Ok(None);
        }
        let key = c::EVENTS_HTTP_ENDPOINT.key;
        let endpoint = string_of(config, &c::EVENTS_HTTP_ENDPOINT)
            .ok_or_else(|| bad(key, "", "the HTTP sender needs an endpoint"))?;
        check_endpoint(&endpoint)?;
        let prefix = string_of(config, &c::EVENTS_FILE_PATH).ok_or_else(|| {
            bad(
                c::EVENTS_FILE_PATH.key,
                "",
                "the HTTP sender follows the event file and needs this key",
            )
        })?;
        let token_file = string_of(config, &c::EVENTS_HTTP_TOKEN_FILE).ok_or_else(|| {
            bad(
                c::EVENTS_HTTP_TOKEN_FILE.key,
                "",
                "the HTTP sender needs a token file",
            )
        })?;
        let kinds = match config
            .get(&c::EVENTS_HTTP_KINDS)
            .and_then(ConfigValue::as_str)
            .unwrap_or("usage")
        {
            "usage" => Kinds::Usage,
            "all" => Kinds::All,
            other => {
                return Err(bad(
                    c::EVENTS_HTTP_KINDS.key,
                    other,
                    "expected usage or all",
                ));
            }
        };
        Ok(Some(Self {
            endpoint,
            token_file: PathBuf::from(token_file),
            ca_file: string_of(config, &c::EVENTS_HTTP_CA_FILE).map(PathBuf::from),
            kinds,
            prefix: PathBuf::from(prefix),
        }))
    }
}

/// `https` only, `http` to a loopback host, no user-info.
fn check_endpoint(endpoint: &str) -> Result<(), KrishivError> {
    let key = c::EVENTS_HTTP_ENDPOINT.key;
    // The value is never echoed: it may carry user-info.
    let url = url::Url::parse(endpoint).map_err(|_| bad(key, "<unparsable>", "not a URL"))?;
    if !url.username().is_empty() || url.password().is_some() {
        return Err(bad(key, "<redacted>", "a URL with user-info is refused"));
    }
    let loopback = match url.host() {
        Some(url::Host::Domain(d)) => d.eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(a)) => a.is_loopback(),
        Some(url::Host::Ipv6(a)) => a.is_loopback(),
        None => false,
    };
    match url.scheme() {
        "https" => Ok(()),
        "http" if loopback => Ok(()),
        _ => Err(bad(
            key,
            "<redacted>",
            "only https, or http to a loopback address, is allowed",
        )),
    }
}

/// Where the sender stands: the first byte not yet acknowledged.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Cursor {
    /// Random id of this cursor file's life; a receiver keeps one position per ring.
    pub(crate) ring: String,
    pub(crate) segment: u64,
    pub(crate) offset: u64,
    /// Hash of the segment's first line (at most 64 bytes), set once a line of it was sent. A segment number reused after
    /// the files were deleted has another first line: the cursor then starts a new ring instead of skipping events.
    pub(crate) head: Option<String>,
}

impl Cursor {
    fn fresh(segment: u64) -> Self {
        let mut hash = Sha256::new();
        hash.update(
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| d.as_nanos())
                .to_le_bytes(),
        );
        hash.update(std::process::id().to_le_bytes());
        let local = 0_u8;
        hash.update((std::ptr::from_ref(&local) as usize).to_le_bytes());
        let digest = hash.finalize();
        let ring = digest.iter().take(8).fold(String::new(), |mut s, b| {
            s.push_str(&format!("{b:02x}"));
            s
        });
        Self {
            ring,
            segment,
            offset: 0,
            head: None,
        }
    }

    fn path(prefix: &Path) -> PathBuf {
        let mut name = prefix.as_os_str().to_owned();
        name.push(".http-cursor");
        PathBuf::from(name)
    }

    /// The saved cursor; `None` when it is missing, unreadable or of another version.
    pub(crate) fn load(prefix: &Path) -> Option<Self> {
        let text = std::fs::read_to_string(Self::path(prefix)).ok()?;
        let v: serde_json::Value = serde_json::from_str(&text).ok()?;
        if v.get("version")?.as_u64()? != CURSOR_VERSION {
            return None;
        }
        Some(Self {
            ring: v.get("ring")?.as_str()?.to_owned(),
            segment: v.get("segment")?.as_u64()?,
            offset: v.get("offset")?.as_u64()?,
            head: v.get("head").and_then(|h| h.as_str()).map(str::to_owned),
        })
    }

    /// Writes the cursor through a temporary file and a rename.
    ///
    /// # Errors
    /// The file cannot be written.
    pub(crate) fn save(&self, prefix: &Path) -> std::io::Result<()> {
        let path = Self::path(prefix);
        let tmp = path.with_extension("http-cursor.tmp");
        let body = serde_json::json!({
            "version": CURSOR_VERSION,
            "ring": self.ring,
            "segment": self.segment,
            "offset": self.offset,
            "head": self.head,
        });
        let mut f = std::fs::File::create(&tmp)?;
        f.write_all(body.to_string().as_bytes())?;
        f.sync_all()?;
        std::fs::rename(&tmp, &path)
    }

    fn position(&self) -> String {
        format!("{}:{}", self.segment, self.offset)
    }
}

/// One request's worth of lines.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Batch {
    /// The wanted lines, newline-terminated; empty when every line of the range was filtered out.
    pub(crate) body: Vec<u8>,
    /// Lines in `body`.
    pub(crate) events: usize,
    /// The first byte after the range.
    pub(crate) to: (u64, u64),
    /// Lines of the range, filtered or not (a single line is the unit of the skip rule).
    pub(crate) lines: usize,
}

/// What reading the segments found besides a batch.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct Gaps {
    /// Segments removed by rotation before they were sent.
    pub(crate) lost_segments: u64,
    /// Unterminated tails of closed segments, skipped.
    pub(crate) skipped_tails: u64,
    /// Lines longer than the largest request body, skipped (they could never be sent).
    pub(crate) oversized: u64,
}

/// The next batch after `cursor` (moved past segments that are gone or finished), at most `max_events` lines.
/// `held` keeps the segment last read open: rotation may remove it before the end of it is sent.
///
/// # Errors
/// A segment cannot be read.
pub(crate) fn next_batch(
    prefix: &Path,
    cursor: &mut Cursor,
    kinds: Kinds,
    max_events: usize,
    gaps: &mut Gaps,
    held: &mut Option<(u64, std::fs::File)>,
) -> std::io::Result<Option<Batch>> {
    loop {
        let segments = list_segments(prefix)?;
        let Some(&newest) = segments.last() else {
            return Ok(None);
        };
        if cursor.segment > newest {
            // The directory was emptied or the cursor is from another life: start again, with a new ring.
            *cursor = Cursor::fresh(segments[0]);
            continue;
        }
        let listed = segments.contains(&cursor.segment);
        let kept = match held {
            Some((n, file)) if !listed && *n == cursor.segment => Some(file.try_clone()?),
            _ => None,
        };
        if !listed && kept.is_none() {
            // Rotation removed it before it was sent.
            let Some(&next) = segments.iter().find(|n| **n > cursor.segment) else {
                return Ok(None);
            };
            // Every number between the cursor and the next kept segment was removed.
            gaps.lost_segments += next.saturating_sub(cursor.segment).max(1);
            cursor.segment = next;
            cursor.offset = 0;
            cursor.head = None;
            continue;
        }
        let mut file = if let Some(file) = kept {
            file
        } else {
            let file = std::fs::File::open(segment_file(prefix, cursor.segment))?;
            *held = Some((cursor.segment, file.try_clone()?));
            file
        };
        let len = file.metadata()?.len();
        if cursor.offset > len {
            // The sink cut a failed write back: what was sent past the cut is not in the file any more.
            cursor.offset = len;
        }
        cursor.offset = line_start(&mut file, cursor.offset)?;
        if cursor.offset > 0 {
            let now = segment_head(&mut file)?;
            match (&cursor.head, now) {
                (Some(saved), Some(now)) if *saved != now => {
                    // The segment number was reused by new files: this is another life of the directory.
                    *cursor = Cursor::fresh(cursor.segment);
                    continue;
                }
                (None, now) => cursor.head = now,
                _ => {}
            }
        }
        file.seek(SeekFrom::Start(cursor.offset))?;
        let mut raw = Vec::new();
        (&mut file)
            .take((MAX_BODY as u64).saturating_add(1))
            .read_to_end(&mut raw)?;
        let is_newest = cursor.segment == newest;
        let (body, events, lines, used) = cut_lines(&raw, kinds, max_events);
        if used == 0 && raw.len() > MAX_BODY && !raw[..MAX_BODY].contains(&b'\n') {
            // One line is longer than a request body can be: skip it once its end is written.
            if let Some(end) = line_end(&mut file, cursor.offset)? {
                gaps.oversized += 1;
                cursor.offset = end;
                continue;
            }
            // Unfinished: the writer may still add to the newest segment. A closed one never
            // will, so it is skipped below as a tail.
            if is_newest {
                return Ok(None);
            }
        }
        if used == 0 {
            if is_newest {
                return Ok(None);
            }
            // A closed segment: whatever is left has no newline (a crash), skip it.
            if !raw.is_empty() {
                gaps.skipped_tails += 1;
            }
            let next = segments.iter().copied().find(|n| *n > cursor.segment);
            let Some(next) = next else { return Ok(None) };
            // Segments removed between a held one and the next kept one were never read.
            gaps.lost_segments += next.saturating_sub(cursor.segment + 1);
            cursor.segment = next;
            cursor.offset = 0;
            cursor.head = None;
            continue;
        }
        return Ok(Some(Batch {
            body,
            events,
            to: (cursor.segment, cursor.offset + used as u64),
            lines,
        }));
    }
}

/// `offset`, or the start of the line it falls in when the byte before it is not a newline: the sink cut the
/// segment back and wrote other lines past the old end, so the saved offset points into the middle of one. The line
/// is sent again; a repeat is safe, a start inside a line is not. Looks back at most 64 KiB.
fn line_start(file: &mut std::fs::File, offset: u64) -> std::io::Result<u64> {
    if offset == 0 {
        return Ok(0);
    }
    let from = offset.saturating_sub(64 << 10);
    file.seek(SeekFrom::Start(from))?;
    let mut window = vec![0_u8; usize::try_from(offset - from).unwrap_or(0)];
    file.read_exact(&mut window)?;
    if window.last() == Some(&b'\n') {
        return Ok(offset);
    }
    Ok(match window.iter().rposition(|b| *b == b'\n') {
        Some(i) => from + i as u64 + 1,
        None if from == 0 => 0,
        None => offset,
    })
}

/// Hash of the first line of the segment, at most its first 64 bytes; `None` while the line is shorter and unfinished.
fn segment_head(file: &mut std::fs::File) -> std::io::Result<Option<String>> {
    let mut buf = [0_u8; 64];
    file.seek(SeekFrom::Start(0))?;
    let mut got = 0;
    while got < buf.len() {
        let n = file.read(&mut buf[got..])?;
        if n == 0 {
            break;
        }
        got += n;
    }
    let cut = match buf[..got].iter().position(|b| *b == b'\n') {
        Some(i) => i + 1,
        None if got == buf.len() => got,
        None => return Ok(None),
    };
    let digest = Sha256::digest(&buf[..cut]);
    Ok(Some(digest.iter().take(8).fold(
        String::new(),
        |mut s, b| {
            s.push_str(&format!("{b:02x}"));
            s
        },
    )))
}

/// The offset after the next newline at or past `from`; `None` when the file has none yet.
fn line_end(file: &mut std::fs::File, from: u64) -> std::io::Result<Option<u64>> {
    file.seek(SeekFrom::Start(from))?;
    let mut buf = vec![0_u8; 64 << 10];
    let mut at = from;
    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            return Ok(None);
        }
        if let Some(i) = buf[..n].iter().position(|b| *b == b'\n') {
            return Ok(Some(at + i as u64 + 1));
        }
        at += n as u64;
    }
}

/// The whole lines at the start of `raw`: the wanted ones as a body, the count of events, the count of lines
/// and the bytes used. Stops at `max_events` lines, [`MAX_BODY`] bytes and the last newline.
fn cut_lines(raw: &[u8], kinds: Kinds, max_events: usize) -> (Vec<u8>, usize, usize, usize) {
    let mut body = Vec::new();
    let (mut events, mut lines, mut used) = (0, 0, 0);
    for line in raw.split_inclusive(|b| *b == b'\n') {
        if line.last() != Some(&b'\n') || lines >= max_events {
            break;
        }
        if used + line.len() > MAX_BODY {
            break;
        }
        used += line.len();
        lines += 1;
        if wanted(line, kinds) {
            body.extend_from_slice(line);
            events += 1;
        }
    }
    (body, events, lines, used)
}

fn wanted(line: &[u8], kinds: Kinds) -> bool {
    if kinds == Kinds::All {
        return true;
    }
    serde_json::from_slice::<serde_json::Value>(line)
        .ok()
        .and_then(|v| {
            v.get("kind")
                .and_then(|k| k.as_str().map(|k| kinds.wants(k)))
        })
        // A line that cannot be read is left to the receiver's rules rather than dropped here.
        .unwrap_or(true)
}

/// What the receiver answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Reply {
    pub(crate) status: u16,
    pub(crate) retry_after: Option<Duration>,
}

/// The request could not be answered (connect, TLS, timeout).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct NoAnswer;

/// One request of the sender.
pub(crate) struct Request<'a> {
    pub(crate) ring: &'a str,
    pub(crate) from: String,
    pub(crate) to: String,
    pub(crate) idempotency_key: String,
    pub(crate) body: &'a [u8],
}

/// Sends one request; the production one is [`Reqwest`].
pub(crate) trait Transport: Send + Sync + 'static {
    /// Posts `request` and returns the status line of the answer.
    ///
    /// # Errors
    /// [`NoAnswer`] when nothing was answered.
    fn post(&self, request: &Request<'_>) -> Result<Reply, NoAnswer>;
}

/// How a status is handled.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Answer {
    /// `2xx`: the batch is accepted whole.
    Accepted,
    /// `400`, `413`, `422`: the batch is too big or has a line the receiver refuses; halve it.
    Halve,
    /// Everything else, a wrong endpoint included: hold the cursor and try again later.
    Retry,
}

pub(crate) fn classify(status: u16) -> Answer {
    match status {
        200..=299 => Answer::Accepted,
        400 | 413 | 422 => Answer::Halve,
        _ => Answer::Retry,
    }
}

pub(crate) use super::HttpCounters as Counters;

/// What one step did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    /// A batch was accepted (or was all filtered): look again at once.
    Progress,
    /// Nothing to send: look again after [`POLL`].
    Idle,
    /// The receiver did not take it: wait this long.
    Backoff(Duration),
}

/// The sender's state machine; `step` is one read and at most one request.
pub(crate) struct Sender<T: Transport> {
    settings: Settings,
    transport: T,
    cursor: Cursor,
    counters: Arc<Counters>,
    max_events: usize,
    skips: u32,
    accepted_once: bool,
    delay: Duration,
    healthy: Option<bool>,
    /// The segment last read, see [`next_batch`].
    held: Option<(u64, std::fs::File)>,
    /// Holds the advisory lock on `<prefix>.http-cursor.lock` for the sender's life.
    _lock: std::fs::File,
}

impl<T: Transport> Sender<T> {
    /// # Errors
    /// Another sender (this process or another engine) holds the cursor of the same prefix, or the lock
    /// file cannot be made.
    pub(crate) fn new(
        settings: Settings,
        transport: T,
        counters: Arc<Counters>,
    ) -> Result<Self, KrishivError> {
        let key = c::EVENTS_FILE_PATH.key;
        let mut lock_name = Cursor::path(&settings.prefix).into_os_string();
        lock_name.push(".lock");
        let parent = Path::new(&lock_name).parent();
        if let Some(dir) = parent.filter(|d| !d.as_os_str().is_empty()) {
            std::fs::create_dir_all(dir)
                .map_err(|e| bad(key, "", format!("the delivery lock cannot be made: {e}")))?;
        }
        let lock = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(&lock_name)
            .map_err(|e| bad(key, "", format!("the delivery lock cannot be made: {e}")))?;
        lock.try_lock().map_err(|_| {
            bad(
                key,
                "",
                "another HTTP sender already delivers this event file",
            )
        })?;
        let first = list_segments(&settings.prefix)
            .ok()
            .and_then(|s| s.first().copied())
            .unwrap_or(1);
        let cursor = Cursor::load(&settings.prefix).unwrap_or_else(|| Cursor::fresh(first));
        Ok(Self {
            settings,
            transport,
            cursor,
            counters,
            max_events: MAX_EVENTS,
            skips: 0,
            accepted_once: false,
            delay: BACKOFF_START,
            healthy: None,
            held: None,
            _lock: lock,
        })
    }

    #[cfg(test)]
    pub(crate) fn cursor(&self) -> &Cursor {
        &self.cursor
    }

    fn state(&mut self, healthy: bool, what: &str) {
        if !healthy {
            // New events keep arriving during an outage: the lag grows with them.
            self.lag();
        }
        if self.healthy != Some(healthy) {
            self.healthy = Some(healthy);
            if healthy {
                tracing::info!("event delivery to the HTTP endpoint works");
            } else {
                tracing::warn!(
                    reason = what,
                    "event delivery to the HTTP endpoint is failing"
                );
            }
        }
    }

    fn lag(&self) {
        let mut lag = 0_u64;
        if let Ok(segments) = list_segments(&self.settings.prefix) {
            for n in segments.into_iter().filter(|n| *n >= self.cursor.segment) {
                let len = std::fs::metadata(segment_file(&self.settings.prefix, n))
                    .map_or(0, |m| m.len());
                lag += if n == self.cursor.segment {
                    len.saturating_sub(self.cursor.offset)
                } else {
                    len
                };
            }
        }
        self.counters.lag_bytes.store(lag, Ordering::Relaxed);
    }

    fn advance(&mut self, to: (u64, u64)) {
        if self.cursor.segment != to.0 {
            self.cursor.head = None;
        }
        self.cursor.segment = to.0;
        self.cursor.offset = to.1;
        // The head of a segment with sent lines is saved with the offset, so a restart can tell a
        // replaced file from the one the offset counts in.
        if self.cursor.offset > 0 && self.cursor.head.is_none() {
            // The held file, not the path: rotation may remove or replace it during the request.
            let file = match &self.held {
                Some((n, file)) if *n == self.cursor.segment => file.try_clone(),
                _ => std::fs::File::open(segment_file(&self.settings.prefix, self.cursor.segment)),
            };
            if let Ok(mut file) = file {
                self.cursor.head = segment_head(&mut file).ok().flatten();
            }
        }
        if let Err(e) = self.cursor.save(&self.settings.prefix) {
            // A batch may be sent twice after a restart; that is safe.
            tracing::warn!(error = %e, "the event delivery cursor could not be saved");
        }
    }

    /// Reads the next batch and posts it.
    pub(crate) fn step(&mut self) -> Step {
        let mut gaps = Gaps::default();
        let before = self.cursor.clone();
        let batch = next_batch(
            &self.settings.prefix,
            &mut self.cursor,
            self.settings.kinds,
            self.max_events,
            &mut gaps,
            &mut self.held,
        );
        if gaps.lost_segments > 0 {
            self.counters
                .lost_segments
                .fetch_add(gaps.lost_segments, Ordering::Relaxed);
            tracing::warn!(
                segments = gaps.lost_segments,
                "event segments were removed before they were sent"
            );
        }
        if gaps.oversized > 0 {
            tracing::warn!(
                lines = gaps.oversized,
                "event lines over 4 MiB were skipped by the HTTP sender"
            );
        }
        if gaps.skipped_tails > 0 {
            tracing::warn!(
                tails = gaps.skipped_tails,
                "unterminated event segment tails were skipped"
            );
        }
        let batch = match batch {
            Ok(Some(b)) => b,
            Ok(None) => {
                if self.cursor != before {
                    // A ring restart or a skipped segment: remember it.
                    self.advance((self.cursor.segment, self.cursor.offset));
                }
                self.lag();
                return Step::Idle;
            }
            Err(e) => {
                self.state(false, "the event file could not be read");
                tracing::debug!(error = %e, "event file read failed");
                return Step::Backoff(self.next_delay(None));
            }
        };
        let from = self.cursor.position();
        if batch.body.is_empty() {
            // Every line was filtered out: a filtered line is not a gap.
            self.advance(batch.to);
            self.lag();
            return Step::Progress;
        }
        let request = Request {
            ring: &self.cursor.ring,
            from,
            to: format!("{}:{}", batch.to.0, batch.to.1),
            idempotency_key: sha256_hex(&batch.body),
            body: &batch.body,
        };
        match self.transport.post(&request) {
            Ok(reply) => self.answered(&batch, reply),
            Err(NoAnswer) => {
                self.state(false, "no answer");
                Step::Backoff(self.next_delay(None))
            }
        }
    }

    fn answered(&mut self, batch: &Batch, reply: Reply) -> Step {
        match classify(reply.status) {
            Answer::Accepted => {
                self.advance(batch.to);
                self.counters
                    .sent
                    .fetch_add(batch.events as u64, Ordering::Relaxed);
                self.counters
                    .last_success_ms
                    .store(now_ms(), Ordering::Relaxed);
                self.accepted_once = true;
                self.max_events = MAX_EVENTS;
                self.skips = 0;
                self.delay = BACKOFF_START;
                self.state(true, "");
                self.lag();
                Step::Progress
            }
            Answer::Halve if batch.lines > 1 => {
                self.max_events = (batch.lines / 2).max(1);
                Step::Progress
            }
            Answer::Halve => {
                // One line the receiver refuses. Skipped only once it has accepted something, and a few in a row.
                if self.accepted_once && self.skips < MAX_SKIPS_IN_A_ROW {
                    self.skips += 1;
                    self.counters.rejected.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(status = reply.status, "a refused event line was skipped");
                    self.advance(batch.to);
                    self.lag();
                    Step::Progress
                } else {
                    self.state(false, "the receiver refuses a line");
                    Step::Backoff(self.next_delay(None))
                }
            }
            Answer::Retry => {
                self.state(false, "the receiver did not accept the batch");
                Step::Backoff(self.next_delay(reply.retry_after))
            }
        }
    }

    /// The wait before the next try: doubling with jitter, or what `Retry-After` asked up to ten minutes.
    fn next_delay(&mut self, retry_after: Option<Duration>) -> Duration {
        match retry_after {
            Some(d) => d.min(RETRY_AFTER_MAX),
            None => {
                let base = self.delay;
                self.delay = (self.delay * 2).min(BACKOFF_MAX);
                let jitter = u64::from(
                    SystemTime::now()
                        .duration_since(UNIX_EPOCH)
                        .map_or(0, |d| d.subsec_nanos())
                        % 250,
                );
                base + Duration::from_millis(jitter)
            }
        }
    }
}

fn sha256_hex(bytes: &[u8]) -> String {
    Sha256::digest(bytes)
        .iter()
        .fold(String::new(), |mut s, b| {
            s.push_str(&format!("{b:02x}"));
            s
        })
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
}

/// The `reqwest` transport: one blocking client, no redirect, no proxy, the token read again for each request.
pub(crate) struct Reqwest {
    client: reqwest::blocking::Client,
    endpoint: String,
    token_file: PathBuf,
}

impl Reqwest {
    /// # Errors
    /// The CA file is unreadable or not PEM, or the client cannot be built.
    pub(crate) fn new(settings: &Settings) -> Result<Self, KrishivError> {
        let mut builder = reqwest::blocking::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(REQUEST_TIMEOUT);
        if let Some(ca) = &settings.ca_file {
            let key = c::EVENTS_HTTP_CA_FILE.key;
            let pem = std::fs::read(ca).map_err(|e| {
                bad(
                    key,
                    &ca.display().to_string(),
                    format!("cannot be read: {e}"),
                )
            })?;
            let certs = reqwest::Certificate::from_pem_bundle(&pem).map_err(|e| {
                bad(
                    key,
                    &ca.display().to_string(),
                    format!("not PEM roots: {e}"),
                )
            })?;
            if certs.is_empty() {
                return Err(bad(key, &ca.display().to_string(), "holds no certificate"));
            }
            // Only these roots are trusted.
            builder = builder.tls_certs_only(certs);
        }
        let client = builder.build().map_err(|e| {
            bad(
                "krishiv.events.http",
                "",
                format!("the HTTP client cannot start: {e}"),
            )
        })?;
        Ok(Self {
            client,
            endpoint: settings.endpoint.clone(),
            token_file: settings.token_file.clone(),
        })
    }
}

impl Transport for Reqwest {
    fn post(&self, request: &Request<'_>) -> Result<Reply, NoAnswer> {
        // Read again each time so a rotated token is picked up; never logged.
        let token = std::fs::read_to_string(&self.token_file).map_err(|_| NoAnswer)?;
        let response = self
            .client
            .post(&self.endpoint)
            .bearer_auth(token.trim())
            .header("Content-Type", "application/x-ndjson")
            .header("Krishiv-Ring", request.ring)
            .header("Krishiv-From", &request.from)
            .header("Krishiv-To", &request.to)
            .header("Idempotency-Key", &request.idempotency_key)
            .body(request.body.to_vec())
            .send()
            .map_err(|_| NoAnswer)?;
        let retry_after = response
            .headers()
            .get(reqwest::header::RETRY_AFTER)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| parse_retry_after(v, SystemTime::now()));
        // The body is never read: a refusal's text is not used, logged or put in an error.
        Ok(Reply {
            status: response.status().as_u16(),
            retry_after,
        })
    }
}

/// A `Retry-After` value: seconds, or an HTTP date counted from `now` (zero when it has passed).
#[cfg(feature = "events-http")]
fn parse_retry_after(value: &str, now: SystemTime) -> Option<Duration> {
    let value = value.trim();
    if let Ok(seconds) = value.parse() {
        return Some(Duration::from_secs(seconds));
    }
    let at = SystemTime::from(chrono::DateTime::parse_from_rfc2822(value).ok()?);
    Some(at.duration_since(now).unwrap_or_default())
}

/// Wakes the sender thread and tells it to stop.
#[derive(Default)]
struct Signal {
    stop: AtomicBool,
    lock: Mutex<()>,
    wake: Condvar,
}

impl Signal {
    fn wait(&self, d: Duration) {
        let guard = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        if !self.stop.load(Ordering::Acquire) {
            drop(
                self.wake
                    .wait_timeout(guard, d)
                    .unwrap_or_else(PoisonError::into_inner),
            );
        }
    }

    fn stop(&self) {
        // Under the lock, so a sender between its check and its wait cannot miss the wake-up.
        let _guard = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        self.stop.store(true, Ordering::Release);
        self.wake.notify_all();
    }
}

/// The bus's handle on the sender thread. It accepts no event; stopping it (the bus shutting down) makes the
/// thread try once more inside the time left and save the cursor.
pub(crate) struct HttpSink {
    signal: Arc<Signal>,
    thread: Mutex<Option<JoinHandle<()>>>,
    counters: Arc<Counters>,
}

impl std::fmt::Debug for HttpSink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpSink")
            .field("sent", &self.counters.sent.load(Ordering::Relaxed))
            .finish_non_exhaustive()
    }
}

impl HttpSink {
    /// Starts the sender thread over the segments under `settings.prefix`.
    ///
    /// # Errors
    /// The HTTP client cannot be built.
    pub(crate) fn start(settings: Settings) -> Result<Self, KrishivError> {
        // reqwest's blocking client panics (debug builds) when built inside an async runtime: build it on a thread of its own.
        let transport = std::thread::scope(|scope| scope.spawn(|| Reqwest::new(&settings)).join())
            .map_err(|_| {
                bad(
                    "krishiv.experimental.events.http",
                    "true",
                    "the HTTP client could not be built".to_owned(),
                )
            })??;
        Self::start_with(settings, transport)
    }

    /// # Errors
    /// The cursor of the prefix is held by another sender.
    pub(crate) fn start_with<T: Transport>(
        settings: Settings,
        transport: T,
    ) -> Result<Self, KrishivError> {
        let counters = Arc::new(Counters::default());
        let signal = Arc::new(Signal::default());
        let mut sender = Sender::new(settings, transport, Arc::clone(&counters))?;
        let thread_signal = Arc::clone(&signal);
        let spawned = std::thread::Builder::new()
            .name("krishiv-events-http".to_owned())
            .spawn(move || {
                while !thread_signal.stop.load(Ordering::Acquire) {
                    match sender.step() {
                        Step::Progress => {}
                        Step::Idle => thread_signal.wait(POLL),
                        Step::Backoff(d) => thread_signal.wait(d),
                    }
                }
                // One last attempt for what is on disk; the rest stays for the next start.
                let deadline = Instant::now() + super::SHUTDOWN_FLUSH;
                while Instant::now() < deadline {
                    if sender.step() != Step::Progress {
                        break;
                    }
                }
            });
        let thread = match spawned {
            Ok(t) => Some(t),
            Err(e) => {
                return Err(bad(
                    "krishiv.experimental.events.http",
                    "true",
                    format!("the sender thread did not start: {e}"),
                ));
            }
        };
        Ok(Self {
            signal,
            thread: Mutex::new(thread),
            counters,
        })
    }

    /// Counters of the sender.
    #[must_use]
    pub(crate) fn counters(&self) -> &Arc<Counters> {
        &self.counters
    }
}

impl EventSink for HttpSink {
    fn name(&self) -> &str {
        "http"
    }

    fn accept(&self, _kind: EventKindTag) -> bool {
        false
    }

    fn deliver(&self, _batch: &[Arc<EngineEvent>]) {}

    fn flush(&self) {
        self.signal.stop();
        if let Some(t) = self
            .thread
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        {
            t.join().ok();
        }
    }
}

impl Drop for HttpSink {
    fn drop(&mut self) {
        self.flush();
    }
}

#[cfg(test)]
mod tests;
