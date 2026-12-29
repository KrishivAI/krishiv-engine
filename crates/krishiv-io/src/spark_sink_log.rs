// SPDX-License-Identifier: Apache-2.0
//! The `_spark_metadata` log Spark's streaming file sink writes: the list of the files a
//! streaming query committed to its output directory (`FileStreamSinkLog` over
//! `CompactibleFileStreamLog`, v4.2.0). Readers only; nothing here writes the log.
//!
//! Batches are files named `<id>`, or `<id>.compact` for a batch that repeats every entry
//! before it. A batch file is a `v1` line and one JSON object per file.

use std::collections::BTreeMap;

use krishiv_common::error::KrishivError;
use krishiv_common::error::{InvalidLogVersionMaxSupportedVersion, MalformedLogFile};

use crate::error::{Result, internal};

/// The log directory's name under the sink's output directory.
pub const DIR: &str = "_spark_metadata";

/// `spark.sql.streaming.fileSink.log.compactInterval`'s default.
pub const DEFAULT_COMPACT_INTERVAL: u64 = 10;

const COMPACT_SUFFIX: &str = ".compact";

/// The batch files to read, oldest first, out of the names found in the log directory `dir`:
/// the last compaction batch at or below the latest one, and every batch after it. A name that
/// is no batch id is ignored. No batch at all gives an empty list.
///
/// # Errors
/// `INTERNAL_ERROR` (Spark's `FileNotFoundException`) when a batch file of that range is missing.
pub fn batches_to_read(names: &[&str], default_interval: u64, dir: &str) -> Result<Vec<String>> {
    let mut plain = Vec::new();
    let mut compacted = Vec::new();
    for name in names {
        let (digits, list) = match name.strip_suffix(COMPACT_SUFFIX) {
            Some(digits) => (digits, &mut compacted),
            None => (*name, &mut plain),
        };
        if let Ok(id) = digits.parse::<u64>() {
            list.push(id);
        }
    }
    compacted.sort_unstable();
    let Some(latest) = plain.iter().chain(&compacted).copied().max() else {
        return Ok(Vec::new());
    };
    let interval = compact_interval(&compacted, default_interval.max(1));
    let start = (latest.saturating_add(1) / interval * interval).saturating_sub(1);
    let present: std::collections::HashSet<&str> = names.iter().copied().collect();
    (start..=latest)
        .map(|id| {
            let name = if id.saturating_add(1) % interval == 0 {
                format!("{id}{COMPACT_SUFFIX}")
            } else {
                id.to_string()
            };
            if present.contains(name.as_str()) {
                Ok(name)
            } else {
                Err(internal(format!(
                    "{dir}/{name} doesn't exist (latestId: {latest}, compactInterval: {interval})"
                )))
            }
        })
        .collect()
}

/// The interval the log was compacted with: the distance between its two latest compaction
/// batches, derived from the only one, or `default` when there is none. `compacted` is sorted.
fn compact_interval(compacted: &[u64], default: u64) -> u64 {
    match compacted {
        [] => default,
        [only] => {
            let n = only.saturating_add(1);
            if n <= default {
                n
            } else if default < n / 2 {
                smallest_divisor_from(n, default.max(1)).unwrap_or(n)
            } else {
                n
            }
        }
        [.., previous, last] => (last - previous).max(1),
    }
}

/// The largest batch count whose divisors are searched: at most about a million steps.
pub const MAX_SEARCHED_BATCHES: u64 = 1 << 40;

/// The smallest divisor of `n` in `min..=n / 2` (`min` at least 1), found by trial division up
/// to the square root, so that a log with an absurd batch number cannot stall the read.
/// `None` also for an `n` above [`MAX_SEARCHED_BATCHES`].
#[must_use]
pub fn smallest_divisor_from(n: u64, min: u64) -> Option<u64> {
    if n > MAX_SEARCHED_BATCHES {
        return None;
    }
    let root = n.isqrt();
    (min..=root).find(|d| n.is_multiple_of(*d)).or_else(|| {
        // Divisors above the root are `n / d`, ascending as `d` descends.
        (2..=root.min(n / min))
            .rev()
            .find(|d| n.is_multiple_of(*d))
            .map(|d| n / d)
    })
}

/// Adds the files one batch lists to `out`, as the percent-decoded paths the log names them by.
/// Every entry counts, whatever its `action`, and a repeated one counts again, as Spark reads it.
///
/// # Errors
/// `MALFORMED_LOG_FILE` for a first line that is no version or an entry that is no JSON object
/// with a `path`; `INVALID_LOG_VERSION.MAX_SUPPORTED_VERSION` for a version above 1;
/// `INTERNAL_ERROR` for an empty file (Spark's "Incomplete log file").
pub fn parse_batch(bytes: &[u8], out: &mut Vec<String>) -> Result<()> {
    let text = String::from_utf8_lossy(bytes);
    let mut lines = text.lines();
    let Some(header) = lines.next() else {
        return Err(internal("Incomplete log file"));
    };
    let malformed = |text: &str| -> KrishivError {
        MalformedLogFile {
            text: text.to_owned(),
        }
        .into()
    };
    match header.strip_prefix('v').and_then(|v| v.parse::<i32>().ok()) {
        Some(1) => {}
        Some(version) if version > 1 => {
            return Err(InvalidLogVersionMaxSupportedVersion {
                max_supported_version: "1".to_owned(),
                version: version.to_string(),
            }
            .into());
        }
        _ => return Err(malformed(header)),
    }
    for line in lines {
        let entry: BTreeMap<String, serde_json::Value> =
            serde_json::from_str(line).map_err(|_| malformed(line))?;
        // Spark's `MetadataLogFileIndex` drops directory entries.
        if entry.get("isDir").and_then(serde_json::Value::as_bool) == Some(true) {
            continue;
        }
        let path = entry
            .get("path")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| malformed(line))?;
        out.push(percent_decode(path));
    }
    Ok(())
}

/// The path below the directory with the parts `root` that the logged path `entry` (a decoded
/// URI or plain path) names, `/`-joined; `None` for a file that is not below it.
#[must_use]
pub fn below_root(entry: &str, root: &[&str]) -> Option<String> {
    let path = match entry.split_once("://") {
        // `scheme://authority/path`: the authority is the store's, not part of the key.
        Some((_, rest)) => rest.split_once('/').map_or("", |(_, path)| path),
        None => entry.split_once(':').map_or(entry, |(scheme, path)| {
            // `file:/path`; a colon inside a plain path is kept.
            if scheme.contains('/') { entry } else { path }
        }),
    };
    let mut parts = path.split('/').filter(|p| !p.is_empty());
    for expected in root {
        if parts.next() != Some(*expected) {
            return None;
        }
    }
    let below: Vec<&str> = parts.collect();
    (!below.is_empty()).then(|| below.join("/"))
}

/// `%XX` escapes decoded once; anything else is kept.
fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut at = 0;
    while let Some(&b) = bytes.get(at) {
        let hex = |i: usize| bytes.get(i).and_then(|c| char::from(*c).to_digit(16));
        if b == b'%'
            && let (Some(high), Some(low)) = (hex(at + 1), hex(at + 2))
            && let Ok(decoded) = u8::try_from(high * 16 + low)
        {
            out.push(decoded);
            at += 3;
        } else {
            out.push(b);
            at += 1;
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn read(names: &[&str], default: u64) -> Vec<String> {
        batches_to_read(names, default, "d").unwrap_or_else(|e| vec![e.to_string()])
    }

    #[test]
    fn directory_entries_are_skipped() {
        let batch = concat!(
            "v1\n",
            "{\"path\":\"/t/d\",\"isDir\":true}\n",
            "{\"path\":\"/t/f\",\"isDir\":false}",
        );
        let mut out = Vec::new();
        parse_batch(batch.as_bytes(), &mut out).map_or_else(|e| panic!("{e}"), drop);
        assert_eq!(out, ["/t/f"]);
    }

    #[test]
    fn reads_from_the_last_compaction_batch() {
        assert_eq!(read(&["0", "1", "abc"], 10), ["0", "1"]);
        let names = ["0", "1", "2.compact", "3", "4", "5.compact", "6", "7"];
        assert_eq!(read(&names, 3), ["5.compact", "6", "7"]);
        // The interval comes from the file names, whatever the session's default is.
        assert_eq!(read(&names, 10), ["5.compact", "6", "7"]);
        assert_eq!(read(&["1.compact", "2", "3.compact"], 10), ["3.compact"]);
        // One compaction batch: the interval is derived from it.
        assert_eq!(read(&["1.compact", "2"], 10), ["1.compact", "2"]);
        assert!(read(&[], 10).is_empty());
    }

    #[test]
    fn a_missing_batch_is_an_error() {
        let e = read(&["0", "2", "3", "4"], 10);
        assert!(
            e[0].contains("d/1 doesn't exist (latestId: 4, compactInterval: 10)"),
            "{e:?}"
        );
    }

    #[test]
    fn parses_entries_and_refuses_other_versions() {
        let mut out = Vec::new();
        let batch = b"v1\n{\"path\":\"file:///w/a%20b%252F/f\",\"size\":9,\"action\":\"delete\"}\n";
        parse_batch(batch, &mut out).expect("a v1 batch");
        assert_eq!(out, ["file:///w/a b%2F/f"]);
        assert!(parse_batch(b"v1\n", &mut out).is_ok());
        for bad in [&b""[..], b"v2\n", b"1\n", b"v1\nnot json\n"] {
            assert!(parse_batch(bad, &mut out).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn maps_entries_below_the_root() {
        let root = ["w", "out"];
        for entry in ["file:///w/out/p=0/f", "file:/w/out/p=0/f", "/w/out/p=0/f"] {
            assert_eq!(
                below_root(entry, &root).as_deref(),
                Some("p=0/f"),
                "{entry}"
            );
        }
        assert_eq!(
            below_root("s3a://bucket/w/out/f", &root).as_deref(),
            Some("f")
        );
        assert_eq!(below_root("file:///w/elsewhere/f", &root), None);
        assert_eq!(below_root("file:///w/out", &root), None);
    }
}
