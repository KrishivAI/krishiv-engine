// SPDX-License-Identifier: Apache-2.0
//! The event log: one JSON object per line on standard output, which the
//! tests and the measurements read.

use std::io::Write as _;
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value};

/// Writes one event line: its name, the time in milliseconds since the epoch
/// and `fields` (an object; anything else is ignored).
pub fn emit(event: &str, fields: Value) {
    let mut line = Map::new();
    line.insert("event".into(), event.into());
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    let ms = now.map_or(0, |d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX));
    line.insert("ms".into(), ms.into());
    if let Value::Object(fields) = fields {
        line.extend(fields);
    }
    let mut out = std::io::stdout().lock();
    // A closed standard output only loses the log.
    let _ = writeln!(out, "{}", Value::Object(line)).and_then(|()| out.flush());
}
