// SPDX-License-Identifier: Apache-2.0
//! The SQL parser as a WebAssembly module: a page checks a text for one Spark release without a
//! server and gets each statement's error and its place. Nothing is analysed or run.
//!
//! [`answer`] is the whole module as a safe function; [`exports`] is the C ABI around it.

pub mod exports;

use krishiv_sql::{ParserOptions, check_text, deepest_nesting};
use serde_json::{Map, Value, json};

/// The Spark releases a text can be checked for, as `major * 10 + minor`.
pub const RELEASES: [u8; 5] = [35, 40, 41, 42, 43];

/// The deepest statement the module checks, by [`deepest_nesting`]. A server takes up to 1,000
/// levels, but in a page each level uses the JavaScript engine's own call stack, which the module
/// cannot enlarge. The smallest measured is that of a worker in Chromium 153, which fits 304 nested
/// scalar subqueries, the shape that takes the most. Chains of `UNION` add to it, so they count too.
pub const MAX_NESTING: usize = 250;

/// Checks `sql` for the Spark release `release` (43 is 4.3) and returns JSON:
///
/// ```json
/// {"errors": [{"error_class": "PARSE_SYNTAX_ERROR", "sql_state": "42601", "message": "...",
///              "start": 0, "end": 5, "line": 1, "column": 0}]}
/// ```
///
/// There is at most one error per statement. `start` and `end` count UTF-16 code units, as
/// JavaScript strings do; `line` is from 1 and `column` (in characters) from 0, as Spark prints
/// them.
///
/// `conf` is empty or a JSON object of Spark settings (`{"spark.sql.ansi.enabled": false}`); the
/// ones the parser does not read are ignored. A release or settings the module cannot use, and a
/// text with a statement deeper than [`MAX_NESTING`], give `{"refused": "<why>"}` instead: such a
/// statement may be right, so it is no error.
///
/// ```
/// let json = krishiv_sql_wasm::answer("SELECT 1", "", 43);
/// assert_eq!(json, r#"{"errors":[]}"#);
/// ```
#[must_use]
pub fn answer(sql: &str, conf: &str, release: u32) -> String {
    let options = match options(conf, release) {
        Ok(options) => options,
        Err(why) => return json!({ "refused": why }).to_string(),
    };
    if deepest_nesting(sql) > MAX_NESTING {
        let why = format!("a statement nests deeper than the {MAX_NESTING} levels checked here");
        return json!({ "refused": why }).to_string();
    }
    let errors: Vec<Value> = check_text(sql, &options)
        .into_iter()
        .map(|e| {
            json!({
                "error_class": e.error_class,
                "sql_state": e.sql_state,
                "message": e.message,
                "start": e.utf16.start,
                "end": e.utf16.end,
                "line": e.line,
                "column": e.column,
            })
        })
        .collect();
    json!({ "errors": errors }).to_string()
}

fn options(conf: &str, release: u32) -> Result<ParserOptions, String> {
    let release = u8::try_from(release)
        .ok()
        .filter(|r| RELEASES.contains(r))
        .ok_or_else(|| format!("unknown Spark release {release}; known: {RELEASES:?}"))?;
    let conf: Map<String, Value> = if conf.is_empty() {
        Map::new()
    } else {
        serde_json::from_str(conf)
            .map_err(|e| format!("the settings are not a JSON object: {e}"))?
    };
    // A page may write `false` and `8` as well as `"false"` and `"8"`.
    let mut texts = Vec::with_capacity(conf.len());
    for (key, value) in conf {
        let text = match value {
            Value::String(s) => s,
            Value::Bool(b) => b.to_string(),
            Value::Number(n) => n.to_string(),
            Value::Null | Value::Array(_) | Value::Object(_) => {
                return Err(format!(
                    "the setting {key} is not a string, number or boolean"
                ));
            }
        };
        texts.push((key, text));
    }
    let get = |key: &str| {
        let set = texts.iter().find(|(k, _)| k == key);
        match set {
            Some((_, v)) => Some(v.as_str()),
            // On by default since Spark 4.0.
            None if key == "spark.sql.ansi.enabled" && release < 40 => Some("false"),
            None => None,
        }
    };
    Ok(ParserOptions::from_conf(get).for_release(release))
}
