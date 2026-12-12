// SPDX-License-Identifier: Apache-2.0
//! Which lines of a JSON file are records, and how many rows the lines before a split count.

use super::decode::{JVal, Top, WholeText};
use super::options::Syntax;

/// Whether a line holds nothing but white space and, when allowed, closed comments: Spark's parser
/// reads no token from it, so it gives no record. A block comment left open is a malformed record.
pub(crate) fn no_record(line: &str, syntax: Syntax) -> bool {
    let mut rest = line;
    loop {
        rest = rest.trim_start_matches([' ', '\t', '\r', '\n']);
        if rest.is_empty() {
            return true;
        }
        if !syntax.comments {
            return false;
        }
        rest = if let Some(body) = rest.strip_prefix("//") {
            body.find(['\n', '\r']).map_or("", |i| &body[i..])
        } else if let Some((_, after)) = rest.strip_prefix("/*").and_then(|b| b.split_once("*/")) {
            after
        } else {
            return false;
        };
    }
}

/// The rows a record of a line before the split counts, as the main loop
/// counts them: one per element of a top-level array of objects (none for
/// `[]`), else one (a record, malformed or not). The first value byte is
/// found past comments too, when `allowComments` is on.
pub(super) fn prefix_rows(line: &mut WholeText, syntax: Syntax) -> i64 {
    if !line.opens_array(syntax) {
        return 1;
    }
    match line.parse_line(syntax) {
        Ok(Top::Array(items))
            if items
                .iter()
                .all(|v| matches!(v, JVal::Object(..)) && !v.quoted()) =>
        {
            i64::try_from(items.len()).unwrap_or(i64::MAX)
        }
        _ => 1,
    }
}
