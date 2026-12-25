// SPDX-License-Identifier: Apache-2.0
//! The text of an aggregate AI call cut into parts a model can take.
//!
//! A group arrives as the JSON array of its texts. One that is longer than a
//! request may be is cut between texts; the answers over the parts are then
//! merged, as a JSON array of their own, by the same call.

use std::sync::Arc;

/// The brackets of an array, and room for one escaped character.
const LEAST: usize = 16;

/// The parts of a group: JSON arrays of `texts`, in order, each of at most
/// `limit` bytes. A text too long for a part of its own is cut into several.
pub(super) fn split(texts: Vec<String>, limit: usize) -> Vec<Arc<str>> {
    // The brackets and the quotes of a part's only text.
    let room = limit.max(LEAST) - 4;
    let mut pieces = Vec::with_capacity(texts.len());
    for text in texts {
        if escaped(&text) <= room {
            pieces.push(text);
        } else {
            cut(&text, room, &mut pieces);
        }
    }
    pack(&pieces, limit, 1)
}

/// The answers over the parts, as the inputs that merge them. Each input holds
/// at least two answers, over `limit` if it must, so that merging ends.
pub(super) fn merge(answers: &[String], limit: usize) -> Vec<Arc<str>> {
    pack(answers, limit, 2)
}

fn pack(texts: &[String], limit: usize, least: usize) -> Vec<Arc<str>> {
    let mut packed: Vec<&[String]> = Vec::new();
    let (mut start, mut size) = (0, 2);
    for (i, text) in texts.iter().enumerate() {
        // The quotes and the comma.
        let more = escaped(text) + 3;
        if i - start >= least && size + more > limit + 1 && texts.len() - i >= least {
            packed.push(&texts[start..i]);
            (start, size) = (i, 2);
        }
        size += more;
    }
    if start < texts.len() {
        packed.push(&texts[start..]);
    }
    packed.into_iter().map(array).collect()
}

fn array(texts: &[String]) -> Arc<str> {
    serde_json::Value::from(texts.to_vec()).to_string().into()
}

fn cut(text: &str, room: usize, into: &mut Vec<String>) {
    let (mut start, mut size) = (0, 0);
    for (at, c) in text.char_indices() {
        let more = escaped_char(c);
        if size + more > room {
            into.push(text[start..at].to_owned());
            (start, size) = (at, 0);
        }
        size += more;
    }
    into.push(text[start..].to_owned());
}

/// The bytes of `text` inside the quotes of a JSON string.
fn escaped(text: &str) -> usize {
    text.chars().map(escaped_char).sum()
}

fn escaped_char(c: char) -> usize {
    match c {
        '"' | '\\' | '\n' | '\r' | '\t' | '\u{8}' | '\u{c}' => 2,
        c if c < ' ' => 6,
        c => c.len_utf8(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn texts(of: &[Arc<str>]) -> Vec<Vec<String>> {
        of.iter()
            .map(|part| serde_json::from_str(part).unwrap())
            .collect()
    }

    fn owned(texts: &[&str]) -> Vec<String> {
        texts.iter().map(|&t| t.to_owned()).collect()
    }

    #[test]
    fn parts_end_between_texts() {
        let parts = split(owned(&["aaaaa", "bbbbb", "ccccc"]), 17);
        assert_eq!(texts(&parts), [vec!["aaaaa", "bbbbb"], vec!["ccccc"]]);
        assert_eq!(parts[0].len(), 17);
    }

    #[test]
    fn a_long_text_is_cut_and_nothing_is_lost() {
        let long = "é\"\u{1}\n漢".repeat(40);
        for limit in 16..60 {
            let parts = split(vec!["x".into(), long.clone(), String::new()], limit);
            assert!(parts.iter().all(|p| p.len() <= limit), "{limit}");
            assert_eq!(texts(&parts).concat().concat(), format!("x{long}"));
        }
    }

    #[test]
    fn every_merge_takes_two_answers() {
        let answers = vec!["y".repeat(100); 7];
        let parts = merge(&answers, 16);
        assert_eq!(
            texts(&parts).iter().map(Vec::len).collect::<Vec<_>>(),
            [2, 2, 3]
        );
        assert_eq!(merge(&answers, 100_000).len(), 1);
    }
}
