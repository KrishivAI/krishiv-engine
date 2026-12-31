// SPDX-License-Identifier: Apache-2.0
//! Which rows and stored sessions of one key become one session.

use super::layout::{Bounds, Stored};

/// A part of a session.
#[derive(Debug, Clone, Copy)]
pub(super) enum Part<'a> {
    /// A session of the state.
    Stored(&'a Stored),
    /// A row of the batch's partial aggregation.
    New(usize),
}

/// A session with something new in it.
#[derive(Debug)]
pub(super) struct Session<'a> {
    pub(super) bounds: Bounds,
    /// Its parts in the order their states merge.
    pub(super) parts: Vec<Part<'a>>,
}

/// The sessions of one key that hold a row of `new`.
///
/// Spark merges the rows of a key in the order of their starts, a stored session before a new row at a tie. A part
/// joins the session before it when it starts at or before that session's end, so two that touch are one.
pub(super) fn sessions<'a>(stored: &'a [Stored], new: &[(usize, Bounds)]) -> Vec<Session<'a>> {
    let stored = stored.iter().map(|s| (s.bounds, Part::Stored(s)));
    let new = new.iter().map(|&(row, bounds)| (bounds, Part::New(row)));
    let mut parts: Vec<_> = stored.chain(new).collect();
    parts.sort_by_key(|(bounds, part)| (bounds.start, matches!(part, Part::New(_)), bounds.end));
    let mut found: Vec<Session<'a>> = Vec::new();
    for (bounds, part) in parts {
        match found.last_mut() {
            Some(open) if bounds.start <= open.bounds.end => {
                open.bounds.end = open.bounds.end.max(bounds.end);
                open.parts.push(part);
            }
            _ => found.push(Session {
                bounds,
                parts: vec![part],
            }),
        }
    }
    found.retain(|session| (session.parts.iter()).any(|part| matches!(part, Part::New(_))));
    found
}
