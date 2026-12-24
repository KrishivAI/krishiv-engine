// SPDX-License-Identifier: Apache-2.0
//! The sources of a query as its checkpoint names them (design 0.4-S6-S7 D9): each source gets a
//! [`SourceId`] once, and a start matches its plan's sources with the ones the checkpoint lists.
//!
//! The ids name the `sources/<id>` logs and the offsets, so an id is never given twice in one
//! checkpoint: a source that is dropped keeps its id for good, also when its name returns later.

use std::collections::HashSet;

use krishiv_types::stream::SourceId;
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// A source as a checkpoint file lists it: in plan order, all of them named or none.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SourceEntry {
    /// The id the source got when it was first seen.
    #[serde(with = "id")]
    pub id: SourceId,
    /// The source's name; `None` when the query runs without source names.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

/// [`SourceId`] as its number: `krishiv-types` has no serde.
mod id {
    use krishiv_types::stream::SourceId;
    use serde::{Deserialize, Deserializer, Serializer};

    #[expect(
        clippy::trivially_copy_pass_by_ref,
        reason = "serde's `with` passes the field by reference"
    )]
    pub(super) fn serialize<S: Serializer>(id: &SourceId, s: S) -> Result<S::Ok, S::Error> {
        s.serialize_u32(id.0)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<SourceId, D::Error> {
        u32::deserialize(d).map(SourceId)
    }
}

/// The sources of the plan now starting, in plan order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PlanSources {
    /// Source names are on: every source has one, and they differ.
    Named(Vec<String>),
    /// Source names are off: this many sources, matched by position.
    Unnamed(usize),
}

/// Why the plan's sources cannot be matched with the checkpoint's.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum SourceMatchError {
    /// Without names, the plan has another number of sources than the newest epoch record.
    #[error("the checkpoint has {stored} sources and the query has {plan}")]
    Count {
        /// The sources of the newest epoch record.
        stored: usize,
        /// The sources of the plan.
        plan: usize,
    },
    /// The newest epoch record names its sources and the plan does not, or the reverse. The
    /// setting is the record's, so the caller resolves this before matching.
    #[error("the checkpoint and the query do not agree on whether sources are named")]
    Naming,
    /// Two sources of the plan have one name.
    #[error("the query has two sources named `{0}`")]
    DuplicateName(String),
    /// The checkpoint's files contradict each other.
    #[error("the checkpoint's source lists are inconsistent: {0}")]
    Inconsistent(String),
    /// Every id was given out.
    #[error("the checkpoint has no source ids left")]
    Exhausted,
}

/// The outcome of [`match_sources`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceMatch {
    /// The plan's sources with their ids, in plan order.
    pub sources: Vec<SourceEntry>,
    /// The id the next new source gets.
    pub next_source_id: u32,
    /// The checkpoint's sources the plan no longer has.
    pub removed: Vec<SourceEntry>,
    /// Whether a source got a new id.
    pub allocated: bool,
}

/// Checks a list as read from a checkpoint file: ids differ, all sources are named or none is,
/// names differ and, when `next_source_id` is known, every id is below it.
///
/// # Errors
/// What is wrong with the list.
pub fn check_sources(sources: &[SourceEntry], next_source_id: Option<u32>) -> Result<(), String> {
    let mut ids = HashSet::new();
    let mut names = HashSet::new();
    for s in sources {
        let id = s.id.0;
        if !ids.insert(id) {
            return Err(format!("source id {id} is listed twice"));
        }
        if let Some(next) = next_source_id.filter(|next| id >= *next) {
            return Err(format!("source id {id} is not below next_source_id {next}"));
        }
        if let Some(name) = &s.name
            && !names.insert(name)
        {
            return Err(format!("source name `{name}` is listed twice"));
        }
    }
    if !names.is_empty() && names.len() != sources.len() {
        return Err("some sources are named and others are not".to_owned());
    }
    Ok(())
}

/// Matches the plan's sources with the checkpoint's (D9).
///
/// `record` is the source list of the newest epoch record; `restore` the list and
/// `next_source_id` of the newest `generations/<g>.restore`. The record's list decides; without a
/// record the `.restore`'s does, so a query killed before its first record gets the same ids
/// again. New ids always come from the `.restore`.
///
/// With names, a source keeps the id its name has in that list and any other gets a new id, also
/// when an older file knew the name. Without names, position decides: a record needs the same
/// number of sources, and without one more sources get new ids.
///
/// # Errors
/// [`SourceMatchError`].
pub fn match_sources(
    plan: &PlanSources,
    record: Option<&[SourceEntry]>,
    restore: Option<(&[SourceEntry], u32)>,
) -> Result<SourceMatch, SourceMatchError> {
    if record.is_some() && restore.is_none() {
        return Err(SourceMatchError::Inconsistent(
            "there is an epoch record but no `generations/<g>.restore`".to_owned(),
        ));
    }
    let (restored, mut next) = restore.unwrap_or((&[], 0));
    if let Some(s) = record.unwrap_or(&[]).iter().find(|s| s.id.0 >= next) {
        return Err(SourceMatchError::Inconsistent(format!(
            "the newest epoch record has source id {}, but the next new id is {next}",
            s.id.0
        )));
    }
    let named = matches!(plan, PlanSources::Named(_));
    let same_naming = |list: &[SourceEntry]| list.iter().all(|s| s.name.is_some() == named);
    let known = match record {
        Some(r) if !same_naming(r) => return Err(SourceMatchError::Naming),
        Some(r) => r,
        // Nothing was processed yet, and a position says nothing about a name: all are new.
        None if !same_naming(restored) => &[],
        None => restored,
    };

    let before = next;
    let mut allocate = |name: Option<&String>| {
        let id = SourceId(next);
        next = next.checked_add(1).ok_or(SourceMatchError::Exhausted)?;
        Ok(SourceEntry {
            id,
            name: name.cloned(),
        })
    };
    let sources = match plan {
        PlanSources::Named(names) => {
            let mut seen = HashSet::new();
            names
                .iter()
                .map(|name| {
                    if !seen.insert(name) {
                        return Err(SourceMatchError::DuplicateName(name.clone()));
                    }
                    match known.iter().find(|s| s.name.as_ref() == Some(name)) {
                        Some(s) => Ok(s.clone()),
                        None => allocate(Some(name)),
                    }
                })
                .collect::<Result<Vec<_>, _>>()?
        }
        PlanSources::Unnamed(count) => {
            if let Some(r) = record
                && r.len() != *count
            {
                return Err(SourceMatchError::Count {
                    stored: r.len(),
                    plan: *count,
                });
            }
            (0..*count)
                .map(|i| {
                    known
                        .get(i)
                        .map_or_else(|| allocate(None), |s| Ok(s.clone()))
                })
                .collect::<Result<Vec<_>, _>>()?
        }
    };
    let kept: HashSet<u32> = sources.iter().map(|s| s.id.0).collect();
    let listed = record.unwrap_or(restored);
    Ok(SourceMatch {
        removed: listed
            .iter()
            .filter(|s| !kept.contains(&s.id.0))
            .cloned()
            .collect(),
        sources,
        next_source_id: next,
        allocated: next != before,
    })
}

#[cfg(test)]
mod tests;
