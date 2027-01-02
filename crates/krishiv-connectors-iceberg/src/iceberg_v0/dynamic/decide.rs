// SPDX-License-Identifier: Apache-2.0
//! Which sections of prepared files a table still needs.
//!
//! A quiet table has an old mark, or none after its snapshots expired, and is healthy. So an old
//! mark alone does not mean that a commit was lost. [`walk`] follows the branch from its head
//! back to the table's newest intent and tells what landed. [`decide`] then judges each section.
//!
//! The rule that both keep: a mark `m` means that every section of this query and sink with an
//! epoch up to `m` is in the table or was dropped by rule, and is never committed later.

use super::intent::{Floor, IntentId, Landed, TableIntent};

/// A snapshot of the branch's history.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Node {
    /// The snapshot before it; `None` for the first one.
    pub(crate) parent: Option<i64>,
    /// The epoch of its mark, if this query and sink committed it.
    pub(crate) mark: Option<u64>,
}

/// Where the walk ended, seen from the table's newest intent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum End {
    /// There is no intent to compare with.
    NoIntent,
    /// At a commit that was made after the intent.
    AfterBase,
    /// At the intent's base: no commit since then is in the branch.
    Base,
    /// The branch no longer has the base: it was rolled back behind it.
    BehindBase,
    /// At a snapshot that was expired.
    Gap,
}

/// What a table's history says.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Walk {
    /// What landed.
    pub(crate) landed: Landed,
    /// Where the walk ended.
    pub(crate) end: End,
}

/// Walks from the branch's `head` (`None`: no snapshot) back to the newest mark or to the base of
/// `intent`, the table's newest. `node` gives a snapshot, `None` when the table no longer has it.
///
/// The base is looked for before a mark. It often carries the mark of the group before, and that
/// is no commit of the intent's attempts; the intent already counts it.
pub(crate) fn walk(
    head: Option<i64>,
    intent: Option<&TableIntent>,
    node: impl Fn(i64) -> Option<Node>,
) -> Walk {
    let recorded = intent.map_or(Landed::None, |i| i.landed_through);
    let mut at = head;
    loop {
        let found = at.map(&node);
        if intent.is_some_and(|i| i.base == at) {
            // A base that expired still ends the walk: its id was read from its child.
            let mark = found.flatten().and_then(|n| n.mark);
            return Walk {
                landed: recorded.and_mark(mark),
                end: End::Base,
            };
        }
        match found {
            // The root.
            None => {
                return match intent {
                    Some(_) => Walk {
                        landed: Landed::Unknown,
                        end: End::BehindBase,
                    },
                    None => Walk {
                        landed: Landed::None,
                        end: End::NoIntent,
                    },
                };
            }
            Some(None) => {
                return Walk {
                    landed: Landed::Unknown,
                    end: End::Gap,
                };
            }
            Some(Some(Node { mark: Some(m), .. })) => {
                // A commit after the intent has a higher epoch than all that landed before it.
                let end = match (intent, recorded) {
                    (None, _) => End::NoIntent,
                    (Some(_), Landed::Epoch(l)) if m <= l => End::BehindBase,
                    (Some(_), _) => End::AfterBase,
                };
                return Walk {
                    landed: recorded.and_mark(Some(m)),
                    end,
                };
            }
            Some(Some(Node { parent, .. })) => at = parent,
        }
    }
}

/// What the sink knows about a table besides its history.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Known<'a> {
    /// The table's newest intent.
    pub(crate) intent: Option<(IntentId, &'a TableIntent)>,
    /// The floor of the intents. `None` when there is no floor file, or when any intent could not
    /// be read: then a section above it proves nothing.
    pub(crate) floor: Option<Floor>,
    /// Whether the intent's group is closed (`commits/<group>` exists): its sections were in the
    /// table then, or deferred.
    pub(crate) closed: bool,
    /// Whether the intent's group has a deferred file.
    pub(crate) deferred: bool,
}

/// The prepared files of one epoch for a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Section {
    /// Its epoch.
    pub(crate) epoch: u64,
    /// Whether it is in a fresh group and no request for it was sent yet.
    pub(crate) unsent: bool,
}

/// What happens to a section.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Action {
    /// It is in the table: leave it out.
    Drop,
    /// It is not in the table: commit it.
    Commit,
    /// Nothing says whether it landed, or the owner rolled it back: only the sink option
    /// `onLostCommitMark` decides.
    LostMark,
}

impl Known<'_> {
    /// Whether the owner took the intent's group out of the table after it was closed.
    fn rolled_back(&self, walk: Walk) -> bool {
        self.closed && !self.deferred && matches!(walk.end, End::Base | End::BehindBase)
    }

    /// Whether no attempt can have sent the section. An attempt of a group writes its intent
    /// first and holds only epochs up to the group, and an intent goes without a successor only
    /// after the floor was raised to its group.
    fn not_tried(&self, section: Section) -> bool {
        let above_all = |floor: Floor| {
            floor.is_below(section.epoch)
                && self.intent.is_none_or(|(id, _)| section.epoch > id.group)
        };
        section.unsent || self.floor.is_some_and(above_all)
    }

    /// What happens to a section, given the walk over the table that the commit will be based on.
    pub(crate) fn decide(&self, walk: Walk, section: Section) -> Action {
        if matches!(walk.landed, Landed::Epoch(l) if section.epoch <= l) {
            return Action::Drop;
        }
        if let Some((id, intent)) = self.intent {
            if self.rolled_back(walk) && section.epoch <= id.group {
                return Action::LostMark;
            }
            // The intent's attempts did not land.
            if walk.end == End::Base && section.epoch >= intent.first {
                return Action::Commit;
            }
        }
        if walk.landed != Landed::Unknown || self.not_tried(section) {
            Action::Commit
        } else {
            Action::LostMark
        }
    }

    /// The `landed_through` of the next intent of a fresh group, which is written after the walk.
    /// A group that the owner rolled back is decided: a later replay leaves it out.
    pub(crate) fn landed_through(&self, walk: Walk) -> Landed {
        match self.intent {
            Some((id, _)) if self.rolled_back(walk) => walk.landed.and_mark(Some(id.group)),
            _ => walk.landed,
        }
    }
}

#[cfg(test)]
mod tests;
