// SPDX-License-Identifier: Apache-2.0
//! Which shards may be read. A split replaces one shard with two and a merge two shards with one; the records of a
//! key then continue in a child. Reading a child only after all its parents have ended keeps the order per key.

use std::collections::{BTreeMap, BTreeSet};

/// The inclusive range of hash keys a shard holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HashKeyRange {
    /// The first hash key.
    pub start: u128,
    /// The last hash key.
    pub end: u128,
}

impl HashKeyRange {
    /// The range of a stream with one shard.
    pub const ALL: Self = Self {
        start: 0,
        end: u128::MAX,
    };

    /// Whether `key` belongs to the shard.
    #[must_use]
    pub fn contains(&self, key: u128) -> bool {
        (self.start..=self.end).contains(&key)
    }
}

/// One shard as `ListShards` describes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Shard {
    /// `ShardId`.
    pub id: String,
    /// `ParentShardId`: the shard that was split, or the first of two that were merged.
    pub parent: Option<String>,
    /// `AdjacentParentShardId`: the second of two shards that were merged.
    pub adjacent_parent: Option<String>,
    /// `HashKeyRange`.
    pub range: HashKeyRange,
}

impl Shard {
    fn parents(&self) -> impl Iterator<Item = &str> {
        self.parent
            .as_deref()
            .into_iter()
            .chain(self.adjacent_parent.as_deref())
    }
}

/// The shards of `listed` that can be read now, by id: not in `ended`, and with every parent ended.
///
/// `ended` holds the shards read to their end. A parent that is no longer listed has passed the stream's retention:
/// nothing of it can be read, so it does not hold its children back.
#[must_use]
pub fn readable<'a>(listed: &'a [Shard], ended: &BTreeSet<String>) -> BTreeMap<&'a str, &'a Shard> {
    let ids: BTreeSet<&str> = listed.iter().map(|s| s.id.as_str()).collect();
    listed
        .iter()
        .filter(|s| !ended.contains(&s.id))
        .filter(|s| s.parents().all(|p| ended.contains(p) || !ids.contains(p)))
        .map(|s| (s.id.as_str(), s))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn shard(id: &str, parent: Option<&str>, adjacent: Option<&str>) -> Shard {
        Shard {
            id: id.into(),
            parent: parent.map(Into::into),
            adjacent_parent: adjacent.map(Into::into),
            range: HashKeyRange::ALL,
        }
    }

    fn ids(listed: &[Shard], ended: &[&str]) -> Vec<String> {
        let ended = ended.iter().map(ToString::to_string).collect();
        readable(listed, &ended)
            .into_keys()
            .map(Into::into)
            .collect()
    }

    #[test]
    fn a_split_opens_both_children_when_the_parent_ends() {
        let s = [
            shard("0", None, None),
            shard("1", Some("0"), None),
            shard("2", Some("0"), None),
        ];
        assert_eq!(ids(&s, &[]), ["0"]);
        assert_eq!(ids(&s, &["0"]), ["1", "2"]);
    }

    #[test]
    fn a_merge_waits_for_both_parents() {
        let s = [
            shard("0", None, None),
            shard("1", None, None),
            shard("2", Some("0"), Some("1")),
        ];
        assert_eq!(ids(&s, &[]), ["0", "1"]);
        assert_eq!(ids(&s, &["0"]), ["1"]);
        assert_eq!(ids(&s, &["1"]), ["0"]);
        assert_eq!(ids(&s, &["0", "1"]), ["2"]);
    }

    #[test]
    fn an_expired_parent_does_not_block_its_children_but_a_listed_one_does() {
        let s = [shard("1", None, None), shard("2", Some("0"), Some("1"))];
        assert_eq!(ids(&s, &[]), ["1"]);
        assert_eq!(ids(&s, &["1"]), ["2"]);
    }

    #[test]
    fn generations_open_one_at_a_time() {
        let s = [
            shard("0", None, None),
            shard("1", Some("0"), None),
            shard("2", Some("1"), None),
        ];
        assert_eq!(ids(&s, &["0"]), ["1"]);
        assert_eq!(ids(&s, &["0", "1"]), ["2"]);
    }

    #[test]
    fn a_range_includes_both_ends() {
        let r = HashKeyRange { start: 5, end: 9 };
        assert!(r.contains(5) && r.contains(9));
        assert!(!r.contains(4) && !r.contains(10));
    }
}
