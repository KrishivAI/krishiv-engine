// SPDX-License-Identifier: Apache-2.0
//! Builds [`REGISTRY`](super::REGISTRY) and [`INDEX`](super::INDEX) from the topic files' lists at compile time.

use crate::config::ConfigEntry;

type Entry = &'static ConfigEntry;

/// The number of entries in `topics`.
pub(super) const fn entry_count(topics: &[&[Entry]]) -> usize {
    let mut count = 0;
    let mut t = 0;
    while t < topics.len() {
        count += topics[t].len();
        t += 1;
    }
    count
}

/// The number of keys and Spark aliases in `topics`.
pub(super) const fn name_count(topics: &[&[Entry]]) -> usize {
    let mut count = entry_count(topics);
    let mut t = 0;
    while t < topics.len() {
        let mut e = 0;
        while e < topics[t].len() {
            if topics[t][e].spark_alias.is_some() {
                count += 1;
            }
            e += 1;
        }
        t += 1;
    }
    count
}

/// The entries of `topics` in one array; `N` is [`entry_count`].
pub(super) const fn entries<const N: usize>(topics: &[&[Entry]]) -> [Entry; N] {
    let mut out = [topics[0][0]; N];
    let mut n = 0;
    let mut t = 0;
    while t < topics.len() {
        let mut e = 0;
        while e < topics[t].len() {
            out[n] = topics[t][e];
            n += 1;
            e += 1;
        }
        t += 1;
    }
    out
}

/// Every key and alias of `topics` with its entry, sorted by (length, name); `N` is [`name_count`].
pub(super) const fn sorted<const N: usize>(topics: &[&[Entry]]) -> [(&'static str, Entry); N] {
    let mut names = [(topics[0][0].key, topics[0][0]); N];
    let mut n = 0;
    let mut t = 0;
    while t < topics.len() {
        let mut e = 0;
        while e < topics[t].len() {
            let entry = topics[t][e];
            names[n] = (entry.key, entry);
            n += 1;
            if let Some(alias) = entry.spark_alias {
                names[n] = (alias, entry);
                n += 1;
            }
            e += 1;
        }
        t += 1;
    }
    merge_sort(names)
}

/// A bottom-up merge sort: `slice::sort` is not `const`, and a quadratic sort of the registry would be slow to
/// evaluate.
const fn merge_sort<const N: usize>(
    mut from: [(&'static str, Entry); N],
) -> [(&'static str, Entry); N] {
    let mut width = 1;
    while width < N {
        let mut to = from;
        let mut start = 0;
        while start < N {
            let middle = min(start + width, N);
            let end = min(start + 2 * width, N);
            let (mut left, mut right, mut out) = (start, middle, start);
            while out < end {
                if right == end || (left < middle && !less(from[right].0, from[left].0)) {
                    to[out] = from[left];
                    left += 1;
                } else {
                    to[out] = from[right];
                    right += 1;
                }
                out += 1;
            }
            start = end;
        }
        from = to;
        width *= 2;
    }
    from
}

const fn min(a: usize, b: usize) -> usize {
    if a < b { a } else { b }
}

/// Whether `a` sorts before `b` by (length, name), the order `config::search` expects.
const fn less(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return a.len() < b.len();
    }
    let mut i = 0;
    while i < a.len() {
        if a[i] != b[i] {
            return a[i] < b[i];
        }
        i += 1;
    }
    false
}

#[cfg(test)]
mod tests {
    use super::{entries, entry_count, less, name_count, sorted};
    use crate::config::registry::{INDEX, REGISTRY, TOPICS};

    /// The statics are built at compile time; the builders give the same lists when they run.
    #[test]
    fn the_builders_give_the_registry_and_its_index() {
        let built = entries::<{ entry_count(TOPICS) }>(TOPICS);
        assert_eq!(entry_count(TOPICS), REGISTRY.len());
        let listed = TOPICS.iter().flat_map(|topic| topic.iter());
        assert!(built.iter().zip(listed).all(|(a, b)| std::ptr::eq(*a, *b)));

        let index = sorted::<{ name_count(TOPICS) }>(TOPICS);
        assert_eq!(name_count(TOPICS), INDEX.len());
        assert!(
            index
                .iter()
                .zip(INDEX)
                .all(|(a, b)| a.0 == b.0 && std::ptr::eq(a.1, b.1))
        );
        assert!(index.is_sorted_by_key(|(name, _)| (name.len(), *name)));
        assert!(!less("krishiv.a", "krishiv.a"));
    }
}
