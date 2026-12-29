// SPDX-License-Identifier: Apache-2.0
//! The config key a mistyped `krishiv.*` key most likely meant.

use std::collections::BTreeSet;

use krishiv_common::config::REGISTRY;

/// A namespace that holds only keys with a part the user names, so no registry entry carries it.
const AUTH: &str = "krishiv.auth";

/// The registered key, or the key with its namespace corrected, within two edits of `key`.
pub(crate) fn closest_key(key: &str) -> Option<String> {
    let namespace = namespace_of(key);
    let known: BTreeSet<&str> = REGISTRY
        .iter()
        .map(|e| namespace_of(e.key))
        .chain([AUTH])
        .collect();
    if !known.contains(namespace)
        && let Some(best) = nearest(namespace, known)
    {
        let corrected = format!("{best}{}", key.get(namespace.len()..)?);
        // The keys under `AUTH` carry a name the user chose; any other must be registered.
        if best == AUTH || REGISTRY.iter().any(|e| e.key == corrected) {
            return Some(corrected);
        }
    }
    nearest(key, REGISTRY.iter().map(|e| e.key)).map(str::to_owned)
}

/// The first two dot-separated parts of `key`.
fn namespace_of(key: &str) -> &str {
    key.match_indices('.')
        .nth(1)
        .and_then(|(at, _)| key.get(..at))
        .unwrap_or(key)
}

fn nearest<'a>(word: &str, among: impl IntoIterator<Item = &'a str>) -> Option<&'a str> {
    among
        .into_iter()
        .map(|c| (edits(word, c), c))
        .filter(|(d, _)| *d <= 2)
        .min()
        .map(|(_, c)| c)
}

/// The Levenshtein distance between `a` and `b`.
fn edits(a: &str, b: &str) -> usize {
    let mut row: Vec<usize> = (0..=b.chars().count()).collect();
    for (i, from) in a.chars().enumerate() {
        let mut diagonal = i;
        let mut left = i + 1;
        for (to, cell) in b.chars().zip(row.iter_mut().skip(1)) {
            let next = (diagonal + usize::from(from != to))
                .min(left + 1)
                .min(*cell + 1);
            diagonal = *cell;
            *cell = next;
            left = next;
        }
        if let Some(first) = row.first_mut() {
            *first = i + 1;
        }
    }
    row.last().copied().unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::closest_key;

    #[test]
    fn a_mistyped_key_is_answered_with_the_nearest_one() {
        assert_eq!(
            closest_key("krishiv.auht.tokens.a.secret").as_deref(),
            Some("krishiv.auth.tokens.a.secret")
        );
        assert_eq!(
            closest_key("krishiv.connect.prot").as_deref(),
            Some("krishiv.connect.port")
        );
        assert_eq!(closest_key("krishiv.nothing.like.this"), None);
        // A corrected namespace never yields a key that is not registered.
        assert_eq!(closest_key("krishiv.conxect.prot"), None);
    }
}
