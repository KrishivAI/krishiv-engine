// SPDX-License-Identifier: Apache-2.0
//! The relation-cache hashes (`cache.rs`) and the plan display over the generator's plans, which reach every node
//! and expression form: each is a pure function of the plan, and the semantic and unversioned hashes only forget
//! parts of what the normalized hash reads, so plans equal under the normalized hash are equal under both.

use std::collections::HashMap;

use super::props::build;
use crate::cache::{
    normalized_plan_hash, normalized_subtree_hash, semantic_plan_hash, unversioned_subtree_hash,
};

/// The distinct byte streams of the inventory test's seeds: together they generate every node kind. The bytes
/// are taken mod 251 (a prime), so seed `n + 251` repeats seed `n`.
fn seeds() -> impl Iterator<Item = Vec<u8>> {
    (0..251_u32).map(|seed| {
        (0..400_u32)
            .map(|j| u8::try_from((seed * 7919 + j * 104_729 + j * j) % 251).unwrap())
            .collect()
    })
}

#[test]
fn cache_hashes_and_display_are_functions_of_the_plan() {
    let mut by_normalized: HashMap<u128, (u128, u128)> = HashMap::new();
    let mut distinct_encodings = std::collections::HashSet::new();
    for bytes in seeds() {
        let (one, two) = (build(&bytes, false), build(&bytes, false));
        let normalized = normalized_plan_hash(&one);
        assert_eq!(normalized, normalized_plan_hash(&two));
        assert_eq!(normalized, normalized_subtree_hash(one.root()));
        let semantic = semantic_plan_hash(&one);
        assert_eq!(semantic, semantic_plan_hash(&two));
        let unversioned = unversioned_subtree_hash(one.root());
        assert_eq!(unversioned, unversioned_subtree_hash(two.root()));
        let text = one.to_string();
        assert!(!text.is_empty());
        assert_eq!(text, two.to_string());
        if let Some(&(s, u)) = by_normalized.get(&normalized) {
            assert_eq!((s, u), (semantic, unversioned), "{text}");
        } else {
            by_normalized.insert(normalized, (semantic, unversioned));
        }
        distinct_encodings.insert(one.canonical_encoding());
    }
    // The hash tells the generated plans apart about as well as the encoding does (attribute ids are renumbered,
    // so it may merge a few the encoding keeps apart, never the reverse at this scale).
    assert!(
        by_normalized.len() * 10 >= distinct_encodings.len() * 9,
        "{} hashes for {} encodings",
        by_normalized.len(),
        distinct_encodings.len()
    );
}
