// SPDX-License-Identifier: Apache-2.0
//! The fold of catalog, schema, table, view and function names: [`fold_name`] and its version.
//!
//! A catalog that stores names outside the engine keys them by this function, so its keys and the engine's lookups
//! cannot differ. Column names are compared by [`equals_ignore_case`](crate::equals_ignore_case) instead.

/// The version of [`fold_name`]. A store of folded names keeps the version they were made with and recomputes them
/// when it differs. It grows whenever the fold of any string changes, which a toolchain's newer Unicode tables can do
/// without a change to this file (the pinned digest in this module's tests then fails).
pub const NAME_FOLD_VERSION: u32 = 1;

/// `name` as a case-insensitive catalog keys it: the full Unicode lower case, whatever the quoting.
///
/// The whole name is folded at once, because the lower case of a capital sigma depends on its place in the word.
/// Composed and decomposed forms of a character stay different, as they are to Spark.
///
/// ```
/// use krishiv_types::fold_name;
///
/// assert_eq!(fold_name("Sales"), fold_name("SALES"));
/// assert_eq!(fold_name("ΟΔΟΣ"), "οδος");
/// assert_ne!(fold_name("straße"), fold_name("STRASSE"));
/// ```
#[must_use]
pub fn fold_name(name: &str) -> String {
    name.to_lowercase()
}

#[cfg(test)]
mod tests {
    use super::{NAME_FOLD_VERSION, fold_name};

    /// FNV-1a over `bytes`, continuing from `hash`.
    fn fnv(hash: u64, bytes: &[u8]) -> u64 {
        bytes.iter().fold(hash, |h, b| {
            (h ^ u64::from(*b)).wrapping_mul(0x0100_0000_01b3)
        })
    }

    /// The fold of every code point alone, between letters and at the end of a word (the fold of a capital sigma
    /// depends on both sides), each ended by a byte no UTF-8 text holds.
    fn digest() -> u64 {
        ('\0'..=char::MAX).fold(0xcbf2_9ce4_8422_2325, |hash, c| {
            [
                format!("{c}"),
                format!("a{c}"),
                format!("a{c}b"),
                format!("aΣ{c}"),
                format!("{c}Σ"),
            ]
            .iter()
            .fold(hash, |h, s| fnv(fnv(h, fold_name(s).as_bytes()), &[0xff]))
        })
    }

    /// Changing this digest is a new fold: raise [`NAME_FOLD_VERSION`] with it.
    #[test]
    fn the_fold_of_version_1_is_pinned() {
        assert_eq!(
            (NAME_FOLD_VERSION, digest()),
            (1, 7_000_049_280_991_246_868)
        );
    }

    #[test]
    fn the_case_rules() {
        for (name, folded) in [
            ("T", "t"),
            ("Été", "été"),
            ("ΟΔΟΣ", "οδος"),
            ("Σ", "σ"),
            ("ΣΑ", "σα"),
            ("İ", "i\u{307}"),
            ("I", "i"),
            ("ẞ", "ß"),
            ("ß", "ß"),
            ("K", "k"),
            ("\u{212a}", "k"),
            ("E\u{301}", "e\u{301}"),
            ("\u{10400}", "\u{10428}"),
        ] {
            assert_eq!(fold_name(name), folded, "{name:?}");
        }
    }
}
