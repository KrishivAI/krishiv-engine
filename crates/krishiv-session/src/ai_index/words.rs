// SPDX-License-Identifier: Apache-2.0
//! How a keyword index and a keyword query cut a text into words. Both must cut alike, so a
//! manifest carries the [`VERSION`] its build used.

/// The version of the rule in [`words`].
pub(super) const VERSION: u32 = 1;

/// The words of `text` in order: runs of letters and digits, in lower case. Anything else parts
/// two words, so no word is empty.
pub(super) fn words(text: &str) -> impl Iterator<Item = String> + '_ {
    text.split(|c: char| !c.is_alphanumeric())
        .filter(|w| !w.is_empty())
        .map(str::to_lowercase)
}

/// A text's words with how often each occurs, sorted, and how many words it has in all.
pub(super) fn counted(text: &str) -> (Vec<(String, usize)>, usize) {
    let mut all: Vec<String> = words(text).collect();
    let len = all.len();
    all.sort_unstable();
    let mut out: Vec<(String, usize)> = Vec::new();
    for word in all {
        match out.last_mut() {
            Some((last, n)) if *last == word => *n += 1,
            _ => out.push((word, 1)),
        }
    }
    (out, len)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_text_is_cut_at_everything_but_letters_and_digits() {
        let cut = |text| words(text).collect::<Vec<_>>();
        assert_eq!(cut("Hello, World-2 x_y"), ["hello", "world", "2", "x", "y"]);
        assert_eq!(cut("ÀÉ straße 東京"), ["àé", "straße", "東京"]);
        assert!(cut("").is_empty());
        assert!(cut(" \t--\n").is_empty());
    }

    #[test]
    fn words_are_counted_whatever_their_case() {
        assert_eq!(
            counted("b A a, B b"),
            (vec![("a".to_owned(), 2), ("b".to_owned(), 3)], 5)
        );
        assert_eq!(counted("?"), (Vec::new(), 0));
    }
}
