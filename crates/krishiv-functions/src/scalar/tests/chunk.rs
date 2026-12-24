// SPDX-License-Identifier: Apache-2.0
//! `chunk_text`: its documented guarantees, its edge cases and its errors.

use std::sync::Arc;

use arrow_array::builder::{ListBuilder, StringBuilder};
use arrow_array::cast::AsArray;
use arrow_array::{Array, ArrayRef};
use krishiv_common::error::ErrorClass;

use super::{bind, class, col, ints, lit, run, strs};

/// The separators as a one-row list.
fn list(items: &[Option<&str>]) -> ArrayRef {
    let mut b = ListBuilder::new(StringBuilder::new());
    b.append_value(items.iter().copied());
    Arc::new(b.finish())
}

fn row(out: &ArrayRef, i: usize) -> Option<Vec<String>> {
    let l = out.as_list::<i32>();
    l.is_valid(i).then(|| {
        let chunks = l.value(i);
        assert_eq!(chunks.null_count(), 0);
        chunks
            .as_string_view()
            .iter()
            .flatten()
            .map(str::to_owned)
            .collect()
    })
}

fn chunks(value: &str, size: i32, overlap: i32, separators: Option<&[&str]>) -> Vec<String> {
    let (t, s, o) = (
        strs(&[Some(value)]),
        ints(&[Some(size)]),
        ints(&[Some(overlap)]),
    );
    let out = match separators {
        None => run("chunk_text", &[&t, &s, &o]),
        Some(l) => {
            let l = list(&l.iter().map(|v| Some(*v)).collect::<Vec<_>>());
            run("chunk_text", &[&t, &s, &o, &l])
        }
    };
    row(&out, 0).expect("a chunk list")
}

#[test]
fn a_text_that_fits_is_one_trimmed_chunk() {
    assert_eq!(chunks("  one two \n", 20, 0, None), ["one two"]);
    assert_eq!(chunks("exact", 5, 0, None), ["exact"]);
    assert!(chunks("", 5, 0, None).is_empty());
    assert!(chunks(" \n\n  \t   ", 3, 0, None).is_empty());
}

#[test]
fn paragraphs_then_lines_then_words_then_characters() {
    assert_eq!(chunks("aa bb\n\ncc dd", 7, 0, None), ["aa bb", "cc dd"]);
    assert_eq!(chunks("aa bb\ncc dd", 7, 0, None), ["aa bb", "cc dd"]);
    assert_eq!(chunks("aa bb cc dd", 5, 0, None), ["aa bb", "cc dd"]);
    assert_eq!(chunks("abcdefgh", 3, 0, None), ["abc", "def", "gh"]);
    // Only the word that is too long is cut between characters.
    assert_eq!(
        chunks("aa abcdefgh bb", 5, 0, None),
        ["aa", "abcde", "fgh", "bb"]
    );
}

#[test]
fn overlap_repeats_whole_pieces() {
    assert_eq!(
        chunks("aa bb cc dd", 5, 2, None),
        ["aa bb", "bb cc", "cc dd"]
    );
    // One character is less than a word: nothing is repeated.
    assert_eq!(chunks("aa bb cc dd", 5, 1, None), ["aa bb", "cc dd"]);
    assert_eq!(chunks("abcdef", 4, 2, None), ["abcd", "cdef"]);
}

#[test]
fn a_separator_closes_the_piece_before_it_or_opens_the_one_after() {
    assert_eq!(
        chunks("One. Two. Three.", 5, 0, Some(&[". "])),
        ["One.", "Two.", "Three", "."]
    );
    assert_eq!(
        chunks("# A\n## B\n## C", 5, 0, Some(&["\n## "])),
        ["# A", "## B", "## C"]
    );
}

#[test]
fn the_list_of_separators_is_the_callers() {
    // No separator left, an empty one and an empty list all cut between characters.
    for l in [&["|"][..], &[""], &[]] {
        assert_eq!(chunks("ab cd", 3, 0, Some(l)), ["ab", "cd"], "{l:?}");
    }
    let (t, s, o) = (strs(&[Some("a|b")]), ints(&[Some(2)]), ints(&[Some(0)]));
    let out = run("chunk_text", &[&t, &s, &o, &list(&[None, Some("|")])]);
    assert_eq!(row(&out, 0).unwrap(), ["a|", "b"]);
}

#[test]
fn sizes_count_code_points() {
    assert_eq!(
        chunks("日本語テキスト", 3, 1, None),
        ["日本語", "語テキ", "キスト"]
    );
    assert_eq!(chunks("🦀🦀🦀", 2, 0, None), ["🦀🦀", "🦀"]);
}

#[test]
fn a_null_argument_makes_the_row_null() {
    let t = strs(&[Some("a b"), None, Some("a b"), Some("a b")]);
    let s = ints(&[Some(1), Some(1), None, Some(1)]);
    let o = ints(&[Some(0), Some(0), Some(0), None]);
    let out = run("chunk_text", &[&t, &s, &o]);
    assert_eq!(row(&out, 0).unwrap(), ["a", "b"]);
    for i in 1..4 {
        assert_eq!(row(&out, i), None, "row {i}");
    }
}

#[test]
fn literal_arguments_and_a_sliced_column() {
    let t = strs(&[Some("skipped"), Some("aa bb"), Some("cc|dd")]).slice(1, 2);
    let (s, o, l) = (
        ints(&[Some(3)]),
        ints(&[Some(0)]),
        list(&[Some("|"), Some(" ")]),
    );
    let out = bind("chunk_text", &[&t, &s, &o, &l])
        .invoke(&[col(&t), lit(&s), lit(&o), lit(&l)], 2)
        .unwrap();
    assert_eq!(row(&out, 0).unwrap(), ["aa", "bb"]);
    assert_eq!(row(&out, 1).unwrap(), ["cc|", "dd"]);
}

#[test]
fn a_size_or_overlap_out_of_range_is_named() {
    for (size, overlap) in [(0, 0), (-1, 0), (3, 3), (3, 4), (3, -1)] {
        let (t, s, o) = (
            strs(&[Some("a")]),
            ints(&[Some(size)]),
            ints(&[Some(overlap)]),
        );
        let e = bind("chunk_text", &[&t, &s, &o])
            .invoke(&[col(&t), col(&s), col(&o)], 1)
            .unwrap_err();
        assert_eq!(
            class(&e),
            ErrorClass::KrishivInvalidChunkSize,
            "{size} {overlap}"
        );
    }
}

#[test]
fn the_guarantees_hold_over_many_shapes() {
    let source = "Alpha beta.  Gamma\n\nδέλτα epsilon-zeta\n eta\n\n\ntheta iota kappalambdamu. Nu xi 🦀 omicron";
    let lists: [Option<&[&str]>; 4] = [None, Some(&[". ", " "]), Some(&["\n\n", "a"]), Some(&[])];
    for separators in lists {
        for size in 1..40 {
            for overlap in 0..size {
                let got = chunks(source, size, overlap, separators);
                let mut from = 0;
                for c in &got {
                    let n = i32::try_from(c.chars().count()).unwrap();
                    assert!(n > 0 && n <= size, "{size} {overlap} {c:?}");
                    assert_eq!(c.trim(), c);
                    // Chunks are in order, so each is found at or after the start of the last.
                    let at = from
                        + source[from..]
                            .find(c.as_str())
                            .expect("a slice of the text");
                    from = at;
                }
                if overlap == 0 {
                    // Nothing repeated and nothing lost.
                    let strip = |s: &str| s.split_whitespace().collect::<String>();
                    assert_eq!(strip(&got.concat()), strip(source), "{size} {separators:?}");
                }
            }
        }
    }
}
