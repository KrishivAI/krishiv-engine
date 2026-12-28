// SPDX-License-Identifier: Apache-2.0
//! The names proposed for a column the analyzer cannot resolve
//! (`UNRESOLVED_COLUMN.WITH_SUGGESTION`): up to five of the scope's columns,
//! ranked by edit distance with ties ordered by name.
//!
//! Only this class proposes names; the messages of the others, such as
//! `UNRESOLVED_ROUTINE` and `TABLE_OR_VIEW_NOT_FOUND`, carry none, so their
//! errors do not use this.

use super::catalog::quoted;

/// How many names Spark proposes at most.
const MAX_PROPOSALS: usize = 5;

/// `candidates` (each a qualified column name as its parts) with the
/// qualifiers that do not tell them apart removed, for a target written with
/// `written` name parts (Spark's `orderSuggestedIdentifiersBySimilarity`):
/// a one-part target takes bare names when every candidate has the same
/// qualifier; a target of up to two parts takes the last two when what is
/// above them is the same for all; otherwise the names stay whole.
pub(in crate::analyzer) fn strip_shared_qualifiers(
    written: usize,
    mut candidates: Vec<Vec<String>>,
) -> Vec<Vec<String>> {
    let shared = |keep: usize| {
        let mut above = candidates
            .iter()
            .map(|c| &c[..c.len().saturating_sub(keep)]);
        above
            .next()
            .is_some_and(|first| above.all(|other| other == first))
    };
    let keep = if written == 1 && shared(1) {
        1
    } else if written <= 2 && shared(2) {
        2
    } else {
        return candidates;
    };
    for c in &mut candidates {
        c.drain(..c.len().saturating_sub(keep));
    }
    candidates
}

/// Up to five of `candidates` (each a name as its parts) closest to
/// `target` (the name as written, parts joined by `.`, unquoted), by edit
/// distance between the candidate as it is quoted in the message
/// (`` `a`.`b` ``) and `target`. Ties are ordered by the quoted candidate,
/// as Spark orders them, so the result depends only on the names and not on
/// their order in `candidates`.
pub(super) fn closest(target: &str, candidates: Vec<Vec<String>>) -> Vec<Vec<String>> {
    let mut ranked: Vec<(usize, String, Vec<String>)> = candidates
        .into_iter()
        .map(|parts| {
            let q = quoted(&parts);
            (levenshtein(&q, target), q, parts)
        })
        .collect();
    ranked.sort();
    ranked
        .into_iter()
        .take(MAX_PROPOSALS)
        .map(|(_, _, parts)| parts)
        .collect()
}

/// The proposal text of `UNRESOLVED_COLUMN.WITH_SUGGESTION` for `target` over the plain column names
/// `columns`: up to five, closest first, each quoted, joined by `, `. For front ends that resolve a
/// column name outside the analyzer (the native DataFrame API).
#[must_use]
pub fn proposal(target: &str, columns: &[String]) -> String {
    closest(target, columns.iter().map(|c| vec![c.clone()]).collect())
        .iter()
        .map(|n| quoted(n))
        .collect::<Vec<_>>()
        .join(", ")
}

/// The edit distance (insertions, deletions and substitutions of
/// characters) between `a` and `b`.
fn levenshtein(a: &str, b: &str) -> usize {
    let b: Vec<char> = b.chars().collect();
    let mut row: Vec<usize> = (0..=b.len()).collect();
    for (i, x) in a.chars().enumerate() {
        let mut prev = row[0];
        row[0] = i + 1;
        for (j, y) in b.iter().enumerate() {
            let cur = row[j + 1];
            row[j + 1] = (prev + usize::from(x != *y)).min(row[j] + 1).min(cur + 1);
            prev = cur;
        }
    }
    row[b.len()]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_proposal_is_the_five_closest_quoted_and_joined() {
        let cols: Vec<String> = ["a1", "a2", "a3", "a4", "a5", "name", "z"]
            .map(String::from)
            .to_vec();
        assert_eq!(proposal("nme", &cols), "`name`, `z`, `a1`, `a2`, `a3`");
    }

    fn names(parts: &[&[&str]]) -> Vec<Vec<String>> {
        parts
            .iter()
            .map(|p| p.iter().map(|s| (*s).to_owned()).collect())
            .collect()
    }

    fn flat(found: &[Vec<String>]) -> Vec<String> {
        found.iter().map(|p| p.join(".")).collect()
    }

    #[test]
    fn a_one_part_target_drops_a_qualifier_all_candidates_share() {
        let same = names(&[&["c", "d", "t", "a"], &["c", "d", "t", "b"]]);
        assert_eq!(flat(&strip_shared_qualifiers(1, same.clone())), ["a", "b"]);
        assert_eq!(
            flat(&strip_shared_qualifiers(2, same.clone())),
            ["t.a", "t.b"]
        );
        assert_eq!(
            flat(&strip_shared_qualifiers(3, same)),
            ["c.d.t.a", "c.d.t.b"]
        );
    }

    #[test]
    fn differing_qualifiers_stay() {
        let tables = names(&[&["c", "d", "t", "a"], &["c", "d", "u", "a"]]);
        assert_eq!(flat(&strip_shared_qualifiers(1, tables)), ["t.a", "u.a"]);
        let schemas = names(&[&["c", "d", "t", "a"], &["c", "e", "u", "a"]]);
        assert_eq!(
            flat(&strip_shared_qualifiers(1, schemas)),
            ["c.d.t.a", "c.e.u.a"]
        );
        let bare = names(&[&["t", "a"], &["b"]]);
        assert_eq!(flat(&strip_shared_qualifiers(1, bare)), ["t.a", "b"]);
        assert!(strip_shared_qualifiers(1, Vec::new()).is_empty());
    }

    #[test]
    fn distance_counts_character_edits() {
        assert_eq!(levenshtein("", ""), 0);
        assert_eq!(levenshtein("abc", ""), 3);
        assert_eq!(levenshtein("kitten", "sitting"), 3);
        assert_eq!(levenshtein("é", "e"), 1);
    }

    #[test]
    fn a_typo_of_one_edit_ranks_first() {
        let found = closest("nme", names(&[&["id"], &["age"], &["name"], &["city"]]));
        assert_eq!(flat(&found)[0], "name");
        assert_eq!(levenshtein("name", "nme"), 1);
    }

    #[test]
    fn the_quote_marks_count_in_the_distance() {
        // Candidates are compared as quoted in the message (`` `name` ``),
        // against the unquoted target, so a short name can outrank a closer
        // spelling.
        let found = closest("nxye", names(&[&["zzzzzz"], &["name"], &["id"]]));
        assert_eq!(levenshtein("`name`", "nxye"), 4);
        assert_eq!(levenshtein("`id`", "nxye"), 4);
        assert_eq!(flat(&found), ["id", "name", "zzzzzz"]);
    }

    #[test]
    fn no_candidate_proposes_nothing() {
        assert!(closest("x", Vec::new()).is_empty());
    }

    #[test]
    fn at_most_five_are_proposed() {
        let all = names(&[&["a"], &["b"], &["c"], &["d"], &["e"], &["f"], &["g"]]);
        assert_eq!(flat(&closest("x", all)), ["a", "b", "c", "d", "e"]);
    }

    #[test]
    fn ties_are_ordered_by_name_whatever_the_input_order() {
        let forward = closest("x", names(&[&["b"], &["a"], &["c"]]));
        let reverse = closest("x", names(&[&["c"], &["a"], &["b"]]));
        assert_eq!(flat(&forward), ["a", "b", "c"]);
        assert_eq!(forward, reverse);
        // Equal distance, different parts: compared part by part.
        let found = closest("t.x", names(&[&["u", "x"], &["t", "y"], &["s", "x"]]));
        assert_eq!(flat(&found), ["s.x", "t.y", "u.x"]);
    }

    #[test]
    fn qualified_candidates_are_compared_as_quoted() {
        let found = closest("t.nme", names(&[&["name"], &["t", "name"], &["u", "name"]]));
        assert_eq!(flat(&found), ["name", "t.name", "u.name"]);
    }
}
