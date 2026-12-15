// SPDX-License-Identifier: Apache-2.0
//! Unit tests of the record splitter, the charset and the root tag.

use super::charset::decode;
use super::options::{Mode, root_for_tests};
use super::records::split_records;
use crate::text::Charset;

fn texts(text: &str, tag: &str, local: bool) -> Vec<(String, bool)> {
    split_records(text, tag, local)
        .into_iter()
        .map(|r| (text[r.range].to_owned(), r.broken))
        .collect()
}

#[test]
fn records_are_the_row_elements_at_any_depth() {
    let t = "<a><row>1</row><b><row>2<row>x</row></row></b><row/></a>";
    assert_eq!(
        texts(t, "row", false),
        [
            ("<row>1</row>".to_owned(), false),
            ("<row>2<row>x</row></row>".to_owned(), false),
            ("<row/>".to_owned(), false),
        ]
    );
}

#[test]
fn a_cut_off_record_is_broken_and_ends_the_file() {
    let t = "<r><row>1</row><row>2</row><row><a>3";
    let r = texts(t, "row", false);
    assert_eq!(r.len(), 3);
    assert_eq!(r[2], ("<row><a>3".to_owned(), true));
}

#[test]
fn a_mismatched_tag_breaks_one_record_and_the_scan_goes_on() {
    let t = "<r><row><a>2</b></row><row>3</row></r>";
    assert_eq!(
        texts(t, "row", false),
        [
            ("<row><a>2</b></row>".to_owned(), true),
            ("<row>3</row>".to_owned(), false),
        ]
    );
}

#[test]
fn a_prefixed_row_is_found_only_by_its_local_name_when_asked() {
    let t = "<r xmlns:p='u'><p:row>1</p:row></r>";
    assert!(texts(t, "row", false).is_empty());
    assert_eq!(
        texts(t, "row", true),
        [("<p:row>1</p:row>".to_owned(), false)]
    );
}

#[test]
fn the_charset_follows_the_mark_then_the_declaration() {
    let bom = [&[0xEF, 0xBB, 0xBF][..], "<r>é</r>".as_bytes()].concat();
    assert_eq!(decode(bom, Charset::Utf8).unwrap(), "<r>é</r>");
    let latin = [
        &b"<?xml version='1.0' encoding='ISO-8859-1'?><r>"[..],
        &[0xE9],
        b"</r>",
    ]
    .concat();
    assert!(decode(latin, Charset::Utf8).unwrap().ends_with("é</r>"));
    assert!(decode(b"<r>\xE9</r>".to_vec(), Charset::Utf8).is_err());
    assert_eq!(
        decode(b"<r>\xE9</r>".to_vec(), Charset::Latin1).unwrap(),
        "<r>é</r>"
    );
}

#[test]
fn a_root_tag_splits_into_a_name_and_attributes() {
    let (name, attrs) = root_for_tests("books foo='bar' x=\"y z\"").unwrap();
    assert_eq!(name, "books");
    assert_eq!(
        attrs,
        [
            ("foo".to_owned(), "bar".to_owned()),
            ("x".to_owned(), "y z".to_owned())
        ]
    );
    assert!(root_for_tests("books foo=bar").is_err());
    assert_eq!(Mode::Permissive, Mode::Permissive);
}

#[test]
fn a_break_outside_a_record_loses_no_row() {
    // Rows grouped under wrapper elements: the break is inside the first row.
    let t = "<r><g><row><a>1</b></row></g><g><row>2</row></g></r>";
    assert_eq!(
        texts(t, "row", false),
        [
            ("<row><a>1</b></row>".to_owned(), true),
            ("<row>2</row>".to_owned(), false),
        ]
    );
    // The markup breaks between records.
    let t = "<r><row>1</row><x></y><row>2</row></r>";
    assert_eq!(
        texts(t, "row", false),
        [
            ("<row>1</row>".to_owned(), false),
            ("<row>2</row>".to_owned(), false),
        ]
    );
}

#[test]
fn a_broken_record_ends_at_its_own_end_tag_not_a_nested_one() {
    let t = "<r><row><a></b><row>x</row></row><row>3</row></r>";
    assert_eq!(
        texts(t, "row", false),
        [
            ("<row><a></b><row>x</row></row>".to_owned(), true),
            ("<row>3</row>".to_owned(), false),
        ]
    );
}

#[test]
fn comments_and_cdata_hide_row_tags() {
    let t = "<r><!-- <row>no</row> --><row><![CDATA[</row>]]>1</row></r>";
    assert_eq!(
        texts(t, "row", false),
        [("<row><![CDATA[</row>]]>1</row>".to_owned(), false)]
    );
}
