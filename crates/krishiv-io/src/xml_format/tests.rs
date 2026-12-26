// SPDX-License-Identifier: Apache-2.0
//! Unit tests of the record splitter, the charset and the root tag.

use super::charset::decode;
use super::options::root_for_tests;
use super::records::split_records;
use crate::error::{FormatError, FormatResult};
use crate::text::Charset;

/// The failure of a decode that must be `Corrupt`, with its text.
fn corrupt(r: FormatResult<String>) -> String {
    match r {
        Err(FormatError::Corrupt(m)) => m,
        other => panic!("expected FormatError::Corrupt, got {other:?}"),
    }
}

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
    // The mark wins over the option and over the declaration.
    assert_eq!(decode(bom, Charset::Latin1).unwrap(), "<r>é</r>");
    let text = "<?xml version='1.0' encoding='ISO-8859-1'?><r>é</r>";
    let declared = [&[0xEF, 0xBB, 0xBF][..], text.as_bytes()].concat();
    assert_eq!(decode(declared, Charset::Ascii).unwrap(), text);
    let latin = [
        &b"<?xml version='1.0' encoding='ISO-8859-1'?><r>"[..],
        &[0xE9],
        b"</r>",
    ]
    .concat();
    assert!(decode(latin, Charset::Utf8).unwrap().ends_with("é</r>"));
    assert!(corrupt(decode(b"<r>\xE9</r>".to_vec(), Charset::Utf8)).contains("not valid UTF-8"));
    assert_eq!(
        decode(b"<r>\xE9</r>".to_vec(), Charset::Latin1).unwrap(),
        "<r>é</r>"
    );
}

#[test]
fn a_root_tag_splits_into_a_name_and_attributes() {
    let attr = |k: &str, v: &str| (k.to_owned(), v.to_owned());
    let (name, attrs) = root_for_tests("books foo='bar' x=y\"z foo=b ").unwrap();
    assert_eq!(name, "books");
    assert_eq!(attrs, [attr("foo", "b"), attr("x", "yz")]);
    // Spark splits at each single space, so a value cannot hold one.
    for bad in [
        "books x=\"y z\"",
        "books  a=1",
        " books",
        "books a=",
        "books a=1=2",
        "books foo",
    ] {
        match root_for_tests(bad) {
            Err(FormatError::Other(e)) => assert!(e.to_string().contains("rootTag"), "{e}"),
            other => panic!("expected an invalid rootTag option for {bad:?}, got {other:?}"),
        }
    }
}

/// The flags of the records of `t`: the good ones in order, then at most one
/// broken one (Spark 4.2.0 gives one bad record at the first markup error and
/// stops).
fn flags(t: &str) -> Vec<bool> {
    split_records(t, "row", false)
        .into_iter()
        .map(|r| r.broken)
        .collect()
}

#[test]
fn the_first_markup_error_gives_one_broken_record_and_ends_the_file() {
    // A break inside a record that sits under wrapper elements.
    assert_eq!(
        flags(
            "<r><g><row><a>1</b></row></g><g><row><a>2</a></row></g><x></y><row><a>3</a></row></r>"
        ),
        [true]
    );
    // A break between records: the rows before it stay good.
    assert_eq!(
        flags("<r><row><a>1</a></row><x></y><row><a>2</a></row></r>"),
        [false, true]
    );
    // A break inside a record that holds a nested row tag.
    assert_eq!(
        flags("<r><row><a></b><row><a>9</a></row></row><row><a>3</a></row></r>"),
        [true]
    );
    // A quote that never closes, between records.
    assert_eq!(
        flags("<r><x a=\"1></x><row><a>2</a></row><row><a>3</a></row></r>"),
        [true]
    );
}

#[test]
fn structural_errors_anywhere_stop_the_read_like_spark() {
    // Rows before the error stay good; one broken record ends the file.
    let stops = [
        "<row><a>1</a></row><row><a>2</a></row>",
        "<r><row><a>1</a></row><x>&foo;</x><row><a>2</a></row></r>",
        "<r><row><a>1</a></row><x>a & b</x><row><a>2</a></row></r>",
        "<r><row><a>1</a></row></r><r><row><a>2</a></row></r>",
        "<?xml version=\"1.0\"?><!DOCTYPE r [<!ENTITY e \"z\">]><r><row><a>1</a></row><x>&e;</x><row><a>2</a></row></r>",
        "<r><row><a>1</a></row><x>a < b</x><row><a>2</a></row></r>",
        "<r><row><a>1</a></row><row x=\"a<b\"><a>2</a></row><row><a>3</a></row></r>",
        "<r><row><a>1</a></row></r>junk",
    ];
    for t in stops {
        assert_eq!(flags(t), [false, true], "{t}");
    }
    // Text before the root leaves only the bad record.
    assert_eq!(flags("junk<r><row><a>1</a></row></r>"), [true]);
    // These keep their rows: an unclosed root, and entity or `&` errors
    // inside a record (the decoder judges those; the read goes on).
    assert_eq!(
        flags("<r><row><a>1</a></row><row><a>2</a></row>"),
        [false, false]
    );
    assert_eq!(
        flags("<r><row><a>1</a></row><row><a>1 & 2</a></row><row><a>3</a></row></r>"),
        [false; 3]
    );
    assert_eq!(
        flags("<r><row><a>1</a></row><row><a>&foo;</a></row><row><a>3</a></row></r>"),
        [false; 3]
    );
    // Predefined entities and character references between records are fine.
    assert_eq!(
        flags("<r><x>&amp;&#65;&lt;</x><row><a>1</a></row></r>"),
        [false]
    );
}

#[test]
fn references_cdata_and_bad_wrapper_attributes_are_broken_as_in_spark() {
    let row = "<r><row><a>1</a></row></r>";
    // After the root the rows stay; before it only the broken record is left.
    for outside in ["&amp;", "&#32;", "<![CDATA[x]]>"] {
        assert_eq!(
            flags(&format!("{row}{outside}")),
            [false, true],
            "{outside}"
        );
        assert_eq!(flags(&format!("{outside}{row}")), [true], "{outside}");
    }
    assert_eq!(flags("<r x=1><row><a>1</a></row></r>"), [true]);
    for bad in [
        "<y b></y>",
        "<y b='1' b='2'/>",
        "<y b='1'c='2'/>",
        "<y b='<'/>",
        "<y b='&zz;'/>",
    ] {
        let t = format!("<r><row><a>1</a></row>{bad}<row><a>2</a></row></r>");
        assert_eq!(flags(&t), [false, true], "{bad}");
    }
}

#[test]
fn an_empty_row_tag_is_a_record_and_cdata_hides_an_end_tag() {
    assert_eq!(flags("<r><row/><row /><row><a>1</a></row></r>"), [false; 3]);
    let t = "<r><row><a>1</a><![CDATA[</row>]]></row><row><a>2</a></row></r>";
    assert_eq!(flags(t), [false, false]);
    assert_eq!(split_records(t, "row", false).len(), 2);
}

#[test]
fn comments_and_cdata_hide_row_tags() {
    let t = "<r><!-- <row>no</row> --><row><![CDATA[</row>]]>1</row></r>";
    assert_eq!(
        texts(t, "row", false),
        [("<row><![CDATA[</row>]]>1</row>".to_owned(), false)]
    );
}

#[test]
fn a_stylesheet_instruction_is_not_the_xml_declaration() {
    let text = "<?xml-stylesheet href='a' encoding='ISO-8859-1'?><r>é</r>";
    assert_eq!(
        decode(text.as_bytes().to_vec(), Charset::Utf8).unwrap(),
        text
    );
}

#[test]
fn a_utf_32_mark_is_not_read_as_a_utf_16_one() {
    let text = "<r>é</r>";
    let le: Vec<u8> = "\u{FEFF}<r>é</r>"
        .chars()
        .flat_map(|c| u32::from(c).to_le_bytes())
        .collect();
    let be: Vec<u8> = "\u{FEFF}<r>é</r>"
        .chars()
        .flat_map(|c| u32::from(c).to_be_bytes())
        .collect();
    assert_eq!(decode(le, Charset::Utf8).unwrap(), text);
    assert_eq!(decode(be, Charset::Utf8).unwrap(), text);
}

#[test]
fn malformed_utf_16_and_utf_32_are_errors() {
    let utf16 = |units: &[u16]| -> Vec<u8> { units.iter().flat_map(|u| u.to_le_bytes()).collect() };
    let utf32 = |units: &[u32]| -> Vec<u8> { units.iter().flat_map(|u| u.to_be_bytes()).collect() };
    for bad in [
        &[0xFEFF, 0xDC00][..],
        &[0xFEFF, 0xD800, 0x61],
        &[0xFEFF, 0xD800],
    ] {
        assert!(
            corrupt(decode(utf16(bad), Charset::Utf8)).contains("not valid UTF-16 or UTF-32"),
            "{bad:x?}"
        );
    }
    let mut odd = utf16(&[0xFEFF, 0x61]);
    odd.push(0x61);
    assert!(corrupt(decode(odd, Charset::Utf8)).contains("not valid UTF-16 or UTF-32"));
    assert!(
        corrupt(decode(utf16(&[0xD800]), Charset::Utf16Le)).contains("not valid UTF-16 or UTF-32")
    );
    assert!(
        corrupt(decode(utf32(&[0x0011_0000]), Charset::Utf32))
            .contains("not valid UTF-16 or UTF-32")
    );
    assert!(corrupt(decode(vec![0, 0, 0], Charset::Utf32)).contains("not valid UTF-16 or UTF-32"));
    // U+FFFD written in the file, and a surrogate pair, are text.
    assert_eq!(
        decode(utf16(&[0xFEFF, 0xFFFD, 0xD834, 0xDD1E]), Charset::Utf8).unwrap(),
        "\u{FFFD}\u{1D11E}"
    );
    assert_eq!(
        decode(utf32(&[0xFFFD]), Charset::Utf32).unwrap(),
        "\u{FFFD}"
    );
}

#[test]
fn a_utf16_file_without_a_mark_is_read_by_its_wide_declaration() {
    let text = "<?xml version='1.0' encoding='UTF-16LE'?><r>é</r>";
    let le: Vec<u8> = text.encode_utf16().flat_map(u16::to_le_bytes).collect();
    assert_eq!(decode(le, Charset::Utf8).unwrap(), text);
    let be: Vec<u8> = text.encode_utf16().flat_map(u16::to_be_bytes).collect();
    assert_eq!(decode(be, Charset::Utf8).unwrap(), text);
}
