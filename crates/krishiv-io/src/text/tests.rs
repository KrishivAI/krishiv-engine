// SPDX-License-Identifier: Apache-2.0
//! The text formats' shared readers and charsets.

use bytes::Bytes;

use super::reader::{LineReader, ReadChunk};
use super::{Charset, LineSep};
use crate::io::ByteRange;

/// The bytes of `range` in `bytes`.
fn slice<'a>(bytes: &'a [u8], range: &std::ops::Range<u64>) -> &'a [u8] {
    let (a, b) = (usize::try_from(range.start), usize::try_from(range.end));
    &bytes[a.expect("range")..b.expect("range")]
}

fn lines_of(bytes: &[u8], split: ByteRange, sep: LineSep) -> Vec<(String, u64)> {
    let mut r = LineReader::new(bytes.len() as u64, split, true, sep);
    let mut out = Vec::new();
    loop {
        match r.next_line().expect("read") {
            ReadChunk::End => return out,
            ReadChunk::Line(l, at) => out.push((String::from_utf8(l).expect("utf8"), at)),
            ReadChunk::NeedData(range) => {
                let b = Bytes::copy_from_slice(slice(bytes, &range));
                r.push(&range, &b).expect("push");
            }
        }
    }
}

/// A tiny deterministic generator.
struct Lcg(u64);
impl Lcg {
    fn next(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }
}

#[test]
fn any_split_boundaries_read_each_line_once() {
    // More than one read chunk, every kind of terminator, empty lines and a
    // `\r` / `\n` pair that straddles a chunk boundary.
    let mut text = Vec::new();
    let mut r = Lcg(7);
    let mut i = 0;
    while text.len() < 2_600_000 {
        text.extend_from_slice(
            format!(
                "line {i} {}",
                "x".repeat(usize::try_from(r.next(40)).expect("small"))
            )
            .as_bytes(),
        );
        text.extend_from_slice(match r.next(5) {
            0 => b"\r\n".as_slice(),
            1 => b"\r",
            2 => b"\n\n",
            _ => b"\n",
        });
        i += 1;
    }
    let whole = lines_of(&text, ByteRange::whole(text.len() as u64), LineSep::Default);
    assert!(whole.len() > 50_000);
    let size = text.len() as u64;
    for _ in 0..6 {
        let mut cuts: Vec<u64> = (0..r.next(9)).map(|_| r.next(size)).collect();
        cuts.extend([0, size, 1_048_576, 1_048_577, 2_097_152]);
        cuts.sort_unstable();
        cuts.dedup();
        let mut got = Vec::new();
        for w in cuts.windows(2) {
            got.extend(lines_of(
                &text,
                ByteRange::new(w[0], w[1]),
                LineSep::Default,
            ));
        }
        got.sort_by_key(|l| l.1);
        assert_eq!(got, whole, "cuts {cuts:?}");
    }
}

#[test]
fn custom_line_separators_and_a_last_line_without_one() {
    let got = lines_of(
        b"a;;b;c",
        ByteRange::new(0, 6),
        LineSep::Custom(b";".to_vec()),
    );
    let lines: Vec<&str> = got.iter().map(|l| l.0.as_str()).collect();
    assert_eq!(lines, ["a", "", "b", "c"]);
    assert!(lines_of(b"", ByteRange::new(0, 0), LineSep::Default).is_empty());
    assert_eq!(
        lines_of(b"\n", ByteRange::new(0, 1), LineSep::Default).len(),
        1
    );
    assert!(lines_of(b"a\nb", ByteRange::new(9, 12), LineSep::Default).is_empty());
}

#[test]
fn charsets_decode_and_encode_like_java() {
    let parse = Charset::parse;
    assert_eq!(parse(None).expect("utf8"), Charset::Utf8);
    assert_eq!(parse(Some("latin1")).expect("l1"), Charset::Latin1);
    assert_eq!(parse(Some("us_ascii")).expect("ascii"), Charset::Ascii);
    assert_eq!(parse(Some("utf-16")).expect("utf16"), Charset::Utf16);
    assert_eq!(parse(Some("UTF-16LE")).expect("le"), Charset::Utf16Le);
    assert_eq!(parse(Some("utf-16be")).expect("be"), Charset::Utf16Be);
    assert_eq!(parse(Some("UTF-32")).expect("utf32"), Charset::Utf32);
    assert!(parse(Some("EBCDIC")).is_err());
    assert_eq!(Charset::Latin1.decode(b"a\xe9"), "a\u{e9}");
    assert_eq!(Charset::Ascii.decode(b"a\xe9"), "a\u{fffd}");
    assert_eq!(Charset::Utf8.decode(b"a\xff"), "a\u{fffd}");
    let mut out = Vec::new();
    Charset::Latin1.encode("a\u{e9}\u{20ac}", &mut out);
    assert_eq!(out, b"a\xe9?");
    out.clear();
    Charset::Ascii.encode("\u{e9}z", &mut out);
    assert_eq!(out, b"?z");
}

#[test]
fn utf16_and_utf32_decode_like_java() {
    // `UTF-16`: the mark decides and is dropped; big endian without one.
    assert_eq!(Charset::Utf16.decode(b"\xff\xfea\x00"), "a");
    assert_eq!(Charset::Utf16.decode(b"\xfe\xff\x00a"), "a");
    assert_eq!(Charset::Utf16.decode(b"\x00a"), "a");
    // Named orders keep the mark; a CSV file loses one U+FEFF after decoding.
    assert_eq!(Charset::Utf16Le.decode(b"\xff\xfea\x00"), "\u{feff}a");
    let csv = |cs: Charset, b: &[u8]| cs.decode_csv_file(b);
    assert_eq!(csv(Charset::Utf16Le, b"\xff\xfea\x00"), "a");
    assert_eq!(csv(Charset::Utf16, b"\xfe\xff\xfe\xff\x00a"), "a");
    assert_eq!(
        csv(Charset::Utf8, b"\xef\xbb\xbf\xef\xbb\xbfa"),
        "\u{feff}a"
    );
    assert_eq!(
        csv(Charset::Latin1, b"\xef\xbb\xbfa"),
        "\u{ef}\u{bb}\u{bf}a"
    );
    assert_eq!(Charset::Utf16Be.decode(b"\xff\xfe\x00a"), "\u{fffe}a");
    // A high surrogate takes the unit after it along (Spark 4.3.0 runs).
    for (bytes, want) in [
        (&b"\xd8\x3d\x00a\x00"[..], "\u{fffd}\u{fffd}"),
        (b"\xd8\x3d\x00a\x00b", "\u{fffd}b"),
        (b"\xd8\x3d\xd8\x3d\xde\x00", "\u{fffd}\u{fffd}"),
        (b"\xd8\x3d\xd8\x3d\x00a", "\u{fffd}a"),
        (b"\xde\x00\x00a", "\u{fffd}a"),
        (b"\x00a\xd8\x3d", "a\u{fffd}"),
        (b"\x00a\xd8\x3d\x00", "a\u{fffd}"),
    ] {
        assert_eq!(Charset::Utf16Be.decode(bytes), want, "{bytes:?}");
    }
    // UTF-32 surrogates pair up; a lone one is `?`.
    for (bytes, want) in [
        (&b"\x00\x00\xd8\x00\x00\x00\x00b"[..], "?b"),
        (b"\x00\x00\xdc\x00\x00\x00\x00b", "?b"),
        (b"\x00\x00\xd8\x3d\x00\x00\xde\x00", "\u{1f600}"),
        (b"\x00\x00\xde\x00\x00\x00\xd8\x3d", "??"),
        (b"\x00\x00\xd8\x00\x00\x00\xd8\x00", "??"),
        (b"\xff\xff\xff\xff\x00\x00\x00a", "\u{fffd}a"),
    ] {
        assert_eq!(Charset::Utf32.decode(bytes), want, "{bytes:?}");
    }
    assert_eq!(Charset::Utf16Le.decode(b"\x3d\xd8\x00\xde"), "\u{1f600}");
    assert_eq!(Charset::Utf32.decode(b"\x00\x00\x00a"), "a");
    assert_eq!(Charset::Utf32.decode(b"\xff\xfe\x00\x00a\x00\x00\x00"), "a");
    assert_eq!(
        Charset::Utf32.decode(b"\x00\x00\xfe\xff\x00\x11\x00\x00"),
        "\u{fffd}"
    );
    let mut out = Vec::new();
    for (cs, want) in [
        (Charset::Utf16, &b"\xfe\xff\x00\n"[..]),
        (Charset::Utf16Be, b"\x00\n"),
        (Charset::Utf16Le, b"\n\x00"),
        (Charset::Utf32, b"\x00\x00\x00\n"),
    ] {
        out.clear();
        cs.encode("\n", &mut out);
        assert_eq!(out, want, "{cs:?}");
        assert!(!cs.ascii_compatible());
    }
}

#[test]
fn readers_ask_for_chunks_and_refuse_misplaced_bytes() {
    use super::reader::WholeReader;
    let text = vec![b'x'; 2_500_000];
    let size = text.len() as u64;
    let mut whole = WholeReader::new(size, ByteRange::whole(size));
    let mut asked = 0;
    while let Some(range) = whole.need() {
        assert_eq!(
            whole.upcoming(1000).first(),
            Some(&(range.start..range.start + 1000))
        );
        whole
            .push(&range, &Bytes::copy_from_slice(slice(&text, &range)))
            .expect("push");
        asked += 1;
    }
    assert_eq!(asked, 3);
    assert!(whole.buffered_bytes() >= text.len());
    assert_eq!(whole.take().map(|b| b.len()), Some(text.len()));
    assert!(whole.take().is_none() && whole.need().is_none() && whole.upcoming(9).is_empty());
    // Bytes that do not continue the file are an error, not a panic.
    let mut r = LineReader::new(10, ByteRange::new(0, 10), true, LineSep::Default);
    assert_eq!(r.upcoming(4).first(), Some(&(0..4)));
    assert!(r.push(&(3..5), &Bytes::from_static(b"ab")).is_err());
    assert!(r.push(&(0..2), &Bytes::from_static(b"a")).is_err());
    assert!(r.buffered_bytes() == 0);
    // A split that starts after the end of the file reads nothing.
    let late = LineReader::new(10, ByteRange::new(20, 30), true, LineSep::Default);
    assert!(late.upcoming(4).is_empty());
}

#[test]
fn zstd_files_are_refused_only_under_the_older_suffix_rules() {
    use super::codec::CompressionSuffixes::{AnyCase, Exact, Extended};
    use krishiv_common::error::ErrorClass::KrishivUnsupportedFeature;
    for (path, rules) in [
        ("a.zst", Exact),
        ("a.zstd", Exact),
        ("a.ZST", AnyCase),
        ("a.Zstd", AnyCase),
    ] {
        let e = super::check_plain(path, rules).expect_err(path);
        assert_eq!(e.error_class(), KrishivUnsupportedFeature, "{path}");
    }
    for path in ["a.csv", "a.gz", "a.deflate", "a.bz2", "a.lz4", "a.snappy"] {
        assert!(super::check_plain(path, Exact).is_ok(), "{path}");
    }
    // Upper case is no suffix to 3.5, and 4.1 reads every zstd file.
    assert!(super::check_plain("a.ZST", Exact).is_ok());
    for path in ["a.zst", "a.ZSTD"] {
        assert!(super::check_plain(path, Extended).is_ok(), "{path}");
    }
}

#[test]
fn a_separator_straddling_a_split_start_loses_no_line() {
    let text = b"a||bb||ccc||d|e||f";
    let sep = || LineSep::Custom(b"||".to_vec());
    let whole = lines_of(text, ByteRange::new(0, 18), sep());
    assert_eq!(whole.len(), 5);
    for cut in 1..18 {
        let mut got = lines_of(text, ByteRange::new(0, cut), sep());
        got.extend(lines_of(text, ByteRange::new(cut, 18), sep()));
        got.sort_by_key(|l| l.1);
        assert_eq!(got, whole, "cut {cut}");
    }
}

#[test]
fn the_decoded_length_is_the_decoded_texts() {
    let bytes = b"a\xff\xfeb\xc3\xa9\xe2\x82\xf0\x9d\x84\x9e\x80";
    for charset in [
        Charset::Utf8,
        Charset::Latin1,
        Charset::Ascii,
        Charset::Utf16,
        Charset::Utf16Le,
        Charset::Utf16Be,
        Charset::Utf32,
    ] {
        for end in 0..=bytes.len() {
            let part = &bytes[..end];
            let text = charset.decode(part);
            assert_eq!(charset.decoded_len(part), text.len(), "{charset:?} {end}");
            // Built at its length: no growth past what is reserved for it.
            if let std::borrow::Cow::Owned(owned) = &text {
                assert_eq!(owned.capacity(), owned.len(), "{charset:?} {end}");
            }
            if matches!(charset, Charset::Utf8) {
                assert_eq!(text, String::from_utf8_lossy(part), "{end}");
            }
        }
    }
}
