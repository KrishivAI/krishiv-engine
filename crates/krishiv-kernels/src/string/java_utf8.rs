// SPDX-License-Identifier: Apache-2.0

//! Java's lossy UTF-8 decoding (`new String(bytes, UTF_8)`), as `URLDecoder` uses it.
//!
//! Rust's `String::from_utf8_lossy` writes one U+FFFD per maximal invalid prefix; the JDK
//! (`String.decodeUTF8_UTF16`, JDK 17 and 21) differs where it counts a malformed sequence: a
//! UTF-8-encoded surrogate (`%ED%A0%80`) is one U+FFFD, not three, and a lead byte followed by a
//! non-continuation byte consumes the lead alone. The rules below follow the JDK's, branch for branch;
//! the goldens in `tests/string_functions.rs` come from a Spark 4.2.0 run.

#![expect(
    clippy::arithmetic_side_effects,
    reason = "every index is checked against the slice length before it is read; the offsets are at most four bytes"
)]

/// Appends the decoding of `src` to `out`, one U+FFFD per malformed sequence as Java counts them.
pub(super) fn decode_into(src: &[u8], out: &mut String) {
    let len = src.len();
    let mut sp = 0;
    while sp < len {
        let b1 = src[sp];
        sp += 1;
        if b1 < 0x80 {
            out.push(char::from(b1));
        } else if (0xc2..=0xdf).contains(&b1) {
            // Two bytes.
            match src.get(sp) {
                Some(&b2) if is_continuation(b2) => {
                    sp += 1;
                    push(out, (u32::from(b1 & 0x1f) << 6) | u32::from(b2 & 0x3f));
                }
                Some(_) => out.push('\u{fffd}'),
                None => {
                    out.push('\u{fffd}');
                    break;
                }
            }
        } else if (0xe0..=0xef).contains(&b1) {
            if sp + 1 < len {
                let (b2, b3) = (src[sp], src[sp + 1]);
                sp += 2;
                if malformed3(b1, b2) || !is_continuation(b3) {
                    out.push('\u{fffd}');
                    // Resume after the bytes Java reports: the lead, or the lead and one more.
                    sp = sp - 3 + if malformed3(b1, b2) { 1 } else { 2 };
                } else {
                    let c = (u32::from(b1 & 0x0f) << 12)
                        | (u32::from(b2 & 0x3f) << 6)
                        | u32::from(b3 & 0x3f);
                    push(out, c);
                }
            } else if sp < len && malformed3(b1, src[sp]) {
                out.push('\u{fffd}');
            } else {
                out.push('\u{fffd}');
                break;
            }
        } else if (0xf0..=0xf7).contains(&b1) {
            if sp + 2 < len {
                let (b2, b3, b4) = (src[sp], src[sp + 1], src[sp + 2]);
                sp += 3;
                let uc = (u32::from(b1 & 0x07) << 18)
                    | (u32::from(b2 & 0x3f) << 12)
                    | (u32::from(b3 & 0x3f) << 6)
                    | u32::from(b4 & 0x3f);
                if !is_continuation(b2)
                    || !is_continuation(b3)
                    || !is_continuation(b4)
                    || !(0x1_0000..=0x10_ffff).contains(&uc)
                {
                    out.push('\u{fffd}');
                    sp = sp - 4 + malformed4(&src[sp - 4..]);
                } else {
                    push(out, uc);
                }
            } else if b1 > 0xf4 || (sp < len && malformed4_2(b1, src[sp])) {
                out.push('\u{fffd}');
            } else {
                out.push('\u{fffd}');
                sp += 1;
                if sp < len && !is_continuation(src[sp]) {
                    continue;
                }
                break;
            }
        } else {
            // A stray continuation byte, `C0`/`C1`, or `F8`..`FF`.
            out.push('\u{fffd}');
        }
    }
}

fn push(out: &mut String, c: u32) {
    out.push(char::from_u32(c).unwrap_or('\u{fffd}'));
}

fn is_continuation(b: u8) -> bool {
    b & 0xc0 == 0x80
}

/// `E0` followed by a byte below `A0` is an overlong encoding.
fn e0_overlong(b1: u8, b2: u8) -> bool {
    b1 == 0xe0 && b2 & 0xe0 == 0x80
}

/// The JDK's `isMalformed3_2`.
fn malformed3(b1: u8, b2: u8) -> bool {
    e0_overlong(b1, b2) || !is_continuation(b2)
}

/// The JDK's `isMalformed4_2`.
fn malformed4_2(b1: u8, b2: u8) -> bool {
    (b1 == 0xf0 && !(0x90..=0xbf).contains(&b2))
        || (b1 == 0xf4 && b2 & 0xf0 != 0x80)
        || !is_continuation(b2)
}

/// The JDK's `malformed4`: how many bytes of a malformed four-byte sequence it reports (`src`
/// starts at the lead and holds at least four bytes).
fn malformed4(src: &[u8]) -> usize {
    let (b1, b2) = (src[0], src[1]);
    if b1 > 0xf4 || malformed4_2(b1, b2) {
        1
    } else if !is_continuation(src[2]) {
        2
    } else {
        3
    }
}
