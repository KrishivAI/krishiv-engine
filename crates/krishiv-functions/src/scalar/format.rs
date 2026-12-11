// SPDX-License-Identifier: Apache-2.0
//! `format_string` and `printf`: Java's `java.util.Formatter` over string,
//! boolean, integral, floating-point and decimal arguments.
//!
//! The conversions are `b B s S c C d o x X e E f g G a A h H n %`, with argument
//! indexes (`%2$s`, `%<s`), the flags `- # + space 0 , (`, a width and a
//! precision. `h`/`H` print Java's `hashCode()` of the boxed value (a
//! decimal's is Scala's `BigDecimal.hashCode`) and `a`/`A` Java's
//! hexadecimal floating point of a `float` or `double`. The date/time
//! conversions (`t`) are not implemented (ADR 0023 divergence: Spark formats
//! a timestamp's epoch microseconds). Rounding is Java's `HALF_UP` on the argument's shortest
//! decimal representation. What Java raises as a `java.util.*Exception`
//! (Spark gives it no error class) is `KRISHIV_INVALID_FORMAT_STRING`; an
//! argument index of 0 is `INVALID_PARAMETER_VALUE.ZERO_INDEX`.

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type};
use arrow_array::{Array, ArrayRef};
use arrow_schema::DataType;
use krishiv_common::error::{
    InvalidParameterValueZeroIndex, KrishivError, KrishivInvalidFormatString, UnableToAcquireMemory,
};
use krishiv_kernels::hash::murmur3_bytes;
use krishiv_kernels::text::{java_decimal_string, java_double_string, java_float_string32};

use super::args::{Inputs, is_string, unsupported};
use super::{BindArg, BindOptions, Binding, FamilyResult, bad_types, listed};

/// Every name this family binds.
pub(super) const NAMES: &[&str] = &["format_string", "printf"];

/// One argument value.
#[derive(Debug, Clone)]
enum Val {
    Null,
    Str(String),
    Bool(bool),
    /// An integral value and its width in bits (the width matters for the
    /// two's complement of `%x` and `%o`).
    Int(i64, u32),
    F32(f32),
    F64(f64),
    /// `unscaled × 10^-scale`.
    Dec(i128, i8),
}

impl Val {
    /// Java's class name, as `IllegalFormatConversionException` quotes it.
    fn class(&self) -> &'static str {
        match self {
            Self::Null => "null",
            Self::Str(_) => "java.lang.String",
            Self::Bool(_) => "java.lang.Boolean",
            Self::Int(_, 8) => "java.lang.Byte",
            Self::Int(_, 16) => "java.lang.Short",
            Self::Int(_, 32) => "java.lang.Integer",
            Self::Int(..) => "java.lang.Long",
            Self::F32(_) => "java.lang.Float",
            Self::F64(_) => "java.lang.Double",
            // Spark hands its own `Decimal` to the formatter, which only `%s` takes.
            Self::Dec(..) => "org.apache.spark.sql.types.Decimal",
        }
    }
}

/// The widest width or precision, and the longest result of one row, taken
/// before anything is allocated (Java would build strings up to 2 GiB).
const MAX_FIELD: usize = 1 << 24;
const MAX_ROW: usize = 1 << 28;

fn too_big(requested: usize) -> KrishivError {
    UnableToAcquireMemory {
        requested_bytes: requested.to_string(),
        received_bytes: "0".to_owned(),
    }
    .into()
}

fn bad(reason: impl Into<String>) -> KrishivError {
    KrishivInvalidFormatString {
        reason: reason.into(),
    }
    .into()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Index {
    Ordinary,
    Explicit(usize),
    Previous,
}

#[derive(Debug, Default, Clone, Copy)]
struct Flags {
    left: bool,
    alt: bool,
    plus: bool,
    space: bool,
    zero: bool,
    group: bool,
    paren: bool,
}

/// A parsed `%` specifier.
#[derive(Debug)]
struct Spec {
    index: Index,
    flags: Flags,
    width: Option<usize>,
    precision: Option<usize>,
    conv: char,
    upper: bool,
    /// The text as written, for error messages.
    text: String,
}

fn digits(chars: &[char], at: &mut usize) -> Option<usize> {
    let start = *at;
    let mut v: usize = 0;
    while let Some(d) = chars.get(*at).and_then(|c| c.to_digit(10)) {
        v = v.saturating_mul(10).saturating_add(d as usize);
        *at += 1;
    }
    (*at > start).then_some(v)
}

/// Parses the specifier after the `%` at `chars[*at - 1]`.
/// Sets a flag; a flag given twice is Java's `DuplicateFormatFlags`.
fn dup(flag: &mut bool) -> Result<(), KrishivError> {
    if std::mem::replace(flag, true) {
        return Err(bad("a flag is given twice"));
    }
    Ok(())
}

fn parse_spec(chars: &[char], at: &mut usize) -> Result<Spec, KrishivError> {
    let start = *at;
    let mut index = Index::Ordinary;
    let mut probe = *at;
    if let Some(n) = digits(chars, &mut probe)
        && chars.get(probe) == Some(&'$')
    {
        if n == 0 {
            return Err(InvalidParameterValueZeroIndex {
                function_name: "`format_string`".to_owned(),
                parameter: "`strfmt`".to_owned(),
            }
            .into());
        }
        index = Index::Explicit(n);
        *at = probe + 1;
    }
    let mut flags = Flags::default();
    loop {
        match chars.get(*at) {
            Some('-') => dup(&mut flags.left)?,
            Some('#') => dup(&mut flags.alt)?,
            Some('+') => dup(&mut flags.plus)?,
            Some(' ') => dup(&mut flags.space)?,
            Some('0') => dup(&mut flags.zero)?,
            Some(',') => dup(&mut flags.group)?,
            Some('(') => dup(&mut flags.paren)?,
            Some('<') => index = Index::Previous,
            _ => break,
        }
        *at += 1;
    }
    let width = digits(chars, &mut *at);
    let precision = if chars.get(*at) == Some(&'.') {
        *at += 1;
        Some(digits(chars, &mut *at).ok_or_else(|| bad("an unknown conversion '.'"))?)
    } else {
        None
    };
    let Some(&conv) = chars.get(*at) else {
        return Err(bad("an unknown conversion '%'"));
    };
    *at += 1;
    let text: String = std::iter::once('%')
        .chain(chars[start..*at].iter().copied())
        .collect();
    let upper = conv.is_ascii_uppercase();
    let lower = conv.to_ascii_lowercase();
    // Java has an upper-case form of only some conversions.
    let known = match lower {
        'b' | 's' | 'c' | 'x' | 'e' | 'g' | 'h' | 'a' => true,
        'd' | 'o' | 'f' | 'n' | '%' => !upper,
        't' => {
            return Err(unsupported(format!("format_string with {text}")));
        }
        _ => false,
    };
    if !known {
        return Err(bad(format!("an unknown conversion '{conv}' in '{text}'")));
    }
    for n in [width, precision].into_iter().flatten() {
        if n > MAX_FIELD {
            return Err(too_big(n));
        }
    }
    if (flags.left || flags.zero) && width.is_none() && lower != 'n' {
        return Err(bad(format!("{text} needs a width")));
    }
    if flags.left && flags.zero {
        return Err(bad(format!("illegal flags in {text}")));
    }
    if flags.plus && flags.space {
        return Err(bad(format!("illegal flags in {text}")));
    }
    let spec = Spec {
        index,
        flags,
        width,
        precision,
        conv: lower,
        upper,
        text,
    };
    check_flags(&spec)?;
    Ok(spec)
}

/// Java's per-conversion rules for flags and precision, checked whatever
/// the argument is (a NULL argument does not skip them).
fn check_flags(spec: &Spec) -> Result<(), KrishivError> {
    let f = spec.flags;
    let first = |names: &[(bool, char)]| names.iter().find(|(on, _)| *on).map(|(_, c)| *c);
    let others = [
        (f.alt, '#'),
        (f.plus, '+'),
        (f.space, ' '),
        (f.zero, '0'),
        (f.group, ','),
        (f.paren, '('),
    ];
    let banned = match spec.conv {
        'n' => {
            if spec.width.is_some() || spec.precision.is_some() {
                return Err(bad(format!("{} takes no width or precision", spec.text)));
            }
            first(&others).or(f.left.then_some('-'))
        }
        '%' | 'c' | 's' | 'b' | 'h' => {
            if spec.precision.is_some() && matches!(spec.conv, '%' | 'c') {
                return Err(bad(format!("precision does not fit {}", spec.text)));
            }
            first(&others)
        }
        'd' | 'o' | 'x' => {
            if spec.precision.is_some() {
                return Err(bad(format!("precision does not fit {}", spec.text)));
            }
            if spec.conv == 'd' {
                f.alt.then_some('#')
            } else {
                first(&[
                    (f.plus, '+'),
                    (f.space, ' '),
                    (f.group, ','),
                    (f.paren, '('),
                ])
            }
        }
        'e' => f.group.then_some(','),
        'a' => first(&[(f.paren, '('), (f.group, ',')]),
        'g' => f.alt.then_some('#'),
        _ => None,
    };
    banned.map_or(Ok(()), |c| Err(flags_mismatch(spec, c)))
}

/// The length Java pads by: UTF-16 code units.
fn java_len(s: &str) -> usize {
    s.encode_utf16().count()
}

fn pad(s: String, spec: &Spec) -> String {
    let Some(w) = spec.width else { return s };
    let len = java_len(&s);
    if len >= w {
        return s;
    }
    let fill = " ".repeat(w - len);
    if spec.flags.left {
        s + &fill
    } else {
        fill + &s
    }
}

fn mismatch(spec: &Spec, v: &Val) -> KrishivError {
    bad(format!("{} != {} in {}", spec.conv, v.class(), spec.text))
}

fn flags_mismatch(spec: &Spec, flag: char) -> KrishivError {
    bad(format!("flag '{flag}' does not fit {}", spec.text))
}

/// Inserts `,` between groups of three digits.
fn group(int: &str) -> String {
    let n = int.len();
    let mut out = String::with_capacity(n + n / 3);
    for (i, c) in int.chars().enumerate() {
        if i > 0 && (n - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    out
}

/// Sign, grouping and zero padding around the digits of a number.
fn finish_number(neg: bool, mut body: String, spec: &Spec) -> String {
    let f = spec.flags;
    let (mut prefix, mut suffix) = (String::new(), String::new());
    if neg {
        if f.paren {
            prefix.push('(');
            suffix.push(')');
        } else {
            prefix.push('-');
        }
    } else if f.plus {
        prefix.push('+');
    } else if f.space {
        prefix.push(' ');
    }
    if f.zero
        && let Some(w) = spec.width
    {
        let used = java_len(&prefix) + java_len(&body) + java_len(&suffix);
        if used < w {
            body = "0".repeat(w - used) + &body;
        }
    }
    pad(format!("{prefix}{body}{suffix}"), spec)
}

// ---------------------------------------------------------------------------
// Decimal digit strings.
// ---------------------------------------------------------------------------

/// A non-negative decimal `0.DIGITS × 10^dp`, `digits` without leading zeros
/// (empty for zero).
#[derive(Debug, Clone)]
struct Dec {
    digits: Vec<u8>,
    dp: i32,
}

impl Dec {
    fn from_f64(v: f64) -> Self {
        let a = v.abs();
        if a == 0.0 {
            return Self {
                digits: Vec::new(),
                dp: 0,
            };
        }
        let text = format!("{a:e}");
        let (mantissa, exp) = text.split_once('e').unwrap_or((&text, "0"));
        let digits = mantissa
            .bytes()
            .filter(u8::is_ascii_digit)
            .map(|b| b - b'0')
            .collect();
        Self {
            digits,
            dp: exp.parse::<i32>().unwrap_or(0) + 1,
        }
    }

    /// Keeps `keep` digits, rounding half up.
    fn round(&mut self, keep: i32) {
        let Ok(k) = usize::try_from(keep) else {
            // Everything is below the kept position.
            self.digits.clear();
            self.dp = 0;
            return;
        };
        if k >= self.digits.len() {
            return;
        }
        let up = self.digits[k] >= 5;
        self.digits.truncate(k);
        if up {
            let mut i = k;
            loop {
                if i == 0 {
                    self.digits.insert(0, 1);
                    self.dp += 1;
                    break;
                }
                i -= 1;
                if self.digits[i] == 9 {
                    self.digits[i] = 0;
                } else {
                    self.digits[i] += 1;
                    break;
                }
            }
        }
        while self.digits.last() == Some(&0) {
            self.digits.pop();
        }
        if self.digits.is_empty() {
            self.dp = 0;
        }
    }

    fn digit(&self, pos: i32) -> char {
        usize::try_from(pos)
            .ok()
            .and_then(|p| self.digits.get(p))
            .map_or('0', |d| char::from(b'0' + d))
    }

    /// Fixed notation with `prec` fraction digits (already rounded).
    fn fixed(&self, prec: usize, alt: bool) -> (String, String) {
        let int = if self.dp <= 0 {
            "0".to_owned()
        } else {
            (0..self.dp).map(|i| self.digit(i)).collect()
        };
        let frac: String = (0..i32::try_from(prec).unwrap_or(i32::MAX))
            .map(|j| self.digit(self.dp + j))
            .collect();
        let _ = alt;
        (int, frac)
    }
}

fn nan_or_infinity(v: f64, spec: &Spec) -> Option<String> {
    if spec.upper {
        return nan_or_infinity_lower(v, spec).map(|t| t.to_uppercase());
    }
    nan_or_infinity_lower(v, spec)
}

fn nan_or_infinity_lower(v: f64, spec: &Spec) -> Option<String> {
    if v.is_nan() {
        return Some(pad("NaN".to_owned(), spec));
    }
    if v.is_infinite() {
        let neg = v < 0.0;
        let body = "Infinity".to_owned();
        // Java never zero pads a non-finite value.
        let plain = Spec {
            flags: Flags {
                zero: false,
                ..spec.flags
            },
            ..clone_spec(spec)
        };
        return Some(finish_number(neg, body, &plain));
    }
    None
}

fn clone_spec(s: &Spec) -> Spec {
    Spec {
        index: s.index,
        flags: s.flags,
        width: s.width,
        precision: s.precision,
        conv: s.conv,
        upper: s.upper,
        text: s.text.clone(),
    }
}

/// A floating-point argument as a non-negative decimal and its
/// sign, or the text of a non-finite value.
fn as_decimal(v: &Val, spec: &Spec) -> Result<Result<(bool, Dec), String>, KrishivError> {
    Ok(match v {
        Val::F64(x) => match nan_or_infinity(*x, spec) {
            Some(t) => Err(t),
            None => Ok((x.is_sign_negative(), Dec::from_f64(*x))),
        },
        Val::F32(x) => {
            let x = f64::from(*x);
            match nan_or_infinity(x, spec) {
                Some(t) => Err(t),
                None => Ok((x.is_sign_negative(), Dec::from_f64(x))),
            }
        }
        other => return Err(mismatch(spec, other)),
    })
}

fn format_fixed(v: &Val, spec: &Spec) -> Result<String, KrishivError> {
    let (neg, mut d) = match as_decimal(v, spec)? {
        Ok(x) => x,
        Err(text) => return Ok(text),
    };
    let prec = spec.precision.unwrap_or(6);
    d.round(d.dp + i32::try_from(prec).unwrap_or(i32::MAX));
    let (int, frac) = d.fixed(prec, spec.flags.alt);
    let int = if spec.flags.group { group(&int) } else { int };
    let mut body = int;
    if prec > 0 || spec.flags.alt {
        body.push('.');
    }
    body.push_str(&frac);
    Ok(finish_number(neg, body, spec))
}

fn sci_body(d: &Dec, prec: usize, upper: bool, alt: bool) -> String {
    let mut body = String::new();
    body.push(d.digit(0));
    if prec > 0 || alt {
        body.push('.');
    }
    for j in 1..=i32::try_from(prec).unwrap_or(i32::MAX) {
        body.push(d.digit(j));
    }
    let exp = if d.digits.is_empty() { 0 } else { d.dp - 1 };
    body.push(if upper { 'E' } else { 'e' });
    body.push(if exp < 0 { '-' } else { '+' });
    body.push_str(&format!("{:02}", exp.abs()));
    body
}

fn format_sci(v: &Val, spec: &Spec) -> Result<String, KrishivError> {
    let (neg, mut d) = match as_decimal(v, spec)? {
        Ok(x) => x,
        Err(text) => return Ok(text),
    };
    let prec = spec.precision.unwrap_or(6);
    d.round(i32::try_from(prec).unwrap_or(i32::MAX).saturating_add(1));
    let body = sci_body(&d, prec, spec.upper, spec.flags.alt);
    Ok(finish_number(neg, body, spec))
}

fn format_general(v: &Val, spec: &Spec) -> Result<String, KrishivError> {
    let (neg, mut d) = match as_decimal(v, spec)? {
        Ok(x) => x,
        Err(text) => return Ok(text),
    };
    let prec = match spec.precision {
        None => 6,
        Some(0) => 1,
        Some(p) => p,
    };
    let p = i32::try_from(prec).unwrap_or(i32::MAX);
    d.round(p);
    let exp = if d.digits.is_empty() { 0 } else { d.dp - 1 };
    let body = if d.digits.is_empty() || (-4..p).contains(&exp) {
        let frac = usize::try_from((p - (exp + 1)).max(0)).unwrap_or(0);
        let frac = if d.digits.is_empty() { prec - 1 } else { frac };
        let (int, fr) = d.fixed(frac, false);
        let int = if spec.flags.group { group(&int) } else { int };
        if frac > 0 { format!("{int}.{fr}") } else { int }
    } else {
        sci_body(&d, prec - 1, spec.upper, false)
    };
    Ok(finish_number(neg, body, spec))
}

fn format_integer(v: &Val, spec: &Spec) -> Result<String, KrishivError> {
    let Val::Int(n, bits) = v else {
        return Err(mismatch(spec, v));
    };
    let f = spec.flags;
    match spec.conv {
        'd' => {
            let mut body = n.unsigned_abs().to_string();
            if f.group {
                body = group(&body);
            }
            Ok(finish_number(*n < 0, body, spec))
        }
        _ => {
            let mask = if *bits >= 64 {
                u64::MAX
            } else {
                (1u64 << *bits) - 1
            };
            let bits_value = n.cast_unsigned() & mask;
            let (mut digits, prefix) = if spec.conv == 'o' {
                (format!("{bits_value:o}"), "0")
            } else {
                (format!("{bits_value:x}"), "0x")
            };
            let prefix = if f.alt { prefix } else { "" };
            if spec.upper {
                digits = digits.to_uppercase();
            }
            let prefix = if spec.upper {
                prefix.to_uppercase()
            } else {
                prefix.to_owned()
            };
            if f.zero
                && let Some(w) = spec.width
            {
                let used = prefix.len() + digits.len();
                if used < w {
                    digits = "0".repeat(w - used) + &digits;
                }
            }
            Ok(pad(format!("{prefix}{digits}"), spec))
        }
    }
}

fn text_of(v: &Val) -> String {
    match v {
        Val::Null => "null".to_owned(),
        Val::Str(s) => s.clone(),
        Val::Bool(b) => b.to_string(),
        Val::Int(n, _) => n.to_string(),
        Val::F32(x) => java_float_string32(*x),
        Val::F64(x) => java_double_string(*x),
        Val::Dec(u, s) => java_decimal_string(*u, *s),
    }
}

/// Java's `hashCode()` of the boxed argument, as `%h` prints it: a string is
/// Spark's `UTF8String.hashCode` (Murmur3 seed 42 of its UTF-8 bytes).
fn java_hash_code(v: &Val) -> u32 {
    let fold = long_hash;
    match v {
        Val::Null => 0,
        Val::Str(s) => murmur3_bytes(s.as_bytes(), 42).cast_unsigned(),
        Val::Bool(b) => {
            if *b {
                1231
            } else {
                1237
            }
        }
        // `Byte`, `Short` and `Integer` hash to their value, `Long` folds its halves.
        Val::Int(n, 64) => fold(n.cast_unsigned()),
        Val::Int(n, _) => low_word(u128::from(n.cast_unsigned())),
        // `floatToIntBits` / `doubleToLongBits`: every NaN is the canonical one.
        Val::F32(x) => {
            if x.is_nan() {
                0x7fc0_0000
            } else {
                x.to_bits()
            }
        }
        Val::F64(x) => fold(if x.is_nan() {
            0x7ff8_0000_0000_0000
        } else {
            x.to_bits()
        }),
        Val::Dec(u, s) => scala_decimal_hash(*u, *s),
    }
}

/// The low 32 bits, as Java's `(int)` cast keeps them.
#[expect(
    clippy::cast_possible_truncation,
    reason = "Java's (int) cast keeps the low word"
)]
fn low_word(v: u128) -> u32 {
    v as u32
}

/// `Long.hashCode` (and `Double.hashCode` of the bits): the two halves xor'ed.
fn long_hash(bits: u64) -> u32 {
    low_word(u128::from(bits ^ (bits >> 32)))
}

/// Java's `BigInteger.hashCode` of `v`: its magnitude's 32-bit words, most
/// significant first, as `h = 31 * h + word`, times the sign.
fn big_integer_hash(v: i128) -> u32 {
    let mag = v.unsigned_abs();
    let mut h = 0u32;
    for shift in [96, 64, 32, 0] {
        h = h.wrapping_mul(31).wrapping_add(low_word(mag >> shift));
    }
    if v < 0 { h.wrapping_neg() } else { h }
}

/// Scala's `Statics.longHash`: the `int` when the value fits one, else
/// `Long.hashCode`.
fn scala_long_hash(v: i64) -> u32 {
    match i32::try_from(v) {
        Ok(i) => i.cast_unsigned(),
        Err(_) => long_hash(v.cast_unsigned()),
    }
}

/// Scala's `Statics.doubleHash`: the hash of the narrowest of `int`, `long`,
/// `float` and `double` that holds the value exactly.
fn scala_double_hash(d: f64) -> u32 {
    #[expect(
        clippy::cast_possible_truncation,
        reason = "Scala's saturating toInt / toLong / toFloat"
    )]
    let (i, l, f) = (d as i32, d as i64, d as f32);
    if f64::from(i) == d {
        i.cast_unsigned()
    } else if l as f64 == d {
        long_hash(l.cast_unsigned())
    } else if f64::from(f) == d {
        f.to_bits()
    } else {
        long_hash(d.to_bits())
    }
}

/// `unscaled × 10^-scale` without trailing zeros in the unscaled value.
fn strip_zeros(mut u: i128, mut scale: i32) -> (i128, i32) {
    if u == 0 {
        return (0, 0);
    }
    while u % 10 == 0 {
        u /= 10;
        scale -= 1;
    }
    (u, scale)
}

/// The value of Java's `Double.toString(d)` as `(unscaled, scale)`, trailing
/// zeros stripped.
fn java_double_digits(d: f64) -> Option<(i128, i32)> {
    let text = java_double_string(d);
    let (mantissa, exp) = match text.split_once('E') {
        Some((m, e)) => (m, e.parse::<i32>().ok()?),
        None => (text.as_str(), 0),
    };
    let frac = mantissa.split_once('.').map_or(0, |(_, f)| f.len());
    let digits: String = mantissa.chars().filter(|c| *c != '.').collect();
    let u = digits.parse::<i128>().ok()?;
    Some(strip_zeros(u, i32::try_from(frac).ok()? - exp))
}

/// Spark's `Decimal.hashCode`, which is Scala 2.13's `BigDecimal.hashCode`:
/// a whole value hashes as its `BigInt`, a value that `Double.toString` writes
/// exactly as the `double`, and any other as `MurmurHash3.mixLast` of the
/// stripped unscaled value's `BigInteger.hashCode` and its scale.
fn scala_decimal_hash(unscaled: i128, scale: i8) -> u32 {
    let (u, s) = strip_zeros(unscaled, i32::from(scale));
    if s <= 0 {
        // The whole value is no larger than `unscaled`, so it fits.
        let whole = 10_i128
            .checked_pow(s.unsigned_abs())
            .and_then(|p| u.checked_mul(p))
            .unwrap_or(u);
        return match i64::try_from(whole) {
            Ok(l) => scala_long_hash(l),
            Err(_) => big_integer_hash(whole),
        };
    }
    let d = java_decimal_string(unscaled, scale)
        .parse::<f64>()
        .unwrap_or(f64::NAN);
    if d.is_finite() && java_double_digits(d) == Some((u, s)) {
        return scala_double_hash(d);
    }
    // `mixLast(hash, data)`: the scale is the data word.
    let k = s
        .cast_unsigned()
        .wrapping_mul(0xcc9e_2d51)
        .rotate_left(15)
        .wrapping_mul(0x1b87_3593);
    k ^ big_integer_hash(u)
}

/// `Double.toHexString` without its sign: `0x1.ffp7`, `0x0.0000000000001p-1022`.
fn hex_string(v: f64) -> String {
    let bits = v.abs().to_bits();
    if bits == 0 {
        return "0x0.0p0".to_owned();
    }
    let exp = (bits >> 52) as i32;
    let frac = bits & ((1u64 << 52) - 1);
    let mut digits = format!("{frac:013x}");
    while digits.len() > 1 && digits.ends_with('0') {
        digits.pop();
    }
    if exp == 0 {
        format!("0x0.{digits}p-1022")
    } else {
        format!("0x1.{digits}p{}", exp - 1023)
    }
}

/// Java `Formatter.hexDouble`: the magnitude's hex text (no `0x`) with at
/// most `prec` hex digits, rounded half even (`prec` 0 keeps them all).
fn hex_double(d: f64, prec: usize) -> String {
    let full = |x: f64| hex_string(x)[2..].to_owned();
    // `Formatter` keeps every digit for a precision of 0 or past 12.
    let p = match u32::try_from(prec) {
        Ok(p @ 1..=12) if d.is_finite() && d != 0.0 => p,
        _ => return full(d),
    };
    let subnormal = d.abs() < f64::MIN_POSITIVE;
    // 2^54 brings a subnormal into the normal range.
    let d = if subnormal {
        d * 18_014_398_509_481_984.0
    } else {
        d
    };
    let shift = 52 - 4 * p;
    let bits = d.to_bits();
    let mut signif = (bits & !(1u64 << 63)) >> shift;
    let rest = bits & ((1u64 << shift) - 1);
    let half = 1u64 << (shift - 1);
    let round = rest & half != 0;
    let sticky = rest & !half != 0;
    if round && (sticky || signif & 1 == 1) {
        signif += 1;
    }
    let rounded = f64::from_bits((bits & (1u64 << 63)) | (signif << shift));
    if rounded.is_infinite() {
        return "1.0p1024".to_owned();
    }
    let res = full(rounded);
    if !subnormal {
        return res;
    }
    match res.split_once('p') {
        Some((m, e)) => format!("{m}p{}", e.parse::<i32>().unwrap_or(0) - 54),
        None => res,
    }
}

/// `%a` / `%A`: Java's hexadecimal floating point of a `float` or `double`.
fn format_hex_float(v: &Val, spec: &Spec) -> Result<String, KrishivError> {
    let x = match v {
        Val::F64(x) => *x,
        Val::F32(x) => f64::from(*x),
        _ => return Err(mismatch(spec, v)),
    };
    if let Some(t) = nan_or_infinity(x, spec) {
        return Ok(t);
    }
    let prec = match spec.precision {
        None => 0,
        Some(0) => 1,
        Some(p) => p,
    };
    let s = hex_double(x.abs(), prec);
    let (mantissa, exp) = s.split_once('p').unwrap_or((&s, "0"));
    let mut mantissa = mantissa.to_owned();
    if prec != 0 {
        let have = mantissa.split_once('.').map_or(0, |(_, f)| f.len());
        if !mantissa.contains('.') {
            mantissa.push('.');
        }
        if prec > have {
            mantissa.push_str(&"0".repeat(prec - have));
        }
    }
    let f = spec.flags;
    let neg = x.is_sign_negative();
    let mut out = String::new();
    if neg {
        out.push('-');
    } else if f.plus {
        out.push('+');
    } else if f.space {
        out.push(' ');
    }
    out.push_str(if spec.upper { "0X" } else { "0x" });
    if f.zero
        && let Some(w) = spec.width
    {
        // Java counts the text before the precision's zeros are added.
        let lead = if neg || f.plus || f.space { 3 } else { 2 };
        let n = w.saturating_sub(s.len() + lead);
        out.push_str(&"0".repeat(n));
    }
    if spec.upper {
        mantissa = mantissa.to_uppercase();
    }
    out.push_str(&mantissa);
    out.push(if spec.upper { 'P' } else { 'p' });
    out.push_str(exp);
    Ok(pad(out, spec))
}

fn truncate(mut s: String, precision: Option<usize>) -> String {
    if let Some(p) = precision
        && let Some((at, _)) = s.char_indices().nth(p)
    {
        s.truncate(at);
    }
    s
}

fn format_one(v: &Val, spec: &Spec) -> Result<String, KrishivError> {
    if matches!(v, Val::Null) && !matches!(spec.conv, 'b' | 's') {
        // Java prints `null` for any other conversion.
        let t = truncate("null".to_owned(), spec.precision);
        return Ok(pad(if spec.upper { t.to_uppercase() } else { t }, spec));
    }
    match spec.conv {
        's' | 'b' | 'h' => {
            let text = if spec.conv == 'h' {
                format!("{:x}", java_hash_code(v))
            } else if spec.conv == 'b' {
                match v {
                    Val::Null => "false".to_owned(),
                    Val::Bool(b) => b.to_string(),
                    _ => "true".to_owned(),
                }
            } else {
                text_of(v)
            };
            let t = truncate(text, spec.precision);
            Ok(pad(if spec.upper { t.to_uppercase() } else { t }, spec))
        }
        'c' => {
            let Val::Int(n, 8 | 16 | 32) = v else {
                return Err(mismatch(spec, v));
            };
            let c = u32::try_from(*n)
                .ok()
                .and_then(char::from_u32)
                .ok_or_else(|| bad(format!("{n} is not a code point in {}", spec.text)))?;
            let t = c.to_string();
            Ok(pad(if spec.upper { t.to_uppercase() } else { t }, spec))
        }
        'd' | 'o' | 'x' => format_integer(v, spec),
        'f' => format_fixed(v, spec),
        'e' => format_sci(v, spec),
        'a' => format_hex_float(v, spec),
        _ => format_general(v, spec),
    }
}

/// `format` over `args`.
fn format(fmt: &str, args: &[Val]) -> Result<String, KrishivError> {
    let chars: Vec<char> = fmt.chars().collect();
    let mut out = String::with_capacity(fmt.len() + 16);
    let (mut at, mut next, mut last) = (0usize, 0usize, None::<usize>);
    while at < chars.len() {
        let c = chars[at];
        at += 1;
        if c != '%' {
            out.push(c);
            continue;
        }
        let spec = parse_spec(&chars, &mut at)?;
        match spec.conv {
            'n' => {
                out.push('\n');
                continue;
            }
            '%' => {
                out.push_str(&pad("%".to_owned(), &spec));
                continue;
            }
            _ => {}
        }
        let idx = match spec.index {
            Index::Explicit(n) => n - 1,
            Index::Previous => last.ok_or_else(|| bad(format!("no argument for {}", spec.text)))?,
            Index::Ordinary => {
                next += 1;
                next - 1
            }
        };
        let v = args
            .get(idx)
            .ok_or_else(|| bad(format!("no argument for {}", spec.text)))?;
        last = Some(idx);
        out.push_str(&format_one(v, &spec)?);
        if out.len() > MAX_ROW {
            return Err(too_big(out.len()));
        }
    }
    Ok(out)
}

// ---------------------------------------------------------------------------
// Binding.
// ---------------------------------------------------------------------------

fn supported(t: &DataType) -> bool {
    is_string(t)
        || matches!(
            t,
            DataType::Null
                | DataType::Boolean
                | DataType::Int8
                | DataType::Int16
                | DataType::Int32
                | DataType::Int64
                | DataType::Float32
                | DataType::Float64
                | DataType::Decimal128(..)
        )
}

fn value_at(col: &ArrayRef, i: usize) -> Val {
    if col.is_null(i) {
        return Val::Null;
    }
    match col.data_type() {
        DataType::Utf8 => Val::Str(col.as_string::<i32>().value(i).to_owned()),
        DataType::Boolean => Val::Bool(col.as_boolean().value(i)),
        DataType::Int8 => Val::Int(i64::from(col.as_primitive::<Int8Type>().value(i)), 8),
        DataType::Int16 => Val::Int(i64::from(col.as_primitive::<Int16Type>().value(i)), 16),
        DataType::Int32 => Val::Int(i64::from(col.as_primitive::<Int32Type>().value(i)), 32),
        DataType::Int64 => Val::Int(col.as_primitive::<Int64Type>().value(i), 64),
        DataType::Float32 => Val::F32(col.as_primitive::<Float32Type>().value(i)),
        DataType::Float64 => Val::F64(col.as_primitive::<Float64Type>().value(i)),
        DataType::Decimal128(_, s) => Val::Dec(
            col.as_primitive::<arrow_array::types::Decimal128Type>()
                .value(i),
            *s,
        ),
        _ => Val::Null,
    }
}

fn bind_format(args: &[BindArg]) -> Result<Binding, KrishivError> {
    if args.is_empty() || !is_string(&args[0].data_type()) {
        return Err(bad_types("format_string", args));
    }
    if !args[1..].iter().all(|a| supported(&a.data_type())) {
        return Err(bad_types("format_string", args));
    }
    let count = args.len();
    Ok(Binding::new(DataType::Utf8, move |x: &Inputs<'_>| {
        let cols: Vec<ArrayRef> = (0..count)
            .map(|i| x.plain_column(i))
            .collect::<Result<_, _>>()?;
        let fmt = cols[0].as_string::<i32>();
        let mut out = arrow_array::builder::StringBuilder::new();
        let mut total = 0usize;
        let mut vals = Vec::with_capacity(count - 1);
        for i in 0..x.rows() {
            if fmt.is_null(i) {
                out.append_null();
                continue;
            }
            vals.clear();
            vals.extend(cols[1..].iter().map(|c| value_at(c, i)));
            let text = format(fmt.value(i), &vals)?;
            // The builder's offsets are i32: report instead of panicking.
            total = total.saturating_add(text.len());
            if total > i32::MAX as usize {
                return Err(UnableToAcquireMemory {
                    requested_bytes: total.to_string(),
                    received_bytes: "0".to_owned(),
                }
                .into());
            }
            out.append_value(text);
        }
        Ok(Arc::new(out.finish()) as ArrayRef)
    }))
}

pub(super) fn bind(name: &str, args: &[BindArg], _opts: &BindOptions) -> FamilyResult {
    let listed = listed(NAMES, name)?;
    Some((listed, bind_format(args)))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn f(fmt: &str, args: &[Val]) -> String {
        format(fmt, args).unwrap_or_else(|e| format!("ERR {e}"))
    }

    fn s(x: &str) -> Val {
        Val::Str(x.to_owned())
    }

    fn i(n: i64) -> Val {
        Val::Int(n, 32)
    }

    #[test]
    fn strings_and_indexes() {
        assert_eq!(f("Hello %s", &[s("World")]), "Hello World");
        assert_eq!(f("Hello %%%%", &[]), "Hello %%");
        assert_eq!(f("%1$s %3$s", &[i(1), i(2), i(3)]), "1 3");
        assert_eq!(
            f("Hello %s %1$s %s", &[s("World"), s("Hello again")]),
            "Hello World World Hello again"
        );
        assert_eq!(f("%s %<s", &[s("a")]), "a a");
        assert_eq!(f(">>%10s<<", &[s("Hello")]), ">>     Hello<<");
        assert_eq!(f(">>%-10s<<", &[s("Hello")]), ">>Hello     <<");
        assert_eq!(f(">>%10s<<", &[Val::Null]), ">>      null<<");
        assert_eq!(
            f("%.2s|%S|%b|%B", &[s("abc"), s("up"), Val::Null, i(1)]),
            "ab|UP|false|TRUE"
        );
        assert_eq!(f("a%nb", &[]), "a\nb");
    }

    #[test]
    fn integers() {
        assert_eq!(f("Hello %x", &[i(20)]), "Hello 14");
        assert_eq!(
            f("%x %X %o %#x", &[i(-1), Val::Int(255, 64), i(8), i(255)]),
            "ffffffff FF 10 0xff"
        );
        assert_eq!(f("%x", &[Val::Int(-1, 8)]), "ff");
        assert_eq!(
            f(
                "%,d|%+d|% d|%(d|%05d",
                &[i(1234567), i(5), i(5), i(-5), i(-42)]
            ),
            "1,234,567|+5| 5|(5)|-0042"
        );
        assert_eq!(f("%c%C", &[i(65), i(98)]), "AB");
    }

    #[test]
    fn floating_point() {
        assert_eq!(f("%f", &[Val::F64(1.5)]), "1.500000");
        assert_eq!(f("%.2f", &[Val::F64(1.005)]), "1.01");
        assert_eq!(f("%.1f", &[Val::F64(0.25)]), "0.3");
        assert_eq!(f("%.0f", &[Val::F64(2.5)]), "3");
        assert_eq!(f("%,.2f", &[Val::F64(1234567.891)]), "1,234,567.89");
        assert_eq!(f("%08.2f", &[Val::F64(-3.15159)]), "-0003.15");
        assert_eq!(f("%e", &[Val::F64(12345.6789)]), "1.234568e+04");
        assert_eq!(f("%.2E", &[Val::F64(0.000123)]), "1.23E-04");
        assert_eq!(f("%g", &[Val::F64(123.456)]), "123.456");
        assert_eq!(f("%g", &[Val::F64(0.00001234)]), "1.23400e-05");
        assert_eq!(
            f("%f %f", &[Val::F64(f64::NAN), Val::F64(f64::NEG_INFINITY)]),
            "NaN -Infinity"
        );
        assert_eq!(f("%s %s", &[Val::F64(1.0), Val::F32(0.1)]), "1.0 0.1");
    }

    /// `unscaled × 10^-scale` from its decimal text, as a `BD` literal types it.
    fn dec(text: &str) -> Val {
        let scale = text.split_once('.').map_or(0, |(_, f)| f.len());
        let digits: String = text.chars().filter(|c| *c != '.').collect();
        Val::Dec(
            digits.parse().unwrap_or_default(),
            i8::try_from(scale).unwrap_or_default(),
        )
    }

    /// `%h` / `%H`, from Spark 4.2.0 runs (`format_string('%h', ...)`).
    #[test]
    fn hash_codes() {
        for (fmt, arg, want) in [
            ("%h", s("abc"), "4ed2cbb4"),
            ("%H", s("abc"), "4ED2CBB4"),
            ("%h", s(""), "87fcd5c"),
            ("%h", i(10), "a"),
            ("%h", i(-5), "fffffffb"),
            ("%h", Val::Int(10, 64), "a"),
            ("%h", Val::Int(-5, 64), "4"),
            ("%h", Val::Int(1, 8), "1"),
            ("%h", Val::Int(1, 16), "1"),
            ("%h", Val::F64(255.5), "406ff000"),
            ("%h", Val::F64(f64::NAN), "7ff80000"),
            ("%h", Val::F64(-0.0), "80000000"),
            ("%h", Val::F32(1.5), "3fc00000"),
            ("%h", Val::Bool(true), "4cf"),
            ("%h", Val::Bool(false), "4d5"),
            ("%h", Val::Null, "null"),
            ("%10h|", s("abc"), "  4ed2cbb4|"),
            ("%-10h|", s("abc"), "4ed2cbb4  |"),
            ("%.2h", s("abc"), "4e"),
        ] {
            assert_eq!(f(fmt, &[arg]), want, "{fmt}");
        }
        assert!(f("%#h", &[s("abc")]).starts_with("ERR"));
    }

    /// A decimal's `%h` is Scala's `BigDecimal.hashCode` (Spark 4.2.0 runs).
    #[test]
    fn decimal_hash_codes() {
        for (text, want) in [
            ("1.5", "3fc00000"),
            ("10", "a"),
            ("10.00", "a"),
            ("-10", "fffffff6"),
            ("0", "0"),
            ("0.00", "0"),
            ("3000000000", "b2d05e00"),
            ("-3000000000", "b2d05dff"),
            ("12345678901234567890123", "855f9472"),
            ("-12345678901234567890123", "7aa06b8e"),
            ("0.1", "a6200003"),
            ("0.25", "3e800000"),
            ("1.10", "a6680003"),
            ("123.456", "5ac16358"),
            ("-123.456", "dac16358"),
            ("0.123456789012345678901234567890", "d1f26399"),
            ("100000000000000000000", "70347a38"),
            ("1000000000000000", "a4c50d7e"),
            ("4294967296.5", "41f80000"),
            ("0.0000000001", "e40cc164"),
            ("99999999999999999999999999999999999999", "c55f45f2"),
        ] {
            assert_eq!(f("%h", &[dec(text)]), want, "{text}");
        }
    }

    /// `%a` / `%A`, from Spark 4.2.0 runs.
    #[test]
    fn hex_floats() {
        let d = Val::F64;
        for (fmt, arg, want) in [
            ("%a", d(255.5), "0x1.ffp7"),
            ("%A", d(255.5), "0X1.FFP7"),
            ("%a", Val::F32(1.5), "0x1.8p0"),
            ("%a", Val::F32(1.1), "0x1.19999ap0"),
            ("%a", d(0.0), "0x0.0p0"),
            ("%a", d(-0.0), "-0x0.0p0"),
            ("%a", d(f64::NAN), "NaN"),
            ("%a", d(f64::INFINITY), "Infinity"),
            ("%a", d(4.9E-324), "0x0.0000000000001p-1022"),
            ("%A", d(4.9E-324), "0X0.0000000000001P-1022"),
            ("%.2a", d(1.0), "0x1.00p0"),
            ("%20a|", d(1.0), "             0x1.0p0|"),
            ("%-20a|", d(1.0), "0x1.0p0             |"),
            ("%+a", d(1.0), "+0x1.0p0"),
            ("% a", d(2.0), " 0x1.0p1"),
            ("%#a", d(1.0), "0x1.0p0"),
            ("%.1a", d(1.96875), "0x1.0p1"),
            ("%.1a", d(1.03125), "0x1.0p0"),
            ("%.1a", d(1.09375), "0x1.2p0"),
            ("%.3a", d(4.9E-324), "0x1.000p-1074"),
            ("%.1a", d(f64::MAX), "0x1.0p1024"),
            ("%020a|", d(1.0), "0x00000000000001.0p0|"),
            ("%020a|", d(-1.0), "-0x0000000000001.0p0|"),
            ("%020.3a|", d(1.0), "0x00000000000001.000p0|"),
            ("%.0a", d(1.5), "0x1.8p0"),
            ("%.13a", d(1.0), "0x1.0000000000000p0"),
            ("%.15a", d(1.0), "0x1.000000000000000p0"),
            ("%.2a", d(2.225_073_858_507_201_4E-308), "0x1.00p-1022"),
            ("%.2a", d(1.112_536_929_253_600_7E-308), "0x1.00p-1023"),
        ] {
            assert_eq!(f(fmt, &[arg]), want, "{fmt}");
        }
        for (fmt, arg) in [
            ("%(a", d(1.0)),
            ("%,a", d(1.0)),
            ("%a", i(10)),
            ("%a", dec("1.5")),
        ] {
            assert!(f(fmt, &[arg]).starts_with("ERR"), "{fmt}");
        }
    }

    #[test]
    fn errors() {
        for (fmt, args) in [
            ("Hello %s", vec![]),
            ("%1$s %4$s", vec![i(1), i(2), i(3)]),
            ("%d", vec![s("x")]),
            ("%f", vec![i(1)]),
            ("%I", vec![s("x")]),
            ("%-s", vec![s("x")]),
            ("%1$", vec![i(1)]),
            ("%.2d", vec![i(1)]),
            ("%#d", vec![i(1)]),
            ("%+x", vec![i(1)]),
            ("%-05d", vec![i(1)]),
            ("%<s", vec![i(1)]),
            ("%c", vec![i(-1)]),
            ("%tY", vec![i(1)]),
            ("%.1f", vec![Val::Dec(15, 1)]),
            ("%D", vec![i(1)]),
            ("%F", vec![Val::F64(1.0)]),
            ("%N", vec![]),
            ("%--5d", vec![i(1)]),
            ("%5n", vec![]),
            ("%.2%", vec![]),
            ("%#s", vec![s("x")]),
            ("%,e", vec![Val::F64(1.0)]),
            ("%#g", vec![Val::F64(1.0)]),
            ("%2c", vec![Val::Int(65, 64)]),
            ("%+c", vec![i(65)]),
            ("%.2d", vec![Val::Null]),
            ("%#d", vec![Val::Null]),
            ("%,x", vec![Val::Null]),
            ("%99999999999999999999s", vec![s("x")]),
            ("%.2147483647f", vec![Val::F64(1.0)]),
            ("%2147483647s", vec![s("x")]),
        ] {
            assert!(f(fmt, &args).starts_with("ERR"), "{fmt}");
        }
        assert!(format("%0$s", &[s("x")]).is_err());
        assert_eq!(
            f("%E %G", &[Val::F64(f64::NAN), Val::F64(f64::INFINITY)]),
            "NAN INFINITY"
        );
        // Many wide fields stay under the row cap.
        let wide = "%16777216s".repeat(20);
        assert!(format(&wide, &[s("x")]).is_err());
    }
}
