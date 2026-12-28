// SPDX-License-Identifier: Apache-2.0
//! `format_string` and `printf`: Java's `java.util.Formatter` over string,
//! boolean, integral, floating-point and decimal arguments. A date, timestamp,
//! time or ANSI interval is the integer Spark holds it as (days, microseconds,
//! nanoseconds of a `TIME`, months), as Spark hands it to the formatter.
//!
//! The conversions are `b B s S c C d o x X e E f g G a A h H n %`, with argument
//! indexes (`%2$s`, `%<s`), the flags `- # + space 0 , (`, a width and a
//! precision. `h`/`H` print Java's `hashCode()` of the boxed value (a
//! decimal's is Scala's `BigDecimal.hashCode`) and `a`/`A` Java's
//! hexadecimal floating point of a `float` or `double`. The date/time
//! conversions (`t`) are not implemented (ADR 0023 divergence: Spark formats
//! a timestamp's epoch microseconds). Rounding is Java's `HALF_UP` on the argument's shortest
//! decimal representation. Every specifier is parsed and checked before any
//! argument is formatted, in the order of Java 21's `Formatter`; what Java
//! raises as a `java.util.*Exception` (Spark gives it no error class) is
//! `KRISHIV_INVALID_FORMAT_STRING` carrying that exception's class
//! (`exception`) and its exact message (`reason`), which Spark Connect sends
//! as Java's (`krishiv-connect-server` `status.rs`). A literal format that
//! contains `%0$` is Spark's own `INVALID_PARAMETER_VALUE.ZERO_INDEX`, raised
//! when the call is bound, before Java parses anything; a format from a column
//! goes to Java, whose exception it gets. Goldens: the Spark 4.2.0 grid
//! `tests/fixtures/spark-4.2.0/format-string-grid.json` (`spark_grid`).

use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    Date32Type, DurationMicrosecondType, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type,
    Int64Type, IntervalYearMonthType, Time64MicrosecondType, Time64NanosecondType,
    TimestampMicrosecondType,
};
use arrow_array::{Array, ArrayRef};
use arrow_schema::{DataType, IntervalUnit, TimeUnit};
use krishiv_common::error::{
    InvalidParameterValueZeroIndex, KrishivError, KrishivInvalidFormatString, UnableToAcquireMemory,
};
use krishiv_kernels::hash::murmur3_bytes;
use krishiv_kernels::text::{java_decimal_string, java_double_string, java_float_string32};

use super::args::{Inputs, is_string, to_utf8, unsupported};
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
            Self::Str(_) => "org.apache.spark.unsafe.types.UTF8String",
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

/// Java's `java.util.<exception>` with its message (Spark gives it no error
/// class).
fn java(exception: &str, message: impl Into<String>) -> KrishivError {
    KrishivInvalidFormatString {
        exception: format!("java.util.{exception}"),
        reason: message.into(),
    }
    .into()
}

fn unknown(conversion: impl std::fmt::Display) -> KrishivError {
    java(
        "UnknownFormatConversionException",
        format!("Conversion = '{conversion}'"),
    )
}

/// `Integer.MIN_VALUE`, what Java reports for a width or precision past `int`.
const INT_MIN_TEXT: &str = "-2147483648";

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
    /// `<`: the previous argument.
    prev: bool,
}

impl Flags {
    /// `Flags.toString`, in Java's order; `upper` is Java's internal `^`.
    fn text(self, upper: bool) -> String {
        [
            (self.left, '-'),
            (upper, '^'),
            (self.alt, '#'),
            (self.plus, '+'),
            (self.space, ' '),
            (self.zero, '0'),
            (self.group, ','),
            (self.paren, '('),
            (self.prev, '<'),
        ]
        .iter()
        .filter(|(on, _)| *on)
        .map(|(_, c)| *c)
        .collect()
    }

    /// The flags set in both.
    fn and(self, o: Self) -> Self {
        Self {
            left: self.left && o.left,
            alt: self.alt && o.alt,
            plus: self.plus && o.plus,
            space: self.space && o.space,
            zero: self.zero && o.zero,
            group: self.group && o.group,
            paren: self.paren && o.paren,
            prev: self.prev && o.prev,
        }
    }

    fn any(self) -> bool {
        !self.text(false).is_empty()
    }
}

/// The flags named by their characters (a mask for `checkBadFlags`).
fn mask(chars: &str) -> Flags {
    Flags {
        left: chars.contains('-'),
        alt: chars.contains('#'),
        plus: chars.contains('+'),
        space: chars.contains(' '),
        zero: chars.contains('0'),
        group: chars.contains(','),
        paren: chars.contains('('),
        prev: chars.contains('<'),
    }
}

/// A parsed `%` specifier.
#[derive(Debug, Clone)]
struct Spec {
    index: Index,
    flags: Flags,
    width: Option<usize>,
    precision: Option<usize>,
    conv: char,
    upper: bool,
}

impl Spec {
    /// `FormatSpecifier.toString`, as Java's messages quote a specifier:
    /// flags (no `^`), then the index, width, precision and conversion.
    fn java_text(&self) -> String {
        let mut t = format!("%{}", self.flags.text(false));
        if let Index::Explicit(n) = self.index {
            t.push_str(&format!("{n}$"));
        }
        if let Some(w) = self.width {
            t.push_str(&w.to_string());
        }
        if let Some(p) = self.precision {
            t.push_str(&format!(".{p}"));
        }
        t.push(if self.upper {
            self.conv.to_ascii_uppercase()
        } else {
            self.conv
        });
        t
    }

    fn missing_width(&self) -> KrishivError {
        java("MissingFormatWidthException", self.java_text())
    }

    /// `checkBadFlags`: every flag of `bad` that is set, in one message.
    fn bad_flags(&self, bad: &str) -> Result<(), KrishivError> {
        let hit = self.flags.and(mask(bad));
        if hit.any() {
            return Err(java(
                "FormatFlagsConversionMismatchException",
                format!("Conversion = {}, Flags = {}", self.conv, hit.text(false)),
            ));
        }
        Ok(())
    }

    fn illegal_flags(&self) -> KrishivError {
        java(
            "IllegalFormatFlagsException",
            format!("Flags = '{}'", self.flags.text(self.upper)),
        )
    }

    fn precision_error(&self) -> Result<(), KrishivError> {
        match self.precision {
            Some(p) => Err(java("IllegalFormatPrecisionException", p.to_string())),
            None => Ok(()),
        }
    }
}

/// A run of ASCII digits from `*at`: its start and end.
fn digit_run(chars: &[char], at: &mut usize) -> Option<(usize, usize)> {
    let start = *at;
    while chars.get(*at).is_some_and(char::is_ascii_digit) {
        *at += 1;
    }
    (*at > start).then_some((start, *at))
}

/// `Integer.parseInt` of a digit run: `None` past `int`.
fn java_int(chars: &[char], (from, to): (usize, usize)) -> Option<usize> {
    let mut v: usize = 0;
    for c in &chars[from..to] {
        v = v.checked_mul(10)?.checked_add(c.to_digit(10)? as usize)?;
        if v > i32::MAX as usize {
            return None;
        }
    }
    Some(v)
}

/// Parses the specifier after the `%` at `chars[*at - 1]` as Java's
/// `Formatter` does: the syntax first (a failure names the character after
/// the `%`), then the `FormatSpecifier` constructor's checks in its order.
fn parse_spec(chars: &[char], at: &mut usize) -> Result<Spec, KrishivError> {
    let start = *at;
    let first = chars.get(start).copied().unwrap_or('%');
    let mut probe = *at;
    let index_run = match digit_run(chars, &mut probe) {
        Some(run) if chars.get(probe) == Some(&'$') => {
            *at = probe + 1;
            Some(run)
        }
        _ => None,
    };
    let flags_from = *at;
    while chars.get(*at).is_some_and(|c| "-#+ 0,(<".contains(*c)) {
        *at += 1;
    }
    let flags_to = *at;
    let width_run = digit_run(chars, at);
    let precision_run = if chars.get(*at) == Some(&'.') {
        *at += 1;
        Some(digit_run(chars, at).ok_or_else(|| unknown(first))?)
    } else {
        None
    };
    let mut date_time = matches!(chars.get(*at), Some('t' | 'T'));
    if date_time {
        *at += 1;
        // With no conversion after it, Java reads the `t` as the conversion.
        if !matches!(chars.get(*at), Some(&c) if c.is_ascii_alphabetic() || c == '%') {
            *at -= 1;
            date_time = false;
        }
    }
    let conv = match chars.get(*at) {
        Some(&c) if c.is_ascii_alphabetic() || c == '%' => c,
        _ => return Err(unknown(first)),
    };
    *at += 1;

    let mut index = Index::Ordinary;
    if let Some(run) = index_run {
        match java_int(chars, run) {
            None => {
                return Err(java(
                    "IllegalFormatArgumentIndexException",
                    "Format argument index: (not representable as int)",
                ));
            }
            Some(0) => {
                return Err(java(
                    "IllegalFormatArgumentIndexException",
                    "Illegal format argument index = 0",
                ));
            }
            Some(n) => index = Index::Explicit(n),
        }
    }
    let mut flags = Flags::default();
    for c in &chars[flags_from..flags_to] {
        let flag = match c {
            '-' => &mut flags.left,
            '#' => &mut flags.alt,
            '+' => &mut flags.plus,
            ' ' => &mut flags.space,
            '0' => &mut flags.zero,
            ',' => &mut flags.group,
            '(' => &mut flags.paren,
            _ => &mut flags.prev,
        };
        if std::mem::replace(flag, true) {
            return Err(java(
                "DuplicateFormatFlagsException",
                format!("Flags = '{c}'"),
            ));
        }
    }
    if flags.prev {
        index = Index::Previous;
    }
    let width = match width_run {
        Some(run) => Some(
            java_int(chars, run)
                .ok_or_else(|| java("IllegalFormatWidthException", INT_MIN_TEXT))?,
        ),
        None => None,
    };
    let precision = match precision_run {
        Some(run) => Some(
            java_int(chars, run)
                .ok_or_else(|| java("IllegalFormatPrecisionException", INT_MIN_TEXT))?,
        ),
        None => None,
    };
    if date_time {
        let text: String = chars[start..*at].iter().collect();
        return Err(unsupported(format!("format_string with %{text}")));
    }
    if !"bBhHsScCdoxXeEfgGaA%n".contains(conv) {
        return Err(unknown(conv));
    }
    let spec = Spec {
        index,
        flags,
        width,
        precision,
        conv: conv.to_ascii_lowercase(),
        upper: conv.is_ascii_uppercase(),
    };
    check_spec(&spec)?;
    Ok(spec)
}

/// Java's `checkNumeric`.
fn check_numeric(spec: &Spec) -> Result<(), KrishivError> {
    let f = spec.flags;
    if spec.width.is_none() && (f.left || f.zero) {
        return Err(spec.missing_width());
    }
    if (f.plus && f.space) || (f.left && f.zero) {
        return Err(spec.illegal_flags());
    }
    Ok(())
}

/// Java's per-conversion checks of the specifier (`checkGeneral`,
/// `checkCharacter`, `checkInteger`, `checkFloat`, `checkText`), made
/// whatever the argument is (a NULL argument does not skip them).
fn check_spec(spec: &Spec) -> Result<(), KrishivError> {
    let f = spec.flags;
    match spec.conv {
        'b' | 'h' | 's' => {
            if spec.conv != 's' && f.alt {
                spec.bad_flags("#")?;
            }
            if spec.width.is_none() && f.left {
                return Err(spec.missing_width());
            }
            spec.bad_flags("+ 0,(")
        }
        'c' => {
            spec.precision_error()?;
            spec.bad_flags("#+ 0,(")?;
            if spec.width.is_none() && f.left {
                return Err(spec.missing_width());
            }
            Ok(())
        }
        'd' | 'o' | 'x' => {
            check_numeric(spec)?;
            spec.precision_error()?;
            spec.bad_flags(if spec.conv == 'd' { "#" } else { "," })
        }
        'e' | 'f' | 'g' | 'a' => {
            check_numeric(spec)?;
            match spec.conv {
                'a' => spec.bad_flags("(,"),
                'e' => spec.bad_flags(","),
                'g' => spec.bad_flags("#"),
                _ => Ok(()),
            }
        }
        '%' => {
            spec.precision_error()?;
            if mask("#+ 0,(<").and(f).any() {
                return Err(spec.illegal_flags());
            }
            if spec.width.is_none() && f.left {
                return Err(spec.missing_width());
            }
            Ok(())
        }
        _ => {
            // 'n'
            spec.precision_error()?;
            if let Some(w) = spec.width {
                return Err(java("IllegalFormatWidthException", w.to_string()));
            }
            if f.any() {
                return Err(spec.illegal_flags());
            }
            Ok(())
        }
    }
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

/// [`pad`], noting `surrogate` (its offset in `s`) in `lone` at its offset in
/// the padded text.
fn pad_noting(
    s: String,
    spec: &Spec,
    surrogate: Option<Surrogate>,
    lone: &mut Vec<Surrogate>,
) -> String {
    let len = s.len();
    let padded = pad(s, spec);
    if let Some((at, unit)) = surrogate {
        let shift = if spec.flags.left {
            0
        } else {
            padded.len() - len
        };
        lone.push((shift + at, unit));
    }
    padded
}

fn mismatch(spec: &Spec, v: &Val) -> KrishivError {
    java(
        "IllegalFormatConversionException",
        format!("{} != {}", spec.conv, v.class()),
    )
}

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
        // Java's shortest digits: it writes at least two, so the smallest
        // subnormal is `4.9E-324` where one digit (`5e-324`) would round-trip.
        let text = java_double_string(a);
        let (mantissa, exp) = text.split_once('E').unwrap_or((&text, "0"));
        let (whole, frac) = mantissa.split_once('.').unwrap_or((mantissa, ""));
        let mut digits: Vec<u8> = whole
            .bytes()
            .chain(frac.bytes())
            .map(|b| b - b'0')
            .collect();
        let zeros = digits.iter().take_while(|d| **d == 0).count();
        digits.drain(..zeros);
        while digits.last() == Some(&0) {
            digits.pop();
        }
        // Both counts are a few dozen digits at most.
        let dp = exp.parse::<i32>().unwrap_or(0) + i32::try_from(whole.len()).unwrap_or(0)
            - i32::try_from(zeros).unwrap_or(0);
        Self { digits, dp }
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
    s.clone()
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
    if spec.conv != 'd' {
        // `print(int)` etc.: these flags need a `BigInteger`.
        spec.bad_flags("( +")?;
    }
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
        // With a scale of zero or more the whole value is no larger than
        // `unscaled`. A negative scale (a legacy switch) can put it past
        // `i128`: the hash then differs from Spark's.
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

/// A UTF-16 surrogate that stands alone in one argument's text: the byte
/// offset of its `?` and the code unit. [`join_surrogates`] pairs it with a
/// neighbour once the whole row is assembled.
type Surrogate = (usize, u16);

/// `s` cut to `precision` UTF-16 units, as Java's `substring` does: a cut
/// inside a supplementary character keeps its high surrogate, returned
/// beside the text, which ends in `?` for it.
fn truncate(mut s: String, precision: Option<usize>) -> (String, Option<u16>) {
    let Some(p) = precision else { return (s, None) };
    let mut units = 0;
    let cut = s.char_indices().find_map(|(at, c)| {
        let before = units;
        units += c.len_utf16();
        (units > p).then_some((at, c, before < p))
    });
    let Some((at, c, splits)) = cut else {
        return (s, None);
    };
    s.truncate(at);
    let high = splits.then(|| c.encode_utf16(&mut [0; 2])[0]);
    if high.is_some() {
        s.push('?');
    }
    (s, high)
}

/// Replaces the `??` of each high surrogate directly followed by a low one
/// with the character they encode. Any other surrogate stays `?`, as Spark's
/// UTF-8 encoding of the Java result writes it.
fn join_surrogates(out: &mut String, lone: &[Surrogate]) {
    // Backwards, so that earlier offsets stay valid. A unit is high or low,
    // never both, so no two pairs overlap.
    for pair in lone.windows(2).rev() {
        let [(at, high), (next, low)] = *pair else {
            continue;
        };
        if next == at + 1
            && (0xD800..=0xDBFF).contains(&high)
            && (0xDC00..=0xDFFF).contains(&low)
            && let Some(Ok(c)) = char::decode_utf16([high, low]).next()
        {
            out.replace_range(at..=next, c.encode_utf8(&mut [0; 4]));
        }
    }
}

/// One argument's text under `spec`; a surrogate that stands alone in it is
/// added to `lone`, at its offset in the returned string.
fn format_one(v: &Val, spec: &Spec, lone: &mut Vec<Surrogate>) -> Result<String, KrishivError> {
    if spec.conv == 's' {
        // `printString`: `#` needs a `Formattable`, which no argument is.
        spec.bad_flags("#")?;
    }
    if matches!(v, Val::Null) && !matches!(spec.conv, 'b' | 's') {
        // Java prints `null` for any other conversion.
        let (t, _) = truncate("null".to_owned(), spec.precision);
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
            let (t, high) = truncate(text, spec.precision);
            let t = if spec.upper { t.to_uppercase() } else { t };
            // The cut surrogate's `?` is the last byte of the text.
            let high = high.map(|unit| (t.len() - 1, unit));
            Ok(pad_noting(t, spec, high, lone))
        }
        'c' => {
            let Val::Int(n, 8 | 16 | 32) = v else {
                return Err(mismatch(spec, v));
            };
            // A lone surrogate is a code point to Java.
            let surrogate = u16::try_from(*n)
                .ok()
                .filter(|unit| (0xD800..=0xDFFF).contains(unit));
            let c = u32::try_from(*n)
                .ok()
                .and_then(|u| match surrogate {
                    Some(_) => Some('?'),
                    None => char::from_u32(u),
                })
                .ok_or_else(|| {
                    java(
                        "IllegalFormatCodePointException",
                        // Java prints the `int` in hex, two's complement.
                        format!(
                            "Code point = 0x{:x}",
                            i32::try_from(*n).map_or(0, i32::cast_unsigned)
                        ),
                    )
                })?;
            let t = c.to_string();
            let t = if spec.upper { t.to_uppercase() } else { t };
            Ok(pad_noting(t, spec, surrogate.map(|unit| (0, unit)), lone))
        }
        'd' | 'o' | 'x' => format_integer(v, spec),
        'f' => format_fixed(v, spec),
        'e' => format_sci(v, spec),
        'a' => format_hex_float(v, spec),
        _ => format_general(v, spec),
    }
}

/// A format string parsed: the text between specifiers, and the specifiers.
enum Piece {
    Text(String),
    Spec(Spec),
}

/// Parses every specifier of `fmt`, as Java's `Formatter.format` does before
/// it formats any argument.
fn parse(fmt: &str) -> Result<Vec<Piece>, KrishivError> {
    let chars: Vec<char> = fmt.chars().collect();
    let mut pieces = Vec::new();
    let mut text = String::new();
    let mut at = 0usize;
    while at < chars.len() {
        let c = chars[at];
        at += 1;
        if c != '%' {
            text.push(c);
            continue;
        }
        if !text.is_empty() {
            pieces.push(Piece::Text(std::mem::take(&mut text)));
        }
        pieces.push(Piece::Spec(parse_spec(&chars, &mut at)?));
    }
    if !text.is_empty() {
        pieces.push(Piece::Text(text));
    }
    Ok(pieces)
}

/// A parsed format over `args`.
fn apply(pieces: &[Piece], args: &[Val]) -> Result<String, KrishivError> {
    let mut out = String::new();
    let (mut next, mut last) = (0usize, None::<usize>);
    let mut lone = Vec::new();
    for piece in pieces {
        let spec = match piece {
            Piece::Text(text) => {
                out.push_str(text);
                continue;
            }
            Piece::Spec(spec) => spec,
        };
        for n in [spec.width, spec.precision].into_iter().flatten() {
            if n > MAX_FIELD {
                return Err(too_big(n));
            }
        }
        match spec.conv {
            'n' => {
                out.push('\n');
                continue;
            }
            '%' => {
                out.push_str(&pad("%".to_owned(), spec));
                continue;
            }
            _ => {}
        }
        let missing = || {
            java(
                "MissingFormatArgumentException",
                format!("Format specifier '{}'", spec.java_text()),
            )
        };
        let idx = match spec.index {
            Index::Explicit(n) => n - 1,
            Index::Previous => last.ok_or_else(missing)?,
            Index::Ordinary => {
                next += 1;
                next - 1
            }
        };
        let v = args.get(idx).ok_or_else(missing)?;
        last = Some(idx);
        let mut noted = Vec::new();
        let text = format_one(v, spec, &mut noted)?;
        lone.extend(noted.iter().map(|&(at, unit)| (out.len() + at, unit)));
        out.push_str(&text);
        if out.len() > MAX_ROW {
            return Err(too_big(out.len()));
        }
    }
    join_surrogates(&mut out, &lone);
    Ok(out)
}

/// `format` over `args`.
#[cfg(test)]
fn format(fmt: &str, args: &[Val]) -> Result<String, KrishivError> {
    apply(&parse(fmt)?, args)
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
                | DataType::Date32
                | DataType::Timestamp(TimeUnit::Microsecond, _)
                | DataType::Time64(_)
                | DataType::Interval(IntervalUnit::YearMonth)
                | DataType::Duration(TimeUnit::Microsecond)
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
        DataType::Date32 => Val::Int(i64::from(col.as_primitive::<Date32Type>().value(i)), 32),
        DataType::Interval(IntervalUnit::YearMonth) => Val::Int(
            i64::from(col.as_primitive::<IntervalYearMonthType>().value(i)),
            32,
        ),
        DataType::Timestamp(TimeUnit::Microsecond, _) => {
            Val::Int(col.as_primitive::<TimestampMicrosecondType>().value(i), 64)
        }
        DataType::Duration(TimeUnit::Microsecond) => {
            Val::Int(col.as_primitive::<DurationMicrosecondType>().value(i), 64)
        }
        // Spark holds a `TIME` as nanoseconds of the day.
        DataType::Time64(TimeUnit::Nanosecond) => {
            Val::Int(col.as_primitive::<Time64NanosecondType>().value(i), 64)
        }
        DataType::Time64(_) => Val::Int(
            col.as_primitive::<Time64MicrosecondType>()
                .value(i)
                .saturating_mul(1_000),
            64,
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
    // Spark looks for `%0$` in a literal format when it builds the expression.
    if let BindArg::Literal(literal) = &args[0] {
        let text = to_utf8(literal.as_ref())?;
        if text.is_valid(0) && text.value(0).contains("%0$") {
            return Err(InvalidParameterValueZeroIndex {
                function_name: "`format_string`".to_owned(),
                parameter: "`strfmt`".to_owned(),
            }
            .into());
        }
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
        // A literal or repeated format is parsed once.
        let mut parsed: Option<(&str, Vec<Piece>)> = None;
        for i in 0..x.rows() {
            if fmt.is_null(i) {
                out.append_null();
                continue;
            }
            vals.clear();
            vals.extend(cols[1..].iter().map(|c| value_at(c, i)));
            let pattern = fmt.value(i);
            let pieces = match &mut parsed {
                Some((last, pieces)) if *last == pattern => pieces,
                slot => &mut slot.insert((pattern, parse(pattern)?)).1,
            };
            let text = apply(pieces, &vals)?;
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
    use arrow_array::{
        Date32Array, DurationMicrosecondArray, IntervalYearMonthArray, StringArray,
        Time64MicrosecondArray, Time64NanosecondArray, TimestampMicrosecondArray,
    };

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

    /// A fixture argument, written as the SQL literal the Spark run used.
    fn sql_arg(lit: &str) -> Val {
        if lit.starts_with("cast(null") {
            return Val::Null;
        }
        if let Some(t) = lit.strip_prefix('\'').and_then(|t| t.strip_suffix('\'')) {
            return s(t);
        }
        if let Some(rest) = lit.strip_prefix("cast(") {
            let (n, ty) = rest.split_once(" as ").unwrap_or_default();
            if ty == "float)" {
                return Val::F32(n.parse().unwrap_or_default());
            }
            let bits = match ty.trim_end_matches(')') {
                "tinyint" => 8,
                "smallint" => 16,
                _ => 32,
            };
            return Val::Int(n.parse().unwrap_or_default(), bits);
        }
        if let Some(d) = lit.strip_suffix("BD") {
            return dec(d);
        }
        if let Some(d) = lit.strip_suffix('D') {
            return Val::F64(d.parse().unwrap_or_default());
        }
        if let Some(n) = lit.strip_suffix('L') {
            return Val::Int(n.parse().unwrap_or_default(), 64);
        }
        if lit == "true" || lit == "false" {
            return Val::Bool(lit == "true");
        }
        i(lit.parse().unwrap_or_default())
    }

    /// Every case of the Spark 4.2.0 grid: the same result, or the same Java
    /// exception and message (`KRISHIV_INVALID_FORMAT_STRING`'s `exception`
    /// and `reason`).
    #[test]
    fn spark_grid() {
        let text = include_str!("../../../../tests/fixtures/spark-4.2.0/format-string-grid.json");
        let doc: serde_json::Value = serde_json::from_str(text).unwrap_or_default();
        let cases = doc["cases"].as_array().cloned().unwrap_or_default();
        assert!(cases.len() > 1_600, "{}", cases.len());
        let mut wrong = Vec::new();
        for case in cases {
            let fmt = case["format"].as_str().unwrap_or_default();
            let args: Vec<Val> = case["args"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|a| sql_arg(a.as_str().unwrap_or_default()))
                .collect();
            let got = match format(fmt, &args) {
                Ok(out) => format!("OK {out}"),
                Err(e) => {
                    let p = e.message_parameters();
                    let get = |k: &str| {
                        p.iter()
                            .find(|(n, _)| *n == k)
                            .map(|(_, v)| v.clone())
                            .unwrap_or_default()
                    };
                    format!(
                        "ERR {} {}: {}",
                        e.error_class().name(),
                        get("exception"),
                        get("reason")
                    )
                }
            };
            let want = match case["result"].as_str() {
                Some(r) => format!("OK {r}"),
                None => format!(
                    "ERR KRISHIV_INVALID_FORMAT_STRING {}: {}",
                    case["exception"].as_str().unwrap_or_default(),
                    case["message"].as_str().unwrap_or_default()
                ),
            };
            if got != want {
                wrong.push(format!(
                    "{fmt} {:?}\n  got  {got:?}\n  want {want:?}",
                    case["args"]
                ));
            }
        }
        assert!(
            wrong.is_empty(),
            "{} cases differ:\n{}",
            wrong.len(),
            wrong.join("\n")
        );
    }

    #[test]
    fn a_literal_format_with_a_zero_index_is_refused_when_bound() {
        for text in ["%q %0$s", "%%0$s"] {
            let literal: ArrayRef = Arc::new(StringArray::from(vec![text]));
            let arg = BindArg::Column {
                ty: DataType::Utf8,
                nullable: true,
            };
            let got = bind_format(&[BindArg::Literal(literal), arg]).map(|_| ());
            assert!(
                got.is_err_and(|e| e.error_class().name() == "INVALID_PARAMETER_VALUE.ZERO_INDEX"),
                "{text}"
            );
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
        assert!(
            f("%0$s", &[s("x")]).contains("Illegal format argument index = 0"),
            "a format from a column goes to Java"
        );
        // Every specifier is parsed before any argument is read.
        assert!(f("%d %q", &[s("x")]).contains("Conversion = 'q'"));
        assert!(f("%2$s %<s %s %s", &[s("x")]).contains("Format specifier '%2$s'"));
        assert!(f("%5t", &[i(1)]).contains("Conversion = 't'"));
        assert!(f("%c", &[i(0x11_0000)]).starts_with("ERR"));
        // Java's result is UTF-16: a pair assembled from two specifiers (or a
        // cut string and a `%c`) is one character (Java 17).
        let (high, low) = (i(0xD83D), i(0xDE00));
        let pair = [high.clone(), low.clone()];
        assert_eq!(f("%c%c", &pair), "\u{1F600}");
        assert_eq!(f("a%2c%-2cb", &pair), "a \u{1F600} b");
        assert_eq!(f("%c-%c", &pair), "?-?");
        assert_eq!(f("%-2c%c", &pair), "? ?");
        assert_eq!(f("%c%2c", &pair), "? ?");
        assert_eq!(f("%c%c", &[low.clone(), high]), "??");
        assert_eq!(f("%c%C", &[i(0xD800), i(0xDFFF)]), "\u{103FF}");
        assert_eq!(f("%1$c%2$c%1$c", &pair), "\u{1F600}?");
        assert_eq!(f("%.1s|%2.1s|", &[s("\u{1F600}"), s("\u{1F600}")]), "?| ?|");
        assert_eq!(f("%.1s%c", &[s("\u{1F600}"), low]), "\u{1F600}");
        assert_eq!(
            f(
                "%e|%g|%.3g",
                &[
                    Val::F64(f64::from_bits(1)),
                    Val::F64(f64::from_bits(1)),
                    Val::F64(f64::from_bits(1)),
                ]
            ),
            "4.900000e-324|4.90000e-324|4.90e-324"
        );
        assert_eq!(
            f("%E %G", &[Val::F64(f64::NAN), Val::F64(f64::INFINITY)]),
            "NAN INFINITY"
        );
        // Many wide fields stay under the row cap.
        let wide = "%16777216s".repeat(20);
        assert!(format(&wide, &[s("x")]).is_err());
    }

    /// Spark hands the formatter the integer behind a date, timestamp, time or
    /// interval (Spark 4.3.0 run).
    #[test]
    fn datetime_values_format_as_their_integers() {
        let columns: [(ArrayRef, &str); 6] = [
            (Arc::new(Date32Array::from(vec![18_262])), "18,262 18262"),
            (Arc::new(TimestampMicrosecondArray::from(vec![-1])), "-1 -1"),
            (Arc::new(IntervalYearMonthArray::from(vec![1])), "1 1"),
            (
                Arc::new(DurationMicrosecondArray::from(vec![1_000_000])),
                "1,000,000 1000000",
            ),
            (
                Arc::new(Time64NanosecondArray::from(vec![36_000_000_000_000])),
                "36,000,000,000,000 36000000000000",
            ),
            (
                Arc::new(Time64MicrosecondArray::from(vec![36_000_000_000])),
                "36,000,000,000,000 36000000000000",
            ),
        ];
        for (column, expected) in columns {
            assert!(supported(column.data_type()));
            let value = value_at(&column, 0);
            assert_eq!(f("%,d %1$s", &[value]), expected);
        }
    }
}
