// SPDX-License-Identifier: Apache-2.0
//! Spark's time strings (`50s`, `100ms`), as the options of its streaming sources take them.

const EXPECTED: &str = "Time must be specified as seconds (s), milliseconds (ms), microseconds (us), \
                        minutes (m or min), hour (h), or day (d). E.g. 50s, 100ms, or 250us.";

/// Spark's `JavaUtils.timeStringAsMs`: a whole number, negative ones too, with an optional unit;
/// milliseconds without one. A value past `i64` milliseconds saturates, as Java's `TimeUnit` does.
///
/// # Errors
/// Spark's message, for the caller to put in its own error class.
pub fn time_string_ms(text: &str) -> Result<i64, String> {
    let fail = |why: String| format!("{EXPECTED}\n{why}");
    let lower = text.trim().to_ascii_lowercase();
    let unsigned = lower.strip_prefix('-').unwrap_or(&lower);
    let digits = unsigned
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(unsigned.len());
    let (number, unit) = lower.split_at(lower.len() - unsigned.len() + digits);
    if digits == 0 || !unit.bytes().all(|b| b.is_ascii_lowercase()) {
        return Err(fail(format!("Failed to parse time string: {text}")));
    }
    let n: i64 = number
        .parse()
        .map_err(|_| fail(format!("For input string: \"{number}\"")))?;
    let factor = match unit {
        "" | "ms" => 1,
        "us" => return Ok(n / 1000),
        "s" => 1000,
        "m" | "min" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        _ => return Err(fail(format!("Invalid suffix: \"{unit}\""))),
    };
    Ok(n.saturating_mul(factor))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn time_strings_follow_spark() {
        for (text, ms) in [
            ("15m", 900_000),
            (" 2MIN ", 120_000),
            ("7", 7),
            ("7ms", 7),
            ("1999us", 1),
            ("-1999us", -1),
            ("3s", 3000),
            ("-1h", -3_600_000),
            ("1d", 86_400_000),
            ("9223372036854775807d", i64::MAX),
            ("-9223372036854775808d", i64::MIN),
        ] {
            assert_eq!(time_string_ms(text), Ok(ms), "{text}");
        }
        for (text, why) in [
            ("", "Failed to parse time string: "),
            ("abc", "Failed to parse time string: abc"),
            ("1.5S", "Failed to parse time string: 1.5S"),
            ("5 s", "Failed to parse time string: 5 s"),
            ("--5", "Failed to parse time string: --5"),
            ("5weeks", "Invalid suffix: \"weeks\""),
            (
                "9223372036854775808s",
                "For input string: \"9223372036854775808\"",
            ),
        ] {
            assert_eq!(
                time_string_ms(text),
                Err(format!("{EXPECTED}\n{why}")),
                "{text}"
            );
        }
    }
}
