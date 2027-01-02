// SPDX-License-Identifier: Apache-2.0
//! The secrets in the options of a Python data source, and hiding them in the errors its code raises.

use std::borrow::Cow;
use std::sync::Arc;

use krishiv_common::error::KrishivError;
use krishiv_common::secret::{OptionValue, SecretString, SecretValue, is_sensitive_key};
use serde_json::Value;

/// The most secrets of one load that are masked.
const MAX_SECRETS: usize = 1_000;
/// The most bytes their texts may have together, in all the forms they are masked in.
const MAX_BYTES: usize = 1 << 20;
/// The most arrays and objects open at once in an option's JSON.
const MAX_DEPTH: usize = 1_000;
/// The most JSON texts that are read one inside a string of the other: each keeps its decoded text in memory
/// until the ones inside it are read.
const MAX_NESTED: usize = 4;

/// The secrets a source was given in its options, hidden in every error its code raises: a Python exception
/// may quote one without the label a redactor would know it by. The forms known here are masked for the
/// client; code can write a secret in others, so the error is also marked as its client's only
/// ([`KrishivError::for_its_client_only`]) and the query history, which other principals may read, does not
/// keep its text. Options whose secrets cannot all be masked (too many, too deep, a number Python shows otherwise
/// than it is written) leave no text at all.
#[derive(Clone, Default)]
pub struct SourceSecrets {
    /// The source's name as the client asked for it.
    source: Arc<str>,
    found: Arc<Found>,
}

impl std::fmt::Debug for SourceSecrets {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("SourceSecrets")
            .field(&self.found.texts.len())
            .finish()
    }
}

impl SourceSecrets {
    /// The secret texts of `options`, given to the source `source`, each also as Python's `repr` and `ascii`
    /// and as JSON write it.
    pub(super) fn of<'a>(
        source: &str,
        options: impl Iterator<Item = (&'a String, &'a OptionValue)>,
    ) -> Self {
        let mut found = Found::default();
        for (name, value) in options {
            // The value was classified by the name as the client wrote it; `name` is lower-cased, and `dbPwd`
            // is sensitive where `dbpwd` is not.
            let sensitive = matches!(value, OptionValue::Secret(_)) || is_sensitive_key(name);
            found.value(value, sensitive);
            if let Ok(text) = super::option_text(value) {
                found.json(&text, sensitive, MAX_NESTED);
            }
        }
        Self {
            source: source.into(),
            found: Arc::new(found),
        }
    }

    /// `error` without the secrets, for the client only.
    #[must_use]
    pub fn hide(&self, error: KrishivError) -> KrishivError {
        if !self.found.any {
            return error;
        }
        let error = if self.found.withheld {
            error.with_message_withheld(&format!(
                "data source `{}`: its options hold secrets that cannot all be masked, so the message is not shown",
                self.source
            ))
        } else {
            let texts = self.found.texts.iter();
            let values: Vec<&str> = texts.map(SecretString::expose_secret).collect();
            error.with_values_redacted(&values)
        };
        error.for_its_client_only(&self.source)
    }
}

/// What a walk over the options found.
#[derive(Default)]
struct Found {
    texts: Vec<SecretString>,
    secrets: usize,
    bytes: usize,
    /// A name that holds secrets or a secret was seen, whatever is under the name.
    any: bool,
    /// `texts` is not complete, so no text of the source may be shown.
    withheld: bool,
}

impl Found {
    fn value(&mut self, value: &OptionValue, sensitive: bool) {
        for secret in value.secret_texts() {
            self.any = true;
            self.add(&secret);
        }
        self.any |= sensitive;
    }

    /// Keeps `secret` in each form it may be shown in.
    fn add(&mut self, secret: &SecretString) {
        let text = secret.expose_secret();
        if self.withheld || text.is_empty() {
            return;
        }
        self.secrets += 1;
        // Before the forms are made, which are longer.
        if self.secrets > MAX_SECRETS || self.bytes + text.len() > MAX_BYTES {
            self.stop();
            return;
        }
        let mut forms = vec![text.to_owned()];
        for form in shown_forms(text) {
            if !forms.contains(&form) {
                forms.push(form);
            }
        }
        self.bytes += forms.iter().map(String::len).sum::<usize>();
        self.texts.extend(forms.into_iter().map(SecretString::new));
        if self.bytes > MAX_BYTES {
            self.stop();
        }
    }

    fn stop(&mut self) {
        self.any = true;
        self.withheld = true;
        self.texts = Vec::new();
    }

    /// Adds the secrets inside `text` when it is a JSON array or object: the paths of a load with several
    /// are one JSON array (`paths`), and client code reads the strings, not the array's text. Under a
    /// sensitive name (`sensitive`) each string and number at any depth is a secret, as it is written.
    ///
    /// One pass over the text that keeps only the open levels: an option can be as long as a message, and
    /// its tree many times that. It takes what Python's `json` takes and `serde_json` does not (`NaN`, a
    /// lone surrogate), and reads text that is not JSON as far as it looks like it. `nested` is how many more
    /// JSON texts may be one inside the other, this one included.
    fn json(&mut self, text: &str, sensitive: bool, nested: usize) {
        let text = text.trim_start();
        if !text.starts_with(['[', '{', '"']) {
            // The text itself is masked, but a number alone is JSON too, which Python may show otherwise.
            if sensitive && is_rewritten(text.trim_end()) {
                self.stop();
            }
            return;
        }
        let Some(nested) = nested.checked_sub(1) else {
            self.stop();
            return;
        };
        let bytes = text.as_bytes();
        // Whether the enclosing levels, this level and its next value are under a sensitive name.
        let mut outer = Vec::new();
        let (mut level, mut next) = (sensitive, sensitive);
        let mut at = 0;
        while let Some(byte) = bytes.get(at) {
            if self.withheld {
                return;
            }
            let start = at;
            at += 1;
            match byte {
                b'[' | b'{' => {
                    if outer.len() == MAX_DEPTH {
                        self.stop();
                        return;
                    }
                    outer.push(level);
                    level = next;
                }
                b']' | b'}' => {
                    level = outer.pop().unwrap_or(sensitive);
                    next = level;
                }
                b',' => next = level,
                b'"' => {
                    let Some(end) = string_end(bytes, at) else {
                        return;
                    };
                    let (Some(raw), Some(quoted)) = (text.get(at..end), text.get(start..=end))
                    else {
                        return;
                    };
                    at = end + 1;
                    let string = if raw.contains('\\') {
                        serde_json::from_str(quoted).map_or(Cow::Borrowed(raw), Cow::Owned)
                    } else {
                        Cow::Borrowed(raw)
                    };
                    if is_name(bytes, at) {
                        next = level || is_sensitive_key(&string);
                        self.any |= next;
                    } else {
                        self.string(&string, next, nested);
                    }
                }
                b':' | b' ' | b'\t' | b'\n' | b'\r' => {}
                _ => {
                    while bytes
                        .get(at)
                        .is_some_and(|b| !b",:[]{}\" \t\n\r".contains(b))
                    {
                        at += 1;
                    }
                    if let Some(word) = text.get(start..at)
                        && next
                        && !matches!(word, "null" | "true" | "false")
                    {
                        if is_rewritten(word) {
                            self.stop();
                            return;
                        }
                        self.add(&SecretString::new(word));
                    }
                }
            }
        }
    }

    /// A string value inside JSON, which may be JSON again.
    fn string(&mut self, text: &str, sensitive: bool, nested: usize) {
        let value = if sensitive {
            OptionValue::Secret(SecretValue::Inline(SecretString::new(text)))
        } else {
            OptionValue::from_user("", text)
        };
        self.value(&value, sensitive);
        // A copy of `text`, which can be long: not kept while the JSON inside is read.
        drop(value);
        self.json(text, sensitive, nested);
    }
}

/// Whether Python shows the JSON number `word` otherwise than it is written: `1.2e7` is `12000000.0`. An integer
/// is shown as written. Rust's debug form is Python's `repr` but for exponents, and for the last digit of a number with
/// more than the 15 digits every `f64` keeps: both count as rewritten.
fn is_rewritten(word: &str) -> bool {
    if !word.contains(['.', 'e', 'E']) {
        return false;
    }
    let Ok(number) = word.parse::<f64>() else {
        return false;
    };
    let digits = word.chars().filter(char::is_ascii_digit);
    word.contains(['e', 'E'])
        || digits.skip_while(|digit| *digit == '0').count() > 15
        || format!("{number:?}") != word
}

/// Where the JSON string whose first character is at `at` has its closing quote.
fn string_end(bytes: &[u8], mut at: usize) -> Option<usize> {
    loop {
        match bytes.get(at)? {
            b'"' => return Some(at),
            b'\\' => at += 2,
            _ => at += 1,
        }
    }
}

/// Whether the string that ended before `at` is the name of a field.
fn is_name(bytes: &[u8], at: usize) -> bool {
    bytes
        .iter()
        .skip(at)
        .find(|b| !b.is_ascii_whitespace())
        .is_some_and(|b| *b == b':')
}

/// `text` as Python's `repr` and `ascii` and as JSON write it, without the quotes around it.
fn shown_forms(text: &str) -> [String; 6] {
    let repr = python_repr(text, false);
    let ascii = python_repr(text, true);
    // Python escapes a single quote only in a text that has both kinds.
    let [repr_quoted, ascii_quoted] = [&repr, &ascii].map(|form| form.replace('\'', "\\'"));
    // `json.dumps` writes ASCII only unless it is told otherwise, in UTF-16 units.
    let json = Value::from(text).to_string();
    let json = json
        .strip_prefix('"')
        .and_then(|rest| rest.strip_suffix('"'))
        .unwrap_or(&json)
        .to_owned();
    let mut json_ascii = String::with_capacity(json.len());
    for c in json.chars() {
        if matches!(c, ' '..='~') {
            json_ascii.push(c);
        } else {
            for unit in c.encode_utf16(&mut [0; 2]) {
                json_ascii.push_str(&format!("\\u{unit:04x}"));
            }
        }
    }
    [repr, repr_quoted, ascii, ascii_quoted, json, json_ascii]
}

/// `text` as Python's `repr` escapes it, except for its quotes; with `ascii`, every character that is not
/// ASCII too.
fn python_repr(text: &str, ascii: bool) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        let code = u32::from(c);
        match c {
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            _ if !(c.is_control() || is_unprintable(c) || (ascii && !c.is_ascii())) => out.push(c),
            _ if code <= 0xff => out.push_str(&format!("\\x{code:02x}")),
            _ if code <= 0xffff => out.push_str(&format!("\\u{code:04x}")),
            _ => out.push_str(&format!("\\U{code:08x}")),
        }
    }
    out
}

/// Whether `c` is of the categories `str.isprintable` refuses (other and separator, but the space). Rust's
/// debug form escapes the same ones, and a combining mark only at the start of a text.
fn is_unprintable(c: char) -> bool {
    let shown: String = ['a', c].iter().collect();
    shown.escape_debug().skip(1).take(3).eq("\\u{".chars())
}

#[cfg(test)]
mod tests {
    use krishiv_common::error::KrishivUnsupportedFeature;

    use super::*;

    fn hidden(options: &[(&str, &str)], shown: &str) -> KrishivError {
        let options: Vec<(String, OptionValue)> = options
            .iter()
            .map(|(key, text)| ((*key).to_owned(), OptionValue::from_user(key, *text)))
            .collect();
        let secrets = SourceSecrets::of("mine", options.iter().map(|(name, value)| (name, value)));
        assert!(!format!("{secrets:?}").contains("p@w"));
        secrets.hide(
            KrishivUnsupportedFeature {
                feature: format!("<{shown}> fast"),
            }
            .into(),
        )
    }

    /// The shown forms are what Python 3.13 prints for `repr`, `ascii` and `json.dumps` of the secret.
    #[test]
    fn a_secret_is_hidden_in_each_form_python_shows_it_in() {
        let odd = "p\u{b}\u{a0}\u{2028}é\u{e000}\u{1f600}\u{e0001}\u{7f}w";
        let options = [
            ("password", "a\\b'\"\nc"),
            ("url", "https://user:p%40w@db/x"),
            ("token", odd),
            ("mode", "fast"),
        ];
        for shown in [
            "a\\b'\"\nc",
            r#"a\\b\'"\nc"#,
            r#"a\\b'\"\nc"#,
            "p%40w",
            "p@w",
            odd,
            "p\\x0b\\xa0\\u2028é\\ue000\u{1f600}\\U000e0001\\x7fw",
            r"p\x0b\xa0\u2028\xe9\ue000\U0001f600\U000e0001\x7fw",
            "p\\u000b\\u00a0\\u2028\\u00e9\\ue000\\ud83d\\ude00\\udb40\\udc01\\u007fw",
        ] {
            let text = hidden(&options, shown).to_string();
            assert!(
                text.contains("<*********(redacted)> fast"),
                "{shown}: {text}"
            );
        }
    }

    #[test]
    fn a_secret_inside_json_or_in_a_secret_url_is_hidden() {
        let paths = r#"["https://u:one%40x@h/a","/plain","https://u:t\"wo@h/b"]"#;
        let keyed = r#"{"host":"db","inner":{"password":"three"}}"#;
        let options = [
            ("paths", paths),
            ("conf", keyed),
            ("credentials", "https://u:four%40h@h/c"),
        ];
        for shown in ["one%40x", "one@x", "three", "four%40h", "four@h"] {
            let text = hidden(&options, shown).to_string();
            assert!(text.contains("<*********(redacted)>"), "{shown}: {text}");
        }
        let kept = hidden(&options, "/plain db").to_string();
        assert!(kept.contains("</plain db>"), "{kept}");
    }

    #[test]
    fn an_error_of_a_source_with_secrets_is_its_clients_only() {
        let others = hidden(&[("password", "pw")], "boom").text_for_others();
        let others = others.expect("marked");
        assert!(
            others.contains("`mine`") && !others.contains("boom"),
            "{others}"
        );
        assert_eq!(hidden(&[("mode", "pw")], "boom").text_for_others(), None);
    }
    fn found(name: &str, text: &str) -> Found {
        let mut found = Found::default();
        found.json(text, is_sensitive_key(name), MAX_NESTED);
        found
    }

    #[test]
    fn a_number_under_a_sensitive_name_is_hidden() {
        for conf in [
            r#"{"token":12345678}"#,
            r#"{"n":1,"inner":[{"token" : 12345678}]}"#,
            r#"{"tokens":[1.5,12345678]}"#,
            r#"{"token":{"value":"12345678","x":NaN}}"#,
            r#"{"x":NaN,"s":"\ud800","token":12345678}"#,
            r#"{"body":"{\"token\":12345678}"}"#,
        ] {
            let error = hidden(&[("conf", conf)], "at 12345678");
            let text = error.to_string();
            assert!(!text.contains("12345678"), "{conf}: {text}");
            assert!(text.contains("<at "), "{conf}: {text}");
            assert!(error.text_for_others().is_some(), "{conf}");
        }
        let plain = hidden(&[("conf", r#"{"n":12345678}"#)], "12345678");
        assert!(plain.to_string().contains("12345678"), "{plain}");
        assert_eq!(plain.text_for_others(), None);
    }

    #[test]
    fn a_number_python_shows_otherwise_leaves_no_message() {
        for number in [
            "1.2345678e7",
            "12345678.00",
            "0.00001",
            "1E5",
            "12345678901234567890.5",
            "1000000000000000.3",
        ] {
            let conf = format!(r#"{{"token":{number}}}"#);
            let text = hidden(&[("conf", &conf)], "12345678.0").to_string();
            assert!(!text.contains("12345678.0"), "{number}: {text}");
            assert!(text.contains("cannot all be masked"), "{number}: {text}");
            let harmless = format!(r#"{{"n":{number}}}"#);
            assert!(!found("conf", &harmless).any, "{number}");
        }
        for number in [
            "1.5",
            "-0.25",
            "12345678.0",
            "0.0001",
            "12345678901234567890",
        ] {
            let conf = format!(r#"{{"token":{number}}}"#);
            let text = hidden(&[("conf", &conf)], &format!("at {number}")).to_string();
            assert!(
                text.contains("<at *********(redacted)> fast"),
                "{number}: {text}"
            );
        }
    }

    #[test]
    fn a_number_alone_is_json_too() {
        for number in ["1.2345678e7", " 12345678.00\n", "1000000000000000.3"] {
            let text = hidden(&[("token", number)], "12345678.0").to_string();
            assert!(text.contains("cannot all be masked"), "{number}: {text}");
            assert!(!found("mode", number).any, "{number}");
        }
        for token in ["12345678", "1.5", "a.b.e"] {
            let text = hidden(&[("token", token)], &format!("at {token}")).to_string();
            let masked = "<at *********(redacted)> fast";
            assert!(text.contains(masked), "{token}: {text}");
        }
    }

    #[test]
    fn json_in_strings_is_read_to_a_limit() {
        // `texts` JSON texts, each but the innermost an array with the next as its string.
        let nested = |texts: usize| {
            let first = r#"{"token":"innermost"}"#.to_owned();
            (1..texts).fold(first, |inner, _| Value::from(vec![inner]).to_string())
        };
        let text = hidden(&[("conf", &nested(MAX_NESTED))], "innermost").to_string();
        assert!(text.contains("<*********(redacted)> fast"), "{text}");
        let error = hidden(&[("conf", &nested(MAX_NESTED + 1))], "innermost");
        let text = error.to_string();
        assert!(!text.contains("innermost"), "{text}");
        assert!(text.contains("cannot all be masked"), "{text}");
        assert!(error.text_for_others().is_some());
        // A string alone is JSON too.
        let text = hidden(&[("token", r#""in\u006eermost""#)], "innermost").to_string();
        assert!(text.contains("<*********(redacted)> fast"), "{text}");
    }

    #[test]
    fn a_sensitive_name_alone_makes_an_error_its_clients_only() {
        for conf in [r#"{"token":null}"#, r#"{"a":[{"password":true}]}"#] {
            let error = hidden(&[("conf", conf)], "boom");
            assert!(error.to_string().contains("boom"), "{conf}");
            assert!(error.text_for_others().is_some(), "{conf}");
        }
    }

    #[test]
    fn a_large_array_under_a_harmless_name_keeps_nothing() {
        let text = format!("[{}1]", "1,".repeat(1 << 20));
        let found = found("ids", &text);
        assert!(!found.any && !found.withheld);
        assert_eq!(found.texts.capacity(), 0);
    }

    #[test]
    fn more_secrets_than_are_kept_leave_no_message() {
        let many = format!("[{}\"last-one\"]", "\"other\",".repeat(MAX_SECRETS));
        let long = format!("[\"{}\",\"last-one\"]", "x".repeat(MAX_BYTES));
        // Short enough as it is written, too long with its escaped forms.
        let escaped = format!("[\"{}\",\"last-one\"]", "\u{e0001}".repeat(MAX_BYTES / 8));
        for tokens in [many, long, escaped] {
            assert!(found("tokens", &tokens).texts.is_empty());
            let error = hidden(&[("tokens", &tokens)], "last-one");
            let text = error.to_string();
            assert!(!text.contains("last-one"), "{text}");
            assert!(
                text.contains("`mine`") && text.contains("cannot all be masked"),
                "{text}"
            );
            assert!(!format!("{error:?}").contains("last-one"));
            assert!(error.text_for_others().is_some());
        }
        let deep = "[".repeat(MAX_DEPTH + 1);
        assert!(found("ids", &deep).withheld);
        assert!(!found("ids", &"[".repeat(MAX_DEPTH)).withheld);
    }

    #[test]
    fn text_that_only_looks_like_json_is_read_as_far_as_it_goes() {
        for text in [
            "[",
            "{\"",
            "{\"a\\",
            "]]}",
            "[\"é\\",
            "{\"token\":",
            "[é,ü]",
        ] {
            assert!(found("ids", text).texts.is_empty(), "{text}");
        }
    }
}
