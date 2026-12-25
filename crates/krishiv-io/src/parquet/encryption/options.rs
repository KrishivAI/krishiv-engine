// SPDX-License-Identifier: Apache-2.0
//! The `parquet.encryption.*` options, with the names, defaults and rules of
//! parquet-java's `PropertiesDrivenCryptoFactory`.

use std::collections::BTreeSet;
use std::time::Duration;

use krishiv_common::error::{KrishivInvalidFormatOptionValue, KrishivUnsupportedFeature};

use crate::error::{FormatError, FormatResult};
use crate::options::FormatOptions;

pub(crate) const FOOTER_KEY: &str = "parquet.encryption.footer.key";
pub(crate) const COLUMN_KEYS: &str = "parquet.encryption.column.keys";
pub(crate) const UNIFORM_KEY: &str = "parquet.encryption.uniform.key";
pub(crate) const COMPLETE_COLUMNS: &str = "parquet.encryption.complete.columns";
pub(crate) const PLAINTEXT_FOOTER: &str = "parquet.encryption.plaintext.footer";
pub(crate) const ALGORITHM: &str = "parquet.encryption.algorithm";
pub(crate) const DOUBLE_WRAPPING: &str = "parquet.encryption.double.wrapping";
pub(crate) const DATA_KEY_BITS: &str = "parquet.encryption.data.key.length.bits";
pub(crate) const KEK_BITS: &str = "parquet.encryption.kek.length.bits";
pub(crate) const CACHE_LIFETIME: &str = "parquet.encryption.cache.lifetime.seconds";
pub(crate) const ACCESS_TOKEN: &str = "parquet.encryption.key.access.token";
pub(crate) const MATERIAL_INTERNAL: &str = "parquet.encryption.key.material.store.internally";
pub(crate) const KMS_CLIENT: &str = "parquet.encryption.kms.client.class";

/// How a file is to be encrypted. It names master keys and holds none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::parquet) struct WriteOptions {
    /// The master key of the footer, or of the whole file when `uniform`.
    pub(in crate::parquet) footer: String,
    /// Column path and its master key.
    pub(in crate::parquet) columns: Vec<(String, String)>,
    pub(in crate::parquet) uniform: bool,
    /// The other columns get data keys wrapped with the footer's master key.
    pub(in crate::parquet) complete: bool,
    pub(in crate::parquet) plaintext_footer: bool,
    pub(in crate::parquet) key_bytes: usize,
    /// `None` wraps the data keys with the master key itself.
    pub(in crate::parquet) kek_bytes: Option<usize>,
}

fn invalid(key: &str, value: &str, reason: &str) -> FormatError {
    FormatError::Other(
        KrishivInvalidFormatOptionValue {
            value: format!("'{value}'"),
            option: format!("\"{key}\""),
            format: "\"parquet\"".to_owned(),
            reason: reason.to_owned(),
        }
        .into(),
    )
}

pub(in crate::parquet) fn unsupported(feature: &str) -> FormatError {
    FormatError::Other(
        KrishivUnsupportedFeature {
            feature: feature.to_owned(),
        }
        .into(),
    )
}

fn text<'a>(o: &'a FormatOptions, key: &str) -> Option<&'a str> {
    o.str(key).map(str::trim).filter(|v| !v.is_empty())
}

fn key_bytes(o: &FormatOptions, key: &str) -> FormatResult<usize> {
    match o.int(key).unwrap_or(128) {
        128 => Ok(16),
        256 => Ok(32),
        192 => Err(unsupported(&format!("{key} = 192"))),
        other => Err(invalid(key, &other.to_string(), "it must be 128 or 256")),
    }
}

/// How long unwrapped keys may be kept for the file's reader or writer.
pub(in crate::parquet) fn lifetime(o: &FormatOptions) -> Duration {
    Duration::from_secs(
        o.int(CACHE_LIFETIME)
            .and_then(|s| u64::try_from(s).ok())
            .unwrap_or(600),
    )
}

/// `masterKeyID:col,col;masterKeyID:col` as (column, master key) pairs.
fn column_keys(value: &str) -> FormatResult<Vec<(String, String)>> {
    let bad = |reason: &str| invalid(COLUMN_KEYS, value, reason);
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    for entry in value.split(';').map(str::trim).filter(|e| !e.is_empty()) {
        let (master, columns) = entry
            .split_once(':')
            .ok_or_else(|| bad("each entry must be <master key id>:<column>,<column>"))?;
        let master = master.trim();
        if master.is_empty() || columns.contains(':') {
            return Err(bad("each entry must be <master key id>:<column>,<column>"));
        }
        for column in columns.split(',').map(str::trim) {
            if column.is_empty() {
                return Err(bad("a column name is empty"));
            }
            if !seen.insert(column.to_owned()) {
                return Err(bad(&format!("the column {column} has two keys")));
            }
            out.push((column.to_owned(), master.to_owned()));
        }
    }
    if out.is_empty() {
        return Err(bad("it names no column"));
    }
    Ok(out)
}

/// The encryption `o` asks for; `None` for a plain file.
pub(in crate::parquet) fn write_options(o: &FormatOptions) -> FormatResult<Option<WriteOptions>> {
    let options = parse(o)?;
    if let Some(w) = &options {
        refuse_bloom_filters(o, w)?;
    }
    Ok(options)
}

/// Refuses a Bloom filter for an encrypted column. The engine writes none for
/// any column and ignores the option on plain files; here somebody could take
/// the filter for present, or for encrypted.
fn refuse_bloom_filters(o: &FormatOptions, w: &WriteOptions) -> FormatResult<()> {
    let encrypted = |column: &str| {
        w.uniform
            || w.complete
            || w.columns.iter().any(|(c, _)| {
                // Option keys may have lost their case on the way here.
                let (c, column) = (c.to_lowercase(), column.to_lowercase());
                let below = |a: &str, b: &str| {
                    a.strip_prefix(b)
                        .is_some_and(|rest| rest.is_empty() || rest.starts_with('.'))
                };
                below(&c, &column) || below(&column, &c)
            })
    };
    let because = if w.uniform {
        UNIFORM_KEY
    } else if w.complete {
        COMPLETE_COLUMNS
    } else {
        COLUMN_KEYS
    };
    for (key, column) in o.bloom_filters() {
        // Without a column it is the default of every column.
        if column.as_deref().is_none_or(encrypted) {
            return Err(invalid(
                key,
                "true",
                &format!(
                    "a Bloom filter of an encrypted column is not supported, and {because} encrypts it"
                ),
            ));
        }
    }
    Ok(())
}

fn parse(o: &FormatOptions) -> FormatResult<Option<WriteOptions>> {
    let (footer, columns, uniform) = (
        text(o, FOOTER_KEY),
        text(o, COLUMN_KEYS),
        text(o, UNIFORM_KEY),
    );
    let complete = o.bool(COMPLETE_COLUMNS).unwrap_or(false);
    if footer.is_none() && columns.is_none() && uniform.is_none() {
        if complete {
            return Err(invalid(COMPLETE_COLUMNS, "true", "it needs a footer key"));
        }
        return Ok(None);
    }
    match text(o, ALGORITHM) {
        None | Some("AES_GCM_V1") => {}
        Some("AES_GCM_CTR_V1") => {
            return Err(unsupported("Parquet encryption with AES_GCM_CTR_V1"));
        }
        Some(other) => return Err(invalid(ALGORITHM, other, "it must be AES_GCM_V1")),
    }
    if o.bool(MATERIAL_INTERNAL) == Some(false) {
        return Err(unsupported(
            "Parquet key material stored outside the file (parquet.encryption.key.material.store.internally = false)",
        ));
    }
    let key_bytes = key_bytes(o, DATA_KEY_BITS)?;
    let kek_bytes = if o.bool(DOUBLE_WRAPPING).unwrap_or(true) {
        Some(self::key_bytes(o, KEK_BITS)?)
    } else {
        None
    };
    let plaintext_footer = o.bool(PLAINTEXT_FOOTER).unwrap_or(false);
    if let Some(master) = uniform {
        if footer.is_some() || columns.is_some() || complete {
            return Err(invalid(
                UNIFORM_KEY,
                master,
                "a uniform key excludes a footer key, column keys and complete columns",
            ));
        }
        return Ok(Some(WriteOptions {
            footer: master.to_owned(),
            columns: Vec::new(),
            uniform: true,
            complete: false,
            plaintext_footer,
            key_bytes,
            kek_bytes,
        }));
    }
    let Some(footer) = footer else {
        return Err(invalid(
            COLUMN_KEYS,
            columns.unwrap_or_default(),
            "column keys need a footer key",
        ));
    };
    let columns = match columns {
        Some(value) => column_keys(value)?,
        None if complete => Vec::new(),
        None => {
            return Err(invalid(
                FOOTER_KEY,
                footer,
                "a footer key needs column keys or complete columns; use the uniform key for one key",
            ));
        }
    };
    Ok(Some(WriteOptions {
        footer: footer.to_owned(),
        columns,
        uniform: false,
        complete,
        plaintext_footer,
        key_bytes,
        kek_bytes,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::FileFormat;

    #[expect(clippy::unwrap_in_result, reason = "a test")]
    fn parse(options: &[(&str, &str)]) -> FormatResult<Option<WriteOptions>> {
        let user = options
            .iter()
            .map(|(k, v)| {
                (
                    (*k).to_owned(),
                    krishiv_common::secret::OptionValue::from_user(k, (*v).to_owned()),
                )
            })
            .collect();
        let session = krishiv_common::config::Config::default();
        let (o, _) = crate::parquet::ParquetFormat
            .options()
            .parse(&user, &session)
            .unwrap();
        write_options(&o)
    }

    #[test]
    fn no_key_is_a_plain_file() {
        assert_eq!(parse(&[]).unwrap(), None);
        assert_eq!(parse(&[(DATA_KEY_BITS, "256")]).unwrap(), None);
    }

    #[test]
    fn column_keys_follow_parquet_java() {
        let got = parse(&[
            (FOOTER_KEY, " f "),
            (COLUMN_KEYS, "k1: a , b.c ;k2:d;"),
            (DATA_KEY_BITS, "256"),
            (DOUBLE_WRAPPING, "false"),
        ])
        .unwrap()
        .unwrap();
        assert_eq!(got.footer, "f");
        let pairs: Vec<_> = got
            .columns
            .iter()
            .map(|(c, k)| (c.as_str(), k.as_str()))
            .collect();
        assert_eq!(pairs, [("a", "k1"), ("b.c", "k1"), ("d", "k2")]);
        assert_eq!((got.key_bytes, got.kek_bytes), (32, None));
    }

    #[test]
    fn bad_combinations_are_refused() {
        for options in [
            &[(FOOTER_KEY, "f")][..],
            &[(COLUMN_KEYS, "k:a")],
            &[(COMPLETE_COLUMNS, "true")],
            &[(UNIFORM_KEY, "u"), (FOOTER_KEY, "f")],
            &[(UNIFORM_KEY, "u"), (COMPLETE_COLUMNS, "true")],
            &[(FOOTER_KEY, "f"), (COLUMN_KEYS, "k:a;j:a")],
            &[(FOOTER_KEY, "f"), (COLUMN_KEYS, "k:a,,b")],
            &[(FOOTER_KEY, "f"), (COLUMN_KEYS, "a")],
            &[(FOOTER_KEY, "f"), (COLUMN_KEYS, ":a")],
            &[(UNIFORM_KEY, "u"), (DATA_KEY_BITS, "192")],
            &[(UNIFORM_KEY, "u"), (KEK_BITS, "64")],
            &[(UNIFORM_KEY, "u"), (ALGORITHM, "AES_GCM_CTR_V1")],
            &[(UNIFORM_KEY, "u"), (MATERIAL_INTERNAL, "false")],
        ] {
            assert!(parse(options).is_err(), "{options:?}");
        }
    }
}
