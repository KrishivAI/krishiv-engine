// SPDX-License-Identifier: Apache-2.0
//! What the reads of Delta, Lance and Paimon tables share: the store and root URL of a table read
//! by path, its query-local key, and its columns as the analyzer takes them.

use std::collections::BTreeMap;
#[cfg(any(feature = "lance", feature = "paimon"))]
use std::sync::Arc;

#[cfg(any(feature = "lance", feature = "paimon"))]
use krishiv_common::config::Config;
use krishiv_common::error::{InternalError, KrishivError, KrishivUnsupportedFeature};
use krishiv_common::secret::OptionValue;
use krishiv_exec::files::PathLocator;
use krishiv_io::StoreId;
#[cfg(any(feature = "lance", feature = "paimon"))]
use krishiv_plan::analyzer::AllowAll;
use krishiv_plan::analyzer::TableColumn;
use krishiv_types::DataType;
use url::Url;

#[cfg(any(feature = "lance", feature = "paimon"))]
use crate::access::PathPrefixPolicy;

/// Whether a file outside a table's folder may be read.
#[cfg(any(feature = "lance", feature = "paimon"))]
pub(crate) type Elsewhere = Arc<dyn Fn(&str) -> bool + Send + Sync>;

/// Which files outside a table's folder its metadata may lead to: every one, or when `confine`
/// (a server) those `config`'s path settings allow a user to read.
///
/// # Errors
/// A path setting that is not valid.
#[cfg(any(feature = "lance", feature = "paimon"))]
pub(crate) fn elsewhere(config: &Config, confine: bool) -> Result<Elsewhere, KrishivError> {
    if !confine {
        return Ok(Arc::new(|_: &str| true));
    }
    let policy = PathPrefixPolicy::from_config(config, Arc::new(AllowAll))?;
    Ok(Arc::new(move |place: &str| {
        policy.allows(&OptionValue::Plain(place.to_owned()))
    }))
}

/// The store and root URL of the table of `format` (its name in messages) read from `paths`.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` for other than one path or a path from a secret; an error of
/// the path's own.
pub(crate) fn located(
    locator: &dyn PathLocator,
    paths: &[OptionValue],
    options: &BTreeMap<String, OptionValue>,
    format: &str,
) -> Result<(StoreId, Url), KrishivError> {
    let [path] = paths else {
        return Err(unsupported(&format!(
            "a {format} read of other than one path"
        )));
    };
    let Some(text) = path.as_plain() else {
        return Err(unsupported(&format!("a {format} table path from a secret")));
    };
    let at = locator.locate_with_options(text, options)?;
    let url = if at.display.starts_with("file:") {
        let local = local_dir_path(at.path.as_ref());
        Url::from_directory_path(&local)
            .map_err(|()| internal(&format!("the {format} table path {local}")))?
    } else {
        let text = format!("{}/", at.display.trim_end_matches('/'));
        Url::parse(&text).map_err(|e| internal(&format!("the {format} table URL {text}: {e}")))?
    };
    Ok((at.store, url))
}

/// `Ok` when the table's columns `now` are the analyzed ones `scanned` (names and types), else
/// the refusal `changed` words.
///
/// # Errors
/// `KRISHIV_UNSUPPORTED_FEATURE` when they differ.
pub(crate) fn same_columns(
    now: &[TableColumn],
    scanned: &arrow_schema::SchemaRef,
    changed: impl FnOnce() -> String,
) -> Result<(), KrishivError> {
    let same = now.len() == scanned.fields().len()
        && now.iter().zip(scanned.fields()).all(|(c, f)| {
            c.name == *f.name() && DataType::from_arrow_field(f).is_ok_and(|t| t == c.data_type)
        });
    if same {
        Ok(())
    } else {
        Err(unsupported(&changed()))
    }
}

/// The columns of `schema`, nullability kept.
///
/// # Errors
/// An Arrow type without a Spark type.
pub(crate) fn fields_columns(
    schema: &arrow_schema::SchemaRef,
) -> Result<Vec<TableColumn>, KrishivError> {
    schema
        .fields()
        .iter()
        .map(|f| {
            Ok(TableColumn {
                name: f.name().clone(),
                data_type: DataType::from_arrow_field(f)?,
                nullable: f.is_nullable(),
                char_varchar: None,
            })
        })
        .collect()
}

pub(crate) fn unsupported(feature: &str) -> KrishivError {
    KrishivUnsupportedFeature {
        feature: feature.to_owned(),
    }
    .into()
}

pub(crate) fn internal(message: &str) -> KrishivError {
    InternalError {
        message: message.to_owned(),
    }
    .into()
}

/// The query-local key of the table at `root` read through `store`: two reads of one URL with
/// different `fs.*` options reach it through different stores (endpoint, credentials), so each
/// opens its own table.
pub(crate) fn table_key(store: &StoreId, root: &Url) -> String {
    format!("{}\u{0}{}", store.key(), root.as_str())
}

/// The absolute local directory path for a store-relative `path`: a POSIX path gains its root `/`;
/// a Windows drive path (`C:/Users/t`) is already absolute and `Url::from_directory_path` takes it
/// as is (a leading `/` would make it `/C:/...`, which Windows refuses). A UNC location
/// (`//server/share/t`) is not handled: it still becomes `///server/share/t`.
fn local_dir_path(path: &str) -> String {
    local_dir_path_for(path, cfg!(windows))
}

/// [`local_dir_path`] with the platform named, so both shapes are testable on one host.
fn local_dir_path_for(path: &str, windows: bool) -> String {
    let drive = windows && matches!(path.as_bytes(), [d, b':', ..] if d.is_ascii_alphabetic());
    if drive {
        path.to_owned()
    } else {
        format!("/{path}")
    }
}

#[cfg(test)]
mod local_dir_path_tests {
    use super::local_dir_path_for;

    #[test]
    fn a_posix_path_gains_its_root() {
        assert_eq!(local_dir_path_for("tmp/t", false), "/tmp/t");
        assert_eq!(local_dir_path_for("tmp/t", true), "/tmp/t");
    }

    #[test]
    fn a_windows_drive_path_is_already_absolute_only_on_windows() {
        assert_eq!(local_dir_path_for("C:/Users/t", true), "C:/Users/t");
        assert_eq!(local_dir_path_for("C:/Users/t", false), "/C:/Users/t");
    }
}

#[cfg(all(test, unix, any(feature = "lance", feature = "paimon")))]
mod tests {
    use krishiv_common::config::Config;

    use super::elsewhere;

    #[test]
    fn a_server_reads_other_folders_only_where_the_path_settings_allow() {
        let dir = tempfile::tempdir().unwrap();
        let allowed = dir.path().join("allowed");
        let secret = dir.path().join("secret");
        std::fs::create_dir(&allowed).unwrap();
        std::fs::create_dir(&secret).unwrap();
        let link = allowed.join("link");
        std::os::unix::fs::symlink(&secret, &link).unwrap();
        let config = Config::from_pairs([
            ("krishiv.io.local.allowedRoots", allowed.to_str().unwrap()),
            ("krishiv.io.objectStore.allowedPrefixes", "s3://lake/data"),
        ])
        .unwrap()
        .0;
        let file = |p: &std::path::Path| format!("file:{}", p.join("a.lance").display());
        let server = elsewhere(&config, true).unwrap();
        assert!(server(&file(&allowed)));
        assert!(server("s3://lake/data/a.lance"));
        for refused in [
            file(&secret),
            file(&link),
            file(&allowed.join("../secret")),
            "s3://lake/data2/a.lance".to_owned(),
            "s3://other/data/a.lance".to_owned(),
        ] {
            assert!(!server(&refused), "{refused}");
        }
        // No setting: nothing is allowed. Outside a server the user's own rights decide.
        assert!(!elsewhere(&Config::default(), true).unwrap()(&file(
            &allowed
        )));
        assert!(elsewhere(&config, false).unwrap()(&file(&secret)));
    }
}
