// SPDX-License-Identifier: Apache-2.0
//! What the reads of Delta, Hudi and Lance tables share: the store and root URL of a table read by
//! path, its query-local key, and its columns as the analyzer takes them.

use std::collections::BTreeMap;

use krishiv_common::error::{InternalError, KrishivError, KrishivUnsupportedFeature};
use krishiv_common::secret::OptionValue;
use krishiv_exec::files::PathLocator;
use krishiv_io::StoreId;
use krishiv_plan::analyzer::TableColumn;
use krishiv_types::DataType;
use url::Url;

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
