// SPDX-License-Identifier: Apache-2.0
//! An Iceberg view's metadata document (view spec, format 1), parsed or read from its metadata
//! file, and the [`StoredView`] a catalog answers from it. The SQL and the REST catalog share it.

use std::fmt;
use std::sync::Arc;

use iceberg::spec::{ViewMetadata, ViewRepresentation};
use krishiv_common::config::Config;
use krishiv_common::error::{
    InternalError, KrishivCatalogTableUnsupported, KrishivError, KrishivUnsupportedFeature,
};
use krishiv_plan::analyzer::{StoredView, TableColumn, TableIdent, ViewText};

use super::maintenance::expire::gunzipped;
use super::scan::read_capped;
use super::storage::{StorageRegistration, from_iceberg};
use super::table::max_metadata_bytes;
use super::types::spark_schema;

/// The newest view format this build reads (the only one the spec has).
const NEWEST_VIEW_FORMAT: i64 = 1;

/// An Iceberg view's metadata document, parsed.
#[derive(Clone)]
pub struct IcebergViewMetadata(Arc<ViewMetadata>);

impl fmt::Debug for IcebergViewMetadata {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IcebergViewMetadata")
            .field("view_uuid", &self.0.uuid())
            .field("current_version", &self.0.current_version_id())
            .finish_non_exhaustive()
    }
}

/// Removes the representations that are not SQL text: the spec lets a writer add other types and
/// a reader skip them, while iceberg-rust fails the whole document on one.
fn keep_sql_only(doc: &mut serde_json::Value) {
    let versions = doc.get_mut("versions").and_then(|v| v.as_array_mut());
    for version in versions.into_iter().flatten() {
        if let Some(texts) = version
            .get_mut("representations")
            .and_then(|r| r.as_array_mut())
        {
            texts.retain(|t| {
                t.get("type")
                    .and_then(serde_json::Value::as_str)
                    .is_none_or(|kind| kind == "sql")
            });
        }
    }
}

/// The JSON of the view `ident`'s metadata file, as [`IcebergViewMetadata::load`] reads it.
pub(super) async fn load_json(
    storage: &StorageRegistration,
    ident: &TableIdent,
    location: &str,
    config: &Config,
) -> Result<serde_json::Value, KrishivError> {
    let max = max_metadata_bytes(config);
    let refused = |detail: String| -> KrishivError {
        tracing::warn!(view = %ident.name, location, detail, "a view's metadata file was refused");
        let mut relation = ident.namespace.clone();
        relation.push(ident.name.clone());
        KrishivCatalogTableUnsupported {
            catalog: ident.catalog.clone(),
            relation_name: relation.join("."),
            feature: format!("a view metadata file `{location}` that {detail}"),
        }
        .into()
    };
    let bytes = read_capped(&storage.file_io(), "metadata file", location, None, max)
        .await
        .map_err(|e| refused(format!("cannot be read: {e}")))?;
    let json = gunzipped(&bytes, max).map_err(|e| refused(e.to_string()))?;
    serde_json::from_slice(json.as_deref().unwrap_or(&bytes))
        .map_err(|e| refused(format!("does not parse: {e}")))
}

impl IcebergViewMetadata {
    /// The view metadata document `value`.
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a format version newer than 1, `INTERNAL_ERROR` for a
    /// document that does not parse or breaks the spec.
    pub fn from_json(mut value: serde_json::Value) -> Result<Self, KrishivError> {
        let format = value
            .get("format-version")
            .and_then(serde_json::Value::as_i64);
        if let Some(v) = format.filter(|v| *v > NEWEST_VIEW_FORMAT) {
            return Err(KrishivUnsupportedFeature {
                feature: format!(
                    "Iceberg view format version {v} (this build reads version {NEWEST_VIEW_FORMAT})"
                ),
            }
            .into());
        }
        keep_sql_only(&mut value);
        serde_json::from_value::<ViewMetadata>(value)
            .map(|m| Self(Arc::new(m)))
            .map_err(|e| {
                InternalError {
                    message: format!("Iceberg view metadata that does not parse: {e}"),
                }
                .into()
            })
    }

    /// The metadata of the view `ident` from its metadata file (plain or gzip), at most
    /// `krishiv.catalog.maxMetadataBytes` of it.
    ///
    /// # Errors
    /// `KRISHIV_CATALOG_TABLE_UNSUPPORTED` naming the view for a file that cannot be read,
    /// decompressed or parsed as JSON; else as [`Self::from_json`].
    pub async fn load(
        storage: &StorageRegistration,
        ident: &TableIdent,
        location: &str,
        config: &Config,
    ) -> Result<Self, KrishivError> {
        Self::from_json(load_json(storage, ident, location, config).await?)
    }

    /// The current version of the view, as the session reads it under the name `ident`.
    ///
    /// # Errors
    /// `INTERNAL_ERROR` for a current version without its schema; those of a column type Krishiv
    /// has no Spark type for.
    pub fn stored_view(&self, ident: TableIdent) -> Result<StoredView, KrishivError> {
        let meta = &self.0;
        let version = meta.current_version();
        let schema = spark_schema(version.schema(meta).map_err(from_iceberg)?.as_ref())?;
        let columns = schema
            .fields()
            .iter()
            .map(|f| TableColumn::new(f.name(), f.data_type().clone(), f.nullable()))
            .collect();
        let mut view = StoredView::new(ident, columns, meta.uuid().to_string());
        view.column_comments = schema
            .fields()
            .iter()
            .filter_map(|f| Some((f.name().to_owned(), f.metadata().comment()?.to_owned())))
            .collect();
        view.texts = version
            .representations()
            .iter()
            .map(|ViewRepresentation::Sql(text)| ViewText {
                sql: text.sql.clone(),
                dialect: text.dialect.clone(),
            })
            .collect();
        view.default_catalog = version.default_catalog().cloned();
        view.default_namespace = version.default_namespace().as_ref().clone();
        view.properties = meta
            .properties()
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        meta.location().clone_into(&mut view.location);
        Ok(view)
    }
}

#[cfg(test)]
#[path = "view_tests.rs"]
mod tests;
