// SPDX-License-Identifier: Apache-2.0
//! The view half of a catalog that stores views itself (Spark's `ViewCatalog`; Iceberg's SQL and
//! REST catalogs). A catalog without one answers `None` from [`Catalog::as_views`]. The session
//! catalog's views are not read here: the session holds them.

use std::collections::BTreeMap;

use krishiv_common::error::KrishivError;

use super::{BoxFuture, Catalog, NameForm, TableColumn, TableIdent};

/// One SQL text of a stored view.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ViewText {
    /// The query, as its writer wrote it.
    pub sql: String,
    /// The dialect it is written in (`spark`, `trino`).
    pub dialect: String,
}

/// What a view of a Hive metastore (Hive's own, AWS Glue) says about its reading, beyond an Iceberg view: Spark reads
/// such a view as one of its session catalog.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MetastoreViewRules {
    /// The column of the text's output that each column of the view is, by name: as many as the view has columns.
    pub query_columns: Vec<String>,
    /// The settings captured when the view was made, by their Spark names, as stored: outside data.
    pub settings: BTreeMap<String, String>,
    /// How the view follows the schema of its text (`BINDING`, `COMPENSATION`, `TYPE EVOLUTION`, `EVOLUTION`), when
    /// stored.
    pub schema_mode: Option<String>,
}

/// A view as its catalog stores it: the current version only.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct StoredView {
    /// The view's name in its catalog.
    pub ident: TableIdent,
    /// The columns the view declares, in order; the text's output is matched to them by position, or by name
    /// under [`Self::metastore`].
    pub columns: Vec<TableColumn>,
    /// The comments of the columns that have one, by column name.
    pub column_comments: BTreeMap<String, String>,
    /// The texts of the current version, in stored order, at most one per dialect.
    pub texts: Vec<ViewText>,
    /// The catalog an unqualified name in the text is looked up in; `None` is the view's own.
    pub default_catalog: Option<String>,
    /// The namespace an unqualified name in the text is looked up in. Empty with [`Self::metastore`]: the reader's.
    pub default_namespace: Vec<String>,
    /// The view's properties, as stored. The reserved ones are among them.
    pub properties: BTreeMap<String, String>,
    /// The view's id: a view dropped and created again has another.
    pub uuid: String,
    /// Where the view's metadata lives.
    pub location: String,
    /// Set for a view of a Hive metastore.
    pub metastore: Option<MetastoreViewRules>,
}

impl StoredView {
    /// A view with no texts, comments, properties, location or default names.
    #[must_use]
    pub fn new(ident: TableIdent, columns: Vec<TableColumn>, uuid: impl Into<String>) -> Self {
        Self {
            ident,
            columns,
            column_comments: BTreeMap::new(),
            texts: Vec::new(),
            default_catalog: None,
            default_namespace: Vec::new(),
            properties: BTreeMap::new(),
            uuid: uuid.into(),
            location: String::new(),
            metastore: None,
        }
    }

    /// The text to run: the `spark` one (its name in any case), else the first; `None` when the
    /// view has no SQL text at all.
    #[must_use]
    pub fn text(&self) -> Option<&ViewText> {
        self.texts
            .iter()
            .find(|t| t.dialect.eq_ignore_ascii_case("spark"))
            .or_else(|| self.texts.first())
    }
}

/// The calls of a catalog that stores views. Views and tables share one set of names. A
/// successful [`Self::drop_view`] bumps [`Catalog::epoch`], as every change does.
pub trait ViewCatalog: Catalog {
    /// Whether statements may change the catalog's views. A caller checks it before every write; no
    /// default, so that a catalog cannot forget to say.
    fn writes_views(&self) -> bool;

    /// The view `id` (as written; the catalog applies `form`), or `None` when there is none, which
    /// is also the answer for the name of a table.
    ///
    /// # Errors
    /// The catalog's, and those of view metadata that cannot be read.
    fn load_view<'a>(
        &'a self,
        id: &'a TableIdent,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<StoredView>, KrishivError>>;

    /// The names of the views in `namespace`; `None` when the namespace does not exist.
    ///
    /// # Errors
    /// The catalog's.
    fn list_views<'a>(
        &'a self,
        namespace: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<String>>, KrishivError>>;

    /// Drops the view `id`; `false` when there is none (a table of that name is left alone).
    ///
    /// # Errors
    /// The catalog's.
    fn drop_view<'a>(&'a self, id: &'a TableIdent) -> BoxFuture<'a, Result<bool, KrishivError>>;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn view(dialects: &[&str]) -> StoredView {
        let ident = TableIdent {
            catalog: "cat".into(),
            namespace: vec!["db".into()],
            name: "v".into(),
        };
        let mut view = StoredView::new(ident, Vec::new(), "id");
        view.texts = dialects
            .iter()
            .map(|d| ViewText {
                sql: format!("SELECT '{d}'"),
                dialect: (*d).to_owned(),
            })
            .collect();
        view
    }

    #[test]
    fn the_spark_text_wins_else_the_first() {
        let dialect = |d: &[&str]| view(d).text().map(|t| t.dialect.clone());
        assert_eq!(dialect(&["trino", "Spark"]).as_deref(), Some("Spark"));
        assert_eq!(dialect(&["trino", "hive"]).as_deref(), Some("trino"));
        assert_eq!(dialect(&[]), None);
    }

    #[test]
    fn the_trait_is_object_safe() {
        fn takes(_: Option<&dyn ViewCatalog>) {}
        takes(None);
    }
}
