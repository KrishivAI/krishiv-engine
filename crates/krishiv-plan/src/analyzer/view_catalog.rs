// SPDX-License-Identifier: Apache-2.0
//! The view half of a catalog that stores views itself (Spark's `ViewCatalog`; Iceberg's SQL and
//! REST catalogs). A catalog without one answers `None` from [`Catalog::as_view_catalog`]. The session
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

/// A view to create, or the next version of one to replace.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct ViewDraft {
    /// The columns the view declares, in order, under the view's own names.
    pub columns: Vec<TableColumn>,
    /// The comments of the columns that have one, by column name.
    pub column_comments: BTreeMap<String, String>,
    /// The query, as written.
    pub text: ViewText,
    /// The catalog an unqualified name in the text is looked up in; `None` is the view's own.
    pub default_catalog: Option<String>,
    /// The namespace an unqualified name in the text is looked up in.
    pub default_namespace: Vec<String>,
    /// The properties the statement sets, the reserved ones of the writer among them. Replacing
    /// a view keeps its other properties.
    pub properties: BTreeMap<String, String>,
    /// Properties a new view gets and a replaced one does not (`create_engine_version`).
    pub create_properties: BTreeMap<String, String>,
    /// Where the view's metadata goes; `None` is the catalog's choice, or the replaced view's.
    pub location: Option<String>,
    /// What wrote the version (`engine-name`, `engine-version`).
    pub summary: BTreeMap<String, String>,
}

impl ViewDraft {
    /// A view of `text` with no comments, properties, location, summary or default names.
    #[must_use]
    pub fn new(columns: Vec<TableColumn>, text: ViewText) -> Self {
        Self {
            columns,
            column_comments: BTreeMap::new(),
            text,
            default_catalog: None,
            default_namespace: Vec::new(),
            properties: BTreeMap::new(),
            create_properties: BTreeMap::new(),
            location: None,
            summary: BTreeMap::new(),
        }
    }
}

/// The calls of a catalog that stores views. Views and tables share one set of names. A
/// successful change ([`Self::create_view`], [`Self::replace_view`],
/// [`Self::alter_view_properties`], [`Self::rename_view`], [`Self::drop_view`]) bumps
/// [`Catalog::epoch`].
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

    /// Creates the view `id`. The namespace need not exist.
    ///
    /// # Errors
    /// `VIEW_ALREADY_EXISTS` when a view or table has the name, also when another writer took it
    /// meanwhile; the catalog's.
    fn create_view<'a>(
        &'a self,
        id: &'a TableIdent,
        draft: &'a ViewDraft,
    ) -> BoxFuture<'a, Result<(), KrishivError>>;

    /// Makes `draft` the current version of the view `id`, or creates it when there is none. A
    /// commit that loses a race is applied again to the view as it is then.
    ///
    /// # Errors
    /// Those of [`Self::create_view`] when a table has the name; those of a change the view's
    /// format or properties refuse; the catalog's.
    fn replace_view<'a>(
        &'a self,
        id: &'a TableIdent,
        draft: &'a ViewDraft,
    ) -> BoxFuture<'a, Result<(), KrishivError>>;

    /// Sets the properties `set` and removes the keys `unset` of the view `id`; `false` when
    /// there is no such view. A key to remove that is not set is skipped.
    ///
    /// # Errors
    /// As [`Self::replace_view`].
    fn alter_view_properties<'a>(
        &'a self,
        id: &'a TableIdent,
        set: &'a BTreeMap<String, String>,
        unset: &'a [String],
    ) -> BoxFuture<'a, Result<bool, KrishivError>>;

    /// Renames the view `from` to `to`, in this catalog; `false` when there is no such view. The
    /// view's metadata does not change and stays where it is.
    ///
    /// # Errors
    /// `VIEW_ALREADY_EXISTS` when a view or table has the name `to`; the catalog's.
    fn rename_view<'a>(
        &'a self,
        from: &'a TableIdent,
        to: &'a TableIdent,
    ) -> BoxFuture<'a, Result<bool, KrishivError>>;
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
