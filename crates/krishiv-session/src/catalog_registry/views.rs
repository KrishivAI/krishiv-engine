// SPDX-License-Identifier: Apache-2.0
//! The two kinds of views a declared catalog may keep. Stored views: [`CallerViewCatalog`], the
//! view calls with their caller, [`ServerIdentity`]'s, and the [`ViewCatalog`] a query sees.
//! Metric views: [`CallerViews`], the caller-aware form of [`CatalogViews`], and its two adapters.
//! A catalog without them has nothing to load and refuses to create or drop one with
//! `MISSING_CATALOG_ABILITY.VIEWS`, naming the declared catalog.

use std::collections::BTreeMap;
use std::sync::{Arc, PoisonError};

use krishiv_common::error::{KrishivError, MissingCatalogAbilityViews};
use krishiv_plan::analyzer::{
    BoxFuture, CatalogViews, CreateMetricViewOutcome, CreateMetricViewRequest, LoadedMetricView,
    NameForm, StoredView, TableIdent, ViewCatalog, ViewDraft,
};

use super::{CatalogCaller, DeclaredCatalog, DeclaredLoads, ScanInputs, ServerIdentity};

/// The names of declared catalogs a query asked for that are no table (catalog, namespace, name),
/// with the metric view each one is.
pub(super) type RecordedViews = BTreeMap<Vec<String>, Option<Arc<LoadedMetricView>>>;

/// What a query knows of a name of a declared catalog.
#[derive(Debug, Clone)]
pub(crate) enum RecordedView {
    /// Not asked yet, or a table: the analyzer reads it.
    Unknown,
    /// Neither a table nor a metric view.
    Nothing,
    /// A metric view.
    View(Arc<LoadedMetricView>),
}

impl DeclaredLoads {
    fn record_view(&self, name: Vec<String>, view: Option<LoadedMetricView>) {
        self.views
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(name, view.map(Arc::new));
    }

    /// What the query recorded for `name` (catalog, namespace, name).
    pub(crate) fn view(&self, name: &[String], case_sensitive: bool) -> RecordedView {
        let views = self.views.lock().unwrap_or_else(PoisonError::into_inner);
        let found = views.get(name).or_else(|| {
            let same = |a: &String, b: &String| a.to_lowercase() == b.to_lowercase();
            views
                .iter()
                .filter(|_| !case_sensitive)
                .find(|(k, _)| k.len() == name.len() && k.iter().zip(name).all(|(a, b)| same(a, b)))
                .map(|(_, v)| v)
        });
        match found {
            None => RecordedView::Unknown,
            Some(None) => RecordedView::Nothing,
            Some(Some(view)) => RecordedView::View(Arc::clone(view)),
        }
    }

    /// How many metric views the query has found: it grew when an analysis met a new one.
    pub(crate) fn views_found(&self) -> usize {
        let views = self.views.lock().unwrap_or_else(PoisonError::into_inner);
        views.values().flatten().count()
    }
}

impl DeclaredCatalog {
    /// Records for the query whether `id`, which is no table, is a metric view. The analysis then
    /// expands it and runs again (`session/declared_views.rs`). Outside a query nothing is asked.
    pub(super) async fn record_view(
        &self,
        id: &TableIdent,
        case_sensitive: bool,
    ) -> Result<(), KrishivError> {
        if self.2.inputs().is_none() {
            return Ok(());
        }
        let name: Vec<String> = std::iter::once(self.0.decl.name.clone())
            .chain(id.namespace.iter().cloned())
            .chain(std::iter::once(id.name.clone()))
            .collect();
        if matches!(self.2.view(&name, case_sensitive), RecordedView::Unknown) {
            let view = self.load_metric_view(id).await?;
            self.2.record_view(name, view);
        }
        Ok(())
    }
}

/// The metric views of a declared catalog, with the caller of each call.
pub trait CallerViews: Send + Sync {
    /// As [`CatalogViews::create_metric_view`], for `caller`.
    fn create_metric_view<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        request: &'a CreateMetricViewRequest,
    ) -> BoxFuture<'a, Result<CreateMetricViewOutcome, KrishivError>>;

    /// As [`CatalogViews::load_metric_view`], for `caller`.
    fn load_metric_view<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        ident: &'a TableIdent,
    ) -> BoxFuture<'a, Result<Option<LoadedMetricView>, KrishivError>>;

    /// As [`CatalogViews::drop_metric_view`], for `caller`.
    fn drop_metric_view<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        ident: &'a TableIdent,
        statement_id: &'a str,
    ) -> BoxFuture<'a, Result<bool, KrishivError>>;
}

/// Spark's refusal of a view statement on a catalog that keeps no such views.
fn no_views(catalog: &str) -> KrishivError {
    MissingCatalogAbilityViews {
        plugin: catalog.to_owned(),
    }
    .into()
}

impl CallerViews for ServerIdentity {
    fn create_metric_view<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        request: &'a CreateMetricViewRequest,
    ) -> BoxFuture<'a, Result<CreateMetricViewOutcome, KrishivError>> {
        match self.0.as_views() {
            Some(v) => v.create_metric_view(request),
            None => Box::pin(std::future::ready(Err(no_views(self.0.name())))),
        }
    }

    fn load_metric_view<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        ident: &'a TableIdent,
    ) -> BoxFuture<'a, Result<Option<LoadedMetricView>, KrishivError>> {
        match self.0.as_views() {
            Some(v) => v.load_metric_view(ident),
            None => Box::pin(std::future::ready(Ok(None))),
        }
    }

    fn drop_metric_view<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        ident: &'a TableIdent,
        statement_id: &'a str,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        match self.0.as_views() {
            Some(v) => v.drop_metric_view(ident, statement_id),
            None => Box::pin(std::future::ready(Err(no_views(self.0.name())))),
        }
    }
}

impl CatalogViews for DeclaredCatalog {
    fn create_metric_view<'a>(
        &'a self,
        request: &'a CreateMetricViewRequest,
    ) -> BoxFuture<'a, Result<CreateMetricViewOutcome, KrishivError>> {
        Box::pin(async move {
            let catalog = self.0.catalog()?;
            match catalog.as_views() {
                Some(v) => v.create_metric_view(&self.1, request).await,
                None => Err(no_views(&self.0.decl.name)),
            }
        })
    }

    fn load_metric_view<'a>(
        &'a self,
        ident: &'a TableIdent,
    ) -> BoxFuture<'a, Result<Option<LoadedMetricView>, KrishivError>> {
        Box::pin(async move {
            let catalog = self.0.catalog()?;
            match catalog.as_views() {
                Some(v) => v.load_metric_view(&self.1, ident).await,
                None => Ok(None),
            }
        })
    }

    fn drop_metric_view<'a>(
        &'a self,
        ident: &'a TableIdent,
        statement_id: &'a str,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move {
            let catalog = self.0.catalog()?;
            match catalog.as_views() {
                Some(v) => v.drop_metric_view(&self.1, ident, statement_id).await,
                None => Err(no_views(&self.0.decl.name)),
            }
        })
    }
}

/// The views half of a declared catalog, with the caller of each call: [`ViewCatalog`] for a
/// catalog whose answers depend on who asks.
pub trait CallerViewCatalog: Send + Sync {
    /// As [`ViewCatalog::load_view`], for `caller`, with what the query reads with (`None` outside
    /// a query): a catalog that only names a view's metadata file reads the file with `inputs`.
    fn load_view<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        form: NameForm,
        inputs: Option<ScanInputs>,
    ) -> BoxFuture<'a, Result<Option<StoredView>, KrishivError>>;

    /// As [`ViewCatalog::list_views`], for `caller`.
    fn list_views<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        namespace: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<String>>, KrishivError>>;

    /// As [`ViewCatalog::drop_view`], for `caller`.
    fn drop_view<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
    ) -> BoxFuture<'a, Result<bool, KrishivError>>;

    /// As [`ViewCatalog::create_view`], for `caller`, with what the statement reads and writes with.
    fn create_view<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        draft: &'a ViewDraft,
        inputs: Option<ScanInputs>,
    ) -> BoxFuture<'a, Result<(), KrishivError>>;

    /// As [`ViewCatalog::replace_view`], for `caller`.
    fn replace_view<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        draft: &'a ViewDraft,
        inputs: Option<ScanInputs>,
    ) -> BoxFuture<'a, Result<(), KrishivError>>;

    /// As [`ViewCatalog::alter_view_properties`], for `caller`.
    fn alter_view_properties<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        id: &'a TableIdent,
        set: &'a BTreeMap<String, String>,
        unset: &'a [String],
        inputs: Option<ScanInputs>,
    ) -> BoxFuture<'a, Result<bool, KrishivError>>;

    /// As [`ViewCatalog::rename_view`], for `caller`.
    fn rename_view<'a>(
        &'a self,
        caller: &'a CatalogCaller,
        from: &'a TableIdent,
        to: &'a TableIdent,
    ) -> BoxFuture<'a, Result<bool, KrishivError>>;
}

impl CallerViewCatalog for ServerIdentity {
    fn load_view<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        id: &'a TableIdent,
        form: NameForm,
        _inputs: Option<ScanInputs>,
    ) -> BoxFuture<'a, Result<Option<StoredView>, KrishivError>> {
        match self.0.as_view_catalog() {
            Some(views) => views.load_view(id, form),
            None => Box::pin(std::future::ready(Ok(None))),
        }
    }

    fn list_views<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        namespace: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<String>>, KrishivError>> {
        match self.0.as_view_catalog() {
            Some(views) => views.list_views(namespace),
            None => Box::pin(std::future::ready(Err(no_views(self.0.name())))),
        }
    }

    fn drop_view<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        id: &'a TableIdent,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        match self.0.as_view_catalog() {
            Some(views) => views.drop_view(id),
            None => Box::pin(std::future::ready(Err(no_views(self.0.name())))),
        }
    }

    fn create_view<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        id: &'a TableIdent,
        draft: &'a ViewDraft,
        _inputs: Option<ScanInputs>,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        match self.0.as_view_catalog() {
            Some(views) => views.create_view(id, draft),
            None => Box::pin(std::future::ready(Err(no_views(self.0.name())))),
        }
    }

    fn replace_view<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        id: &'a TableIdent,
        draft: &'a ViewDraft,
        _inputs: Option<ScanInputs>,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        match self.0.as_view_catalog() {
            Some(views) => views.replace_view(id, draft),
            None => Box::pin(std::future::ready(Err(no_views(self.0.name())))),
        }
    }

    fn alter_view_properties<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        id: &'a TableIdent,
        set: &'a BTreeMap<String, String>,
        unset: &'a [String],
        _inputs: Option<ScanInputs>,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        match self.0.as_view_catalog() {
            Some(views) => views.alter_view_properties(id, set, unset),
            None => Box::pin(std::future::ready(Err(no_views(self.0.name())))),
        }
    }

    fn rename_view<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        from: &'a TableIdent,
        to: &'a TableIdent,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        match self.0.as_view_catalog() {
            Some(views) => views.rename_view(from, to),
            None => Box::pin(std::future::ready(Err(no_views(self.0.name())))),
        }
    }
}

impl ViewCatalog for DeclaredCatalog {
    fn writes_views(&self) -> bool {
        self.0.catalog().is_ok_and(|c| c.writes_views())
    }

    fn load_view<'a>(
        &'a self,
        id: &'a TableIdent,
        form: NameForm,
    ) -> BoxFuture<'a, Result<Option<StoredView>, KrishivError>> {
        Box::pin(async move {
            let catalog = self.0.catalog()?;
            let Some(views) = catalog.as_view_catalog() else {
                return Ok(None);
            };
            views
                .load_view(&self.1, id, form, self.inputs_of(id)?)
                .await
        })
    }

    fn list_views<'a>(
        &'a self,
        namespace: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<String>>, KrishivError>> {
        Box::pin(async move {
            let catalog = self.0.catalog()?;
            match catalog.as_view_catalog() {
                Some(views) => views.list_views(&self.1, namespace).await,
                None => Err(no_views(&self.0.decl.name)),
            }
        })
    }

    fn drop_view<'a>(&'a self, id: &'a TableIdent) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move {
            let catalog = self.0.catalog()?;
            match catalog.as_view_catalog() {
                Some(views) => views.drop_view(&self.1, id).await,
                None => Err(no_views(&self.0.decl.name)),
            }
        })
    }

    fn create_view<'a>(
        &'a self,
        id: &'a TableIdent,
        draft: &'a ViewDraft,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            let catalog = self.0.catalog()?;
            match catalog.as_view_catalog() {
                Some(views) => {
                    views
                        .create_view(&self.1, id, draft, self.inputs_of(id)?)
                        .await
                }
                None => Err(no_views(&self.0.decl.name)),
            }
        })
    }

    fn replace_view<'a>(
        &'a self,
        id: &'a TableIdent,
        draft: &'a ViewDraft,
    ) -> BoxFuture<'a, Result<(), KrishivError>> {
        Box::pin(async move {
            let catalog = self.0.catalog()?;
            match catalog.as_view_catalog() {
                Some(views) => {
                    views
                        .replace_view(&self.1, id, draft, self.inputs_of(id)?)
                        .await
                }
                None => Err(no_views(&self.0.decl.name)),
            }
        })
    }

    fn alter_view_properties<'a>(
        &'a self,
        id: &'a TableIdent,
        set: &'a BTreeMap<String, String>,
        unset: &'a [String],
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move {
            let catalog = self.0.catalog()?;
            match catalog.as_view_catalog() {
                Some(views) => {
                    views
                        .alter_view_properties(&self.1, id, set, unset, self.inputs_of(id)?)
                        .await
                }
                None => Err(no_views(&self.0.decl.name)),
            }
        })
    }

    fn rename_view<'a>(
        &'a self,
        from: &'a TableIdent,
        to: &'a TableIdent,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move {
            let catalog = self.0.catalog()?;
            match catalog.as_view_catalog() {
                Some(views) => views.rename_view(&self.1, from, to).await,
                None => Err(no_views(&self.0.decl.name)),
            }
        })
    }
}
