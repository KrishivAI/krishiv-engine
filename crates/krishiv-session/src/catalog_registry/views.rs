// SPDX-License-Identifier: Apache-2.0
//! The metric views of a declared catalog: [`CallerViews`], the caller-aware form of
//! [`CatalogViews`] a [`CallerCatalog`](super::CallerCatalog) offers, and the two adapters. A
//! catalog without them has no metric view to load and refuses to create or drop one with
//! `MISSING_CATALOG_ABILITY.VIEWS`, naming the declared catalog.

use krishiv_common::error::{KrishivError, MissingCatalogAbilityViews};
use krishiv_plan::analyzer::{
    BoxFuture, CatalogViews, CreateMetricViewOutcome, CreateMetricViewRequest, LoadedMetricView,
    TableIdent,
};

use std::collections::BTreeMap;
use std::sync::{Arc, PoisonError};

use super::{CatalogCaller, DeclaredCatalog, DeclaredLoads, ServerIdentity};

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

/// The refusal of a catalog that keeps no metric views.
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
