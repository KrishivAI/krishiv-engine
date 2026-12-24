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

use super::{CatalogCaller, DeclaredCatalog, ServerIdentity};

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
