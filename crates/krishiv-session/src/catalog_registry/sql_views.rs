// SPDX-License-Identifier: Apache-2.0
//! The views half of a declared catalog: [`CallerSqlViews`], the view calls with their caller,
//! [`ServerIdentity`]'s, and the [`ViewCatalog`] a query sees.

use std::collections::BTreeMap;

use krishiv_common::error::KrishivError;
use krishiv_plan::analyzer::{BoxFuture, NameForm, StoredView, TableIdent, ViewCatalog, ViewDraft};

use super::{CatalogCaller, DeclaredCatalog, ScanInputs, ServerIdentity};

/// The views half of a declared catalog, with the caller of each call: [`ViewCatalog`] for a
/// catalog whose answers depend on who asks.
pub trait CallerSqlViews: Send + Sync {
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

impl CallerSqlViews for ServerIdentity {
    fn load_view<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        id: &'a TableIdent,
        form: NameForm,
        _inputs: Option<ScanInputs>,
    ) -> BoxFuture<'a, Result<Option<StoredView>, KrishivError>> {
        match self.0.as_sql_views() {
            Some(views) => views.load_view(id, form),
            None => Box::pin(std::future::ready(Ok(None))),
        }
    }

    fn list_views<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        namespace: &'a [String],
    ) -> BoxFuture<'a, Result<Option<Vec<String>>, KrishivError>> {
        match self.0.as_sql_views() {
            Some(views) => views.list_views(namespace),
            None => Box::pin(std::future::ready(Err(no_views(self.0.name())))),
        }
    }

    fn drop_view<'a>(
        &'a self,
        _caller: &'a CatalogCaller,
        id: &'a TableIdent,
    ) -> BoxFuture<'a, Result<bool, KrishivError>> {
        match self.0.as_sql_views() {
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
        match self.0.as_sql_views() {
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
        match self.0.as_sql_views() {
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
        match self.0.as_sql_views() {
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
        match self.0.as_sql_views() {
            Some(views) => views.rename_view(from, to),
            None => Box::pin(std::future::ready(Err(no_views(self.0.name())))),
        }
    }
}

/// Spark's refusal of a view statement on a catalog that stores no views.
fn no_views(catalog: &str) -> KrishivError {
    krishiv_common::error::MissingCatalogAbilityViews {
        plugin: catalog.to_owned(),
    }
    .into()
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
            let Some(views) = catalog.as_sql_views() else {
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
            match catalog.as_sql_views() {
                Some(views) => views.list_views(&self.1, namespace).await,
                None => Err(no_views(&self.0.decl.name)),
            }
        })
    }

    fn drop_view<'a>(&'a self, id: &'a TableIdent) -> BoxFuture<'a, Result<bool, KrishivError>> {
        Box::pin(async move {
            let catalog = self.0.catalog()?;
            match catalog.as_sql_views() {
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
            match catalog.as_sql_views() {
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
            match catalog.as_sql_views() {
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
            match catalog.as_sql_views() {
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
            match catalog.as_sql_views() {
                Some(views) => views.rename_view(&self.1, from, to).await,
                None => Err(no_views(&self.0.decl.name)),
            }
        })
    }
}
