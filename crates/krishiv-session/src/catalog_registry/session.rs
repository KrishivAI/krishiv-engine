// SPDX-License-Identifier: Apache-2.0
//! The session's side of the declared catalogs: the view its principal gets of them, the credential
//! of its latest request, and the listings of catalogs, namespaces and tables.

use super::*;

impl crate::Session {
    /// [`Self::declared_catalogs`] for a statement on views, which runs outside a query: with what a
    /// catalog reads and writes a view's metadata file with.
    pub(crate) fn declared_view_catalogs(&self) -> DeclaredView {
        let inputs = self.procedure_inputs();
        let stores = self.scoped_stores(&inputs.config);
        let lance = self.lance_reads(&inputs.io, &inputs.paths, stores, &inputs.config);
        self.declared_catalogs()
            .for_query(inputs, lance, self.write_open)
    }

    /// The declared catalogs as this session's principal sees them.
    pub(crate) fn declared_catalogs(&self) -> DeclaredView {
        // The statement's own request first, else the session's latest RPC. A statement handle
        // that outlives its RPC (a long operation) keeps that token, secret-typed and wiped on
        // drop, until the handle goes: the snapshot is the design's (one credential per query),
        // and once the token expires no new exchange is made with it.
        let inbound = self.request_inbound.clone().or_else(|| {
            self.state
                .inbound
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone()
        });
        DeclaredView::new(
            Arc::clone(&self.state.runtime.catalogs),
            Arc::clone(&self.state.principal),
            inbound,
            self.state.conf.profile(),
        )
        .for_check(self.state.check.clone())
        .with_records(
            self.state
                .runtime
                .config
                .get(&krishiv_common::config::SYSTEM_CATALOG)
                .and_then(|v| v.as_str().map(str::to_owned)),
        )
    }

    /// Records how the session's latest RPC authenticated and the user token it carried (an
    /// OIDC token or a signed assertion; `None` for a static token, a certificate or plain act-as
    /// metadata), for its `delegated` catalogs. The most recent call wins,
    /// as the per-RPC baggage does: a fresher token replaces the stored one (a token of another
    /// principal never reaches this session, whose owner is fixed). Queries take it when they
    /// start.
    pub fn set_inbound_credential(&self, method: Method, credential: Option<InboundCredential>) {
        *self
            .state
            .inbound
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(Inbound { method, credential });
    }

    /// A handle of this session for one request: whatever it runs reaches the `delegated` catalogs
    /// with that request's authentication and user token (see [`Self::set_inbound_credential`],
    /// which records the session's latest instead). Two requests of one session at the same time
    /// each use their own. The session's state is shared, as with every clone.
    #[must_use]
    pub fn with_inbound_credential(
        &self,
        method: Method,
        credential: Option<InboundCredential>,
    ) -> Self {
        let mut handle = self.clone();
        handle.request_inbound = Some(Inbound { method, credential });
        handle
    }

    /// The namespaces directly under `parent` of the declared catalog `catalog` (any letter case)
    /// as the current caller sees them (design P3-T067 §3.5, PR-58b), only those this session's
    /// principal may list (P3-T062 §2.4: the rule of [`Self::declared_namespace_listed`]);
    /// `None` when `catalog` is no declared catalog this principal sees.
    ///
    /// # Errors
    /// The catalog's failure; `SCHEMA_NOT_FOUND` for a `parent` it does not have or the principal
    /// may not list (ADR 0046 §8: no existence oracle).
    pub(crate) async fn declared_namespaces(
        &self,
        catalog: &str,
        parent: &[String],
    ) -> Option<Result<Vec<Vec<String>>, KrishivError>> {
        let built = self.declared_catalogs().built(catalog)?;
        let name = self.declared_catalogs().canonical(catalog)?;
        Some(
            async {
                let (built, caller) = built?;
                if !parent.is_empty() && !self.declared_namespace_listed(&name, parent).await {
                    return Err(schema_not_found(catalog, parent));
                }
                let Some(found) = built
                    .list_namespaces(&caller, parent)
                    .await
                    .map_err(|e| names_catalog(e, catalog))?
                else {
                    return Err(schema_not_found(catalog, parent));
                };
                let mut out = Vec::with_capacity(found.len());
                for n in found {
                    if self.declared_namespace_listed(&name, &n).await {
                        out.push(n);
                    }
                }
                Ok(out)
            }
            .await,
        )
    }

    /// The tables of `namespace` of the declared catalog `catalog`, as [`Self::declared_namespaces`]:
    /// only those this session's principal may list ([`Session::may_list`]); `SCHEMA_NOT_FOUND`
    /// for a namespace it may not list.
    pub(crate) async fn declared_tables(
        &self,
        catalog: &str,
        namespace: &[String],
    ) -> Option<Result<Vec<String>, KrishivError>> {
        let built = self.declared_catalogs().built(catalog)?;
        let name = self.declared_catalogs().canonical(catalog)?;
        Some(
            async {
                let (built, caller) = built?;
                // A namespace the grants hide answers as a missing one before the catalog is
                // asked (no existence oracle, no outbound call for it, ADR 0046 §8). A table the
                // grants list implies its namespace is listed, so nothing listable is lost.
                if self.state.grants.is_some()
                    && !self.declared_namespace_listed(&name, namespace).await
                {
                    return Err(schema_not_found(catalog, namespace));
                }
                let Some(found) = built
                    .list_tables(&caller, namespace)
                    .await
                    .map_err(|e| names_catalog(e, catalog))?
                else {
                    return Err(schema_not_found(catalog, namespace));
                };
                Ok(self.listed_declared_tables(&name, namespace, found).await)
            }
            .await,
        )
    }

    /// The tables among `names` of `namespace` of the declared catalog `catalog` (its canonical
    /// name) that this session's principal may list.
    async fn listed_declared_tables(
        &self,
        catalog: &str,
        namespace: &[String],
        names: Vec<String>,
    ) -> Vec<String> {
        let mut out = Vec::with_capacity(names.len());
        for name in names {
            let securable = Securable::Table(TableIdent {
                catalog: catalog.to_owned(),
                namespace: namespace.to_vec(),
                name: name.clone(),
            });
            if self.may_list(&securable).await {
                out.push(name);
            }
        }
        out
    }

    /// Whether this session's principal may see the namespace `namespace` of the declared catalog
    /// `catalog` (its canonical name) in a listing, by the session catalog's rule
    /// ([`Session::may_list_namespace`]): it may list the namespace, or, under the `grants`
    /// provider, it owns or holds a grant on something under it at any depth (a nested
    /// namespace, a table, a column; `GrantsPolicy::namespace_listable`). Decided from the grant
    /// state alone: no catalog call, so one namespace the catalog refuses cannot fail a listing.
    async fn declared_namespace_listed(&self, catalog: &str, namespace: &[String]) -> bool {
        let securable = declared_namespace(catalog, namespace);
        if let Some(listed) = self
            .state
            .grants
            .as_ref()
            .and_then(|g| g.namespace_listable(&self.state.principal, &securable))
        {
            return listed;
        }
        self.may_list(&securable).await
    }

    /// Every catalog this session sees, sorted: `spark_catalog`, `system` and the visible
    /// declared ones (`SHOW CATALOGS`, `spark.catalog.listCatalogs`).
    pub(crate) fn catalog_names(&self) -> Vec<String> {
        let mut names = vec![
            crate::catalog::CATALOG.to_owned(),
            crate::system::SYSTEM.to_owned(),
        ];
        names.extend(self.declared_catalogs().names());
        names.sort();
        names
    }

    /// `SHOW CURRENT NAMESPACE`'s row: the current catalog and namespace; `system` shows none, a
    /// declared catalog the namespace `USE` named in it, each part quoted when needed (Spark
    /// 4.1: `db.inner`; `''` after `USE ice`).
    pub(crate) fn current_namespace_row(&self) -> Vec<Option<String>> {
        let (catalog, namespace) = self.state.catalog.position_parts();
        if catalog == crate::catalog::CATALOG {
            return vec![Some(catalog), namespace.into_iter().next()];
        }
        let rule = self.state.profile.name_rule();
        let shown = namespace
            .iter()
            .map(|p| krishiv_common::names::quote_if_needed(p, rule))
            .collect::<Vec<_>>()
            .join(".");
        vec![Some(catalog), Some(shown)]
    }

    /// The current catalog's canonical name when it is a declared one.
    pub(crate) fn declared_current(&self) -> Option<String> {
        let catalog = self.state.catalog.current_catalog();
        (!crate::system::is_system(&catalog) && catalog != crate::catalog::CATALOG)
            .then_some(catalog)
    }
}

/// `e` naming `catalog` when it is the refusal of a catalog that lists nothing.
fn names_catalog(e: KrishivError, catalog: &str) -> KrishivError {
    if e.error_class().name() == "KRISHIV_UNSUPPORTED_FEATURE" {
        return krishiv_common::error::KrishivUnsupportedFeature {
            feature: format!(
                "listing the namespaces and tables of the declared catalog `{}`",
                catalog.replace('`', "``")
            ),
        }
        .into();
    }
    e
}

/// The securable of the namespace `namespace` of the catalog `catalog`.
fn declared_namespace(catalog: &str, namespace: &[String]) -> Securable {
    let mut parts = Vec::with_capacity(namespace.len() + 1);
    parts.push(catalog.to_owned());
    parts.extend_from_slice(namespace);
    Securable::Namespace(parts)
}
