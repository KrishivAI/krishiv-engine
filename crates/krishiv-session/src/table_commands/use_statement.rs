// SPDX-License-Identifier: Apache-2.0
//! `USE`: the session's current catalog and namespace.

use krishiv_common::error::{KrishivError, SchemaNotFound};
use krishiv_sql::ast::Use;

use crate::dataframe::DataFrame;
use crate::session::Session;
use crate::store::CatalogStore;
use crate::table_commands::namespace_names::written_namespace;

impl Session {
    /// `USE` of `namespace` in the declared catalog `catalog` (canonical): `SCHEMA_NOT_FOUND` when
    /// the catalog lacks it or the principal may not list it (ADR 0046 §8). A catalog that lists
    /// no namespaces takes any, as Spark's `CatalogManager` checks only a `SupportsNamespaces` one.
    async fn use_declared(
        &self,
        catalog: &str,
        namespace: Vec<String>,
    ) -> Result<DataFrame, KrishivError> {
        match self.declared_namespaces(catalog, &namespace).await {
            Some(Ok(_)) => {}
            Some(Err(e)) if e.error_class().name() == "KRISHIV_UNSUPPORTED_FEATURE" => {}
            Some(Err(e)) => return Err(e),
            None => {
                return Err(crate::catalog_registry::schema_not_found(
                    catalog, &namespace,
                ));
            }
        }
        self.state.catalog.use_declared_position(catalog, namespace);
        self.empty_frame().await
    }

    /// `USE [NAMESPACE|DATABASE|SCHEMA] name`.
    pub(crate) async fn exec_use(&self, u: &Use) -> Result<DataFrame, KrishivError> {
        let env = self.query_env();
        // Spark's catalog-first rule: unless the statement says NAMESPACE, a
        // first part that names a catalog is the catalog.
        let parts = crate::access::ddl_parts(&u.name, &env)?;
        // A declared catalog counts only when the principal sees it (design P3-T067 §2.4): a
        // hidden one is a namespace name like any other.
        let declared = self.declared_catalogs();
        let canonical = |p: &str| -> Option<String> {
            if crate::system::is_system(p) {
                Some("system".to_owned())
            } else if p.eq_ignore_ascii_case(crate::catalog::CATALOG) {
                Some(crate::catalog::CATALOG.to_owned())
            } else {
                declared.canonical(p)
            }
        };
        let quoted = |ps: &[String]| format!("`{}`", ps.join("`.`"));
        if u.kind.is_none()
            && let Some(catalog) = parts.first().and_then(|p| canonical(p))
        {
            match (catalog.as_str(), &parts[1..]) {
                (_, []) => {
                    self.state.catalog.use_catalog(&catalog);
                    return self.empty_frame().await;
                }
                (c, rest) if c != "system" && c != crate::catalog::CATALOG => {
                    // A declared catalog's namespaces are its own, any number of parts.
                    return self.use_declared(c, rest.to_vec()).await;
                }
                ("system", rest) => {
                    return Err(SchemaNotFound {
                        schema_name: quoted(&[vec!["system".to_owned()], rest.to_vec()].concat()),
                    }
                    .into());
                }
                (_, [_]) => {}
                (_, rest) => {
                    return Err(SchemaNotFound {
                        schema_name: quoted(
                            &[vec![crate::catalog::CATALOG.to_owned()], rest.to_vec()].concat(),
                        ),
                    }
                    .into());
                }
            }
        } else if let Some(current) = self.declared_current() {
            // Under a declared catalog every part is one of its namespaces (Spark 4.1:
            // `USE db` and `USE nocat.db` in `ice` name `ice`.`db` and `ice`.`nocat`.`db`).
            return self.use_declared(&current, parts).await;
        } else if self.names_a_system_namespace() {
            return Err(SchemaNotFound {
                schema_name: quoted(&[vec!["system".to_owned()], parts].concat()),
            }
            .into());
        } else if parts.len() > 1
            && (u.kind.is_some() || parts.first().and_then(|p| canonical(p)).is_none())
        {
            // No catalog has the first part's name, or the statement has a namespace keyword
            // (NAMESPACE, SCHEMA or DATABASE), under which no part is a catalog: every part is a
            // namespace of the session catalog, which has none that deep. Spark 4.3.0: `USE dummy.x`
            // and `USE NAMESPACE a.b.c` name `spark_catalog`.`dummy`.`x` and
            // `spark_catalog`.`a`.`b`.`c`; `USE SCHEMA spark_catalog.default` names
            // `spark_catalog`.`spark_catalog`.`default`, though `USE spark_catalog.default` works.
            // Under a declared catalog the name is a namespace of that catalog: refused, as the
            // one-part form is.
            self.refuse_declared_current()?;
            return Err(SchemaNotFound {
                schema_name: quoted(&[vec![crate::catalog::CATALOG.to_owned()], parts].concat()),
            }
            .into());
        }
        let name = self.namespace_name(&u.name, &env)?;
        // One the principal may not list reads as missing (review r2 R4).
        if !self.state.catalog.store.has_namespace(&name) || self.namespace_hidden(&name).await {
            let written = written_namespace(&u.name, &env)?;
            return Err(crate::catalog::schema_not_found(&written));
        }
        self.state
            .catalog
            .use_position(crate::catalog::CATALOG, &name);
        self.empty_frame().await
    }
}
