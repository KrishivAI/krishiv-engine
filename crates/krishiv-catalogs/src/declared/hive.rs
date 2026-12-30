// SPDX-License-Identifier: Apache-2.0
//! [`HiveFactory`], the session registry's `hive` factory (features `session` and `hive`, together
//! `hive-session`; design `0.4-hms-glue.md` §2): a [`HiveCatalog`] per declared catalog over the
//! thrift metastore at `uri` (`thrift://host:port`, or several separated by commas), dialled through
//! the egress rule scoped to the declared hosts.
//!
//! `option.requestTimeout` overrides `krishiv.catalog.requestTimeout` for this catalog. A table
//! is mapped by [`table_of`]: `table_type=ICEBERG` by its `metadata_location`; a Spark data source
//! table by its provider (`delta`, `parquet`, `orc`, `csv`) at the serde's `path` when it records one; a
//! Hive table by its input format or serde (Parquet, ORC, OpenCSV); anything else, and a transactional
//! (ACID) table, is refused by name.

use std::sync::Arc;
use std::time::Duration;

use krishiv_common::config::{CATALOG_MAX_COLUMNS, CATALOG_REQUEST_TIMEOUT, ConfigValue};
use krishiv_common::error::{KrishivError, KrishivInvalidConfigValue};
use krishiv_connectors_iceberg::PointerStore;
use krishiv_session::catalog_decl::{
    CatalogAuth, CatalogDecl, CatalogStorage, CatalogType, DeclMode,
};
use krishiv_session::catalog_registry::{CallerCatalog, CatalogDeps, CatalogFactory};

use super::hive_commit::{HmsPointerStore, HmsWriteSettings};
use super::iceberg_ddl::refused;
use super::metastore::{
    Metastore, MetastoreDeclared, MetastoreFormat, MetastoreTable, Partitioning,
};
use super::table::{EmbeddedLocations, METADATA_TTL};
use super::{bool_option, key_of, quoted, text_table, unsupported, writes};
use crate::hive::catalog::{HiveCatalog, HiveTable};
use crate::hive::client::HmsConfig;
use crate::location::{LocationPolicy, RemoteLocationPolicy, ServerLocations, check_location};
use crate::partition::CatalogPartition;
use crate::view::MetastoreObject;

/// What the options of a Kerberos login start with.
const KERBEROS: &str = "kerberos.";

/// Builds `hive` catalogs over Krishiv's thrift metastore client.
#[derive(Debug, Default, Clone, Copy)]
pub struct HiveFactory;

fn invalid(decl: &CatalogDecl, field: &str, reason: &str) -> KrishivError {
    KrishivInvalidConfigValue {
        value: "(not shown)".to_owned(),
        key: format!("\"{}\"", key_of(decl, field)),
        reason: reason.to_owned(),
    }
    .into()
}

/// The most columns of a table: `krishiv.catalog.maxColumns`'s default (the deps carry no value).
fn max_columns() -> usize {
    CATALOG_MAX_COLUMNS
        .default
        .as_ref()
        .and_then(ConfigValue::as_int)
        .and_then(|n| usize::try_from(n).ok())
        .unwrap_or(10_000)
}

impl HiveFactory {
    /// The client configuration `decl` declares.
    fn config(decl: &CatalogDecl, deps: &CatalogDeps) -> Result<HmsConfig, KrishivError> {
        if decl.auth != CatalogAuth::None {
            // A token has nowhere to go. A Kerberos login is declared by its own options.
            return Err(unsupported(format!(
                "auth other than none for the Hive metastore catalog `{}`",
                decl.name
            )));
        }
        let addresses: Option<Vec<String>> = decl.uris().into_iter().map(thrift_address).collect();
        let addresses = addresses.filter(|a| !a.is_empty()).ok_or_else(|| {
            invalid(
                decl,
                "uri",
                "expected thrift://host:port, or several separated by commas without spaces",
            )
        })?;
        let mut config = HmsConfig::with_addresses(addresses);
        config.request_timeout = match decl.options.get("requestTimeout") {
            Some(raw) => CATALOG_REQUEST_TIMEOUT
                .parse(&key_of(decl, "option.requestTimeout"), raw)?
                .as_duration()
                .unwrap_or(deps.request_timeout),
            None => deps.request_timeout,
        };
        config.max_message_bytes = usize::try_from(deps.max_response_bytes).unwrap_or(usize::MAX);
        config.egress = Some(deps.egress.scope(decl.declared_hosts()));
        Self::kerberos(decl, &mut config)?;
        Ok(config)
    }

    /// The Kerberos login of the `option.kerberos.*` keys, if there are any.
    #[cfg(feature = "kerberos")]
    fn kerberos(decl: &CatalogDecl, config: &mut HmsConfig) -> Result<(), KrishivError> {
        use crate::hive::login::KerberosLogin;
        use crate::hive::sasl::Protection;

        if !decl.options.keys().any(|k| k.starts_with(KERBEROS)) {
            return Ok(());
        }
        let option = |name: &str| decl.options.get(&format!("{KERBEROS}{name}"));
        let wrong = |name: &str, why: &str| invalid(decl, &format!("option.{KERBEROS}{name}"), why);
        let need = |name: &str| {
            option(name)
                .map(|v| v.trim())
                .filter(|v| !v.is_empty())
                .ok_or_else(|| wrong(name, "a Kerberos login needs this option"))
        };
        let protection = match option("protection").map(|v| v.trim()) {
            None | Some("authentication") => Protection::Authentication,
            Some("integrity") => Protection::Integrity,
            Some("privacy") => Protection::Privacy,
            Some(_) => {
                return Err(wrong(
                    "protection",
                    "expected authentication, integrity or privacy",
                ));
            }
        };
        let login = KerberosLogin::new(
            need("principal")?,
            need("servicePrincipal")?,
            need("keytab")?.into(),
            need("kdc")?,
            protection,
        )
        .map_err(|(name, why)| wrong(name, why))?;
        config.kerberos = Some(Arc::new(login));
        Ok(())
    }

    #[cfg(not(feature = "kerberos"))]
    fn kerberos(decl: &CatalogDecl, _: &mut HmsConfig) -> Result<(), KrishivError> {
        if decl.options.keys().any(|k| k.starts_with(KERBEROS)) {
            return Err(unsupported(format!(
                "a Kerberos login for the Hive metastore catalog `{}` in this build (it needs the feature `kerberos` of krishiv-catalogs)",
                decl.name
            )));
        }
        Ok(())
    }

    /// How the catalog writes: `None` unless `option.write = true` (design `0.4-hms-glue.md` §4).
    /// `option.lock-enabled` is Java's `iceberg.engine.hive.lock-enabled` (default true) and
    /// `option.engine.hive.enabled` its `iceberg.engine.hive.enabled` (default false); a table's
    /// own `engine.hive.*` property wins over either.
    fn write_settings(decl: &CatalogDecl) -> Result<Option<Arc<HmsWriteSettings>>, KrishivError> {
        let lock_enabled = bool_option(decl, "lock-enabled", true)?;
        let engine_hive_enabled = bool_option(decl, "engine.hive.enabled", false)?;
        if !writes(decl)? {
            return Ok(None);
        }
        Ok(Some(Arc::new(HmsWriteSettings {
            lock_enabled,
            engine_hive_enabled,
            ..HmsWriteSettings::default()
        })))
    }

    /// [`CatalogFactory::build`] with `ttl` as the table cache lifetime.
    pub(crate) fn build_with_ttl(
        decl: &CatalogDecl,
        deps: &CatalogDeps,
        ttl: Duration,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        let config = Self::config(decl, deps)?;
        let writes = Self::write_settings(decl)?;
        // As for the REST catalogs: only embedded use reads its own disk.
        let policy: Arc<dyn LocationPolicy + Send + Sync> = if deps.mode == DeclMode::Embedded {
            Arc::new(EmbeddedLocations::default())
        } else if decl.storage == CatalogStorage::AllowedPrefixes {
            Arc::new(ServerLocations::new(deps.local_roots.clone()))
        } else {
            Arc::new(RemoteLocationPolicy::default())
        };
        let store = HiveStore {
            name: decl.name.clone(),
            catalog: HiveCatalog::new(
                decl.name.clone(),
                config,
                max_columns(),
                Arc::clone(&policy),
            ),
            policy,
            writes,
            warehouse: decl.warehouse.clone(),
        };
        Ok(Arc::new(MetastoreDeclared::new(
            decl.name.clone(),
            store,
            ttl,
        )))
    }
}

/// `host:port` of a `thrift://host:port` uri (the port is required: Hive's default 9083 is
/// not assumed); `None` for anything else.
fn thrift_address(uri: &str) -> Option<String> {
    let scheme = uri.get(..9)?;
    if !scheme.eq_ignore_ascii_case("thrift://") {
        return None;
    }
    let rest = uri.get(9..)?.trim_end_matches('/');
    let (host, port) = rest.rsplit_once(':')?;
    let name = |c: char| c.is_ascii_alphanumeric() || matches!(c, '.' | '-');
    // A `:` belongs only inside an IPv6 literal's brackets (`[::1]`), never in a host name:
    // `thrift://hms:9083:9083` is no address.
    let host_ok = match host.strip_prefix('[').and_then(|h| h.strip_suffix(']')) {
        Some(v6) => {
            !v6.is_empty()
                && v6
                    .chars()
                    .all(|c| c.is_ascii_hexdigit() || matches!(c, ':' | '.'))
        }
        None => !host.is_empty() && host.chars().all(name),
    };
    (host_ok && port.parse::<u16>().is_ok_and(|p| p > 0)).then(|| rest.to_owned())
}

impl CatalogFactory for HiveFactory {
    fn kind(&self) -> CatalogType {
        CatalogType::Hive
    }

    fn validate(&self, decl: &CatalogDecl, deps: &CatalogDeps) -> Result<(), KrishivError> {
        Self::config(decl, deps)?;
        Self::write_settings(decl).map(|_| ())
    }

    fn build(
        &self,
        decl: &CatalogDecl,
        deps: &CatalogDeps,
    ) -> Result<Arc<dyn CallerCatalog>, KrishivError> {
        Self::build_with_ttl(decl, deps, METADATA_TTL)
    }
}

/// The Hive client as a [`Metastore`].
#[derive(Clone)]
pub(super) struct HiveStore {
    pub(super) name: String,
    pub(super) catalog: HiveCatalog,
    pub(super) policy: Arc<dyn LocationPolicy + Send + Sync>,
    /// `Some` when the catalog writes.
    pub(super) writes: Option<Arc<HmsWriteSettings>>,
    /// The declaration's `warehouse`: where tables go when their database has no folder.
    pub(super) warehouse: Option<String>,
}

impl std::fmt::Debug for HiveStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HiveStore")
            .field("catalog", &self.catalog)
            .finish_non_exhaustive()
    }
}

impl Metastore for HiveStore {
    const SOURCE: &'static str = "the Hive metastore";

    fn load(&self, database: &str, table: &str) -> Result<Option<MetastoreTable>, KrishivError> {
        let relation = format!(
            "{}.{}.{}",
            quoted(&self.name),
            quoted(database),
            quoted(table)
        );
        self.catalog
            .load(database, table)?
            .map(|t| table_of(&self.name, &relation, t, &*self.policy))
            .transpose()
    }

    fn object(
        &self,
        database: &str,
        name: &str,
    ) -> Result<Option<MetastoreObject<MetastoreTable>>, KrishivError> {
        let relation = format!(
            "{}.{}.{}",
            quoted(&self.name),
            quoted(database),
            quoted(name)
        );
        let found = self.catalog.load_object(database, name)?;
        Ok(found.map(|object| match object {
            MetastoreObject::Table(t) => MetastoreObject::Table(
                t.and_then(|t| table_of(&self.name, &relation, t, &*self.policy)),
            ),
            MetastoreObject::View(v) => MetastoreObject::View(v),
        }))
    }

    fn partitions(
        &self,
        database: &str,
        table: &str,
        of: &MetastoreTable,
        max: usize,
    ) -> Result<Vec<CatalogPartition>, KrishivError> {
        self.catalog.load_partitions(
            database,
            table,
            of.meta.columns.len(),
            of.partition_columns.len(),
            max,
        )
    }

    fn databases(&self) -> Result<Vec<String>, KrishivError> {
        self.catalog.list_databases()
    }

    fn tables(&self, database: &str) -> Result<Vec<String>, KrishivError> {
        self.catalog.list_tables(database)
    }

    fn pointer_store(
        &self,
        database: &str,
        table: &str,
        relation: &str,
        on_swapped: Arc<dyn Fn() + Send + Sync>,
    ) -> Option<Arc<dyn PointerStore>> {
        let settings = Arc::clone(self.writes.as_ref()?);
        Some(Arc::new(HmsPointerStore::new(
            self.catalog.clone(),
            database.to_owned(),
            table.to_owned(),
            relation.to_owned(),
            settings,
            Arc::clone(&self.policy),
            on_swapped,
        )))
    }
}

/// A property of `t`, its key compared ignoring case, its value lower-cased.
fn property(t: &HiveTable, key: &str) -> Option<String> {
    t.properties
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(key))
        .map(|(_, v)| v.to_ascii_lowercase())
}

/// What a scan of the Hive table `t` reads (module docs).
fn table_of(
    catalog: &str,
    relation: &str,
    mut t: HiveTable,
    policy: &dyn LocationPolicy,
) -> Result<MetastoreTable, KrishivError> {
    let mut text = text_table::TextTable::of(
        t.input_format.as_deref(),
        t.serde.as_deref(),
        &t.serde_parameters,
        &t.properties,
    );
    let (format, location) = if property(&t, "table_type").as_deref() == Some("iceberg") {
        let Some(location) = t.properties.iter().find_map(|(k, v)| {
            k.eq_ignore_ascii_case("metadata_location")
                .then(|| v.clone())
        }) else {
            return Err(refused(
                relation,
                "reading a Hive metastore Iceberg table that has no metadata_location",
            ));
        };
        check_location(catalog, relation, &location, policy)?;
        (MetastoreFormat::Iceberg, location)
    } else {
        if property(&t, "transactional").as_deref() == Some("true") {
            return Err(refused(
                relation,
                "reading a transactional (ACID) Hive table",
            ));
        }
        let hive = |needle: &str| {
            [t.input_format.as_deref(), t.serde.as_deref()]
                .into_iter()
                .flatten()
                .any(|c| c.to_ascii_lowercase().contains(needle))
        };
        let format = match t
            .provider
            .as_deref()
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some("delta") => MetastoreFormat::Delta,
            Some("parquet" | "org.apache.spark.sql.parquet") => MetastoreFormat::Parquet,
            Some("orc" | "org.apache.spark.sql.hive.orc") => MetastoreFormat::Orc,
            Some("csv") => MetastoreFormat::Csv,
            Some("hive") | None if hive("parquet") => MetastoreFormat::Parquet,
            Some("hive") | None if hive("orc") => MetastoreFormat::Orc,
            Some("hive") | None if text.is_some() => MetastoreFormat::Text,
            _ => {
                return Err(refused(
                    relation,
                    "reading a Hive metastore table whose format Krishiv does not read \
                     (Iceberg, Delta, Parquet, ORC and text are)",
                ));
            }
        };
        // Spark reads a data source table at its `path` (`HiveExternalCatalog.restoreDataSourceTable`).
        let location = match (&t.provider, &t.data_path) {
            (Some(p), Some(path)) if !p.eq_ignore_ascii_case("hive") => path.clone(),
            _ => t.location.clone(),
        };
        (format, location)
    };
    let partitioning = Partitioning::of(
        t.provider.as_deref(),
        property(&t, "spark.sql.partitionProvider").as_deref(),
    );
    if format != MetastoreFormat::Text {
        text = None;
    }
    if let Some(text) = &text {
        text_table::apply_serde(&mut t.meta, &t.partition_columns, text);
    }
    Ok(MetastoreTable {
        partitioning,
        text,
        meta: t.meta,
        format,
        location,
        partition_columns: t.partition_columns,
    })
}

#[cfg(test)]
mod tests {
    use super::thrift_address;

    #[test]
    fn a_thrift_uri_needs_a_host_and_a_port() {
        assert_eq!(
            thrift_address("thrift://hms.example.com:9083").as_deref(),
            Some("hms.example.com:9083")
        );
        assert_eq!(
            thrift_address("THRIFT://10.0.0.1:9083/").as_deref(),
            Some("10.0.0.1:9083")
        );
        assert_eq!(
            thrift_address("thrift://[::1]:9083").as_deref(),
            Some("[::1]:9083")
        );
        for bad in [
            "thrift://hms",
            "thrift://:9083",
            "thrift://hms:0",
            "thrift://hms:x",
            "thrift://u@hms:9083",
            "thrift://hms:9083/db",
            "thrift://hms:9083:9083",
            "thrift://[]:9083",
            "thrift://a:9083,thrift://b:9083",
            "http://hms:9083",
            "",
        ] {
            assert_eq!(thrift_address(bad), None, "{bad}");
        }
    }
}
