// SPDX-License-Identifier: Apache-2.0
//! What a declared catalog gives a streaming query that writes one of its tables
//! ([`DeclaredTable::open_stream_target`](crate::catalog_registry::DeclaredTable::open_stream_target)),
//! or the tables that a column of its rows names
//! ([`CallerCatalog::open_dynamic_target`](crate::catalog_registry::CallerCatalog::open_dynamic_target)).

use std::any::Any;
use std::fmt;
use std::sync::Arc;

use arrow_schema::Schema;
use krishiv_common::error::KrishivError;
use krishiv_exec::files::LocatedPath;
use krishiv_exec::mv_table::{OnLostMark, SinkCommitObserver};
use krishiv_io::IoContext;
use krishiv_kernels::cast::TimeZoneRules;
use krishiv_memory::SpillScope;
use krishiv_plan::analyzer::{
    AccessPolicy, Principal, Privilege, Securable, TableIdent, authorize,
};
pub use krishiv_stream::StreamSink;
use krishiv_types::TypeGrammar;
use krishiv_types::stream::{QueryId, SinkId};

/// The run that writes a table, and what it does when the table changed under it.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct StreamWrite {
    /// The query's id from its checkpoint, the same after a restart.
    pub query_id: QueryId,
    /// The sink's id in the query.
    pub sink_id: SinkId,
    /// The run's writer token (`krishiv.stream.writerToken`).
    pub token: Option<u64>,
    /// What tokens are compared in (`krishiv.stream.writerScope`); the query's id when unset.
    pub scope: Option<String>,
    /// What a restart does when the table lost the record of the query's last commit.
    pub on_lost_mark: OnLostMark,
    /// Leaves files out that a changed table cannot take, instead of failing the query.
    pub skip_incompatible: bool,
    /// Told about every commit of the query that added files to the table.
    pub observer: Option<Arc<dyn SinkCommitObserver>>,
}

impl StreamWrite {
    /// A write of `sink_id` in `query_id` without a token, which fails on a lost mark and on files
    /// the table cannot take.
    #[must_use]
    pub fn new(query_id: QueryId, sink_id: SinkId) -> Self {
        Self {
            query_id,
            sink_id,
            token: None,
            scope: None,
            on_lost_mark: OnLostMark::Fail,
            skip_incompatible: false,
            observer: None,
        }
    }
}

/// A table opened as the target of a streaming query. The query appends to it exactly once.
pub trait StreamTarget: fmt::Debug + Send + Sync {
    /// The sink of the run `write`.
    ///
    /// # Errors
    /// A table the catalog serves read-only; a scope or an id the table cannot record.
    fn sink(self: Arc<Self>, write: StreamWrite) -> Result<Arc<dyn StreamSink>, KrishivError>;
}

/// The tables of one catalog that a column of a streaming query's rows names, with the write's
/// options checked. Nothing was asked of the catalog yet.
pub trait DynamicTarget: fmt::Debug + Send + Sync {
    /// The namespace below which every table of the write is, without the catalog.
    fn namespace(&self) -> &[String];

    /// Whether the write may create tables and namespaces.
    fn creates_tables(&self) -> bool;

    /// The namespace and name of the table for rows that no table takes, if the write has one.
    fn dead_letter(&self) -> Option<(&[String], &str)>;

    /// The `dynamic...` options that nothing reads, for a warning.
    fn ignored(&self) -> &[String];

    /// The sink of the run `write`. Makes no request.
    ///
    /// # Errors
    /// Rows without the columns that the options name, or with other types; a process that cannot
    /// spill.
    fn sink(self: Arc<Self>, write: DynamicWrite) -> Result<Arc<dyn StreamSink>, KrishivError>;
}

/// The run that writes the tables of a [`DynamicTarget`].
#[non_exhaustive]
pub struct DynamicWrite {
    /// The query's id from its checkpoint, the same after a restart.
    pub query_id: QueryId,
    /// The sink's id in the query.
    pub sink_id: SinkId,
    /// The run's writer token (`krishiv.stream.writerToken`).
    pub token: Option<u64>,
    /// What tokens are compared in (`krishiv.stream.writerScope`); the query's id when unset.
    pub scope: Option<String>,
    /// The columns of the query's rows.
    pub schema: Arc<Schema>,
    /// The I/O that reaches `folder`.
    pub io: IoContext,
    /// The sink's folder in the query's checkpoint.
    pub folder: LocatedPath,
    /// `spark.sql.caseSensitive`.
    pub case_sensitive: bool,
    /// The types that the session's Spark version can name.
    pub grammar: TypeGrammar,
    /// The session's time zone.
    pub zone: Arc<dyn TimeZoneRules>,
    /// Where rows that wait for their table are kept.
    pub spill: Option<SpillScope>,
    /// Told about every commit of the query that added files to a table.
    pub observer: Option<Arc<dyn SinkCommitObserver>>,
    /// What the query's principal may do; the sink asks it before it asks the catalog.
    pub rights: TableRights,
    /// Keeps `folder` reachable: the sink holds it for as long as it lives.
    pub held: Arc<dyn Any + Send + Sync>,
}

impl fmt::Debug for DynamicWrite {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DynamicWrite")
            .field("query_id", &self.query_id)
            .field("sink_id", &self.sink_id)
            .field("folder", &self.folder)
            .finish_non_exhaustive()
    }
}

/// What a query's principal may do to the tables of one catalog, asked while the query runs. Holds
/// no session.
#[derive(Clone)]
pub struct TableRights {
    policy: Arc<dyn AccessPolicy>,
    principal: Arc<Principal>,
    catalog: String,
    /// A policy is asked about the folded name too, as for a statement.
    fold: bool,
}

impl fmt::Debug for TableRights {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TableRights")
            .field("catalog", &self.catalog)
            .finish_non_exhaustive()
    }
}

impl TableRights {
    pub(crate) fn new(
        policy: Arc<dyn AccessPolicy>,
        principal: Arc<Principal>,
        catalog: String,
        case_sensitive: bool,
    ) -> Self {
        Self {
            policy,
            principal,
            catalog,
            fold: !case_sensitive,
        }
    }

    /// The catalog's name.
    pub(crate) fn catalog(&self) -> &str {
        &self.catalog
    }

    /// Asks for the right to write `namespace.name`.
    ///
    /// # Errors
    /// `42501` without it, whether or not the table exists.
    pub async fn write(&self, namespace: &[String], name: &str) -> Result<(), KrishivError> {
        self.ask(self.table(namespace, name), Privilege::Modify)
            .await
    }

    /// Asks for the right to create something in `namespace`.
    ///
    /// # Errors
    /// `42501` without it, whether or not the namespace exists.
    pub async fn create(&self, namespace: &[String]) -> Result<(), KrishivError> {
        self.ask(self.namespace(namespace), Privilege::Create).await
    }

    async fn ask(
        &self,
        securables: Vec<Securable>,
        privilege: Privilege,
    ) -> Result<(), KrishivError> {
        for securable in securables {
            authorize(&*self.policy, &self.principal, &securable, privilege).await?;
        }
        Ok(())
    }

    /// The table `namespace.name`: as written, and folded where that is another name.
    pub(crate) fn table(&self, namespace: &[String], name: &str) -> Vec<Securable> {
        let table = |namespace: Vec<String>, name: String| {
            Securable::Table(TableIdent {
                catalog: self.catalog.clone(),
                namespace,
                name,
            })
        };
        let written = table(namespace.to_vec(), name.to_owned());
        let folded = table(fold(namespace), krishiv_types::fold_name(name));
        self.both(written, folded)
    }

    /// The namespace `namespace` of the catalog, as [`Self::table`].
    pub(crate) fn namespace(&self, namespace: &[String]) -> Vec<Securable> {
        let place = |namespace: Vec<String>| {
            let mut parts = vec![self.catalog.clone()];
            parts.extend(namespace);
            Securable::Namespace(parts)
        };
        self.both(place(namespace.to_vec()), place(fold(namespace)))
    }

    fn both(&self, written: Securable, folded: Securable) -> Vec<Securable> {
        if self.fold && written != folded {
            vec![written, folded]
        } else {
            vec![written]
        }
    }
}

fn fold(namespace: &[String]) -> Vec<String> {
    namespace
        .iter()
        .map(|part| krishiv_types::fold_name(part))
        .collect()
}
