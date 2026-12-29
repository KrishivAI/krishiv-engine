// SPDX-License-Identifier: Apache-2.0
//! The tables a Python data source's loads read (`spark.read.format("my_source").load()`): each load
//! has a name derived from what was loaded, so a cached plan over it is found again by the same load
//! and by no other, and the table lives as long as an operation holds it.

use std::fmt::Write as _;
use std::sync::Arc;

use arrow_schema::SchemaRef;
use krishiv_common::error::KrishivError;
use sha2::{Digest as _, Sha256};

use crate::catalog::SessionCatalog;
use crate::memory_table::SourcePlanner;
use crate::partitioned_source::SourceRead;
use crate::session::Session;

/// The prefix of the derived names. No user creates, replaces, renames or drops such a name, and no
/// listing shows one.
pub(crate) const PYTHON_SOURCE_PREFIX: &str = "__krishiv_pysrc_";

/// Whether `name` is a Python data source's derived name: it starts with [`PYTHON_SOURCE_PREFIX`], in
/// any letter case.
pub(crate) fn is_python_source_name(name: &str) -> bool {
    name.get(..PYTHON_SOURCE_PREFIX.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(PYTHON_SOURCE_PREFIX))
}

/// Which `load()` a table is of. Two loads never share a cached relation, as in Spark, while every
/// action of one `DataFrame` finds the same one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SourceLoad {
    /// The plan id the client gave the read: every request of one `DataFrame` sends the same.
    Plan(i64),
    /// A number the engine gave the load.
    Counter(u64),
}

/// What a load of a Python data source reads, for [`Self::table_name`].
#[derive(Debug, Clone, Copy)]
pub struct PythonSourceIdentity<'a> {
    /// The name the source was registered under, in any letter case.
    pub registration: &'a str,
    /// A digest of the registered class, so another class under the name is another source. What is
    /// cached over the old class's loads stays, as in Spark 4.2.0.
    pub class_digest: &'a [u8],
    /// The options of the load, in any order. Their values are hashed on their own and never kept:
    /// they may hold secrets.
    pub options: &'a [(String, String)],
    /// The user's schema, as DDL.
    pub user_schema: Option<&'a str>,
}

impl PythonSourceIdentity<'_> {
    /// The derived name of the table that `load` of this source reads.
    ///
    /// ```
    /// use krishiv_session::{PythonSourceIdentity, SourceLoad};
    ///
    /// let source = PythonSourceIdentity {
    ///     registration: "demo",
    ///     class_digest: b"v1",
    ///     options: &[],
    ///     user_schema: None,
    /// };
    /// assert_eq!(source.table_name(SourceLoad::Plan(1)), source.table_name(SourceLoad::Plan(1)));
    /// assert_ne!(source.table_name(SourceLoad::Plan(1)), source.table_name(SourceLoad::Plan(2)));
    /// ```
    #[must_use]
    pub fn table_name(&self, load: SourceLoad) -> String {
        let mut hash = Sha256::new();
        // Each part goes in with its length, so no two lists of parts give the same bytes.
        let mut part = |bytes: &[u8]| {
            hash.update((bytes.len() as u64).to_le_bytes());
            hash.update(bytes);
        };
        part(self.registration.to_lowercase().as_bytes());
        part(self.class_digest);
        match self.user_schema {
            Some(schema) => {
                part(b"schema");
                part(schema.as_bytes());
            }
            None => part(b""),
        }
        match load {
            SourceLoad::Plan(id) => {
                part(b"plan");
                part(&id.to_le_bytes());
            }
            SourceLoad::Counter(n) => {
                part(b"counter");
                part(&n.to_le_bytes());
            }
        }
        let mut options: Vec<&(String, String)> = self.options.iter().collect();
        options.sort();
        for (key, value) in options {
            part(key.as_bytes());
            part(&Sha256::digest(value.as_bytes()));
        }
        let digest = hash.finalize();
        digest
            .iter()
            .take(16)
            .fold(PYTHON_SOURCE_PREFIX.to_owned(), |mut name, byte| {
                let _ = write!(name, "{byte:02x}");
                name
            })
    }
}

/// An operation's hold on the table of a load ([`Session::put_source_provider`]): the table goes when
/// its last holder drops. A view or a cached relation over the load outlives it.
#[must_use = "the table goes when the guard is dropped"]
pub struct SourceGuard {
    catalog: Arc<SessionCatalog>,
    name: String,
}

impl std::fmt::Debug for SourceGuard {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("SourceGuard").field(&self.name).finish()
    }
}

impl Drop for SourceGuard {
    fn drop(&mut self) {
        self.catalog.release_source(&self.name);
    }
}

impl Session {
    /// Holds the table of a Python data source's load under `name` ([`PythonSourceIdentity::table_name`])
    /// while the guard lives. Operations over one load share the table the first of them put: a later
    /// call's `source` and `planner` are dropped unused. Neither this nor the guard's drop touches what
    /// is cached over the name. The other arguments are those of [`Self::register_planned_source`].
    ///
    /// # Errors
    /// `KRISHIV_UNSUPPORTED_FEATURE` for a column type Spark has no equivalent of;
    /// `KRISHIV_MCP_STATEMENT_NOT_ALLOWED` in a read-only session and `KRISHIV_SESSION_MODE_NOT_ALLOWED` in a
    /// no-paths one; `INTERNAL_ERROR` for a name that is
    /// not a derived one.
    pub fn put_source_provider(
        &self,
        name: &str,
        label: &str,
        schema: SchemaRef,
        source: impl Into<SourceRead>,
        planner: Option<Arc<dyn SourcePlanner>>,
    ) -> Result<SourceGuard, KrishivError> {
        // Every restricted session: the source is the caller's code, which a no-paths session
        // refuses as it refuses a read-only one (as `register_planned_source`).
        if self.state.mode.restricted() {
            return Err(self.refuse_read_only(krishiv_sql::StatementClass::Session));
        }
        if !is_python_source_name(name) {
            return Err(crate::session::internal(format!(
                "`{name}` is not a Python data source's derived name"
            )));
        }
        let table = self.source_table(label, schema, source.into(), planner)?;
        self.state.catalog.hold_source(name, table);
        Ok(SourceGuard {
            catalog: Arc::clone(&self.state.catalog),
            name: name.to_owned(),
        })
    }
}

impl crate::DataFrame {
    /// This frame, owning `resources` too: they live as long as it, the frames derived from it and
    /// its running queries do (a Python data source's [`SourceGuard`](crate::SourceGuard)).
    #[must_use]
    pub fn keeping(
        mut self,
        resources: impl IntoIterator<Item = Arc<dyn std::any::Any + Send + Sync>>,
    ) -> Self {
        self.keep.extend(resources);
        self
    }
}

#[cfg(test)]
mod tests;
