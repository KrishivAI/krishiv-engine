// SPDX-License-Identifier: Apache-2.0
//! Unity Catalog's side of a `MANAGED` Delta table's commits (design `0.4-unity.md` §6.4): the
//! [`CatalogCommitter`] the Delta connector's catalog log asks, over the client's Delta API calls.
//!
//! It only carries questions and answers. Staging the file, sending again and publishing are the connector's. Two
//! rules are kept here:
//! - An `add` whose end is not known is [`CatalogAnswer::Unknown`], never refused: the staged file may be the
//!   table's commit.
//! - Every call is about the table the statement opened. A table dropped and created again under the same name has
//!   another id: writes carry the id as a requirement, and a list of commits of another id is an error.

use krishiv_common::error::KrishivError;
use krishiv_connectors_delta::commit::{
    CatalogAnswer, CatalogCommitter, CatalogReply, RatifiedCommit,
};

use super::unity_scan::ManagedRead;
use crate::unity::{UcCommit, UcCommitAnswer, UcWriteError};

/// Commits one `MANAGED` Delta table through UC's Delta API.
#[derive(Debug)]
pub(super) struct ManagedCommitter {
    pub(super) table: ManagedRead,
    /// The table's quoted three-part name, as errors print it.
    pub(super) relation: String,
    /// The id of the table the statement opened.
    pub(super) table_id: String,
}

impl ManagedCommitter {
    fn failed(&self, reason: &str) -> KrishivError {
        self.table.failed(&self.relation, reason)
    }

    fn replaced(&self) -> KrishivError {
        self.failed("the table was dropped or replaced during the write")
    }

    /// UC counts in signed numbers.
    fn signed(&self, n: u64) -> Result<i64, KrishivError> {
        i64::try_from(n).map_err(|_| self.failed("a number too large for the catalog"))
    }

    fn unsigned(&self, n: i64) -> Result<u64, KrishivError> {
        u64::try_from(n).map_err(|_| self.failed("a negative version or size of a commit"))
    }

    async fn send(&self, commit: &RatifiedCommit) -> CatalogAnswer {
        let (version, file_size) = match (self.signed(commit.version), self.signed(commit.size)) {
            (Ok(version), Ok(size)) => (version, size),
            (Err(e), _) | (_, Err(e)) => return CatalogAnswer::Refused(e),
        };
        let commit = UcCommit {
            version,
            timestamp_ms: commit.timestamp_ms,
            file_name: commit.file_name.clone(),
            file_size,
            file_modified_ms: commit.modified_ms,
        };
        let id = self.table_id.clone();
        let answer = self
            .table
            .call(&self.relation, move |client, caller, schema, name| {
                client.add_commit_as(caller, schema, name, &id, &commit, None)
            })
            .await;
        match answer {
            Ok(UcCommitAnswer::Accepted) => CatalogAnswer::Accepted,
            Ok(UcCommitAnswer::VersionExists) => CatalogAnswer::VersionExists,
            Ok(UcCommitAnswer::BackfillFirst(e)) => CatalogAnswer::PublishFirst(e),
            Ok(UcCommitAnswer::Throttled(e)) => CatalogAnswer::Throttled(e),
            Ok(UcCommitAnswer::Refused(e)) => CatalogAnswer::Refused(e),
            // The call broke off: the request may have been sent.
            Ok(UcCommitAnswer::Unknown(e)) | Err(e) => CatalogAnswer::Unknown(e),
        }
    }

    async fn held(&self) -> Result<Vec<RatifiedCommit>, KrishivError> {
        let table = self
            .table
            .call(&self.relation, |client, caller, schema, name| {
                client.load_managed_table_as(caller, schema, name)
            })
            .await??
            .filter(|table| table.table_id == self.table_id)
            .ok_or_else(|| self.replaced())?;
        let commits = table.commits.into_iter().map(|c| {
            Ok(RatifiedCommit {
                version: self.unsigned(c.version)?,
                size: self.unsigned(c.file_size)?,
                file_name: c.file_name,
                modified_ms: c.file_modified_ms,
                timestamp_ms: c.timestamp_ms,
            })
        });
        commits.collect()
    }

    async fn report(&self, version: u64) -> Result<(), KrishivError> {
        let version = self.signed(version)?;
        let id = self.table_id.clone();
        self.table
            .call(&self.relation, move |client, caller, schema, name| {
                client.set_backfilled_version_as(caller, schema, name, &id, version)
            })
            .await?
            .map_err(|e| match e {
                UcWriteError::Failed(e) | UcWriteError::Unclear(e) => e,
                UcWriteError::NotFound | UcWriteError::AlreadyExists => self.replaced(),
            })
    }
}

impl CatalogCommitter for ManagedCommitter {
    fn add<'a>(&'a self, commit: &'a RatifiedCommit) -> CatalogReply<'a, CatalogAnswer> {
        Box::pin(self.send(commit))
    }

    fn unpublished(&self) -> CatalogReply<'_, Result<Vec<RatifiedCommit>, KrishivError>> {
        Box::pin(self.held())
    }

    fn published(&self, version: u64) -> CatalogReply<'_, Result<(), KrishivError>> {
        Box::pin(self.report(version))
    }
}
