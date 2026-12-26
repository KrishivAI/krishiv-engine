// SPDX-License-Identifier: Apache-2.0
//! The committer that writes Krishiv's own actions into a kernel transaction's commit file
//! (design note `0.4-delta-actions` §2.1, §3.2).
//!
//! It implements the kernel's public [`Committer`] trait the way `FileSystemCommitter` does (one
//! `put_if_absent` of the published commit file; an existing file is a conflict) and writes, in
//! order: the kernel's `commitInfo` (always its first batch, §2.2), the injected `protocol`, the
//! injected `metaData`, the rest of the kernel's actions, then the injected `cdc` actions. An
//! iterator whose first batch is not `commitInfo` is an internal error with nothing written.
//!
//! The injected actions were checked by [`super::actions::prepare`] before the attempt. They are
//! parsed into action batches with the engine's JSON handler against the kernel's own log
//! schemas, so the file holds exactly what a reader expects.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::{RecordBatch, StringArray};
use arrow_schema::{DataType as ArrowType, Field, Schema};
use delta_kernel::actions::{LOG_METADATA_SCHEMA, LOG_PROTOCOL_SCHEMA, get_commit_schema};
use delta_kernel::committer::{CommitMetadata, CommitResponse, Committer, PublishMetadata};
use delta_kernel::schema::SchemaRef;
use delta_kernel::{
    Engine, FileMeta, FilteredEngineData, KernelError, KernelResult, KernelResultIterator,
};
use serde_json::Value;

use super::actions::Injected;
use crate::engine::KrishivEngineData;

/// A kernel committer that adds [`Injected`] actions to the commit file (see the module).
#[derive(Debug, Clone)]
pub(crate) struct KrishivCommitter {
    injected: Injected,
}

impl KrishivCommitter {
    /// A committer writing `injected` beside the kernel's actions.
    pub(crate) fn new(injected: Injected) -> Self {
        Self { injected }
    }
}

/// A committer that notes when the kernel hands it the commit: an error of a transaction whose
/// committer was never called comes before the put.
pub(super) struct Marked {
    inner: Box<dyn Committer>,
    called: Arc<AtomicBool>,
}

impl Marked {
    /// `inner`, setting `called` when its commit starts.
    pub(super) fn new(inner: Box<dyn Committer>, called: Arc<AtomicBool>) -> Self {
        Self { inner, called }
    }
}

impl Committer for Marked {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: KernelResultIterator<'_, FilteredEngineData>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        self.called.store(true, Ordering::Release);
        self.inner.commit(engine, actions, commit_metadata)
    }

    fn is_catalog_committer(&self) -> bool {
        self.inner.is_catalog_committer()
    }

    fn publish(&self, engine: &dyn Engine, publish_metadata: PublishMetadata) -> KernelResult<()> {
        self.inner.publish(engine, publish_metadata)
    }
}

/// The action an action batch carries: its single top-level column's name.
fn action_name(data: &FilteredEngineData) -> KernelResult<String> {
    let batch = KrishivEngineData::batch_of(data.data())?;
    Ok(batch
        .schema()
        .fields()
        .first()
        .map(|f| f.name().clone())
        .unwrap_or_default())
}

/// `lines` parsed into one action batch against `schema`.
pub(super) fn parse(
    engine: &dyn Engine,
    lines: &[&Value],
    schema: SchemaRef,
) -> KernelResult<FilteredEngineData> {
    let texts = lines
        .iter()
        .map(serde_json::to_string)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| KernelError::generic(format!("an injected Delta action: {e}")))?;
    let strings = RecordBatch::try_new(
        Arc::new(Schema::new(vec![Field::new(
            "json",
            ArrowType::Utf8,
            false,
        )])),
        vec![Arc::new(StringArray::from(texts))],
    )
    .map_err(|e| KernelError::generic(format!("an injected Delta action: {e}")))?;
    let parsed = engine
        .json_handler()
        .parse_json(Box::new(KrishivEngineData::new(strings)), schema)?;
    Ok(FilteredEngineData::with_all_rows_selected(parsed))
}

impl Committer for KrishivCommitter {
    fn commit(
        &self,
        engine: &dyn Engine,
        actions: KernelResultIterator<'_, FilteredEngineData>,
        commit_metadata: CommitMetadata,
    ) -> KernelResult<CommitResponse> {
        let mut actions = actions;
        let first = actions
            .next()
            .transpose()?
            .ok_or_else(|| KernelError::internal_error("a Delta commit without actions"))?;
        if action_name(&first)? != "commitInfo" {
            return Err(KernelError::internal_error(
                "the kernel's first commit batch is not commitInfo: Krishiv's actions are not injected",
            ));
        }
        let injected = &self.injected;
        let mut head = vec![first];
        if let Some(p) = &injected.protocol {
            head.push(parse(engine, &[p], LOG_PROTOCOL_SCHEMA.clone())?);
        }
        if let Some(m) = &injected.metadata {
            head.push(parse(engine, &[m], LOG_METADATA_SCHEMA.clone())?);
        }
        let mut tail = Vec::new();
        if !injected.cdc.is_empty() {
            let schema = get_commit_schema().project(&["cdc"])?;
            tail.push(parse(
                engine,
                &injected.cdc.iter().collect::<Vec<_>>(),
                schema,
            )?);
        }
        let all = head
            .into_iter()
            .map(Ok)
            .chain(actions)
            .chain(tail.into_iter().map(Ok));
        let path = commit_metadata.published_commit_path()?;
        match engine
            .json_handler()
            .write_json_file(&path, Box::new(all), false)
        {
            Ok(size) => Ok(CommitResponse::Committed {
                file_meta: FileMeta::new(path, commit_metadata.in_commit_timestamp(), size),
            }),
            Err(KernelError::FileAlreadyExists(_)) => Ok(CommitResponse::Conflict {
                version: commit_metadata.version(),
            }),
            Err(e) => Err(e),
        }
    }

    fn is_catalog_committer(&self) -> bool {
        false
    }

    fn publish(&self, _engine: &dyn Engine, publish_metadata: PublishMetadata) -> KernelResult<()> {
        if publish_metadata.commits_to_publish().is_empty() {
            Ok(())
        } else {
            Err(KernelError::generic(
                "Krishiv's Delta committer does not publish catalog commits",
            ))
        }
    }
}
