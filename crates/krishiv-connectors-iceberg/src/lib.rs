// SPDX-License-Identifier: Apache-2.0
//! Iceberg connector (layer L5): iceberg-rust's file access over Krishiv's I/O
//! (P3-T022a) and scan planning ([`plan`], P3-T026).
//!
//! iceberg-rust 0.11 (on Arrow 58) is confined to the private module `iceberg_v0`:
//! no iceberg or Arrow 58 type appears in this crate's public items
//! (`design/P3-lakehouse.md` §5.2). Values iceberg-rust returns as Arrow 58 reach
//! Arrow 60 through `krishiv-arrow-bridge`; data batches never cross.

#![forbid(unsafe_code)]

mod iceberg_v0;
pub mod plan;
pub mod pointer_store;
pub mod rest_commit;
pub mod rest_plan;

pub use iceberg_v0::maintenance::add_files::SourceTable;
pub use iceberg_v0::maintenance::snapshot::NewTable;
pub use iceberg_v0::maintenance::{ProcedureTables, SiblingLocations, procedure};
pub use iceberg_v0::metadata_tables::MetadataTableKind;
pub use iceberg_v0::mv::IcebergMvTable;
pub use iceberg_v0::new_table::{CreateOutcome, TableDefinition, create_table};
pub use iceberg_v0::provider::{IcebergTableProvider, WriteBranch};
pub use iceberg_v0::replace::Replacement;
pub use iceberg_v0::rest_commit::replace_table;
pub use iceberg_v0::server_read::{ServerPlannedProvider, ServerReads};
pub use iceberg_v0::staged_commit::{StagedBase, StagedTable};
pub use iceberg_v0::storage::StorageRegistration;
pub use iceberg_v0::stream_source::{
    IcebergOffset, IcebergStreamOptions, IcebergStreamSource, ScanRunner, TableLoader,
};
pub use iceberg_v0::table::{IcebergMetadata, IcebergRead, IcebergTable, pinned_version};
pub use iceberg_v0::view::IcebergViewMetadata;
pub use iceberg_v0::view_write::{ViewDocument, view_now_ms};
pub use pointer_store::{Pointer, PointerStore, Proposed, SwapOutcome, TableCreator};
pub use rest_commit::{RestCommitTransport, TransportFailure, TransportReply};
pub use rest_plan::{PlanLimits, PlanRequest, RestPlanTransport, ServerPlan};

/// Test tables for other crates' tests (feature `testing`; never in a product build).
#[cfg(feature = "testing")]
pub mod testing {
    pub use crate::iceberg_v0::testing::{
        CommitRefusal, LiveFile, LocalIo, WrittenTable, append, append_batch, append_with,
        apply_commit, live_files, metadata_json, storage_registrations, write_batch, write_table,
        write_table_with,
    };
}
