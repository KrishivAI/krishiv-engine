// SPDX-License-Identifier: Apache-2.0
//! The config registry: every `krishiv.*` entry, by topic.
//!
//! A new key touches one topic file: its `pub static` entry and that file's `ENTRIES` list. [`REGISTRY`] and
//! [`INDEX`] are computed from the lists at compile time. A new topic file is added to the modules, the
//! re-exports and `TOPICS` here.

use super::ConfigEntry;

mod access;
mod advisor;
mod connect_client;
mod exec;
mod experimental;
mod files;
mod index;
mod io;
mod lakehouse;
mod lineage;
mod mcp;
mod memory;
mod observability;
mod optimizer;
mod python;
mod query;
mod result_cache;
mod runtime_filter;
mod runtime_filter_bloom;
mod secrets;
mod server;
mod spill;
mod sql;
mod sql_session;
mod state;
mod statement;
mod stream;
mod stream_joins;
mod udf;
mod ui_embed;

pub use access::*;
pub use advisor::*;
pub use connect_client::*;
pub use exec::*;
pub use experimental::*;
pub use files::*;
pub use io::*;
pub use lakehouse::*;
pub use lineage::*;
pub use mcp::*;
pub use memory::*;
pub use observability::*;
pub use optimizer::*;
pub use python::*;
pub use query::*;
pub use result_cache::*;
pub use runtime_filter::*;
pub use runtime_filter_bloom::*;
pub use secrets::*;
pub use server::*;
pub use spill::*;
pub use sql::*;
pub use sql_session::*;
pub use state::*;
pub use statement::*;
pub use stream::*;
pub use stream_joins::*;
pub use udf::*;
pub use ui_embed::*;

const MIB: u64 = 1024 * 1024;

/// The entries of every topic file.
const TOPICS: &[&[&ConfigEntry]] = &[
    access::ENTRIES,
    advisor::ENTRIES,
    connect_client::ENTRIES,
    exec::ENTRIES,
    experimental::ENTRIES,
    files::ENTRIES,
    io::ENTRIES,
    lakehouse::ENTRIES,
    lineage::ENTRIES,
    mcp::ENTRIES,
    memory::ENTRIES,
    observability::ENTRIES,
    optimizer::ENTRIES,
    python::ENTRIES,
    query::ENTRIES,
    result_cache::ENTRIES,
    runtime_filter::ENTRIES,
    runtime_filter_bloom::ENTRIES,
    secrets::ENTRIES,
    server::ENTRIES,
    spill::ENTRIES,
    sql::ENTRIES,
    sql_session::ENTRIES,
    state::ENTRIES,
    statement::ENTRIES,
    stream::ENTRIES,
    stream_joins::ENTRIES,
    udf::ENTRIES,
    ui_embed::ENTRIES,
    super::agg_output_filter::ENTRIES,
    super::agg_sorted_runs::ENTRIES,
    super::agg_top_n_bound::ENTRIES,
    super::build_projection::ENTRIES,
    super::direct_keys::ENTRIES,
    super::distinct_count::ENTRIES,
    super::ivm_drift_check::ENTRIES,
    super::ivm_min_refresh_interval::ENTRIES,
    super::ivm_late_retraction::ENTRIES,
    super::ivm_recompute_threshold::ENTRIES,
    super::ivm_session_statements::ENTRIES,
    super::ivm_snapshot_bytes::ENTRIES,
    super::join_cost::ENTRIES,
    super::partition_types::ENTRIES,
    super::registry_join::ENTRIES,
    super::registry_pipeline::ENTRIES,
    super::scan_instance::ENTRIES,
];

/// Every registered entry. Order is irrelevant; docs sort by key.
pub static REGISTRY: &[&ConfigEntry] = &index::entries::<{ index::entry_count(TOPICS) }>(TOPICS);

/// Every key and Spark alias with its entry, sorted by (length, name) for
/// binary search: lookup is O(log n) with no initialisation or allocation,
/// and most probes compare only lengths, never the shared `krishiv.` prefix.
pub static INDEX: &[(&str, &ConfigEntry)] = &index::sorted::<{ index::name_count(TOPICS) }>(TOPICS);
