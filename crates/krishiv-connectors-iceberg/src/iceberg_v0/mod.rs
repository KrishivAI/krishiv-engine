// SPDX-License-Identifier: Apache-2.0
//! Everything that names an `iceberg` (iceberg-rust 0.11, Arrow 58) item. The module
//! is private: what leaves it is Krishiv types only.

pub(crate) mod append;
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "P4-T025: the changelog diff feeds the incremental-view source, a later step"
    )
)]
pub(crate) mod changelog;
pub(crate) mod commit;
pub(crate) mod data_file;
mod defaults;
pub(crate) mod delete_write;
pub(crate) mod deletes;
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "ice-dynamic-sink-1: the sink's commit and writers use it next"
    )
)]
pub(crate) mod dynamic;
pub(crate) mod eq_deletes;
pub(crate) mod filter;
mod geo_bounds;
pub(crate) mod lazy;
pub(crate) mod lineage;
pub(crate) mod maintenance;
mod manifest_avro;
pub(crate) mod manifest_cache;
mod manifest_read;
pub(crate) mod merge;
mod merge_schema;
pub(crate) mod metadata_answer;
pub(crate) mod metadata_files;
mod metadata_position_deletes;
pub(crate) mod metadata_tables;
pub(crate) mod metastore_commit;
pub(crate) mod mor_sink;
pub(crate) mod mv;
pub(crate) mod mv_delta;
pub(crate) mod mv_sink;
pub(crate) mod new_table;
pub(crate) mod overwrite;
pub(crate) mod provider;
pub(crate) mod puffin_stats;
mod read_format;
pub(crate) mod replace;
pub(crate) mod rest_commit;
pub(crate) mod rewrite_batch;
pub(crate) mod rolling;
pub(crate) mod row_delta;
pub(crate) mod row_level;
pub(crate) mod scan;
pub(crate) mod server_read;
pub(crate) mod sink;
pub(crate) mod staged_commit;
pub(crate) mod statistics_file;
pub(crate) mod stats;
pub(crate) mod storage;
mod stored;
pub(crate) mod stream_source;
#[cfg(test)]
#[cfg(unix)]
mod stream_source_tests;
pub(crate) mod table;
#[cfg(feature = "testing")]
pub(crate) mod testing;
pub(crate) mod types;
pub(crate) mod uuid;
pub(crate) mod validate;
pub(crate) mod view;
pub(crate) mod view_write;
pub(crate) mod write;
mod write_format;
mod write_message;
pub(crate) mod write_metrics;
pub(crate) mod write_outcome;

#[cfg(test)]
mod alter_tests;
#[cfg(test)]
mod append_tests;
#[cfg(test)]
#[cfg(feature = "cloud")]
mod azure_tests;
#[cfg(test)]
mod baseline_tests;
#[cfg(test)]
mod branch_write_tests;
#[cfg(test)]
mod cherrypick_golden_tests;
#[cfg(test)]
mod commit_history_tests;
#[cfg(test)]
mod commit_ingest_tests;
#[cfg(test)]
mod commit_tests;
#[cfg(all(test, unix))]
mod conformance_tests;
#[cfg(test)]
mod convert_race_tests;
#[cfg(test)]
mod cow_fault_tests;
#[cfg(test)]
mod cow_tests;
#[cfg(test)]
mod data_file_tests;
#[cfg(test)]
mod delete_tests;
#[cfg(test)]
mod delete_where_tests;
#[cfg(test)]
mod dst_tests;
#[cfg(test)]
mod evolution_tests;
#[cfg(test)]
mod expire_marks_tests;
#[cfg(test)]
mod file_format_tests;
#[cfg(test)]
mod filter_tests;
#[cfg(test)]
mod geo_golden_tests;
#[cfg(test)]
mod lineage_tests;
#[cfg(test)]
mod maintenance_tests;
#[cfg(test)]
mod merge_schema_tests;
#[cfg(test)]
mod merge_tests;
#[cfg(test)]
mod metadata_answer_tests;
#[cfg(test)]
mod metadata_tables_tests;
#[cfg(test)]
mod metastore_commit_tests;
#[cfg(test)]
mod mor_fault_tests;
#[cfg(test)]
mod mor_sink_tests;
#[cfg(test)]
mod mor_tests;
#[cfg(test)]
mod mv_delta_interop_tests;
#[cfg(test)]
mod mv_delta_tests;
#[cfg(test)]
mod mv_overwrite_tests;
#[cfg(test)]
mod mv_race_tests;
#[cfg(test)]
mod mv_schema_tests;
#[cfg(test)]
mod mv_sink_tests;
#[cfg(test)]
mod mv_tests;
#[cfg(test)]
mod mv_writer_tests;
#[cfg(test)]
mod new_table_tests;
// The fixtures name `file:/wh/...`, a rooted path that on Windows is on the working drive, not under the fixture directory.
#[cfg(test)]
mod add_files_golden_tests;
#[cfg(test)]
#[cfg(unix)]
mod oracle_tests;
#[cfg(test)]
mod overwrite_tests;
#[cfg(test)]
mod procedure_golden_tests;
#[cfg(test)]
mod provider_tests;
#[cfg(test)]
mod puffin_stats_tests;
#[cfg(test)]
mod refs_tests;
#[cfg(test)]
mod register_golden_tests;
#[cfg(test)]
mod replace_tests;
#[cfg(test)]
mod rest_commit_tests;
#[cfg(test)]
mod rewrite_deletes_tests;
#[cfg(test)]
mod rewrite_group_tests;
#[cfg(test)]
mod rewrite_manifests_tests;
#[cfg(test)]
mod rolling_tests;
#[cfg(test)]
mod roundtrip_tests;
#[cfg(test)]
mod scan_tests;
#[cfg(test)]
mod sink_tests;
#[cfg(test)]
mod snapshot_golden_tests;
#[cfg(test)]
mod staged_commit_tests;
#[cfg(test)]
mod statistics_tests;
#[cfg(test)]
mod summary_golden_tests;
#[cfg(test)]
mod table_tests;
#[cfg(test)]
mod tests;
#[cfg(test)]
mod type_golden_tests;
#[cfg(test)]
mod type_write_tests;
#[cfg(test)]
mod unknown_write_tests;
#[cfg(test)]
mod validate_prop_tests;
#[cfg(test)]
mod validate_tests;
#[cfg(test)]
mod write_conformance_tests;
#[cfg(test)]
mod write_message_tests;
#[cfg(test)]
mod write_tests;
