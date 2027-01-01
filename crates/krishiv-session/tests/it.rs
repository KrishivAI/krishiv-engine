// SPDX-License-Identifier: Apache-2.0
//! One test binary for every integration test of this crate.
//!
//! Each `tests/*.rs` file used to be its own binary, and each of the ~300 linked the whole engine
//! (about 550 MB with line tables), which made a full local test build over 150 GB. The files stay
//! where they are and are compiled as modules of this one binary (`autotests = false` in
//! `Cargo.toml`); the tests that need a Cargo feature keep their own `[[test]]` entries.
//!
//! Adding a test file: add a `mod` line here (the `every_test_file_is_listed` test fails
//! otherwise). Test names are `<file>::<test>`; nextest filters use `test(=<file>::<test>)`.
#[path = "acceptance_catalog_ddl.rs"]
mod acceptance_catalog_ddl;
#[expect(clippy::unwrap_used, clippy::panic, reason = "test support")]
mod common;
mod file_url;
#[path = "lambda_builders.rs"]
mod lambda_builders;
mod literal_path;
mod vector_support;

#[path = "access_audit.rs"]
mod access_audit;
#[path = "access_policy.rs"]
mod access_policy;
#[path = "access_policy_paths.rs"]
mod access_policy_paths;
#[path = "admin_groups.rs"]
mod admin_groups;
#[path = "admission.rs"]
mod admission;
#[path = "advisor_hints.rs"]
mod advisor_hints;
#[path = "aes_functions.rs"]
mod aes_functions;
#[path = "agent.rs"]
mod agent;
#[path = "aggregate_bitmaps.rs"]
mod aggregate_bitmaps;
#[path = "aggregate_count_min_sketch.rs"]
mod aggregate_count_min_sketch;
#[path = "aggregate_filter.rs"]
mod aggregate_filter;
#[path = "aggregate_goldens.rs"]
mod aggregate_goldens;
#[path = "aggregate_histogram_numeric.rs"]
mod aggregate_histogram_numeric;
#[path = "aggregate_hll_sketches.rs"]
mod aggregate_hll_sketches;
#[path = "aggregate_kll_sketches.rs"]
mod aggregate_kll_sketches;
#[path = "aggregate_mode_regr_bit_listagg.rs"]
mod aggregate_mode_regr_bit_listagg;
#[path = "aggregate_moments.rs"]
mod aggregate_moments;
#[path = "aggregate_percentiles.rs"]
mod aggregate_percentiles;
#[path = "aggregate_pick_nested.rs"]
mod aggregate_pick_nested;
#[path = "aggregate_product.rs"]
mod aggregate_product;
#[path = "aggregate_quantile_matrix.rs"]
mod aggregate_quantile_matrix;
#[path = "aggregate_simple.rs"]
mod aggregate_simple;
#[path = "aggregate_theta_sketches.rs"]
mod aggregate_theta_sketches;
#[path = "aggregate_tuple_sketches.rs"]
mod aggregate_tuple_sketches;
#[path = "alter_namespace.rs"]
mod alter_namespace;
#[path = "analysis_cancel.rs"]
mod analysis_cancel;
#[path = "analyze.rs"]
mod analyze;
#[path = "analyzer_fold_cases.rs"]
mod analyzer_fold_cases;
#[path = "app_sessions.rs"]
mod app_sessions;
#[path = "approx_top_k_goldens.rs"]
mod approx_top_k_goldens;
#[path = "approx_top_k_limits.rs"]
mod approx_top_k_limits;
#[path = "approx_window_goldens.rs"]
mod approx_window_goldens;
#[path = "array_edit_functions.rs"]
mod array_edit_functions;
#[path = "array_insert_legacy.rs"]
mod array_insert_legacy;
#[path = "array_min_max.rs"]
mod array_min_max;
#[path = "array_scan_functions.rs"]
mod array_scan_functions;
#[path = "array_set_functions.rs"]
mod array_set_functions;
#[path = "array_shape_functions.rs"]
mod array_shape_functions;
#[path = "array_struct_field.rs"]
mod array_struct_field;
#[path = "asof_join.rs"]
mod asof_join;
#[path = "auto_traits.rs"]
mod auto_traits;
#[path = "avro_goldens.rs"]
mod avro_goldens;
#[path = "batch_source.rs"]
mod batch_source;
#[path = "benchmark_query_goldens.rs"]
mod benchmark_query_goldens;
#[path = "binary_file_goldens.rs"]
mod binary_file_goldens;
#[path = "binary_math_null_left.rs"]
mod binary_math_null_left;
#[path = "binary_output_style.rs"]
mod binary_output_style;
#[path = "bitwise_predicate_number.rs"]
mod bitwise_predicate_number;
#[path = "builtins_no_paths.rs"]
mod builtins_no_paths;
#[path = "builtins_only.rs"]
mod builtins_only;
#[path = "cache.rs"]
mod cache;
#[path = "cache_file_sources.rs"]
mod cache_file_sources;
#[path = "cast_named_functions.rs"]
mod cast_named_functions;
#[path = "char_varchar_write.rs"]
mod char_varchar_write;
#[path = "charset_switches.rs"]
mod charset_switches;
#[path = "check_statement.rs"]
mod check_statement;
#[path = "checkpoint.rs"]
mod checkpoint;
#[path = "clause_forms.rs"]
mod clause_forms;
#[path = "clone_read_only.rs"]
mod clone_read_only;
#[path = "clone_working_directory.rs"]
mod clone_working_directory;
#[path = "collation_analysis.rs"]
mod collation_analysis;
#[path = "collation_edge_cases.rs"]
mod collation_edge_cases;
#[path = "collation_keys.rs"]
mod collation_keys;
#[path = "collect_union_forms.rs"]
mod collect_union_forms;
#[path = "comma_join_grouping.rs"]
mod comma_join_grouping;
#[path = "commit_log.rs"]
mod commit_log;
#[path = "compressed_text_suffixes.rs"]
mod compressed_text_suffixes;
#[path = "concat_arrays.rs"]
mod concat_arrays;
#[path = "concat_binary.rs"]
mod concat_binary;
#[path = "concat_ws_array_goldens.rs"]
mod concat_ws_array_goldens;
#[path = "config_defaults.rs"]
mod config_defaults;
#[path = "connector_sdk.rs"]
mod connector_sdk;
#[path = "corrupt_record_only.rs"]
mod corrupt_record_only;
#[path = "count_action.rs"]
mod count_action;
#[path = "count_distinct_star.rs"]
mod count_distinct_star;
#[path = "count_from_footer.rs"]
mod count_from_footer;
#[path = "counter_diff_hmac_instr.rs"]
mod counter_diff_hmac_instr;
#[path = "csv_directory_overwrite_refusal.rs"]
mod csv_directory_overwrite_refusal;
#[path = "csv_empty_string.rs"]
mod csv_empty_string;
#[path = "csv_file_legacy.rs"]
mod csv_file_legacy;
#[path = "csv_from_to.rs"]
mod csv_from_to;
#[path = "current_time.rs"]
mod current_time;
#[path = "current_time_name.rs"]
mod current_time_name;
#[path = "dataframe_methods.rs"]
mod dataframe_methods;
#[path = "dataframe_pivot.rs"]
mod dataframe_pivot;
#[path = "dataframe_transforms.rs"]
mod dataframe_transforms;
#[path = "dataframe_writer.rs"]
mod dataframe_writer;
#[path = "dataframe_writer_tables.rs"]
mod dataframe_writer_tables;
#[path = "dataframe_writer_v2.rs"]
mod dataframe_writer_v2;
#[path = "dataset_metadata_column.rs"]
mod dataset_metadata_column;
#[path = "datasource_temp_view.rs"]
mod datasource_temp_view;
#[path = "datepart_time.rs"]
mod datepart_time;
#[path = "datetime_calendar.rs"]
mod datetime_calendar;
#[path = "datetime_epoch.rs"]
mod datetime_epoch;
#[path = "datetime_names_and_ntz.rs"]
mod datetime_names_and_ntz;
#[path = "datetime_pattern_columns.rs"]
mod datetime_pattern_columns;
#[path = "datetime_units.rs"]
mod datetime_units;
#[path = "ddl_partitions_columns.rs"]
mod ddl_partitions_columns;
#[path = "decimal_carrier.rs"]
mod decimal_carrier;
#[path = "decimal_rounding_goldens.rs"]
mod decimal_rounding_goldens;
#[path = "declared_catalogs.rs"]
mod declared_catalogs;
#[path = "declared_metric_views.rs"]
mod declared_metric_views;
#[path = "declared_views.rs"]
mod declared_views;
#[path = "decode_case.rs"]
mod decode_case;
#[path = "delta_disabled.rs"]
mod delta_disabled;
#[path = "derived_frame_text.rs"]
mod derived_frame_text;
#[path = "deterministic_order.rs"]
mod deterministic_order;
#[path = "distinct_constant_args.rs"]
mod distinct_constant_args;
#[path = "distinct_rewrite_output.rs"]
mod distinct_rewrite_output;
#[path = "distribute_by.rs"]
mod distribute_by;
#[path = "distribute_by_goldens.rs"]
mod distribute_by_goldens;
#[path = "division_operand_order.rs"]
mod division_operand_order;
#[path = "drop_table_race.rs"]
mod drop_table_race;
#[path = "dynamic_partition_pruning.rs"]
mod dynamic_partition_pruning;
#[path = "empty_files.rs"]
mod empty_files;
#[path = "error_context.rs"]
mod error_context;
#[path = "estimate.rs"]
mod estimate;
#[path = "events.rs"]
mod events;
#[path = "events_audit.rs"]
mod events_audit;
#[path = "except_nested.rs"]
mod except_nested;
#[path = "execute_immediate.rs"]
mod execute_immediate;
#[path = "explain.rs"]
mod explain;
#[path = "explain_analyze.rs"]
mod explain_analyze;
#[path = "explain_analyze_tpch.rs"]
mod explain_analyze_tpch;
#[path = "explain_graph.rs"]
mod explain_graph;
#[path = "explain_ids.rs"]
mod explain_ids;
#[path = "extensions.rs"]
mod extensions;
#[path = "file_bool_options.rs"]
mod file_bool_options;
#[path = "from_corrupt_badrecord.rs"]
mod from_corrupt_badrecord;
#[path = "from_corrupt_goldens.rs"]
mod from_corrupt_goldens;
#[path = "from_schema_goldens.rs"]
mod from_schema_goldens;
#[path = "frozen_temp_views.rs"]
mod frozen_temp_views;
#[path = "full_outer_join.rs"]
mod full_outer_join;
#[path = "function_call_forms.rs"]
mod function_call_forms;
#[path = "function_edges_spark43.rs"]
mod function_edges_spark43;
#[path = "generate.rs"]
mod generate;
#[path = "generate_dataframe.rs"]
mod generate_dataframe;
#[path = "geo_cast_goldens.rs"]
mod geo_cast_goldens;
#[path = "geo_functions.rs"]
mod geo_functions;
#[path = "global_temp_view_api.rs"]
mod global_temp_view_api;
#[path = "global_temp_views_shared.rs"]
mod global_temp_views_shared;
#[path = "grants.rs"]
mod grants;
#[path = "grants_audit.rs"]
mod grants_audit;
#[path = "grants_function_bodies.rs"]
mod grants_function_bodies;
#[path = "grants_matrix.rs"]
mod grants_matrix;
#[path = "grants_metric_views.rs"]
mod grants_metric_views;
#[path = "grants_nested_views.rs"]
mod grants_nested_views;
#[path = "grants_probes.rs"]
mod grants_probes;
#[path = "grants_views.rs"]
mod grants_views;
#[path = "group_by_alias_key.rs"]
mod group_by_alias_key;
#[path = "grouping_analytics.rs"]
mod grouping_analytics;
#[path = "grouping_analytics_api.rs"]
mod grouping_analytics_api;
#[path = "hash_map_type.rs"]
mod hash_map_type;
#[path = "having_resolution.rs"]
mod having_resolution;
#[path = "hf.rs"]
mod hf;
#[path = "higher_order.rs"]
mod higher_order;
#[path = "identifier_clause.rs"]
mod identifier_clause;
#[path = "identifier_routines.rs"]
mod identifier_routines;
#[path = "idle_runs.rs"]
mod idle_runs;
#[path = "ignore_corrupt_parquet.rs"]
mod ignore_corrupt_parquet;
#[path = "ignored_settings_goldens.rs"]
mod ignored_settings_goldens;
#[path = "image_source_goldens.rs"]
mod image_source_goldens;
#[path = "image_source_memory.rs"]
mod image_source_memory;
#[path = "in_null_semantics.rs"]
mod in_null_semantics;
#[path = "in_subquery_positions.rs"]
mod in_subquery_positions;
#[path = "information_schema.rs"]
mod information_schema;
#[path = "inline_values.rs"]
mod inline_values;
#[path = "input_file_goldens.rs"]
mod input_file_goldens;
#[path = "input_files.rs"]
mod input_files;
#[path = "insert_overwrite_directory.rs"]
mod insert_overwrite_directory;
#[path = "insert_replace_where.rs"]
mod insert_replace_where;
#[path = "insert_temp_view.rs"]
mod insert_temp_view;
#[path = "interval_storage.rs"]
mod interval_storage;
#[path = "intervals.rs"]
mod intervals;
#[path = "introspection.rs"]
mod introspection;
#[path = "jdbc_read.rs"]
mod jdbc_read;
#[path = "jdbc_write.rs"]
mod jdbc_write;
#[path = "join_condition_exprs.rs"]
mod join_condition_exprs;
#[path = "join_condition_subqueries.rs"]
mod join_condition_subqueries;
#[path = "json_file_time.rs"]
mod json_file_time;
#[path = "json_options.rs"]
mod json_options;
#[path = "json_prefers_decimal.rs"]
mod json_prefers_decimal;
#[path = "json_tuple.rs"]
mod json_tuple;
#[path = "key_facts.rs"]
mod key_facts;
#[path = "lag_frame.rs"]
mod lag_frame;
#[path = "lambda_struct_fields.rs"]
mod lambda_struct_fields;
#[path = "lateral_generate.rs"]
mod lateral_generate;
#[path = "lateral_join.rs"]
mod lateral_join;
#[path = "lateral_view_generators.rs"]
mod lateral_view_generators;
#[path = "legacy_interval_literal.rs"]
mod legacy_interval_literal;
#[path = "lerobot.rs"]
#[expect(clippy::unwrap_used, reason = "test support")]
mod lerobot;
#[path = "list_compare.rs"]
mod list_compare;
#[path = "literal_alter_goldens.rs"]
mod literal_alter_goldens;
#[path = "local_path_names.rs"]
mod local_path_names;
#[path = "location_swap.rs"]
mod location_swap;
#[path = "make_timestamp_date.rs"]
mod make_timestamp_date;
#[path = "map_field_access.rs"]
mod map_field_access;
#[path = "map_type_errors.rs"]
mod map_type_errors;
#[path = "map_zip_with_keys.rs"]
mod map_zip_with_keys;
#[path = "max_by_k_edges.rs"]
mod max_by_k_edges;
#[path = "max_by_k_window.rs"]
mod max_by_k_window;
#[path = "metadata_access.rs"]
mod metadata_access;
#[path = "metadata_answers.rs"]
mod metadata_answers;
#[path = "metadata_answers_goldens.rs"]
mod metadata_answers_goldens;
#[path = "metadata_column.rs"]
mod metadata_column;
#[path = "metric_view_reads.rs"]
mod metric_view_reads;
#[path = "metric_views.rs"]
mod metric_views;
#[path = "metrics_registry.rs"]
mod metrics_registry;
#[path = "min_max_array.rs"]
mod min_max_array;
#[path = "misc_functions.rs"]
mod misc_functions;
#[cfg(feature = "unstable-ir")]
#[path = "ml_loader.rs"]
mod ml_loader;
#[path = "moment_window_goldens.rs"]
mod moment_window_goldens;
#[path = "moment_window_legacy.rs"]
mod moment_window_legacy;
#[path = "moment_window_spill.rs"]
mod moment_window_spill;
#[path = "months_between_round_off.rs"]
mod months_between_round_off;
#[path = "multi_insert.rs"]
mod multi_insert;
#[path = "name_parts.rs"]
mod name_parts;
#[path = "named_generator_args.rs"]
mod named_generator_args;
#[path = "named_generators.rs"]
mod named_generators;
#[path = "namespace_location.rs"]
mod namespace_location;
#[path = "namespaces.rs"]
mod namespaces;
#[path = "nanos_grammar.rs"]
mod nanos_grammar;
#[path = "nanos_parquet.rs"]
mod nanos_parquet;
#[path = "nanos_text.rs"]
mod nanos_text;
#[path = "nanos_timestamps.rs"]
mod nanos_timestamps;
#[path = "ndv_sampling.rs"]
mod ndv_sampling;
#[path = "nearest_by_join.rs"]
mod nearest_by_join;
#[path = "nested_cast_zone.rs"]
mod nested_cast_zone;
#[path = "nested_nullability_union.rs"]
mod nested_nullability_union;
#[path = "nested_parity.rs"]
mod nested_parity;
#[path = "nested_string_carriers.rs"]
mod nested_string_carriers;
#[path = "nested_types.rs"]
mod nested_types;
#[path = "nested_variables.rs"]
mod nested_variables;
#[path = "no_paths.rs"]
mod no_paths;
#[path = "null_argument_order.rs"]
mod null_argument_order;
#[path = "null_left_operands.rs"]
mod null_left_operands;
#[path = "observe.rs"]
mod observe;
#[path = "observe_goldens.rs"]
mod observe_goldens;
#[path = "observe_python_udf.rs"]
mod observe_python_udf;
#[path = "offset_regexp.rs"]
mod offset_regexp;
#[path = "on_bad_record.rs"]
mod on_bad_record;
#[path = "openlineage.rs"]
mod openlineage;
#[path = "orc_reads.rs"]
mod orc_reads;
#[path = "ordered_collect.rs"]
mod ordered_collect;
#[path = "outer_star.rs"]
mod outer_star;
#[path = "parquet_geo.rs"]
mod parquet_geo;
#[path = "partition_discovery.rs"]
mod partition_discovery;
#[path = "partitioned_tables.rs"]
mod partitioned_tables;
#[path = "partitioned_writes.rs"]
mod partitioned_writes;
#[path = "path_confinement.rs"]
mod path_confinement;
#[path = "path_filters.rs"]
mod path_filters;
#[path = "pipe_boundary.rs"]
mod pipe_boundary;
#[path = "pipe_set.rs"]
mod pipe_set;
#[path = "pipe_syntax_profile.rs"]
mod pipe_syntax_profile;
#[path = "pipeline_statements.rs"]
mod pipeline_statements;
#[path = "pivot_empty_cells.rs"]
mod pivot_empty_cells;
#[path = "pivot_unpivot.rs"]
mod pivot_unpivot;
#[path = "plan_round_trip.rs"]
mod plan_round_trip;
#[path = "plan_timing.rs"]
mod plan_timing;
#[path = "procedure_path.rs"]
mod procedure_path;
#[path = "procedure_source.rs"]
mod procedure_source;
#[path = "profile_ansi.rs"]
mod profile_ansi;
#[path = "profile_json_tpch.rs"]
mod profile_json_tpch;
#[path = "protobuf_access.rs"]
mod protobuf_access;
#[path = "protobuf_goldens.rs"]
mod protobuf_goldens;
#[path = "python_relations.rs"]
mod python_relations;
#[path = "python_udf.rs"]
mod python_udf;
#[path = "python_udtf.rs"]
mod python_udtf;
#[path = "qa3_23.rs"]
mod qa3_23;
#[path = "query_group_limits.rs"]
mod query_group_limits;
#[path = "query_history.rs"]
mod query_history;
#[path = "query_scan_limit.rs"]
mod query_scan_limit;
#[path = "query_start.rs"]
mod query_start;
#[path = "quiet_trials.rs"]
mod quiet_trials;
#[path = "quoted_regex_columns.rs"]
mod quoted_regex_columns;
#[path = "range_string_bounds.rs"]
mod range_string_bounds;
#[path = "range_temp_view.rs"]
mod range_temp_view;
#[path = "range_tvf.rs"]
mod range_tvf;
#[path = "read_files_excel.rs"]
mod read_files_excel;
#[path = "read_only_use.rs"]
mod read_only_use;
#[path = "read_user_schema_goldens.rs"]
mod read_user_schema_goldens;
#[path = "reader_changes.rs"]
mod reader_changes;
#[path = "reader_table_options.rs"]
mod reader_table_options;
#[path = "recursion.rs"]
mod recursion;
#[path = "regexp_extract_all.rs"]
mod regexp_extract_all;
#[path = "relist.rs"]
mod relist;
#[path = "request_tags.rs"]
mod request_tags;
#[path = "resource_groups_file.rs"]
mod resource_groups_file;
#[path = "restrict.rs"]
mod restrict;
#[path = "result_cache_order.rs"]
mod result_cache_order;
#[path = "roles_matrix.rs"]
mod roles_matrix;
#[path = "row_policies.rs"]
mod row_policies;
#[path = "runtime.rs"]
mod runtime;
#[path = "runtime_cancel.rs"]
mod runtime_cancel;
#[path = "runtime_io.rs"]
mod runtime_io;
#[path = "runtime_memory.rs"]
mod runtime_memory;
#[path = "runtime_queries.rs"]
mod runtime_queries;
#[path = "scan_instances.rs"]
mod scan_instances;
#[path = "schema_of_json_input_type.rs"]
mod schema_of_json_input_type;
#[path = "schema_of_json_time.rs"]
mod schema_of_json_time;
#[path = "schema_of_xml_goldens.rs"]
mod schema_of_xml_goldens;
#[path = "scripting.rs"]
mod scripting;
#[path = "scripting_control.rs"]
mod scripting_control;
#[path = "scripting_goldens.rs"]
mod scripting_goldens;
#[path = "scripting_semantics.rs"]
mod scripting_semantics;
#[path = "sdk_using_goldens.rs"]
mod sdk_using_goldens;
#[path = "select_from_column.rs"]
mod select_from_column;
#[path = "sequence_goldens.rs"]
mod sequence_goldens;
#[path = "served_substitution.rs"]
mod served_substitution;
#[path = "server_egress.rs"]
mod server_egress;
#[path = "session.rs"]
mod session;
#[path = "session_hooks.rs"]
mod session_hooks;
#[path = "session_qualified_views.rs"]
mod session_qualified_views;
#[path = "session_time_zone.rs"]
mod session_time_zone;
#[path = "session_variables.rs"]
mod session_variables;
#[path = "set_redaction.rs"]
mod set_redaction;
#[path = "sharp_edge_goldens.rs"]
mod sharp_edge_goldens;
#[path = "short_circuit_operands.rs"]
mod short_circuit_operands;
#[path = "show_as_json.rs"]
mod show_as_json;
#[path = "show_create_external.rs"]
mod show_create_external;
#[path = "show_describe_function.rs"]
mod show_describe_function;
#[path = "show_table_extended_view.rs"]
mod show_table_extended_view;
#[path = "shuffle.rs"]
mod shuffle;
#[path = "single_file_write.rs"]
mod single_file_write;
#[path = "sort_parquet_limit.rs"]
mod sort_parquet_limit;
#[path = "spark43_checks.rs"]
mod spark43_checks;
#[path = "spark43_coverage.rs"]
mod spark43_coverage;
#[path = "spark43_fixes.rs"]
mod spark43_fixes;
#[path = "spark43_syntax.rs"]
mod spark43_syntax;
#[path = "spark_catalog.rs"]
mod spark_catalog;
#[path = "spark_catalog_ops.rs"]
mod spark_catalog_ops;
#[path = "spark_sink_log.rs"]
mod spark_sink_log;
#[path = "special_datetime_literals.rs"]
mod special_datetime_literals;
#[path = "spill.rs"]
mod spill;
#[path = "split_csv_order.rs"]
mod split_csv_order;
#[path = "sql_commands.rs"]
mod sql_commands;
#[path = "sql_function_lateral.rs"]
mod sql_function_lateral;
#[path = "sql_functions.rs"]
mod sql_functions;
#[path = "sql_over.rs"]
mod sql_over;
#[path = "sql_path.rs"]
mod sql_path;
#[path = "sql_query.rs"]
mod sql_query;
#[path = "statement_info.rs"]
mod statement_info;
#[path = "stream_join_temporal_goldens.rs"]
mod stream_join_temporal_goldens;
#[path = "streaming_support_table.rs"]
mod streaming_support_table;
#[path = "string_function_goldens.rs"]
mod string_function_goldens;
#[path = "struct_array_order_by.rs"]
mod struct_array_order_by;
#[path = "struct_functions.rs"]
mod struct_functions;
#[path = "subquery_domain.rs"]
mod subquery_domain;
#[path = "subquery_existence_exprs.rs"]
mod subquery_existence_exprs;
#[path = "subquery_grouped_having.rs"]
mod subquery_grouped_having;
#[path = "subquery_in_aggregate.rs"]
mod subquery_in_aggregate;
#[path = "subquery_in_join_condition.rs"]
mod subquery_in_join_condition;
#[path = "subquery_legacy_count.rs"]
mod subquery_legacy_count;
#[path = "subquery_nested_count_bug.rs"]
mod subquery_nested_count_bug;
#[path = "subquery_offset.rs"]
mod subquery_offset;
#[path = "subquery_outer_aggregates.rs"]
mod subquery_outer_aggregates;
#[path = "subquery_retro.rs"]
mod subquery_retro;
#[path = "subquery_self_join.rs"]
mod subquery_self_join;
#[path = "subquery_single_join.rs"]
mod subquery_single_join;
#[path = "subscripts.rs"]
mod subscripts;
#[path = "substring_in.rs"]
mod substring_in;
#[path = "sverify_probe_goldens.rs"]
mod sverify_probe_goldens;
#[path = "system_sessions.rs"]
mod system_sessions;
#[path = "system_streams.rs"]
mod system_streams;
#[path = "system_tables.rs"]
mod system_tables;
#[path = "table_commands.rs"]
mod table_commands;
#[path = "table_constraint_goldens.rs"]
mod table_constraint_goldens;
#[path = "table_functions.rs"]
mod table_functions;
#[path = "table_ref_options.rs"]
mod table_ref_options;
#[path = "tablesample.rs"]
mod tablesample;
#[path = "tablesample_goldens.rs"]
mod tablesample_goldens;
#[path = "temp_function_commands.rs"]
mod temp_function_commands;
#[path = "temp_object_names.rs"]
mod temp_object_names;
#[path = "temp_shadows_stored.rs"]
mod temp_shadows_stored;
#[path = "temp_view_binding.rs"]
mod temp_view_binding;
#[path = "temp_view_case.rs"]
mod temp_view_case;
#[path = "text_bool_options.rs"]
mod text_bool_options;
#[path = "text_charsets.rs"]
mod text_charsets;
#[path = "text_write_legacy.rs"]
mod text_write_legacy;
#[path = "time_arithmetic.rs"]
mod time_arithmetic;
#[path = "time_bucket.rs"]
mod time_bucket;
#[path = "time_cast_nested.rs"]
mod time_cast_nested;
#[path = "time_csv_xml.rs"]
mod time_csv_xml;
#[path = "time_date_format.rs"]
mod time_date_format;
#[path = "time_file_reads.rs"]
mod time_file_reads;
#[path = "time_file_scan.rs"]
mod time_file_scan;
#[path = "time_functions.rs"]
mod time_functions;
#[path = "time_gate_off.rs"]
mod time_gate_off;
#[path = "time_json.rs"]
mod time_json;
#[path = "time_only_timestamps.rs"]
mod time_only_timestamps;
#[path = "time_parser_exception.rs"]
mod time_parser_exception;
#[path = "time_precision.rs"]
mod time_precision;
#[path = "time_precision_goldens.rs"]
mod time_precision_goldens;
#[path = "time_window_oracle.rs"]
mod time_window_oracle;
#[path = "timestamp_ntz_cast_zone.rs"]
mod timestamp_ntz_cast_zone;
#[path = "timestamp_ntz_default.rs"]
mod timestamp_ntz_default;
#[path = "to_char_datetime.rs"]
mod to_char_datetime;
#[path = "to_json_options.rs"]
mod to_json_options;
#[path = "to_json_pretty.rs"]
mod to_json_pretty;
#[path = "top_k_by_window.rs"]
mod top_k_by_window;
#[path = "tpch_q1.rs"]
mod tpch_q1;
#[path = "tracing_spans.rs"]
mod tracing_spans;
#[path = "try_variant_names.rs"]
mod try_variant_names;
#[path = "tuples_and_int_binary.rs"]
mod tuples_and_int_binary;
#[path = "udaf.rs"]
mod udaf;
#[path = "udf.rs"]
mod udf;
#[path = "udt_columns.rs"]
mod udt_columns;
#[path = "undrop.rs"]
mod undrop;
#[path = "union_cast_nullability.rs"]
mod union_cast_nullability;
#[path = "union_join_order.rs"]
mod union_join_order;
#[path = "union_partition_ids.rs"]
mod union_partition_ids;
#[path = "unix_parts_ntz.rs"]
mod unix_parts_ntz;
#[path = "unnest_from.rs"]
mod unnest_from;
#[path = "url_csv_functions.rs"]
mod url_csv_functions;
#[path = "usage.rs"]
mod usage;
#[path = "using_hidden.rs"]
mod using_hidden;
#[path = "using_hidden_columns.rs"]
mod using_hidden_columns;
#[path = "v35_percentile_grammar.rs"]
mod v35_percentile_grammar;
#[path = "variable_substitution_spark.rs"]
mod variable_substitution_spark;
#[path = "variant_casts.rs"]
mod variant_casts;
#[path = "variant_edit_named.rs"]
mod variant_edit_named;
#[path = "variant_error_timing.rs"]
mod variant_error_timing;
#[path = "variant_get_names.rs"]
mod variant_get_names;
#[path = "variant_parquet.rs"]
mod variant_parquet;
#[expect(clippy::unwrap_used, reason = "test code")]
#[path = "variant_pruning.rs"]
mod variant_pruning;
#[path = "vector_alloc.rs"]
mod vector_alloc;
#[path = "vector_carrier.rs"]
mod vector_carrier;
#[path = "vector_goldens.rs"]
mod vector_goldens;
#[path = "vector_profile.rs"]
mod vector_profile;
#[path = "vector_topk.rs"]
mod vector_topk;
#[path = "views_alter.rs"]
mod views_alter;
#[path = "views_schema_binding.rs"]
mod views_schema_binding;
#[path = "warehouse_restart.rs"]
mod warehouse_restart;
#[path = "wasm_functions_off.rs"]
mod wasm_functions_off;
#[path = "width_bucket.rs"]
mod width_bucket;
#[path = "window_agg_order_by.rs"]
mod window_agg_order_by;
#[path = "window_any_value_strings.rs"]
mod window_any_value_strings;
#[path = "window_goldens.rs"]
mod window_goldens;
#[path = "window_grouping.rs"]
mod window_grouping;
#[path = "window_in_clauses.rs"]
mod window_in_clauses;
#[path = "window_range.rs"]
mod window_range;
#[path = "window_range_interval_keys.rs"]
mod window_range_interval_keys;
#[path = "window_range_month_goldens.rs"]
mod window_range_month_goldens;
#[path = "with_metadata.rs"]
mod with_metadata;
#[path = "write_modes_oracle.rs"]
mod write_modes_oracle;
#[path = "write_semantics_oracle.rs"]
mod write_semantics_oracle;
#[path = "write_under_file.rs"]
mod write_under_file;
#[path = "xml_functions.rs"]
mod xml_functions;
#[path = "xml_source_goldens.rs"]
mod xml_source_goldens;
#[path = "xml_source_sql.rs"]
mod xml_source_sql;

#[path = "distinct_map_order.rs"]
mod distinct_map_order;
#[path = "random_names_and_lengths.rs"]
mod random_names_and_lengths;
#[path = "schema_of_xml_time.rs"]
mod schema_of_xml_time;
#[path = "sort_ordinals_and_frames.rs"]
mod sort_ordinals_and_frames;

/// `autotests = false` means a new `tests/*.rs` file is silently never built: fail until it is listed
/// above (or given its own `[[test]]` entry in `Cargo.toml`, as the feature-gated ones are).
#[test]
fn every_test_file_is_listed() {
    let dir = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests");
    let this = std::fs::read_to_string(dir.join("it.rs")).expect("tests/it.rs");
    let manifest = std::fs::read_to_string(dir.join("../Cargo.toml")).expect("Cargo.toml");
    let mut unlisted = Vec::new();
    for entry in std::fs::read_dir(&dir).expect("tests dir") {
        let name = entry
            .expect("entry")
            .file_name()
            .to_string_lossy()
            .into_owned();
        let Some(stem) = name.strip_suffix(".rs") else {
            continue;
        };
        if stem == "it" {
            continue;
        }
        // A whole, uncommented line: a `//` line or a `name =` of another table does not count.
        let path_line = format!("#[path = \"{name}\"]");
        let in_it = this.lines().any(|l| l.trim() == path_line);
        let name_line = format!("name = \"{stem}\"");
        let own_target = manifest.lines().any(|l| l.trim() == name_line);
        if !in_it && !own_target {
            unlisted.push(name);
        }
    }
    assert!(
        unlisted.is_empty(),
        "test files never built (add `#[path = \"<file>\"] mod <name>;` to tests/it.rs): {unlisted:?}"
    );
}
