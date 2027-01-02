# Structured Streaming: settings and error conditions

This page lists every `spark.sql.streaming.*` setting and every streaming error condition of the supported Spark versions, and what Krishiv does with each.
The `streaming_support_table` test of `krishiv-session` checks it against the vendored Spark files.

## Settings

- **honoured**: Krishiv acts on the value or records it, and `SET` gives no warning.
- **no effect**: the value is stored and read back, changes nothing, and warns once.
- **`true` refused**: the value is stored and read back, and warns once. With `true`, a streaming query does not start: it fails with `KRISHIV_UNSUPPORTED_FEATURE`.
- **refused**: the setting is static in Spark, so `SET` fails with `CANNOT_MODIFY_STATIC_CONFIG`.

16 honoured, 82 with no effect, 2 with `true` refused, 5 refused.

| Setting | Default | Spark | Result |
|---|---|---|---|
| `spark.sql.streaming.aggregation.stateFormatVersion` | `2` | 3.5-4.3 | no effect |
| `spark.sql.streaming.asyncLogPurge.enabled` | `true` | 3.5-4.3 | no effect |
| `spark.sql.streaming.checkUnfinishedRepartitionOnRestart` | `true` | 4.2-4.3 | no effect |
| `spark.sql.streaming.checkpoint.escapedPathCheck.enabled` | `true` | 3.5-4.3 | no effect |
| `spark.sql.streaming.checkpoint.fileChecksum.enabled` | `true` | 4.1-4.3 | no effect |
| `spark.sql.streaming.checkpoint.fileChecksum.skipCreationIfFileMissingChecksum` | `true` | 4.1-4.3 | no effect |
| `spark.sql.streaming.checkpoint.renamedFileCheck.enabled` | `false` | 3.5-4.3 | no effect |
| `spark.sql.streaming.checkpoint.verifyMetadataExists.enabled` | `true` | 4.2-4.3 | no effect |
| `spark.sql.streaming.checkpointLocation` | none | 3.5-4.3 | honoured |
| `spark.sql.streaming.commitProtocolClass` | `org.apache.spark.sql.execution.streaming.ManifestFileCommitProtocol` | 3.5-4.3 | no effect |
| `spark.sql.streaming.continuous.epochBacklogQueueSize` | `10000` | 3.5-4.3 | no effect |
| `spark.sql.streaming.continuous.executorPollIntervalMs` | `100ms` | 3.5-4.3 | no effect |
| `spark.sql.streaming.continuous.executorQueueSize` | `1024` | 3.5-4.3 | no effect |
| `spark.sql.streaming.disabledV2MicroBatchReaders` | empty | 3.5-4.3 | no effect |
| `spark.sql.streaming.disabledV2Writers` | empty | 3.5-4.3 | no effect |
| `spark.sql.streaming.fileSink.log.cleanupDelay` | `600000ms` | 3.5-4.3 | no effect |
| `spark.sql.streaming.fileSink.log.compactInterval` | `10` | 3.5-4.3 | no effect |
| `spark.sql.streaming.fileSink.log.deletion` | `true` | 3.5-4.3 | no effect |
| `spark.sql.streaming.fileSource.cleaner.numThreads` | `1` | 3.5-4.3 | no effect |
| `spark.sql.streaming.fileSource.log.cleanupDelay` | `600000ms` | 3.5-4.3 | no effect |
| `spark.sql.streaming.fileSource.log.compactInterval` | `10` | 3.5-4.3 | no effect |
| `spark.sql.streaming.fileSource.log.deletion` | `true` | 3.5-4.3 | no effect |
| `spark.sql.streaming.fileSource.schema.forceNullable` | `true` | 3.5-4.3 | no effect |
| `spark.sql.streaming.fileStreamSink.ignoreMetadata` | `false` | 3.5-4.3 | no effect |
| `spark.sql.streaming.flatMapGroupsWithState.skipEmittingInitialStateKeys` | `false` | 4.0-4.3 | no effect |
| `spark.sql.streaming.flatMapGroupsWithState.stateFormatVersion` | `2` | 3.5-4.3 | no effect |
| `spark.sql.streaming.forceDeleteTempCheckpointLocation` | `false` | 3.5-4.3 | honoured |
| `spark.sql.streaming.internal.stateStore.partitions` | none | 4.1-4.3 | no effect |
| `spark.sql.streaming.join.stateFormatV4.enabled` | `false` | 4.2 | no effect |
| `spark.sql.streaming.join.stateFormatVersion` | `2` | 3.5-4.3 | no effect |
| `spark.sql.streaming.kafka.useDeprecatedOffsetFetching` | `false` | 3.5-4.3 | no effect |
| `spark.sql.streaming.maxBatchesToRetainInMemory` | `2` | 3.5-4.3 | no effect |
| `spark.sql.streaming.metadataCache.enabled` | `true` | 3.5-4.3 | no effect |
| `spark.sql.streaming.metricsEnabled` | `false` | 3.5-4.3 | no effect |
| `spark.sql.streaming.minBatchesToRetain` | `100` | 3.5-4.3 | honoured |
| `spark.sql.streaming.multipleWatermarkPolicy` | `min` | 3.5-4.3 | honoured |
| `spark.sql.streaming.noDataMicroBatches.enabled` | `true` | 3.5-4.3 | honoured |
| `spark.sql.streaming.noDataProgressEventInterval` | `10000ms` | 3.5-4.3 | honoured |
| `spark.sql.streaming.numRecentProgressUpdates` | `100` | 3.5-4.3 | honoured |
| `spark.sql.streaming.offsetLog.formatVersion` | `1` | 4.2-4.3 | no effect |
| `spark.sql.streaming.optimizeOneRowPlan.enabled` | `false` | 3.5-4.3 | no effect |
| `spark.sql.streaming.pollingDelay` | `10ms` | 3.5-4.3 | honoured |
| `spark.sql.streaming.queryEvolution.enableSinkEvolution` | `false` | 4.2-4.3 | `true` refused |
| `spark.sql.streaming.queryEvolution.enableSourceEvolution` | `false` | 4.2-4.3 | `true` refused |
| `spark.sql.streaming.ratioExtraSpaceAllowedInCheckpoint` | `0.3` | 4.0-4.3 | no effect |
| `spark.sql.streaming.realTimeMode.allowlistCheck` | `true` | 4.1-4.3 | no effect |
| `spark.sql.streaming.realTimeMode.asyncProgressTrackingByDefault.enabled` | `true` | 4.3 | no effect |
| `spark.sql.streaming.realTimeMode.dangerouslyAllowCheckpointV1.enabled` | `false` | 4.3 | no effect |
| `spark.sql.streaming.realTimeMode.minBatchDuration` | `5000ms` | 4.1-4.3 | honoured |
| `spark.sql.streaming.realTimeMode.transformWithState.ttlEvictionIntervalMs` | `1000` | 4.3 | no effect |
| `spark.sql.streaming.schemaInference` | `false` | 3.5-4.3 | honoured |
| `spark.sql.streaming.sessionWindow.merge.sessions.in.local.partition` | `false` | 3.5-4.3 | no effect |
| `spark.sql.streaming.sessionWindow.stateFormatVersion` | `1` | 3.5-4.3 | no effect |
| `spark.sql.streaming.stateStore.autoSnapshotRepair.enabled` | `true` | 4.2-4.3 | no effect |
| `spark.sql.streaming.stateStore.autoSnapshotRepair.maxChangeFileReplay` | `500` | 4.2-4.3 | no effect |
| `spark.sql.streaming.stateStore.autoSnapshotRepair.numFailuresBeforeActivating` | `1` | 4.2-4.3 | no effect |
| `spark.sql.streaming.stateStore.checkpointFormatVersion` | `1` | 4.0-4.3 | no effect |
| `spark.sql.streaming.stateStore.commitValidation.enabled` | `true` | 4.1-4.3 | no effect |
| `spark.sql.streaming.stateStore.compression.codec` | `lz4` | 3.5-4.3 | no effect |
| `spark.sql.streaming.stateStore.coordinatorReportSnapshotUploadLag` | `true` | 4.1-4.3 | no effect |
| `spark.sql.streaming.stateStore.encodingFormat` | `unsaferow` | 4.0-4.3 | honoured |
| `spark.sql.streaming.stateStore.fileChecksumThreadPoolSize` | `4` | 4.2-4.3 | no effect |
| `spark.sql.streaming.stateStore.forceSnapshotUploadOnLag` | `true` | 4.2-4.3 | no effect |
| `spark.sql.streaming.stateStore.formatValidation.enabled` | `true` | 3.5-4.3 | no effect |
| `spark.sql.streaming.stateStore.maintenanceForceShutdownTimeout` | `60000ms` | 4.2-4.3 | no effect |
| `spark.sql.streaming.stateStore.maintenanceInterval` | `60000ms` | 3.5-4.3 | no effect |
| `spark.sql.streaming.stateStore.maintenanceProcessingTimeout` | `30000ms` | 4.1-4.3 | no effect |
| `spark.sql.streaming.stateStore.maintenanceShutdownTimeout` | `300000ms` | 4.1-4.3 | no effect |
| `spark.sql.streaming.stateStore.maxLaggingStoresToReport` | `5` | 4.1-4.3 | no effect |
| `spark.sql.streaming.stateStore.maxNumStateSchemaFiles` | `128` | 4.0-4.3 | no effect |
| `spark.sql.streaming.stateStore.maxVersionsToDeletePerMaintenance` | `-1` | 4.1-4.3 | no effect |
| `spark.sql.streaming.stateStore.minDeltasForSnapshot` | `10` | 3.5-4.3 | no effect |
| `spark.sql.streaming.stateStore.multiplierForMinTimeDiffToLog` | `10` | 4.1-4.3 | no effect |
| `spark.sql.streaming.stateStore.multiplierForMinVersionDiffToLog` | `5` | 4.1-4.3 | no effect |
| `spark.sql.streaming.stateStore.numStateStoreInstanceMetricsToReport` | `5` | 4.1-4.3 | no effect |
| `spark.sql.streaming.stateStore.numStateStoreMaintenanceThreads` | `3` | 4.0-4.3 | no effect |
| `spark.sql.streaming.stateStore.providerClass` | `org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider` | 3.5-4.3 | no effect |
| `spark.sql.streaming.stateStore.rocksdb.formatVersion` | `5` | 3.5-4.3 | no effect |
| `spark.sql.streaming.stateStore.rocksdb.mergeOperatorVersion` | `2` | 4.2-4.3 | no effect |
| `spark.sql.streaming.stateStore.rowChecksum.enabled` | `false` | 4.2-4.3 | no effect |
| `spark.sql.streaming.stateStore.rowChecksum.readVerificationRatio` | `0` | 4.2-4.3 | no effect |
| `spark.sql.streaming.stateStore.skipNullsForStreamStreamJoins.enabled` | `false` | 3.5-4.3 | no effect |
| `spark.sql.streaming.stateStore.snapshotLagReportInterval` | `300000ms` | 4.1-4.3 | no effect |
| `spark.sql.streaming.stateStore.snapshotToCleanupThreadRatio` | `0.5` | 4.3 | no effect |
| `spark.sql.streaming.stateStore.stateSchemaCheck` | `true` | 3.5-4.3 | no effect |
| `spark.sql.streaming.stateStore.unloadOnCommit` | `false` | 4.1-4.3 | no effect |
| `spark.sql.streaming.stateStore.valueStateSchemaEvolutionThreshold` | `16` | 4.0-4.3 | no effect |
| `spark.sql.streaming.statefulOperator.allowMultiple` | `true` | 3.5-4.3 | no effect |
| `spark.sql.streaming.statefulOperator.alwaysNullableOutput.enabled` | `true` | 4.3 | no effect |
| `spark.sql.streaming.statefulOperator.checkCorrectness.enabled` | `true` | 3.5-4.3 | honoured |
| `spark.sql.streaming.statefulOperator.incrementalCleanupFactor` | `0` | 4.3 | no effect |
| `spark.sql.streaming.statefulOperator.useStrictDistribution` | `true` | 3.5-4.3 | no effect |
| `spark.sql.streaming.stopActiveRunOnRestart` | `true` | 3.5-4.3 | honoured |
| `spark.sql.streaming.stopTimeout` | `0ms` | 3.5-4.3 | honoured |
| `spark.sql.streaming.streamingQueryListeners` | none | 3.5-4.3 | refused |
| `spark.sql.streaming.transformWithState.stateSchemaVersion` | `3` | 4.0-4.3 | no effect |
| `spark.sql.streaming.triggerAvailableNowWrapper.enabled` | `false` | 4.0-4.3 | honoured |
| `spark.sql.streaming.ui.enabled` | `true` | 3.5-4.3 | refused |
| `spark.sql.streaming.ui.enabledCustomMetricList` | empty | 3.5-4.3 | refused |
| `spark.sql.streaming.ui.retainedProgressUpdates` | `100` | 3.5-4.3 | refused |
| `spark.sql.streaming.ui.retainedQueries` | `100` | 3.5-4.3 | refused |
| `spark.sql.streaming.unsupportedOperationCheck` | `true` | 3.5-4.3 | honoured |
| `spark.sql.streaming.useStreamlineAggregator` | `false` | 4.3 | no effect |
| `spark.sql.streaming.validateEventTimeWatermarkColumn` | `true` | 4.2-4.3 | no effect |
| `spark.sql.streaming.verifyCheckpointDirectoryEmptyOnStart` | `true` | 4.1-4.3 | no effect |

## Source options, sinks and testing tools

- File source `maxCachedFiles` and `discardCachedInputRatio`: the values are checked as Spark 4 checks them
  (also under Spark 3.5, which does not know the options). They change nothing: Krishiv lists the input for every
  batch and keeps no cache of unread files.
- The `rate`, `rate-micro-batch` and `socket` sources are each read by one task. `numPartitions` divides the rows of the
  rate sources into units as in Spark, but these are read one after the other: a larger number does not make the source
  faster, and a `foreach` writer gets every row in partition 0. Spark reads each partition in a task of its own.
- The `noop` sink runs.
- `TwsTester` (`pyspark.sql.streaming.tws_tester`) is not provided. `transformWithState` of a batch or
  streaming query and `applyInPandasWithState` of a streaming query run in an embedded session and, for a PySpark
  client, on a Krishiv server.

## Restarting from a checkpoint

### Pinned settings

A new checkpoint records these settings, and on a restart the recorded value replaces the session's
(`OffsetSeq.scala`). Krishiv does not read Spark's checkpoints. For a key that its own checkpoint does
not hold, it uses the session's value; the last column is what Spark uses then.

| Setting | Pinned on | Spark, when the checkpoint lacks it |
|---|---|---|
| `spark.sql.dropDuplicates.deterministicKeyOrder.enabled` | 4.3 | `false` |
| `spark.sql.function.protobufExtensions.enabled` | 4.2-4.3 | `false` |
| `spark.sql.optimizer.pruneFiltersCanPruneStreamingSubplan` | 3.5-4.3 | `true` |
| `spark.sql.shuffle.partitions` | 3.5-4.3 | the session's |
| `spark.sql.streaming.aggregation.stateFormatVersion` | 3.5-4.3 | the oldest format |
| `spark.sql.streaming.flatMapGroupsWithState.stateFormatVersion` | 3.5-4.3 | the oldest format |
| `spark.sql.streaming.join.stateFormatVersion` | 3.5-4.3 | the oldest format |
| `spark.sql.streaming.multipleWatermarkPolicy` | 3.5-4.3 | `min` |
| `spark.sql.streaming.queryEvolution.enableSourceEvolution` | 4.2-4.3 | `false` |
| `spark.sql.streaming.stateStore.compression.codec` | 3.5-4.3 | `lz4` |
| `spark.sql.streaming.stateStore.encodingFormat` | 4.0-4.3 | `unsaferow` |
| `spark.sql.streaming.stateStore.providerClass` | 3.5-4.3 | the session's |
| `spark.sql.streaming.stateStore.rocksdb.formatVersion` | 3.5-4.3 | the session's |
| `spark.sql.streaming.stateStore.rocksdb.mergeOperatorVersion` | 4.2-4.3 | `1` |
| `spark.sql.streaming.stateStore.rowChecksum.enabled` | 4.2-4.3 | `false` |
| `spark.sql.streaming.statefulOperator.alwaysNullableOutput.enabled` | 4.3 | `false` |
| `spark.sql.streaming.statefulOperator.useStrictDistribution` | 3.5-4.3 | `false` |

### Changes to a query

The changes that Spark's guide names under "Recovery Semantics after Changes in a Streaming Query".
Aggregations and deduplications keep state, and the operator and schema checks below apply to it. A
checkpoint that holds state is refused for a query that keeps none.

| Change between restarts | Spark's guide | Krishiv | Test |
|---|---|---|---|
| Number of input sources (without source names) | not allowed | refused at the start | `source_ids/tests.rs::unnamed_sources_need_the_records_count` |
| Type of an input source | not allowed | refused from `rate` to `rate-micro-batch` and back; other pairs are not checked: the checkpoint does not record the type | `krishiv-session/tests/streaming_queries.rs::a_restart_refuses_the_offsets_of_the_other_rate_source` |
| Source rate limits | allowed | allowed: the next batch planned after the start uses the new limit | `krishiv-session/tests/streaming_queries.rs::a_restart_takes_another_rate_limit` |
| Subscribed topics or files | generally not allowed | Kafka: an added topic is read from its earliest offset, and one that is not 0 is data loss; a removed topic is data loss too (`KAFKA_DATA_LOSS`); files: not checked | `krishiv-connectors-kafka/tests/source.rs::a_restart_with_other_topics_reads_new_ones_and_refuses_to_drop_one` |
| Type of the output sink | some pairs allowed | not checked: the new sink gets the batches that are not committed yet. The memory sink refuses a used checkpoint outside complete mode (`_LEGACY_ERROR_TEMP_1299`) | `krishiv-session/tests/streaming_queries.rs::a_restart_takes_another_sink` |
| Sink options: output directory, topic, `foreach` code | directory not allowed, others allowed | not checked | |
| Filters and map-like operations | allowed | allowed: they keep no state | `krishiv-session/tests/streaming_queries.rs::a_restart_takes_another_filter` |
| Projection with another output schema | allowed if the sink accepts it | not checked: the sink gets the new schema | `krishiv-session/tests/streaming_queries.rs::a_restart_takes_a_projection_with_another_schema` |
| A stateful operator added, removed or of another kind | not allowed | refused: `STREAMING_STATEFUL_OPERATOR_NOT_MATCH_IN_STATE_METADATA` | `plan_check/tests.rs::spark_api_restarts_match_spark_4_2_0` |
| Number or types of grouping, aggregate, deduplication or join columns | not allowed | refused: `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE` or `STATE_STORE_VALUE_SCHEMA_NOT_COMPATIBLE` | `plan_check/tests.rs::spark_api_restarts_match_spark_4_2_0` |
| Input values or code of `transformWithState` and `applyInPandasWithState` | not named | allowed: the query goes on with its state. With `krishiv.stream.restore.onDefinitionChange=error`, other input values are refused (`STREAMING_STATEFUL_OPERATOR_NOT_MATCH_IN_STATE_METADATA`); other code is not noticed | `krishiv-udf-pool/tests/stateful_goldens.rs::a_restart_takes_other_values_and_refuses_another_key_type` |
| Time mode, output mode or a state variable's kind or type of `transformWithState` | not named | refused: `STATE_STORE_INVALID_CONFIG_AFTER_RESTART`, `STATE_STORE_INVALID_VARIABLE_TYPE_CHANGE`, or the key or value schema condition above | `krishiv-stream/src/stateful/tests.rs::a_restart_refuses_another_time_or_output_mode` |
| Join type or condition, with the same state schema | not allowed or not defined | no checkpoint holds the state of a join: a join of two streams does not start | `krishiv-session/tests/streaming_queries.rs::a_join_of_two_streams_does_not_start` |

## Error conditions

- **raised**: some Krishiv code raises it.
- **never raised**: nothing in Krishiv raises it yet.
- **not applicable**: the condition belongs to a part of Spark that Krishiv does not have; the reason is given.

35 raised, 130 never raised, 18 not applicable.

| Condition | Spark | Result | Reason |
|---|---|---|---|
| `APPEND_ONCE_FROM_BATCH_QUERY` | 4.2.1, 4.3.0 | never raised |  |
| `CALL_ON_STREAMING_DATASET_UNSUPPORTED` | 4.2.1, 4.3.0 | raised |  |
| `CANNOT_ASSIGN_EVENT_TIME_COLUMN_WITHOUT_WATERMARK` | 4.2.1, 4.3.0 | never raised |  |
| `CANNOT_LOAD_CHECKPOINT_FILE_MANAGER.ERROR_LOADING_CLASS` | 4.2.1, 4.3.0 | never raised |  |
| `CANNOT_LOAD_CHECKPOINT_FILE_MANAGER.UNCATEGORIZED` | 4.2.1, 4.3.0 | never raised |  |
| `CANNOT_LOAD_STATE_STORE.AUTO_SNAPSHOT_REPAIR_FAILED` | 4.2.1, 4.3.0 | not applicable | Spark's snapshot and delta files |
| `CANNOT_LOAD_STATE_STORE.CANNOT_FIND_BASE_SNAPSHOT_CHECKPOINT` | 4.2.1, 4.3.0 | never raised |  |
| `CANNOT_LOAD_STATE_STORE.CANNOT_READ_CHECKPOINT` | 4.2.1, 4.3.0 | not applicable | Spark's RocksDB store |
| `CANNOT_LOAD_STATE_STORE.CANNOT_READ_DELTA_FILE_KEY_SIZE` | 4.2.1, 4.3.0 | not applicable | Spark's snapshot and delta files |
| `CANNOT_LOAD_STATE_STORE.CANNOT_READ_DELTA_FILE_NOT_EXISTS` | 4.2.1, 4.3.0 | not applicable | Spark's snapshot and delta files |
| `CANNOT_LOAD_STATE_STORE.CANNOT_READ_MISSING_SNAPSHOT_FILE` | 4.2.1, 4.3.0 | not applicable | Spark's snapshot and delta files |
| `CANNOT_LOAD_STATE_STORE.CANNOT_READ_SNAPSHOT_FILE_KEY_SIZE` | 4.2.1, 4.3.0 | not applicable | Spark's snapshot and delta files |
| `CANNOT_LOAD_STATE_STORE.CANNOT_READ_SNAPSHOT_FILE_VALUE_SIZE` | 4.2.1, 4.3.0 | not applicable | Spark's snapshot and delta files |
| `CANNOT_LOAD_STATE_STORE.CANNOT_READ_STREAMING_STATE_FILE` | 4.2.1, 4.3.0 | never raised |  |
| `CANNOT_LOAD_STATE_STORE.FAILED_TO_GET_CHANGELOG_WRITER` | 4.2.1, 4.3.0 | not applicable | Spark's RocksDB store |
| `CANNOT_LOAD_STATE_STORE.HDFS_STORE_PROVIDER_OUT_OF_MEMORY` | 4.2.1, 4.3.0 | not applicable | Spark's snapshot and delta files |
| `CANNOT_LOAD_STATE_STORE.INVALID_CHANGE_LOG_READER_VERSION` | 4.2.1, 4.3.0 | not applicable | Spark's RocksDB store |
| `CANNOT_LOAD_STATE_STORE.INVALID_CHANGE_LOG_WRITER_VERSION` | 4.2.1, 4.3.0 | not applicable | Spark's RocksDB store |
| `CANNOT_LOAD_STATE_STORE.INVALID_CHECKPOINT_LINEAGE` | 4.2.1, 4.3.0 | never raised |  |
| `CANNOT_LOAD_STATE_STORE.KEY_ROW_FORMAT_VALIDATION_FAILURE` | 4.2.1, 4.3.0 | not applicable | Spark's `UnsafeRow` state encoding |
| `CANNOT_LOAD_STATE_STORE.ROCKSDB_STORE_PROVIDER_OUT_OF_MEMORY` | 4.2.1, 4.3.0 | not applicable | Spark's RocksDB store |
| `CANNOT_LOAD_STATE_STORE.SNAPSHOT_PARTITION_ID_NOT_FOUND` | 4.2.1, 4.3.0 | never raised |  |
| `CANNOT_LOAD_STATE_STORE.UNCATEGORIZED` | 4.2.1, 4.3.0 | raised |  |
| `CANNOT_LOAD_STATE_STORE.UNEXPECTED_FILE_SIZE` | 4.2.1, 4.3.0 | never raised |  |
| `CANNOT_LOAD_STATE_STORE.UNEXPECTED_VERSION` | 4.2.1, 4.3.0 | raised |  |
| `CANNOT_LOAD_STATE_STORE.UNRELEASED_THREAD_ERROR` | 4.2.1, 4.3.0 | not applicable | Spark's RocksDB store |
| `CANNOT_LOAD_STATE_STORE.VALUE_ROW_FORMAT_VALIDATION_FAILURE` | 4.2.1, 4.3.0 | not applicable | Spark's `UnsafeRow` state encoding |
| `CANNOT_USE_MULTI_ALIASES_IN_WATERMARK_CLAUSE` | 4.2.1, 4.3.0 | never raised |  |
| `CANNOT_WRITE_STATE_STORE.CANNOT_COMMIT` | 4.2.1, 4.3.0 | raised |  |
| `CHECKPOINT_FILE_CHECKSUM_VERIFICATION_FAILED` | 4.2.1, 4.3.0 | never raised |  |
| `CONCURRENT_STREAM_LOG_UPDATE` | 4.2.1, 4.3.0 | raised |  |
| `CONNECT_INVALID_PLAN.MULTIPLE_PATHS_NOT_SUPPORTED_FOR_STREAMING_SOURCE` | 4.2.1, 4.3.0 | never raised |  |
| `CONNECT_INVALID_PLAN.STREAMING_QUERY_NOT_FOUND` | 4.2.1, 4.3.0 | raised |  |
| `CONNECT_INVALID_PLAN.STREAMING_QUERY_RUN_ID_MISMATCH` | 4.2.1, 4.3.0 | raised |  |
| `DATA_SOURCE_MICRO_BATCH_SCAN_NOT_SUPPORTED` | 4.2.1, 4.3.0 | never raised |  |
| `DATA_SOURCE_STREAMING_WRITE_BUILD_NOT_SUPPORTED` | 4.2.1, 4.3.0 | never raised |  |
| `DATA_SOURCE_STREAMING_WRITE_NOT_SUPPORTED` | 4.2.1, 4.3.0 | never raised |  |
| `EMITTING_ROWS_OLDER_THAN_WATERMARK_NOT_ALLOWED` | 4.2.1, 4.3.0 | never raised |  |
| `EVENT_TIME_IS_NOT_ON_TIMESTAMP_TYPE` | 4.2.1, 4.3.0 | raised |  |
| `EVENT_TIME_MUST_BE_TOP_LEVEL_COLUMN` | 4.2.1, 4.3.0 | raised |  |
| `FLATMAPGROUPSWITHSTATE_USER_FUNCTION_ERROR` | 4.2.1, 4.3.0 | never raised |  |
| `ILLEGAL_STATE_STORE_VALUE.EMPTY_LIST_VALUE` | 4.2.1, 4.3.0 | raised |  |
| `ILLEGAL_STATE_STORE_VALUE.NULL_VALUE` | 4.2.1, 4.3.0 | never raised |  |
| `INCOMPATIBLE_STREAMING_VIEW_READ` | 4.2.1, 4.3.0 | never raised |  |
| `INVALID_FLOW_QUERY_TYPE.BATCH_RELATION_FOR_STREAMING_TABLE` | 4.2.1, 4.3.0 | never raised |  |
| `INVALID_FLOW_QUERY_TYPE.STREAMING_RELATION_FOR_MATERIALIZED_VIEW` | 4.2.1, 4.3.0 | never raised |  |
| `INVALID_FLOW_QUERY_TYPE.STREAMING_RELATION_FOR_ONCE_FLOW` | 4.2.1, 4.3.0 | never raised |  |
| `INVALID_FLOW_QUERY_TYPE.STREAMING_RELATION_FOR_PERSISTED_VIEW` | 4.2.1, 4.3.0 | never raised |  |
| `INVALID_LOG_VERSION.EXACT_MATCH_VERSION` | 4.2.1, 4.3.0 | never raised |  |
| `INVALID_LOG_VERSION.MAX_SUPPORTED_VERSION` | 4.2.1, 4.3.0 | raised |  |
| `INVALID_PARAMETER_VALUE.STREAMING_LISTENER_COMMAND_MISSING` | 4.2.1, 4.3.0 | never raised |  |
| `INVALID_STREAMING_REAL_TIME_MODE_TRIGGER_INTERVAL` | 4.2.1, 4.3.0 | raised |  |
| `INVALID_SUBQUERY_EXPRESSION.STREAMING_QUERY` | 4.2.1, 4.3.0 | raised |  |
| `MALFORMED_STATE_IN_RATE_PER_MICRO_BATCH_SOURCE.INVALID_OFFSET` | 4.2.1, 4.3.0 | never raised |  |
| `MALFORMED_STATE_IN_RATE_PER_MICRO_BATCH_SOURCE.INVALID_TIMESTAMP` | 4.2.1, 4.3.0 | never raised |  |
| `MULTIPLE_EVENT_TIME_COLUMNS` | 4.3.0 | never raised |  |
| `NEAREST_BY_JOIN.STREAMING_NOT_SUPPORTED` | 4.2.1, 4.3.0 | never raised |  |
| `NESTED_SEQUENTIAL_STREAMING_UNION` | 4.2.1, 4.3.0 | never raised |  |
| `NON_TIME_WINDOW_NOT_SUPPORTED_IN_STREAMING` | 4.2.1, 4.3.0 | raised |  |
| `NOT_STREAMING_DATASET` | 4.2.1, 4.3.0 | never raised |  |
| `PYTHON_STREAMING_DATA_SOURCE_RUNTIME_ERROR` | 4.2.1, 4.3.0 | raised |  |
| `REQUIRES_EXPLICIT_NAME_IN_WATERMARK_CLAUSE` | 4.2.1, 4.3.0 | never raised |  |
| `SPARK_CONNECT_ILLEGAL_STATE.STREAMING_QUERY_UNEXPECTED_RETURN_VALUE` | 4.2.1, 4.3.0 | never raised |  |
| `SPARK_CONNECT_ILLEGAL_STATE.STREAM_LIFECYCLE_ALREADY_COMPLETED` | 4.2.1, 4.3.0 | never raised |  |
| `SPARK_CONNECT_ILLEGAL_STATE.STREAM_LIFECYCLE_EVENT_SEND_AFTER_SHUTDOWN` | 4.2.1, 4.3.0 | never raised |  |
| `STATEFUL_CHILDREN_NOT_SUPPORTED_IN_SEQUENTIAL_STREAMING_UNION` | 4.2.1, 4.3.0 | never raised |  |
| `STATEFUL_PROCESSOR_CANNOT_PERFORM_OPERATION_WITH_INVALID_HANDLE_STATE` | 4.2.1, 4.3.0 | raised |  |
| `STATEFUL_PROCESSOR_CANNOT_PERFORM_OPERATION_WITH_INVALID_TIME_MODE` | 4.2.1, 4.3.0 | raised |  |
| `STATEFUL_PROCESSOR_DUPLICATE_STATE_VARIABLE_DEFINED` | 4.2.1, 4.3.0 | raised |  |
| `STATEFUL_PROCESSOR_INCORRECT_TIME_MODE_TO_ASSIGN_TTL` | 4.2.1, 4.3.0 | raised |  |
| `STATEFUL_PROCESSOR_TTL_DURATION_MUST_BE_POSITIVE` | 4.2.1, 4.3.0 | raised |  |
| `STATEFUL_PROCESSOR_UNKNOWN_TIME_MODE` | 4.2.1, 4.3.0 | raised |  |
| `STATE_REPARTITION_INVALID_CHECKPOINT.LAST_BATCH_ABANDONED_REPARTITION` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_REPARTITION_INVALID_CHECKPOINT.LAST_BATCH_FAILED` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_REPARTITION_INVALID_CHECKPOINT.MISSING_OFFSET_SEQ_METADATA` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_REPARTITION_INVALID_CHECKPOINT.NO_BATCH_FOUND` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_REPARTITION_INVALID_CHECKPOINT.NO_COMMITTED_BATCH` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_REPARTITION_INVALID_CHECKPOINT.OFFSET_SEQ_NOT_FOUND` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_REPARTITION_INVALID_CHECKPOINT.SHUFFLE_PARTITIONS_ALREADY_MATCH` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_REPARTITION_INVALID_CHECKPOINT.UNSUPPORTED_OFFSET_SEQ_VERSION` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_REPARTITION_INVALID_CHECKPOINT.UNSUPPORTED_PROVIDER` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_REPARTITION_INVALID_CHECKPOINT.UNSUPPORTED_STATEFUL_OPERATOR` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_REPARTITION_INVALID_CHECKPOINT.UNSUPPORTED_TRANSFORM_WITH_STATE_VARIABLE_TYPE` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_REPARTITION_INVALID_PARAMETER.IS_EMPTY` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_REPARTITION_INVALID_PARAMETER.IS_NOT_GREATER_THAN_ZERO` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_REPARTITION_INVALID_PARAMETER.IS_NULL` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_REWRITER_INVALID_CHECKPOINT.MISSING_KEY_ENCODER_SPEC` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_REWRITER_INVALID_CHECKPOINT.MISSING_OPERATOR_METADATA` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_REWRITER_INVALID_CHECKPOINT.STATE_CHECKPOINT_FORMAT_VERSION_MISMATCH` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_REWRITER_INVALID_CHECKPOINT.UNSUPPORTED_STATE_STORE_METADATA_VERSION` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_STORE_BASE_CHECKPOINT_ID_MISMATCH` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_STORE_CANNOT_CREATE_COLUMN_FAMILY_WITH_RESERVED_CHARS` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_STORE_CANNOT_USE_COLUMN_FAMILY_WITH_INVALID_NAME` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_STORE_CHECKPOINT_IDS_NOT_SUPPORTED` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_STORE_CHECKPOINT_LOCATION_NOT_EMPTY` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_STORE_COLUMN_FAMILY_SCHEMA_INCOMPATIBLE` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_STORE_COMMIT_VALIDATION_FAILED` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_STORE_HANDLE_NOT_INITIALIZED` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_STORE_INCORRECT_NUM_ORDERING_COLS_FOR_RANGE_SCAN` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_STORE_INCORRECT_NUM_PREFIX_COLS_FOR_PREFIX_SCAN` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_STORE_INVALID_CONFIG_AFTER_RESTART` | 4.2.1, 4.3.0 | raised |  |
| `STATE_STORE_INVALID_PROVIDER` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_STORE_INVALID_STAMP` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_STORE_INVALID_STATE_MACHINE_TRANSITION` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_STORE_INVALID_VALUE_SCHEMA_EVOLUTION` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_STORE_INVALID_VARIABLE_TYPE_CHANGE` | 4.2.1, 4.3.0 | raised |  |
| `STATE_STORE_KEY_ROW_FORMAT_VALIDATION_FAILURE` | 4.2.1, 4.3.0 | not applicable | Spark's `UnsafeRow` state encoding |
| `STATE_STORE_KEY_SCHEMA_NOT_COMPATIBLE` | 4.2.1, 4.3.0 | raised |  |
| `STATE_STORE_NULL_TYPE_ORDERING_COLS_NOT_SUPPORTED` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_STORE_OPERATION_OUT_OF_ORDER` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_STORE_PROVIDER_DOES_NOT_SUPPORT_FINE_GRAINED_STATE_REPLAY` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_STORE_ROW_CHECKSUM_VERIFICATION_FAILED` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_STORE_STATE_SCHEMA_FILES_THRESHOLD_EXCEEDED` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_STORE_UNEXPECTED_EMPTY_FILE_IN_ROCKSDB_ZIP` | 4.2.1, 4.3.0 | not applicable | Spark's RocksDB store |
| `STATE_STORE_UNKNOWN_INTERNAL_COLUMN_FAMILY` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_STORE_UNSUPPORTED_OPERATION` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_STORE_UNSUPPORTED_OPERATION_BINARY_INEQUALITY` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_STORE_UNSUPPORTED_OPERATION_ON_MISSING_COLUMN_FAMILY` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_STORE_VALUE_ROW_FORMAT_VALIDATION_FAILURE` | 4.2.1, 4.3.0 | not applicable | Spark's `UnsafeRow` state encoding |
| `STATE_STORE_VALUE_SCHEMA_EVOLUTION_THRESHOLD_EXCEEDED` | 4.2.1, 4.3.0 | never raised |  |
| `STATE_STORE_VALUE_SCHEMA_NOT_COMPATIBLE` | 4.2.1, 4.3.0 | raised |  |
| `STATE_STORE_VARIABLE_SIZE_ORDERING_COLS_NOT_SUPPORTED` | 4.2.1, 4.3.0 | never raised |  |
| `STDS_COMMITTED_BATCH_UNAVAILABLE` | 4.2.1, 4.3.0 | never raised |  |
| `STDS_CONFLICT_OPTIONS` | 4.2.1, 4.3.0 | never raised |  |
| `STDS_FAILED_TO_READ_OPERATOR_METADATA` | 4.2.1, 4.3.0 | never raised |  |
| `STDS_FAILED_TO_READ_STATE_SCHEMA` | 4.2.1, 4.3.0 | never raised |  |
| `STDS_INTERNAL_ERROR` | 4.2.1, 4.3.0 | never raised |  |
| `STDS_INVALID_OPTION_VALUE.IS_EMPTY` | 4.2.1, 4.3.0 | never raised |  |
| `STDS_INVALID_OPTION_VALUE.IS_NEGATIVE` | 4.2.1, 4.3.0 | never raised |  |
| `STDS_INVALID_OPTION_VALUE.WITH_MESSAGE` | 4.2.1, 4.3.0 | raised |  |
| `STDS_MIXED_CHECKPOINT_FORMAT_VERSIONS_NOT_SUPPORTED` | 4.2.1, 4.3.0 | never raised |  |
| `STDS_NO_PARTITION_DISCOVERED_IN_STATE_STORE` | 4.2.1, 4.3.0 | never raised |  |
| `STDS_OFFSET_LOG_UNAVAILABLE` | 4.2.1, 4.3.0 | never raised |  |
| `STDS_OFFSET_METADATA_LOG_UNAVAILABLE` | 4.2.1, 4.3.0 | never raised |  |
| `STDS_REQUIRED_OPTION_UNSPECIFIED` | 4.2.1, 4.3.0 | never raised |  |
| `STREAMING_ASYNC_OPERATION_FAILED` | 4.3.0 | never raised |  |
| `STREAMING_CHECKPOINT_LOG_WRITE_FAILURE.COMMIT_LOG` | 4.3.0 | never raised |  |
| `STREAMING_CHECKPOINT_LOG_WRITE_FAILURE.OFFSET_LOG` | 4.3.0 | never raised |  |
| `STREAMING_CHECKPOINT_MISSING_METADATA_FILE` | 4.2.1, 4.3.0 | raised |  |
| `STREAMING_OUTPUT_MODE.INVALID` | 4.2.1, 4.3.0 | raised |  |
| `STREAMING_OUTPUT_MODE.UNSUPPORTED_DATASOURCE` | 4.2.1, 4.3.0 | raised |  |
| `STREAMING_OUTPUT_MODE.UNSUPPORTED_OPERATION` | 4.2.1, 4.3.0 | raised |  |
| `STREAMING_PYTHON_RUNNER_INITIALIZATION_COMMUNICATION_FAILURE` | 4.2.1, 4.3.0 | never raised |  |
| `STREAMING_PYTHON_RUNNER_INITIALIZATION_FAILURE` | 4.2.1, 4.3.0 | never raised |  |
| `STREAMING_PYTHON_RUNNER_INITIALIZATION_TIMEOUT_FAILURE` | 4.2.1, 4.3.0 | never raised |  |
| `STREAMING_QUERY_EVOLUTION_ERROR.ASYNC_PROGRESS_TRACKING_NOT_SUPPORTED` | 4.2.1, 4.3.0 | never raised |  |
| `STREAMING_QUERY_EVOLUTION_ERROR.CANNOT_ENABLE_ON_EXISTING_CHECKPOINT` | 4.3.0 | never raised |  |
| `STREAMING_QUERY_EVOLUTION_ERROR.CONTINUOUS_PROCESSING_NOT_SUPPORTED` | 4.3.0 | never raised |  |
| `STREAMING_QUERY_EVOLUTION_ERROR.DUPLICATE_SOURCE_NAMES` | 4.2.1, 4.3.0 | never raised |  |
| `STREAMING_QUERY_EVOLUTION_ERROR.INVALID_SINK_NAME` | 4.2.1, 4.3.0 | never raised |  |
| `STREAMING_QUERY_EVOLUTION_ERROR.INVALID_SOURCE_NAME` | 4.2.1, 4.3.0 | raised |  |
| `STREAMING_QUERY_EVOLUTION_ERROR.SOURCE_NAMING_NOT_SUPPORTED` | 4.2.1, 4.3.0 | raised |  |
| `STREAMING_QUERY_EVOLUTION_ERROR.UNNAMED_STREAMING_SINKS_WITH_ENFORCEMENT` | 4.2.1, 4.3.0 | never raised |  |
| `STREAMING_QUERY_EVOLUTION_ERROR.UNNAMED_STREAMING_SOURCES_WITH_ENFORCEMENT` | 4.2.1, 4.3.0 | never raised |  |
| `STREAMING_REAL_TIME_MODE.ASYNC_PROGRESS_TRACKING_CHECKPOINTING_INTERVAL_NON_ZERO` | 4.3.0 | never raised |  |
| `STREAMING_REAL_TIME_MODE.ASYNC_PROGRESS_TRACKING_NOT_SUPPORTED` | 4.2.1 | never raised |  |
| `STREAMING_REAL_TIME_MODE.CHECKPOINT_FORMAT_V1_NOT_SUPPORTED` | 4.3.0 | never raised |  |
| `STREAMING_REAL_TIME_MODE.IDENTICAL_SOURCES_IN_UNION_NOT_SUPPORTED` | 4.2.1, 4.3.0 | never raised |  |
| `STREAMING_REAL_TIME_MODE.INPUT_STREAM_NOT_SUPPORTED` | 4.2.1, 4.3.0 | never raised |  |
| `STREAMING_REAL_TIME_MODE.OPERATOR_OR_SINK_NOT_IN_ALLOWLIST` | 4.2.1, 4.3.0 | never raised |  |
| `STREAMING_REAL_TIME_MODE.OUTPUT_MODE_NOT_SUPPORTED` | 4.2.1, 4.3.0 | never raised |  |
| `STREAMING_REAL_TIME_MODE.SINK_NOT_SUPPORTED` | 4.2.1, 4.3.0 | never raised |  |
| `STREAMING_REAL_TIME_MODE.SQL_CONFIGURATION_NOT_SUPPORTED` | 4.3.0 | never raised |  |
| `STREAMING_REAL_TIME_MODE.STATEFUL_OPERATORS_BEFORE_UNION_NOT_SUPPORTED` | 4.3.0 | never raised |  |
| `STREAMING_SHUFFLE_CHECKSUM_VERIFICATION_FAILED` | 4.3.0 | never raised |  |
| `STREAMING_SHUFFLE_INCORRECT_SEQUENCE_NUMBER` | 4.3.0 | never raised |  |
| `STREAMING_SHUFFLE_UNEXPECTED_MESSAGE_TYPE` | 4.3.0 | never raised |  |
| `STREAMING_SHUFFLE_WRITER_CONNECTION_TIMEOUT` | 4.3.0 | never raised |  |
| `STREAMING_STATEFUL_OPERATOR_MISSING_STATE_DIRECTORY` | 4.2.1, 4.3.0 | never raised |  |
| `STREAMING_STATEFUL_OPERATOR_NOT_MATCH_IN_STATE_METADATA` | 4.2.1, 4.3.0 | raised |  |
| `STREAMING_UNFINISHED_REPARTITION_DETECTED` | 4.2.1, 4.3.0 | never raised |  |
| `STREAM_FAILED` | 4.2.1, 4.3.0 | raised |  |
| `STREAM_STREAM_JOIN_INCOMPATIBLE_STATE_STORE_CONFIGS` | 4.3.0 | never raised |  |
| `STREAM_STREAM_JOIN_INCONSISTENT_STATE.NULL_VALUE` | 4.2.1, 4.3.0 | never raised |  |
| `STREAM_STREAM_JOIN_INCONSISTENT_STATE.RANGE_SCAN_TIMESTAMP_OUT_OF_RANGE` | 4.2.1, 4.3.0 | never raised |  |
| `TRANSFORM_WITH_STATE_SCHEMA_MUST_BE_NULLABLE` | 4.2.1, 4.3.0 | never raised |  |
| `TRANSFORM_WITH_STATE_USER_FUNCTION_ERROR` | 4.2.1, 4.3.0 | never raised |  |
| `UNSUPPORTED_FEATURE.STATE_STORE_MULTIPLE_COLUMN_FAMILIES` | 4.2.1, 4.3.0 | never raised |  |
| `UNSUPPORTED_FEATURE.STATE_STORE_REMOVING_COLUMN_FAMILIES` | 4.2.1, 4.3.0 | never raised |  |
| `UNSUPPORTED_FEATURE.STATE_STORE_TTL` | 4.2.1, 4.3.0 | never raised |  |
| `UNSUPPORTED_OPERATION_FOR_CONTINUOUS_MEMORY_SINK` | 4.3.0 | never raised |  |
| `UNSUPPORTED_STREAMING_OPERATOR_WITHOUT_WATERMARK` | 4.2.1, 4.3.0 | never raised |  |
| `WRITE_STREAM_NOT_ALLOWED` | 4.2.1, 4.3.0 | raised |  |
