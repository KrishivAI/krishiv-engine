// SPDX-License-Identifier: Apache-2.0
import type { RecordBatch, Schema } from "apache-arrow";

/** The batches of one statement, in order. `batches()` can be iterated once. */
export interface ResultStream {
  readonly schema: Schema;
  batches(): AsyncIterable<RecordBatch>;
}

/** The bytes the embedded engine's memory pool holds: what `krishiv.memory.limit` is checked against. */
export interface MemoryUsage {
  /** Held now, by the queries still running or open. */
  reservedBytes: number;
  /** The highest `reservedBytes` has been since the session opened. */
  peakReservedBytes: number;
}

/** What a backend (embedded engine or remote server) implements; nothing else of it reaches `Session`. */
/**
 * The engine's pipeline calls; requests and answers are JSON text (`crates/krishiv-node/src/pipelines.rs`).
 * @internal
 */
export interface PipelineBackend {
  /** The name and storage location of the pipeline `request` describes. */
  spec(request: string): Promise<string>;
  /** Starts a run: its events, then its result. Ending the iteration early or aborting `signal` cancels it. */
  start(request: string, signal?: AbortSignal): AsyncIterable<string>;
  call(verb: string, by: string, value: string, limit: number): Promise<string>;
}

export interface Backend {
  /** Declarative pipelines; absent when the backend has none. @internal */
  readonly pipelines?: PipelineBackend;
  execute(sql: string, opts?: { signal?: AbortSignal }): Promise<ResultStream>;
  setConf(key: string, value: string): Promise<void>;
  getConf(key: string): Promise<string | undefined>;
  /** Only an engine in this process has a number to give; a remote backend leaves this out. */
  memoryUsage?(): Promise<MemoryUsage>;
  close(): Promise<void>;
}
