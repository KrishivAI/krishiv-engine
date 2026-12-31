// SPDX-License-Identifier: Apache-2.0
import type { RecordBatch, Schema } from "apache-arrow";

/** The batches of one statement, in order. `batches()` can be iterated once. */
export interface ResultStream {
  readonly schema: Schema;
  batches(): AsyncIterable<RecordBatch>;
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
  close(): Promise<void>;
}
