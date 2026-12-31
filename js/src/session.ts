// SPDX-License-Identifier: Apache-2.0
import type { Backend, MemoryUsage } from "./backend.js";
import { DataFrame, nameParts, q } from "./dataframe.js";
import { embeddedBackend } from "./embedded.js";
import { KrishivError } from "./errors.js";
import { Pipelines } from "./pipelines.js";
import { notSupported, Options, type OptionValue } from "./options.js";
import { parseRemoteUrl, RemoteBackend } from "./remote/flight.js";
import { UdfRegistration } from "./udf.js";

/**
 * `spark.read`, Spark's `DataFrameReader`: a file read is `SELECT * FROM <format>.`path``, which Spark SQL reads
 * straight from files, with the options in `WITH (...)`.
 */
export class Reader {
  private fmt: string | undefined;
  private readonly opts = new Options();
  /** @internal */
  constructor(private readonly backend: Backend) {}
  format(name: string): this {
    if (!/^[A-Za-z_]\w*$/.test(name)) throw new TypeError(`not a data source name: ${name}`);
    this.fmt = name;
    return this;
  }
  option(key: string, value: OptionValue): this { this.opts.set(key, value); return this; }
  options(options: Record<string, OptionValue>): this { this.opts.setAll(options); return this; }
  /** Not supported yet: a file read takes the schema the files give. */
  schema(_schema: string): never { throw notSupported("DataFrameReader.schema"); }
  /** Reads one path in the format `format(...)` set; the session's default source is not read here. */
  load(path?: string | string[]): DataFrame {
    if (this.fmt === undefined) throw notSupported("load without format(...)");
    if (typeof path !== "string") throw notSupported("load without a path, or with several paths");
    const text = `SELECT * FROM ${this.fmt}.${q(path)}`;
    return new DataFrame(this.backend, this.opts.empty ? text : `${text} ${this.opts.clause("WITH")}`);
  }
  parquet(path: string): DataFrame { return this.format("parquet").load(path); }
  csv(path: string): DataFrame { return this.format("csv").load(path); }
  json(path: string): DataFrame { return this.format("json").load(path); }
  orc(path: string): DataFrame { return this.format("orc").load(path); }
  text(path: string): DataFrame { return this.format("text").load(path); }
  xml(path: string): DataFrame { return this.format("xml").load(path); }
  /**
   * A table or view by name, as `SELECT * FROM <name>`: a dotted name is quoted part by part, and a part already
   * in backticks keeps its dots.
   */
  table(name: string): DataFrame {
    return new DataFrame(this.backend, `SELECT * FROM ${nameParts(name).map(q).join(".")}`);
  }
}

export class Conf {
  /** @internal */
  constructor(private readonly backend: Backend) {}
  set(key: string, value: string | number | boolean): Promise<void> { return this.backend.setConf(key, String(value)); }
  get(key: string): Promise<string | undefined> { return this.backend.getConf(key); }
}

export class Session {
  readonly conf: Conf;
  /** Registers JavaScript and TypeScript functions. */
  readonly udf: UdfRegistration;
  /** Declarative pipelines: define, run and follow them. */
  readonly pipelines: Pipelines;
  /** @internal use `Session.builder()` */
  constructor(private readonly backend: Backend) {
    this.conf = new Conf(backend);
    this.udf = new UdfRegistration(backend);
    this.pipelines = new Pipelines(backend);
  }

  /** A new reader, so the options of one read do not reach the next. */
  get read(): Reader { return new Reader(this.backend); }

  static builder(): SessionBuilder { return new SessionBuilder(); }

  sql(text: string): DataFrame { return new DataFrame(this.backend, text); }
  /**
   * The engine's own memory count, to read next to `process.memoryUsage()`: the engine allocates outside the V8
   * heap, so `heapUsed` does not include it. `undefined` in a remote session.
   */
  async memoryUsage(): Promise<MemoryUsage | undefined> { return this.backend.memoryUsage?.(); }
  close(): Promise<void> { return this.backend.close(); }
  async [Symbol.asyncDispose](): Promise<void> { await this.close(); }
}

export class SessionBuilder {
  private url: string | undefined;
  private tok: string | undefined;
  private tokPath: string | undefined;
  private timeout: number | undefined;
  private readonly confs: Record<string, string> = {};
  private readonly hdrs: Record<string, string> = {};

  /** Connect to a Krishiv server: `krishiv://host:port` (plaintext) or `krishivs://host:port` (TLS). */
  remote(url: string): this { this.url = url; return this; }
  /** Bearer token for the server's authentication. */
  token(token: string): this { this.tok = token; return this; }
  /**
   * A file holding the bearer token, read on every call, so a renewed token keeps the session. Without `token()` and
   * `tokenFile()`, the file named by `KRISHIV_TOKEN_FILE` is used.
   */
  tokenFile(path: string): this { this.tokPath = path; return this; }
  header(name: string, value: string): this { this.hdrs[name] = value; return this; }
  timeoutMs(ms: number): this { this.timeout = ms; return this; }
  config(key: string, value: string | number | boolean): this { this.confs[key] = String(value); return this; }

  async getOrCreate(): Promise<Session> {
    let backend: Backend;
    if (this.url !== undefined) {
      backend = new RemoteBackend({ ...parseRemoteUrl(this.url), token: this.tok, tokenFile: this.tokPath, headers: this.hdrs, timeoutMs: this.timeout });
    } else {
      if (this.tok !== undefined) throw new KrishivError("token() applies to remote sessions only");
      if (this.tokPath !== undefined) throw new KrishivError("tokenFile() applies to remote sessions only");
      backend = await embeddedBackend(this.confs);
    }
    const s = new Session(backend);
    if (this.url !== undefined) {
      try {
        for (const [k, v] of Object.entries(this.confs)) await s.conf.set(k, v);
      } catch (e) {
        await s.close();
        throw e;
      }
    }
    return s;
  }
}
