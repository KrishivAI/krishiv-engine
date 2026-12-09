// SPDX-License-Identifier: Apache-2.0
import type { Backend } from "./backend.js";
import { DataFrame } from "./dataframe.js";
import { embeddedBackend } from "./embedded.js";
import { KrishivError } from "./errors.js";
import { parseRemoteUrl, RemoteBackend } from "./remote/flight.js";

let viewSeq = 0;
const sqlString = (v: string): string => "'" + v.replaceAll("\\", "\\\\").replaceAll("'", "\\'") + "'";

/** Options of a file read: values are sent as the strings Spark takes (`true`, `1`, ...). */
export type ReadOptions = Record<string, string | number | boolean>;

/**
 * The DataFrameReader of PySpark: `format`, `option`, `options`, `schema`, then `load(path)` or one of
 * `csv`/`json`/`parquet`. Each `spark.read` is a new reader; its setters return it.
 */
export class Reader {
  private fmt: string | undefined;
  private readonly opts: Record<string, string> = {};
  private ddl: string | undefined;
  /** @internal */
  constructor(private readonly backend: Backend) {}

  format(source: string): this {
    if (!/^[A-Za-z_][A-Za-z0-9_.]*$/.test(source)) throw new RangeError(`not a data source name: ${source}`);
    this.fmt = source;
    return this;
  }
  option(key: string, value: string | number | boolean): this {
    this.opts[key] = String(value);
    return this;
  }
  options(opts: ReadOptions): this {
    for (const [k, v] of Object.entries(opts)) this.option(k, v);
    return this;
  }
  /** The schema as a DDL string, such as `"id INT, name STRING"`; without it the source infers or defaults it. */
  schema(ddl: string): this {
    this.ddl = ddl;
    return this;
  }
  load(path: string): DataFrame {
    const format = this.fmt ?? "parquet";
    if (this.ddl === undefined && Object.keys(this.opts).length === 0) {
      return new DataFrame(this.backend, `SELECT * FROM ${format}.\`${path.replaceAll("`", "``")}\``);
    }
    const view = `__krishiv_read_${++viewSeq}`;
    const entries = Object.entries({ ...this.opts, path }).map(([k, v]) => `${sqlString(k)} ${sqlString(v)}`);
    const columns = this.ddl === undefined ? "" : ` (${this.ddl})`;
    const create = `CREATE OR REPLACE TEMPORARY VIEW ${view}${columns} USING ${format} OPTIONS (${entries.join(", ")})`;
    return new DataFrame(this.backend, `SELECT * FROM ${view}`, [create]);
  }
  private as(format: string, path: string, opts?: ReadOptions): DataFrame {
    return this.format(format).options(opts ?? {}).load(path);
  }
  parquet(path: string, opts?: ReadOptions): DataFrame { return this.as("parquet", path, opts); }
  csv(path: string, opts?: ReadOptions): DataFrame { return this.as("csv", path, opts); }
  json(path: string, opts?: ReadOptions): DataFrame { return this.as("json", path, opts); }
}

export class Conf {
  /** @internal */
  constructor(private readonly backend: Backend) {}
  set(key: string, value: string | number | boolean): Promise<void> { return this.backend.setConf(key, String(value)); }
  get(key: string): Promise<string | undefined> { return this.backend.getConf(key); }
}

export class Session {
  readonly conf: Conf;
  /** @internal use `Session.builder()` */
  constructor(private readonly backend: Backend) {
    this.conf = new Conf(backend);
  }

  /** A new reader on each access, as PySpark's `spark.read`, so options never carry over to the next read. */
  get read(): Reader { return new Reader(this.backend); }

  static builder(): SessionBuilder { return new SessionBuilder(); }

  sql(text: string): DataFrame { return new DataFrame(this.backend, text); }
  close(): Promise<void> { return this.backend.close(); }
  async [Symbol.asyncDispose](): Promise<void> { await this.close(); }
}

export class SessionBuilder {
  private url: string | undefined;
  private tok: string | undefined;
  private timeout: number | undefined;
  private readonly confs: Record<string, string> = {};
  private readonly hdrs: Record<string, string> = {};

  /** Connect to a Krishiv server: `krishiv://host:port` (plaintext) or `krishivs://host:port` (TLS). */
  remote(url: string): this { this.url = url; return this; }
  /** Bearer token for the server's authentication. */
  token(token: string): this { this.tok = token; return this; }
  header(name: string, value: string): this { this.hdrs[name] = value; return this; }
  timeoutMs(ms: number): this { this.timeout = ms; return this; }
  config(key: string, value: string | number | boolean): this { this.confs[key] = String(value); return this; }

  async getOrCreate(): Promise<Session> {
    let backend: Backend;
    if (this.url !== undefined) {
      backend = new RemoteBackend({ ...parseRemoteUrl(this.url), token: this.tok, headers: this.hdrs, timeoutMs: this.timeout });
    } else {
      if (this.tok !== undefined) throw new KrishivError("token() applies to remote sessions only");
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
