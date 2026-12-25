// SPDX-License-Identifier: Apache-2.0
// `df.write` and `df.writeTo(t)`: each action renders one SQL statement and runs it (design/0.4-IE-4a part 2).
import type { Backend } from "./backend.js";
import { Column, col, nameParts, q } from "./dataframe.js";
import { notSupported, Options, str, type OptionValue } from "./options.js";

const table = (name: string): string => nameParts(name).map(q).join(".");

/** A data source name after `USING`: a short name or a class name. */
function source(name: string): string {
  if (!/^[A-Za-z_]\w*(\.[A-Za-z_]\w*)*$/.test(name)) throw new TypeError(`not a data source name: ${name}`);
  return name;
}

async function run(backend: Backend, statement: string): Promise<void> {
  const r = await backend.execute(statement);
  for await (const _ of r.batches()) { /* a statement answers no rows; drain it */ }
}

const columns = (names: string[]): string => names.map(q).join(", ");

export type SaveMode = "error" | "errorifexists" | "default" | "ignore" | "overwrite" | "append";

/**
 * `df.write`, Spark's `DataFrameWriter`. Each save renders one statement; a combination that statement cannot
 * express fails with `KRISHIV_UNSUPPORTED_FEATURE` and writes nothing.
 */
export class DataFrameWriter {
  private fmt: string | undefined;
  private saveMode: SaveMode = "errorifexists";
  private readonly opts = new Options();
  private partitions: string[] = [];
  private buckets: { n: number; by: string[] } | undefined;
  private sorted: string[] = [];
  private clustered: string[] = [];

  /** @internal use `DataFrame.write` */
  constructor(private readonly backend: Backend, private readonly query: string) {}

  format(name: string): this { this.fmt = source(name); return this; }
  option(key: string, value: OptionValue): this { this.opts.set(key, value); return this; }
  options(options: Record<string, OptionValue>): this { this.opts.setAll(options); return this; }
  mode(mode: SaveMode): this {
    const m = mode.toLowerCase() as SaveMode;
    if (!["error", "errorifexists", "default", "ignore", "overwrite", "append"].includes(m)) {
      throw new TypeError(`unknown save mode: ${mode}`);
    }
    this.saveMode = m;
    return this;
  }
  partitionBy(...names: string[]): this { this.partitions = names; return this; }
  bucketBy(numBuckets: number, name: string, ...names: string[]): this {
    if (!Number.isInteger(numBuckets) || numBuckets <= 0) throw new RangeError("bucketBy takes a positive integer");
    this.buckets = { n: numBuckets, by: [name, ...names] };
    return this;
  }
  sortBy(name: string, ...names: string[]): this { this.sorted = [name, ...names]; return this; }
  clusterBy(name: string, ...names: string[]): this { this.clustered = [name, ...names]; return this; }

  /** Writes files under `path`. Only `mode("overwrite")`, which replaces what the directory holds. */
  async save(path: string): Promise<void> {
    if (this.saveMode !== "overwrite") {
      throw notSupported(`save(path) with the mode "${this.saveMode}" (only "overwrite")`);
    }
    if (this.partitions.length || this.buckets || this.sorted.length || this.clustered.length) {
      throw notSupported("save(path) with partitionBy, bucketBy, sortBy or clusterBy");
    }
    const fmt = this.fmt ?? source((await this.backend.getConf("spark.sql.sources.default")) ?? "parquet");
    await run(this.backend, `INSERT OVERWRITE DIRECTORY ${str(path)} USING ${fmt} ${this.opts.clause("OPTIONS")} ${this.query}`);
  }
  parquet(path: string): Promise<void> { return this.format("parquet").save(path); }
  csv(path: string): Promise<void> { return this.format("csv").save(path); }
  json(path: string): Promise<void> { return this.format("json").save(path); }
  orc(path: string): Promise<void> { return this.format("orc").save(path); }
  text(path: string): Promise<void> { return this.format("text").save(path); }
  xml(path: string): Promise<void> { return this.format("xml").save(path); }

  /** Creates the table from this query. Modes: error (the default) and ignore. */
  async saveAsTable(name: string): Promise<void> {
    if (this.saveMode === "overwrite" || this.saveMode === "append") {
      throw notSupported(`saveAsTable with the mode "${this.saveMode}"`);
    }
    if (this.sorted.length && !this.buckets) throw notSupported("sortBy without bucketBy");
    const clauses = [
      this.saveMode === "ignore" ? "CREATE TABLE IF NOT EXISTS" : "CREATE TABLE",
      table(name),
      this.fmt === undefined ? "" : `USING ${this.fmt}`,
      this.opts.clause("OPTIONS"),
      this.partitions.length ? `PARTITIONED BY (${columns(this.partitions)})` : "",
      this.clustered.length ? `CLUSTER BY (${columns(this.clustered)})` : "",
      this.buckets ? `CLUSTERED BY (${columns(this.buckets.by)})` : "",
      this.sorted.length ? `SORTED BY (${columns(this.sorted)})` : "",
      this.buckets ? `INTO ${this.buckets.n} BUCKETS` : "",
      "AS",
      this.query,
    ];
    await run(this.backend, clauses.filter(Boolean).join(" "));
  }

  /** Inserts into an existing table by position; `overwrite` defaults to `mode("overwrite")`. */
  async insertInto(name: string, overwrite?: boolean): Promise<void> {
    if (!this.opts.empty || this.partitions.length || this.buckets || this.sorted.length || this.clustered.length) {
      throw notSupported("insertInto with options, partitionBy, bucketBy, sortBy or clusterBy");
    }
    const verb = (overwrite ?? this.saveMode === "overwrite") ? "OVERWRITE" : "INTO";
    await run(this.backend, `INSERT ${verb} ${table(name)} ${this.query}`);
  }
}

/** `df.writeTo(table)`, Spark's `DataFrameWriterV2`. */
export class DataFrameWriterV2 {
  private provider: string | undefined;
  private readonly opts = new Options();
  private readonly properties = new Options();
  private partitions: string[] = [];
  private clustered: string[] = [];

  /** @internal use `DataFrame.writeTo` */
  constructor(private readonly backend: Backend, private readonly query: string, private readonly name: string) {}

  using(provider: string): this { this.provider = source(provider); return this; }
  option(key: string, value: OptionValue): this { this.opts.set(key, value); return this; }
  options(options: Record<string, OptionValue>): this { this.opts.setAll(options); return this; }
  tableProperty(property: string, value: string): this { this.properties.set(property, value); return this; }
  /** Columns, or transforms such as `years(col("ts"))`. */
  partitionedBy(column: Column | string, ...others: (Column | string)[]): this {
    this.partitions = [column, ...others].map((c) => (typeof c === "string" ? col(c) : c).sql);
    return this;
  }
  clusterBy(name: string, ...names: string[]): this { this.clustered = [name, ...names]; return this; }

  private async createAs(verb: string): Promise<void> {
    const clauses = [
      verb,
      table(this.name),
      this.provider === undefined ? "" : `USING ${this.provider}`,
      this.opts.clause("OPTIONS"),
      this.partitions.length ? `PARTITIONED BY (${this.partitions.join(", ")})` : "",
      this.clustered.length ? `CLUSTER BY (${columns(this.clustered)})` : "",
      this.properties.clause("TBLPROPERTIES"),
      "AS",
      this.query,
    ];
    await run(this.backend, clauses.filter(Boolean).join(" "));
  }
  create(): Promise<void> { return this.createAs("CREATE TABLE"); }
  replace(): Promise<void> { return this.createAs("REPLACE TABLE"); }
  createOrReplace(): Promise<void> { return this.createAs("CREATE OR REPLACE TABLE"); }
  /** Appends to an existing table, matching columns by name. */
  async append(): Promise<void> {
    if (!this.opts.empty || !this.properties.empty || this.provider !== undefined || this.partitions.length || this.clustered.length) {
      throw notSupported("append with using, options, tableProperty, partitionedBy or clusterBy");
    }
    await run(this.backend, `INSERT INTO ${table(this.name)} BY NAME ${this.query}`);
  }
}
