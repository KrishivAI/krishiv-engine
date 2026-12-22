// SPDX-License-Identifier: Apache-2.0
// Read a JSON file, join two results and register one as a temporary view.
// In remote mode the path is read by the server, so the file must be on the server's disk.
import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { col, sum } from "@krishivai/krishiv";
import { openSession } from "./session.mjs";

const dir = await mkdtemp(join(tmpdir(), "krishiv-example-"));
const path = join(dir, "orders.json");
const orders = [
  { region: "east", amount: 10 },
  { region: "west", amount: 20 },
  { region: "east", amount: 5 },
  { region: "north", amount: 7 },
  { region: "west", amount: 30 },
];
await writeFile(path, orders.map((o) => JSON.stringify(o)).join("\n"));

const spark = await openSession();
try {
  const revenue = spark.read.json(path).filter(col("amount").gt(6)).groupBy("region").agg(sum("amount").alias("revenue"));

  const managers = spark.sql("SELECT * FROM VALUES ('east', 'Ana'), ('west', 'Bo') AS m(region, manager)");
  const report = revenue.join(managers, ["region"], "left").orderBy("region");
  assert.deepEqual(await report.collect({ bigint: "number" }), [
    { region: "east", revenue: 10, manager: "Ana" },
    { region: "north", revenue: 7, manager: null },
    { region: "west", revenue: 50, manager: "Bo" },
  ]);

  // A temporary view lasts as long as the session.
  await spark.sql(`CREATE OR REPLACE TEMP VIEW revenue AS ${revenue.toSQL()}`).collect();
  const [total] = await spark.sql("SELECT sum(revenue) AS total FROM revenue").collect({ bigint: "number" });
  assert.equal(total.total, 67);
} finally {
  await spark.close();
  await rm(dir, { recursive: true, force: true });
}
