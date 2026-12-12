// SPDX-License-Identifier: Apache-2.0
// A first query: SQL, the same query as a DataFrame, and the result as Arrow.
import assert from "node:assert/strict";
import { col, count } from "@krishivai/krishiv";
import { openSession } from "./session.mjs";

const spark = await openSession();
try {
  const rows = await spark.sql("SELECT 1 AS answer").collect();
  assert.deepEqual(rows, [{ answer: 1 }]);

  const byBucket = spark
    .sql("SELECT id, id % 3 AS bucket FROM range(100)")
    .filter(col("id").gt(10))
    .groupBy("bucket")
    .agg(count().alias("n"))
    .orderBy("bucket");

  console.log(await byBucket.show());
  assert.deepEqual(await byBucket.collect({ bigint: "number" }), [
    { bucket: 0, n: 30 },
    { bucket: 1, n: 29 },
    { bucket: 2, n: 30 },
  ]);

  const table = await byBucket.toArrow(); // an Apache Arrow Table
  assert.equal(table.numRows, 3);
} finally {
  await spark.close();
}
