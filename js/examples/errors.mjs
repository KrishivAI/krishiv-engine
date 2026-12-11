// SPDX-License-Identifier: Apache-2.0
// Failures carry Spark's error class and SQLSTATE; settings are per session.
import assert from "node:assert/strict";
import { KrishivError } from "@krishivai/krishiv";
import { openSession } from "./session.mjs";

const spark = await openSession();
try {
  await spark.conf.set("spark.sql.ansi.enabled", true);
  const error = await spark
    .sql("SELECT 1 / 0")
    .collect()
    .then(
      () => assert.fail("division by zero must fail under ANSI mode"),
      (e) => e,
    );
  assert.ok(error instanceof KrishivError);
  assert.equal(error.errorClass, "DIVIDE_BY_ZERO");
  assert.equal(error.sqlState, "22012");

  await spark.conf.set("spark.sql.ansi.enabled", false);
  assert.deepEqual(await spark.sql("SELECT 1 / 0 AS q").collect(), [{ q: null }]);

  // 64-bit integers are bigint and decimals are strings by default, so nothing is rounded.
  const [row] = await spark.sql("SELECT 9007199254740993 AS big, CAST(1.10 AS DECIMAL(5, 2)) AS price").collect();
  assert.equal(row.big, 9007199254740993n);
  assert.equal(row.price, "1.10");
} finally {
  await spark.close();
}
