// SPDX-License-Identifier: Apache-2.0
// Peak process memory of a grouping query in an embedded session, one child process per case.
// Needs a built package and addon: KRISHIV_NATIVE_ENGINE=<path>.node node scripts/memory-rss.mjs
import { execFileSync } from "node:child_process";
import { fileURLToPath } from "node:url";

const MiB = (bytes) => Math.round(bytes / 1048576);

async function runCase(groups, limit) {
  const { Session } = await import("../dist/index.js");
  const builder = Session.builder();
  if (limit !== "unset") builder.config("krishiv.memory.limit", limit);
  const spark = await builder.getOrCreate();
  const out = { groups, limit, rows: 0, peakHeapMiB: 0 };
  const sample = () => { out.peakHeapMiB = Math.max(out.peakHeapMiB, MiB(process.memoryUsage().heapUsed)); };
  const started = Date.now();
  try {
    const df = spark.sql(`SELECT id % ${groups} AS k, count(*) AS c FROM range(${groups}) GROUP BY 1`);
    for await (const batch of df.stream()) {
      out.rows += batch.numRows;
      sample();
    }
  } catch (error) {
    out.error = error.errorClass ?? String(error.message).split("\n")[0];
  }
  sample();
  out.seconds = (Date.now() - started) / 1000;
  const engine = await spark.memoryUsage();
  out.enginePeakMiB = MiB(engine.peakReservedBytes);
  await spark.close();
  out.peakRssMiB = Math.round(process.resourceUsage().maxRSS / 1024);
  console.log(JSON.stringify(out));
}

if (process.argv[2] === "case") {
  await runCase(Number(process.argv[3]), process.argv[4]);
} else {
  for (const groups of [1_000_000, 10_000_000, 50_000_000]) {
    for (const limit of ["unset", "2g", "1g"]) {
      try {
        process.stdout.write(execFileSync(process.execPath, [fileURLToPath(import.meta.url), "case", String(groups), limit], { stdio: ["ignore", "pipe", "inherit"] }));
      } catch (error) {
        console.log(JSON.stringify({ groups, limit, error: `process ended: ${error.signal ?? error.status}` }));
      }
    }
  }
}
