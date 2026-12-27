// SPDX-License-Identifier: Apache-2.0
// The WebAssembly module gives the native parser's answers, needs nothing from the page, and
// stays within its size budget.
//
//   cargo build -p krishiv-sql-wasm --target wasm32-unknown-unknown --profile dist
//   cargo run -p krishiv-sql-wasm --example answers > answers.jsonl
//   node crates/krishiv-sql-wasm/tests/module.mjs <module.wasm> answers.jsonl
import assert from "node:assert/strict";
import { createReadStream, readFileSync } from "node:fs";
import { createInterface } from "node:readline";
import { brotliCompressSync, constants } from "node:zlib";

const MAX_BROTLI_BYTES = 1_000_000;

const [modulePath, answersPath] = process.argv.slice(2);
assert.ok(modulePath && answersPath, "usage: module.mjs <module.wasm> <answers.jsonl>");

const bytes = readFileSync(modulePath);
const brotli = brotliCompressSync(bytes, {
  params: { [constants.BROTLI_PARAM_SIZE_HINT]: bytes.length },
}).length;
console.log(`size: ${bytes.length} bytes, ${brotli} with brotli`);
assert.ok(brotli <= MAX_BROTLI_BYTES, `over the budget of ${MAX_BROTLI_BYTES} bytes with brotli`);

const module = new WebAssembly.Module(bytes);
assert.deepEqual(WebAssembly.Module.imports(module), []);
const { memory, alloc, free, parse } = new WebAssembly.Instance(module, {}).exports;

function put(text) {
  const utf8 = new TextEncoder().encode(text);
  const at = alloc(utf8.length);
  assert.notEqual(at, 0);
  // A view is made after each call: the memory's buffer is replaced when it grows.
  new Uint8Array(memory.buffer, at, utf8.length).set(utf8);
  return [at, utf8.length];
}

function check(sql, conf, release) {
  const text = put(sql);
  const settings = put(conf);
  const at = parse(...text, ...settings, release);
  assert.notEqual(at, 0);
  const length = new DataView(memory.buffer).getUint32(at, true);
  const answer = new TextDecoder().decode(new Uint8Array(memory.buffer, at + 4, length));
  free(at, 4 + length);
  free(...text);
  free(...settings);
  return JSON.parse(answer);
}

// Half of a surrogate pair is one unit in JavaScript and becomes U+FFFD, also one unit, so the
// places after it still fit the page's string.
const lone = "SELECT '\ud83d' 1 2";
const [error] = check(lone, "", 43).errors;
assert.equal(lone.slice(error.start, error.end), "1");

let cases = 0;
let errors = 0;
let refused = 0;
let slowest = 0;
for await (const line of createInterface({ input: createReadStream(answersPath) })) {
  const { sql, conf, release, answer } = JSON.parse(line);
  const start = performance.now();
  let got;
  try {
    got = check(sql, conf, release);
  } catch (e) {
    throw new Error(`release ${release}, ${sql.length} units: ${sql.slice(0, 200)}`, { cause: e });
  }
  slowest = Math.max(slowest, performance.now() - start);
  assert.deepEqual(got, JSON.parse(answer), `release ${release}: ${sql.slice(0, 200)}`);
  cases += 1;
  // Equal to the native answer, so a refusal here is one the native parser gives too.
  if (got.refused === undefined) errors += got.errors.length;
  else refused += 1;
}
assert.ok(
  cases > 1000 && errors > 100 && refused > 0,
  `too few cases: ${cases}, ${errors} errors, ${refused} refused`,
);
console.log(`${cases} cases equal, ${errors} errors, ${refused} refused, slowest ${slowest.toFixed(0)} ms, memory ${memory.buffer.byteLength >> 20} MiB`);
