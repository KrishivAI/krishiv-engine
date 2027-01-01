// SPDX-License-Identifier: Apache-2.0
// The declarations of the column and function surface, pinned in `public-api.d.ts.txt` (ADR 0063).
// `UPDATE_PUBLIC_API=1 npm test` rewrites the snapshot.
import { readFileSync, readdirSync, writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import ts from "typescript";
import { expect, it } from "vitest";

const root = fileURLToPath(new URL("..", import.meta.url));

function declarations(): string {
  const generated = readdirSync(`${root}src/functions/generated`).sort().map((f) => `functions/generated/${f}`);
  const files = ["index.ts", "dataframe.ts", "udf.ts", "functions/support.ts", "functions/generated.ts", "functions/lambda.ts", ...generated];
  const config = ts.parseJsonConfigFileContent(
    ts.readConfigFile(`${root}tsconfig.json`, ts.sys.readFile).config,
    ts.sys,
    root,
  );
  const program = ts.createProgram(files.map((f) => `${root}src/${f}`), {
    ...config.options,
    noEmit: false,
    declaration: true,
    emitDeclarationOnly: true,
    declarationMap: false,
    rootDir: `${root}src`,
    outDir: `${root}.api`,
  });
  let out = "";
  for (const f of files) {
    program.emit(
      program.getSourceFile(`${root}src/${f}`),
      (_path, text) => {
        out += `// ---- ${f.replace(/\.ts$/, ".d.ts")}\n${text}`;
      },
      undefined,
      true,
    );
  }
  return out;
}

it("the public declarations match public-api.d.ts.txt", () => {
  const path = `${root}public-api.d.ts.txt`;
  const actual = declarations();
  if (process.env["UPDATE_PUBLIC_API"]) writeFileSync(path, actual);
  expect(actual).toBe(readFileSync(path, "utf8"));
}, 60_000);
