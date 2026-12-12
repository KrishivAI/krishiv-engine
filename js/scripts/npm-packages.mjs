// SPDX-License-Identifier: Apache-2.0
// Packs the npm packages of `@krishivai/krishiv` (design/node-engine-napi.md; publish-js.yml). Nothing is published here.
//
//   node scripts/npm-packages.mjs platform <platform> <krishiv.node> <out dir>
//       packs `@krishivai/engine-<platform>` (js/npm/<platform>) with the given addon binary and the
//       THIRD-PARTY-NOTICES.txt beside it (.github/scripts/third_party_notices.py for krishiv-node)
//   node scripts/npm-packages.mjs main <out dir>
//       packs `@krishivai/krishiv` itself (run `npm run build` first), its optionalDependencies naming every platform package
//
// The version of every package is the one of js/package.json (kept by `cargo xtask release-bump`): the platform
// manifests carry 0.0.0 and are stamped here, so the packages always go out in lockstep, which the loader checks.
import { execFileSync } from "node:child_process";
import { copyFileSync, cpSync, existsSync, mkdirSync, mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const js = resolve(fileURLToPath(new URL("..", import.meta.url)));
const readJson = (p) => JSON.parse(readFileSync(p, "utf8"));
const writeJson = (p, v) => writeFileSync(p, `${JSON.stringify(v, null, 2)}\n`);
const version = readJson(join(js, "package.json")).version;

/** The platforms, one directory each under js/npm. */
function platforms() {
  return readdirSync(join(js, "npm"), { withFileTypes: true })
    .filter((d) => d.isDirectory())
    .map((d) => d.name)
    .sort();
}

/** `npm pack` of `dir` into `out`; prints and returns the tarball's path. */
function pack(dir, out, legal = LEGAL) {
  mkdirSync(out, { recursive: true });
  const name = execFileSync("npm", ["pack", "--pack-destination", resolve(out)], { cwd: dir, encoding: "utf8" })
    .trim()
    .split("\n")
    .pop();
  const path = join(resolve(out), name);
  // Apache-2.0 section 4: the License and the NOTICE travel with every redistribution.
  const entries = execFileSync("tar", ["-tzf", path], { encoding: "utf8" }).split("\n");
  for (const f of legal) {
    if (!entries.includes(`package/${f}`)) throw new Error(`${path} has no ${f}`);
  }
  console.log(path);
  return path;
}

/** The repository's license files, copied into every package. */
const LEGAL = ["LICENSE", "NOTICE"];
/** The third-party notices of an addon, in every platform package. */
const NOTICES = "THIRD-PARTY-NOTICES.txt";

function copyLegal(dir) {
  for (const f of LEGAL) copyFileSync(join(js, "..", f), join(dir, f));
}

function packPlatform(platform, binary, out) {
  const src = join(js, "npm", platform);
  if (!existsSync(join(src, "package.json"))) throw new Error(`unknown platform ${platform} (no js/npm/${platform})`);
  if (!existsSync(binary)) throw new Error(`no addon binary at ${binary}`);
  // The addon links third-party crates statically: their licenses travel with it.
  const notices = join(dirname(binary), NOTICES);
  if (!existsSync(notices)) throw new Error(`no ${NOTICES} beside ${binary}`);
  return staged(`krishiv-${platform}-`, (dir) => {
    cpSync(src, dir, { recursive: true });
    const pkg = readJson(join(dir, "package.json"));
    pkg.version = version;
    writeJson(join(dir, "package.json"), pkg);
    copyFileSync(binary, join(dir, "krishiv.node"));
    copyFileSync(notices, join(dir, NOTICES));
    copyLegal(dir);
    return pack(dir, out, [...LEGAL, NOTICES]);
  });
}

/** `f` of a fresh staging directory, removed afterwards (the tarball is written outside it). */
function staged(prefix, f) {
  const dir = mkdtempSync(join(tmpdir(), prefix));
  try {
    return f(dir);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
}

function packMain(out) {
  if (!existsSync(join(js, "dist", "index.js"))) throw new Error("no js/dist: run `npm run build` first");
  return staged("krishiv-main-", (dir) => {
    for (const f of ["package.json", "README.md", "dist"]) cpSync(join(js, f), join(dir, f), { recursive: true });
    copyLegal(dir);
    const pkg = readJson(join(dir, "package.json"));
    // Added only at pack time: the platform packages are not on the registry before the first publish, so a
    // committed entry would break `npm ci` in the repository.
    pkg.optionalDependencies = {
      ...pkg.optionalDependencies,
      ...Object.fromEntries(platforms().map((p) => [`@krishivai/engine-${p}`, version])),
    };
    writeJson(join(dir, "package.json"), pkg);
    return pack(dir, out);
  });
}

const [cmd, ...args] = process.argv.slice(2);
if (cmd === "platform" && args.length === 3) packPlatform(args[0], resolve(args[1]), args[2]);
else if (cmd === "main" && args.length === 1) packMain(args[0]);
else if (cmd === "list" && args.length === 0) console.log(platforms().join("\n"));
else {
  console.error("usage: npm-packages.mjs platform <platform> <krishiv.node> <out dir> | main <out dir> | list");
  process.exit(2);
}
