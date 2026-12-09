// SPDX-License-Identifier: Apache-2.0
// Generates docs/reference/javascript/ from the exports of src/index.ts with the TypeScript compiler API
// (no extra dependency). `--check` fails when the committed pages differ from a fresh run.
import { mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
import ts from "typescript";

const js = fileURLToPath(new URL("..", import.meta.url));
const out = fileURLToPath(new URL("../../docs/reference/javascript/", import.meta.url));

const config = ts.parseJsonConfigFileContent(
  ts.readConfigFile(`${js}tsconfig.json`, ts.sys.readFile).config,
  ts.sys,
  js,
);
const program = ts.createProgram([`${js}src/index.ts`], config.options);
const checker = program.getTypeChecker();
const entry = checker.getSymbolAtLocation(program.getSourceFile(`${js}src/index.ts`));

const doc = (symbol) => ts.displayPartsToString(symbol.getDocumentationComment(checker)).trim().replaceAll("\n", " ");
const typeText = (type, node) => checker.typeToString(type, node, ts.TypeFormatFlags.NoTruncation);
const flags = (node) => ts.getCombinedModifierFlags(node);

/** True for members that are not part of the public API. */
function hidden(symbol) {
  const d = symbol.declarations?.[0];
  if (d === undefined || symbol.name === "prototype" || symbol.flags & ts.SymbolFlags.TypeParameter) return true;
  if (ts.getJSDocTags(d).some((t) => t.tagName.text === "internal")) return true;
  // A `/** @internal */` comment on the same line as the member's name.
  if (d.getFullText().trimStart().startsWith("/** @internal")) return true;
  return (flags(d) & (ts.ModifierFlags.Private | ts.ModifierFlags.Protected)) !== 0;
}

/** The parameter list and return type, as written in the source where it is written. */
function signature(node) {
  const params = node.parameters.map((p) => {
    const optional = p.questionToken || p.initializer ? "?" : "";
    const type = p.type ? p.type.getText() : typeText(checker.getTypeAtLocation(p), p);
    return `${p.dotDotDotToken ? "..." : ""}${p.name.getText()}${optional}: ${type}`;
  });
  if (ts.isConstructorDeclaration(node)) return `(${params.join(", ")})`;
  const result = node.type
    ? node.type.getText()
    : typeText(checker.getReturnTypeOfSignature(checker.getSignatureFromDeclaration(node)), node);
  return `(${params.join(", ")}): ${result}`;
}

/** One line of TypeScript per overload or property of `symbol`. */
function lines(symbol, name) {
  return symbol.declarations.flatMap((d) => {
    if (ts.isConstructorDeclaration(d)) return [`constructor${signature(d)}`];
    if (ts.isMethodDeclaration(d) || ts.isMethodSignature(d) || ts.isFunctionDeclaration(d)) {
      return [`${flags(d) & ts.ModifierFlags.Static ? "static " : ""}${name}${signature(d)}`];
    }
    // A function-valued constant (`sum`, `avg`) reads best as a function.
    const type = checker.getTypeOfSymbolAtLocation(symbol, d);
    const [call] = type.getCallSignatures();
    if (ts.isVariableDeclaration(d) && call) {
      return [`${name}${checker.signatureToString(call, d, ts.TypeFormatFlags.NoTruncation)}`];
    }
    const readonly = flags(d) & ts.ModifierFlags.Readonly ? "readonly " : "";
    const optional = symbol.flags & ts.SymbolFlags.Optional ? "?" : "";
    const written = d.type?.getText();
    return [`${readonly}${name}${optional}: ${written ?? typeText(type, d)}`];
  });
}

const code = (body) => ["```ts", ...body, "```", ""];

function members(symbol) {
  const body = [];
  const notes = [];
  for (const m of [...(symbol.members?.values() ?? []), ...(symbol.exports?.values() ?? [])]) {
    if (hidden(m)) continue;
    const name = m.name.startsWith("__@asyncDispose") ? "[Symbol.asyncDispose]" : m.name;
    body.push(...lines(m, name));
    if (doc(m)) notes.push(`- \`${name === "__constructor" ? "constructor" : name}\`: ${doc(m)}`);
  }
  return [...code(body), ...(notes.length ? [...notes, ""] : [])];
}

const groups = { Classes: [], Functions: [], Interfaces: [], "Type aliases": [] };
const exported = checker.getExportsOfModule(entry).sort((a, b) => a.name.localeCompare(b.name, "en"));
for (const alias of exported) {
  const name = alias.name;
  const symbol = alias.flags & ts.SymbolFlags.Alias ? checker.getAliasedSymbol(alias) : alias;
  const head = [`### \`${name}\``, "", ...(doc(symbol) ? [doc(symbol), ""] : [])];
  if (symbol.flags & ts.SymbolFlags.Class) groups.Classes.push(...head, ...members(symbol));
  else if (symbol.flags & ts.SymbolFlags.Interface) groups.Interfaces.push(...head, ...members(symbol));
  else if (symbol.flags & ts.SymbolFlags.TypeAlias) {
    groups["Type aliases"].push(...head, ...code([`type ${name} = ${symbol.declarations[0].type.getText()}`]));
  } else groups.Functions.push(...head, ...code(lines(symbol, name)));
}

const page =
  [
    "---",
    'description: "The API of the @krishivai/krishiv npm package: sessions, DataFrames, columns, results and errors."',
    "---",
    "",
    "# JavaScript and TypeScript API",
    "",
    "<!-- @generated by `npm run docs` in js/; do not edit. -->",
    "",
    "Everything the `@krishivai/krishiv` package exports. Start with the [JavaScript guide](../../get-started/javascript.md).",
    "",
    ...Object.entries(groups).flatMap(([title, body]) => (body.length ? [`## ${title}`, "", ...body] : [])),
  ]
    .join("\n")
    .trimEnd() + "\n";

const pages = { "index.md": page, "_meta.json": '{\n  "index": "JavaScript API"\n}\n' };
if (process.argv.includes("--check")) {
  const stale = Object.entries(pages).filter(([name, text]) => {
    try {
      return readFileSync(out + name, "utf8") !== text;
    } catch {
      return true;
    }
  });
  if (stale.length > 0) {
    const names = stale.map(([name]) => name).join(", ");
    console.error(`docs/reference/javascript/ is stale (${names}): run \`npm run docs\` in js/`);
    process.exitCode = 1;
  }
} else {
  mkdirSync(out, { recursive: true });
  for (const [name, text] of Object.entries(pages)) writeFileSync(out + name, text);
}
