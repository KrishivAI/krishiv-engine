// SPDX-License-Identifier: Apache-2.0
// The console's MCP page: the client configuration it offers to copy and the limits it lists, from the tool list the
// server checks (`apps/console/src/mcp-tools.json`, krishiv-mcp/tests/console_tools.rs).
import { bytes, count } from "./format";

/** One MCP tool as the console lists it. */
export type McpTool = {
  name: string;
  /** ADR 0051 class: `read`, `run`, `write` or `memory`. */
  class: string;
  /** `no`, `yes`, or the argument that makes it return rows (`sample_rows`). */
  returns_data: string;
  /** `both`, `engine` or `platform`. */
  server: string;
  description: string;
};

/** The server's caps; a call may ask for less, never more. */
export type McpLimits = {
  max_rows: number;
  max_bytes: number;
  max_cell_chars: number;
  max_seconds: number;
  heavy_scan_bytes: number;
  running: number;
  queued: number;
};

/** The `mcpServers` entry that starts `krishiv mcp` over stdio, as the client's JSON configuration. */
export function mcpClientConfig(command: string, data: string): string {
  const entry = { command: command.trim() || "krishiv", args: ["mcp", "--data", data.trim() || "."] };
  return JSON.stringify({ mcpServers: { krishiv: entry } }, null, 2);
}

/** The limits as label and value lines, in the order the guide gives them. */
export function mcpLimitLines(l: McpLimits): { label: string; value: string }[] {
  const s = (n: number, one: string) => `${count(n)} ${n === 1 ? one : `${one}s`}`;
  return [
    { label: "Rows per result", value: count(l.max_rows) },
    { label: "Table text per result", value: bytes(l.max_bytes) },
    { label: "Characters per cell", value: `${count(l.max_cell_chars)}, then … (plan text: only the byte limit)` },
    { label: "Time per query", value: s(l.max_seconds, "second") },
    { label: "Scan estimate that needs allow_heavy", value: bytes(l.heavy_scan_bytes) },
    { label: "Queries at once", value: `${count(l.running)} running, ${count(l.queued)} waiting` },
  ];
}

/** What a tool's "returns data" value means, in words. */
export function returnsData(v: string): string {
  if (v === "yes") return "Rows";
  if (v === "no") return "No rows";
  return `Rows with ${v}`;
}
