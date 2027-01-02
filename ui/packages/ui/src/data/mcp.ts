// SPDX-License-Identifier: Apache-2.0
// The console's MCP page: the client configuration it offers to copy and the limits it lists, from the tool list the
// server checks (`apps/console/src/mcp-tools.json`, krishiv-mcp/tests/console_tools.rs).
import { bytes, count } from "./format";

/** One MCP tool as the console lists it. */
export type McpTool = {
  name: string;
  /** `read`, `run` or `control`. */
  class: string;
  /** Whether it returns rows; or the argument that makes it return them (`sample_rows`). */
  data: boolean | string;
  /** The setting that turns the tool on; `null` for a tool every server has. */
  switch: string | null;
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

/** The tools every server has, and the ones a setting turns on, grouped by that setting in the list's order. */
export function mcpToolGroups(tools: McpTool[]): { always: McpTool[]; switched: { setting: string; tools: McpTool[] }[] } {
  const switched: { setting: string; tools: McpTool[] }[] = [];
  for (const t of tools) {
    if (t.switch === null) continue;
    const group = switched.find((g) => g.setting === t.switch);
    if (group) group.tools.push(t);
    else switched.push({ setting: t.switch, tools: [t] });
  }
  return { always: tools.filter((t) => t.switch === null), switched };
}

/** What a tool's `data` value means, in words. */
export function returnsData(v: boolean | string): string {
  if (v === true) return "Rows";
  if (v === false) return "No rows";
  return `Rows with ${v}`;
}
