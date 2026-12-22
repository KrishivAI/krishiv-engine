// SPDX-License-Identifier: Apache-2.0
import { describe, expect, it } from "vitest";
import tools from "../../../../apps/console/src/mcp-tools.json";
import { mcpClientConfig, mcpLimitLines, mcpToolGroups, returnsData, type McpLimits, type McpTool } from "./mcp";

describe("mcpClientConfig", () => {
  it("starts krishiv mcp over stdio with the data directory", () => {
    expect(JSON.parse(mcpClientConfig("/opt/krishiv", "/tmp/shop"))).toEqual({
      mcpServers: { krishiv: { command: "/opt/krishiv", args: ["mcp", "--data", "/tmp/shop"] } },
    });
  });
  it("falls back to the binary on PATH and the current directory", () => {
    expect(JSON.parse(mcpClientConfig("  ", "")).mcpServers.krishiv).toEqual({
      command: "krishiv",
      args: ["mcp", "--data", "."],
    });
  });
  it("escapes a path a JSON string cannot hold as is", () => {
    const text = mcpClientConfig("krishiv", 'C:\\data\\"x"');
    expect(JSON.parse(text).mcpServers.krishiv.args[2]).toBe('C:\\data\\"x"');
  });
});

describe("mcpLimitLines", () => {
  it("words the server's caps", () => {
    const lines = mcpLimitLines(tools.limits as McpLimits);
    expect(lines.map((l) => l.value)).toEqual([
      "1,000",
      "195.3 KiB",
      "500, then … (plan text: only the byte limit)",
      "30 seconds",
      "1.0 GiB",
      "1 running, 4 waiting",
    ]);
  });
});

describe("mcp-tools.json", () => {
  it("lists each tool once with the fields the page shows", () => {
    const list = tools.tools as McpTool[];
    expect(new Set(list.map((t) => t.name)).size).toBe(list.length);
    for (const t of list) {
      expect(["read", "run", "control"]).toContain(t.class);
      expect(["both", "engine", "platform"]).toContain(t.server);
      expect(t.description).not.toBe("");
      expect(t.data === "" || t.switch === "").toBe(false);
      // A tool that changes something is never on by default.
      if (t.class === "control") expect(t.switch).not.toBeNull();
    }
  });
  it("puts the tools a setting turns on in a group of their own", () => {
    const tool = (name: string, on: string | null): McpTool => ({
      name,
      class: on ? "control" : "read",
      data: false,
      switch: on,
      server: "engine",
      description: name,
    });
    const [a, b, c, d] = [tool("a", null), tool("b", "x.on"), tool("c", null), tool("d", "x.on")];
    expect(mcpToolGroups([a, b, c, d])).toEqual({ always: [a, c], switched: [{ setting: "x.on", tools: [b, d] }] });
    expect(mcpToolGroups([a]).switched).toEqual([]);
  });
  it("words data", () => {
    expect(returnsData(true)).toBe("Rows");
    expect(returnsData(false)).toBe("No rows");
    expect(returnsData("sample_rows")).toBe("Rows with sample_rows");
  });
});
