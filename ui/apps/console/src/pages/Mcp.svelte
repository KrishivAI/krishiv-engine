<script lang="ts">
  // The MCP page (T051c, design/0.4-console-streams-mvs.md §7): what `krishiv mcp` offers an agent, how a client
  // starts it, and the limits it holds. Static: it makes no request; the tool list is checked against the server by
  // krishiv-mcp/tests/console_tools.rs.
  import { Badge } from "@krishiv/ui/components/badge";
  import { Button } from "@krishiv/ui/components/button";
  import { fieldClass } from "@krishiv/ui/components/input";
  import ResponsiveTable, { type Column } from "@krishiv/ui/components/responsive-table";
  import { mcpClientConfig, mcpLimitLines, mcpToolGroups, returnsData, type McpLimits, type McpTool } from "@krishiv/ui/data/mcp";
  import { cn } from "@krishiv/ui/utils";
  import file from "../mcp-tools.json";

  const { always, switched } = mcpToolGroups(file.tools as McpTool[]);
  const limits = mcpLimitLines(file.limits as McpLimits);

  let command = $state("krishiv");
  let data = $state("/path/to/data");
  const config = $derived(mcpClientConfig(command, data));

  // "Copied" is shown and announced for 2 s; with no clipboard (an insecure origin) the text stays selectable.
  let copied = $state(false);
  let timer: ReturnType<typeof setTimeout> | undefined;
  async function copy() {
    try {
      await navigator.clipboard.writeText(config);
    } catch {
      return;
    }
    copied = true;
    clearTimeout(timer);
    timer = setTimeout(() => (copied = false), 2000);
  }
  $effect(() => () => clearTimeout(timer));

  const columns: Column[] = [
    { key: "name", label: "Tool", title: true },
    { key: "description", label: "What it does", wrap: true },
    { key: "returns", label: "Returns" },
    { key: "class", label: "Class" },
  ];
</script>

<h1 class="mb-4">MCP</h1>
<p class="mb-6 max-w-[72ch] wrap-anywhere text-muted-foreground">
  <code>krishiv mcp</code> lets an AI agent query a directory of tables through the Model Context Protocol. The client
  starts it over stdio; it reads only the directory given in <code>--data</code> and never writes.
</p>

<section class="mb-8" aria-labelledby="mcp-config">
  <h2 id="mcp-config" class="mb-3">Client configuration</h2>
  <div class="mb-3 grid gap-3 sm:grid-cols-2">
    <label class="block">
      <span class="mb-1 block text-sm font-medium">Path to the krishiv binary</span>
      <input class={cn(fieldClass, "w-full")} bind:value={command} spellcheck="false" autocomplete="off" />
    </label>
    <label class="block">
      <span class="mb-1 block text-sm font-medium">Data directory</span>
      <input class={cn(fieldClass, "w-full")} bind:value={data} spellcheck="false" autocomplete="off" />
    </label>
  </div>
  <pre class="mono mb-2 max-w-full overflow-x-auto rounded-md border bg-muted p-3 text-sm"><code>{config}</code></pre>
  <div class="flex items-center gap-3">
    <Button variant="outline" onclick={copy}>Copy configuration</Button>
    <span class="text-sm text-muted-foreground" aria-live="polite">{copied ? "Copied" : ""}</span>
  </div>
  <p class="mt-2 max-w-[72ch] wrap-anywhere text-sm text-muted-foreground">
    Put it in the client's MCP settings. The binary needs the <code>mcp</code> feature
    (<code>cargo build --release -p krishiv-cli --features mcp</code>).
  </p>
</section>

<section class="mb-8" aria-labelledby="mcp-limits">
  <h2 id="mcp-limits" class="mb-3">Limits</h2>
  <dl class="mb-3 grid max-w-3xl gap-x-6 gap-y-2 sm:grid-cols-[auto_1fr]">
    {#each limits as l (l.label)}
      <dt class="text-text-2">{l.label}</dt>
      <dd class="mono wrap-anywhere">{l.value}</dd>
    {/each}
  </dl>
  <ul class="max-w-[72ch] list-disc space-y-1 pl-5 text-sm wrap-anywhere">
    <li>A call may lower the row, byte and time caps, never raise them.</li>
    <li>A query estimated to scan the gate or more runs only when the call sets <code>allow_heavy</code>.</li>
    <li>With every place in the queue taken, a call fails with <code>KRISHIV_MCP_QUEUE_FULL</code>.</li>
    <li>Anything but one read statement fails with <code>KRISHIV_MCP_STATEMENT_NOT_ALLOWED</code>.</li>
    <li>A link that leaves <code>--data</code> is not served; <code>list_tables</code> names it.</li>
    <li>It will not run as root unless started with <code>--allow-root</code>.</li>
  </ul>
</section>

<section aria-labelledby="mcp-tools">
  <h2 id="mcp-tools" class="mb-3">Tools</h2>
  <p class="mb-3 max-w-[72ch] wrap-anywhere text-sm text-muted-foreground">
    Result cells reach the model as text marked as data. Point <code>--data</code> only at tables you are willing to show
    the agent and its provider.
  </p>
  {@render table(always)}
  {#each switched as g (g.setting)}
    <h3 class="mt-6 mb-2">Off until turned on</h3>
    <p class="mb-3 max-w-[72ch] wrap-anywhere text-sm text-muted-foreground">
      The server offers these only when <code>{g.setting}</code> is set.
    </p>
    {@render table(g.tools)}
  {/each}
</section>

{#snippet table(rows: McpTool[])}
  <ResponsiveTable {columns} {rows} rowKey={(t) => t.name} empty="No tools.">
    {#snippet cell(t, c)}
      {#if c.key === "name"}<span class="mono wrap-anywhere">{t.name}</span>
      {:else if c.key === "description"}<span class="wrap-anywhere">{t.description}</span>
      {:else if c.key === "returns"}{returnsData(t.data)}
      {:else}<Badge>{t.class}</Badge>{/if}
    {/snippet}
  </ResponsiveTable>
{/snippet}
