<script lang="ts">
  // The console's list of materialized views (T051b, design/0.4-console-streams-mvs.md §3, §5): failed ones first,
  // as the server orders them. Reason and error texts are shown as text, never markup.
  import { createQuery } from "@tanstack/svelte-query";
  import { api, type MaterializedView } from "../api";
  import { count, when } from "@krishiv/ui/data/format";
  import { MV_POLL_MS, mvHref, mvStateVariant, reasonWords } from "@krishiv/ui/data/mv";
  import { pipelineHref } from "@krishiv/ui/data/pipeline";
  import { Badge } from "@krishiv/ui/components/badge";
  import ResponsiveTable, { type Column } from "@krishiv/ui/components/responsive-table";

  const q = createQuery<{ mvs: MaterializedView[]; truncated: boolean }>(() => ({
    queryKey: ["mvs"],
    queryFn: () => api("/api/internal/mvs"),
    refetchInterval: MV_POLL_MS,
  }));

  const rows = $derived(q.data?.mvs ?? []);
  const failed = $derived(rows.filter((m) => m.state === "failed").length);
  const ms = (n: number | null | undefined) => (n === null || n === undefined ? "–" : `${count(n)} ms`);

  const columns: Column[] = [
    { key: "mv", label: "Materialized view", title: true },
    { key: "state", label: "State" },
    { key: "lag", label: "Freshness lag", num: true },
    { key: "last", label: "Last refresh", wrap: true },
    { key: "sources", label: "Sources", num: true },
  ];
</script>

<h1 class="mb-4">Materialized views</h1>
{#if q.data}
  <p class="mb-3 text-muted-foreground" data-mv-count>
    {count(rows.length)} listed{#if failed}{` · ${count(failed)} failed`}{/if}
  </p>
{/if}
{#if q.isPending}
  <p class="text-muted-foreground">Loading…</p>
{:else if q.isError}
  <p class="text-error">Could not load materialized views: {q.error.message}</p>
{:else}
  <ResponsiveTable {columns} {rows} rowKey={(m) => m.name} empty="No materialized view has been created.">
    {#snippet cell(m, c)}
      {#if c.key === "mv"}
        <a class="inline-flex min-h-10 items-center font-medium pointer-coarse:min-h-11 wrap-anywhere underline underline-offset-4" href={mvHref(m.name)}>{m.name}</a>
        {#if m.pipeline}<div class="text-xs text-muted-foreground wrap-anywhere">pipeline <a class="inline-flex min-h-10 items-center pointer-coarse:min-h-11 pointer-coarse:min-w-11 underline underline-offset-4" href={pipelineHref(m.pipeline)}>{m.pipeline}</a></div>{/if}
        <div class="text-xs text-muted-foreground">next refresh {m.refresh_mode}</div>
      {:else if c.key === "state"}
        <Badge variant={mvStateVariant(m.state)}>{m.state}</Badge>
        {#if m.error || m.error_class}<div class="text-xs break-words whitespace-pre-wrap text-error" data-mv-error>{m.error ?? m.error_class}</div>{/if}
      {:else if c.key === "lag"}{ms(m.freshness_lag_ms)}
      {:else if c.key === "last"}
        {#if m.last_refresh_at}
          {when(m.last_refresh_at)}{#if m.last_refresh_kind}{` · ${m.last_refresh_kind}`}{/if}
          {#if m.last_refresh_reason || m.last_refresh_reason_text}
            <div class="text-xs break-words whitespace-pre-wrap text-muted-foreground" data-last-reason>
              {reasonWords(m.last_refresh_reason, m.last_refresh_reason_text)}
            </div>
          {/if}
        {:else}<span class="text-muted-foreground">never</span>{/if}
      {:else}{count(m.sources.length)}
      {/if}
    {/snippet}
  </ResponsiveTable>
  {#if q.data?.truncated}
    <p class="mt-2 text-sm text-muted-foreground" data-truncated>At most 1,000 materialized views are listed, failed ones first.</p>
  {/if}
{/if}
