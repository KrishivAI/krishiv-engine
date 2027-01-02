<script lang="ts">
  // One materialized view's page (T051b, design/0.4-console-streams-mvs.md §5), shared by the engine console and,
  // later, the platform: a header (state, refresh mode, freshness lag, the last refresh and its reason), the refresh
  // history, and the graph one level each way (sources → this MV → the MVs that read it). Below 640 px the graph is
  // an indented list. Reason and error texts are the server's and are shown as text, never markup.
  import type { MaterializedViewDetail, MvRefresh } from "../../data/types";
  import { bytes, count, when } from "../../data/format";
  import { mvGraph, mvStateVariant, reasonWords, type GraphNode } from "../../data/mv";
  import { Badge } from "../../components/badge";
  import ResponsiveTable, { type Column } from "../../components/responsive-table";

  let {
    mv,
    refreshes,
    refreshesError = null,
    mvNames = null,
    pipelineHref = null,
  }: {
    mv: MaterializedViewDetail;
    /** Newest first; `null` until they have loaded. */
    refreshes: MvRefresh[] | null;
    /** Why the last read of the refreshes failed; what loaded before it stays shown. */
    refreshesError?: string | null;
    /** The names known to be MVs, whose nodes link to their page; `null` links none (the embedded view). */
    mvNames?: ReadonlySet<string> | null;
    /** The address of a pipeline's page; `null` shows the pipeline's name without a link. */
    pipelineHref?: ((name: string) => string) | null;
  } = $props();

  const ms = (n: number | null | undefined) => (n === null || n === undefined ? "–" : `${count(n)} ms`);
  // In the embedded view (`mvNames` null) no node links: the link opens this MV only.
  const graph = $derived.by(() => {
    const g = mvGraph(mv.name, mv.sources, mv.downstream, mvNames ?? new Set<string>());
    return mvNames ? g : { ...g, downstream: g.downstream.map((n) => ({ ...n, href: null })) };
  });

  const columns: Column[] = [
    { key: "started", label: "Started", title: true },
    { key: "kind", label: "Kind" },
    { key: "reason", label: "Reason", wrap: true },
    { key: "rows", label: "Rows", num: true },
    { key: "duration", label: "Duration", num: true },
  ];
  const signed = (ins: number | null | undefined, del: number | null | undefined) =>
    ins == null && del == null ? "–" : `+${count(ins ?? 0)} / −${count(del ?? 0)}`;
</script>

{#snippet node(n: GraphNode, self = false)}
  {#if n.href}
    <a class="inline-flex min-h-10 items-center pointer-coarse:min-h-11 wrap-anywhere underline underline-offset-4" href={n.href}>{n.name}</a>
  {:else}
    <span class={self ? "font-semibold wrap-anywhere" : "wrap-anywhere"}>{n.name}</span>
  {/if}
{/snippet}

<header class="mb-4">
  <h1 class="mb-2 wrap-anywhere">{mv.name}</h1>
  <div class="flex flex-wrap items-center gap-x-4 gap-y-2 text-muted-foreground">
    <Badge variant={mvStateVariant(mv.state)}>{mv.state}</Badge>
    <span data-refresh-mode>next refresh {mv.refresh_mode}</span>
    <span data-freshness>lag {ms(mv.freshness_lag_ms)}</span>
  </div>
  <dl class="mt-2 grid grid-cols-[auto_minmax(0,1fr)] gap-x-3 gap-y-1 text-sm">
    <dt class="text-muted-foreground">Last refresh</dt>
    <dd>
      {#if mv.last_refresh_at}{when(mv.last_refresh_at)}{#if mv.last_refresh_kind}{` · ${mv.last_refresh_kind}`}{/if}{:else}never{/if}
    </dd>
    {#if mv.last_refresh_reason || mv.last_refresh_reason_text}
      <dt class="text-muted-foreground">Why</dt>
      <dd class="whitespace-pre-wrap wrap-anywhere" data-last-reason>{reasonWords(mv.last_refresh_reason, mv.last_refresh_reason_text)}</dd>
    {/if}
    <dt class="text-muted-foreground">Size</dt>
    <dd>{count(mv.row_count)} rows · {bytes(mv.size_bytes)}</dd>
    {#if mv.pipeline}
      <dt class="text-muted-foreground">Pipeline</dt>
      <dd class="wrap-anywhere" data-pipeline>
        {#if pipelineHref}
          <a class="inline-flex min-h-10 items-center pointer-coarse:min-h-11 pointer-coarse:min-w-11 underline underline-offset-4" href={pipelineHref(mv.pipeline)}>{mv.pipeline}</a>
        {:else}{mv.pipeline}{/if}
      </dd>
    {/if}
  </dl>
  {#if mv.error || mv.error_class}
    <p class="mt-3 break-words whitespace-pre-wrap text-error" data-mv-error>{mv.error ?? mv.error_class}</p>
  {/if}
</header>

<section class="mb-6" aria-labelledby="mv-graph">
  <h2 id="mv-graph" class="mb-2 text-base">Lineage</h2>
  <!-- Columns from 640 px; below, the same nodes as an indented list. -->
  <div class="hidden grid-cols-[1fr_auto_1fr_auto_1fr] items-center gap-3 min-[640px]:grid" data-mv-graph="columns">
    <ul class="m-0 flex list-none flex-col gap-1 p-0" aria-label="Sources">
      {#each graph.sources as n (n.name)}<li class="rounded-md border border-border bg-card px-3 py-1">{@render node(n)}</li>{:else}<li class="text-muted-foreground">no sources</li>{/each}
    </ul>
    <span aria-hidden="true" class="text-muted-foreground">→</span>
    <div class="rounded-md border border-primary bg-card px-3 py-2">{@render node(graph.self, true)}</div>
    <span aria-hidden="true" class="text-muted-foreground">→</span>
    <ul class="m-0 flex list-none flex-col gap-1 p-0" aria-label="Read by">
      {#each graph.downstream as n (n.name)}<li class="rounded-md border border-border bg-card px-3 py-1">{@render node(n)}</li>{:else}<li class="text-muted-foreground">no MV reads it</li>{/each}
    </ul>
  </div>
  <ul class="m-0 list-none p-0 min-[640px]:hidden" data-mv-graph="list">
    <li class="text-sm text-muted-foreground">Sources</li>
    {#each graph.sources as n (n.name)}<li class="pl-4">{@render node(n)}</li>{:else}<li class="pl-4 text-muted-foreground">none</li>{/each}
    <li class="pl-4">↓</li>
    <li class="pl-8">{@render node(graph.self, true)}</li>
    <li class="pl-8">↓</li>
    <li class="pl-8 text-sm text-muted-foreground">Read by</li>
    {#each graph.downstream as n (n.name)}<li class="pl-12">{@render node(n)}</li>{:else}<li class="pl-12 text-muted-foreground">no MV</li>{/each}
  </ul>
</section>

<h2 class="mb-2 text-base">Refreshes</h2>
{#if refreshesError !== null}
  <p class="mb-2 text-error" role="status" data-refreshes-error>Could not load the refreshes: {refreshesError}</p>
{/if}
{#if refreshes === null}
  {#if refreshesError === null}<p class="text-muted-foreground">Loading…</p>{/if}
{:else}
  <ResponsiveTable {columns} rows={refreshes} rowKey={(r) => r.refresh_id} empty="This MV has not been refreshed yet.">
    {#snippet cell(r, c)}
      {#if c.key === "started"}{when(r.started_at)}
      {:else if c.key === "kind"}{r.kind}
      {:else if c.key === "reason"}
        <span class="break-words whitespace-pre-wrap" data-reason>{reasonWords(r.reason, r.reason_text)}</span>
        {#if r.error || r.error_class}<div class="text-xs break-words whitespace-pre-wrap text-error" data-refresh-error>{r.error ?? r.error_class}</div>{/if}
      {:else if c.key === "rows"}{signed(r.rows_inserted, r.rows_deleted)}
      {:else}{r.finished_at ? ms(r.duration_ms) : "running"}
      {/if}
    {/snippet}
  </ResponsiveTable>
  <p class="mt-2 text-sm text-muted-foreground">The last 100 refreshes, newest first.</p>
{/if}
