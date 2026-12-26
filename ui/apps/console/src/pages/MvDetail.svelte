<script lang="ts">
  // The console's page of one materialized view (T051b): `name` is its three-part name. The page polls the MV and
  // its refreshes, and reads the MV list to know which sources are MVs (those link to their own page).
  import { createQuery } from "@tanstack/svelte-query";
  import { api, ApiError, endsView, type MaterializedView, type MaterializedViewDetail, type MvRefresh } from "../api";
  import { MV_POLL_MS } from "@krishiv/ui/data/mv";
  import { pipelineHref } from "@krishiv/ui/data/pipeline";
  import { MvDetail } from "@krishiv/ui/views/mv-detail";

  let { name }: { name: string } = $props();

  const noRetryOn404 = (n: number, e: Error) => !(e instanceof ApiError && e.status === 404) && n < 2;
  const base = $derived(`/api/internal/mvs/${encodeURIComponent(name)}`);

  const q = createQuery<MaterializedViewDetail>(() => ({
    queryKey: ["mv", name],
    queryFn: () => api<MaterializedViewDetail>(base),
    refetchInterval: MV_POLL_MS,
    retry: noRetryOn404,
  }));
  const refreshes = createQuery<{ refreshes: MvRefresh[] }>(() => ({
    queryKey: ["mv-refreshes", name],
    queryFn: () => api(`${base}/refreshes`),
    refetchInterval: MV_POLL_MS,
    retry: noRetryOn404,
  }));
  const list = createQuery<{ mvs: MaterializedView[]; truncated: boolean }>(() => ({
    queryKey: ["mvs"],
    queryFn: () => api("/api/internal/mvs"),
    refetchInterval: MV_POLL_MS,
  }));
  // Until the list arrives, the downstream MVs (MVs by definition) still link; sources wait for it.
  const mvNames = $derived(new Set([...(list.data?.mvs.map((m) => m.name) ?? []), ...(q.data?.downstream ?? [])]));
</script>

<p class="mb-3">
  <a class="inline-flex min-h-11 min-w-11 items-center underline underline-offset-4" href="#/mvs">← Materialized views</a>
</p>
{#if q.data && !endsView(q.error)}
  {#if q.isError}
    <p class="mb-3 text-error" role="status" data-stale>Out of date, trying again: {q.error.message}</p>
  {/if}
  <MvDetail
    mv={q.data}
    refreshes={refreshes.data?.refreshes ?? null}
    refreshesError={refreshes.isError ? refreshes.error.message : null}
    {mvNames}
    {pipelineHref}
  />
{:else if q.isPending}
  <p class="text-muted-foreground">Loading…</p>
{:else if q.isError}
  {#if q.error instanceof ApiError && q.error.status === 404}
    <h1 class="mb-2 wrap-anywhere">{name}</h1>
    <p class="text-muted-foreground" data-not-found>No materialized view has this name; it may have been dropped.</p>
  {:else}
    <p class="text-error">Could not load the materialized view: {q.error.message}</p>
  {/if}
{/if}
