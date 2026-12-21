<script lang="ts">
  // The console's page of one stream (T051a): `id` is the stream's name, or its id when it has none (the server
  // looks a name up first). The page polls every 5 s and hands each row to the shared view, which keeps the history.
  import { createQuery } from "@tanstack/svelte-query";
  import { api, ApiError, type Stream } from "../api";
  import { POLL_MS } from "@krishiv/ui/data/stream";
  import { StreamDetail } from "@krishiv/ui/views/stream-detail";

  let { id }: { id: string } = $props();

  const q = createQuery<Stream>(() => ({
    queryKey: ["stream", id],
    queryFn: () => api<Stream>(`/api/internal/streams/${encodeURIComponent(id)}`),
    refetchInterval: POLL_MS,
    // An unknown stream stays unknown: no retries on 404.
    retry: (n, e) => !(e instanceof ApiError && e.status === 404) && n < 2,
  }));
</script>

<p class="mb-3">
  <a class="inline-flex min-h-11 min-w-11 items-center underline underline-offset-4" href="#/streams">← Streams</a>
</p>
{#if q.isPending}
  <p class="text-muted-foreground">Loading…</p>
{:else if q.isError}
  {#if q.error instanceof ApiError && q.error.status === 404}
    <h1 class="mb-2 wrap-anywhere">{id}</h1>
    <p class="text-muted-foreground" data-not-found>No stream has this name or id; it may have ended and been forgotten.</p>
  {:else}
    <p class="text-error">Could not load the stream: {q.error.message}</p>
  {/if}
{:else}
  <!-- Pipelines have no page of their own until T056; the name is shown as text. -->
  <StreamDetail stream={q.data} polledAt={q.dataUpdatedAt} />
{/if}
