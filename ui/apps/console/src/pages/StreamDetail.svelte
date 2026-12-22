<script lang="ts">
  // The console's page of one stream (T051a): `id` is the stream's name, or its id when it has none (the server
  // looks a name up first). The page polls every 5 s and hands each row to the shared view, which keeps the history.
  // `embed` (T056): the embedded view reads through its signed link (a stream's, or its pipeline's), where `id` is
  // always the stream's id, and shows no navigation. A link refused on the first read is not valid; one refused
  // later has expired: the last values stay, greyed, and the page stops asking.
  import { createQuery } from "@tanstack/svelte-query";
  import { api, ApiError, endsView, type Stream } from "../api";
  import { pipelineHref } from "@krishiv/ui/data/pipeline";
  import { POLL_MS } from "@krishiv/ui/data/stream";
  import { StreamDetail } from "@krishiv/ui/views/stream-detail";
  import { embedParams, type EmbedLink } from "../embed";

  let { id, embed = null }: { id: string; embed?: EmbedLink | null } = $props();

  const refused = (e: unknown) => e instanceof ApiError && e.status === 401;

  const q = createQuery<Stream>(() => ({
    queryKey: ["stream", id, embed !== null],
    queryFn: () =>
      api<Stream>(
        embed
          ? `/api/internal/embed/streams/${encodeURIComponent(id)}?${embedParams(embed)}`
          : `/api/internal/streams/${encodeURIComponent(id)}`,
      ),
    refetchInterval: (query) => (embed && refused(query.state.error) ? false : POLL_MS),
    // An unknown stream stays unknown: no retries on 404.
    retry: (n, e) => !(e instanceof ApiError && (e.status === 404 || e.status === 401)) && n < 2,
  }));
  const expired = $derived(embed !== null && q.data !== undefined && refused(q.error));
</script>

{#if !embed}
  <p class="mb-3">
    <a class="inline-flex min-h-11 min-w-11 items-center underline underline-offset-4" href="#/streams">← Streams</a>
  </p>
{/if}
{#if q.data && (expired || !endsView(q.error))}
  <!-- Stays mounted when a poll fails: the view holds the history the sparklines draw. -->
  {#if expired}
    <p class="mb-3 font-medium" role="status" data-expired>This link has expired. The values below are the last ones it showed.</p>
  {:else if q.isError}
    <p class="mb-3 text-error" role="status" data-stale>Out of date, trying again: {q.error.message}</p>
  {/if}
  <div class={expired ? "opacity-60 grayscale" : undefined}>
    <StreamDetail stream={q.data} polledAt={q.dataUpdatedAt} pipelineHref={embed ? null : pipelineHref} />
  </div>
{:else if q.isPending}
  <p class="text-muted-foreground">Loading…</p>
{:else if q.isError}
  {#if embed && refused(q.error)}
    <h1>This link is not valid</h1>
  {:else if q.error instanceof ApiError && q.error.status === 404}
    <h1 class="mb-2 wrap-anywhere">{id}</h1>
    <p class="text-muted-foreground" data-not-found>No stream has this name or id; it may have ended and been forgotten.</p>
  {:else}
    <p class="text-error">Could not load the stream: {q.error.message}</p>
  {/if}
{/if}
