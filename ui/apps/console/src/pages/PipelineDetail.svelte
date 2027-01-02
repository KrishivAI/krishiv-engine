<script lang="ts">
  // The console's page of one pipeline (T056). It has no list page and no menu entry in 0.4: an MV's or a stream's
  // `pipeline` field links here, and so does a deep link.
  import { createQuery } from "@tanstack/svelte-query";
  import { api, ApiError, endsView, type PipelineDetail as Pipeline, type PipelineRun } from "../api";
  import { PIPELINE_POLL_MS } from "@krishiv/ui/data/pipeline";
  import { PipelineDetail } from "@krishiv/ui/views/pipeline-detail";

  let { name }: { name: string } = $props();

  const noRetryOn404 = (n: number, e: Error) => !(e instanceof ApiError && e.status === 404) && n < 2;
  const base = $derived(`/api/internal/pipelines/${encodeURIComponent(name)}`);

  const q = createQuery<Pipeline>(() => ({
    queryKey: ["pipeline", name],
    queryFn: () => api<Pipeline>(base),
    refetchInterval: PIPELINE_POLL_MS,
    retry: noRetryOn404,
  }));
  const runs = createQuery<{ runs: PipelineRun[] }>(() => ({
    queryKey: ["pipeline-runs", name],
    queryFn: () => api(`${base}/runs`),
    refetchInterval: PIPELINE_POLL_MS,
    retry: noRetryOn404,
  }));
</script>

{#if q.data && !endsView(q.error)}
  {#if q.isError}
    <p class="mb-3 text-error" role="status" data-stale>Out of date, trying again: {q.error.message}</p>
  {/if}
  <PipelineDetail
    pipeline={q.data}
    runs={runs.data?.runs ?? null}
    runsError={runs.isError ? runs.error.message : null}
  />
{:else if q.isPending}
  <p class="text-muted-foreground">Loading…</p>
{:else if q.isError}
  {#if q.error instanceof ApiError && q.error.status === 404}
    <h1 class="mb-2 wrap-anywhere">{name}</h1>
    <p class="text-muted-foreground" data-not-found>No pipeline has this name; it may have been deleted.</p>
  {:else}
    <p class="text-error">Could not load the pipeline: {q.error.message}</p>
  {/if}
{/if}
