<script lang="ts">
  // One stream's page (T051a, design/0.4-console-streams-mvs.md §4), shared by the engine console and, later, the
  // platform: the caller reads the stream through its own source and hands each poll's row here with the time it
  // was read. The view keeps the history the sparklines draw ("since this page opened"; the server keeps none) and
  // has no controls: a stream is started and stopped from Pipelines or MCP, not from here.
  import { untrack } from "svelte";
  import type { Stream } from "../../data/types";
  import { bytes, count, elapsed, when } from "../../data/format";
  import { pushSample, sparkLines, type Sample } from "../../data/stream";
  import { Badge, type BadgeVariant } from "../../components/badge";
  import { Card, CardLabel, CardValue } from "../../components/card";
  import Id from "../../components/id";

  let {
    stream,
    polledAt,
    pipelineHref = null,
  }: {
    /** The newest row of the stream. */
    stream: Stream;
    /** When `stream` was read, in milliseconds; a new value adds one sample to every sparkline. */
    polledAt: number;
    /** The address of a pipeline's page; `null` shows the pipeline's name without a link. */
    pipelineHref?: ((name: string) => string) | null;
  } = $props();

  type Metric = { key: keyof Stream; label: string; show: (s: Stream) => string };
  const ms = (n: number | null | undefined) => (n === null || n === undefined ? "–" : `${count(n)} ms`);
  const ratio = (n: number | null | undefined) => (n === null || n === undefined ? "–" : `${Math.round(n * 100)}%`);
  const METRICS: Metric[] = [
    { key: "source_lag", label: "Source lag", show: (s) => count(s.source_lag) },
    { key: "watermark_lag_ms", label: "Watermark lag", show: (s) => ms(s.watermark_lag_ms) },
    {
      key: "input_rows_per_sec",
      label: "Input rows/s",
      show: (s) => (s.input_rows_per_sec == null ? "–" : Math.round(s.input_rows_per_sec).toLocaleString("en-US")),
    },
    { key: "epoch_latency_ms", label: "Epoch latency", show: (s) => ms(s.epoch_latency_ms) },
    { key: "freshness_ms", label: "Freshness", show: (s) => ms(s.freshness_ms) },
    { key: "checkpoint_duration_ms", label: "Checkpoint duration", show: (s) => ms(s.checkpoint_duration_ms) },
    { key: "checkpoint_size_bytes", label: "Checkpoint size", show: (s) => bytes(s.checkpoint_size_bytes) },
    { key: "checkpoint_alignment_ms", label: "Checkpoint alignment", show: (s) => ms(s.checkpoint_alignment_ms) },
    { key: "backpressure_ratio", label: "Backpressure", show: (s) => ratio(s.backpressure_ratio) },
    { key: "state_size_bytes", label: "State size", show: (s) => bytes(s.state_size_bytes) },
    { key: "late_rows_dropped", label: "Late rows dropped", show: (s) => count(s.late_rows_dropped) },
  ];

  let history = $state<Record<string, Sample[]>>({});
  let streamId = "";
  // Every new poll adds one sample per metric; another stream (the page reused for a new address) starts afresh.
  $effect(() => {
    const at = polledAt;
    const s = stream;
    untrack(() => {
      const fresh = s.stream_id !== streamId;
      streamId = s.stream_id;
      const next: Record<string, Sample[]> = {};
      for (const m of METRICS) {
        const v = s[m.key];
        next[m.key] = pushSample(fresh ? [] : (history[m.key] ?? []), at, typeof v === "number" ? v : null);
      }
      history = next;
    });
  });

  const title = $derived(stream.name ?? stream.stream_id);
  const live = $derived(stream.state === "running" || stream.state === "starting");
  function variant(state: string): BadgeVariant {
    if (state === "running") return "info";
    if (state === "failed") return "error";
    return state === "starting" ? "queued" : "default";
  }
</script>

<header class="mb-4">
  <h1 class="mb-2 wrap-anywhere">{title}</h1>
  <div class="flex flex-wrap items-center gap-x-4 gap-y-2 text-muted-foreground">
    <Badge variant={variant(stream.state)}>{stream.state}</Badge>
    <span>{stream.delivery_guarantee.replaceAll("_", "-")}</span>
    {#if stream.principal}<span data-stream-owner>by {stream.principal}</span>{/if}
    {#if stream.name}<Id id={stream.stream_id} />{/if}
  </div>
  <dl class="mt-2 grid grid-cols-[auto_1fr] gap-x-3 gap-y-1 text-sm">
    <dt class="text-muted-foreground">Started</dt>
    <dd>{when(stream.started_at)}</dd>
    <dt class="text-muted-foreground">Last progress</dt>
    <dd>
      {#if stream.last_progress_at}{when(stream.last_progress_at)}{#if live} ({elapsed(stream.last_progress_at, polledAt)} ago){/if}{:else}–{/if}
    </dd>
    {#if stream.last_checkpoint_at}
      <dt class="text-muted-foreground">Last checkpoint</dt>
      <dd>{when(stream.last_checkpoint_at)}</dd>
    {/if}
    {#if stream.backfill_ratio != null}
      <dt class="text-muted-foreground">Backfill</dt>
      <dd data-backfill>{ratio(stream.backfill_ratio)} done</dd>
    {/if}
    {#if stream.pipeline}
      <dt class="text-muted-foreground">Pipeline</dt>
      <dd class="wrap-anywhere" data-pipeline>
        {#if pipelineHref}
          <a class="inline-flex min-h-10 items-center pointer-coarse:min-h-11 pointer-coarse:min-w-11 underline underline-offset-4" href={pipelineHref(stream.pipeline)}>{stream.pipeline}</a>
        {:else}{stream.pipeline}{/if}
      </dd>
    {/if}
  </dl>
  {#if stream.error}
    <!-- Text, never markup: an error may quote a source's data. -->
    <p class="mt-3 break-words whitespace-pre-wrap text-error" data-stream-error>{stream.error}</p>
  {:else if stream.error_class}
    <!-- An embedded view gets the class only: the text may quote data or name hosts. -->
    <p class="mt-3 wrap-anywhere text-error" data-stream-error-class>Failed: <span class="mono">{stream.error_class}</span></p>
  {/if}
</header>

{#if stream.state_hint}
  <section class="mb-4 rounded-lg border border-border bg-card p-4" aria-labelledby="stream-advice">
    <h2 id="stream-advice" class="mb-1 text-base">State advisor</h2>
    <p class="break-words whitespace-pre-wrap" data-state-hint>{stream.state_hint}</p>
  </section>
{/if}

<h2 class="mb-1 text-base">Now</h2>
<p class="mb-3 text-sm text-muted-foreground">Polled every 5 s; the lines show the last 10 minutes since this page opened.</p>
<div class="grid grid-cols-1 gap-3 min-[480px]:grid-cols-2 lg:grid-cols-3 2xl:grid-cols-4" data-stream-tiles>
  {#each METRICS as m (m.key)}
    {@const lines = sparkLines(history[m.key] ?? [])}
    <Card>
      <CardLabel>{m.label}</CardLabel>
      <CardValue class="mono">{m.show(stream)}</CardValue>
      {#if lines.length > 0}
        <svg class="mt-2 block h-6 w-full text-primary" viewBox="0 0 96 24" preserveAspectRatio="none" role="img" aria-label={`${m.label} since this page opened`}>
          {#each lines as points, i (i)}
            <polyline fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" vector-effect="non-scaling-stroke" {points} />
          {/each}
        </svg>
      {/if}
    </Card>
  {/each}
</div>
