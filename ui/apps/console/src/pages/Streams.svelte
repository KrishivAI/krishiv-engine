<script lang="ts">
  import { untrack } from "svelte";
  import { createQuery } from "@tanstack/svelte-query";
  import { api, type Stream } from "../api";
  import { bytes, count, elapsed, when } from "@krishiv/ui/data/format";
  import { streamHref } from "@krishiv/ui/data/stream";
  import { Badge, type BadgeVariant } from "@krishiv/ui/components/badge";
  import Id from "@krishiv/ui/components/id";
  import ResponsiveTable, { type Column } from "@krishiv/ui/components/responsive-table";

  const q = createQuery<{ streams: Stream[]; truncated: boolean }>(() => ({
    queryKey: ["streams"],
    queryFn: () => api("/api/internal/streams"),
    refetchInterval: 2000,
  }));

  /** The most throughput samples kept per stream for its sparkline (one per poll, about two minutes). */
  const SAMPLES = 60;
  let rates = $state<Record<string, number[]>>({});
  let now = $state(Date.now());
  $effect(() => {
    const tick = setInterval(() => (now = Date.now()), 1000);
    return () => clearInterval(tick);
  });
  // Every poll adds the rate of each stream that reports one; a stream that is gone, or reports no rate, loses its samples.
  $effect(() => {
    const data = q.data;
    if (!data) return;
    untrack(() => {
      const next: Record<string, number[]> = {};
      for (const s of data.streams) {
        const r = s.input_rows_per_sec;
        // A poll without a rate ends the run: old samples are dropped, not shown as recent.
        next[s.stream_id] = r === null || r === undefined ? [] : [...(rates[s.stream_id] ?? []), r].slice(-SAMPLES);
      }
      rates = next;
    });
  });

  const rows = $derived(q.data?.streams ?? []);
  const running = $derived(rows.filter((s) => s.state === "running" || s.state === "starting").length);

  function variant(state: string): BadgeVariant {
    if (state === "running") return "info";
    if (state === "failed") return "error";
    return state === "starting" ? "queued" : "default";
  }

  /** `1,234 ms` for a duration in milliseconds, `–` when not measured. */
  const ms = (n: number | null | undefined) => (n === null || n === undefined ? "–" : `${count(n)} ms`);
  const rate = (n: number | null | undefined) =>
    n === null || n === undefined ? "–" : `${Math.round(n).toLocaleString("en-US")} rows/s`;
  const guarantee = (g: string) => g.replaceAll("_", "-");

  /** The sparkline's polyline points in a 96 x 24 box; none for fewer than two samples. */
  function points(values: number[] | undefined): string {
    if (!values || values.length < 2) return "";
    const hi = Math.max(...values, 1);
    return values
      .map((v, i) => `${((i / (values.length - 1)) * 96).toFixed(1)},${(22 - (v / hi) * 20).toFixed(1)}`)
      .join(" ");
  }

  /** How blocked a stream is, for the heat of its cell: ok below a fifth, busy to half, blocked above. */
  function heat(r: number | null | undefined): "none" | "ok" | "busy" | "blocked" {
    if (r === null || r === undefined) return "none";
    return r < 0.2 ? "ok" : r < 0.5 ? "busy" : "blocked";
  }
  const heatClass = {
    none: "text-muted-foreground",
    ok: "bg-success-bg text-success",
    busy: "bg-warning-bg text-warning",
    blocked: "bg-error-bg text-error",
  } as const;

  const columns: Column[] = [
    { key: "stream", label: "Stream", title: true },
    { key: "state", label: "State", wrap: true },
    { key: "lag", label: "Lag", num: true },
    { key: "watermark", label: "Watermark lag", num: true },
    { key: "freshness", label: "Freshness", num: true },
    { key: "throughput", label: "Throughput" },
    { key: "checkpoint", label: "Checkpoint", wrap: true },
    { key: "pressure", label: "Backpressure", num: true },
    { key: "state_size", label: "State", num: true },
    { key: "late", label: "Late rows", num: true },
  ];
</script>

<h1 class="mb-4">Streams</h1>
{#if q.data}
  <p class="mb-3 text-muted-foreground" data-stream-count>
    {count(running)} running{#if rows.length !== running} · {count(rows.length)} listed{/if}
  </p>
{/if}
{#if q.isPending}
  <p class="text-muted-foreground">Loading…</p>
{:else if q.isError}
  <p class="text-error">Could not load streams: {q.error.message}</p>
{:else}
  <ResponsiveTable {columns} {rows} rowKey={(s) => s.stream_id} empty="No streaming query has been started.">
    {#snippet cell(s, c)}
      {#if c.key === "stream"}
        <a class="inline-flex min-h-10 items-center font-medium wrap-anywhere underline underline-offset-4" href={streamHref(s)}>{s.name ?? s.stream_id}</a>
        {#if s.principal}<span class="text-muted-foreground"> by {s.principal}</span>{/if}
        <div><Id id={s.stream_id} /></div>
        <div class="text-xs text-muted-foreground">{guarantee(s.delivery_guarantee)}</div>
      {:else if c.key === "state"}
        <Badge variant={variant(s.state)}>{s.state}</Badge>
        {#if s.backfill_ratio !== null && s.backfill_ratio !== undefined}
          <div class="text-xs text-muted-foreground">backfill {Math.floor(s.backfill_ratio * 100)}%</div>
        {/if}
        {#if s.error}<div class="text-xs break-words text-error">{s.error}</div>{/if}
        {#if s.last_progress_at && (s.state === "running" || s.state === "starting")}
          <div class="text-xs text-muted-foreground">progress {elapsed(s.last_progress_at, now)} ago</div>
        {/if}
      {:else if c.key === "lag"}{count(s.source_lag)}
      {:else if c.key === "watermark"}{ms(s.watermark_lag_ms)}
      {:else if c.key === "freshness"}{ms(s.freshness_ms)}
      {:else if c.key === "throughput"}
        <span class="mono">{rate(s.input_rows_per_sec)}</span>
        {#if points(rates[s.stream_id])}
          <svg class="block text-primary" width="96" height="24" viewBox="0 0 96 24" role="img" aria-label={`Throughput of ${s.name ?? s.stream_id} over the last polls`}>
            <polyline fill="none" stroke="currentColor" stroke-width="1.5" points={points(rates[s.stream_id])} />
          </svg>
        {/if}
        <div class="text-xs text-muted-foreground">epoch {ms(s.epoch_latency_ms)}</div>
      {:else if c.key === "checkpoint"}
        {#if s.last_checkpoint_at}
          {when(s.last_checkpoint_at)}
          <div class="text-xs text-muted-foreground">
            {ms(s.checkpoint_duration_ms)} · {bytes(s.checkpoint_size_bytes)} · align {ms(s.checkpoint_alignment_ms)}
          </div>
        {:else}–{/if}
      {:else if c.key === "pressure"}
        <span class={`mono rounded px-1.5 py-0.5 ${heatClass[heat(s.backpressure_ratio)]}`} data-heat={heat(s.backpressure_ratio)}>
          {s.backpressure_ratio === null || s.backpressure_ratio === undefined ? "–" : `${Math.round(s.backpressure_ratio * 100)}%`}
        </span>
      {:else if c.key === "state_size"}
        {bytes(s.state_size_bytes)}
        {#if s.state_hint}<div class="ml-auto max-w-40 text-xs whitespace-normal wrap-anywhere text-warning">{s.state_hint}</div>{/if}
      {:else}{count(s.late_rows_dropped)}
      {/if}
    {/snippet}
  </ResponsiveTable>
  {#if q.data.truncated}
    <p class="mt-3 text-muted-foreground">At most 1,000 streams are listed: running and starting ones first, newest first within each group.</p>
  {/if}
{/if}
<p class="mt-3 text-muted-foreground">
  Lag is how far the source is ahead of the stream; backpressure is the share of time its slowest operator waits on its output.
</p>
