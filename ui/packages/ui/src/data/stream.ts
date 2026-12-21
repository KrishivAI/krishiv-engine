// SPDX-License-Identifier: Apache-2.0
// The stream detail page's pure parts (T051a, design/0.4-console-streams-mvs.md §3-4): the id a link uses and the
// client-side history the sparklines draw. `system.streams` is a snapshot with no server-side history in 0.4, so the
// page keeps what it has polled, labelled "since this page opened".

/** How often the detail page polls its stream. */
export const POLL_MS = 5_000;
/** How much history the detail page keeps per metric. */
export const WINDOW_MS = 10 * 60_000;
/** The most samples kept, whatever the poll rate: one window of polls and one more (a refetch on focus adds polls). */
export const MAX_SAMPLES = 2 * Math.ceil(WINDOW_MS / POLL_MS) + 1;

/** One polled value; `null` when the stream did not report the metric at that poll (drawn as a gap). */
export type Sample = { at: number; value: number | null };

/**
 * The path segment that names a stream: its name when it has one, otherwise its id (names are nullable). The server
 * looks a segment up as a name first, then as an id, so this is the rule every link follows.
 */
export function streamRef(s: { stream_id: string; name?: string | null }): string {
  return s.name !== null && s.name !== undefined && s.name.trim() !== "" ? s.name : s.stream_id;
}

/** The console address of a stream's detail page. */
export function streamHref(s: { stream_id: string; name?: string | null }): string {
  return `#/streams/${encodeURIComponent(streamRef(s))}`;
}

/**
 * The samples after one more poll at `at` (milliseconds): the new value is appended and samples older than the window
 * are dropped. A sample at or after `at` is dropped too, so a clock that steps back never leaves the history out of
 * order. The input is not changed.
 */
export function pushSample(
  samples: readonly Sample[],
  at: number,
  value: number | null | undefined,
  windowMs = WINDOW_MS,
): Sample[] {
  const v = value === undefined || value === null || !Number.isFinite(value) ? null : value;
  const kept = samples.filter((s) => s.at < at && s.at > at - windowMs);
  kept.push({ at, value: v });
  return kept.slice(-MAX_SAMPLES);
}

/**
 * The sparkline's polylines in a `width` x `height` box: one per run of reported values, so a missed metric is a gap
 * rather than a line through it. Time runs left to right from the first sample to the last; the scale runs from 0 to
 * the largest value (or 1). No line for fewer than two samples; a run of one sample is a dot-sized line.
 */
export function sparkLines(samples: readonly Sample[], width = 96, height = 24): string[] {
  if (samples.length < 2) return [];
  const start = samples[0].at;
  const span = Math.max(samples[samples.length - 1].at - start, 1);
  const hi = Math.max(1, ...samples.map((s) => s.value ?? 0));
  const pad = 2;
  const x = (at: number) => (((at - start) / span) * width).toFixed(1);
  const y = (v: number) => (height - pad - (Math.max(v, 0) / hi) * (height - 2 * pad)).toFixed(1);
  const lines: string[] = [];
  let run: string[] = [];
  const flush = () => {
    if (run.length === 1) run.push(run[0]);
    if (run.length > 0) lines.push(run.join(" "));
    run = [];
  };
  for (const s of samples) {
    if (s.value === null) flush();
    else run.push(`${x(s.at)},${y(s.value)}`);
  }
  flush();
  return lines;
}
