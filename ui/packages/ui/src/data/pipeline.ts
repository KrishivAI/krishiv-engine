// SPDX-License-Identifier: Apache-2.0
// The pipeline page's pure parts (T056, design/0.4-console-streams-mvs.md §3; the fields are those of
// design/0.4-M4-pipeline-deploy.md §7): addresses, badges and the words of a run.
import type { PipelineMember, PipelineRun } from "./types";
import { mvHref, mvStateVariant } from "./mv";
import { streamHref } from "./stream";

type Variant = "info" | "error" | "queued" | "warning" | "default";

/** How often the pipeline page polls. */
export const PIPELINE_POLL_MS = 5_000;

/** The console address of a pipeline's page. */
export function pipelineHref(name: string): string {
  return `#/pipelines/${encodeURIComponent(name)}`;
}

/** The page of a member; `null` for a kind that has none (a streaming table, or a kind newer than this page). */
export function memberHref(m: PipelineMember): string | null {
  if (m.kind === "mv") return mvHref(m.name);
  if (m.kind === "stream") return streamHref({ stream_id: m.name });
  return null;
}

/** The words a member kind shows; an unknown kind shows as the server names it. */
export function kindWords(kind: string): string {
  if (kind === "mv") return "materialized view";
  return kind.replaceAll("_", " ");
}

/** The badge a pipeline state takes. */
export function pipelineStateVariant(state: string): Variant {
  if (state === "active") return "info";
  return state === "paused" ? "warning" : "default";
}

/** The badge a run status takes. */
export function runStatusVariant(status: string): Variant {
  switch (status) {
    case "succeeded":
      return "info";
    case "failed":
      return "error";
    case "queued":
    case "running":
      return "queued";
    default:
      return "default";
  }
}

/** The badge a member's state takes: an MV's states, or a stream's (`failed` is an error in both). */
export function memberStateVariant(m: PipelineMember): Variant {
  if (m.kind === "stream" && m.state === "running") return "info";
  return mvStateVariant(m.state ?? "");
}

/** How long a finished run took, in milliseconds; `null` while it is queued or running, or never started. */
export function runMillis(r: PipelineRun): number | null {
  if (r.started_at == null || r.finished_at == null) return null;
  return Math.max(0, Math.round((r.finished_at - r.started_at) / 1000));
}

/** `CLASS (SQLSTATE)`, whichever parts there are; `null` when the run has no error. */
export function runError(r: PipelineRun): string | null {
  if (!r.error_class) return r.sqlstate ? `SQLSTATE ${r.sqlstate}` : null;
  return r.sqlstate ? `${r.error_class} (${r.sqlstate})` : r.error_class;
}
