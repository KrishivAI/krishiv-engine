// SPDX-License-Identifier: Apache-2.0
// The MV pages' pure parts (T051b, design/0.4-console-streams-mvs.md §3, §5): the address of an MV's page, the
// wording a reason shows, the state's badge and the one-level graph around an MV.

/** How often the MV pages poll. */
export const MV_POLL_MS = 5_000;

/** The console address of an MV's page: the three-part name, URL-encoded once. */
export function mvHref(name: string): string {
  return `#/mvs/${encodeURIComponent(name)}`;
}

/** The words a refresh reason shows: the server's text, or the id when the server gave none. */
export function reasonWords(id: string | null | undefined, text: string | null | undefined): string {
  if (text !== null && text !== undefined && text.trim() !== "") return text;
  return id ?? "–";
}

/** The badge an MV state takes. */
export function mvStateVariant(state: string): "info" | "error" | "queued" | "warning" | "default" {
  switch (state) {
    case "fresh":
      return "info";
    case "failed":
      return "error";
    case "refreshing":
      return "queued";
    case "stale":
      return "warning";
    default:
      return "default";
  }
}

/** One node of the graph: an MV's name, and whether it has a page (a source may be a plain table). */
export type GraphNode = { name: string; href: string | null };
/** Sources on the left, the MV in the middle, the MVs that read it on the right; one level each way. */
export type MvGraph = { sources: GraphNode[]; self: GraphNode; downstream: GraphNode[] };

/**
 * The graph around `self`. `mvs` is the set of names known to be MVs: those sources link to their page, the rest
 * (tables) do not. Downstream nodes are MVs by definition. Duplicate names are shown once, sorted.
 */
export function mvGraph(self: string, sources: readonly string[], downstream: readonly string[], mvs: ReadonlySet<string>): MvGraph {
  const uniq = (xs: readonly string[]) => [...new Set(xs)].sort();
  return {
    sources: uniq(sources).map((name) => ({ name, href: mvs.has(name) ? mvHref(name) : null })),
    self: { name: self, href: null },
    downstream: uniq(downstream).map((name) => ({ name, href: mvHref(name) })),
  };
}
