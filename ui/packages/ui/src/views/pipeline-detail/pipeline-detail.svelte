<script lang="ts">
  // One pipeline's page (T056), shared by the engine console and, later, the platform: a header (state, owner,
  // deployment version, last run), its members and its runs. It has no controls: a pipeline is started, paused and
  // deployed elsewhere. Names and error classes are the server's and are shown as text, never markup.
  import type { PipelineDetail, PipelineRun } from "../../data/types";
  import { count, when } from "../../data/format";
  import {
    kindWords,
    memberHref,
    memberStateVariant,
    pipelineStateVariant,
    runError,
    runMillis,
    runStatusVariant,
  } from "../../data/pipeline";
  import { Badge } from "../../components/badge";
  import ResponsiveTable, { type Column } from "../../components/responsive-table";

  let {
    pipeline,
    runs,
    runsError = null,
    memberLinks = true,
  }: {
    pipeline: PipelineDetail;
    /** Newest first; `null` until they have loaded. */
    runs: PipelineRun[] | null;
    /** Why the last read of the runs failed; what loaded before it stays shown. */
    runsError?: string | null;
    /** Whether a member links to its own page; the embedded view links none. */
    memberLinks?: boolean;
  } = $props();

  const memberColumns: Column[] = [
    { key: "name", label: "Name", title: true, wrap: true },
    { key: "kind", label: "Kind" },
    { key: "state", label: "State" },
  ];
  const runColumns: Column[] = [
    { key: "started", label: "Started", title: true },
    { key: "status", label: "Status", wrap: true },
    { key: "trigger", label: "Trigger", wrap: true },
    { key: "version", label: "Version", num: true },
    { key: "members", label: "Members", wrap: true },
    { key: "epoch", label: "Epoch", num: true },
    { key: "duration", label: "Duration", num: true },
  ];
  const num = (n: number | null | undefined) => (n == null ? "–" : count(n));
</script>

<header class="mb-6">
  <p class="mb-1 text-sm text-muted-foreground">Krishiv Pipelines</p>
  <h1 class="mb-2 wrap-anywhere">{pipeline.name}</h1>
  <div class="flex flex-wrap items-center gap-x-4 gap-y-2 text-muted-foreground">
    <Badge variant={pipelineStateVariant(pipeline.state)}>{pipeline.state}</Badge>
    <span class="wrap-anywhere">owner {pipeline.owner}</span>
    <span>deployment version {num(pipeline.deployment_version)}</span>
  </div>
  {#if pipeline.awaiting_owner}
    <p class="mt-3 wrap-anywhere" data-awaiting-owner>
      The owner has changed. The pipeline stays stopped until {pipeline.awaiting_owner} resumes it.
    </p>
  {/if}
  <dl class="mt-2 grid grid-cols-[auto_minmax(0,1fr)] gap-x-3 gap-y-1 text-sm">
    <dt class="text-muted-foreground">Last run</dt>
    <dd data-last-run>
      {#if pipeline.last_run_id}{pipeline.last_run_status ?? "–"}{#if pipeline.last_run_ended_at}{` · ${when(pipeline.last_run_ended_at)}`}{/if}{:else}never{/if}
    </dd>
    <dt class="text-muted-foreground">Last epoch</dt>
    <dd>{num(pipeline.last_epoch)}</dd>
    {#if pipeline.key && pipeline.key !== pipeline.name}
      <dt class="text-muted-foreground">Key</dt>
      <dd class="wrap-anywhere">{pipeline.key}</dd>
    {/if}
    {#if pipeline.graph_fingerprint}
      <dt class="text-muted-foreground">Graph</dt>
      <dd class="font-mono wrap-anywhere">{pipeline.graph_fingerprint}</dd>
    {/if}
    <dt class="text-muted-foreground">Created</dt>
    <dd>{when(pipeline.created_at)}</dd>
    <dt class="text-muted-foreground">Updated</dt>
    <dd>{when(pipeline.updated_at)}</dd>
  </dl>
</header>

<section class="mb-6" aria-labelledby="pipeline-members">
  <h2 id="pipeline-members" class="mb-2 text-base">Members</h2>
  <p class="mb-2 text-sm text-muted-foreground" data-member-count>
    {count(pipeline.member_count)} in the pipeline{#if pipeline.stale_members}{` · ${count(pipeline.stale_members)} not refreshed for more than 100 deployment versions`}{/if}
  </p>
  <div data-members>
    <ResponsiveTable columns={memberColumns} rows={pipeline.members} rowKey={(m) => `${m.kind}:${m.name}`} empty="This pipeline has no members.">
      {#snippet cell(m, c)}
        {#if c.key === "name"}
          {@const href = memberLinks ? memberHref(m) : null}
          {#if href}
            <a class="inline-flex min-h-10 items-center pointer-coarse:min-h-11 pointer-coarse:min-w-11 wrap-anywhere underline underline-offset-4" {href}>{m.name}</a>
          {:else}<span class="wrap-anywhere">{m.name}</span>{/if}
        {:else if c.key === "kind"}{kindWords(m.kind)}
        {:else if m.state}<Badge variant={memberStateVariant(m)}>{m.state}</Badge>
        {:else}–{/if}
      {/snippet}
    </ResponsiveTable>
  </div>
</section>

<h2 class="mb-2 text-base">Runs</h2>
{#if runsError !== null}
  <p class="mb-2 text-error" role="status" data-runs-error>Could not load the runs: {runsError}</p>
{/if}
{#if runs === null}
  {#if runsError === null}<p class="text-muted-foreground">Loading…</p>{/if}
{:else}
  <ResponsiveTable columns={runColumns} rows={runs} rowKey={(r) => r.run_id} empty="This pipeline has not run yet.">
    {#snippet cell(r, c)}
      {#if c.key === "started"}{r.started_at ? when(r.started_at) : "not started"}
      {:else if c.key === "status"}
        <Badge variant={runStatusVariant(r.status)}>{r.status}</Badge>
        {#if runError(r)}<div class="text-xs wrap-anywhere text-error" data-run-error>{runError(r)}</div>{/if}
      {:else if c.key === "trigger"}
        {r.trigger}{#if r.triggered_by}<div class="text-xs wrap-anywhere text-muted-foreground">by {r.triggered_by}</div>{/if}
      {:else if c.key === "version"}{num(r.deployment_version)}
      {:else if c.key === "members"}
        {#each r.members as m (m.name)}<div class="wrap-anywhere">{m.name}: {m.outcome}</div>{:else}–{/each}
      {:else if c.key === "epoch"}{num(r.epoch)}
      {:else}{runMillis(r) === null ? "–" : `${count(runMillis(r))} ms`}
      {/if}
    {/snippet}
  </ResponsiveTable>
  <p class="mt-2 text-sm text-muted-foreground">The last 100 runs, newest first.</p>
{/if}
