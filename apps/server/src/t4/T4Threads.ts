/**
 * t4 fork: thread rules shared by t4's tools, read off V2 thread shells.
 * Each function names the `t3agents.py` function it replaces; that code is
 * the behaviour contract.
 */
import type { OrchestrationV2ThreadShell } from "@t3tools/contracts";
import { isPullRequestWatchTask } from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import * as DateTime from "effect/DateTime";

import type * as T4Store from "./T4Store.ts";

export type T4ThreadState = "archived" | "running" | "waiting-you" | "settled" | "snoozed" | "idle";

type Shell = Pick<
  OrchestrationV2ThreadShell,
  | "id"
  | "title"
  | "status"
  | "activeRunId"
  | "archivedAt"
  | "deletedAt"
  | "settledOverride"
  | "settledAt"
  | "snoozedUntil"
  | "pendingRuntimeRequest"
  | "latestRunCompletedAt"
  | "latestRunRequestedAt"
  | "latestUserMessageAt"
  | "updatedAt"
  | "createdAt"
  | "branch"
  | "worktreePath"
>;

const ms = (value: DateTime.Utc | null | undefined) =>
  value == null ? null : DateTime.toEpochMillis(value);

/** An id without its `mcp:` scope or t4's `t4-` prefix: the part an agent quotes. */
const bareId = (id: string) => (id.split(":").at(-1) ?? id).replace(/^t4-/, "");

/**
 * `short()`: the 8-character id prefix agents and the dashboard show. Without
 * `t4-`, which left `t4-1c558` five characters of id (2026-10-29).
 */
export const shortId = (id: string) => bareId(id).slice(0, 8);

/** `is_running()`: a run is under way (starting, running, or waiting on a tool/turn). */
export const isRunning = (t: Pick<Shell, "activeRunId" | "status">) =>
  t.activeRunId !== null ||
  t.status === "running" ||
  t.status === "starting" ||
  t.status === "preparing";

/** `is_settled()`: settled and not since taken back up. */
export const isSettled = (t: Pick<Shell, "settledOverride" | "settledAt">) =>
  t.settledOverride === "settled" || (t.settledOverride === null && t.settledAt !== null);

export const isRetired = (t: Pick<Shell, "archivedAt" | "settledOverride" | "settledAt">) =>
  t.archivedAt !== null || isSettled(t);

/**
 * A pending runtime request that pauses the live turn (tool approval or live AskUserQuestion),
 * as opposed to a secret/link or message-mode card that stays open while background wakes
 * continue (AI-470).
 */
export const hasBlockingRuntimeRequest = (t: {
  readonly pendingRuntimeRequest?: Shell["pendingRuntimeRequest"];
}): boolean =>
  t.pendingRuntimeRequest != null &&
  t.pendingRuntimeRequest.blocking !== false &&
  t.pendingRuntimeRequest.userOnly !== true;

/**
 * Whether a thread has work that must keep its Session Box up or mark a pre-stop snapshot stale
 * (AI-770). Cards, pull request watches (AI-830) and a finished child's unread result (AI-835) do
 * not: nothing runs on the box for them, and what ends the wait starts it again.
 */
export const isSessionBoxThreadActive = (
  t: Pick<
    OrchestrationV2ThreadShell,
    | "deletedAt"
    | "activeRunId"
    | "status"
    | "pendingRuntimeRequest"
    | "pendingBackgroundTasks"
    | "runningSubagentCount"
  > | null,
): boolean =>
  t !== null &&
  t.deletedAt === null &&
  (isRunning(t) ||
    hasBlockingRuntimeRequest(t) ||
    (t.pendingBackgroundTasks ?? []).some(
      (task) => task.kind !== "subagent" && !isPullRequestWatchTask(task),
    ) ||
    (t.runningSubagentCount ?? 0) > 0);

export const isSnoozed = (t: Pick<Shell, "snoozedUntil">, nowMs: number): boolean => {
  const snoozed = ms(t.snoozedUntil ?? null);
  return snoozed !== null && snoozed > nowMs;
};

export function stateOf(t: Shell, nowMs: number): T4ThreadState {
  if (t.archivedAt !== null) return "archived";
  if (isRunning(t)) return "running";
  if (t.pendingRuntimeRequest !== null) return "waiting-you";
  if (isSettled(t)) return "settled";
  if (isSnoozed(t, nowMs)) return "snoozed";
  return "idle";
}

/**
 * `last_activity()`: when the thread last did or received anything - its
 * latest run and message - not `updatedAt`, which T3 bumps on its own.
 */
export function lastActivityMs(t: Shell): number {
  const candidates = [
    ms(t.latestRunCompletedAt ?? null),
    ms(t.latestRunRequestedAt ?? null),
    ms(t.latestUserMessageAt),
  ].filter((value): value is number => value !== null);
  if (candidates.length > 0) return Math.max(...candidates);
  return Math.max(ms(t.updatedAt) ?? 0, ms(t.createdAt) ?? 0);
}

export const whereOf = (t: Pick<Shell, "branch" | "worktreePath">) =>
  t.branch ?? (t.worktreePath !== null ? "worktree" : "main checkout");

export function ago(atMs: number, nowMs: number): string {
  const secs = Math.max(0, Math.floor((nowMs - atMs) / 1000));
  if (secs < 90) return `${secs}s`;
  if (secs < 5400) return `${Math.floor(secs / 60)}m`;
  if (secs < 172800) return `${Math.floor(secs / 3600)}h`;
  return `${Math.floor(secs / 86400)}d`;
}

export type ResolveResult<T> =
  | { readonly type: "found"; readonly thread: T }
  | { readonly type: "none" }
  | { readonly type: "ambiguous"; readonly matches: ReadonlyArray<T> };

/**
 * `resolve()`: a thread from what an agent typed - full id, id prefix, short
 * id, exact title, or a unique title substring.
 */
export function resolveThreadRef<T extends Pick<Shell, "id" | "title" | "archivedAt">>(
  ref: string,
  threads: ReadonlyArray<T>,
  options: { readonly allowArchived?: boolean } = {},
): ResolveResult<T> {
  const wanted = ref.trim();
  const pool =
    options.allowArchived === false ? threads.filter((t) => t.archivedAt === null) : threads;
  const exact = pool.find((t) => t.id === wanted);
  if (exact !== undefined) return { type: "found", thread: exact };
  const bareWanted = bareId(wanted);
  const prefixed = pool.filter(
    (t) =>
      t.id.startsWith(wanted) ||
      (t.id.split(":").at(-1) ?? t.id).startsWith(wanted) ||
      (bareWanted.length >= 4 && bareId(t.id).startsWith(bareWanted)),
  );
  if (prefixed.length === 1) return { type: "found", thread: prefixed[0]! };
  const low = wanted.toLowerCase();
  const exactTitle = pool.filter((t) => t.title.toLowerCase() === low);
  const titled =
    exactTitle.length > 0 ? exactTitle : pool.filter((t) => t.title.toLowerCase().includes(low));
  if (titled.length === 1) return { type: "found", thread: titled[0]! };
  // A title that has since changed ("USA-1525 Save real warehouse…" after the
  // thread renamed itself): the issue id it leads with still names the thread.
  if (prefixed.length === 0 && titled.length === 0) {
    const issue = /^([a-z][a-z0-9]{0,9}-\d+)\b/i.exec(wanted)?.[1]?.toUpperCase();
    if (issue !== undefined) {
      const byIssue = pool.filter((t) => issueIdIn(t.title) === issue);
      const open = byIssue.filter((t) => t.archivedAt === null);
      if (open.length === 1) return { type: "found", thread: open[0]! };
      if (byIssue.length === 1) return { type: "found", thread: byIssue[0]! };
      if (byIssue.length > 1) return { type: "ambiguous", matches: byIssue };
    }
  }
  const matches = prefixed.length > 0 ? prefixed : titled;
  return matches.length === 0 ? { type: "none" } : { type: "ambiguous", matches };
}

/** The issue id an agent's branch or title names (t4's `create_worktree` rule). */
export function issueIdIn(text: string | null | undefined): string | null {
  if (!text) return null;
  const match = /\b([a-z][a-z0-9]{0,9}-\d+)\b/i.exec(text);
  return match ? match[1]!.toUpperCase() : null;
}

export function slugOf(text: string, max = 32): string {
  const slug = text
    .toLowerCase()
    .replaceAll(/[^a-z0-9]+/g, "-")
    .replaceAll(/^-+|-+$/g, "");
  return slug.slice(0, max).replace(/-+$/, "") || "task";
}

/**
 * `requester_closed()`: a debt is void once the thread that asked is settled,
 * archived or gone - nothing can act on the answer, and it must not block the
 * owner's settle.
 */
export function requesterClosed(
  entry: Pick<T4Store.T4Handoff, "fromThreadId">,
  byId: ReadonlyMap<string, Shell>,
): boolean {
  const from = byId.get(entry.fromThreadId);
  return (
    from === undefined || from.deletedAt !== null || from.archivedAt !== null || isSettled(from)
  );
}

/** A target that is archived or deleted cannot receive or answer a handoff (AI-232). */
export function targetClosed(
  entry: Pick<T4Store.T4Handoff, "toThreadId">,
  byId: ReadonlyMap<string, Shell>,
): boolean {
  const to = byId.get(entry.toThreadId);
  return to === undefined || to.deletedAt !== null || to.archivedAt !== null;
}

/** Open entries that still bind someone. */
export function liveEntries(
  entries: ReadonlyArray<T4Store.T4Handoff>,
  byId: ReadonlyMap<string, Shell>,
): ReadonlyArray<T4Store.T4Handoff> {
  return entries.filter(
    (entry) =>
      entry.settledAt === null && !requesterClosed(entry, byId) && !targetClosed(entry, byId),
  );
}
