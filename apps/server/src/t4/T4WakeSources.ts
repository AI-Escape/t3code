/**
 * t4 fork (AI-168): what will bring a thread back after its turn ends. t4's
 * turn-end guard hook (defaults/lib/turn-guard) sends a turn that says
 * it waits, with none of these set, back once to set what fits.
 */
import type { OrchestrationV2Subagent, OrchestrationV2ThreadShell } from "@t3tools/contracts";
import { isOrchestrationV2WorkActive, ThreadId } from "@t3tools/contracts";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import { isPullRequestWatchTask } from "@t3tools/shared/orchestrationV2PendingBackgroundWork";
import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ScheduledTasks from "../scheduledTasks/ScheduledTaskService.ts";
import * as T4ReplyWatch from "./T4ReplyWatch.ts";
import * as T4RunWatch from "./T4RunWatch.ts";
import * as T4Store from "./T4Store.ts";

export type WakeSourceKind =
  | "card"
  | "wake"
  | "pr-watch"
  | "run-watch"
  | "reply-watch"
  | "background"
  | "child-task"
  | "handoff"
  | "release"
  | "thread-wait";

export interface WakeSource {
  readonly kind: WakeSourceKind;
  readonly detail: string;
}

export interface WakeSources {
  readonly threadId: string;
  readonly sources: ReadonlyArray<WakeSource>;
  /** Threads the check leaves alone: a delegated child or subagent (its parent hears its end), archived. */
  readonly exempt: "delegated" | "subagent" | "archived" | null;
  /** The thread asked to settle at turn end: nothing should wake it. */
  readonly settling: boolean;
}

/**
 * Release states already on the release branch: T4ReleaseWatch wakes the owner when live.
 * AI-558: `queued` is excluded — an active request to the release manager already carries a
 * `handoff` source, while a PR handed back to its owner stays `queued` with no server wake.
 */
const IN_FLIGHT = new Set(["merged", "staging"]);

type Shell = Pick<
  OrchestrationV2ThreadShell,
  | "id"
  | "archivedAt"
  | "delegatedFrom"
  | "lineage"
  | "pendingRuntimeRequest"
  | "pullRequests"
  | "pendingBackgroundTasks"
  | "blockedOnThreadWait"
>;

export interface WakeInputs {
  readonly shell: Shell;
  /** This thread's own, still to run. */
  readonly scheduled: ReadonlyArray<Pick<ScheduledTasks.PendingWake, "title">>;
  readonly legacyWakes: number;
  readonly childTasks: ReadonlyArray<
    Pick<OrchestrationV2Subagent, "origin" | "status" | "title" | "id" | "completionWake">
  >;
  readonly runWatches: ReadonlyArray<{
    readonly threadId: string;
    readonly name: string | null;
    readonly runId: string;
  }>;
  readonly replyWatches: ReadonlyArray<{ readonly threadId: string; readonly who: string }>;
  readonly handoffs: ReadonlyArray<
    Pick<T4Store.T4Handoff, "fromThreadId" | "toThreadId" | "kind" | "summary">
  >;
  readonly releases: ReadonlyArray<
    Pick<T4Store.T4ReleaseRow, "ownerThreadId" | "pr" | "state" | "dependency">
  >;
  readonly waitingOn: ReadonlyArray<{ readonly pr: number }>;
  readonly settling: boolean;
}

const clip = (text: string, max = 80) => (text.length > max ? `${text.slice(0, max - 1)}…` : text);

// Matches pullRequestWatchTasks: settled checks-only watches stay passive until someone acts.
const isActivePullRequestWatch = (link: NonNullable<Shell["pullRequests"]>[number]): boolean =>
  link.watch !== undefined &&
  link.source !== "stack-dismissed" &&
  !(
    link.watch.checksPending === false &&
    link.watch.until !== "merged" &&
    link.snapshot?.state !== "merged"
  );

/** The sources, from what was read; pure so it can be tested on its own. */
export function wakeSourcesOf(input: WakeInputs): WakeSources {
  const { shell } = input;
  const id = shell.id;
  const sources: WakeSource[] = [];
  if (shell.pendingRuntimeRequest !== null) {
    sources.push({ kind: "card", detail: shell.pendingRuntimeRequest.kind });
  }
  for (const task of input.scheduled) sources.push({ kind: "wake", detail: clip(task.title) });
  if (input.legacyWakes > 0)
    sources.push({ kind: "wake", detail: `${input.legacyWakes} t4 wake(s)` });
  for (const link of shell.pullRequests ?? []) {
    if (isActivePullRequestWatch(link))
      sources.push({ kind: "pr-watch", detail: `#${link.number}` });
  }
  for (const watch of input.runWatches) {
    if (watch.threadId === id)
      sources.push({ kind: "run-watch", detail: watch.name ?? watch.runId });
  }
  for (const watch of input.replyWatches) {
    if (watch.threadId === id) sources.push({ kind: "reply-watch", detail: watch.who });
  }
  for (const task of shell.pendingBackgroundTasks ?? []) {
    if (isPullRequestWatchTask(task) && task.awaited !== true) continue;
    sources.push({ kind: "background", detail: clip(task.description ?? task.kind) });
  }
  for (const task of input.childTasks) {
    if (
      task.origin === "app_owned" &&
      task.completionWake === "always" &&
      isOrchestrationV2WorkActive(task.status)
    ) {
      sources.push({ kind: "child-task", detail: clip(task.title ?? task.id) });
    }
  }
  if (shell.blockedOnThreadWait === true)
    sources.push({ kind: "thread-wait", detail: "t3_thread_wait" });
  // An open entry from this thread: the other side owes it an answer (a release
  // request, a child it launched, an ask). Track incoming senders too so an RM
  // hold handed back to the owner does not mask missing owner-side watches (AI-558).
  const incomingSenders = new Set<string>();
  for (const handoff of input.handoffs) {
    if (handoff.fromThreadId === id && handoff.toThreadId !== id) {
      sources.push({ kind: "handoff", detail: `${handoff.kind}: ${clip(handoff.summary, 60)}` });
    } else if (handoff.toThreadId === id && handoff.fromThreadId !== id) {
      incomingSenders.add(handoff.fromThreadId);
    }
  }
  for (const row of input.releases) {
    if (row.dependency?.managerThreadId === id) {
      sources.push({ kind: "release", detail: clip(`#${row.pr} ${row.dependency.nextAction}`) });
    } else if (
      row.ownerThreadId === id &&
      (IN_FLIGHT.has(row.state) ||
        (row.dependency !== undefined && !incomingSenders.has(row.dependency.managerThreadId)))
    ) {
      sources.push({ kind: "release", detail: `PR #${row.pr} ${row.state}` });
    }
  }
  for (const waiter of input.waitingOn)
    sources.push({ kind: "release", detail: `waiting on PR #${waiter.pr}` });
  const exempt =
    shell.archivedAt !== null
      ? "archived"
      : shell.delegatedFrom !== undefined
        ? "delegated"
        : shell.lineage.relationshipToParent === "subagent"
          ? "subagent"
          : null;
  return { threadId: id, sources, exempt, settling: input.settling };
}

/** The lists that can hold a wake source, for one thread or for all. Each part read fails soft. */
const readLists = Effect.fnUntraced(function* (threadId?: string) {
  const store = yield* T4Store.T4Store;
  const scheduled = yield* Effect.serviceOption(ScheduledTasks.ScheduledTaskService);
  const runWatch = yield* Effect.serviceOption(T4RunWatch.T4RunWatch);
  const replyWatch = yield* Effect.serviceOption(T4ReplyWatch.T4ReplyWatch);
  const one = threadId === undefined ? undefined : { threadId };
  return {
    scheduled:
      scheduled._tag === "Some"
        ? yield* scheduled.value.pendingWakes(threadId).pipe(Effect.orElseSucceed(() => []))
        : [],
    legacyWakes: yield* store.wakes(threadId).pipe(Effect.orElseSucceed(() => [])),
    // An unreadable list may hold this thread's wait, so it counts as one.
    runWatches:
      runWatch._tag === "Some"
        ? yield* runWatch.value.watches.pipe(
            Effect.orElseSucceed(() => (one ? [{ ...one, name: "(unreadable)", runId: "" }] : [])),
          )
        : [],
    replyWatches:
      replyWatch._tag === "Some"
        ? yield* replyWatch.value.watches.pipe(
            Effect.orElseSucceed(() => (one ? [{ ...one, who: "(unreadable)" }] : [])),
          )
        : [],
    handoffs: yield* store.openHandoffs(one && [one.threadId]).pipe(Effect.orElseSucceed(() => [])),
    releases: yield* store
      .releaseQueue(one && { wakeThreadId: one.threadId })
      .pipe(Effect.orElseSucceed(() => [])),
    waitingOn: yield* store.releaseWaiters(one ?? {}).pipe(Effect.orElseSucceed(() => [])),
    settling: yield* store.settleRequests().pipe(Effect.orElseSucceed(() => new Map())),
  };
});

const wakeSourcesIn = (
  lists: Effect.Success<ReturnType<typeof readLists>>,
  shell: Shell,
  childTasks: WakeInputs["childTasks"],
) => {
  const isMine = (entry: { readonly threadId: string }) => entry.threadId === shell.id;
  return wakeSourcesOf({
    ...lists,
    shell,
    childTasks,
    scheduled: lists.scheduled.filter(isMine),
    legacyWakes: lists.legacyWakes.filter(isMine).length,
    waitingOn: lists.waitingOn.filter(isMine),
    settling: lists.settling.has(shell.id),
  });
};

/** A thread's wake sources, or null when the thread does not exist. */
export const wakeSourcesFor = Effect.fn("t4.wakeSourcesFor")(function* (threadId: string) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const shell = yield* threads
    .getThreadShell(ThreadId.make(threadId))
    .pipe(Effect.orElseSucceed(() => null));
  if (shell === null) return null;
  const childTasks = yield* threads
    .getThreadRecords(shell.id, ["subagents"], { omitSettledSubagents: true })
    .pipe(
      Effect.map((records) => records.subagents),
      Effect.orElseSucceed(() => []),
    );
  return wakeSourcesIn(yield* readLists(threadId), shell, childTasks);
});

/**
 * For a look at many threads: each list is read once, for all of them. It leaves out child tasks and
 * lists that cannot be read, so only `wakeSourcesFor` can tell that nothing wakes a thread.
 */
export const wakeSourcesInLists = Effect.fn("t4.wakeSourcesInLists")(function* () {
  const lists = yield* readLists();
  return (shell: Shell) => wakeSourcesIn(lists, shell, []);
});

/**
 * The thread a Codex turn belongs to. Codex's Stop hook gets its own turn id,
 * not T3's thread id (its hooks don't see the thread's shell environment);
 * T3 indexes Codex native turn ids (migration 065).
 */
export const threadOfCodexTurn = Effect.fn("t4.threadOfCodexTurn")(function* (turnId: string) {
  const sql = yield* SqlClient.SqlClient;
  const rows = yield* sql<{ readonly thread_id: string }>`
    SELECT thread_id
    FROM orchestration_v2_projection_provider_turns
    WHERE json_extract(payload_json, '$.nativeTurnRef.driver') = 'codex'
      AND json_extract(payload_json, '$.nativeTurnRef.nativeId') = ${turnId}
    LIMIT 1
  `.pipe(
    NodeSqliteClient.readOnly,
    Effect.orElseSucceed(() => []),
  );
  return rows[0]?.thread_id ?? null;
});
