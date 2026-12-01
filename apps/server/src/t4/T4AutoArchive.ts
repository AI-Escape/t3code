/**
 * t4 fork: settled threads are archived `T4_ARCHIVE_SETTLED_HOURS` (default 48; 0 is off) after
 * settling, with subagents of archived parents. Never: release managers, standing roles, a thread
 * kept open or with a wake due (AI-167), or one running, asking, or with background work.
 */
import { CommandId, type OrchestrationV2ThreadShell, ThreadId } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ScheduledTasks from "../scheduledTasks/ScheduledTaskService.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4Store from "./T4Store.ts";
import { isRunning, isSettled, shortId } from "./T4Threads.ts";

type Shell = OrchestrationV2ThreadShell;

const PER_PASS = 100;
const hoursSetting = Number(process.env.T4_ARCHIVE_SETTLED_HOURS ?? "48");
const ARCHIVE_SETTLED_MS =
  Number.isFinite(hoursSetting) && hoursSetting > 0 ? hoursSetting * 3600_000 : null;

const busy = (thread: Shell) =>
  isRunning(thread) ||
  thread.pendingRuntimeRequest !== null ||
  (thread.pendingBackgroundTasks?.length ?? 0) > 0;

/** The threads to archive now, given every thread (archived ones included). */
export const toArchive = (
  threads: ReadonlyArray<Shell>,
  stays: (thread: Shell) => boolean,
  nowMs: number,
  afterMs: number,
): ReadonlyArray<Shell> => {
  const byId = new Map(threads.map((thread) => [thread.id as string, thread]));
  const longSettled = (thread: Shell) =>
    thread.archivedAt === null &&
    thread.deletedAt === null &&
    isSettled(thread) &&
    nowMs - DateTime.toEpochMillis(thread.settledAt ?? thread.updatedAt) >= afterMs &&
    // Untouched as long too: a thread unarchived in T3's own UI (which leaves
    // it settled) is not archived again right away. The dashboard's Restore
    // also unsettles it.
    nowMs - DateTime.toEpochMillis(thread.updatedAt) >= afterMs &&
    !busy(thread) &&
    !stays(thread);
  const settled = threads.filter(
    (thread) => thread.lineage.relationshipToParent !== "subagent" && longSettled(thread),
  );
  const archived = new Set(settled.map((thread) => thread.id as string));
  const helpers = threads.filter((thread) => {
    if (thread.lineage.relationshipToParent !== "subagent") return false;
    if (thread.archivedAt !== null || thread.deletedAt !== null || busy(thread)) return false;
    const parentId = thread.lineage.parentThreadId;
    if (parentId === null) return false;
    const parent = byId.get(parentId);
    return (
      parent === undefined ||
      parent.archivedAt !== null ||
      parent.deletedAt !== null ||
      archived.has(parentId)
    );
  });
  return [...settled, ...helpers].slice(0, PER_PASS);
};

export const sweep = Effect.gen(function* () {
  if (ARCHIVE_SETTLED_MS === null) return;
  const ledger = yield* T4Ledger.T4Ledger;
  const store = yield* T4Store.T4Store;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const crypto = yield* SecureRandom.SecureRandom;
  const world = yield* ledger.world();
  const now = yield* Clock.currentTimeMillis;
  const kept = yield* store.keepOpen();
  const scheduledTasks = yield* Effect.serviceOption(ScheduledTasks.ScheduledTaskService);
  const waking = new Set(
    scheduledTasks._tag === "Some"
      ? (yield* scheduledTasks.value.list()).tasks.flatMap((task) =>
          task.threadId !== null && task.enabled && task.nextRunAt !== null ? [task.threadId] : [],
        )
      : [],
  );
  const targets = toArchive(
    world.threads,
    (thread) =>
      kept.has(thread.id) ||
      waking.has(thread.id) ||
      ledger.isReleaseManager(world, thread) ||
      T4Ledger.standingRoleOf(world, thread.id) !== undefined,
    now,
    ARCHIVE_SETTLED_MS,
  );
  if (targets.length === 0) return;
  let done = 0;
  for (const thread of targets) {
    const uuid = yield* crypto.uuidV4().pipe(Effect.orDie);
    const ok = yield* threads
      .dispatch({
        type: "thread.archive",
        commandId: CommandId.make(`t4:auto-archive:${uuid}`),
        threadId: ThreadId.make(thread.id),
      })
      .pipe(
        Effect.as(true),
        Effect.catchCause((cause) =>
          Effect.logWarning("t4: auto-archive failed", {
            threadId: shortId(thread.id),
            cause,
          }).pipe(Effect.as(false)),
        ),
      );
    if (ok) done += 1;
  }
  yield* Effect.logInfo("t4: archived settled threads", { archived: done, of: targets.length });
}).pipe(Effect.ignoreCause({ log: true }));
