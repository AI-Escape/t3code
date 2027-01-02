// oxlint-disable effecttsgo/node-builtin-import -- reads local t4 escalation cache file.
/**
 * t4 fork: recover cleanly idle threads that owe an open handoff with zero real wake sources.
 * Nudges once at 30m per handoff fingerprint and notifies non-RM senders once 90m later.
 */
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { type OrchestrationV2ThreadShell, ThreadId } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ScheduledTasks from "../scheduledTasks/ScheduledTaskService.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4ReplyWatch from "./T4ReplyWatch.ts";
import * as T4RunWatch from "./T4RunWatch.ts";
import * as T4Store from "./T4Store.ts";
import {
  ago,
  hasBlockingRuntimeRequest,
  isRetired,
  isRunning,
  isSnoozed,
  lastActivityMs,
  shortId,
} from "./T4Threads.ts";
import * as T4WakeSources from "./T4WakeSources.ts";

const IDLE_GRACE_MS = 30 * 60_000;
const ESCALATE_AFTER_MS = 90 * 60_000;
const MAX_AGE_MS = 14 * 24 * 3600_000;

const GuardRecord = Schema.Struct({
  key: Schema.String,
  nudgedAt: Schema.Finite,
  escalatedAt: Schema.optional(Schema.Finite),
});
type GuardRecord = typeof GuardRecord.Type;
const GuardRecordJson = Schema.fromJsonString(GuardRecord);
const decodeRecord = Schema.decodeUnknownOption(GuardRecordJson);
const encodeRecord = Schema.encodeSync(GuardRecordJson);

const parseRecord = (raw: string | undefined): GuardRecord | undefined =>
  raw === undefined ? undefined : Option.getOrUndefined(decodeRecord(raw));

const readOpenEscalationThreads = (cachePath?: string): ReadonlySet<string> => {
  const filePath =
    cachePath ??
    process.env.T4_ESCALATION_CACHE ??
    NodePath.join(NodeOS.homedir(), ".cache", "t4-escalations", "open.json");
  try {
    const parsed = JSON.parse(NodeFS.readFileSync(filePath, "utf8")) as unknown;
    if (parsed === null || typeof parsed !== "object" || Array.isArray(parsed)) {
      return new Set();
    }
    const open = new Set<string>();
    for (const [threadId, entries] of Object.entries(parsed as Record<string, unknown>)) {
      if (Array.isArray(entries) && entries.length > 0) open.add(threadId);
    }
    return open;
  } catch {
    return new Set();
  }
};

const handoffFingerprint = (
  incoming: ReadonlyArray<Pick<T4Store.T4Handoff, "id" | "createdAt" | "updatedAt">>,
): string =>
  incoming
    .map((entry) => `${entry.id}:${entry.updatedAt ?? entry.createdAt}`)
    .toSorted()
    .join(",");

const isOwedGuardEligible = (input: {
  readonly thread: OrchestrationV2ThreadShell;
  readonly world: T4Ledger.T4World;
  readonly isReleaseManager: boolean;
  readonly now: number;
}): boolean => {
  const { thread, world, isReleaseManager, now } = input;
  if (thread.deletedAt !== null || isRetired(thread)) return false;
  if (isRunning(thread)) return false;
  if (isReleaseManager) return false;
  if (T4Ledger.standingRoleOf(world, thread.id) !== undefined) return false;
  if (thread.delegatedFrom !== undefined) return false;
  if (thread.lineage.relationshipToParent === "subagent") return false;
  // Any open user card (blocking, message-mode, or secret) means the user holds the ball.
  if (thread.pendingRuntimeRequest !== null) return false;
  if (isSnoozed(thread, now)) return false;
  // Only recover cleanly idle/completed threads; never fight usage-limit or failed-turn recovery.
  if (thread.status !== "completed" && thread.status !== "idle") return false;
  return true;
};

const lastTouchMs = (
  thread: OrchestrationV2ThreadShell,
  incoming: ReadonlyArray<Pick<T4Store.T4Handoff, "createdAt" | "updatedAt">>,
): number => {
  const stamps = [
    lastActivityMs(thread),
    ...incoming.map((entry) => Date.parse(entry.updatedAt ?? entry.createdAt)),
  ].filter((value) => Number.isFinite(value));
  return stamps.length === 0 ? Number.NaN : Math.max(...stamps);
};

const isStalled = (wake: T4WakeSources.WakeSources | null): boolean =>
  wake !== null && wake.exempt === null && !wake.settling && wake.sources.length === 0;

const summarizeHandoffs = (incoming: ReadonlyArray<Pick<T4Store.T4Handoff, "summary">>): string =>
  incoming
    .slice(0, 3)
    .map((entry) => `"${entry.summary.trim().slice(0, 90)}"`)
    .join("; ") + (incoming.length > 3 ? ` (+${incoming.length - 3} more)` : "");

const nudgeText = (
  incoming: ReadonlyArray<Pick<T4Store.T4Handoff, "fromThreadId" | "fromTitle" | "summary">>,
  idleMs: number,
  now: number,
): string => {
  const who =
    incoming.length === 1
      ? `"${incoming[0]!.fromTitle}" (${shortId(incoming[0]!.fromThreadId)})`
      : `${incoming.length} threads`;
  const idleFor = ago(now - idleMs, now);
  return (
    `(From t4, not the user) You still owe ${who} an answer (${summarizeHandoffs(incoming)}), ` +
    `you have been idle for ${idleFor}, and nothing is set to wake you (no open card, PR watch, ` +
    `run watch, reply watch, background job, or scheduled wake).\n\n` +
    `Check where things stand (for a PR, check CI/conflicts and call \`watch_pull_request\` if ` +
    `checks are running), set the matching watch if you are waiting on something outside this ` +
    `thread, or answer with \`t3_handoff\` (\`done: true\`; omit \`to\` to hand off a PR to the release manager, or pass \`to\` for a direct reply).`
  );
};

const escalateText = (
  target: Pick<OrchestrationV2ThreadShell, "id" | "title">,
  entries: ReadonlyArray<Pick<T4Store.T4Handoff, "summary">>,
  idleMs: number,
  now: number,
): string =>
  `(From t4, not the user) Thread "${target.title}" (${shortId(target.id)}) still owes you an ` +
  `answer (${summarizeHandoffs(entries)}), has been idle for ${ago(now - idleMs, now)} with no ` +
  `active watches or cards, and did not recover after a t4 nudge. Check on it or take over.`;

export const sweepWith = Effect.fn("t4.T4OwedGuard.sweepWith")(
  function* (options?: { readonly escalationCachePath?: string }) {
    const ledger = yield* T4Ledger.T4Ledger;
    const store = yield* T4Store.T4Store;
    const delivery = yield* T4Delivery.T4Delivery;
    const threads = yield* ThreadManagementService.ThreadManagementService;
    const scheduled = yield* Effect.serviceOption(ScheduledTasks.ScheduledTaskService);
    const runWatch = yield* Effect.serviceOption(T4RunWatch.T4RunWatch);
    const replyWatch = yield* Effect.serviceOption(T4ReplyWatch.T4ReplyWatch);
    const readWakeSources = (threadId: string) => {
      let eff: Effect.Effect<T4WakeSources.WakeSources | null, never, never> =
        T4WakeSources.wakeSourcesFor(threadId).pipe(
          Effect.provideService(T4Store.T4Store, store),
          Effect.provideService(ThreadManagementService.ThreadManagementService, threads),
        );
      if (scheduled._tag === "Some") {
        eff = eff.pipe(Effect.provideService(ScheduledTasks.ScheduledTaskService, scheduled.value));
      }
      if (runWatch._tag === "Some") {
        eff = eff.pipe(Effect.provideService(T4RunWatch.T4RunWatch, runWatch.value));
      }
      if (replyWatch._tag === "Some") {
        eff = eff.pipe(Effect.provideService(T4ReplyWatch.T4ReplyWatch, replyWatch.value));
      }
      return eff;
    };
    const world = yield* ledger.worldForOpenHandoffs();
    const now = yield* Clock.currentTimeMillis;

    const incomingByTarget = new Map<string, Array<T4Store.T4Handoff>>();
    for (const entry of world.live) {
      if (entry.fromThreadId === entry.toThreadId) continue;
      const list = incomingByTarget.get(entry.toThreadId);
      if (list === undefined) incomingByTarget.set(entry.toThreadId, [entry]);
      else list.push(entry);
    }
    if (incomingByTarget.size === 0) return;

    const candidates: Array<{
      readonly thread: OrchestrationV2ThreadShell;
      readonly incoming: ReadonlyArray<T4Store.T4Handoff>;
      readonly idleMs: number;
    }> = [];
    for (const [threadId, incoming] of incomingByTarget) {
      const thread = world.byId.get(threadId);
      if (thread === undefined) continue;
      if (
        !isOwedGuardEligible({
          thread,
          world,
          isReleaseManager: ledger.isReleaseManager(world, thread),
          now,
        })
      )
        continue;
      const touch = lastTouchMs(thread, incoming);
      if (!Number.isFinite(touch)) continue;
      const idleMs = now - touch;
      if (idleMs < IDLE_GRACE_MS || idleMs > MAX_AGE_MS) continue;
      candidates.push({ thread, incoming, idleMs });
    }
    if (candidates.length === 0) return;

    const openEscalations = yield* Effect.sync(() =>
      readOpenEscalationThreads(options?.escalationCachePath),
    );
    const metaKeys = candidates.map(({ thread }) => `owed-guard:${thread.id}`);
    const marks = yield* store.metaValues(metaKeys);
    const inLists = yield* T4WakeSources.wakeSourcesInLists();

    for (const { thread, incoming, idleMs } of candidates) {
      if (openEscalations.has(thread.id)) continue;
      const key = handoffFingerprint(incoming);
      const metaKey = `owed-guard:${thread.id}`;
      const prev = parseRecord(marks.get(metaKey));
      if (
        prev?.key === key &&
        (prev.escalatedAt !== undefined || now - prev.nudgedAt < ESCALATE_AFTER_MS)
      ) {
        continue;
      }
      // Nearly every thread waits for something in the lists; only the others get a look of their own.
      if (!isStalled(inLists(thread)) || !isStalled(yield* readWakeSources(thread.id))) continue;

      const stillStalled = Effect.fn("t4.T4OwedGuard.stillStalled")(
        function* (requiredSender?: string) {
          const fresh = yield* threads
            .getThreadShell(ThreadId.make(thread.id))
            .pipe(Effect.orElseSucceed(() => null));
          if (fresh === null) return false;
          const freshWorld = yield* ledger.world([fresh]);
          if (
            !isOwedGuardEligible({
              thread: fresh,
              world: freshWorld,
              isReleaseManager: ledger.isReleaseManager(freshWorld, fresh),
              now: yield* Clock.currentTimeMillis,
            })
          )
            return false;
          const stillOwes = freshWorld.live.some(
            (entry) =>
              entry.toThreadId === thread.id &&
              (requiredSender === undefined
                ? incoming.some((orig) => orig.id === entry.id)
                : entry.fromThreadId === requiredSender),
          );
          if (!stillOwes) return false;
          return isStalled(yield* readWakeSources(thread.id));
        },
        (effect, _requiredSender?: string) => Effect.orElseSucceed(effect, () => false),
      );

      if (prev?.key !== key) {
        const sent = yield* delivery
          .deliver({
            target: thread,
            text: nudgeText(incoming, idleMs, now),
            patient: true,
            force: true,
            createdBy: "system",
            creationSource: "server",
            deliveryKey: `owed-guard:nudge:${key}`,
            stillCurrent: stillStalled(),
          })
          .pipe(Effect.isSuccess);
        if (!sent) continue;
        yield* store.setMeta(metaKey, encodeRecord({ key, nudgedAt: now }));
        yield* Effect.logInfo("t4: nudged idle thread owing an open handoff", {
          threadId: shortId(thread.id),
          owes: incoming.length,
          idleMinutes: Math.round(idleMs / 60_000),
        });
        continue;
      }

      // Notify non-RM senders once; release managers already receive T4ReleaseGuard follow-ups.
      const bySender = new Map<string, Array<T4Store.T4Handoff>>();
      for (const entry of incoming) {
        const list = bySender.get(entry.fromThreadId);
        if (list === undefined) bySender.set(entry.fromThreadId, [entry]);
        else list.push(entry);
      }

      let allDone = true;
      for (const [senderId, entries] of bySender) {
        const sender = world.byId.get(senderId);
        if (sender === undefined || sender.deletedAt !== null || isRetired(sender)) continue;
        if (ledger.isReleaseManager(world, sender)) continue;
        if (hasBlockingRuntimeRequest(sender) || isSnoozed(sender, now)) {
          allDone = false;
          continue;
        }
        const freshSender = yield* threads
          .getThreadShell(ThreadId.make(sender.id))
          .pipe(Effect.orElseSucceed(() => null));
        if (
          freshSender === null ||
          freshSender.deletedAt !== null ||
          isRetired(freshSender) ||
          hasBlockingRuntimeRequest(freshSender) ||
          isSnoozed(freshSender, now)
        ) {
          allDone = false;
          continue;
        }
        const sent = yield* delivery
          .deliver({
            target: freshSender,
            text: escalateText(thread, entries, idleMs, now),
            patient: true,
            force: true,
            notice: true,
            createdBy: "system",
            creationSource: "server",
            deliveryKey: `owed-guard:escalate:${thread.id}:${key}:${sender.id}`,
            stillCurrent: stillStalled(sender.id),
          })
          .pipe(Effect.isSuccess);
        if (!sent) allDone = false;
      }

      if (allDone) {
        yield* store.setMeta(
          metaKey,
          encodeRecord({ key, nudgedAt: prev.nudgedAt, escalatedAt: now }),
        );
      }
    }
  },
  (effect, _options?: { readonly escalationCachePath?: string }) =>
    Effect.ignoreCause(effect, { log: true }),
);

export const sweep = sweepWith();
