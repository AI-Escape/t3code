import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import type { OrchestrationV2Command, OrchestrationV2DomainEvent } from "@t3tools/contracts";
import * as DueHint from "../scheduling/DueHint.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettings from "../serverSettings.ts";
import { CLAUDE_INSTANCE_ID, claudeAccountsBlockedUntil } from "../t4/claudeAccounts.ts";
import {
  CODEX_INSTANCE_ID,
  codexAccountFromSessionId,
  codexAccountsBlockedUntil,
} from "../t4/codexAccounts.ts";
import { stoppedSessionsOf, stoppedStartRequest } from "../t4/limitLine.ts";
import {
  comparePlaces,
  type LinePlace,
  limitResumePlaces,
  placeBySince,
  stoppedAtMs,
  type WaitingThread,
} from "../t4/limitResumeOrder.ts";
import {
  cancelStart,
  dashboardStartsUntil,
  findStart,
  type InLine,
  isAccountHandOff,
  loginReader,
  setLine,
  setStoppedSessions,
  type StartRequest,
  stoppedSessions,
  takeStart,
  withClick,
} from "../t4/limitResumePace.ts";
import * as T4Delivery from "../t4/T4Delivery.ts";
import * as T4Ledger from "../t4/T4Ledger.ts";
import * as T4ReleaseAlert from "../t4/T4ReleaseAlert.ts";
import * as T4Store from "../t4/T4Store.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import { routineSpan } from "@t3tools/shared/observability";
import { limitRecoveryCommand } from "./usageLimitRecovery.ts";

// Events that can make a thread a candidate or change its command; streaming items cannot.
const affectsLimitRecovery = (event: OrchestrationV2DomainEvent) =>
  event.type.startsWith("thread.") ||
  event.type === "run.created" ||
  event.type === "run.updated" ||
  event.type === "runtime-request.updated" ||
  event.type.startsWith("provider-session.") ||
  (event.type === "turn-item.updated" && event.payload.type === "error");

const blockedUntilMs = ({ instanceId, model }: Pick<StartRequest, "instanceId" | "model">) =>
  instanceId === CLAUDE_INSTANCE_ID
    ? claudeAccountsBlockedUntil(undefined, model)
    : instanceId === CODEX_INSTANCE_ID
      ? codexAccountsBlockedUntil()
      : 0;

/** t4 fork (AI-885): a session in the line that a message nobody typed wakes. */
export interface WaitingStart {
  readonly request: StartRequest;
  /** For the order it stopped when the message came, not when it last ran. */
  readonly thread: WaitingThread;
}

const waitingStart = ({
  thread,
  run,
  message,
  providerSessionId,
}: ProjectionStore.ProjectionWaitingStart): WaitingStart => {
  const { instanceId, model } = Orchestrator.queuedRunModelSelection(
    { thread, messages: [message] },
    run,
  );
  const since = DateTime.makeUnsafe(run.waitsInLineSince ?? run.requestedAt);
  return {
    request: {
      threadId: thread.id,
      instanceId,
      model,
      lastLogin: codexAccountFromSessionId(providerSessionId),
    },
    thread: { id: thread.id, latestRunCompletedAt: since, updatedAt: since },
  };
};

// A login added or signed in, or a new weekly reading, sends no event the sweep could wake on.
const LOGIN_CHECK_MS = 60_000;
// Those whose reset is still to come can be hundreds, on the one database reader.
const STOPPED_READ_MS = 60_000;
const RETRY_MIN_MS = 60_000;
// A longer wait would itself make the thread late once the cause is gone.
const RETRY_MAX_MS = 5 * 60_000;

/** t4 fork (AI-832): the sweep's commands that failed, and when each may be tried again. */
type FailedCommands = Map<string, { readonly failures: number; readonly retryAt: number }>;

const waitingStartId = (threadId: string) => `waiting-start:${threadId}`;

const recordFailedCommand = (failed: FailedCommands, id: string, nowMs: number) => {
  const failures = (failed.get(id)?.failures ?? 0) + 1;
  const waitMs = Math.min(RETRY_MIN_MS * 2 ** (failures - 1), RETRY_MAX_MS);
  failed.set(id, { failures, retryAt: nowMs + waitMs });
};

/** A resume that can go out now, except one that goes to another free account: that is not paced. */
const wantsResumeSlot = (
  thread: ProjectionStore.ProjectionLimitRecoveryCandidate,
  command: OrchestrationV2Command | null,
  nowMs: number,
  failed: FailedCommands,
): boolean =>
  command?.type === "message.dispatch" &&
  (failed.get(command.commandId)?.retryAt ?? 0) <= nowMs &&
  blockedUntilMs(thread.modelSelection) <= nowMs &&
  !isAccountHandOff(stoppedAtMs(thread), Date.parse(thread.usageLimitResetAt!));

/**
 * t4 fork: one sweep's `commands`, and the `starts` of `waiting` (AI-885), in the order of their
 * places. Each takes a slot of the shared pace, unless the thread goes to another free account;
 * `line` is who still waits, `paced` of them for a slot at `pacedUntil`. Those in `failed` take none.
 */
export function limitRecoveryCommands(
  candidates: ReadonlyArray<ProjectionStore.ProjectionLimitRecoveryCandidate>,
  autoResume: boolean,
  nowMs: number,
  snooze = false,
  failed: FailedCommands = new Map(),
  placeOf: (thread: WaitingThread) => LinePlace = placeBySince,
  waiting: ReadonlyArray<WaitingStart> = [],
) {
  let paced = 0;
  let pacedUntil = Infinity;
  let blockedUntil = Infinity;
  let retryAt = Infinity;
  const produced = new Set<string>();
  const logins = loginReader();
  const commands: Array<{
    readonly thread: ProjectionStore.ProjectionLimitRecoveryCandidate;
    readonly command: OrchestrationV2Command;
  }> = [];
  const starts: Array<WaitingStart> = [];
  const line: Array<WaitingStart> = [];
  const waitsForRetry = (id: string) => {
    produced.add(id);
    const waitUntil = failed.get(id)?.retryAt ?? 0;
    if (waitUntil <= nowMs) return false;
    retryAt = Math.min(retryAt, waitUntil);
    return true;
  };
  const takesSlot = (waits: WaitingStart) => {
    const start = takeStart(waits.request, nowMs, { logins, place: placeOf(waits.thread) });
    if (start.login !== undefined) return true;
    line.push(waits);
    paced++;
    pacedUntil = Math.min(pacedUntil, start.retryAt);
    return false;
  };
  const sendsCommand = (thread: ProjectionStore.ProjectionLimitRecoveryCandidate) => {
    const command = limitRecoveryCommand(thread, autoResume, nowMs, snooze);
    if (command === null || waitsForRetry(command.commandId)) return;
    if (command.type === "message.dispatch") {
      const availableAt = blockedUntilMs(thread.modelSelection);
      if (availableAt > nowMs) {
        blockedUntil = Math.min(blockedUntil, availableAt);
        line.push({ request: stoppedStartRequest(thread), thread });
        return;
      }
      const heldUntil = dashboardStartsUntil(thread.id, nowMs);
      if (heldUntil !== null) {
        retryAt = Math.min(retryAt, heldUntil);
        return;
      }
    }
    if (
      !wantsResumeSlot(thread, command, nowMs, failed) ||
      takesSlot({ request: stoppedStartRequest(thread), thread })
    )
      commands.push({ thread, command });
  };
  const inOrder = [
    ...candidates.map((thread) => ({ place: placeOf(thread), go: () => sendsCommand(thread) })),
    ...waiting.map((start) => ({
      place: placeOf(start.thread),
      go: () => {
        if (!waitsForRetry(waitingStartId(start.thread.id)) && takesSlot(start)) starts.push(start);
      },
    })),
  ].toSorted((a, b) => comparePlaces(a.place, b.place));
  for (const { go } of inOrder) go();
  for (const id of failed.keys()) if (!produced.has(id)) failed.delete(id);
  return { commands, starts, line, paced, pacedUntil, blockedUntil, retryAt };
}

const makeSweep = Effect.gen(function* () {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const settings = yield* ServerSettings.ServerSettingsService;
  const ledger = yield* T4Ledger.T4Ledger;
  const store = yield* T4Store.T4Store;
  const delivery = yield* T4Delivery.T4Delivery;
  const due = DueHint.make();
  const failed: FailedCommands = new Map();
  // t4 fork (AI-885): the places as last read, by thread and since when it waits.
  let places: ReadonlyMap<string, LinePlace> = new Map();
  const placeKey = (thread: WaitingThread) => `${thread.id}:${stoppedAtMs(thread)}`;
  let allStoppedReadAt = -Infinity;
  yield* forkParked(
    Stream.runForEach(orchestrator.streamDomainEvents, (event) =>
      affectsLimitRecovery(event) ? due.invalidate : Effect.void,
    ),
  );
  yield* forkParked(Stream.runForEach(settings.streamChanges, () => due.invalidate));
  return Effect.fn("UsageLimitRecoveryWorker.sweep", { attributes: routineSpan })(function* () {
    const now = yield* DateTime.now;
    const nowMs = DateTime.toEpochMillis(now);
    if (yield* due.isIdle(nowMs)) return;
    const readVersion = yield* due.version;
    const preferences = yield* settings.getSettings;
    const { autoResumeLimitedThreads: autoResume, snoozeLimitedThreads: snooze } = preferences;
    const readsAllStopped = nowMs - allStoppedReadAt >= STOPPED_READ_MS;
    const candidates = yield* projections.getLimitRecoveryCandidates({
      now,
      autoResume,
      snooze,
      includePendingResumes: readsAllStopped,
    });
    if (readsAllStopped) allStoppedReadAt = nowMs;
    const stopped = stoppedSessionsOf(
      candidates,
      autoResume,
      nowMs,
      (id) => (failed.get(id)?.retryAt ?? 0) > nowMs,
    );
    const read = new Set(candidates.map(({ id }): string => id));
    const notDue = readsAllStopped
      ? []
      : (stoppedSessions() ?? []).filter(
          ({ request, dueAt }) => dueAt > nowMs && !read.has(request.threadId),
        );
    setStoppedSessions([...stopped, ...notDue]);
    const waiting = (yield* projections.getWaitingStarts).map(waitingStart);
    // t4 fork (AI-868): the order needs every open thread. Hundreds can be due for hours, so read
    // them only when a slot is free and there is a choice.
    const logins = loginReader();
    const choosesNow =
      [
        ...candidates
          .filter((thread) =>
            wantsResumeSlot(
              thread,
              limitRecoveryCommand(thread, autoResume, nowMs, snooze),
              nowMs,
              failed,
            ),
          )
          .map(stoppedStartRequest),
        ...waiting.map(({ request }) => request),
      ].filter((request) => findStart(request, nowMs, { logins }).login !== undefined).length > 1;
    if (choosesNow) {
      yield* ledger.world({ location: "active", unsettledOnly: true }).pipe(
        Effect.map((world) => {
          const placeOf = limitResumePlaces(world, ledger.isReleaseManager);
          places = new Map(
            [...candidates, ...waiting.map(({ thread }) => thread)].map((thread) => [
              placeKey(thread),
              placeOf(thread),
            ]),
          );
        }),
        Effect.catchCause((cause) =>
          Effect.logWarning("orchestration-v2.limit-recovery.order-unavailable", { cause }),
        ),
      );
    }
    // The sweep goes through the line in its order, so only a person's click can be ahead.
    setLine([], nowMs);
    const { commands, starts, line, paced, pacedUntil, blockedUntil, retryAt } =
      limitRecoveryCommands(
        candidates,
        autoResume,
        nowMs,
        snooze,
        failed,
        (thread) =>
          withClick(thread.id, places.get(placeKey(thread)) ?? placeBySince(thread), nowMs),
        waiting,
      );
    setLine(
      line.map(({ request, thread }): InLine => ({
        request,
        place: places.get(placeKey(thread)) ?? null,
      })),
      nowMs,
    );
    for (const { thread, command } of commands) {
      yield* Effect.gen(function* () {
        if (command.type === "thread.metadata.update" && command.limitRecovery != null) {
          yield* orchestrator.autoArmLimitRecovery({
            commandId: command.commandId,
            threadId: command.threadId,
            limitRecovery: command.limitRecovery,
          });
        } else if (blockedUntilMs(thread.modelSelection) <= nowMs) {
          // The previous dispatch can have exhausted the last account in this same sweep.
          const resumed = yield* T4ReleaseAlert.resumeWithHeldNotes({
            store,
            delivery,
            threads,
            threadId: thread.id,
            now: nowMs,
          });
          if (!resumed) yield* threads.dispatch(command);
        } else {
          cancelStart(thread.id);
        }
        failed.delete(command.commandId);
      }).pipe(
        Effect.catchCause((cause) => {
          recordFailedCommand(failed, command.commandId, nowMs);
          cancelStart(thread.id);
          return Effect.logWarning("orchestration-v2.limit-recovery.dispatch-failed", {
            threadId: thread.id,
            cause,
          });
        }),
      );
    }
    for (const { request, thread } of starts) {
      const started = yield* Effect.gen(function* () {
        // The start before it can have used up the last account.
        if (blockedUntilMs(request) > nowMs) return "used-up" as const;
        return yield* orchestrator.startWaitingRun(thread.id);
      }).pipe(
        Effect.catchCause((cause) =>
          Effect.as(
            Effect.logWarning("orchestration-v2.limit-recovery.start-failed", {
              threadId: thread.id,
              cause,
            }),
            false,
          ),
        ),
      );
      if (started === true) continue;
      cancelStart(thread.id);
      // One that cannot start steps aside, so that it does not keep the place from the others.
      if (started === false) recordFailedCommand(failed, waitingStartId(thread.id), nowMs);
    }
    // A sweep that acted, or failed to, re-checks on the next tick.
    if (commands.length + starts.length > 0) return;
    const wakeAt = yield* projections.getLimitRecoveryWakeAt(now);
    // t4 fork: threads the pace held back are due when a login they can use has a slot.
    const checkAt = paced > 0 || blockedUntil < Infinity ? nowMs + LOGIN_CHECK_MS : Infinity;
    // t4 fork (AI-885): a session stopped since the last full read is not among the known ones yet.
    const readAllAt = readsAllStopped ? Infinity : allStoppedReadAt + STOPPED_READ_MS;
    yield* due.record(
      readVersion,
      Math.min(wakeAt ?? Infinity, pacedUntil, blockedUntil, retryAt, checkAt, readAllAt),
      nowMs,
    );
  });
});

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const sweep = yield* makeSweep;
    const scheduler = yield* Scheduler.Scheduler;
    yield* scheduler.register("usage-limit-recovery", sweep());
  }),
);
