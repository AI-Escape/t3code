import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import type {
  CommandId,
  OrchestrationV2Command,
  OrchestrationV2DomainEvent,
} from "@t3tools/contracts";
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
import { limitResumeOrder, oldestStopFirst, stoppedAtMs } from "../t4/limitResumeOrder.ts";
import {
  cancelStart,
  dashboardStartsUntil,
  findStart,
  isAccountHandOff,
  loginReader,
  type StartRequest,
  takeStart,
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

const blockedUntilMs = ({ modelSelection }: ProjectionStore.ProjectionLimitRecoveryCandidate) =>
  modelSelection.instanceId === CLAUDE_INSTANCE_ID
    ? claudeAccountsBlockedUntil(undefined, modelSelection.model)
    : modelSelection.instanceId === CODEX_INSTANCE_ID
      ? codexAccountsBlockedUntil()
      : 0;

const startRequest = (thread: ProjectionStore.ProjectionLimitRecoveryCandidate): StartRequest => ({
  threadId: thread.id,
  instanceId: thread.modelSelection.instanceId,
  model: thread.modelSelection.model,
  resetAt: thread.usageLimitResetAt,
  lastLogin: codexAccountFromSessionId(thread.providerSessionId),
});

// A login added or signed in, or a new weekly reading, sends no event the sweep could wake on.
const LOGIN_CHECK_MS = 60_000;
const RETRY_MIN_MS = 60_000;
// A longer wait would itself make the thread late once the cause is gone.
const RETRY_MAX_MS = 5 * 60_000;

/** t4 fork (AI-832): the sweep's commands that failed, and when each may be tried again. */
type FailedCommands = Map<CommandId, { readonly failures: number; readonly retryAt: number }>;

const recordFailedCommand = (failed: FailedCommands, id: CommandId, nowMs: number) => {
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
  blockedUntilMs(thread) <= nowMs &&
  !isAccountHandOff(stoppedAtMs(thread), Date.parse(thread.usageLimitResetAt!));

/**
 * t4 fork: one sweep's commands, in the given order (limitResumeOrder.ts). A resume takes a slot of
 * the shared pace (limitResumePace.ts) unless the thread goes to another free account; `paced`
 * counts those held for a later sweep, and the first of them can go at `pacedUntil`. A held one does
 * not hold up those behind it. A command in `failed` waits for its retry time and takes no slot.
 */
export function limitRecoveryCommands(
  candidates: ReadonlyArray<ProjectionStore.ProjectionLimitRecoveryCandidate>,
  autoResume: boolean,
  nowMs: number,
  snooze = false,
  failed: FailedCommands = new Map(),
  order = oldestStopFirst,
) {
  let paced = 0;
  let pacedUntil = Infinity;
  let blockedUntil = Infinity;
  let retryAt = Infinity;
  const produced = new Set<CommandId>();
  const logins = loginReader();
  const commands = candidates.toSorted(order).flatMap((thread) => {
    const command = limitRecoveryCommand(thread, autoResume, nowMs, snooze);
    if (command === null) return [];
    produced.add(command.commandId);
    const waitUntil = failed.get(command.commandId)?.retryAt ?? 0;
    if (waitUntil > nowMs) {
      retryAt = Math.min(retryAt, waitUntil);
      return [];
    }
    if (command.type === "message.dispatch") {
      const availableAt = blockedUntilMs(thread);
      if (availableAt > nowMs) {
        blockedUntil = Math.min(blockedUntil, availableAt);
        return [];
      }
      const heldUntil = dashboardStartsUntil(thread.id, nowMs);
      if (heldUntil !== null) {
        retryAt = Math.min(retryAt, heldUntil);
        return [];
      }
    }
    if (wantsResumeSlot(thread, command, nowMs, failed)) {
      const start = takeStart(startRequest(thread), nowMs, { logins });
      if (start.login === undefined) {
        paced++;
        pacedUntil = Math.min(pacedUntil, start.retryAt);
        return [];
      }
    }
    return [{ thread, command }];
  });
  for (const id of failed.keys()) if (!produced.has(id)) failed.delete(id);
  return { commands, paced, pacedUntil, blockedUntil, retryAt };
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
    const candidates = yield* projections.getLimitRecoveryCandidates({
      now,
      autoResume: preferences.autoResumeLimitedThreads,
      snooze: preferences.snoozeLimitedThreads,
    });
    const { autoResumeLimitedThreads: autoResume, snoozeLimitedThreads: snooze } = preferences;
    // t4 fork (AI-868): the order needs every open thread. Hundreds can be due for hours, so read
    // them only when a slot is free and there is a choice.
    const logins = loginReader();
    const choosesNow =
      candidates.filter(
        (thread) =>
          wantsResumeSlot(
            thread,
            limitRecoveryCommand(thread, autoResume, nowMs, snooze),
            nowMs,
            failed,
          ) && findStart(startRequest(thread), nowMs, { logins }).login !== undefined,
      ).length > 1;
    const order = choosesNow
      ? yield* ledger.world({ location: "active", unsettledOnly: true }).pipe(
          Effect.map((world) => limitResumeOrder(world, ledger.isReleaseManager)),
          Effect.catchCause((cause) =>
            Effect.as(
              Effect.logWarning("orchestration-v2.limit-recovery.order-unavailable", { cause }),
              oldestStopFirst,
            ),
          ),
        )
      : oldestStopFirst;
    const { commands, paced, pacedUntil, blockedUntil, retryAt } = limitRecoveryCommands(
      candidates,
      autoResume,
      nowMs,
      snooze,
      failed,
      order,
    );
    for (const { thread, command } of commands) {
      yield* Effect.gen(function* () {
        if (command.type === "thread.metadata.update" && command.limitRecovery != null) {
          yield* orchestrator.autoArmLimitRecovery({
            commandId: command.commandId,
            threadId: command.threadId,
            limitRecovery: command.limitRecovery,
          });
        } else if (blockedUntilMs(thread) <= nowMs) {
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
    // A sweep that acted, or failed to, re-checks on the next tick.
    if (commands.length > 0) return;
    const wakeAt = yield* projections.getLimitRecoveryWakeAt(now);
    // t4 fork: threads the pace held back are due when a login they can use has a slot.
    const checkAt = paced > 0 || blockedUntil < Infinity ? nowMs + LOGIN_CHECK_MS : Infinity;
    yield* due.record(
      readVersion,
      Math.min(wakeAt ?? Infinity, pacedUntil, blockedUntil, retryAt, checkAt),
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
