import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import type { OrchestrationV2DomainEvent } from "@t3tools/contracts";
import * as DueHint from "../scheduling/DueHint.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettings from "../serverSettings.ts";
import { CLAUDE_INSTANCE_ID, claudeAccountsBlockedUntil } from "../t4/claudeAccounts.ts";
import { CODEX_INSTANCE_ID, codexAccountsBlockedUntil } from "../t4/codexAccounts.ts";
import { isAccountHandOff, nextResumeSlotAt, takeResumeSlot } from "../t4/limitResumePace.ts";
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

/**
 * t4 fork: one sweep's commands, oldest stop first. Resumes take a slot of the
 * shared pace (limitResumePace.ts) unless the thread is being handed to
 * another free Claude account; `paced` counts those left due for a later sweep.
 */
export function limitRecoveryCommands(
  candidates: ReadonlyArray<ProjectionStore.ProjectionLimitRecoveryCandidate>,
  autoResume: boolean,
  nowMs: number,
  snooze = false,
) {
  const stoppedAtMs = (thread: ProjectionStore.ProjectionLimitRecoveryCandidate) =>
    DateTime.toEpochMillis(thread.latestRunCompletedAt ?? thread.updatedAt);
  let paced = 0;
  let blockedUntil = Infinity;
  const commands = candidates
    .toSorted((left, right) => stoppedAtMs(left) - stoppedAtMs(right))
    .flatMap((thread) => {
      const command = limitRecoveryCommand(thread, autoResume, nowMs, snooze);
      if (command === null) return [];
      if (command.type === "message.dispatch") {
        const availableAt = blockedUntilMs(thread);
        if (availableAt > nowMs) {
          blockedUntil = Math.min(blockedUntil, availableAt);
          return [];
        }
      }
      if (
        command.type === "message.dispatch" &&
        !isAccountHandOff(stoppedAtMs(thread), Date.parse(thread.usageLimitResetAt!)) &&
        !takeResumeSlot(nowMs)
      ) {
        paced++;
        return [];
      }
      return [{ thread, command }];
    });
  return { commands, paced, blockedUntil };
}

const makeSweep = Effect.gen(function* () {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const settings = yield* ServerSettings.ServerSettingsService;
  const due = DueHint.make();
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
    const { commands, paced, blockedUntil } = limitRecoveryCommands(
      candidates,
      preferences.autoResumeLimitedThreads,
      nowMs,
      preferences.snoozeLimitedThreads,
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
          yield* threads.dispatch(command);
        }
      }).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("orchestration-v2.limit-recovery.dispatch-failed", {
            threadId: thread.id,
            cause,
          }),
        ),
      );
    }
    // A sweep that acted, or failed to, re-checks on the next tick.
    if (commands.length > 0) return;
    const wakeAt = yield* projections.getLimitRecoveryWakeAt(now);
    // t4 fork: threads the pace held back are due when its next slot frees.
    const pacedAt = paced > 0 ? nextResumeSlotAt(nowMs) : Infinity;
    yield* due.record(readVersion, Math.min(wakeAt ?? Infinity, pacedAt, blockedUntil), nowMs);
  });
});

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const sweep = yield* makeSweep;
    const scheduler = yield* Scheduler.Scheduler;
    yield* scheduler.register("usage-limit-recovery", sweep());
  }),
);
