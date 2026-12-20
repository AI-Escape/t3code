import { CommandId, MessageId, type OrchestrationV2Command } from "@t3tools/contracts";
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

export const MAX_OVERDUE_ARM_MS = 24 * 60 * 60 * 1000;

const isNonBlockingMessageQuestion = (
  req: ProjectionStore.ProjectionLimitRecoveryCandidate["pendingRuntimeRequest"],
): boolean => req !== null && req.kind === "user_input" && req.blocking === false;

export function limitRecoveryCommand(
  thread: ProjectionStore.ProjectionLimitRecoveryCandidate,
  autoResume: boolean,
  nowMs: number,
  snooze = false,
): OrchestrationV2Command | null {
  const hasOpenMessageCard = isNonBlockingMessageQuestion(thread.pendingRuntimeRequest);
  if (
    thread.status !== "failed" ||
    thread.lastErrorClass !== "usage_limit" ||
    !thread.latestRunId ||
    !thread.usageLimitResetAt ||
    thread.archivedAt !== null ||
    thread.settledOverride === "settled" ||
    // t4 fork (AI-561): non-blocking message-mode question cards do not block limit recovery.
    (thread.pendingRuntimeRequest !== null && !hasOpenMessageCard)
  )
    return null;
  const resetMs = Date.parse(thread.usageLimitResetAt);
  // An already-expired window reported with a fresh failure cannot start a retry loop.
  if (
    !Number.isFinite(resetMs) ||
    resetMs <= DateTime.toEpochMillis(thread.latestRunCompletedAt ?? thread.updatedAt)
  )
    return null;
  const identity = `${thread.id}:${thread.latestRunId}:${resetMs}`;
  const recovery = thread.limitRecovery;
  if (recovery?.runId !== thread.latestRunId || recovery.resetAt !== thread.usageLimitResetAt) {
    if (nowMs - resetMs > MAX_OVERDUE_ARM_MS) return null;
    if (!autoResume && (!snooze || resetMs <= nowMs)) return null;
    return {
      type: "thread.metadata.update",
      commandId: CommandId.make(`limit-arm:${identity}`),
      threadId: thread.id,
      limitRecovery: {
        runId: thread.latestRunId,
        resetAt: thread.usageLimitResetAt,
        autoResume,
        snooze: snooze && resetMs > nowMs,
      },
    };
  }
  // t4: a resume this sweep armed on its own (`limit-arm:`) follows the
  // setting as it is now. usa-rs turned auto-resume off with 27 threads
  // already armed for one reset (2026-11-06); a resume the user asked for
  // still runs.
  if (
    !recovery.autoResume ||
    (!autoResume && recovery.requestId?.startsWith("limit-arm:")) ||
    resetMs > nowMs ||
    (thread.snoozedUntil != null && DateTime.toEpochMillis(thread.snoozedUntil) > nowMs)
  )
    return null;
  const deliveryIdentity = `${identity}:${recovery.requestId ?? "legacy"}`;
  return {
    type: "message.dispatch",
    commandId: CommandId.make(`limit-resume:${deliveryIdentity}`),
    messageId: MessageId.make(`limit-resume:${deliveryIdentity}`),
    threadId: thread.id,
    usageLimitContinuationOfRunId: thread.latestRunId,
    ...(recovery.requestId === undefined
      ? {}
      : { usageLimitRecoveryRequestId: recovery.requestId }),
    text: hasOpenMessageCard
      ? "Continue where you left off. If your open question card is still missing its final brief or required UI screenshots/videos, write the full brief as your final reply without reposting a duplicate card."
      : "Continue where you left off.",
    attachments: [],
    dispatchMode: { type: "start_immediately" },
    createdBy: "agent",
    creationSource: "server",
  };
}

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
