/**
 * t4 fork (AI-885): after a usage limit resets, a session that stood still waits in the same line as
 * the stopped ones before a message nobody typed starts it. Here is who waits; the places are given
 * in limitResumePace.ts, in the order of limitResumeOrder.ts (docs/t4/DESIGN.md, AI-877).
 */
import type {
  CommandId,
  OrchestrationV2AppThread,
  OrchestrationV2Command,
  OrchestrationV2Run,
} from "@t3tools/contracts";
import { latestExecutedRun } from "@t3tools/shared/orchestrationV2ThreadError";
import * as DateTime from "effect/DateTime";

import type { ProjectionLimitRecoveryCandidate } from "../orchestration-v2/ProjectionStore.ts";
import { limitRecoveryCommand } from "../orchestration-v2/usageLimitRecovery.ts";
import { carriesCardAnswer, typedByUser } from "./answerReceipts.ts";
import { codexAccountFromSessionId } from "./codexAccounts.ts";
import { stoppedAtMs } from "./limitResumeOrder.ts";
import { isAccountHandOff, type StartRequest, type StoppedSession } from "./limitResumePace.ts";
import { isT4Note, stallNoteCutRunId } from "./t4Notes.ts";

// Work that goes on by itself came back within minutes: of 170 sessions a timer or message woke at
// three resets, none had run in the last 30 minutes and 4 in the last 2 hours (usa-rs, 2027-01-01).
export const STANDS_STILL_MS = 60 * 60_000;

type MessageDispatch = Extract<OrchestrationV2Command, { readonly type: "message.dispatch" }>;

/** By who sent it and why: only what nobody typed, and what does not go on with a turn, can wait. */
export const mayWaitInLine = (
  command: MessageDispatch,
  thread: Pick<OrchestrationV2AppThread, "lineage">,
): boolean => {
  const message = { ...command, id: command.messageId, runId: undefined };
  return (
    (command.dispatchMode.type === "start_immediately" ||
      command.dispatchMode.type === "queue_after_active") &&
    // A helper belongs to a session that has its place, and that one stands still without it.
    thread.lineage.relationshipToParent !== "subagent" &&
    command.delegatedCompletion === undefined &&
    !carriesCardAnswer(command.messageId) &&
    (!typedByUser(message) || isT4Note(message)) &&
    (command.scheduledTaskId === undefined || command.timerDueAt !== undefined) &&
    command.creationSource !== "provider" &&
    command.idleCompaction === undefined &&
    command.restartContinuationOfRunId === undefined &&
    command.usageLimitContinuationOfRunId === undefined &&
    command.manualContinuationOfRunId === undefined &&
    command.steerFollowUpOfRunId === undefined &&
    stallNoteCutRunId(command.messageId) === undefined
  );
};

/** The prompt the `remind` skill schedules, also behind the header of a wake. */
export const isUserReminder = (prompt: string): boolean =>
  /^(?:WAKE \(scheduled [^\n]*\):\n\n)?REMINDER for the user\b/.test(prompt);

/** Whether this queued message waits in the line: once its session runs again, it follows that. */
export const waitsInLine = (
  run: OrchestrationV2Run,
  runs: ReadonlyArray<OrchestrationV2Run>,
): boolean => {
  if (run.status !== "queued" || run.waitsInLineSince === undefined) return false;
  const endedAt = latestExecutedRun(runs)?.completedAt;
  return endedAt != null && DateTime.isLessThan(endedAt, run.requestedAt);
};

/**
 * Whether this queued message of an idle session is read without anybody's help: in its turn, or
 * once T3 has resumed the session. So nothing may drop it or hold it for a person.
 */
export const goesOnAfterLimit = (
  thread: Pick<OrchestrationV2AppThread, "limitRecovery">,
  run: OrchestrationV2Run,
  runs: ReadonlyArray<OrchestrationV2Run>,
): boolean =>
  run.status === "queued" &&
  run.queueHeld !== true &&
  (waitsInLine(run, runs) ||
    (thread.limitRecovery?.autoResume === true &&
      thread.limitRecovery.runId === latestExecutedRun(runs)?.id));

export const stoppedStartRequest = (thread: ProjectionLimitRecoveryCandidate): StartRequest => ({
  threadId: thread.id,
  instanceId: thread.modelSelection.instanceId,
  model: thread.modelSelection.model,
  resetAt: thread.usageLimitResetAt,
  lastLogin: codexAccountFromSessionId(thread.providerSessionId),
});

/**
 * Those of `candidates` that T3 resumes by itself and at the pace, each with when it may go on.
 * `failedCommand` tells a resume that failed and waits for its retry: nobody waits for that one.
 */
export const stoppedSessionsOf = (
  candidates: ReadonlyArray<ProjectionLimitRecoveryCandidate>,
  autoResume: boolean,
  nowMs: number,
  failedCommand: (id: CommandId) => boolean = () => false,
): ReadonlyArray<StoppedSession> =>
  candidates.flatMap((thread) => {
    const resetMs = Date.parse(thread.usageLimitResetAt ?? "");
    const snoozedMs = thread.snoozedUntil == null ? 0 : DateTime.toEpochMillis(thread.snoozedUntil);
    const dueAt = Math.max(resetMs, snoozedMs);
    const command = limitRecoveryCommand(thread, autoResume, Math.max(nowMs, dueAt));
    const goesOn =
      command?.type === "message.dispatch" ||
      (command?.type === "thread.metadata.update" && command.limitRecovery?.autoResume === true);
    return goesOn &&
      !failedCommand(command.commandId) &&
      !isAccountHandOff(stoppedAtMs(thread), resetMs)
      ? [{ request: stoppedStartRequest(thread), dueAt }]
      : [];
  });
