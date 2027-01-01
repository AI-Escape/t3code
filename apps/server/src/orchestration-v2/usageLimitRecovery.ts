import {
  CommandId,
  MessageId,
  type OrchestrationV2Command,
  type OrchestrationV2RuntimeRequest,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import type * as ProjectionStore from "./ProjectionStore.ts";

export const MAX_OVERDUE_ARM_MS = 24 * 60 * 60 * 1000;

/**
 * t4 fork (AI-838): whether a usage limit resets after the run it stopped ended, so the thread can
 * resume then. An already-expired window reported with a fresh failure cannot start a retry loop.
 */
export const limitResetsAfterStop = (resetAt: string, stoppedAt: DateTime.DateTime): boolean =>
  Date.parse(resetAt) > DateTime.toEpochMillis(stoppedAt);

/**
 * t4 fork (AI-561, AI-832): whether an open request keeps a limited thread from resuming. A
 * message-mode question card does not. `getLimitRecoveryCandidates` spells the same rule in SQL.
 */
export const blocksLimitRecovery = (
  request: Pick<OrchestrationV2RuntimeRequest, "kind" | "status" | "responseCapability">,
): boolean =>
  request.status === "pending" &&
  !(request.kind === "user_input" && request.responseCapability.type === "message");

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
  if (
    !limitResetsAfterStop(thread.usageLimitResetAt, thread.latestRunCompletedAt ?? thread.updatedAt)
  )
    return null;
  const resetMs = Date.parse(thread.usageLimitResetAt);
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
