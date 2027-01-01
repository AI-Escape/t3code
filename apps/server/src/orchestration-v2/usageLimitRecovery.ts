import {
  CommandId,
  MessageId,
  type OrchestrationV2Command,
  type OrchestrationV2RuntimeRequest,
  type RunId,
  type ServerSettings,
  type ThreadId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import { formatPacificTime } from "../t4/pacificTime.ts";
import { BRIEF_RESUME_MESSAGE_PREFIX } from "../t4/questionBrief.ts";
import type * as ProjectionStore from "./ProjectionStore.ts";

export const MAX_OVERDUE_ARM_MS = 24 * 60 * 60 * 1000;

/**
 * t4 fork (AI-856): how long after a usage-limit stop a helper's parent is told nothing, so that it
 * does not repeat work T3 is about to resume. 406 of 416 stops with another account free were
 * resumed within it.
 */
export const LIMIT_RESUME_HOLD_MS = 5 * 60 * 1000;

/** t4 fork (AI-856): starts the id of a message the dashboard's resume sends. */
export const LIMIT_RESUME_MESSAGE_PREFIX = "t4:limit-resume:";

/** t4 fork (AI-856): a message that resumes a limit-stopped thread from the dashboard, so its parent is owed the answer. */
export const isDashboardResume = (messageId: MessageId): boolean =>
  messageId.startsWith(LIMIT_RESUME_MESSAGE_PREFIX) ||
  messageId.startsWith(BRIEF_RESUME_MESSAGE_PREFIX);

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

// t4: a resume the sweep set up on its own follows the setting as it is now.
const switchedOff = (
  recovery: NonNullable<ProjectionStore.ProjectionLimitRecoveryCandidate["limitRecovery"]>,
  autoResume: boolean,
): boolean => !autoResume && recovery.requestId?.startsWith("limit-arm:") === true;

/**
 * t4 fork (AI-856): whether T3 resumes this limit-stopped thread by itself ("on": the resume is set
 * up, or the next sweep sets it up), or null. "off": the sweep had set it up and automatic resume
 * was switched off since, so it stays set up but does not run.
 */
export const automaticLimitResume = Effect.fnUntraced(function* <E, R>(
  thread: ProjectionStore.ProjectionLimitRecoveryCandidate,
  settings: Pick<ServerSettings, "autoResumeLimitedThreads" | "snoozeLimitedThreads">,
  nowMs: number,
  stopReachedRun: (threadId: ThreadId, runId: RunId) => Effect.Effect<boolean, E, R>,
) {
  const autoResume = settings.autoResumeLimitedThreads;
  const recovery = thread.limitRecovery;
  if (
    recovery?.autoResume === true &&
    recovery.runId === thread.latestRunId &&
    recovery.resetAt === thread.usageLimitResetAt
  )
    return switchedOff(recovery, autoResume) ? "off" : "on";
  const arm = limitRecoveryCommand(thread, autoResume, nowMs, settings.snoozeLimitedThreads);
  return arm?.type === "thread.metadata.update" &&
    arm.limitRecovery?.autoResume === true &&
    !(yield* stopReachedRun(thread.id, arm.limitRecovery.runId))
    ? "on"
    : null;
});

/**
 * t4 fork (AI-856): what a parent reads about a helper that a usage limit stopped. `resumes` is when
 * T3 resumes it by itself, null when it does not, or "already" once a later run of it started.
 */
export const limitStopNote = (resumes: number | "already" | null, nowMs: number): string => {
  if (resumes === "already") return "It stopped at a usage limit and has gone on since.";
  if (resumes === null) return "It stopped at a usage limit and will not go on by itself.";
  const time = formatPacificTime(resumes, nowMs);
  const when =
    time === null
      ? "once an account is free"
      : resumes > nowMs
        ? `at about ${time}`
        : `as soon as it can (it was due at about ${time})`;
  return `It stopped at a usage limit. T3 resumes it by itself ${when}, and its answer then comes as a new message. To use another model now, first stop this one with \`task_cancel\`.`;
};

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
  // usa-rs turned auto-resume off with 27 threads already armed for one reset (2026-11-06); a
  // resume the user asked for still runs.
  if (
    !recovery.autoResume ||
    switchedOff(recovery, autoResume) ||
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
