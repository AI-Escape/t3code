/**
 * t4 fork (AI-167): an answer from the dashboard carries a submission id, so a retry of the same
 * answer replays the first result (the orchestrator's command receipt) instead of answering twice,
 * and a card closed before the answer landed refuses it with the reason.
 */
import { CommandId } from "@t3tools/contracts";

export const RUNTIME_REQUEST_REPLACED_MESSAGE =
  "This question was closed before your answer arrived - a newer question replaced it or it was dismissed.";
export const RUNTIME_REQUEST_ALREADY_ANSWERED_MESSAGE = "This question was already answered.";

const SUBMISSION_ID = /^[A-Za-z0-9_-]{8,80}$/;

/** The command id for a dashboard answer: stable per submission, random without one. */
export const dashboardAnswerCommandId = (
  requestId: string,
  submissionId: string | undefined,
  random: string,
): CommandId =>
  CommandId.make(
    submissionId !== undefined && SUBMISSION_ID.test(submissionId)
      ? `t4:dashboard-answer:${requestId}:${submissionId}`
      : `t4:dashboard-answer:${random}`,
  );


/** The message a message-mode card's answer is sent as (`async-answer:<requestId>`). */
export const isCardAnswerMessage = (command: {
  readonly createdBy: string;
  readonly messageId: string;
}): boolean => command.createdBy === "user" && command.messageId.startsWith("async-answer:");
