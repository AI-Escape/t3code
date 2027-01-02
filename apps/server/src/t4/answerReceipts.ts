/**
 * t4 fork (AI-167): an answer from the dashboard carries a submission id, so a retry of the same
 * answer replays the first result (the orchestrator's command receipt) instead of answering twice,
 * and a card closed before the answer landed refuses it with the reason.
 */
import { CommandId, type OrchestrationV2ConversationMessage } from "@t3tools/contracts";

export const RUNTIME_REQUEST_REPLACED_MESSAGE =
  "This question was closed before your answer arrived - a newer question replaced it or it was dismissed.";
export const RUNTIME_REQUEST_ALREADY_ANSWERED_MESSAGE = "This question was already answered.";

export const SUBMISSION_ID = /^[A-Za-z0-9_-]{8,80}$/;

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

/**
 * Ids of the messages that bring the user's answer to a card: a question's, one whose card was
 * closed or replaced meanwhile (T4Http), a secret card's, a link card's and a timed wake's.
 */
const CARD_ANSWER_ID =
  /^(?:async-answer:|message:t4:dashboard-answer:|message:secret-request:|message:link-request:|t4:timed-wake:)/;
/** Put before the id of a message that Stop dropped unread, once per Stop (T4UnreadSteerReactor). */
const SENT_AGAIN = /^(?:message:t4-unread-steer:)+/;

/** In front of a message that Stop dropped unread, when it is sent again (T4UnreadSteerReactor). */
const UNREAD_STEER_NOTE =
  "You were stopped before you read this message, which arrived while your last turn ran:";
const UNREAD_USER_NOTE =
  "You were stopped before you read this message from the user, which arrived while your last turn ran:";

/** The user typed this message, also when Stop dropped it unread and it is sent again. */
export const typedByUser = (
  message: Pick<OrchestrationV2ConversationMessage, "createdBy" | "scheduledTaskId" | "text">,
): boolean =>
  (message.createdBy === "user" && message.scheduledTaskId === undefined) ||
  message.text.startsWith(UNREAD_USER_NOTE);

/** The text of a message that Stop dropped unread, as it is sent again. */
export const withUnreadNote = (
  message: Pick<OrchestrationV2ConversationMessage, "createdBy" | "scheduledTaskId" | "text">,
): string => `${typedByUser(message) ? UNREAD_USER_NOTE : UNREAD_STEER_NOTE}\n\n${message.text}`;

/** The user answers a card with this message, now. */
export const isCardAnswer = (messageId: string): boolean => CARD_ANSWER_ID.test(messageId);

/** The session waits for this message, so it is read next (AI-866). Also when it is sent again. */
export const carriesCardAnswer = (messageId: string): boolean =>
  isCardAnswer(messageId.replace(SENT_AGAIN, ""));

/** Starts the key of the message that a stopped release manager goes on with (AI-871). */
export const RM_RESTART_KEY_PREFIX = "t4:dashboard-answer:rm-restart:";

/** It brings what the user wrote meanwhile, so nothing that waits may start before it. */
export const restartsReleaseManager = (messageId: string): boolean =>
  messageId.startsWith(`message:${RM_RESTART_KEY_PREFIX}`);

interface AskedQuestion {
  readonly id: string;
  readonly question: string;
  readonly options: ReadonlyArray<{ readonly label: string }>;
}
type GivenAnswers = Readonly<Record<string, string | ReadonlyArray<string>>>;

const picksOf = (answer: string | ReadonlyArray<string> | undefined) =>
  answer === undefined ? [] : typeof answer === "string" ? [answer] : answer;

const normalizeNewlines = (text: string): string => text.replace(/\r\n?/g, "\n");

const quoteQuestionText = (question: string): string => {
  const trimmed = normalizeNewlines(question).trim();
  if (trimmed.length === 0) return "";
  return trimmed
    .split("\n")
    .map((line) => (line.length > 0 ? `> ${line}` : ">"))
    .join("\n");
};

const formatMultiSelectPick = (pick: string): string =>
  normalizeNewlines(pick)
    .trim()
    .split("\n")
    .map((line, index) => (index === 0 ? `- ${line}` : line.length > 0 ? `  ${line}` : ""))
    .join("\n");

/**
 * t4 fork (AI-225): format one card question and answer for a message-mode reply.
 * Each question line starts with `>` followed by a blank line so Markdown does not
 * fold the answer into the blockquote, and multi-select picks render as `- ` bullets
 * with indented continuation lines for multi-line notes.
 */
export const formatQuestionAnswerReply = (
  question: string,
  answer: string | ReadonlyArray<string> | undefined,
): string => {
  const quoted = quoteQuestionText(question);
  const body =
    answer === undefined
      ? ""
      : typeof answer === "string"
        ? normalizeNewlines(answer).trim()
        : answer
            .map((pick) => normalizeNewlines(pick).trim())
            .filter((pick) => pick.length > 0)
            .map(formatMultiSelectPick)
            .join("\n");
  if (quoted.length === 0) return body;
  if (body.length === 0) return quoted;
  return `${quoted}\n\n${body}`;
};

/** Whether an answer holds words of the user's own, not only option picks. */
export const hasOwnWords = (
  questions: ReadonlyArray<AskedQuestion>,
  answers: GivenAnswers,
): boolean =>
  questions.some((question) =>
    picksOf(answers[question.id]).some(
      (pick) => !question.options.some((option) => option.label === pick),
    ),
  );

/** An answer that reached a closed card, sent to the agent as a plain message. */
export const closedCardAnswerText = (
  questions: ReadonlyArray<AskedQuestion>,
  answers: GivenAnswers,
  replaced: boolean,
): string =>
  [
    replaced
      ? "My answer to your earlier question - you replaced it with a newer one before my answer arrived:"
      : "More on your question, which was already answered:",
    ...questions.map((question) =>
      formatQuestionAnswerReply(question.question, answers[question.id]),
    ),
  ].join("\n\n");
