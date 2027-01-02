/**
 * t4 fork (AI-901): a release manager reads what waits for it in one turn. T3 starts one turn per
 * waiting message and needs up to a minute between two turns, so on a busy afternoon messages came
 * in faster than it could read them, and the last of 52 waited for most of an hour.
 */
import {
  type ModelSelection,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2Run,
  withMessageSenderNote,
} from "@t3tools/contracts";
import { modelSelectionsEqual } from "@t3tools/shared/model";
import * as DateTime from "effect/DateTime";

import { isSlashCommandMessage } from "../orchestration-v2/ContextHandoffDelivery.ts";
import { carriesCardAnswer, typedByUser } from "./answerReceipts.ts";
import { formatPacificTime } from "./pacificTime.ts";
import { withoutBrief } from "./rmBrief.ts";
import { carriesNotes } from "./rmHeldNotes.ts";

type Message = OrchestrationV2ConversationMessage;

/** A waiting run with its message, and the model it would run on. */
export interface Waiting {
  readonly run: OrchestrationV2Run;
  readonly message: Message;
  readonly modelSelection: ModelSelection;
}

/**
 * The most one turn takes. When a turn fails before the provider got its message, the next turn
 * brings it along whole only up to 64,000 bytes (`handoffBudget.ts`).
 */
const MAX_TOGETHER_BYTES = 48_000;

/** What the user typed or answered, also when another thread's message brings it along. */
export const isUsersWord = (message: Message): boolean =>
  typedByUser(message) || carriesCardAnswer(message.id) || carriesNotes(message.text);

/** The user's own words come first in a release manager's line; the rest keeps its order. */
export const usersWordsFirst = (
  ordered: ReadonlyArray<OrchestrationV2Run>,
  messages: ReadonlyArray<Message>,
): ReadonlyArray<OrchestrationV2Run> => {
  const theirs = new Set(messages.filter(isUsersWord).map((message) => message.id));
  return [
    ...ordered.filter((run) => theirs.has(run.userMessageId)),
    ...ordered.filter((run) => !theirs.has(run.userMessageId)),
  ];
};

const senderNote = (message: Message): string => withMessageSenderNote(message, "");

/** A command or skill mention, which the provider only runs when it opens the prompt. */
const isCommand = (message: Message): boolean =>
  isSlashCommandMessage(message) ||
  (senderNote(message) !== "" && withMessageSenderNote(message, message.text) === message.text);

/** A plain message from a thread or from t4. Whatever T3 follows up by its run keeps its own turn. */
const canJoin = ({ run, message }: Waiting): boolean =>
  message.createdBy !== "user" &&
  !isUsersWord(message) &&
  message.notification === undefined &&
  message.delegatedCompletion === undefined &&
  message.scheduledTaskId === undefined &&
  message.idleCompaction === undefined &&
  message.context === undefined &&
  message.joinedMessageIds === undefined &&
  message.attachments.length === 0 &&
  !isCommand(message) &&
  run.queueHeld !== true &&
  run.freshContext !== true &&
  run.outputSchema === undefined &&
  run.delegatedTaskId === undefined &&
  run.restartContinuationOfRunId === undefined &&
  run.manualContinuationOfRunId === undefined &&
  run.usageLimitContinuationOfRunId === undefined;

/**
 * The first waiting message as the release manager reads it: with the queue line of this moment,
 * and with the messages behind it that fit, each in full. `others` are the runs it stands for too.
 */
export const readTogether = (input: {
  readonly first: Waiting;
  readonly behind: ReadonlyArray<Waiting>;
  readonly brief: string;
  readonly now: number;
}): { readonly message: Message; readonly others: ReadonlyArray<Waiting> } => {
  const { first, brief, now } = input;
  if (!canJoin(first)) return { message: first.message, others: [] };
  const part = ({ message, run }: Waiting) => ({
    at: formatPacificTime(DateTime.toEpochMillis(run.requestedAt), now),
    text: [senderNote(message), withoutBrief(message.text)]
      .filter((text) => text !== "")
      .join("\n\n"),
  });
  const parts = [part(first)];
  const others: Array<Waiting> = [];
  let bytes = Buffer.byteLength(parts[0]!.text);
  for (const waiting of input.behind) {
    if (!canJoin(waiting) || !modelSelectionsEqual(waiting.modelSelection, first.modelSelection)) {
      continue;
    }
    const next = part(waiting);
    bytes += Buffer.byteLength(next.text);
    if (bytes > MAX_TOGETHER_BYTES) break;
    parts.push(next);
    others.push(waiting);
  }
  if (others.length === 0) {
    const text = withoutBrief(first.message.text);
    // Only a message that was sent with a queue line gets a new one.
    return {
      message:
        brief === "" || text === first.message.text
          ? first.message
          : { ...first.message, text: brief + text },
      others,
    };
  }
  // It has no single sender. Every part names its own.
  const { senderThreadId: _sender, linkedSender: _linked, ...message } = first.message;
  return {
    message: {
      ...message,
      createdBy: "agent",
      creationSource: "mcp",
      joinedMessageIds: [first, ...others].map((waiting) => waiting.message.id),
      text: [
        `${brief}(t4: ${parts.length} messages waited for you. They follow in full, oldest first. Act on all of them in this turn. Each one that expects a reply gets its own, to the thread it names.)`,
        ...parts.map(
          ({ at, text }, index) => `=== ${index + 1} of ${parts.length}, sent ${at} ===\n${text}`,
        ),
      ].join("\n\n"),
    },
    others,
  };
};
