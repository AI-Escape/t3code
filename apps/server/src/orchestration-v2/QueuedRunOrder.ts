import {
  parseGoalCommand,
  type MessageId,
  type OrchestrationV2ConversationMessage,
  type OrchestrationV2Run,
  type OrchestrationV2ThreadProjection,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";

import { carriesCardAnswer } from "../t4/answerReceipts.ts";
import { isUsersWord } from "../t4/rmWaitingMessages.ts";

// Stored queue positions only order runs within one of these lanes; nothing keeps them comparable
// across lanes, so each lane is ordered by itself. A card answer is first in its lane
// (`cardAnswerQueuePosition`), and its lane is then first.
const LANES = ["completion", "notification", "message"] as const;

function queueLane(
  message: Pick<OrchestrationV2ConversationMessage, "delegatedCompletion" | "notification">,
): (typeof LANES)[number] {
  if (message.delegatedCompletion !== undefined) return "completion";
  return message.notification === undefined ? "message" : "notification";
}

/** A delegated completion or wake notification: delivered in request order, never moved by hand. */
export function isAutomaticCompletionRun(
  projection: Pick<OrchestrationV2ThreadProjection, "runs" | "messages">,
  run: OrchestrationV2Run,
): boolean {
  return projection.messages.some(
    (message) => message.id === run.userMessageId && queueLane(message) !== "message",
  );
}

export function queuedRunsInDeliveryOrder(
  projection: Pick<OrchestrationV2ThreadProjection, "runs" | "messages">,
): ReadonlyArray<OrchestrationV2Run> {
  const queued = projection.runs.filter((run) => run.status === "queued");
  if (queued.length < 2) return queued;

  const queuedIds = new Set(queued.map((run) => run.userMessageId));
  const queuedMessages = new Map<MessageId, OrchestrationV2ConversationMessage>();
  for (const message of projection.messages) {
    if (queuedIds.has(message.id)) queuedMessages.set(message.id, message);
  }
  queued.sort(
    (left, right) =>
      (left.queuePosition ?? left.ordinal) - (right.queuePosition ?? right.ordinal) ||
      left.ordinal - right.ordinal,
  );
  const laneOf = (run: OrchestrationV2Run) => {
    const message = queuedMessages.get(run.userMessageId);
    return message === undefined ? "message" : queueLane(message);
  };
  if (queued.every((run) => laneOf(run) === "message")) return queued;
  const goesBefore = (left: OrchestrationV2Run, right: OrchestrationV2Run) => {
    const leftAnswers = carriesCardAnswer(left.userMessageId);
    if (leftAnswers !== carriesCardAnswer(right.userMessageId)) {
      const other = queuedMessages.get((leftAnswers ? right : left).userMessageId);
      if (other === undefined || parseGoalCommand(other) === null) return leftAnswers;
    }
    return DateTime.toEpochMillis(left.requestedAt) < DateTime.toEpochMillis(right.requestedAt);
  };
  const lanes = LANES.map((lane) => ({
    runs: queued.filter((run) => laneOf(run) === lane),
    index: 0,
  }));
  // Each lane keeps its queue order and the lanes interleave by request time, so no kind can
  // hold another back while more of it keeps arriving. The session waits for a card answer, so
  // only a goal command sent before it goes ahead.
  const ordered: Array<OrchestrationV2Run> = [];
  for (;;) {
    let next:
      | { readonly lane: (typeof lanes)[number]; readonly run: OrchestrationV2Run }
      | undefined;
    for (const lane of lanes) {
      const run = lane.runs[lane.index];
      if (run !== undefined && (next === undefined || goesBefore(run, next.run))) {
        next = { lane, run };
      }
    }
    if (next === undefined) return ordered;
    ordered.push(next.run);
    next.lane.index += 1;
  }
}

/** The place behind the waiting messages of the same lane that go ahead, else the first. */
function queuePositionBehind(
  projection: Pick<OrchestrationV2ThreadProjection, "runs" | "messages">,
  incoming: Pick<OrchestrationV2ConversationMessage, "delegatedCompletion" | "notification">,
  goesAhead: (message: OrchestrationV2ConversationMessage, index: number) => boolean,
): number {
  const messages = new Map(projection.messages.map((message) => [message.id, message]));
  const waiting = queuedRunsInDeliveryOrder(projection).flatMap((run) => {
    const message = messages.get(run.userMessageId);
    return message !== undefined && queueLane(message) === queueLane(incoming)
      ? [{ run, message }]
      : [];
  });
  const ahead = waiting.filter(({ message }, index) => goesAhead(message, index));
  return Math.max(0, ...ahead.map(({ run }) => run.queuePosition ?? run.ordinal)) + 1;
}

/**
 * The place of a card answer: after the answers of its lane that still wait, else first. A goal
 * command that is first stays first, as it can have stopped a turn to apply next.
 */
export const cardAnswerQueuePosition = (
  projection: Pick<OrchestrationV2ThreadProjection, "runs" | "messages">,
  answer: Pick<OrchestrationV2ConversationMessage, "delegatedCompletion" | "notification">,
): number =>
  queuePositionBehind(
    projection,
    answer,
    (message, index) =>
      carriesCardAnswer(message.id) || (index === 0 && parseGoalCommand(message) !== null),
  );

/** The place of what the user types to a release manager: after their own earlier words (AI-901). */
export const usersWordQueuePosition = (
  projection: Pick<OrchestrationV2ThreadProjection, "runs" | "messages">,
): number => queuePositionBehind(projection, {}, isUsersWord);
