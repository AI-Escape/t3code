import type { OrchestrationV2ThreadShell } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";

import { pacific } from "./pacificTime.ts";

/**
 * t4 fork: with summarized thinking, Claude's prose between tool calls can reach the user only as a
 * summary; just a turn's final text is verbatim. With `T4_CLAUDE_QUESTIONS_AS_MESSAGES=1`,
 * AskUserQuestion posts a message-mode request (answerable after the turn) and returns at once,
 * telling Claude to end its turn with everything the user decides from as its final reply.
 */
export const t4QuestionsAsMessages = (env: NodeJS.ProcessEnv = process.env): boolean =>
  env.T4_CLAUDE_QUESTIONS_AS_MESSAGES?.trim() === "1";

const END_WITH_BRIEF =
  "End your turn now with your reply to them as your final message: everything they decide " +
  "from - what changed, links, screenshots embedded as ![alt](/absolute/path.png). " +
  "If you already posted part of the brief with send_to_user, don't repeat that text. " +
  "Text you write before a tool call can reach them only as a short summary. It replaces any " +
  "earlier question of yours still open, so it must hold every decision still open. Don't ask it " +
  "again in this turn unless it left one out.";

export const QUESTION_POSTED_NOTE =
  "Your question is posted to the user; their answer will arrive as your next message. " +
  END_WITH_BRIEF;

/**
 * AI-829: a USA-RS Plan card is held in memory until its turn ends and the brief is checked
 * (`planBriefGate.ts`), so a turn that is cut off takes the card with it. Told that it was posted,
 * a session waited 14 hours for an answer to a card nobody had seen.
 */
export const QUESTION_HELD_NOTE =
  "Your question is posted to the user when this turn ends with its brief, not before; their " +
  "answer will arrive as your next message. If the turn is cut off first (a restart, a usage " +
  "limit), the card is lost: when you carry on, it is not open, so ask it again. " +
  END_WITH_BRIEF;

/**
 * What a restart note says about the user's open questions (AI-875). A cut turn can take its
 * question with it, so this goes by the thread as read after the cut: null when that read failed,
 * and a pending approval can hide a question behind it, so neither says anything.
 */
export const restartQuestionNote = (
  thread: Pick<OrchestrationV2ThreadShell, "pendingRuntimeRequest"> | null,
): string => {
  if (thread === null) return "";
  const pending = thread.pendingRuntimeRequest;
  if (pending === null) {
    return (
      " No question of yours to the user is open. If you asked one and see no answer to it, it was " +
      "lost: ask it again."
    );
  }
  if (pending.kind !== "user_input") return "";
  return (
    ` What you asked the user at ${pacific(DateTime.toEpochMillis(pending.createdAt))} is still ` +
    "open: don't ask it again, the answer comes as a message. If you asked anything after that and " +
    "see no answer to it, it was lost: ask it again."
  );
};

/**
 * Upstream names a question's subject as a use of send_to_user; with message-mode questions the
 * brief belongs in the final reply, where the dashboard's card reads it (AI-154).
 */
export const T4_CLAUDE_SEND_TO_USER_INSTRUCTIONS = `
### Text the user must read mid-turn

Text you write before a tool call may reach the user only as a one-line summary. When the user must read something in full before your turn ends, such as a draft or a code block, send it with \`send_to_user\`. What a question you ask refers to is not that: ask it, then end the turn with it all as your final reply. Put everything else in your final reply.
`;
