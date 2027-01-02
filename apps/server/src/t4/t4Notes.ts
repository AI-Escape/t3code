/**
 * t4 fork (AI-868): notes t4 sends through the same API as the user's words, so they arrive with
 * `createdBy: "user"`. Signed `system` they would reopen no task for a helper's parent and leave the
 * user's queued messages on hold. The Resume button of one session sends "Continue where you left
 * off." under an ordinary id: that counts as the user's word, they picked that session.
 */
import {
  MessageId,
  type OrchestrationV2Run,
  type OrchestrationV2TurnItem,
  RunId,
} from "@t3tools/contracts";
import type * as SqlClient from "effect/sql/SqlClient";
import type * as Statement from "effect/sql/Statement";

import { BRIEF_RESUME_MESSAGE_PREFIX } from "./questionBrief.ts";

const OPENINGS = ["Note from t4, not the user:", "Your last turn failed ("] as const;
const MESSAGE_ID_PREFIXES = ["t4:bulk-resume-msg:", BRIEF_RESUME_MESSAGE_PREFIX] as const;
// T4Delivery puts one or more of these in front of any message, the user's own included.
const DELIVERY_NOTE_OPENING = "(Thread tools: ";
const afterLastDeliveryNote = (opening: string) => `)\n\n${opening}`;

const opensWith = (text: string, opening: string): boolean =>
  text.startsWith(opening) ||
  (text.startsWith(DELIVERY_NOTE_OPENING) && text.includes(afterLastDeliveryNote(opening)));

export const isT4Note = (message: { readonly id: string; readonly text: string }): boolean =>
  MESSAGE_ID_PREFIXES.some((prefix) => message.id.startsWith(prefix)) ||
  OPENINGS.some((opening) => opensWith(message.text, opening));

/** Begins the note of the resume that follows a limit's reset (`POST /api/t4/resume-limited`). */
export const LIMIT_RESET_OPENING =
  "(Thread tools: your last turn stopped on the provider's usage limit, and it has reset.";

/** Begins the note of the restart that follows a turn without output (T4Stalls.ts). */
export const STALL_OPENING = "(Thread tools: your turn stalled - no output for";

/** What a turn cut by T4Stalls shows as its stop; any other stop is somebody's decision. */
export const STALL_RECOVERY_REASON = "t4 stall recovery";

export const FORCE_STOP_REASON = "Force stopped by user";

/**
 * The reason of a Stop somebody decided on. A turn keeps one request: a later Stop replaces it.
 * Force stop of a turn nobody had stopped leaves only its result.
 */
export const decidedStop = (items: ReadonlyArray<OrchestrationV2TurnItem>): string | undefined =>
  items.flatMap((item) =>
    (item.type === "run_interrupt_request" &&
      item.status !== "cancelled" &&
      item.message !== STALL_RECOVERY_REASON) ||
    (item.type === "run_interrupt_result" && item.message === FORCE_STOP_REASON)
      ? [item.message]
      : [],
  )[0];

// The restart's note names the turn it cut, also while it waits in the queue (AI-902).
const STALL_NOTE_ID_PREFIX = "t4:stall-note:";
export const stallNoteId = (cutRunId: RunId, uuid: string) =>
  MessageId.make(`${STALL_NOTE_ID_PREFIX}${cutRunId}:${uuid}`);
/** Also of a note T4UnreadSteerReactor sends again, which puts its own prefix before the id. */
export const stallNoteCutRunId = (messageId: MessageId): RunId | undefined => {
  const note = messageId.indexOf(STALL_NOTE_ID_PREFIX);
  return note === -1
    ? undefined
    : RunId.make(messageId.slice(note + STALL_NOTE_ID_PREFIX.length, messageId.lastIndexOf(":")));
};

/** The run this one goes on with: one T3 restarted itself, or one the stall guard cut (AI-908). */
export const restartedRunId = (
  run: Pick<OrchestrationV2Run, "restartContinuationOfRunId" | "userMessageId">,
): RunId | undefined => run.restartContinuationOfRunId ?? stallNoteCutRunId(run.userMessageId);

/** Why the orchestrator refuses that note. */
export const STALL_NOTE_STOPPED = "Somebody stopped this thread since its turn was cut.";

/**
 * t4 fork (AI-889): a message that only makes a stopped session go on, so it asks for nothing new.
 * T3's Resume button sends no text, and its run names the one it goes on with.
 */
export const isResumeMessage = (message: { readonly id: string; readonly text: string }): boolean =>
  opensWith(message.text, "Continue where you left off.") ||
  opensWith(message.text, LIMIT_RESET_OPENING) ||
  opensWith(message.text, STALL_OPENING) ||
  isT4Note(message);

/** `isT4Note` for a row of `orchestration_v2_projection_messages`. */
export const isT4NoteSql = (sql: SqlClient.SqlClient, alias: string) => {
  const id = sql`${sql.literal(alias)}.message_id`;
  const text = sql`json_extract(${sql.literal(alias)}.payload_json, '$.text')`;
  const startsWith = (value: Statement.Fragment, prefix: string) =>
    sql`substr(${value}, 1, ${prefix.length}) = ${prefix}`;
  return sql.or([
    ...MESSAGE_ID_PREFIXES.map((prefix) => startsWith(id, prefix)),
    ...OPENINGS.map((opening) => startsWith(text, opening)),
    sql.and([
      startsWith(text, DELIVERY_NOTE_OPENING),
      sql.or(OPENINGS.map((opening) => sql`instr(${text}, ${afterLastDeliveryNote(opening)}) > 0`)),
    ]),
  ]);
};
