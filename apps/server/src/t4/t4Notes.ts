/**
 * t4 fork (AI-868, AI-891): t4's notes and the messages of agents and scripts arrive signed
 * `createdBy: "user"` and keep that (docs/t4/DESIGN.md), so `isWrittenByUser` tells them apart. One
 * session's Resume button, "Continue where you left off.", counts as the user: they picked it.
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

/**
 * Ids of the messages that bring the user's answer to a card: a question's, one whose card was
 * closed or replaced meanwhile (T4Http), a secret card's, a link card's and a timed wake's.
 */
export const CARD_ANSWER_ID_PREFIXES = [
  "async-answer:",
  "message:t4:dashboard-answer:",
  "message:secret-request:",
  "message:link-request:",
  "t4:timed-wake:",
] as const;
// The last is what the user types when they decline an approval (Orchestrator.ts).
const USER_ANSWER_ID_PREFIXES = [...CARD_ANSWER_ID_PREFIXES, "approval-feedback:"] as const;

/** Before the whole id of a message whose sender said it is a script (`x-t4-sender`, T4Http.ts). */
export const SCRIPT_NOTE_ID_PREFIX = "t4:script:";
/** The same for the first message of a session that a script started. */
export const SCRIPT_LAUNCH_ID_PREFIX = "t4:launch:script:";
const SCRIPT_ID_PREFIXES = [SCRIPT_NOTE_ID_PREFIX, SCRIPT_LAUNCH_ID_PREFIX] as const;

interface SignedMessage {
  readonly id: string;
  readonly createdBy: string | undefined;
  readonly creationSource: string | undefined;
  /** Null for imported history, undefined for a command, whose message always gets a run. */
  readonly runId: string | null | undefined;
}

/**
 * An agent or a script sent it, signed as the user. Over the WebSocket T3 signs every message so,
 * and only the source still tells. Imported history has the same signature and source, but no run.
 */
export const isScriptMessage = ({ id, createdBy, creationSource, runId }: SignedMessage): boolean =>
  createdBy === "user" &&
  (SCRIPT_ID_PREFIXES.some((prefix) => id.startsWith(prefix)) ||
    (creationSource === "server" &&
      runId !== null &&
      !USER_ANSWER_ID_PREFIXES.some((prefix) => id.startsWith(prefix))));

/** The user wrote this message, or answered with it. */
export const isWrittenByUser = (message: SignedMessage & { readonly text: string }): boolean =>
  message.createdBy === "user" && !isT4Note(message) && !isScriptMessage(message);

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

/** `isWrittenByUser` for a row of `orchestration_v2_projection_messages`. */
export const isWrittenByUserSql = (sql: SqlClient.SqlClient, alias: string) => {
  const row = sql.literal(alias);
  const id = sql`${row}.message_id`;
  const text = sql`json_extract(${row}.payload_json, '$.text')`;
  const startsWith = (value: Statement.Fragment, prefix: string) =>
    sql`substr(${value}, 1, ${prefix.length}) = ${prefix}`;
  const isT4NoteRow = sql.or([
    ...MESSAGE_ID_PREFIXES.map((prefix) => startsWith(id, prefix)),
    ...OPENINGS.map((opening) => startsWith(text, opening)),
    sql.and([
      startsWith(text, DELIVERY_NOTE_OPENING),
      sql.or(OPENINGS.map((opening) => sql`instr(${text}, ${afterLastDeliveryNote(opening)}) > 0`)),
    ]),
  ]);
  const isScriptRow = sql.or([
    ...SCRIPT_ID_PREFIXES.map((prefix) => startsWith(id, prefix)),
    sql.and([
      sql`json_extract(${row}.payload_json, '$.creationSource') IS 'server'`,
      sql`${row}.run_id IS NOT NULL`,
      sql`NOT ${sql.or(USER_ANSWER_ID_PREFIXES.map((prefix) => startsWith(id, prefix)))}`,
    ]),
  ]);
  return sql.and([
    sql`json_extract(${row}.payload_json, '$.createdBy') = 'user'`,
    sql`NOT ${isScriptRow}`,
    sql`NOT ${isT4NoteRow}`,
  ]);
};
