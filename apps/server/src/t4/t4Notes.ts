/**
 * t4 fork (AI-868): notes t4 sends through the same API as the user's words, so they arrive with
 * `createdBy: "user"`. Signed `system` they would reopen no task for a helper's parent and leave the
 * user's queued messages on hold. The Resume button of one session sends "Continue where you left
 * off." under an ordinary id: that counts as the user's word, they picked that session.
 */
import type * as SqlClient from "effect/sql/SqlClient";
import type * as Statement from "effect/sql/Statement";

import { BRIEF_RESUME_MESSAGE_PREFIX } from "./questionBrief.ts";

const OPENINGS = ["Note from t4, not the user:", "Your last turn failed ("] as const;
const MESSAGE_ID_PREFIXES = ["t4:bulk-resume-msg:", BRIEF_RESUME_MESSAGE_PREFIX] as const;
// T4Delivery puts one or more of these in front of any message, the user's own included.
const DELIVERY_NOTE_OPENING = "(Thread tools: ";
const afterLastDeliveryNote = (opening: string) => `)\n\n${opening}`;

export const isT4Note = (message: { readonly id: string; readonly text: string }): boolean =>
  MESSAGE_ID_PREFIXES.some((prefix) => message.id.startsWith(prefix)) ||
  OPENINGS.some((opening) => message.text.startsWith(opening)) ||
  (message.text.startsWith(DELIVERY_NOTE_OPENING) &&
    OPENINGS.some((opening) => message.text.includes(afterLastDeliveryNote(opening))));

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
