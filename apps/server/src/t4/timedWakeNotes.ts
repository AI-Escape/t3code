/**
 * t4 fork (AI-889): what an agent reads when its turn starts long after the step it holds was due.
 * Seven senders can restart a stopped session (T3's resume at the reset, a restart's continuation,
 * T3's and the dashboard's Resume, Resume all, the retry of failed sessions, the free-account
 * resume), and all of them end in one place: the start of a turn. So the note is added there.
 */
import type {
  OrchestrationV2ConversationMessage,
  OrchestrationV2Run,
  ThreadId,
} from "@t3tools/contracts";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import { latestExecutedRun } from "@t3tools/shared/orchestrationV2ThreadError";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import type * as SqlClient from "effect/sql/SqlClient";

import { formatPacificTime } from "./pacificTime.ts";
import { isResumeMessage } from "./t4Notes.ts";
import {
  readTimedWakeHistory,
  readTimedWakes,
  SCHEDULED_MESSAGE_PREFIX,
  TIMED_WAKE_GRACE_MS,
  type TimedWake,
  timedWakeDone,
  timedWakeStarted,
  wakeStep,
} from "./timedWakes.ts";

/** A turn this much later than planned is told so. Nearly every resume comes within a few minutes. */
const LATE_MS = 15 * 60_000;
const MAX_STEP_CHARS = 400;

type TurnMessage = Pick<
  OrchestrationV2ConversationMessage,
  "id" | "text" | "createdBy" | "scheduledTaskId" | "notification"
>;

/** The user's own words, as opposed to a resume, which the same button or API sends as the user. */
export const isOwnWord = (message: TurnMessage): boolean =>
  message.createdBy === "user" &&
  message.scheduledTaskId === undefined &&
  message.notification === undefined &&
  !isResumeMessage(message);

/** Whether the user wrote in `threadId` after `since`, which settles an open question about it. */
export const userWroteSince = (
  sql: SqlClient.SqlClient,
  threadId: ThreadId,
  since: number,
  exceptMessageId: string | null = null,
) =>
  sql<{
    readonly id: string;
    readonly text: string | null;
    readonly other: string | null;
  }>`
    SELECT message_id AS id, json_extract(payload_json, '$.text') AS text,
      COALESCE(
        json_extract(payload_json, '$.scheduledTaskId'), json_extract(payload_json, '$.notification')
      ) AS other
    FROM orchestration_v2_projection_messages
    WHERE thread_id = ${threadId} AND role = 'user'
      AND created_at > ${DateTime.formatIso(DateTime.makeUnsafe(since))}
      AND message_id IS NOT ${exceptMessageId}
      AND json_extract(payload_json, '$.createdBy') = 'user'
  `.pipe(
    NodeSqliteClient.readOnly,
    Effect.map((rows) =>
      rows.some(
        (row) => row.other === null && !isResumeMessage({ id: row.id, text: row.text ?? "" }),
      ),
    ),
  );

const quoted = (wake: TimedWake): string => {
  const step = wakeStep(wake.prompt).trim();
  return `The step: ${JSON.stringify(step.length <= MAX_STEP_CHARS ? step : `${step.slice(0, MAX_STEP_CHARS).toWellFormed()}…`)}`;
};

export const notDoneNote = (wake: TimedWake, now: number, ownWord: boolean): string =>
  [
    `Note from T3: a step of this thread was right only at ${formatPacificTime(wake.dueAt, now)} and was not done then. It is ${formatPacificTime(now, now)} now.`,
    ownWord
      ? "Do it only if the message below asks for it. If it does not, leave it: the user has an open question about it."
      : "Do not do it now, also when earlier messages here ask for it. The user is being asked about it, and the answer comes as a new message. Do not ask again. Carry on with any other work you have.",
    quoted(wake),
  ].join("\n");

export const startedNote = (wake: TimedWake, now: number, ownWord: boolean): string => {
  const late = now > wake.dueAt + TIMED_WAKE_GRACE_MS;
  return [
    `Note from T3: you had started on a step that was for ${formatPacificTime(wake.dueAt, now)} when your turn was cut off. It is ${formatPacificTime(now, now)} now. Parts of the step may be done: a reboot, for example, cuts off the turn that asked for it.`,
    "First check how far it got. Never repeat a part that was done.",
    late
      ? `If everything was done, finish its checks. If a part is left that cannot be undone, it is too late for it now${ownWord ? ", unless the message below asks for it" : ": ask the user before you do it"}.`
      : "Then finish what is left.",
    quoted(wake),
  ].join("\n");
};

/** For a wake or a resume whose sender did not say that it is right only at one time. */
export const lateNote = (what: string, at: number, now: number): string =>
  `Note from T3: ${what} ${formatPacificTime(at, now)}, and it is ${formatPacificTime(now, now)} now. If a step that is still open was right only at that time, such as a reboot or a send the user approved for then, ask the user before you do it, unless they already said to do it later.`;

/**
 * The note for the turn that `run` starts with `message`, or "". `runs` are the thread's runs.
 */
export const timedWakeTurnNote = Effect.fn("t4.timedWakeNotes.turn")(function* (input: {
  readonly sql: SqlClient.SqlClient;
  readonly threadId: ThreadId;
  readonly run: OrchestrationV2Run;
  readonly runs: ReadonlyArray<OrchestrationV2Run>;
  readonly message: TurnMessage;
  readonly now: number;
}) {
  const { sql, threadId, run, message, now } = input;
  const ownWord = isOwnWord(message);
  const notes: Array<string> = [];
  for (const wake of yield* readTimedWakes(sql, threadId)) {
    if (now < wake.dueAt) continue;
    // "Run now" is the user's own decision to do it at another time.
    if (
      message.scheduledTaskId === wake.taskId &&
      message.id.startsWith(SCHEDULED_MESSAGE_PREFIX) &&
      !message.id.endsWith(":scheduled")
    )
      continue;
    const history = yield* readTimedWakeHistory(sql, wake, run.id);
    if (timedWakeDone(history, wake.dueAt)) continue;
    const started = timedWakeStarted(history, wake.dueAt);
    if (!started && now <= wake.dueAt + TIMED_WAKE_GRACE_MS) continue;
    // Once the user wrote here, they decide in the conversation, and the question is closed.
    if (wake.askedAt !== null && (yield* userWroteSince(sql, threadId, wake.askedAt, message.id)))
      continue;
    notes.push(started ? startedNote(wake, now, ownWord) : notDoneNote(wake, now, ownWord));
  }
  if (notes.length > 0) return notes.join("\n\n");

  if (message.scheduledTaskId !== undefined) {
    const [task] = yield* sql<{ readonly run_at: string | null }>`
      SELECT json_extract(schedule_json, '$.runAt') AS run_at FROM scheduled_tasks
      WHERE task_id = ${message.scheduledTaskId} AND json_valid(schedule_json)
    `.pipe(NodeSqliteClient.readOnly);
    const dueAt = Date.parse(task?.run_at ?? "");
    return message.id.endsWith(":scheduled") && now - dueAt > LATE_MS
      ? lateNote("this was planned for", dueAt, now)
      : "";
  }
  if (ownWord) return "";
  const previous = latestExecutedRun(input.runs.filter((other) => other.id !== run.id));
  if (
    previous === null ||
    previous.completedAt === null ||
    (previous.status !== "failed" && previous.status !== "interrupted")
  )
    return "";
  const stoppedAt = DateTime.toEpochMillis(previous.completedAt);
  return now - stoppedAt > LATE_MS ? lateNote("your last turn stopped at", stoppedAt, now) : "";
});
