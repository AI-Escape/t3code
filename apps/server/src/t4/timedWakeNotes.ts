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
import { isResumeMessage, isWrittenByUser } from "./t4Notes.ts";
import {
  readTimedWakeHistory,
  readTimedWakes,
  SCHEDULED_MESSAGE_PREFIX,
  TIMED_WAKE_GRACE_MS,
  TIMED_WAKE_REQUEST_PREFIX,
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
  "id" | "text" | "createdBy" | "creationSource" | "runId" | "scheduledTaskId" | "notification"
>;

/** The user's own words, as opposed to a resume, which the same button or API sends as the user. */
const isOwnWord = (message: TurnMessage, run: OrchestrationV2Run): boolean =>
  isWrittenByUser(message) &&
  run.manualContinuationOfRunId === undefined &&
  message.scheduledTaskId === undefined &&
  message.notification === undefined &&
  !isResumeMessage(message);

const quoted = (wake: TimedWake): string => {
  const step = wakeStep(wake.prompt).trim();
  return `The step: ${JSON.stringify(step.length <= MAX_STEP_CHARS ? step : `${step.slice(0, MAX_STEP_CHARS).toWellFormed()}…`)}`;
};

/** The row is the question, so deleting it closes that. Only the agent can tell what words settle. */
const closing = (wake: TimedWake): string =>
  `delete_scheduled_task {"scheduledTaskId": ${JSON.stringify(wake.taskId)}}`;

const notDoneNote = (wake: TimedWake, now: number, ownWord: boolean): string =>
  [
    `Note from T3: a step of this thread was right only at ${formatPacificTime(wake.dueAt, now)} and was not done then. It is ${formatPacificTime(now, now)} now.`,
    ownWord
      ? `T3 asks the user about it. If the message below says what to do with the step, first close that question with ${closing(wake)}, then do as it says, and do the step at most once. If it does not, leave the step and the question alone.`
      : "Do not do it now, also when earlier messages here ask for it. The user is being asked about it, and the answer comes as a new message. Do not ask again. Carry on with any other work you have.",
    quoted(wake),
  ].join("\n");

const startedNote = (wake: TimedWake, now: number, ownWord: boolean): string => {
  const late = now > wake.dueAt + TIMED_WAKE_GRACE_MS;
  const close = `run ${closing(wake)}, so that T3 does not ask about it too`;
  const left = ownWord
    ? ", unless the message below asks for it"
    : ": ask the user before you do it";
  return [
    `Note from T3: you had started on a step that was for ${formatPacificTime(wake.dueAt, now)} when your turn was cut off. It is ${formatPacificTime(now, now)} now. Parts of the step may be done: a reboot, for example, cuts off the turn that asked for it.`,
    "First check how far it got. Never repeat a part that was done.",
    late
      ? `If everything was done, finish its checks. If a part is left that cannot be undone, it is too late for it now${left}. Then ${close}.`
      : `Then finish what is left. When all of it is done, ${close}.`,
    quoted(wake),
  ].join("\n");
};

/** For a wake or a resume whose sender did not say that it is right only at one time. */
const lateNote = (what: string, at: number, now: number): string =>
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
  const ownWord = isOwnWord(message, run);
  const notes: Array<string> = [];
  for (const wake of yield* readTimedWakes(sql, threadId)) {
    if (now < wake.dueAt) continue;
    // "Run now" is the user's own decision to do it at another time, and so is the answer to T3's
    // question, whose turn can start before the question is closed.
    if (
      (message.scheduledTaskId === wake.taskId &&
        message.id.startsWith(SCHEDULED_MESSAGE_PREFIX) &&
        !message.id.endsWith(":scheduled")) ||
      (message.id.startsWith(TIMED_WAKE_REQUEST_PREFIX) && message.id.includes(`:${wake.taskId}:`))
    )
      continue;
    const history = yield* readTimedWakeHistory(sql, wake, run.id);
    if (timedWakeDone(history)) continue;
    const started = timedWakeStarted(history);
    // Still in time, T3 tries again by itself, but not once the user wrote.
    const tried = history.runs.some((other) => other.carriesWake && other.endedAt !== null);
    if (!started && now <= wake.dueAt + TIMED_WAKE_GRACE_MS && !(ownWord && tried)) continue;
    notes.push(started ? startedNote(wake, now, ownWord) : notDoneNote(wake, now, ownWord));
  }
  if (notes.length > 0) return notes.join("\n\n");

  if (message.scheduledTaskId !== undefined) {
    const [task] = yield* sql<{ readonly run_at: string | null }>`
      SELECT json_extract(schedule_json, '$.runAt') AS run_at FROM scheduled_tasks
      WHERE task_id = ${message.scheduledTaskId} AND json_valid(schedule_json)
    `.pipe(NodeSqliteClient.readOnly);
    // A repeating task has no one time, so it goes by when it was sent.
    const sentAt = /:(\d+):scheduled$/.exec(message.id)?.[1];
    if (sentAt === undefined) return "";
    const at = task?.run_at == null ? Number(sentAt) : Date.parse(task.run_at);
    return now - at > LATE_MS ? lateNote("this was planned for", at, now) : "";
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
