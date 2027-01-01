/**
 * t4 fork (AI-889): the dashboard's card for a wake that was right only at its time and was not
 * carried out then (timedWakes.ts). The task's own row is the card's state: it is open while the
 * row is failed with no next run, and the answer deletes the row.
 */
import { CommandId, MessageId, type OrchestrationV2ThreadShell } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import type * as SqlClient from "effect/sql/SqlClient";

import type * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import type * as ScheduledTasks from "../scheduledTasks/ScheduledTaskService.ts";
import { formatPacificTime } from "./pacificTime.ts";
import { isRunning } from "./T4Threads.ts";
import { userWroteSince } from "./timedWakeNotes.ts";
import {
  loadWakeModels,
  pickWakeModel,
  readTimedWakeHistory,
  readTimedWakes,
  type TimedWake,
  timedWakeDone,
  timedWakeStarted,
  wakeStep,
} from "./timedWakes.ts";

const REQUEST_PREFIX = "t4:timed-wake:";
const QUESTION_ID = "timed-wake";

export const isTimedWakeRequestId = (requestId: string | null | undefined): requestId is string =>
  requestId?.startsWith(REQUEST_PREFIX) === true;

/** With the time it was asked at: an answer to an earlier question about the same task is stale. */
const requestIdOf = (wake: AskedWake): string => `${REQUEST_PREFIX}${wake.askedAt}:${wake.taskId}`;

type AskedWake = TimedWake & { readonly askedAt: number };

/**
 * The open questions, of every thread or of one. Words of the user in the thread settle one, and so
 * does a resumed turn that checked how far a begun step got.
 */
const readAsked = Effect.fn("t4.T4TimedWakeCards.readAsked")(function* (
  sql: SqlClient.SqlClient,
  threadId?: string,
) {
  const asked = (yield* readTimedWakes(sql, "asked")).filter(
    (wake): wake is AskedWake =>
      wake.askedAt !== null && (threadId === undefined || wake.threadId === threadId),
  );
  return yield* Effect.filter(asked, (wake) =>
    Effect.gen(function* () {
      if (yield* userWroteSince(sql, wake.threadId, wake.askedAt)) return false;
      return !timedWakeDone(yield* readTimedWakeHistory(sql, wake), wake.dueAt);
    }),
  );
});

interface CardOption {
  readonly label: string;
  readonly description: string;
  /** What the answer tells the agent. */
  readonly instruction: string;
}

const NOT_STARTED: ReadonlyArray<CardOption> = [
  {
    label: "Do it now",
    description: "On any model with quota left, or as soon as there is one.",
    instruction: "Do it now, once. It is fine that this is later than planned.",
  },
  {
    label: "Don't do it",
    description: "The agent leaves it undone.",
    instruction: "Leave it undone. Carry on with any other work here that does not need it.",
  },
];

const STARTED: ReadonlyArray<CardOption> = [
  {
    label: "Check and finish it",
    description: "The agent looks how far it got and does only what is left.",
    instruction:
      "First check how far it got, then do only what is left. Never repeat a part that was done.",
  },
  {
    label: "Leave it",
    description: "Nothing more is done.",
    instruction: "Do nothing more for it. Carry on with any other work here that does not need it.",
  },
];

const sentence = (text: string): string => `${text.charAt(0).toUpperCase()}${text.slice(1)}`;

const contentOf = Effect.fn("t4.T4TimedWakeCards.content")(function* (
  sql: SqlClient.SqlClient,
  wake: AskedWake,
  now: number,
) {
  const started = timedWakeStarted(yield* readTimedWakeHistory(sql, wake), wake.dueAt);
  const at = formatPacificTime(wake.dueAt, now) ?? "its time";
  const title = wakeStep(wake.title).replace(/[.!?]?$/, "");
  const step = wakeStep(wake.prompt).trim();
  return {
    started,
    at,
    step,
    options: started ? STARTED : NOT_STARTED,
    question: started
      ? `"${title}" was cut off partway at ${at}. What should the agent do?`
      : `"${title}" was not done at ${at}. Do it now?`,
    brief: [
      started
        ? `The agent started on this at **${at}** and was cut off. Parts of it may be done.`
        : `This was right only at **${at}** and was not started.`,
      "",
      `**Why:** ${sentence(wake.why)}.`,
      "",
      ":::details What the agent was going to do",
      step,
      ":::",
    ].join("\n"),
  };
});

/** Rows for `GET /api/t4/pending`. */
export const pendingTimedWakeCards = Effect.fn("t4.T4TimedWakeCards.pending")(function* (input: {
  readonly sql: SqlClient.SqlClient;
  readonly threads: ThreadManagementService.ThreadManagementService["Service"];
  readonly now: number;
}) {
  const { sql, threads, now } = input;
  const asked = yield* readAsked(sql);
  if (asked.length === 0) return [];
  const snapshot = yield* threads.getShellSnapshot({
    location: "active",
    threadIds: [...new Set(asked.map((wake) => wake.threadId))],
  });
  const shells = new Map(snapshot.threads.map((thread) => [thread.id, thread]));
  const rows: Array<Record<string, unknown>> = [];
  for (const wake of asked) {
    const thread = shells.get(wake.threadId);
    if (thread === undefined || thread.deletedAt !== null || thread.archivedAt !== null) continue;
    const content = yield* contentOf(sql, wake, now);
    rows.push({
      threadId: thread.id,
      threadTitle: thread.title,
      projectId: thread.projectId,
      requestId: requestIdOf(wake),
      createdAt: DateTime.formatIso(DateTime.makeUnsafe(wake.askedAt)),
      kind: "question",
      title: content.question,
      more: 0,
      options: content.options.map((option) => option.label),
      questionId: QUESTION_ID,
      multiSelect: false,
      briefStatus: "ready" as const,
    });
  }
  return rows;
});

const findAsked = Effect.fnUntraced(function* (
  sql: SqlClient.SqlClient,
  thread: OrchestrationV2ThreadShell,
  requestId: string | null,
) {
  if (thread.archivedAt !== null) return undefined;
  return (yield* readAsked(sql, thread.id)).find(
    (wake) => requestId === null || requestIdOf(wake) === requestId,
  );
});

/** `GET /api/t4/threads/:threadId/question`; null when it is no longer open. */
export const readTimedWakeQuestion = Effect.fn("t4.T4TimedWakeCards.question")(function* (input: {
  readonly sql: SqlClient.SqlClient;
  readonly thread: OrchestrationV2ThreadShell;
  readonly requestId: string | null;
  readonly now: number;
}) {
  const { sql, thread, now } = input;
  const wake = yield* findAsked(sql, thread, input.requestId);
  if (wake === undefined) return null;
  const content = yield* contentOf(sql, wake, now);
  const askedAt = DateTime.formatIso(DateTime.makeUnsafe(wake.askedAt));
  return {
    requestId: requestIdOf(wake),
    threadId: thread.id,
    title: thread.title,
    responseMode: "message" as const,
    askedAt,
    askedRunId: null,
    questions: [
      {
        id: QUESTION_ID,
        header: "Question",
        question: content.question,
        multiSelect: false,
        options: content.options.map(({ label, description }) => ({ label, description })),
      },
    ],
    briefStatus: "ready" as const,
    brief: { role: "assistant" as const, text: content.brief, createdAt: askedAt, runId: null },
    messages: [],
  };
});

/**
 * `POST /api/t4/threads/:threadId/answer`: tells the agent in the user's name, then closes the
 * question. The ids come from the question, so an answer sent twice reaches the agent once.
 */
export const answerTimedWake = Effect.fn("t4.T4TimedWakeCards.answer")(function* (input: {
  readonly sql: SqlClient.SqlClient;
  readonly threads: ThreadManagementService.ThreadManagementService["Service"];
  readonly scheduled: ScheduledTasks.ScheduledTaskService["Service"];
  readonly thread: OrchestrationV2ThreadShell;
  readonly requestId: string;
  readonly answer: string;
  readonly now: number;
}) {
  const { sql, threads, scheduled, thread, requestId, now } = input;
  const commandId = CommandId.make(`${requestId}:answer`);
  const wake = yield* findAsked(sql, thread, requestId);
  if (wake === undefined) {
    return (yield* threads.hasReceipt(commandId))
      ? { status: 200, body: { ok: true, replayed: true } }
      : { status: 409, body: { error: "that question is no longer open" } };
  }
  const text = input.answer.trim();
  if (text === "") {
    return { status: 400, body: { error: "answer every question (missing: Question)" } };
  }
  const content = yield* contentOf(sql, wake, now);
  const [first = "", ...rest] = text.split(/\r?\n/);
  const option = content.options.find(({ label }) => label === first.trim());
  const note = option === undefined ? text : rest.join("\n").trim();
  // Only to do something does the thread move to another model: "no" can wait for its own.
  const acts = option === undefined || option === content.options[0];
  const models =
    !acts || isRunning(thread)
      ? []
      : yield* loadWakeModels(sql, { projectId: thread.projectId, own: thread.modelSelection });
  const model = pickWakeModel(models, []);
  yield* threads.sendToThread({
    projectId: thread.projectId,
    threadId: thread.id,
    commandId,
    messageId: MessageId.make(`${requestId}:answer-message`),
    text: [
      `You asked me about the step below, which ${content.started ? "was cut off partway" : "was not done"} at ${content.at}. My answer: ${option === undefined ? note : option.label}.`,
      ...(option === undefined ? [] : [option.instruction]),
      ...(option !== undefined && note !== "" ? [note] : []),
      `The step: ${content.step}`,
    ].join("\n\n"),
    attachments: [],
    ...(model === null || model.own ? {} : { modelSelection: model.selection }),
    mode: "auto",
    createdBy: "user",
    creationSource: "web",
  });
  yield* scheduled.delete({ id: wake.taskId });
  return { status: 200, body: { ok: true } };
});
