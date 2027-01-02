/**
 * t4 fork (AI-889): one-time wakes that are right only at their time (`onlyAtThisTime`), such as a
 * reboot the user approved for 11:00. One is carried out once, within ten minutes of its time, on
 * another model when its own has no quota left. Otherwise the user is asked (T4TimedWakeCards.ts),
 * and a turn that starts later is told not to do it (timedWakeNotes.ts).
 */
import {
  ModelSelection,
  OrchestrationV2ProviderFailure,
  type OrchestrationV2RunStatus,
  type ProjectId,
  type RunId,
  type ScheduledTask,
  type ScheduledTaskId,
  type ScheduledTaskSchedule,
  type ThreadId,
} from "@t3tools/contracts";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import type * as SqlClient from "effect/sql/SqlClient";

import { CODEX_INSTANCE_ID } from "./codexAccounts.ts";
import { accountPoolBlockedUntil } from "./limitCapacity.ts";
import { formatPacificTime } from "./pacificTime.ts";
import { identityOf, loadRmModels, modelName, type RmCapacity } from "./rmModels.ts";
import { isResumeMessage } from "./t4Notes.ts";
import * as T4Config from "./T4Config.ts";

/** How long after its time a timed wake may still start. */
export const TIMED_WAKE_GRACE_MS = 10 * 60_000;
/** Between two looks at a wake that is neither done nor given up. */
export const TIMED_WAKE_CHECK_MS = 30_000;
/** T3's own follow-up to a run that was cut (a restart, a requeued message) comes within this. */
const FOLLOW_UP_MS = 60_000;
/** As LIMIT_RESUME_HOLD_MS (AI-856): nearly every stop with another account free resumes within it. */
const NEAR_RESET_MS = 5 * 60_000;

/** Starts the id of every message a scheduled task sends; the task id and start time follow. */
export const SCHEDULED_MESSAGE_PREFIX = "scheduled-task-message:";

/** Starts the id of T3's question about one, and of the message that brings the answer. */
export const TIMED_WAKE_REQUEST_PREFIX = "t4:timed-wake:";

export const timedWakeDueAt = (schedule: ScheduledTaskSchedule): number | null =>
  schedule.type === "once" && schedule.onlyAtThisTime === true ? Date.parse(schedule.runAt) : null;

export interface TimedWake {
  readonly taskId: ScheduledTaskId;
  readonly threadId: ThreadId;
  readonly projectId: ProjectId;
  readonly title: string;
  readonly prompt: string;
  readonly dueAt: number;
  /** Since when the user is asked about it; null while it can still be carried out. */
  readonly askedAt: number | null;
  /** Why it was not carried out, as the card says it. */
  readonly why: string;
}

/** The timed wakes of `threadId`, or of every thread those the user is asked about. */
export const readTimedWakes = (sql: SqlClient.SqlClient, threadId: ThreadId | "asked") =>
  sql<{
    readonly task_id: ScheduledTaskId;
    readonly thread_id: ThreadId;
    readonly project_id: ProjectId;
    readonly title: string;
    readonly prompt: string;
    readonly run_at: string;
    readonly asked_at: string | null;
    readonly last_run_error: string | null;
  }>`
    SELECT task_id, thread_id, project_id, title, prompt,
      json_extract(schedule_json, '$.runAt') AS run_at,
      CASE WHEN next_run_at IS NULL AND last_run_status = 'failed' THEN updated_at END AS asked_at,
      last_run_error
    FROM scheduled_tasks
    WHERE enabled = 1
      AND ${
        threadId === "asked"
          ? sql`thread_id IS NOT NULL AND next_run_at IS NULL AND last_run_status = 'failed'`
          : sql`thread_id = ${threadId}`
      }
      AND json_valid(schedule_json) AND json_extract(schedule_json, '$.onlyAtThisTime') = 1
    ORDER BY run_at, task_id
  `.pipe(
    NodeSqliteClient.readOnly,
    Effect.map((rows) =>
      rows.map((row): TimedWake => ({
        taskId: row.task_id,
        threadId: row.thread_id,
        projectId: row.project_id,
        title: row.title,
        prompt: row.prompt,
        dueAt: Date.parse(row.run_at),
        askedAt: row.asked_at === null ? null : Date.parse(row.asked_at),
        why: row.last_run_error ?? "",
      })),
    ),
  );

/** A run of the wake's thread that came with the wake or after it. */
export interface TimedWakeRun {
  readonly runId: RunId;
  readonly status: OrchestrationV2RunStatus;
  readonly instanceId: string;
  readonly model: string;
  /** When it could read the wake; null before it started. */
  readonly startedAt: number | null;
  readonly endedAt: number | null;
  /** It began within the ten minutes, or the user ran the wake themselves. A later turn is told not
   * to do the step (timedWakeNotes.ts), so what it does says nothing about it. */
  readonly inTime: boolean;
  /** The wake's own message went to this run. */
  readonly carriesWake: boolean;
  /** It goes on with what was stopped. Any other run was asked for something else. */
  readonly resumes: boolean;
  /** That message was never read. */
  readonly unread: boolean;
  /** It used a tool or changed something after the wake, so the step may be done in part. */
  readonly acted: boolean;
  readonly stopRequested: boolean;
  readonly failure: OrchestrationV2ProviderFailure | null;
}

export interface TimedWakeHistory {
  /** The wake was sent, also when its message belongs to no run. */
  readonly sent: boolean;
  /** In the order they ran; a queued one comes last. */
  readonly runs: ReadonlyArray<TimedWakeRun>;
}

const decodeFailure = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Struct({ failure: OrchestrationV2ProviderFailure })),
);

/** What a turn can contain without having done anything. */
const HARMLESS_ITEMS = [
  "user_message",
  "assistant_message",
  "reasoning",
  "error",
  "checkpoint",
  "compaction",
  "handoff",
  "system_notice",
  "notification",
  "todo_list",
  "run_interrupt_request",
  "run_interrupt_result",
];

/** What came of a timed wake since its time. `exceptRunId` leaves out the turn that is starting. */
export const readTimedWakeHistory = Effect.fn("t4.timedWakes.history")(function* (
  sql: SqlClient.SqlClient,
  wake: Pick<TimedWake, "taskId" | "threadId" | "dueAt">,
  exceptRunId?: RunId,
) {
  const prefix = `${SCHEDULED_MESSAGE_PREFIX}${wake.taskId}:`;
  // Epoch milliseconds keep 13 digits until 2286, so they compare as text. Before its time only a
  // "Run now" can have sent it, which the scheduled one does not count.
  const from = `${prefix}${wake.dueAt}`;
  const until = `${prefix}:`;
  const sent = yield* sql<{
    readonly message_id: string;
    readonly run_id: RunId | null;
    readonly created_at: string;
    readonly item_status: string | null;
  }>`
    SELECT m.message_id, m.run_id, m.created_at, (
      SELECT i.status FROM orchestration_v2_projection_turn_items i
      WHERE i.run_id = m.run_id AND i.type = 'user_message'
        AND json_extract(i.payload_json, '$.messageId') = m.message_id
      LIMIT 1
    ) AS item_status
    FROM orchestration_v2_projection_messages m
    WHERE m.message_id >= ${from} AND m.message_id < ${until} AND m.thread_id = ${wake.threadId}
    ORDER BY m.created_at, m.message_id
  `.pipe(NodeSqliteClient.readOnly);
  const first = sent[0];
  if (first === undefined) return { sent: false, runs: [] } satisfies TimedWakeHistory;
  const carriers = new Map(
    sent.flatMap((row) => (row.run_id === null ? [] : [[row.run_id, row] as const])),
  );
  const rows = yield* sql<{
    readonly run_id: RunId;
    readonly ordinal: number;
    readonly status: OrchestrationV2RunStatus;
    readonly provider_instance_id: string;
    readonly model: string | null;
    readonly started_at: string | null;
    readonly completed_at: string | null;
    readonly continues: RunId | null;
    readonly message_id: string;
    readonly message_text: string | null;
    readonly acted: number;
    readonly stop_requested: number;
    readonly error_json: string | null;
  }>`
    SELECT r.run_id, r.ordinal, r.status, r.provider_instance_id, r.completed_at,
      json_extract(r.payload_json, '$.modelSelection.model') AS model,
      json_extract(r.payload_json, '$.startedAt') AS started_at,
      json_extract(r.payload_json, '$.userMessageId') AS message_id,
      (
        SELECT json_extract(m.payload_json, '$.text') FROM orchestration_v2_projection_messages m
        WHERE m.message_id = json_extract(r.payload_json, '$.userMessageId')
      ) AS message_text,
      COALESCE(
        json_extract(r.payload_json, '$.restartContinuationOfRunId'),
        json_extract(r.payload_json, '$.usageLimitContinuationOfRunId'),
        json_extract(r.payload_json, '$.manualContinuationOfRunId')
      ) AS continues,
      EXISTS (
        SELECT 1 FROM orchestration_v2_projection_turn_items i
        WHERE i.run_id = r.run_id AND i.type NOT IN ${sql.in(HARMLESS_ITEMS)}
          AND i.ordinal > COALESCE((
            SELECT MIN(w.ordinal) FROM orchestration_v2_projection_turn_items w
            WHERE w.run_id = r.run_id AND w.type = 'user_message'
              AND json_extract(w.payload_json, '$.messageId') >= ${from}
              AND json_extract(w.payload_json, '$.messageId') < ${until}
          ), -1)
      ) AS acted,
      EXISTS (
        SELECT 1 FROM orchestration_v2_projection_turn_items i
        WHERE i.run_id = r.run_id AND i.type = 'run_interrupt_request'
      ) AS stop_requested,
      (
        SELECT i.payload_json FROM orchestration_v2_projection_turn_items i
        WHERE i.run_id = r.run_id AND i.type = 'error' AND i.status = 'failed'
          AND i.node_id IS json_extract(r.payload_json, '$.rootNodeId')
        ORDER BY julianday(i.updated_at) DESC, i.ordinal DESC
        LIMIT 1
      ) AS error_json
    FROM orchestration_v2_projection_runs r
    WHERE r.thread_id = ${wake.threadId}
      AND (r.completed_at IS NULL OR julianday(r.completed_at) >= julianday(${first.created_at}))
  `.pipe(NodeSqliteClient.readOnly);
  const sentAt = Date.parse(first.created_at);
  const runs = rows
    .filter((row) => row.run_id !== exceptRunId)
    .map((row) => {
      const carrier = carriers.get(row.run_id);
      const runStartedAt = row.started_at === null ? null : Date.parse(row.started_at);
      const startedAt =
        runStartedAt === null || carrier === undefined
          ? runStartedAt
          : Math.max(runStartedAt, Date.parse(carrier.created_at));
      const run: TimedWakeRun & { readonly ordinal: number } = {
        runId: row.run_id,
        ordinal: row.ordinal,
        status: row.status,
        instanceId: row.provider_instance_id,
        model: row.model ?? "",
        startedAt,
        endedAt: row.completed_at === null ? null : Date.parse(row.completed_at),
        inTime:
          startedAt !== null &&
          (startedAt <= wake.dueAt + TIMED_WAKE_GRACE_MS ||
            carrier?.message_id.endsWith(":manual") === true),
        carriesWake: carrier !== undefined,
        resumes:
          row.continues !== null ||
          (row.message_text !== null &&
            isResumeMessage({ id: row.message_id, text: row.message_text })),
        unread: carrier?.item_status === "pending",
        acted: row.acted === 1 && carrier?.item_status !== "pending",
        stopRequested: row.stop_requested === 1,
        failure:
          row.status !== "failed" || row.error_json === null
            ? null
            : Option.getOrNull(decodeFailure(row.error_json).pipe(Option.map((e) => e.failure))),
      };
      return run;
    })
    // A turn that was running already when the wake was sent, and did not get it, tells nothing.
    .filter((run) => run.carriesWake || (run.startedAt !== null && run.startedAt >= sentAt))
    .toSorted((left, right) =>
      left.endedAt === right.endedAt
        ? left.ordinal - right.ordinal
        : (left.endedAt ?? Number.POSITIVE_INFINITY) - (right.endedAt ?? Number.POSITIVE_INFINITY),
    );
  return { sent: true, runs } satisfies TimedWakeHistory;
});

/** The runs from the first one on that may have begun the step. */
const runsSinceStart = (history: TimedWakeHistory): ReadonlyArray<TimedWakeRun> => {
  const first = history.runs.findIndex((run) => run.acted && run.inTime);
  return first === -1 ? [] : history.runs.slice(first);
};

/** Whether the step may be done in part, so nothing may start it again. */
export const timedWakeStarted = (history: TimedWakeHistory): boolean =>
  runsSinceStart(history).length > 0;

/** Nobody has to do or ask anything more: it was carried out, or a person stopped it. */
export const timedWakeDone = (history: TimedWakeHistory): boolean => {
  const latest = history.runs.at(-1);
  if (latest === undefined) return false;
  if (
    latest.inTime &&
    (latest.status === "rolled_back" || (latest.stopRequested && latest.endedAt !== null))
  )
    return true;
  const finished = (run: TimedWakeRun) =>
    run.status === "completed" && !run.unread && (run.carriesWake || run.resumes);
  // After a start, a later turn was told to check how far the step got and to ask about the rest.
  return (
    history.runs.some((run) => run.inTime && finished(run)) ||
    runsSinceStart(history).some(finished)
  );
};

/** As people write it, also for a model the provider's list does not name. */
const nameOf = (slug: string): string => {
  const { family, version } = identityOf(slug);
  const name = `${family.charAt(0).toUpperCase()}${family.slice(1)}`;
  if (family !== "" && version !== "") {
    if (slug.startsWith("claude-")) return `${name} ${version}`;
    if (slug.startsWith("gpt-")) return `GPT-${version} ${name}`;
  }
  return modelName(slug);
};

const clip = (text: string, max: number): string => {
  const line = text.replace(/\s+/g, " ").trim();
  return line.length <= max ? line : `${line.slice(0, max - 1).trimEnd()}…`;
};

/** Why a run ended without doing the step: `Neon 4 was used up until Jan 2, 1:55 PM PT`. */
const describeStop = (run: TimedWakeRun, now: number): string => {
  const model = nameOf(run.model);
  if (run.failure?.class === "usage_limit") {
    const until = formatPacificTime(run.failure.resetAt ?? null, now);
    return `${model} was used up${until === null ? "" : ` until ${until}`}`;
  }
  if (run.failure !== null)
    return `${model} stopped on an error: ${clip(run.failure.message, 160).replace(/\.$/, "")}`;
  if (run.status === "cancelled") return "it was taken out of the queue before it ran";
  if (run.status === "interrupted") return `${model} was cut off`;
  return `${model} ended its turn without reading it`;
};

/** Why it is not done, by the last turn that should have done it. */
const whyNotDone = (history: TimedWakeHistory, now: number): string => {
  const stopped = history.runs.findLast(
    (run) =>
      run.endedAt !== null &&
      (run.inTime || run.startedAt === null) &&
      (run.carriesWake || run.resumes),
  );
  return stopped === undefined
    ? "the session was still busy with other work"
    : describeStop(stopped, now);
};

export type TimedWakeStep =
  | { readonly type: "wait"; readonly until: number }
  /** To a model of `pickWakeModel`; `after` is the last run, which must still be the last one. */
  | {
      readonly type: "send";
      readonly after: { readonly runId: RunId; readonly why: string } | null;
    }
  | { readonly type: "done" }
  | { readonly type: "ask"; readonly why: string };

/** What to do about a timed wake now. It never leads to a second start of a step that had begun. */
export const nextTimedWakeStep = (input: {
  readonly dueAt: number;
  readonly now: number;
  readonly history: TimedWakeHistory;
  /** T3 resumes threads by itself when their limit resets. */
  readonly autoResume: boolean;
}): TimedWakeStep => {
  const { dueAt, now, history } = input;
  const deadline = dueAt + TIMED_WAKE_GRACE_MS;
  const late = now > deadline;
  const wait: TimedWakeStep = { type: "wait", until: now + TIMED_WAKE_CHECK_MS };
  const latest = history.runs.at(-1);
  if (latest === undefined) {
    if (late) return { type: "ask", why: "no agent could start on it within 10 minutes" };
    return history.sent ? wait : { type: "send", after: null };
  }
  if (latest.endedAt === null) {
    // One that began in time goes on however long it takes, and so does one that checks a begun step.
    return !late || (latest.inTime && !latest.unread) || timedWakeStarted(history)
      ? wait
      : { type: "ask", why: whyNotDone(history, now) };
  }
  // A restart's continuation or a message put back in the queue comes right after the stop.
  const settling = now - latest.endedAt < FOLLOW_UP_MS;
  if (timedWakeDone(history)) {
    return settling && latest.status !== "completed" ? wait : { type: "done" };
  }
  const why = whyNotDone(history, now);
  const started = timedWakeStarted(history);
  const resetAt =
    latest.failure?.class === "usage_limit" ? Date.parse(latest.failure.resetAt ?? "") : NaN;
  if (latest.failure?.class === "usage_limit") {
    // AI-838: a thread whose limit resets soon is resumed by T3, and never also started again.
    const resumeBy = started ? Math.max(deadline, latest.endedAt + NEAR_RESET_MS) : deadline;
    if (input.autoResume && resetAt > latest.endedAt && resetAt < resumeBy && now <= resumeBy) {
      return wait;
    }
  } else if (settling) {
    return wait;
  }
  if (started || late || latest.status === "cancelled") return { type: "ask", why };
  return { type: "send", after: { runId: latest.runId, why } };
};

export interface WakeModel {
  readonly selection: ModelSelection;
  readonly name: string;
  /** What the thread runs on now. */
  readonly own: boolean;
  readonly capacity: RmCapacity;
  /** A provider with several accounts is worth a second try. */
  readonly tries: number;
}

const decodeSelection = Schema.decodeUnknownOption(Schema.fromJsonString(ModelSelection));

/** The thread's model, the project's default, then the client's own list, with Codex last (AI-609). */
export const loadWakeModels = Effect.fn("t4.timedWakes.models")(function* (
  sql: SqlClient.SqlClient,
  input: { readonly projectId: ProjectId; readonly own: ModelSelection },
) {
  const { all } = yield* loadRmModels({ projectId: input.projectId, current: input.own.model });
  const config = Option.getOrElse(
    yield* Effect.serviceOption(T4Config.T4ServerConfig),
    () => T4Config.defaultT4ServerConfig,
  );
  const [project] = yield* sql<{ readonly selection: string | null }>`
    SELECT default_model_selection_json AS selection FROM projection_projects
    WHERE project_id = ${input.projectId}
  `.pipe(NodeSqliteClient.readOnly);
  const presets = Object.values(config.launchPresets);
  const isCodex = (selection: ModelSelection) => selection.instanceId === CODEX_INSTANCE_ID;
  const selections = [
    input.own,
    ...Option.toArray(decodeSelection(project?.selection ?? null)),
    ...presets.filter((preset) => !isCodex(preset)),
    ...presets.filter(isCodex),
  ];
  return selections.flatMap((selection, index): ReadonlyArray<WakeModel> => {
    const same = (other: ModelSelection) =>
      other.instanceId === selection.instanceId && other.model === selection.model;
    if (selections.findIndex(same) !== index) return [];
    const known = all.find((model) => same(model.selection));
    return [
      {
        selection,
        name: known?.name ?? nameOf(selection.model),
        own: index === 0,
        capacity: known?.capacity ?? { state: "unknown" },
        tries: accountPoolBlockedUntil(selection.instanceId, selection.model) === undefined ? 1 : 2,
      },
    ];
  });
});

/** The first model that may have quota and did not fail on this wake already. */
export const pickWakeModel = (
  models: ReadonlyArray<WakeModel>,
  runs: ReadonlyArray<TimedWakeRun>,
): WakeModel | null => {
  const open = models.filter(
    ({ selection, capacity, tries }) =>
      (capacity.state === "free" || capacity.state === "unknown") &&
      runs.filter((run) => run.instanceId === selection.instanceId && run.status === "failed")
        .length < tries,
  );
  return (
    open.find((model) => model.own) ??
    open.find((model) => model.capacity.state === "free") ??
    open[0] ??
    null
  );
};

/** Why `model` was not used, for the prompt and the card. */
export const describeUsedUp = (model: WakeModel, now: number): string => {
  if (model.capacity.state === "off") return model.capacity.why;
  const until =
    model.capacity.state === "used-up" ? formatPacificTime(model.capacity.until, now) : null;
  return `${model.name} is used up${until === null ? "" : ` until ${until}`}`;
};

/**
 * What a timed wake's prompt ends with. A turn that is busy can read it much later, and no new turn
 * starts then, so the limit is in the prompt itself.
 */
export const timedWakeFooter = (input: {
  readonly dueAt: number;
  readonly now: number;
  /** Why it was not done the first time, when this is another try. */
  readonly why: string | null;
  /** Set when another model than the thread's own does it. */
  readonly switched: { readonly from: WakeModel; readonly to: WakeModel } | null;
}): string => {
  const { dueAt, now, why, switched } = input;
  const at = (ms: number) => formatPacificTime(ms, now);
  const reason =
    why !== null
      ? `${why} before it did anything`
      : switched !== null
        ? describeUsedUp(switched.from, now)
        : null;
  return [
    `(Right only at ${at(dueAt)}. If it is past ${at(dueAt + TIMED_WAKE_GRACE_MS)} when you read this, do not do it: ask the user first.`,
    ...(reason === null
      ? []
      : [
          `${reason.charAt(0).toUpperCase()}${reason.slice(1)}${switched === null ? "" : `, so this thread now runs on ${switched.to.name}`}. The step is not done yet: do it once.`,
        ]),
  ]
    .join(" ")
    .concat(")");
};

/** What the wake asked for, without the header t4 puts on it. */
export const wakeStep = (prompt: string): string =>
  prompt.replace(/^WAKE \(scheduled [^\n]*\):\n\n/, "");

export const isTimedWake = (task: Pick<ScheduledTask, "schedule" | "threadId">): boolean =>
  task.threadId !== null && timedWakeDueAt(task.schedule) !== null;
