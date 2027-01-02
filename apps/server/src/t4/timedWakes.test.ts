import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  type ModelSelection,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ProviderFailure,
  type OrchestrationV2Run,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  RunId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";

import {
  type CapturedTurn,
  makeCapturingCodexAdapter,
} from "../../testkit/CapturingCodexAdapter.ts";
import { makeRun, makeThread } from "../../testkit/PersistenceFixtures.ts";
import { makeScheduledTaskServiceLayer } from "../../testkit/ScheduledTaskHarness.ts";
import { CodexProviderCapabilities } from "../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as EffectWorker from "../orchestration-v2/EffectWorker.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ScheduledTaskService from "../scheduledTasks/ScheduledTaskService.ts";
import * as T4Config from "./T4Config.ts";
import { stallNote } from "./T4Stalls.ts";
import * as T4TimedWakeCards from "./T4TimedWakeCards.ts";
import { carriesCardAnswer } from "./answerReceipts.ts";
import { LIMIT_RESET_OPENING } from "./t4Notes.ts";

// AI-889: the reboot of Jan 1, 2027, approved for 11:00 AM PT and stopped after three seconds.
const DUE = "2027-01-01T19:00:00.000Z";
const TOMORROW = "2027-01-02T21:55:37.000Z";
const projectId = ProjectId.make("project:mserv");
const threadId = ThreadId.make("thread:reboot");
const taskId = ScheduledTaskId.make("task:reboot");

const selection = (instanceId: string, model: string): ModelSelection => ({
  instanceId: ProviderInstanceId.make(instanceId),
  model,
});
const NEON = selection("antigravity", "gemini-4-neon");
const OPUS = selection("claudeAgent", "claude-opus-5-6");
const ASTRA = selection("codex", "gpt-6.3-astra");

const adapter = (
  instanceId: string,
  supportsActiveSteering: boolean,
): ProviderAdapter.ProviderAdapter["Service"] => ({
  instanceId: ProviderInstanceId.make(instanceId),
  driver: ProviderDriverKind.make(instanceId),
  getCapabilities: () =>
    Effect.succeed({
      ...CodexProviderCapabilities,
      turns: { ...CodexProviderCapabilities.turns, supportsActiveSteering },
    }),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
  openSession: () => Effect.die("no live turns here"),
});

interface Sent {
  readonly model: string;
  readonly text: string;
}

/** A thread on Neon 4 with a one-time wake at 11:00, over the real orchestrator and its database. */
const scenario = <A, E>(
  body: (world: {
    readonly sent: Effect.Effect<ReadonlyArray<Sent>>;
    readonly runs: Effect.Effect<ReadonlyArray<OrchestrationV2Run>>;
    readonly task: Effect.Effect<{
      readonly status: string;
      readonly next: string | null;
      readonly error: string | null;
    } | null>;
    readonly write: (...events: ReadonlyArray<OrchestrationV2DomainEvent>) => Effect.Effect<void>;
    readonly sql: SqlClient.SqlClient;
    readonly threads: ThreadManagementService.ThreadManagementService["Service"];
    readonly service: ScheduledTaskService.ScheduledTaskService["Service"];
    /** The open cards, as the dashboard lists them. */
    readonly cards: Effect.Effect<ReadonlyArray<Record<string, unknown>>>;
    /** Runs the turns that wait to start, and returns what their agent reads. */
    readonly runTurn: Effect.Effect<string>;
    /** Ends the newest run, after a command when it `acted`. */
    readonly end: (
      status: "completed" | "failed",
      how?: { readonly acted?: boolean; readonly resetAt?: string },
    ) => Effect.Effect<OrchestrationV2Run>;
  }) => Effect.Effect<A, E>,
  options: {
    readonly onlyAtThisTime?: boolean;
    /** T3 is off from before the wake's time until then. */
    readonly offUntil?: string;
    /** Runs before T3 goes off. */
    readonly beforeOff?: (sql: SqlClient.SqlClient) => Effect.Effect<void>;
    /** A turn that runs already and takes no messages. */
    readonly busy?: boolean;
    /** The thread runs on Codex, whose turns can really start here, and no other model is listed. */
    readonly onCodex?: boolean;
    /** Runs before the nth send reaches the orchestrator. */
    readonly beforeSend?: (
      count: number,
      write: (event: OrchestrationV2DomainEvent) => Effect.Effect<void>,
      latest: OrchestrationV2Run | undefined,
    ) => Effect.Effect<void>;
  } = {},
) =>
  Effect.gen(function* () {
    yield* TestClock.setTime(Date.parse("2027-01-01T18:50:00.000Z"));
    const sql = yield* SqlClient.SqlClient;
    const own = options.onCodex === true ? ASTRA : NEON;
    const turns = yield* Ref.make<ReadonlyArray<CapturedTurn>>([]);
    const sent = yield* Ref.make<ReadonlyArray<Sent>>([]);
    const eventCount = yield* Ref.make(0);
    const writer = yield* Ref.make<(event: OrchestrationV2DomainEvent) => Effect.Effect<void>>(
      () => Effect.void,
    );
    const layer = makeScheduledTaskServiceLayer({
      sql,
      settings: {
        autoResumeLimitedThreads: true,
        providerInstances: {
          [NEON.instanceId]: { driver: ProviderDriverKind.make("antigravity"), enabled: true },
        },
      },
      adapters: ["antigravity", "claudeAgent", "codex"].map((instanceId) =>
        instanceId === "codex" && options.onCodex === true
          ? {
              ...makeCapturingCodexAdapter(turns, { response: "ok", modelSelection: ASTRA }),
              getCapabilities: adapter(instanceId, options.busy !== true).getCapabilities,
            }
          : adapter(instanceId, options.busy !== true),
      ),
      decorateThreadManagement: (real) => ({
        ...real,
        sendToThread: (input) =>
          Effect.gen(function* () {
            const count = (yield* Ref.get(sent)).length + 1;
            // AI-885: a wake that is right only at its time waits for nobody.
            if (options.onlyAtThisTime !== false) assert.isUndefined(input.timerDueAt);
            if (options.beforeSend !== undefined) {
              const { runs } = yield* real.getThreadRecords(threadId, ["runs"]).pipe(Effect.orDie);
              yield* options.beforeSend(count, yield* Ref.get(writer), runs.at(-1));
            }
            const result = yield* real.sendToThread(input);
            yield* Ref.update(sent, (all) => [
              ...all,
              { model: (input.modelSelection ?? own).model, text: input.text },
            ]);
            return result;
          }),
      }),
    });
    const seed = Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      const write = (...events: ReadonlyArray<OrchestrationV2DomainEvent>) =>
        eventSink.write({ events }).pipe(Effect.asVoid, Effect.orDie);
      const now = yield* DateTime.now;
      const nextId = Ref.updateAndGet(eventCount, (count) => count + 1).pipe(
        Effect.map((count) => EventId.make(`seed:${count}`)),
      );
      yield* write({
        id: yield* nextId,
        type: "thread.created",
        threadId,
        occurredAt: now,
        payload: makeThread(threadId, now, {
          projectId,
          providerInstanceId: own.instanceId,
          modelSelection: own,
        }),
      });
      if (options.busy === true) {
        yield* threads.sendToThread({
          projectId,
          threadId,
          commandId: CommandId.make("command:busy"),
          messageId: MessageId.make("message:busy"),
          text: "Run the long build.",
          attachments: [],
          mode: "auto",
          createdBy: "user",
          creationSource: "web",
        });
        yield* Ref.set(sent, []);
      }
      yield* service.upsert({
        id: taskId,
        title: "Reboot mserv",
        prompt:
          "WAKE (scheduled 2027-01-01 06:00 UTC):\n\nReboot mserv. Max approved it for 11:00.",
        enabled: true,
        schedule: {
          type: "once",
          runAt: DUE,
          ...(options.onlyAtThisTime === false ? {} : { onlyAtThisTime: true }),
        },
        projectId,
        threadId,
        workspaceStrategy: { type: "root" },
        modelSelection: own,
        runtimeMode: "full-access",
        interactionMode: "default",
      });
    });
    const run = Effect.gen(function* () {
      const eventSink = yield* EventSink.EventSinkV2;
      const effectWorker = yield* EffectWorker.OrchestrationEffectWorkerV2;
      const service = yield* ScheduledTaskService.ScheduledTaskService;
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const write = (...events: ReadonlyArray<OrchestrationV2DomainEvent>) =>
        eventSink.write({ events }).pipe(Effect.asVoid, Effect.orDie);
      yield* Ref.set(writer, write);
      const nextId = Ref.updateAndGet(eventCount, (count) => count + 1).pipe(
        Effect.map((count) => EventId.make(`seed:${count}`)),
      );
      const runs = threads.getThreadRecords(threadId, ["runs"]).pipe(
        Effect.map((records) => records.runs),
        Effect.orDie,
      );
      const end = Effect.fnUntraced(function* (
        status: "completed" | "failed",
        how: { readonly acted?: boolean; readonly resetAt?: string } = {},
      ) {
        const run = (yield* runs).at(-1)!;
        const at = yield* DateTime.now;
        const item = {
          threadId,
          runId: run.id,
          nodeId: run.rootNodeId,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          title: null,
          startedAt: at,
          completedAt: at,
          updatedAt: at,
        };
        const failure: OrchestrationV2ProviderFailure = {
          class: "usage_limit",
          message: "Individual quota reached.",
          code: null,
          retryable: false,
          resetAt: how.resetAt ?? TOMORROW,
        };
        yield* write(
          ...(how.acted === true
            ? [
                {
                  id: yield* nextId,
                  type: "turn-item.updated" as const,
                  threadId,
                  occurredAt: at,
                  payload: {
                    ...item,
                    id: TurnItemId.make(`${run.id}:command`),
                    ordinal: run.ordinal * 1_000_000 + 10,
                    status: "completed" as const,
                    type: "command_execution" as const,
                    input: "sudo reboot",
                  },
                },
              ]
            : []),
          ...(status === "failed"
            ? [
                {
                  id: yield* nextId,
                  type: "turn-item.updated" as const,
                  threadId,
                  occurredAt: at,
                  payload: {
                    ...item,
                    id: TurnItemId.make(`${run.id}:error`),
                    ordinal: run.ordinal * 1_000_000 + 20,
                    status: "failed" as const,
                    type: "error" as const,
                    failure,
                  },
                },
              ]
            : []),
          {
            id: yield* nextId,
            type: "run.updated",
            threadId,
            occurredAt: at,
            payload: { ...run, status, startedAt: run.startedAt ?? at, completedAt: at },
          },
        );
        return run;
      });
      return yield* body({
        sent: Ref.get(sent),
        runs,
        write,
        end,
        sql,
        threads,
        service,
        cards: DateTime.now.pipe(
          Effect.flatMap((at) =>
            T4TimedWakeCards.pendingTimedWakeCards({
              sql,
              threads,
              now: DateTime.toEpochMillis(at),
            }),
          ),
          Effect.orDie,
        ),
        runTurn: Effect.gen(function* () {
          for (;;) {
            yield* effectWorker.drain();
            const open = (yield* runs).find((run) => run.completedAt === null);
            if (open === undefined) break;
            // The end of a turn, and the start of the one that waited for it, arrive after the drain.
            yield* threads
              .streamStoredEventsFrom({ threadId, afterSequence: 0, eventType: "run.updated" })
              .pipe(
                Stream.filter(
                  ({ event }) =>
                    event.type === "run.updated" &&
                    event.payload.id === open.id &&
                    (event.payload.completedAt !== null ||
                      (open.status === "queued" && event.payload.status !== "queued")),
                ),
                Stream.runHead,
              );
          }
          return (yield* Ref.getAndSet(turns, [])).map((turn) => turn.text).join("\n=====\n");
        }).pipe(Effect.orDie),
        task: sql<{
          readonly status: string;
          readonly next: string | null;
          readonly error: string | null;
        }>`
          SELECT last_run_status AS status, next_run_at AS next, last_run_error AS error
          FROM scheduled_tasks WHERE task_id = ${taskId}
        `.pipe(
          Effect.map((rows) => rows[0] ?? null),
          Effect.orDie,
        ),
      });
    });
    if (options.offUntil === undefined) {
      return yield* seed.pipe(Effect.andThen(run), Effect.provide(layer));
    }
    yield* seed.pipe(
      Effect.andThen(options.beforeOff?.(sql) ?? Effect.void),
      Effect.provide(layer),
    );
    yield* TestClock.setTime(Date.parse(options.offUntil));
    return yield* run.pipe(Effect.provide(layer));
  }).pipe(
    Effect.provide(
      Layer.merge(
        SqlitePersistence.layerMemory,
        Layer.succeed(T4Config.T4ServerConfig, {
          ...T4Config.defaultT4ServerConfig,
          launchPresets: options.onCodex === true ? {} : { codex: ASTRA, claude: OPUS, neon: NEON },
        }),
      ),
    ),
  );

it.effect("a limit that lasts until tomorrow: another model does the wake, once and on time", () =>
  scenario(({ sent, end, task }) =>
    Effect.gen(function* () {
      yield* TestClock.adjust("605 seconds");
      assert.deepEqual(
        (yield* sent).map(({ model }) => model),
        ["gemini-4-neon"],
      );
      yield* end("failed");
      yield* TestClock.adjust("1 minute");
      const sends = yield* sent;
      assert.deepEqual(
        sends.map(({ model }) => model),
        ["gemini-4-neon", "claude-opus-5-6"],
      );
      assert.include(
        sends[1]?.text,
        "Neon 4 was used up until Jan 2, 1:55 PM PT before it did anything, so this thread now runs on Opus 5.6.",
      );
      yield* end("completed", { acted: true });
      yield* TestClock.adjust("2 days");
      assert.isNull(yield* task);
      assert.lengthOf(yield* sent, 2);
    }),
  ),
);

it.effect("no model has quota left: the user is asked, and it is never sent later", () =>
  scenario(({ sent, end, task, cards, threads }) =>
    Effect.gen(function* () {
      yield* TestClock.adjust("605 seconds");
      yield* end("failed");
      yield* TestClock.adjust("1 minute");
      yield* end("failed");
      yield* TestClock.adjust("1 minute");
      yield* end("failed");
      // Put away meanwhile, the session comes back for the question.
      yield* threads.dispatch({
        type: "thread.archive",
        commandId: CommandId.make("command:archive"),
        threadId,
      });
      yield* TestClock.adjust("1 minute");
      assert.lengthOf(yield* cards, 1);
      assert.deepEqual(
        (yield* sent).map(({ model }) => model),
        ["gemini-4-neon", "claude-opus-5-6", "gpt-6.3-astra"],
      );
      assert.deepEqual(yield* task, {
        status: "failed",
        next: null,
        error:
          "GPT-6.3 Astra was used up until Jan 2, 1:55 PM PT, and no other model had quota left",
      });
      yield* TestClock.adjust("2 days");
      assert.lengthOf(yield* sent, 3);
    }),
  ),
);

it.effect("a limit that resets within minutes: T3 resumes the turn, and nothing starts again", () =>
  scenario(({ sent, runs, write, end, task }) =>
    Effect.gen(function* () {
      yield* TestClock.adjust("605 seconds");
      const stopped = yield* end("failed", { resetAt: "2027-01-01T19:01:30.000Z" });
      yield* TestClock.adjust("2 minutes");
      assert.lengthOf(yield* sent, 1);
      const now = yield* DateTime.now;
      yield* write({
        id: EventId.make("seed:resume"),
        type: "run.created",
        threadId,
        occurredAt: now,
        payload: makeRun(threadId, RunId.make("run:resume"), now, {
          ...stopped,
          id: RunId.make("run:resume"),
          ordinal: stopped.ordinal + 1,
          status: "running",
          requestedAt: now,
          startedAt: now,
          completedAt: null,
          usageLimitContinuationOfRunId: stopped.id,
        }),
      });
      // It works on past the ten minutes: it started on time.
      yield* TestClock.adjust("40 minutes");
      assert.equal((yield* task)?.status, "failed");
      assert.isNotNull((yield* task)?.next);
      yield* end("completed", { acted: true });
      yield* TestClock.adjust("1 minute");
      assert.isNull(yield* task);
      assert.lengthOf(yield* sent, 1);
      assert.lengthOf(yield* runs, 2);
    }),
  ),
);

it.effect("a step that had begun is never started again: the user is asked", () =>
  scenario(({ sent, end, task }) =>
    Effect.gen(function* () {
      yield* TestClock.adjust("605 seconds");
      yield* end("failed", { acted: true });
      yield* TestClock.adjust("1 minute");
      assert.deepEqual(yield* task, {
        status: "failed",
        next: null,
        error: "Neon 4 was used up until Jan 2, 1:55 PM PT",
      });
      yield* TestClock.adjust("2 days");
      assert.lengthOf(yield* sent, 1);
    }),
  ),
);

it.effect("T3 was off until 12 minutes after its time: the user is asked, nothing is sent", () =>
  scenario(
    ({ sent, task }) =>
      Effect.gen(function* () {
        yield* TestClock.adjust("1 minute");
        assert.deepEqual(yield* task, {
          status: "failed",
          next: null,
          error: "no agent could start on it within 10 minutes",
        });
        assert.lengthOf(yield* sent, 0);
      }),
    { offUntil: "2027-01-01T19:12:00.000Z" },
  ),
);

it.effect("T3 restarted right after the wake was sent: it is not sent again", () =>
  scenario(
    ({ sent, end, task }) =>
      Effect.gen(function* () {
        yield* TestClock.adjust("2 minutes");
        assert.lengthOf(yield* sent, 1);
        yield* end("failed", { acted: true });
        yield* TestClock.adjust("1 minute");
        assert.deepEqual(yield* task, {
          status: "failed",
          next: null,
          error: "Neon 4 was used up until Jan 2, 1:55 PM PT",
        });
        assert.lengthOf(yield* sent, 1);
      }),
    {
      beforeOff: (sql) =>
        TestClock.adjust("605 seconds").pipe(
          // It went down before the send's outcome was saved.
          Effect.andThen(sql`UPDATE scheduled_tasks SET last_run_status = 'running'`),
          Effect.asVoid,
          Effect.orDie,
        ),
      offUntil: "2027-01-01T19:02:00.000Z",
    },
  ),
);

it.effect("T3 restarted just before the wake was sent: it is still sent, once", () =>
  scenario(
    ({ sent }) =>
      Effect.gen(function* () {
        yield* TestClock.adjust("5 minutes");
        assert.lengthOf(yield* sent, 1);
      }),
    {
      beforeOff: (sql) =>
        sql`UPDATE scheduled_tasks SET last_run_status = 'running', last_run_at = ${DUE}`.pipe(
          Effect.asVoid,
          Effect.orDie,
        ),
      offUntil: "2027-01-01T19:02:00.000Z",
    },
  ),
);

it.effect("a wake that still waits behind other work at 11:10 is not done late", () =>
  scenario(
    ({ sent, runs, task }) =>
      Effect.gen(function* () {
        yield* TestClock.adjust("15 minutes");
        assert.equal((yield* runs).at(-1)?.status, "queued");
        assert.equal((yield* task)?.status, "succeeded");
        yield* TestClock.adjust("7 minutes");
        assert.deepEqual(yield* task, {
          status: "failed",
          next: null,
          error: "the session was still busy with other work",
        });
        assert.lengthOf(yield* sent, 1);
      }),
    { busy: true },
  ),
);

// The scheduler looks every 30 seconds, so the first one starts before it has asked.
it.effect.each([
  { late: "1 second", asked: 0 },
  { late: "10 minutes", asked: 1 },
] as const)(
  "its turn starts $late after the ten minutes: the user decides, not that turn",
  ({ late, asked }) =>
    scenario(
      ({ sent, runTurn, end, cards, task }) =>
        Effect.gen(function* () {
          yield* TestClock.adjust("20 minutes");
          yield* TestClock.adjust(late);
          assert.lengthOf(yield* cards, asked);
          // The long build ends, and the turn of the wake follows at once.
          const read = yield* runTurn;
          assert.include(read, "was right only at 11:00 AM PT and was not done then.");
          assert.include(read, "Do not do it now");
          // It did other work only.
          yield* end("completed", { acted: true });
          yield* TestClock.adjust("2 hours");
          assert.lengthOf(yield* sent, 1);
          assert.lengthOf(yield* cards, 1);
          assert.deepEqual(yield* task, {
            status: "failed",
            next: null,
            error: "the session was still busy with other work",
          });
        }),
      { busy: true, onCodex: true },
    ),
);

it.effect("a resume that gets in first wins, and the wake is not lost", () =>
  scenario(
    ({ sent, runs, end, task }) =>
      Effect.gen(function* () {
        yield* TestClock.adjust("605 seconds");
        yield* end("failed");
        yield* TestClock.adjust("3 minutes");
        // The orchestrator refused the second send: another run had started meanwhile.
        assert.lengthOf(yield* sent, 1);
        assert.lengthOf(yield* runs, 2);
        assert.isNotNull((yield* task)?.next);
        yield* end("completed", { acted: true });
        yield* TestClock.adjust("1 minute");
        assert.isNull(yield* task);
        assert.lengthOf(yield* sent, 1);
      }),
    {
      beforeSend: (count, write, latest) =>
        count !== 2 || latest === undefined || latest.status !== "failed"
          ? Effect.void
          : Effect.gen(function* () {
              const now = yield* DateTime.now;
              yield* write({
                id: EventId.make("seed:resume"),
                type: "run.created",
                threadId,
                occurredAt: now,
                payload: {
                  ...latest,
                  id: RunId.make("run:resume"),
                  ordinal: latest.ordinal + 1,
                  status: "running",
                  requestedAt: now,
                  startedAt: now,
                  completedAt: null,
                  manualContinuationOfRunId: latest.id,
                },
              });
            }),
    },
  ),
);

it.effect("an ordinary wake keeps waiting for T3's resume at the reset (AI-838)", () =>
  scenario(
    ({ sent, end, task }) =>
      Effect.gen(function* () {
        yield* TestClock.adjust("605 seconds");
        yield* end("failed");
        yield* TestClock.adjust("2 days");
        assert.lengthOf(yield* sent, 1);
        assert.deepEqual(yield* task, {
          status: "failed",
          next: null,
          error: "Individual quota reached.",
        });
      }),
    { onlyAtThisTime: false },
  ),
);

type Message = Parameters<
  ThreadManagementService.ThreadManagementService["Service"]["sendToThread"]
>[0];

const RESUME = "Continue where you left off.";
/** Everything but T3's own Resume button that starts a stopped session again, as it is sent. */
const RESUMES: ReadonlyArray<Pick<Message, "text" | "createdBy"> & { readonly id: string }> = [
  { id: "limit-resume:1", text: RESUME, createdBy: "agent" },
  { id: "restart:1", text: `${RESUME} Your last turn was cut short.`, createdBy: "agent" },
  { id: "dashboard-resume", text: RESUME, createdBy: "user" },
  {
    id: "dashboard-resume-open-question",
    text: `(Thread tools: You still have an unanswered question.)\n\n${RESUME}`,
    createdBy: "user",
  },
  { id: "t4:bulk-resume-msg:1:thread", text: "Carry on with your work.", createdBy: "user" },
  {
    id: "dashboard-retry",
    text: 'Your last turn failed ("fetch failed") and stopped; this note is from t4, not the user.',
    createdBy: "user",
  },
  { id: "limit-reset", text: `${LIMIT_RESET_OPENING} Carry on.)`, createdBy: "system" },
  {
    id: "stall",
    text: stallNote({ minutes: 20, hungT3Tools: [] }, { question: false, secret: false }),
    createdBy: "user",
  },
];

const message = (input: Pick<Message, "text" | "createdBy"> & { readonly id: string }) =>
  ({
    projectId,
    threadId,
    commandId: CommandId.make(`command:${input.id}`),
    messageId: MessageId.make(input.id),
    text: input.text,
    attachments: [],
    mode: "auto",
    createdBy: input.createdBy,
    creationSource: input.createdBy === "user" ? "web" : "server",
  }) satisfies Message;

/** T3's own Resume button: no text, and a provider that can resume gets no prompt at all. */
const resumeButton = Effect.fnUntraced(function* (
  threads: ThreadManagementService.ThreadManagementService["Service"],
  stopped: OrchestrationV2Run,
) {
  yield* threads.dispatch({
    type: "message.dispatch",
    commandId: CommandId.make(`command:resume-button:${stopped.id}`),
    messageId: MessageId.make(`resume-button:${stopped.id}`),
    threadId,
    manualContinuationOfRunId: stopped.id,
    text: "",
    attachments: [],
    dispatchMode: { type: "start_immediately" },
    createdBy: "user",
    creationSource: "web",
  });
});

const DONT = message({
  id: "own",
  text: "Do not reboot tonight, the backup is running.",
  createdBy: "user",
});

/** AI-891: signed as the user, over the operator API and over the WebSocket. */
const SCRIPTS: ReadonlyArray<Message> = [
  message({ id: "t4:script:1", text: "CI is green, go on.", createdBy: "user" }),
  {
    ...message({ id: "websocket:1", text: "CI is green, go on.", createdBy: "user" }),
    creationSource: "server",
  },
];

it.effect("the user stops it: it is over, also after they write, unless they resume it", () =>
  scenario(({ threads, runs, sent, end, task, cards }) =>
    Effect.gen(function* () {
      yield* TestClock.adjust("605 seconds");
      const stop = Effect.fnUntraced(function* () {
        const run = (yield* runs).at(-1)!;
        yield* threads.dispatch({
          type: "run.interrupt",
          commandId: CommandId.make(`command:stop:${run.id}`),
          threadId,
          runId: run.id,
        });
        return run;
      });
      yield* resumeButton(threads, yield* stop());
      // The resumed turn meets a limit, so another model does it.
      yield* end("failed");
      yield* TestClock.adjust("1 minute");
      assert.deepEqual(
        (yield* sent).map(({ model }) => model),
        ["gemini-4-neon", "claude-opus-5-6"],
      );
      yield* stop();
      yield* threads.sendToThread(DONT);
      yield* end("completed");
      yield* TestClock.adjust("20 minutes");
      assert.lengthOf(yield* sent, 3);
      assert.lengthOf(yield* cards, 0);
      assert.isNull(yield* task);
    }),
  ),
);

it.effect("T3 resumes only the user's own question: they are still asked about the step", () =>
  scenario(({ threads, sent, runs, write, end, cards }) =>
    Effect.gen(function* () {
      const resetAt = "2027-01-01T19:04:00.000Z";
      yield* TestClock.adjust("605 seconds");
      yield* end("failed", { resetAt });
      yield* threads.sendToThread(
        message({ id: "own", text: "What is the disk usage?", createdBy: "user" }),
      );
      const question = yield* end("failed", { resetAt });
      yield* TestClock.adjust("4 minutes");
      const now = yield* DateTime.now;
      const id = RunId.make("run:resumed-question");
      yield* write({
        id: EventId.make("seed:resumed-question"),
        type: "run.created",
        threadId,
        occurredAt: now,
        payload: {
          ...question,
          id,
          ordinal: (yield* runs).length + 1,
          status: "running",
          startedAt: now,
          completedAt: null,
          usageLimitContinuationOfRunId: question.id,
        },
      });
      yield* end("completed");
      yield* TestClock.adjust("3 minutes");
      assert.lengthOf(yield* sent, 2);
      assert.lengthOf(yield* cards, 1);
    }),
  ),
);

it.effect("another agent stops it: the user is asked", () =>
  scenario(({ threads, runs, sent, cards }) =>
    Effect.gen(function* () {
      yield* TestClock.adjust("605 seconds");
      yield* threads.dispatch({
        type: "run.interrupt",
        commandId: CommandId.make("command:agent-stop"),
        threadId,
        runId: (yield* runs).at(-1)!.id,
        reason: "Stopped by an agent: the deploy comes first",
      });
      yield* TestClock.adjust("3 minutes");
      assert.lengthOf(yield* sent, 1);
      assert.lengthOf(yield* cards, 1);
    }),
  ),
);

it.effect("the user writes before another model takes it over: they are asked", () =>
  scenario(({ threads, sent, end, cards }) =>
    Effect.gen(function* () {
      yield* TestClock.adjust("605 seconds");
      yield* end("failed");
      yield* threads.sendToThread(DONT);
      yield* end("completed");
      yield* TestClock.adjust("3 minutes");
      assert.lengthOf(yield* sent, 2);
      assert.lengthOf(yield* cards, 1);
    }),
  ),
);

it.effect("a script's message is no word of the user: another model still does the wake", () =>
  scenario(({ threads, sent, end }) =>
    Effect.gen(function* () {
      yield* TestClock.adjust("605 seconds");
      yield* end("failed");
      for (const script of SCRIPTS) {
        yield* threads.sendToThread(script);
        yield* end("completed");
      }
      yield* TestClock.adjust("3 minutes");
      assert.deepEqual(
        (yield* sent).map(({ model }) => model),
        ["gemini-4-neon", "gemini-4-neon", "gemini-4-neon", "claude-opus-5-6"],
      );
    }),
  ),
);

it.effect("whatever restarts the session hours later, the agent is told not to do the step", () =>
  scenario(
    ({ threads, service, end, task, runTurn, cards }) =>
      Effect.gen(function* () {
        yield* TestClock.adjust("605 seconds");
        yield* end("failed");
        yield* runTurn;
        yield* threads.sendToThread(
          message({ id: "own-in-time", text: "Is the backup done?", createdBy: "user" }),
        );
        assert.include(yield* runTurn, "was not done then. It is 11:00 AM PT now.");
        yield* TestClock.adjust("2 minutes");
        assert.isNull((yield* task)?.next);
        const stopped = yield* end("failed");
        yield* TestClock.setTime(Date.parse("2027-01-01T21:55:00.000Z"));
        yield* resumeButton(threads, stopped);
        const read = [yield* runTurn];
        for (const resume of [...RESUMES.map(message), ...SCRIPTS]) {
          yield* threads.sendToThread(resume);
          read.push(yield* runTurn);
        }
        assert.lengthOf(read, RESUMES.length + SCRIPTS.length + 1);
        for (const text of read) {
          assert.include(text, "right only at 11:00 AM PT and was not done then. It is 1:55 PM PT");
          assert.include(text, "Do not do it now");
        }
        // Only the agent can tell whether the user's own words are about it, so it closes the question.
        yield* threads.sendToThread(
          message({ id: "own", text: "What is the disk usage?", createdBy: "user" }),
        );
        assert.include(
          yield* runTurn,
          'first close that question with delete_scheduled_task {"scheduledTaskId": "task:reboot"}',
        );
        assert.lengthOf(yield* cards, 1);
        yield* threads.sendToThread(message({ ...RESUMES[0]!, id: "limit-resume:2" }));
        assert.include(yield* runTurn, "Do not do it now");
        yield* service.delete({ id: taskId });
        assert.lengthOf(yield* cards, 0);
        yield* threads.sendToThread(message({ ...RESUMES[0]!, id: "limit-resume:3" }));
        assert.notInclude(yield* runTurn, "Note from T3");
      }),
    { onCodex: true },
  ),
);

it.effect("a reboot cuts off its own turn: the agent checks it and never repeats it", () =>
  scenario(
    ({ threads, end, runTurn, cards }) =>
      Effect.gen(function* () {
        yield* TestClock.adjust("605 seconds");
        yield* end("failed", { acted: true });
        yield* TestClock.adjust("3 minutes");
        yield* runTurn;
        assert.lengthOf(yield* cards, 1);
        yield* threads.sendToThread(message(RESUMES[1]!));
        const onTime = yield* runTurn;
        assert.include(onTime, "Never repeat a part that was done.");
        assert.include(onTime, "Then finish what is left.");
        // That turn checked the step and asks about the rest itself, also after other work.
        assert.lengthOf(yield* cards, 0);
        yield* threads.sendToThread(message({ id: "pr", text: "CI is red.", createdBy: "agent" }));
        yield* end("failed");
        assert.lengthOf(yield* cards, 0);
      }),
    { onCodex: true },
  ),
);

it.effect("an ordinary wake's resume is told the time only when it comes much later", () =>
  scenario(
    ({ threads, end, runTurn }) =>
      Effect.gen(function* () {
        yield* TestClock.adjust("605 seconds");
        yield* end("failed");
        yield* runTurn;
        yield* TestClock.adjust("2 minutes");
        yield* threads.sendToThread(message(RESUMES[0]!));
        assert.notInclude(yield* runTurn, "Note from T3");
        yield* threads.sendToThread(message({ id: "own", text: "Go on.", createdBy: "user" }));
        yield* end("failed");
        yield* runTurn;
        yield* TestClock.adjust("3 hours");
        yield* threads.sendToThread(message({ ...RESUMES[0]!, id: "limit-resume:2" }));
        assert.include(
          yield* runTurn,
          "your last turn stopped at 11:02 AM PT, and it is 2:02 PM PT now",
        );
      }),
    { onCodex: true, onlyAtThisTime: false },
  ),
);

it.effect("the card: one question, whose answer reaches the agent once and closes it", () =>
  scenario(({ sql, threads, service, sent, end, task, cards }) =>
    Effect.gen(function* () {
      yield* TestClock.adjust("605 seconds");
      for (const _ of [1, 2, 3]) {
        assert.lengthOf(yield* cards, 0);
        yield* end("failed");
        yield* TestClock.adjust("1 minute");
      }
      // T3 resumes the session hours later. That turn does other work only.
      yield* TestClock.adjust("3 hours");
      yield* threads.sendToThread(message(RESUMES[0]!));
      yield* end("completed", { acted: true });
      const now = Date.parse("2027-01-01T22:05:00.000Z");
      const open = yield* cards;
      assert.deepEqual(
        open.map(({ title, options }) => ({ title, options })),
        [
          {
            title: '"Reboot mserv" was not done at 11:00 AM PT. Do it now?',
            options: ["Do it now", "Don't do it"],
          },
        ],
      );
      const requestId = String(open[0]?.requestId);
      const answer = Effect.fnUntraced(function* (text: string) {
        const thread = (yield* threads.getThreadShell(threadId))!;
        return yield* T4TimedWakeCards.answerTimedWake({
          sql,
          threads,
          scheduled: service,
          thread,
          requestId,
          answer: text,
          now,
        });
      });
      assert.equal((yield* answer("Do it now")).status, 200);
      assert.isNull(yield* task);
      assert.deepEqual(yield* answer("Do it now"), {
        status: 200,
        body: { ok: true, replayed: true },
      });
      const sends = yield* sent;
      assert.lengthOf(sends, 5);
      assert.include(sends[4]?.text, "My answer: Do it now.\n\nDo it now, once.");
      const { messages } = yield* threads.getThreadRecords(threadId, ["messages"]);
      const answered = messages.find(({ text }) => text === sends[4]?.text);
      assert.isTrue(carriesCardAnswer(answered?.id ?? ""));
      assert.lengthOf(yield* cards, 0);
    }),
  ),
);
