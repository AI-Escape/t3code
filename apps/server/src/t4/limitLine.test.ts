// oxlint-disable effecttsgo/node-builtin-import -- the test uses temporary account files.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as Quiescence from "@t3tools/shared/Quiescence";
import { assert, describe, expect, it, vi } from "@effect/vitest";
import {
  CommandId,
  MessageId,
  NodeId,
  type OrchestrationV2Command,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ThreadShell,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  RunId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import {
  makeMessage,
  makeProviderThread,
  makeRun,
  makeThread,
  messageUpdatedEvent,
  providerThreadUpdatedEvent,
  runEvent,
  threadCreatedEvent,
  turnItemUpdatedEvent,
} from "../../testkit/PersistenceFixtures.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import * as Calls from "../../testkit/story/Calls.ts";
import * as StubAdapter from "../../testkit/story/StubAdapter.ts";
import { liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as UsageLimitRecoveryWorker from "../orchestration-v2/UsageLimitRecoveryWorker.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as ServerSettings from "../serverSettings.ts";
import { accountStateWritten } from "./accountStateFile.ts";
import { resetClaudeAccountState } from "./claudeAccounts.ts";
import { resetCodexAccountState } from "./codexAccounts.ts";
import { isUserReminder, mayWaitInLine } from "./limitLine.ts";
import {
  CLICKED_PLACE,
  comparePlaces,
  type LinePlace,
  limitResumePlaces,
} from "./limitResumeOrder.ts";
import {
  bookedLogin,
  cancelStart,
  claimResumeRun,
  expectClick,
  findStart,
  releaseResumeRun,
  resetResumePace,
  sessionsWaitFor,
  setLine,
  setStoppedSessions,
  takeStart,
} from "./limitResumePace.ts";
import { STALL_OPENING, stallNoteId } from "./t4Notes.ts";
import * as T4Http from "./T4Http.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4LedgerTestkit from "./T4Ledger.testkit.ts";

const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
/** How often the scheduler looks for work. */
const TICK = 5_000;
const RESET = Date.parse("2027-01-01T22:00:00.000Z");
const at = (ms: number) => DateTime.makeUnsafe(ms);

/** `keys` as the logins of Claude and of Codex, in temporary files. None: one login each. */
const useLogins = (keys: ReadonlyArray<string>) =>
  Effect.acquireRelease(
    Effect.sync(() => {
      const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "limit-line-"));
      for (const key of keys) {
        NodeFS.writeFileSync(NodePath.join(dir, `${key}.token`), key);
        NodeFS.mkdirSync(NodePath.join(dir, key));
        NodeFS.writeFileSync(NodePath.join(dir, key, "auth.json"), '{"OPENAI_API_KEY":"test"}');
      }
      const files = { claude: NodePath.join(dir, "claude.json"), codex: `${dir}/codex.json` };
      NodeFS.writeFileSync(
        NodePath.join(dir, "accounts.json"),
        JSON.stringify({
          accounts: keys.map((key) => ({ key, home: NodePath.join(dir, key) })),
        }),
      );
      const some = keys.length > 0;
      vi.stubEnv("T4_CLAUDE_ACCOUNTS_FILE", undefined);
      vi.stubEnv(
        "T4_CLAUDE_ACCOUNTS",
        some ? keys.map((key) => NodePath.join(dir, `${key}.token`)).join(",") : undefined,
      );
      vi.stubEnv("T4_CLAUDE_ACCOUNTS_STATE", files.claude);
      vi.stubEnv("CLAUDE_CONFIG_DIR", dir);
      vi.stubEnv("T4_CODEX_ACCOUNTS_FILE", some ? NodePath.join(dir, "accounts.json") : undefined);
      vi.stubEnv("T4_CODEX_ACCOUNTS_STATE", files.codex);
      resetClaudeAccountState();
      resetCodexAccountState();
      resetResumePace();
      return { dir, files };
    }),
    ({ dir, files }) =>
      Effect.promise(async () => {
        vi.unstubAllEnvs();
        await accountStateWritten(files.claude);
        await accountStateWritten(files.codex);
        resetClaudeAccountState();
        resetCodexAccountState();
        resetResumePace();
        NodeFS.rmSync(dir, { recursive: true, force: true });
      }),
  );

/** The server on an in-memory database. Nothing answers for the provider, so what starts runs on. */
const layerServer = (provider: string) => {
  const settings = { autoResumeLimitedThreads: true, snoozeLimitedThreads: false };
  const adapter = StubAdapter.make({
    key: provider,
    config: {},
    calls: Calls.make(Quiescence.makeController().tracker),
    turns: new Map(),
  });
  return Layer.merge(T4LedgerTestkit.layerMemory, ServerSettings.layerTest(settings)).pipe(
    Layer.provideMerge(
      ProviderReplayHarness.layerWithRegistry(
        { name: "limit-line" },
        ProviderAdapterRegistry.layerFromAdapters([adapter]),
        {
          databaseLayer: SqlitePersistence.layerMemory,
          runEffectWorker: false,
          settings: {
            ...settings,
            providerInstances: {
              [provider]: { driver: ProviderDriverKind.make(provider), enabled: true },
            },
          },
        },
      ),
    ),
  );
};

/** The server's own sweep, for the test to run where the scheduler would. */
const buildSweep = Effect.gen(function* () {
  let sweep: Effect.Effect<void> = Effect.void;
  yield* Layer.build(
    UsageLimitRecoveryWorker.layer.pipe(
      Layer.provide(
        Layer.succeed(Scheduler.Scheduler, {
          register: <E, R>(_name: string, work: Effect.Effect<void, E, R>) =>
            Effect.map(Effect.context<R>(), (context) => {
              sweep = work.pipe(Effect.provideContext(context), Effect.orDie);
            }),
        }),
      ),
    ),
  );
  return sweep;
});

/** What stored a session whose last turn ended at `endedAt`, on the limit of `RESET` or not. */
const sessionEvents = (session: {
  readonly id: ThreadId;
  readonly provider: string;
  readonly model: string;
  readonly endedAt: number;
  readonly stoppedByLimit: boolean;
  readonly title?: string;
  /** When the user last wrote in it. */
  readonly word?: number | undefined;
}): ReadonlyArray<OrchestrationV2DomainEvent> => {
  const { id, stoppedByLimit } = session;
  const instanceId = ProviderInstanceId.make(session.provider);
  const modelSelection = { instanceId, model: session.model };
  const endedAt = at(session.endedAt);
  const resetAt = DateTime.formatIso(at(RESET));
  const runId = RunId.make(`run:${id}`);
  const nodeId = NodeId.make(`node:${id}`);
  const providerThreadId = ProviderThreadId.make(`provider-thread:${id}`);
  return [
    threadCreatedEvent(
      `event:${id}:thread`,
      makeThread(id, endedAt, {
        title: session.title ?? id,
        providerInstanceId: instanceId,
        modelSelection,
        activeProviderThreadId: providerThreadId,
        ...(stoppedByLimit ? { limitRecovery: { runId, resetAt, autoResume: true } } : {}),
      }),
    ),
    providerThreadUpdatedEvent(
      `event:${id}:provider-thread`,
      makeProviderThread(id, providerThreadId, endedAt, {
        driver: ProviderDriverKind.make(session.provider),
        providerInstanceId: instanceId,
      }),
    ),
    ...(session.word === undefined
      ? []
      : [
          messageUpdatedEvent(
            `event:${id}:word`,
            makeMessage(id, MessageId.make(`word:${id}`), at(session.word), {
              role: "user",
              text: "Ship it",
            }),
          ),
        ]),
    runEvent(
      `event:${id}:run`,
      "run.created",
      makeRun(id, runId, endedAt, {
        providerInstanceId: instanceId,
        modelSelection,
        providerThreadId,
        rootNodeId: nodeId,
        status: stoppedByLimit ? "failed" : "completed",
        completedAt: endedAt,
      }),
    ),
    ...(stoppedByLimit
      ? [
          turnItemUpdatedEvent(`event:${id}:error`, {
            id: TurnItemId.make(`item:${id}`),
            type: "error",
            threadId: id,
            runId,
            nodeId,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 1,
            status: "failed",
            title: null,
            startedAt: endedAt,
            completedAt: endedAt,
            updatedAt: endedAt,
            failure: {
              class: "usage_limit",
              message: "Usage limit reached.",
              code: null,
              retryable: null,
              resetAt,
            },
          }),
        ]
      : []),
  ];
};

const messageTo = (threadId: ThreadId, name = "notice") => ({
  type: "message.dispatch" as const,
  commandId: CommandId.make(`${name}:${threadId}`),
  threadId,
  messageId: MessageId.make(`${name}:${threadId}`),
  text: "The job finished",
  attachments: [],
  dispatchMode: { type: "start_immediately" as const },
  createdBy: "agent" as const,
  creationSource: "mcp" as const,
});

describe("who waits in the line after a usage limit", () => {
  const own = makeThread(ThreadId.make("t"), at(RESET));
  type Dispatch = Extract<OrchestrationV2Command, { readonly type: "message.dispatch" }>;
  const byAgent: Dispatch = messageTo(ThreadId.make("t"));
  const byUser = { ...byAgent, createdBy: "user", creationSource: "web" } as const;
  const run = RunId.make("run");

  it.each<readonly [who: string, waits: boolean, command: Dispatch]>([
    ["a message from another session", true, byAgent],
    ["a timer", true, { ...byAgent, scheduledTaskId: ScheduledTaskId.make("s"), timerDueAt: "x" }],
    [
      "a timer the user set up",
      true,
      { ...byUser, scheduledTaskId: ScheduledTaskId.make("s"), timerDueAt: "x" },
    ],
    ["t4's own note", true, { ...byUser, text: "Note from t4, not the user: the job finished." }],
    ["a script's note", true, { ...byUser, messageId: MessageId.make("t4:script:1") }],
    ["an agent over the WebSocket", true, { ...byUser, creationSource: "server" }],
    ["what the user types", false, byUser],
    ["a card's answer", false, { ...byAgent, messageId: MessageId.make("async-answer:1") }],
    ["Run now", false, { ...byUser, scheduledTaskId: ScheduledTaskId.make("s") }],
    [
      "a helper's answer",
      false,
      { ...byAgent, delegatedCompletion: { parentRunId: run, generation: 1, taskIds: [] } },
    ],
    ["output of the provider's own process", false, { ...byAgent, creationSource: "provider" }],
    ["T3's continuation after a restart", false, { ...byAgent, restartContinuationOfRunId: run }],
    ["T3's resume after a limit", false, { ...byAgent, usageLimitContinuationOfRunId: run }],
    ["T3's Resume button", false, { ...byAgent, manualContinuationOfRunId: run }],
    [
      "the note of a stalled turn",
      false,
      { ...byAgent, messageId: stallNoteId(run, "1"), text: `${STALL_OPENING} 20 minutes)` },
    ],
  ])("%s: %s", (_who, waits, command) => {
    expect(mayWaitInLine(command, own)).toBe(waits);
  });

  it("not a helper: it belongs to a session that has its place", () => {
    const lineage = {
      rootThreadId: ThreadId.make("lead"),
      parentThreadId: ThreadId.make("lead"),
      relationshipToParent: "subagent" as const,
    };
    expect(mayWaitInLine(byAgent, { lineage })).toBe(false);
  });

  it("knows a reminder the user asked for, also behind a wake's header", () => {
    const reminder = "REMINDER for the user, asked Friday: call the supplier.";
    expect(isUserReminder(reminder)).toBe(true);
    expect(isUserReminder(`WAKE (scheduled Jan 1, 2 PM by "Orders"):\n\n${reminder}`)).toBe(true);
    expect(isUserReminder("WAKE (scheduled Jan 1, 2 PM):\n\nCheck the REMINDER for the user")).toBe(
      false,
    );
  });
});

describe("a place in the line", () => {
  const request = (threadId: string, model = "claude-opus-5-5", instanceId = "claudeAgent") => ({
    threadId,
    instanceId,
    model,
  });
  const place = (group: number, sinceMs = 0): LinePlace => ({ group, wordMs: 0, sinceMs });

  it.effect("goes to those ahead first, and a click only behind the first two groups", () =>
    Effect.gen(function* () {
      yield* useLogins(["a"]);
      const again = { retryAt: RESET + 5_000, blocked: false };
      const ask = (threadId: string, own: LinePlace, nowMs = RESET) =>
        findStart(request(threadId), nowMs, { place: own });
      setLine([{ request: request("late"), place: place(3, 2) }], RESET);
      expect(ask("first", place(3, 1))).toEqual({ login: "a" });
      expect(ask("last", place(3, 3))).toEqual(again);
      expect(ask("late", place(3, 2))).toEqual({ login: "a" });
      expect(ask("clicked", CLICKED_PLACE)).toEqual({ login: "a" });
      setLine([{ request: request("word"), place: place(2) }], RESET);
      expect(ask("clicked", CLICKED_PLACE)).toEqual(again);
      // Not read yet, so it may stand ahead of everybody.
      setLine([{ request: request("unknown"), place: null }], RESET);
      expect(ask("clicked", CLICKED_PLACE)).toEqual(again);
      // A sweep that fails must not keep the places.
      expect(ask("clicked", CLICKED_PLACE, RESET + 4 * MINUTE)).toEqual({ login: "a" });
    }),
  );

  it.effect("is not kept for one that cannot start now", () =>
    Effect.gen(function* () {
      const { files } = yield* useLogins(["a"]);
      NodeFS.writeFileSync(
        files.claude,
        JSON.stringify({ exhaustedUntil: {}, fableExhaustedUntil: { a: RESET + HOUR } }),
      );
      const ask = () => findStart(request("last"), RESET, { place: place(3, 9) });
      setLine([{ request: request("fable", "claude-fable-5-2"), place: place(1) }], RESET);
      expect(ask()).toEqual({ login: "a" });
      setLine([{ request: request("other", "gpt-5.5", "codex"), place: place(1) }], RESET);
      expect(ask()).toEqual({ login: "a" });
      // Booked by the dashboard, which is about to start it.
      setLine([{ request: request("booked"), place: place(1) }], RESET);
      takeStart(request("booked"), RESET, { by: "dashboard" });
      expect(ask()).toEqual({ login: "a" });
      cancelStart("booked");
      expect(ask()).toMatchObject({ retryAt: RESET + 5_000 });
      // A click on one that T3 is about to start, also once it runs.
      setLine([], RESET);
      takeStart(request("running"), RESET);
      expectClick(request("running"), RESET + 3 * MINUTE, RESET);
      const later = RESET + 3 * MINUTE;
      expect(findStart(request("last"), later, { place: place(3, 9) })).toEqual({ login: "a" });
    }),
  );

  it.effect("is waited for only while a stopped session could take it now", () =>
    Effect.gen(function* () {
      const { files } = yield* useLogins(["a"]);
      NodeFS.writeFileSync(
        files.claude,
        JSON.stringify({ exhaustedUntil: {}, fableExhaustedUntil: { a: RESET + HOUR } }),
      );
      const waits = (stopped: ReturnType<typeof request>, dueAt = RESET) =>
        sessionsWaitFor(request("idle"), [{ request: stopped, dueAt }], RESET);
      expect(waits(request("stopped"))).toBe(true);
      expect(waits(request("stopped"), RESET + 1)).toBe(false);
      expect(waits(request("idle"))).toBe(false);
      // Fable is used up for its own week and Opus is free.
      expect(waits(request("stopped", "claude-fable-5-2"))).toBe(false);
      expect(waits(request("stopped", "gpt-5.5", "codex"))).toBe(false);
      takeStart(request("stopped"), RESET);
      expect(waits(request("stopped"))).toBe(false);
    }),
  );

  it.effect("goes to a session whose limit resets now before the first sweep saw it", () =>
    Effect.gen(function* () {
      yield* useLogins(["a"]);
      setLine([], RESET - 1_000);
      setStoppedSessions([{ request: request("due"), dueAt: RESET }]);
      const ask = (nowMs: number) => findStart(request("last"), nowMs, { place: CLICKED_PLACE });
      expect(ask(RESET - 1)).toEqual({ login: "a" });
      expect(ask(RESET)).toMatchObject({ retryAt: RESET + 5_000 });
      // The sweep stepped past it: something else keeps it from starting.
      setLine([], RESET + 1);
      expect(ask(RESET + 2)).toEqual({ login: "a" });
    }),
  );

  it.effect("does not wait for a start that keeps failing, and that one comes again", () =>
    Effect.gen(function* () {
      yield* useLogins(["a"]);
      yield* TestClock.setTime(RESET);
      const tried: Array<readonly [minute: number, id: string]> = [];
      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const sink = yield* EventSink.EventSinkV2;
        setStoppedSessions([{ request: request("stopped"), dueAt: RESET }]);
        for (const name of ["fails", "1", "2", "3"]) {
          const id = ThreadId.make(name);
          yield* sink.write({
            events: sessionEvents({
              id,
              provider: "claudeAgent",
              model: "claude-opus-5-5",
              endedAt: RESET - 2 * HOUR,
              stoppedByLimit: false,
            }),
          });
          yield* orchestrator.dispatch(messageTo(id));
          yield* TestClock.adjust("1 second");
        }
        const layerFailing = Layer.succeed(
          Orchestrator.OrchestratorV2,
          Orchestrator.OrchestratorV2.of({
            ...orchestrator,
            startWaitingRun: (id) =>
              Effect.gen(function* () {
                tried.push([((yield* Clock.currentTimeMillis) - RESET - 4_000) / MINUTE, id]);
                const failures = tried.filter(([, other]) => other === "fails").length;
                if (id === "fails" && failures === 1) return yield* Effect.die("no worktree");
                if (id === "fails" && failures === 2) return false;
                return yield* orchestrator.startWaitingRun(id);
              }),
          }),
        );
        const sweep = yield* buildSweep.pipe(Effect.provide(layerFailing));
        for (let tick = 0; tick < 20 * 12; tick += 1) {
          yield* sweep;
          yield* TestClock.adjust(TICK);
        }
      }).pipe(Effect.provide(layerServer("claudeAgent")));
      expect(tried).toEqual([
        [0, "fails"],
        [0, "1"],
        [0, "2"],
        // The failed one gave its place back.
        [5 / 60, "3"],
        [5, "fails"],
        [7, "fails"],
      ]);
    }).pipe(Effect.scoped),
  );

  it.effect("the dashboard's finish time counts those ahead of its own", () =>
    Effect.gen(function* () {
      yield* useLogins(["a"]);
      const shell = (name: string): OrchestrationV2ThreadShell => ({
        ...liveThreadShell(ThreadId.make(name)),
        providerInstanceId: ProviderInstanceId.make("claudeAgent"),
        modelSelection: {
          instanceId: ProviderInstanceId.make("claudeAgent"),
          model: "claude-opus-5-5",
        },
        latestRunCompletedAt: at(RESET - HOUR),
      });
      const asked = ["1", "2", "3"].map(shell);
      const doneIn = () => (T4Http.resumesDoneAt(asked, RESET) - RESET) / MINUTE;
      const alone = doneIn();
      const ahead = (count: number, sinceMs: number) =>
        setLine(
          Array.from({ length: count }, (_, index) => ({
            request: request(`ahead-${index}`),
            place: place(3, sinceMs),
          })),
          RESET,
        );
      ahead(6, RESET - 2 * HOUR);
      expect(doneIn() - alone).toBe(10);
      ahead(6, RESET - 30 * MINUTE);
      expect(doneIn()).toBe(alone);
    }),
  );
});

/**
 * The reset of Jan 1 at 2 PM PT with the real pace, order, sweep and dashboard resumes: 200 stopped
 * sessions, 60 that a timer or message wakes at that moment and 60 more in each hour after it.
 */
describe("the line after a reset, replayed", () => {
  /** When a person clicks Resume all. */
  const CLICKS = RESET + 10 * MINUTE;
  interface Session {
    readonly id: ThreadId;
    readonly kind: "stopped" | "woken";
    /** When it stopped, or when its message comes. */
    readonly since: number;
    readonly releaseManager: boolean;
    readonly word: number | undefined;
  }
  interface Start {
    readonly id: ThreadId;
    readonly at: number;
    /** Null: it started at once, without a place. */
    readonly login: string | null;
    readonly place: LinePlace;
  }

  const session = (kind: Session["kind"], name: string, since: number, index: number): Session => ({
    id: ThreadId.make(`thread:${kind}-${name}-${index}`),
    kind,
    since,
    // Every 25th is a release manager, every 8th has a word from the user in the day before.
    releaseManager: index % 25 === 7,
    word: index % 8 === 3 ? since - ((index % 20) + 1) * 30 * MINUTE : undefined,
  });
  const sessionsOf = (stopped: number, perHour: number): ReadonlyArray<Session> => [
    // Spread over the five hours before, not in the order of their names.
    ...Array.from({ length: stopped }, (_, index) =>
      session(
        "stopped",
        "at",
        RESET - 4 * MINUTE - ((index * 73) % stopped) * ((290 / stopped) * MINUTE),
        index,
      ),
    ),
    ...Array.from({ length: perHour }, (_, index) => session("woken", "at-reset", RESET, index)),
    ...Array.from({ length: 4 * perHour }, (_, index) =>
      session("woken", "later", RESET + (index + 1) * (HOUR / perHour), index),
    ),
  ];

  const replay = Effect.fn("replay")(function* (
    provider: string,
    sessions: ReadonlyArray<Session>,
    hours: number,
  ) {
    const model = provider === "claudeAgent" ? "claude-opus-5-5" : "gpt-5.5";
    const began = yield* Clock.currentTimeMillis;
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const projections = yield* ProjectionStore.ProjectionStoreV2;
    const ledger = yield* T4Ledger.T4Ledger;
    const sink = yield* EventSink.EventSinkV2;
    yield* sink.write({
      events: sessions.flatMap(({ id, kind, since, releaseManager, word }) =>
        sessionEvents({
          id,
          provider,
          model,
          endedAt: kind === "stopped" ? since : since - 72 * HOUR,
          stoppedByLimit: kind === "stopped",
          ...(releaseManager ? { title: `Release manager — ${id}` } : {}),
          word,
        }),
      ),
    });
    const readWorld = ledger.world({ location: "active", unsettledOnly: true });
    const placeIn = limitResumePlaces(yield* readWorld, ledger.isReleaseManager);
    const places = new Map(
      sessions.map(({ id, since }) => [
        id,
        placeIn({ id, latestRunCompletedAt: at(since), updatedAt: at(since) }),
      ]),
    );

    const starts: Start[] = [];
    let clicks: ReadonlyArray<ThreadId> | undefined;
    const started = new Set<RunId>();
    yield* Effect.forkScoped(
      Stream.runForEach(orchestrator.streamDomainEvents, (event) =>
        Effect.sync(() => {
          if (event.type !== "run.created" && event.type !== "run.updated") return;
          const { id: runId, status, threadId } = event.payload;
          if (status === "queued" || started.has(runId)) return;
          started.add(runId);
          const startedAt = DateTime.toEpochMillis(event.occurredAt);
          const place = places.get(threadId)!;
          starts.push({
            id: threadId,
            at: startedAt,
            login: bookedLogin(threadId, provider, startedAt),
            place: place.group === 3 && clicks?.includes(threadId) ? CLICKED_PLACE : place,
          });
        }),
      ),
    );

    const wakes = Map.groupBy(
      sessions.filter(({ kind }) => kind === "woken"),
      ({ since }) => since,
    );
    /** Timers and messages that come now. */
    const wake = (now: number) =>
      Effect.forEach(
        wakes.get(now) ?? [],
        ({ id, since }, index) =>
          orchestrator.dispatch({
            ...messageTo(id),
            ...(index % 2 === 0
              ? {}
              : {
                  scheduledTaskId: ScheduledTaskId.make(`task:${id}`),
                  timerDueAt: DateTime.formatIso(at(since)),
                }),
          }),
        { concurrency: "unbounded", discard: true },
      );
    const stillStopped = Effect.map(readWorld, ({ threads }) =>
      threads.filter(({ status }) => status === "failed"),
    );
    /** `POST /api/t4/resume-limited`, which the dashboard calls by itself every five minutes. */
    const resumesAll = Effect.gen(function* () {
      const placeOf = limitResumePlaces(yield* readWorld, ledger.isReleaseManager);
      const todo = (yield* stillStopped).toSorted((a, b) => comparePlaces(placeOf(a), placeOf(b)));
      yield* T4Http.resumeOnPace(todo, undefined, placeOf);
    }).pipe(Effect.ensuring(Effect.sync(releaseResumeRun)));
    let clicksAt = CLICKS;
    /** Resume all clicked for a quarter of them: `POST /api/t4/resume-pace`, until all have a place. */
    const click = Effect.fnUntraced(function* (now: number) {
      const stopped = (yield* stillStopped).map(({ id }) => id);
      if (clicks === undefined) clicks = stopped.slice(-Math.ceil(stopped.length / 4));
      clicksAt = Infinity;
      for (const id of clicks.filter((threadId) => stopped.includes(threadId))) {
        const request = { threadId: id, instanceId: provider, model };
        const found = takeStart(request, now, { by: "dashboard", place: CLICKED_PLACE });
        if (found.login === undefined) {
          expectClick(request, found.retryAt, now);
          clicksAt = Math.min(clicksAt, found.retryAt);
          continue;
        }
        yield* orchestrator.dispatch({
          ...messageTo(id, "resume"),
          createdBy: "user",
          creationSource: "web",
        });
      }
    });

    const sweep = yield* buildSweep;
    for (let now = began; now <= RESET + hours * HOUR; now += TICK) {
      yield* TestClock.setTime(now);
      if (now >= RESET && (now - RESET) % (5 * MINUTE) === 0 && claimResumeRun())
        yield* Effect.forkScoped(resumesAll);
      // At the reset the timers come first. After that, who asks first changes with each tick.
      const asks = [wake(now), ...(now >= clicksAt ? [click(now)] : []), sweep];
      for (const ask of ((now - RESET) / TICK) % 2 === 0 ? asks : asks.toReversed()) yield* ask;
    }
    return { starts, waiting: yield* projections.getWaitingStarts };
  });

  it.effect.each([
    { provider: "claudeAgent", logins: ["a", "b"], stopped: 200, perHour: 60, hours: 8 },
    { provider: "claudeAgent", logins: ["a", "b", "c", "d"], stopped: 200, perHour: 60, hours: 5 },
    { provider: "codex", logins: ["a", "b"], stopped: 50, perHour: 15, hours: 5 },
    { provider: "antigravity", logins: [], stopped: 50, perHour: 15, hours: 5 },
  ])("$provider with the logins $logins", ({ provider, logins, stopped, perHour, hours }) =>
    Effect.gen(function* () {
      yield* useLogins(logins);
      const sessions = sessionsOf(stopped, perHour);
      yield* TestClock.setTime(RESET - MINUTE);
      const { starts, waiting } = yield* replay(provider, sessions, hours).pipe(
        Effect.provide(layerServer(provider)),
      );
      // Every session went on once, and nobody is left.
      expect(starts.map(({ id }) => id).toSorted()).toEqual(
        sessions.map(({ id }) => id).toSorted(),
      );
      expect(waiting).toEqual([]);

      const placed = starts.filter(({ login }) => login !== null);
      for (const [login, own] of Map.groupBy(placed, ({ login }) => login))
        for (const [index, { at: later }] of own.entries())
          if (index >= 3)
            assert.isAtLeast(later - own[index - 3]!.at, 5 * MINUTE, `too many starts on ${login}`);

      // Whoever asked for a place, it went to the first in the line, within one tick.
      const since = new Map(sessions.map((session) => [session.id, session.since]));
      const startedAt = new Map(starts.map((start) => [start.id, start.at]));
      const own = new Map(placed.map((start) => [start.id, start.place]));
      const passed = placed.flatMap((start) =>
        placed.filter(
          (other) =>
            comparePlaces(own.get(other.id)!, start.place) < 0 &&
            (other.place === CLICKED_PLACE ? CLICKS : Math.max(since.get(other.id)!, RESET)) +
              TICK <
              start.at &&
            startedAt.get(other.id)! > start.at,
        ),
      );
      expect(passed.map(({ id }) => id)).toEqual([]);

      // Nothing starts past the line while a stopped session waits.
      const lastResume = Math.max(
        ...starts.filter(({ id }) => id.startsWith("thread:stopped-")).map((start) => start.at),
      );
      const atOnce = starts.filter(({ login }) => login === null);
      for (const start of atOnce) assert.isAtLeast(start.at, lastResume);
      assert.isAbove(atOnce.length, 0);
      // In the last group the longest wait goes first, so what comes later pushes nobody back.
      const places = 36 * Math.max(1, logins.length);
      assert.isAtMost(lastResume - RESET, ((stopped + perHour + 10) / places) * HOUR);

      // What a person clicked is through before any that only waits in the last group goes on.
      const clicks = placed.filter(({ place }) => place === CLICKED_PLACE).map((start) => start.at);
      assert.isAbove(clicks.length, stopped / 10);
      const between = placed.filter(
        ({ place, at: startedAt }) =>
          place.group === 3 && startedAt > Math.min(...clicks) && startedAt < Math.max(...clicks),
      );
      expect(between.map(({ id }) => id)).toEqual([]);
    }).pipe(Effect.scoped),
  );
});
