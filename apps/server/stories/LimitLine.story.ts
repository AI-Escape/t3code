import { assert, describe, it } from "@effect/vitest";
import { CommandId, ScheduledTaskId, type ThreadId } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import * as Orchestrator from "../src/orchestration-v2/Orchestrator.ts";
import * as SqlitePersistence from "../src/persistence/Sqlite.ts";
import * as ServerSettings from "../src/serverSettings.ts";
import { bookedLogin, resetResumePace, takeStart } from "../src/t4/limitResumePace.ts";
import { limitSweep } from "../testkit/story/LimitSweep.ts";
import { Provider, Story, type StoryOptions, Thread } from "../testkit/story/Story.ts";

// t4 fork (AI-885)
describe("A session that stood still while sessions wait for a usage limit's reset", () => {
  const stopped = Thread.ref("line-stopped");
  const idle = Thread.ref("line-idle");
  const RESUME = "Continue where you left off.";
  const byAgent = { createdBy: "agent", creationSource: "mcp" } as const;

  const lineServer = Effect.fn("lineServer")(function* (
    options: Pick<StoryOptions, "name" | "databaseLayer"> & {
      readonly provider?: "codex" | "claudeAgent" | "antigravity";
      readonly autoResume?: boolean;
    } = {},
  ) {
    const { provider = "claudeAgent", autoResume = true, ...storyOptions } = options;
    const settings = Context.get(
      yield* Layer.build(
        ServerSettings.layerTest({
          autoResumeLimitedThreads: autoResume,
          promptSuggestionsEnabled: false,
          responseStreamingMode: "turn",
          providerInstances: { [provider]: { driver: provider, enabled: true } },
        }),
      ),
      ServerSettings.ServerSettingsService,
    );
    /** The pace's three places on the only login go to other sessions now. */
    const placesGone = Story.server(
      "three other sessions start",
      Effect.map(Clock.currentTimeMillis, (now) => {
        for (const other of ["1", "2", "3"])
          takeStart({ threadId: other, instanceId: provider, model: "test-model" }, now);
      }),
    );
    return {
      story: Story.make({
        name: "limit-line",
        ...storyOptions,
        serverSettings: settings,
        providers: { [provider]: { driver: provider } },
      }),
      sweep: limitSweep(settings),
      placesGone,
    };
  });

  const atReset = Effect.fn("atReset")(function* <A, E, R>(test: Effect.Effect<A, E, R>) {
    yield* TestClock.setTime(Date.parse("2027-01-01T20:00:00.000Z"));
    yield* Effect.acquireRelease(Effect.sync(resetResumePace), () => Effect.sync(resetResumePace));
    return yield* test;
  }, Effect.scoped);

  const stops = (threadId: ThreadId, resetInMinutes: number) =>
    Story.emit(
      Provider.turnFailed(threadId, {
        class: "usage_limit",
        message: "You've hit your session limit",
        resetInMs: resetInMinutes * 60_000,
      }),
    );
  const completes = (threadId: ThreadId, text: string | RegExp) => [
    ...Story.turnStarts(threadId, text),
    Story.emit(Provider.turnCompleted(threadId)),
  ];
  /** Its first turn runs, for another agent: a word from the user would put it further ahead. */
  const works = (threadId: ThreadId, prompt: string) => [
    Story.when(Thread.create(threadId)),
    Story.when(Thread.send(threadId, prompt, byAgent)),
    ...Story.turnStarts(threadId, new RegExp(prompt)),
  ];
  /** `idle` has stood still for 70 minutes at the reset that `stopped` waits for. */
  const untilReset = (sweep: ReturnType<typeof limitSweep>) => [
    ...works(idle, "Ship the import"),
    Story.emit(Provider.turnCompleted(idle)),
    ...works(stopped, "Write the report"),
    Story.advance("60 minutes"),
    stops(stopped, 10),
    sweep,
    Story.advance("10 minutes"),
  ];

  it.effect.each(["claudeAgent", "codex", "antigravity"] as const)(
    "waits for its turn on %s, and what a person writes starts it at once",
    (provider) =>
      Effect.gen(function* () {
        const { story, sweep, placesGone } = yield* lineServer({ provider });
        yield* story(
          ...untilReset(sweep),
          placesGone,
          Story.when(Thread.send(idle, "The job finished", byAgent)),
          // Its timer is not stored any more: the message waits and is read all the same.
          Story.when(
            Thread.send(idle, "Look again", {
              ...byAgent,
              scheduledTaskId: ScheduledTaskId.make("task:look-again"),
              timerDueAt: "2027-01-01T21:09:00.000Z",
            }),
          ),
          sweep,
          Story.runs(idle, ["completed", "queued", "queued"]),
          Story.projection(idle, ({ runs }) =>
            assert.deepEqual(
              runs.map((run) => run.waitsInLineSince),
              [undefined, "2027-01-01T21:10:00.000Z", "2027-01-01T21:09:00.000Z"],
            ),
          ),
          Story.when(Thread.send(idle, "How far are you?")),
          ...completes(idle, /How far are you\?/),
          ...completes(idle, /The job finished/),
          ...completes(idle, /Look again/),
          Story.advance("5 minutes"),
          sweep,
          ...completes(stopped, RESUME),
          Story.advance("5 minutes"),
          sweep,
          Story.runs(idle, ["completed", "completed", "completed", "completed"]),
          Story.runs(stopped, ["failed", "completed"]),
        );
      }).pipe(atReset),
  );

  it.effect("starts at once when no stopped session waits any more", () =>
    Effect.gen(function* () {
      const { story, sweep } = yield* lineServer();
      yield* story(
        ...untilReset(sweep),
        sweep,
        ...completes(stopped, RESUME),
        Story.when(Thread.send(idle, "The job finished", byAgent)),
        ...completes(idle, /The job finished/),
      );
    }).pipe(atReset),
  );

  it.effect("starts at once what may not wait, and behind it what does", () =>
    Effect.gen(function* () {
      const { story, sweep, placesGone } = yield* lineServer();
      yield* story(
        ...untilReset(sweep),
        placesGone,
        Story.when(Thread.send(idle, "The job finished", byAgent)),
        Story.runs(idle, ["completed", "queued"]),
        // Run now, and a wake that is right only at its time, name no due time.
        Story.when(
          Thread.send(idle, "Run now", {
            ...byAgent,
            scheduledTaskId: ScheduledTaskId.make("task:run-now"),
          }),
        ),
        ...completes(idle, /Run now/),
        ...completes(idle, /The job finished/),
      );
    }).pipe(atReset),
  );

  it.effect.each([{ autoResume: true }, { autoResume: false }])(
    "stopped by the limit itself, it reads a message after T3 resumed it (automatic resume: $autoResume)",
    ({ autoResume }) =>
      Effect.gen(function* () {
        const { story, sweep } = yield* lineServer({ autoResume });
        yield* story(
          ...works(stopped, "Write the report"),
          stops(stopped, 10),
          sweep,
          Story.advance("1 minute"),
          Story.when(Thread.send(stopped, "The job finished", byAgent)),
          ...(autoResume
            ? [
                Story.runs(stopped, ["failed", "queued"]),
                Story.projection(stopped, ({ runs }) =>
                  assert.isUndefined(runs[1]?.waitsInLineSince),
                ),
                Story.advance("9 minutes"),
                sweep,
                ...completes(stopped, RESUME),
              ]
            : []),
          ...completes(stopped, /The job finished/),
        );
      }).pipe(atReset),
  );

  it.effect("keeps its place over a T3 restart, and each message is read once, in order", () =>
    Effect.gen(function* () {
      const databaseLayer = Layer.succeedContext(yield* Layer.build(SqlitePersistence.layerMemory));
      const before = yield* lineServer({ databaseLayer });
      yield* before.story(
        ...untilReset(before.sweep),
        before.placesGone,
        Story.when(Thread.send(idle, "First notice", byAgent)),
        Story.when(Thread.send(idle, "Second notice", byAgent)),
        Story.when(Thread.send(stopped, "The build is green", byAgent)),
      );
      yield* Effect.sync(resetResumePace);
      const { story, sweep, placesGone } = yield* lineServer({ name: "restarted", databaseLayer });
      yield* story(
        Story.reconcile("startup"),
        Story.resumeQueuedRuns(),
        // Before the first sweep after the restart.
        Story.when(Thread.send(idle, "Third notice", byAgent)),
        placesGone,
        sweep,
        Story.runs(stopped, ["failed", "queued"]),
        Story.runs(idle, ["completed", "queued", "queued", "queued"]),
        Story.advance("5 minutes"),
        sweep,
        // Stopped at 1:00 PM, before the message of 1:10 PM.
        ...completes(stopped, RESUME),
        ...completes(stopped, /The build is green/),
        ...completes(idle, /First notice/),
        ...completes(idle, /Second notice/),
        ...completes(idle, /Third notice/),
        Story.resumeQueuedRuns(),
        sweep,
        Story.runs(idle, ["completed", "completed", "completed", "completed"]),
      );
    }).pipe(atReset),
  );

  it.effect("gives the place back when a person started the session first", () =>
    Effect.gen(function* () {
      const { story, sweep, placesGone } = yield* lineServer();
      yield* story(
        ...untilReset(sweep),
        placesGone,
        Story.when(Thread.send(idle, "The job finished", byAgent)),
        Story.when(Thread.send(idle, "How far are you?")),
        ...Story.turnStarts(idle, /How far are you\?/),
        Story.server(
          "its place comes just after that",
          Effect.gen(function* () {
            const orchestrator = yield* Orchestrator.OrchestratorV2;
            assert.isFalse(yield* orchestrator.startWaitingRun(idle));
          }),
        ),
        Story.runs(idle, ["completed", "queued", "running"]),
        Story.emit(Provider.turnCompleted(idle)),
        ...completes(idle, /The job finished/),
      );
    }).pipe(atReset),
  );

  const autoSettle = Story.server(
    "automatic settlement leaves it open",
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const refused = yield* orchestrator
        .dispatch({
          type: "thread.auto-settle",
          commandId: CommandId.make("auto-settle:line-idle"),
          threadId: idle,
          snapshotAt: DateTime.add(yield* DateTime.now, { minutes: 1 }),
        })
        .pipe(Effect.flip);
      assert.match(String("cause" in refused ? refused.cause : refused), /after a usage limit/);
    }),
  );

  it.effect.each([
    { closed: "settled", how: Thread.settle(idle), runs: ["completed", "cancelled"] },
    { closed: "archived", how: Thread.archive(idle), runs: ["completed", "cancelled"] },
    { closed: "deleted", how: Thread.delete(idle), runs: null },
  ] as const)("$closed while it waits, it takes no place", ({ how, runs }) =>
    Effect.gen(function* () {
      const { story, sweep, placesGone } = yield* lineServer();
      yield* story(
        ...untilReset(sweep),
        placesGone,
        Story.when(Thread.send(idle, "The job finished", byAgent)),
        autoSettle,
        Story.when(how),
        ...(runs === null ? [] : [Story.runs(idle, runs)]),
        Story.advance("5 minutes"),
        sweep,
        ...completes(stopped, RESUME),
        Story.server(
          "nothing is booked for it",
          Effect.map(Clock.currentTimeMillis, (now) =>
            assert.isNull(bookedLogin(idle, "claudeAgent", now)),
          ),
        ),
        ...(runs === null ? [] : [Story.runs(idle, runs)]),
      );
    }).pipe(atReset),
  );

  it.effect("goes before a session that stopped after its message came", () =>
    Effect.gen(function* () {
      const { story, sweep, placesGone } = yield* lineServer();
      const later = Thread.ref("line-stopped-later");
      yield* story(
        ...untilReset(sweep),
        placesGone,
        Story.when(Thread.send(idle, "The job finished", byAgent)),
        Story.advance("1 minute"),
        ...works(later, "Count the boxes"),
        stops(later, 3),
        sweep,
        Story.advance("4 minutes"),
        Story.server(
          "one place is left",
          Effect.map(Clock.currentTimeMillis, (now) => {
            takeStart({ threadId: "4", instanceId: "claudeAgent", model: "test-model" }, now);
          }),
        ),
        sweep,
        ...Story.turnStarts(stopped, RESUME),
        ...Story.turnStarts(idle, /The job finished/),
        Story.runs(later, ["failed"]),
      );
    }).pipe(atReset),
  );
});
