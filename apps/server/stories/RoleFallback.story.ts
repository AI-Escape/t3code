import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, describe, it } from "@effect/vitest";
import {
  type ModelSelection,
  ProjectId,
  ProviderInstanceId,
  type ScheduledTask,
  ScheduledTaskId,
  type ServerProvider,
  type ThreadId,
} from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as Schema from "effect/Schema";
import * as TestClock from "effect/testing/TestClock";

import { ThreadLaunchService } from "../src/orchestration-v2/ThreadLaunchService.ts";
import * as UsageLimitRecoveryWorker from "../src/orchestration-v2/UsageLimitRecoveryWorker.ts";
import { ProjectService } from "../src/project/ProjectService.ts";
import { ProviderRegistry } from "../src/provider/ProviderRegistry.ts";
import { ScheduledTaskService } from "../src/scheduledTasks/ScheduledTaskService.ts";
import * as Scheduler from "../src/scheduling/Scheduler.ts";
import * as ServerSettings from "../src/serverSettings.ts";
import { resetResumePace } from "../src/t4/limitResumePace.ts";
import { rmAlertKey } from "../src/t4/rmHeldNotes.ts";
import * as T4Config from "../src/t4/T4Config.ts";
import * as T4Delivery from "../src/t4/T4Delivery.ts";
import * as T4Ledger from "../src/t4/T4Ledger.ts";
import { type BlockedReleaseManagerState, parseBlockedState } from "../src/t4/T4ReleaseAlert.ts";
import * as T4Roles from "../src/t4/T4Roles.ts";
import * as T4Sql from "../src/t4/T4Sql.ts";
import * as T4Store from "../src/t4/T4Store.ts";
import { Provider, Story, Thread } from "../testkit/story/Story.ts";

const MINUTE = 60_000;
const HOUR = 60 * MINUTE;
/** 9:00 AM PT. */
const START = Date.parse("2027-01-04T17:00:00.000Z");

const selection = (instanceId: string, model: string, option: string, effort = "high") =>
  ({
    instanceId: ProviderInstanceId.make(instanceId),
    model,
    options: [{ id: option, value: effort }],
  }) satisfies ModelSelection;
const SOL = selection("codex", "gpt-6.2-sol", "reasoningEffort");
const OPUS = selection("claudeAgent", "claude-opus-5-6", "effort");
const NEON = selection("antigravity", "gemini-4-neon", "thought_level");
const FALLBACKS = [OPUS, NEON].map(({ model }) => ({ model, effort: "high" }));

/** What T3 reads about a model: room, nothing at all, off, or used up until then (null: unknown). */
type Reading =
  | "free"
  | "unknown"
  | "off"
  | "missing"
  | "signed-out"
  | "unchecked"
  | { readonly until: number | null };

const HEALTHY = { installed: true, status: "ready", auth: { status: "authenticated" } };
const UNHEALTHY: Readonly<Record<string, Partial<ServerProvider>>> = {
  missing: { installed: false, status: "error", auth: { status: "unknown" } },
  "signed-out": { status: "error", auth: { status: "unauthenticated" } },
  // The placeholder that T3 holds until the first check.
  unchecked: { installed: false, status: "warning", auth: { status: "unknown" } },
};

const providerOf = (
  { instanceId, model, options }: ReturnType<typeof selection>,
  name: string,
  reading: Reading,
  now: number,
) =>
  ({
    instanceId,
    driver: instanceId,
    enabled: reading !== "off",
    ...HEALTHY,
    ...(typeof reading === "string" ? UNHEALTHY[reading] : {}),
    // A provider that is off lists none, and neither does an unchecked one that has no catalog.
    models:
      reading === "off" || (reading === "unchecked" && instanceId !== "claudeAgent")
        ? []
        : [
            {
              slug: model,
              name,
              capabilities: {
                optionDescriptors: [
                  {
                    type: "select",
                    id: options[0]!.id,
                    options: ["low", "high"].map((id) => ({ id, label: id })),
                  },
                ],
              },
            },
          ],
    usageLimits: {
      checkedAt: DateTime.formatIso(DateTime.makeUnsafe(now)),
      windows:
        typeof reading === "string" && reading !== "free"
          ? []
          : [
              {
                id: "week",
                kind: "weekly",
                label: "Weekly",
                usedPercent: reading === "free" ? 10 : 100,
                ...(reading !== "free" && reading.until !== null
                  ? { resetsAt: DateTime.formatIso(DateTime.makeUnsafe(reading.until)) }
                  : {}),
              },
            ],
    },
  }) as unknown as ServerProvider;

const ConfigJson = Schema.fromJsonString(T4Roles.RoleConfig);
const encodeConfig = Schema.encodeSync(ConfigJson);
const decodeConfig = Schema.decodeSync(ConfigJson);

const CONFIG: T4Roles.RoleConfig = {
  brief: "",
  model: SOL,
  compactAtTokens: null,
  checkIns: [],
  triggers: [],
  quietHours: null,
  maxTriggerTurnsPerDay: 24,
};

/** A service of which the roles call nothing else. */
const only = <I, S>(service: Context.Key<I, S>, used: Partial<S>) =>
  Layer.succeed(service, used as S);

/** A server with one standing role on `thread`, whose fallbacks are Opus 5.6 and then Neon 4. */
const withRole = Effect.fn("withRole")(
  function* <A, E, R>(
    name: string,
    options: {
      readonly kind?: string;
      readonly config?: Partial<T4Roles.RoleConfig>;
      /** What the thread itself runs on when the role is first looked at. */
      readonly on?: ModelSelection;
    },
    body: (world: ReturnType<typeof makeWorld>) => Effect.Effect<A, E, R>,
  ) {
    yield* TestClock.setTime(START);
    yield* Effect.acquireRelease(Effect.sync(resetResumePace), () => Effect.sync(resetResumePace));
    const store = yield* T4Store.T4Store;
    const settings = Context.get(
      yield* Layer.build(
        ServerSettings.layerTest({
          autoResumeLimitedThreads: true,
          promptSuggestionsEnabled: false,
          responseStreamingMode: "turn",
          providerInstances: {
            codex: { driver: "codex", enabled: true },
            claudeAgent: { driver: "claudeAgent", enabled: true },
            antigravity: { driver: "antigravity", enabled: true },
          },
        } as never),
      ),
      ServerSettings.ServerSettingsService,
    );
    const world = makeWorld({ name, store, settings, on: options.on ?? SOL });
    yield* store.upsertRole({
      id: "role-1",
      kind: options.kind ?? "release-manager",
      title: "Release manager",
      projectId: `project:${name}`,
      threadId: world.thread,
      enabled: true,
      configJson: encodeConfig({ ...CONFIG, ...options.config }),
      createdAt: "2027-01-01T00:00:00.000Z",
      updatedAt: "2027-01-01T00:00:00.000Z",
    });
    if ((options.kind ?? "release-manager") === "release-manager") {
      yield* store.setReleaseManager(ProjectId.make(`project:${name}`), world.thread);
    }
    return yield* body(world);
  },
  Effect.scoped,
  Effect.provide(
    T4Store.layer.pipe(Layer.provide(T4Sql.layerMemory), Layer.provide(NodeCrypto.layer)),
  ),
);

const makeWorld = (input: {
  readonly name: string;
  readonly store: T4Store.T4StoreShape;
  readonly settings: ServerSettings.ServerSettingsService["Service"];
  readonly on: ModelSelection;
}) => {
  const { name, store, settings, on } = input;
  const thread = Thread.ref(name);
  const readings = new Map<string, Reading>();
  const tasks: Array<ScheduledTask> = [];
  const moves: Array<unknown> = [];
  let isUnreachable = false;
  const layerDelivery = Layer.effect(
    T4Delivery.T4Delivery,
    Effect.map(T4Delivery.T4Delivery, (real) =>
      T4Delivery.T4Delivery.of({
        ...real,
        deliver: Effect.fn("deliver")(function* (message) {
          if (isUnreachable) {
            return yield* new T4Delivery.T4DeliveryError({ message: "box asleep" });
          }
          return yield* real.deliver(message);
        }),
      }),
    ),
  ).pipe(Layer.provide(T4Delivery.layer));
  const layerT4 = Layer.mergeAll(layerDelivery, T4Ledger.layer).pipe(
    Layer.provideMerge(
      Layer.mergeAll(
        Layer.succeed(T4Store.T4Store, store),
        Layer.succeed(T4Config.T4ServerConfig, {
          ...T4Config.defaultT4ServerConfig,
          releaseManagerModel: SOL,
          roleFallbacks: FALLBACKS,
        }),
        NodeCrypto.layer,
      ),
    ),
  );
  const layer = Layer.mergeAll(
    layerT4,
    SecureRandom.layerWebCrypto,
    Layer.succeed(ServerSettings.ServerSettingsService, settings),
    only(ProviderRegistry, {
      // Gives way to the other job, as the real one does while it reads a quota.
      getProviders: Effect.map(Effect.andThen(Effect.yieldNow, Clock.currentTimeMillis), (now) =>
        [
          [SOL, "GPT-6.2-Sol"],
          [OPUS, "Claude Opus 5.6"],
          [NEON, "Gemini Neon"],
        ].map(([model, label]) =>
          providerOf(
            model as typeof SOL,
            label as string,
            readings.get((model as typeof SOL).model) ?? "free",
            now,
          ),
        ),
      ),
    }),
    only(ProjectService, {
      getById: (id) =>
        Effect.succeedSome({ id, title: name, workspaceRoot: "/srv/Code/x" } as never),
    }),
    only(ScheduledTaskService, {
      list: () => Effect.sync(() => ({ tasks: [...tasks] }) as never),
      pendingWakes: () =>
        Effect.sync(
          () =>
            tasks.filter(
              (task) => task.enabled && task.threadId !== null && task.nextRunAt !== null,
            ) as never,
        ),
    }),
    only(ThreadLaunchService, {}),
    Logger.layer([
      Logger.make(({ message }) => {
        const [text, details] = message as readonly [unknown, { readonly why?: unknown }?];
        if (text === "t4: role moved to another model") moves.push(details?.why);
      }),
    ]),
  );
  const config = Effect.gen(function* () {
    const [role] = yield* store.roles();
    return decodeConfig(role!.configJson);
  });
  const look = Story.server(
    "a minute's look at the models, by both jobs at once",
    Effect.all([T4Roles.sweepModels, T4Roles.sweepModels], {
      concurrency: "unbounded",
      discard: true,
    }).pipe(Effect.provide(layer)),
  );
  const story = Story.make({
    name,
    defaultModel: on,
    serverSettings: settings,
    providers: {
      codex: { driver: "codex" },
      claudeAgent: { driver: "claudeAgent" },
      antigravity: { driver: "antigravity" },
    },
  });
  return {
    thread,
    store,
    story,
    config,
    /** One pass of the jobs. */
    look,
    /** `minutes` go by, with a pass each. */
    pass: (minutes: number) =>
      Array.from({ length: minutes }, () => [Story.advance("1 minute"), look]).flat(),
    reads: (model: ModelSelection, reading: Reading) =>
      Story.server(
        `${model.model} reads ${JSON.stringify(reading)}`,
        Effect.sync(() => void readings.set(model.model, reading)),
      ),
    schedules: (task: Partial<ScheduledTask>) =>
      Story.server(
        "a schedule",
        Effect.sync(() => void tasks.splice(0, tasks.length, task as ScheduledTask)),
      ),
    saves: (change: Partial<T4Roles.RoleConfig>) =>
      Story.server(
        "the user saves the role while the job looks",
        Effect.gen(function* () {
          const body = {
            id: "role-1",
            kind: "release-manager",
            title: "Release manager",
            projectId: `project:${name}`,
            enabled: true,
            config: { ...(yield* config), ...change },
          };
          const [saved] = yield* Effect.all([T4Roles.saveRole(body), T4Roles.sweepModels], {
            concurrency: "unbounded",
          });
          assert.notProperty(saved, "error");
        }).pipe(Effect.provide(layer)),
      ),
    /** T3's own resume of stopped threads at their reset. */
    resumes: Story.server(
      "the resume at the reset",
      Effect.gen(function* () {
        let run: Effect.Effect<void> = Effect.void;
        yield* Layer.build(
          UsageLimitRecoveryWorker.layer.pipe(
            Layer.provide(
              Layer.succeed(Scheduler.Scheduler, {
                register: Effect.fnUntraced(function* <E, R>(
                  _name: string,
                  work: Effect.Effect<void, E, R>,
                ) {
                  const context = yield* Effect.context<R>();
                  run = work.pipe(Effect.provideContext(context), Effect.orDie);
                }),
              }),
            ),
            Layer.provide(layer),
          ),
        );
        yield* run;
      }).pipe(Effect.scoped),
    ),
    messagesFail: (fail: boolean) =>
      Story.server(
        `messages ${fail ? "do not" : "again"} reach the thread`,
        Effect.sync(() => void (isUnreachable = fail)),
      ),
    /** What the thread and the role are set to. */
    runsOn: (model: ModelSelection, own: ModelSelection = SOL) => [
      Story.shell(thread, (shell) => assert.deepEqual(shell.modelSelection, model)),
      Story.server(
        `its own model is ${own.model}`,
        Effect.map(config, (saved) => assert.deepEqual(saved.model, own)),
      ),
    ],
    /** What the log says about the last move. */
    movedBecause: (why: string) =>
      Story.server(
        "the log says why",
        Effect.sync(() => assert.equal(moves.at(-1), why)),
      ),
    status: (check: (fallback: unknown) => void) =>
      Story.server(
        "Settings shows",
        T4Roles.listRoles().pipe(
          Effect.map(({ roles }) => check(roles[0]!.status.fallback)),
          Effect.provide(layer),
        ),
      ),
    card: (check: (card: BlockedReleaseManagerState | null) => void) =>
      Story.server(
        "the card",
        Effect.map(store.meta(rmAlertKey(thread)), (raw) => check(parseBlockedState(raw))),
      ),
    setCard: (card: Partial<BlockedReleaseManagerState>) =>
      Story.server(
        "a card",
        store.setMeta(
          rmAlertKey(thread),
          JSON.stringify({
            blockedSince: START,
            providerInstanceId: "codex",
            model: SOL.model,
            reason: "usage_limit",
            ...card,
          }),
        ),
      ),
  };
};

const stops = (thread: ThreadId, resetInMs?: number) =>
  Story.emit(
    Provider.turnFailed(thread, {
      message: "You've hit your usage limit.",
      class: "usage_limit",
      code: "provider_failed",
      ...(resetInMs === undefined ? {} : { resetInMs }),
    }),
  );
/** The thread's session ends when its next turn runs elsewhere. */
const leaves = (thread: ThreadId) => [
  Story.call(Provider.unloadThread, { threadId: thread }),
  Story.succeed(Provider.unloadThread),
];

describe("Spec: a standing role falls back to another model (AI-930)", () => {
  it.effect("moves a stopped release manager with what waits for it, and runs that once", () =>
    withRole(
      "rf-stopped",
      {},
      ({ thread, story, reads, look, pass, runsOn, resumes, status, card }) =>
        story(
          Story.runningTurn(thread, "release what is green"),
          Story.when(
            Thread.queue(thread, "PR #1 is green", { createdBy: "agent", creationSource: "mcp" }),
            Thread.queue(thread, "PR #2 is green", { createdBy: "agent", creationSource: "mcp" }),
          ),
          look,
          reads(SOL, { until: START + 5 * HOUR }),
          stops(thread, 5 * HOUR),
          resumes,
          look,
          runsOn(OPUS),
          leaves(thread),
          Story.turnStarts(
            thread,
            /Continue where you left off\. You were switched to Opus 5\.6, high because GPT-6\.2 Sol is used up until 2:00 PM PT\. Check release_queue and t3_owed and carry on with the releases\.$/,
            { model: OPUS.model },
          ),
          card((state) => assert.isNull(state?.requestId ?? null)),
          status((fallback) =>
            assert.deepEqual(fallback, {
              model: OPUS,
              own: SOL,
              reason: "used-up",
              until: "2027-01-04T22:00:00.000Z",
            }),
          ),
          Story.emit(Provider.turnCompleted(thread)),
          Story.turnStarts(thread, /PR #1 is green[^]*PR #2 is green$/, { model: OPUS.model }),
          Story.emit(Provider.turnCompleted(thread)),
          Story.runs(thread, ["failed", "cancelled", "completed", "completed"]),
          pass(3),
          runsOn(OPUS),

          // Its own model is back: the next turn runs there, and nothing of the old one runs again.
          Story.advance("5 hours"),
          reads(SOL, "free"),
          resumes,
          look,
          resumes,
          runsOn(SOL),
          status((fallback) => assert.isNull(fallback)),
          Story.runs(thread, ["failed", "cancelled", "completed", "completed"]),
        ),
    ),
  );

  it.effect.each([
    { own: SOL, next: OPUS },
    { own: NEON, next: OPUS },
    { own: OPUS, next: NEON },
  ])(
    "moves an idle role off $own.model, and its next check-in runs on $next.model",
    ({ own, next }) =>
      withRole(
        `rf-idle-${own.instanceId}`,
        { kind: "sentry-watch", config: { model: own }, on: own },
        ({ thread, story, reads, look, pass, runsOn }) =>
          story(
            Story.runningTurn(thread, "read your notebook"),
            Story.emit(Provider.turnCompleted(thread)),
            look,
            reads(own, { until: START + 3 * HOUR }),
            pass(1),
            leaves(thread),
            pass(1),
            runsOn(next, own),
            Story.runs(thread, ["completed"]),

            Story.when(
              Thread.send(thread, "Scheduled check-in", {
                creationSource: "server",
                scheduledTaskId: ScheduledTaskId.make("task:check-in"),
              }),
            ),
            Story.turnStarts(thread, /Scheduled check-in$/, { model: next.model }),
            // It works until after its own model is back, and only then goes home.
            reads(own, "free"),
            pass(1),
            runsOn(next, own),
            Story.emit(Provider.turnCompleted(thread)),
            pass(1),
            leaves(thread),
            runsOn(own, own),
            Story.runs(thread, ["completed", "completed"]),
          ),
      ),
  );

  it.effect("keeps a model picked by hand as the role's own, from the first look on", () => {
    const LOW = selection("codex", SOL.model, "reasoningEffort", "low");
    return withRole("rf-picked", { on: NEON }, ({ thread, story, reads, look, pass, runsOn }) =>
      story(
        Story.when(Thread.create(thread)),
        reads(SOL, { until: null }),
        look,
        runsOn(NEON, NEON),

        reads(NEON, { until: START + 3 * HOUR }),
        pass(1),
        runsOn(OPUS, NEON),
        reads(NEON, "free"),
        reads(SOL, "free"),
        pass(1),
        runsOn(NEON, NEON),

        Story.when(Thread.setModel(thread, LOW)),
        pass(2),
        runsOn(LOW, LOW),
      ),
    );
  });

  it.effect.each([
    { saved: OPUS, told: /switched to Opus 5\.6, high because GPT-6\.2 Sol hit its usage limit\./ },
    { saved: SOL, told: /switched to GPT-6\.2 Sol, high because it can run again\./ },
  ])("leaves a stopped role where the user moved it until $saved.model is saved", (next) =>
    withRole("rf-stopped-picked", {}, ({ thread, story, reads, look, pass, runsOn, saves }) =>
      story(
        Story.runningTurn(thread, "release what is green"),
        look,
        reads(SOL, { until: START + 5 * HOUR }),
        stops(thread, 5 * HOUR),
        Story.when(Thread.setModel(thread, NEON)),
        leaves(thread),
        pass(2),
        runsOn(NEON, NEON),
        Story.runs(thread, ["failed"]),
        // Neon did not stop it.
        reads(next.saved, "free"),
        Story.advance("1 second"),
        saves({ model: next.saved }),
        Story.turnStarts(thread, next.told, { model: next.saved.model }),
      ),
    ),
  );

  it.effect("does not take the model of a wake that is right only now for a pick (AI-889)", () =>
    withRole("rf-wake", {}, (world) => {
      const { thread, story, reads, look, pass, runsOn, schedules, movedBecause } = world;
      const taskId = ScheduledTaskId.make("task:reboot");
      const wake = (nextRunAt: string | null) =>
        schedules({
          id: taskId,
          enabled: true,
          threadId: thread,
          schedule: { type: "once", runAt: "2027-01-04T17:00:00.000Z", onlyAtThisTime: true },
          nextRunAt,
        } as Partial<ScheduledTask>);
      return story(
        Story.runningTurn(thread, "release what is green"),
        Story.emit(Provider.turnCompleted(thread)),
        look,
        reads(SOL, { until: START + 3 * HOUR }),
        reads(OPUS, { until: START + 3 * HOUR }),
        wake("2027-01-04T17:00:30.000Z"),
        // T3 itself looks for a model for the wake.
        pass(1),
        runsOn(SOL),
        Story.when(
          Thread.send(
            thread,
            "Reboot now.\n\n(Right only at 9:00 AM PT. If it is past 9:10 AM PT when you read this, do not do it: ask the user first. GPT-6.2 Sol is used up, so this thread now runs on Neon 4. The step is not done yet: do it once.)",
            {
              creationSource: "server",
              scheduledTaskId: taskId,
              modelSelection: NEON,
            },
          ),
        ),
        leaves(thread),
        Story.turnStarts(thread, /Reboot now/, { model: NEON.model }),
        pass(1),
        Story.emit(Provider.turnCompleted(thread)),
        wake(null),
        pass(1),
        runsOn(NEON),
        reads(OPUS, "free"),
        pass(1),
        runsOn(OPUS),
        movedBecause("the first in its list that has room"),
        reads(OPUS, { until: null }),
        pass(1),
        runsOn(NEON),
        movedBecause("Opus 5.6 is used up"),
        reads(SOL, "free"),
        pass(1),
        runsOn(SOL),
        movedBecause("its own model has room"),
      );
    }),
  );

  it.effect.each([
    { list: undefined, next: OPUS },
    { list: null, next: OPUS },
    { list: [], next: SOL },
    // Its own model and one T3 does not know are passed over.
    {
      list: [SOL.model, "gpt-1", NEON.model].map((model) => ({ model, effort: "low" })),
      next: selection("antigravity", NEON.model, "thought_level", "low"),
    },
  ])("uses the All roles list without one of its own: $list", ({ list, next }) =>
    withRole(
      "rf-lists",
      { config: list === undefined ? {} : { fallbacks: list } },
      ({ thread, story, reads, look, runsOn }) =>
        story(Story.when(Thread.create(thread)), reads(SOL, { until: null }), look, runsOn(next)),
    ),
  );

  it.effect("does not take a model for used up because its quota can't be read", () =>
    withRole("rf-unknown", {}, ({ thread, story, reads, look, pass, runsOn }) =>
      story(
        Story.when(Thread.create(thread)),
        reads(SOL, "unknown"),
        look,
        runsOn(SOL),
        reads(SOL, { until: START + 3 * HOUR }),
        reads(OPUS, { until: START + 3 * HOUR }),
        reads(NEON, "unknown"),
        pass(1),
        runsOn(NEON),
        // A reading that fails does not bring it back to a model that was used up a minute ago.
        reads(SOL, "unknown"),
        pass(1),
        runsOn(NEON),
      ),
    ),
  );

  it.effect("changes nothing while no model has room, and closes the card once one has", () =>
    withRole("rf-card", {}, ({ thread, story, reads, look, pass, runsOn, card, setCard }) =>
      story(
        Story.runningTurn(thread, "release what is green"),
        look,
        ...[SOL, OPUS, NEON].map((model) => reads(model, { until: START + 5 * HOUR })),
        stops(thread, 5 * HOUR),
        pass(3),
        runsOn(SOL),
        setCard({
          requestId: `t4:rm-blocked:v2:${thread}:${START}`,
          openedAt: START,
          notes: ["hold #7"],
        }),
        pass(1),
        runsOn(SOL),
        card((state) => assert.isNotNull(state!.requestId)),

        reads(NEON, "free"),
        pass(1),
        runsOn(NEON),
        Story.turnStarts(
          thread,
          /switched to Neon 4, high [^]*The user wrote this while you were stopped:\n\nhold #7$/,
          { model: NEON.model },
        ),
        card((state) => {
          assert.isNull(state!.requestId);
          assert.isEmpty(state!.notes);
        }),
      ),
    ),
  );

  it.effect.each([
    { what: "Wait", card: { acknowledgedAt: START, ackUntil: START + HOUR } },
    {
      what: "a switch for later",
      card: {
        acknowledgedAt: START,
        ackUntil: START + HOUR,
        timed: { at: START + HOUR, selection: NEON },
      },
    },
  ])("leaves a release manager alone for which the user chose $what", ({ card: answered }) =>
    withRole("rf-left", {}, ({ thread, story, reads, look, pass, runsOn, card, setCard }) =>
      story(
        Story.runningTurn(thread, "release what is green"),
        look,
        setCard(answered),
        reads(SOL, { until: START + 5 * HOUR }),
        stops(thread, 5 * HOUR),
        pass(3),
        runsOn(SOL),
        Story.runs(thread, ["failed"]),
        card((state) => assert.equal(state!.ackUntil, answered.ackUntil)),
      ),
    ),
  );

  it.effect(
    "waits for a turn, its question and its background command, not for a card or a PR",
    () =>
      withRole("rf-busy", {}, ({ thread, story, reads, look, pass, runsOn }) =>
        story(
          Story.runningTurn(thread, "release what is green"),
          reads(SOL, { until: START + 5 * HOUR }),
          look,
          runsOn(SOL),
          Story.emit(Provider.userInputRequest(thread, { id: "live" })),
          pass(1),
          runsOn(SOL),
          Story.when(Thread.respond(thread, "live", { answers: { answer: "yes" } })),
          Story.call(Provider.respondToRuntimeRequest, { threadId: thread }),
          Story.succeed(Provider.respondToRuntimeRequest),
          Story.emit(Provider.backgroundTasks(thread, [{ taskId: "build", kind: "command" }])),
          Story.emit(
            Provider.userInputRequest(thread, {
              id: "card",
              responseMode: "message",
              question: "Merge on red?",
            }),
          ),
          Story.when(Thread.watchPr(thread, 12)),
          Story.emit(Provider.turnCompleted(thread)),
          pass(1),
          runsOn(SOL),
          Story.emit(Provider.backgroundTasks(thread, [])),
          pass(1),
          // Its idle session closes, and the switch closes it again.
          leaves(thread),
          leaves(thread),
          runsOn(OPUS),
          Story.shell(thread, (shell) => assert.equal(shell.pendingRuntimeRequest?.id, "card")),
        ),
      ),
  );

  it.effect("leaves a role to T3's move to another account of the same model", () =>
    withRole("rf-account", {}, ({ thread, story, look, pass, runsOn, resumes }) =>
      story(
        Story.runningTurn(thread, "release what is green"),
        look,
        stops(thread, MINUTE),
        resumes,
        pass(1),
        runsOn(SOL),
        resumes,
        Story.turnStarts(thread, "Continue where you left off.", { model: SOL.model }),
        pass(6),
        Story.emit(Provider.turnCompleted(thread)),
        pass(1),
        runsOn(SOL),
        Story.runs(thread, ["failed", "completed"]),
      ),
    ),
  );

  it.effect("does not bounce back to a model that stopped it although it reads as free", () =>
    withRole("rf-bounce", {}, ({ thread, story, look, pass, runsOn }) =>
      story(
        Story.runningTurn(thread, "release what is green"),
        look,
        stops(thread),
        pass(4),
        runsOn(SOL),
        pass(1),
        runsOn(OPUS),
        Story.turnStarts(thread, /because GPT-6\.2 Sol is used up\. Check/, { model: OPUS.model }),
        Story.emit(Provider.turnCompleted(thread)),
        pass(58),
        runsOn(OPUS),
        pass(2),
        runsOn(SOL),
        Story.runs(thread, ["failed", "completed"]),
      ),
    ),
  );

  it.effect("waits for a reset that is less than 15 minutes away", () =>
    withRole("rf-soon", {}, ({ thread, story, reads, look, pass, runsOn }) =>
      story(
        Story.runningTurn(thread, "release what is green"),
        Story.emit(Provider.turnCompleted(thread)),
        reads(SOL, { until: START + 14 * MINUTE }),
        look,
        runsOn(SOL),
        reads(SOL, { until: START + 20 * MINUTE }),
        pass(1),
        leaves(thread),
        runsOn(OPUS),
      ),
    ),
  );

  it.effect("moves a role off a provider that is turned off and lists no models", () =>
    withRole("rf-off", {}, ({ thread, story, reads, look, pass, runsOn, status }) =>
      story(
        Story.runningTurn(thread, "release what is green"),
        Story.emit(Provider.turnCompleted(thread)),
        look,
        reads(SOL, "off"),
        pass(1),
        leaves(thread),
        runsOn(OPUS),
        status((fallback) =>
          assert.deepEqual(fallback, { model: OPUS, own: SOL, reason: "off", until: null }),
        ),
        reads(SOL, "free"),
        pass(1),
        runsOn(SOL),
      ),
    ),
  );

  it.effect(
    "stays on its own model until T3 has checked it, and leaves it when it is missing",
    () =>
      withRole("rf-unchecked", {}, ({ thread, story, reads, look, pass, runsOn }) =>
        story(
          Story.when(Thread.create(thread)),
          reads(SOL, "unchecked"),
          look,
          runsOn(SOL),
          reads(SOL, "free"),
          pass(1),
          runsOn(SOL),
          reads(SOL, "missing"),
          pass(1),
          runsOn(OPUS),
        ),
      ),
  );

  it.effect.each([
    { on: OPUS, list: [OPUS, NEON] },
    { on: NEON, list: [NEON, OPUS] },
  ])("stays on its fallback $on.model through a restart", ({ on, list }) =>
    withRole(
      `rf-restart-${on.instanceId}`,
      { config: { fallbacks: list.map(({ model }) => ({ model, effort: "high" })) } },
      ({ thread, story, reads, look, pass, runsOn, status }) => {
        const isAway = (reason: string, until: string | null) =>
          status((fallback) => assert.deepEqual(fallback, { model: on, own: SOL, reason, until }));
        return story(
          Story.when(Thread.create(thread)),
          reads(SOL, "signed-out"),
          look,
          runsOn(on),
          // One provider is checked before the other, in either order.
          reads(SOL, "unchecked"),
          pass(1),
          runsOn(on),
          reads(on, "unchecked"),
          pass(1),
          runsOn(on),
          isAway("off", null),
          reads(SOL, "signed-out"),
          pass(1),
          runsOn(on),

          // What was used up before the restart still is when its quota can't be read after it.
          reads(on, "free"),
          reads(SOL, { until: START + 5 * HOUR }),
          pass(1),
          ...[SOL, on].map((model) => reads(model, "unchecked")),
          pass(1),
          reads(SOL, "unknown"),
          reads(on, "free"),
          pass(1),
          runsOn(on),
          isAway("used-up", "2027-01-04T22:00:00.000Z"),
        );
      },
    ),
  );

  it.effect("waits for the check of a fallback before it leaves a used-up model", () =>
    withRole("rf-unchecked-fallback", {}, ({ thread, story, reads, look, pass, runsOn }) =>
      story(
        Story.when(Thread.create(thread)),
        reads(SOL, { until: START + 5 * HOUR }),
        reads(OPUS, "unchecked"),
        look,
        runsOn(SOL),
        reads(OPUS, "free"),
        pass(1),
        runsOn(OPUS),
      ),
    ),
  );

  it.effect("moves the thread of a role that was saved with another model", () =>
    withRole("rf-saved", {}, ({ thread, story, reads, pass, runsOn, saves }) =>
      story(
        Story.runningTurn(thread, "release what is green"),
        // The first look comes with the save: what the thread runs on is no pick then.
        saves({ model: OPUS }),
        runsOn(SOL, OPUS),
        Story.emit(Provider.turnCompleted(thread)),
        pass(1),
        leaves(thread),
        runsOn(OPUS, OPUS),

        Story.advance("1 second"),
        saves({ model: NEON }),
        runsOn(NEON, NEON),
        reads(NEON, { until: null }),
        pass(1),
        runsOn(OPUS, NEON),
        Story.advance("1 second"),
        saves({ model: SOL }),
        runsOn(SOL, SOL),
        Story.runs(thread, ["completed"]),
      ),
    ),
  );

  it.effect("tells a moved role to go on at a later look when the message got lost", () =>
    withRole("rf-lost", {}, ({ thread, story, reads, look, pass, runsOn, messagesFail }) =>
      story(
        Story.runningTurn(thread, "release what is green"),
        look,
        reads(SOL, { until: START + 5 * HOUR }),
        stops(thread, 5 * HOUR),
        messagesFail(true),
        look,
        leaves(thread),
        runsOn(OPUS),
        pass(2),
        Story.runs(thread, ["failed"]),
        messagesFail(false),
        pass(1),
        Story.turnStarts(thread, /because GPT-6\.2 Sol is used up until 2:00 PM PT\./, {
          model: OPUS.model,
        }),
        pass(2),
        Story.emit(Provider.turnCompleted(thread)),
        pass(2),
        Story.runs(thread, ["failed", "completed"]),
      ),
    ),
  );

  it.effect.each([
    { what: "used up", reading: { until: START + 5 * HOUR }, class: "usage_limit" },
    { what: "off", reading: "off", class: "provider_error" },
  ] as const)("does not tell a role it left a model that was $what when it is back on it", (stop) =>
    withRole("rf-lost-back", {}, ({ thread, story, reads, look, pass, runsOn, messagesFail }) =>
      story(
        Story.runningTurn(thread, "release what is green"),
        look,
        reads(SOL, stop.reading),
        messagesFail(true),
        Story.emit(
          Provider.turnFailed(thread, {
            message: "No.",
            class: stop.class,
            code: "provider_failed",
          }),
        ),
        pass(1),
        leaves(thread),
        runsOn(OPUS),
        reads(SOL, "free"),
        messagesFail(false),
        pass(1),
        runsOn(SOL),
        Story.turnStarts(thread, /switched to GPT-6\.2 Sol, high because it can run again\./, {
          model: SOL.model,
        }),
      ),
    ),
  );
});
