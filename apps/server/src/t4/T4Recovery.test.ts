import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  CommandId,
  EventId,
  MessageId,
  type OrchestrationV2ThreadShell,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  RunId,
  ThreadId,
} from "@t3tools/contracts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as Queue from "effect/Queue";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";

import { liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";
import { CodexProviderCapabilitiesV2 } from "../orchestration-v2/Adapters/CodexAdapterV2.ts";
import * as EffectOutbox from "../orchestration-v2/EffectOutbox.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as Registry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as Harness from "../orchestration-v2/testkit/ProviderReplayHarness.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as Receipts from "../persistence/OrchestrationCommandReceipts.ts";
import * as Sqlite from "../persistence/Sqlite.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import { isScopeRefusal, recovery, ReleaseVerifier } from "./T4Completion.ts";
import * as T4Config from "./T4Config.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4Settle from "./T4Settle.ts";
import { selectRecoveries, sweep } from "./T4Recovery.ts";
import * as T4Sql from "./T4Sql.ts";
import * as T4Store from "./T4Store.ts";

const instanceId = ProviderInstanceId.make("codex");
const adapter = {
  instanceId,
  driver: ProviderDriverKind.make("codex"),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilitiesV2),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
  openSession: () => Effect.die("Provider must stay offline"),
} as ProviderAdapter.ProviderAdapterV2["Service"];

const database = Sqlite.layerMemory;
const fixture = Layer.mergeAll(
  Receipts.layer.pipe(Layer.provideMerge(database)),
  T4Store.layer.pipe(Layer.provide(T4Sql.layerMemory)),
  Layer.succeed(T4Config.T4ServerConfig, T4Config.defaultT4ServerConfig),
).pipe(Layer.provideMerge(Layer.mergeAll(NodeCrypto.layer, NodeServices.layer)));

const app = Layer.mergeAll(
  fixture,
  Harness.layerWithRegistry({ name: "owner-recovery" }, Registry.layerFromAdapters([adapter]), {
    databaseLayer: database,
    runEffectWorker: false,
    recoverOnStartup: false,
  }),
);

const bind = (
  methods: Pick<
    ThreadManagement.ThreadManagementService["Service"],
    "dispatch" | "getShellSnapshot"
  >,
) =>
  T4Ledger.layer.pipe(
    Layer.provideMerge(Layer.mock(ThreadManagement.ThreadManagementService)(methods)),
  );

const ask = (fromThreadId: string, toThreadId: string) => ({
  kind: "handoff" as const,
  fromThreadId,
  toThreadId,
  projectId: "p",
  fromTitle: "private-title",
  summary: "private-summary",
});

const open = (revision: string) => JSON.stringify({ version: 1, reason: "verification", revision });

const createThread = (threadId: ThreadId) =>
  ({
    type: "thread.create",
    commandId: CommandId.make("create-" + threadId),
    threadId,
    projectId: ProjectId.make("p"),
    title: "private-title",
    modelSelection: { instanceId, model: "gpt-5.1-codex" },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    createdBy: "user",
    creationSource: "web",
  }) as const;

it.effect("breaks an idle PM cycle once through the scheduler and real command store", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const store = yield* T4Store.T4Store;
    const pm = ThreadId.make("pm");
    const child = ThreadId.make("child");
    const solo = ThreadId.make("solo");
    const busy = ThreadId.make("busy");
    for (const threadId of [pm, child, solo, busy]) {
      yield* orchestrator.dispatch(createThread(threadId));
    }
    yield* store.setThreadRole(pm, "pm");
    yield* store.recordHandoff({ ...ask(pm, child), kind: "spawn" });
    yield* store.recordHandoff(ask(child, pm));
    yield* TestClock.adjust("595 seconds");
    const sent = () => orchestrator.getThreadRecords(pm, ["messages", "runs"]);
    let dispatches = 0;
    const layer = bind({
      getShellSnapshot: orchestrator.getShellSnapshot,
      dispatch: (command) =>
        Effect.gen(function* () {
          dispatches++;
          if (dispatches === 1)
            yield* store.setKeepOpen(child, { at: "now", by: "user" }).pipe(Effect.orDie);
          if (command.type === "message.dispatch" && command.threadId === solo)
            yield* orchestrator.dispatch({
              type: "thread.settle",
              commandId: CommandId.make("settle-solo"),
              threadId: solo,
            });
          if (command.type === "message.dispatch" && command.threadId === busy)
            yield* orchestrator.dispatch({
              type: "message.dispatch",
              commandId: CommandId.make("user-command"),
              messageId: MessageId.make("user-message"),
              threadId: busy,
              createdBy: "user",
              creationSource: "web",
              dispatchMode: { type: "start_immediately" },
              text: "resume",
              attachments: [],
            });
          return yield* orchestrator.dispatch(command);
        }),
    });
    yield* Effect.gen(function* () {
      const ticks = yield* Queue.unbounded<void>();
      const scheduler = yield* Scheduler.Scheduler;
      yield* scheduler.register(
        "recovery",
        sweep.pipe(Effect.ensuring(Queue.offer(ticks, undefined))),
      );
      yield* Queue.take(ticks);
      assert.equal(dispatches, 0);
      yield* TestClock.adjust("5 seconds");
      yield* Queue.take(ticks);
      assert.equal(dispatches, 1);
      assert.lengthOf((yield* sent()).messages, 0);
      yield* store.setKeepOpen(child, null);
      yield* TestClock.adjust("5 seconds");
      yield* Queue.take(ticks);
    }).pipe(Effect.provide(Layer.merge(layer, Scheduler.layer)));
    const { messages, runs } = yield* sent();
    assert.lengthOf(messages, 1);
    assert.lengthOf(runs, 1);
    assert.equal(messages[0]!.createdBy, "system");
    assert.include(messages[0]!.text, "t3_owed");
    assert.notInclude(messages[0]!.text, "private");
    assert.lengthOf((yield* orchestrator.getThreadRecords(child, ["messages"])).messages, 0);
    assert.lengthOf(yield* store.openHandoffs(), 2);
    yield* sweep.pipe(Effect.provide(layer));
    assert.equal(dispatches, 2);
    yield* store.setMeta("completion-open:solo", open("solo"));
    yield* sweep.pipe(Effect.provide(layer));
    assert.equal(dispatches, 3);
    const retired = yield* orchestrator.getThreadRecords(solo, ["messages", "runs"]);
    assert.equal(retired.thread.settledOverride, "settled");
    assert.isEmpty(retired.messages);
    assert.isEmpty(retired.runs);
    yield* store.setMeta("completion-open:busy", open("busy"));
    yield* sweep.pipe(Effect.provide(layer));
    assert.equal(dispatches, 4);
    const active = yield* orchestrator.getThreadRecords(busy, ["messages", "runs"]);
    assert.deepEqual(
      active.messages.map((item) => item.createdBy),
      ["user"],
    );
    assert.deepEqual(
      active.runs.map((run) => run.status),
      ["starting"],
    );
  }).pipe(Effect.provide(app)),
);

it.effect("ignores positively retired peers when recovering a separate live obligation", () =>
  Effect.gen(function* () {
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const store = yield* T4Store.T4Store;
    const pm = ThreadId.make("pm");
    const child = ThreadId.make("child");
    const archived = ThreadId.make("archived");
    const settled = ThreadId.make("settled");
    for (const id of [pm, child, archived, settled]) yield* orchestrator.dispatch(createThread(id));
    yield* store.recordHandoff(ask(pm, child));
    yield* store.recordHandoff(ask(pm, archived));
    yield* store.recordHandoff(ask(settled, pm));
    yield* orchestrator.dispatch({
      type: "thread.archive",
      commandId: CommandId.make("archive"),
      threadId: archived,
    });
    yield* orchestrator.dispatch({
      type: "thread.settle",
      commandId: CommandId.make("settle"),
      threadId: settled,
    });
    yield* TestClock.adjust("11 minutes");
    yield* sweep.pipe(Effect.provide(bind(orchestrator)));
    const messages = (yield* orchestrator.getThreadRecords(child, ["messages"])).messages;
    assert.lengthOf(messages, 1);
    assert.equal(messages[0]!.createdBy, "system");
  }).pipe(Effect.provide(app)),
);

it.effect.each(["completed", "cancelled", "snoozed"] as const)(
  "leaves a thread %s between selection and commit unchanged",
  (event) =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const sink = yield* EventSink.EventSinkV2;
      const receipts = yield* Receipts.OrchestrationCommandReceiptRepository;
      const store = yield* T4Store.T4Store;
      const threadId = ThreadId.make("race");
      yield* orchestrator.dispatch(createThread(threadId));
      yield* store.setMeta("completion-open:" + threadId, open("race"));
      yield* TestClock.adjust("11 minutes");
      const attempts: CommandId[] = [];
      const layer = bind({
        getShellSnapshot: orchestrator.getShellSnapshot,
        dispatch: (command) =>
          Effect.gen(function* () {
            attempts.push(command.commandId);
            const now = yield* DateTime.now;
            if (event === "snoozed") {
              yield* orchestrator.dispatch({
                type: "thread.snooze",
                commandId: CommandId.make("snooze"),
                threadId,
                snoozedUntil: DateTime.formatIso(DateTime.add(now, { hours: 1 })),
              });
            } else {
              yield* orchestrator.dispatch({
                type: "message.dispatch",
                commandId: CommandId.make("resume"),
                messageId: MessageId.make("user-resume"),
                threadId,
                createdBy: "user",
                creationSource: "web",
                dispatchMode: { type: "start_immediately" },
                text: "resume",
                attachments: [],
              });
              const run = (yield* orchestrator.getThreadRecords(threadId, ["runs"])).runs[0]!;
              yield* sink
                .write({
                  events: [
                    {
                      id: EventId.make("run-ended"),
                      type: "run.updated",
                      threadId,
                      runId: run.id,
                      occurredAt: now,
                      payload: { ...run, status: event, completedAt: now },
                    },
                  ],
                })
                .pipe(Effect.orDie);
            }
            return yield* orchestrator.dispatch(command);
          }),
      });
      yield* sweep.pipe(Effect.provide(layer));
      yield* sweep.pipe(Effect.provide(layer));
      assert.lengthOf(attempts, 1);
      assert.equal((yield* receipts.getByCommandId({ commandId: attempts[0]! }))._tag, "None");
      const after = yield* orchestrator.getThreadRecords(threadId, ["messages", "runs"]);
      assert.deepEqual(
        after.messages.map((item) => item.createdBy),
        event === "snoozed" ? [] : ["user"],
      );
      assert.deepEqual(
        after.runs.map((run) => run.status),
        event === "snoozed" ? [] : [event],
      );
      if (event === "snoozed") assert.isNotNull(after.thread.snoozedUntil);
    }).pipe(Effect.provide(app)),
);

const idle = (id: string): OrchestrationV2ThreadShell => ({
  ...liveThreadShell(ThreadId.make(id), { activeRunId: null }),
  status: "completed",
  latestRunCompletedAt: DateTime.makeUnsafe(0),
});

type Methods = ThreadManagement.ThreadManagementService["Service"];
function shells(threads: ReadonlyArray<OrchestrationV2ThreadShell>): Methods["getShellSnapshot"] {
  return (options) =>
    Effect.sync(() => ({
      schemaVersion: 2,
      snapshotSequence: 0,
      archivedThreads: [],
      threads: threads.filter(
        (t) =>
          options?.location === "active" &&
          options.threadIds?.includes(t.id) &&
          !t.archivedAt &&
          !t.deletedAt,
      ),
    }));
}

it.effect(
  "deduplicates overlapping scans and repeats only a new outcome after service restart",
  () =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      yield* store.setMeta("completion-open:solo", open("private-revision"));
      yield* TestClock.adjust("11 minutes");
      const commands: string[] = [];
      const restart = () =>
        sweep.pipe(
          Effect.provide(
            bind({
              getShellSnapshot: shells([idle("solo")]),
              dispatch: (command) =>
                Effect.sync(() => {
                  commands.push(command.commandId);
                  return { sequence: 1, storedEvents: [] };
                }),
            }),
          ),
        );
      yield* Effect.all([restart(), restart()], { concurrency: 2 });
      yield* TestClock.adjust("2 hours");
      yield* restart();
      assert.lengthOf(commands, 1);
      assert.notInclude(commands[0]!, "private");
      yield* store.setMeta("completion-open:solo", "");
      yield* restart();
      yield* store.setMeta(
        "completion-open:solo",
        JSON.stringify({ version: 1, reason: "scope", revision: "next" }),
      );
      yield* restart();
      assert.equal(new Set(commands).size, 2);
    }).pipe(Effect.provide(fixture)),
);

it("chooses a debtor inside the cycle, never an upstream PM or an incomplete path", () => {
  const threads = ["a", "b", "c", "d"].map((id) => ({ id, blocked: false, pm: id === "a" }));
  const handoffs = [
    ["a", "b"],
    ["b", "c"],
    ["c", "d"],
    ["d", "c"],
  ].map(([from, to]) => ({
    id: from!,
    fromThreadId: from!,
    toThreadId: to!,
  }));
  const first = selectRecoveries({ threads, handoffs });
  assert.lengthOf(first, 1);
  assert.equal(first[0]!.threadId, "c");
  assert.equal(first[0]!.reason, "cycle");
  assert.deepEqual(
    selectRecoveries({ threads: threads.toReversed(), handoffs: handoffs.toReversed() }),
    first,
  );
  assert.equal(
    selectRecoveries({ threads: threads.slice(2), handoffs: handoffs.slice(2) })[0]?.incident,
    first[0]!.incident,
  );
  assert.isEmpty(selectRecoveries({ threads: threads.slice(1), handoffs }));
  assert.isEmpty(selectRecoveries({ threads, handoffs: [] }));
});

it.effect("keeps coordinated work quiet while a separate assignment proceeds", () =>
  Effect.gen(function* () {
    const store = yield* T4Store.T4Store;
    const owners = ["pm", "child", "ci", "held", "rm", "requester", "debtor", "observer"].map(idle);
    yield* store.setReleaseManager("p", "rm");
    yield* store.setThreadRole("pm", "pm");
    yield* store.recordHandoff(ask("pm", "child"));
    yield* store.recordHandoff(ask("pm", "ci"));
    yield* store.recordHandoff(ask("child", "pm"));
    yield* store.recordHandoff(ask("held", "rm"));
    yield* store.setMeta("completion-open:held", open("still-held"));
    yield* store.recordHandoff(ask("requester", "debtor"));
    yield* store.setMeta("workflow-run-watches", '[{"threadId":"ci"}]');
    yield* TestClock.adjust("11 minutes");
    const sent: string[] = [];
    const run = sweep.pipe(
      Effect.provide(
        bind({
          getShellSnapshot: shells(owners),
          dispatch: (command) =>
            Effect.sync(() => {
              if (command.type === "message.dispatch") sent.push(command.threadId);
              return { sequence: 1, storedEvents: [] };
            }),
        }),
      ),
    );
    yield* run;
    assert.deepEqual(sent, ["debtor"]);
    yield* store.setMeta("workflow-run-watches", "[]");
    yield* store.setMeta("completion-open:child", "broken-private-marker");
    yield* store.settleHandoffs({ fromThreadId: "pm", toThreadId: "ci" });
    yield* store.setMeta("completion-open:observer", open("unrelated"));
    yield* run;
    yield* run;
    assert.deepEqual(sent, ["debtor", "observer"]);
    assert.equal(yield* store.meta("completion-open:child"), "broken-private-marker");
    yield* store.setMeta("completion-open:child", "");
    yield* run;
    yield* run;
    assert.deepEqual(sent, ["debtor", "observer", "pm"]);
    yield* store.recordHandoff(ask("observer", "requester"));
    yield* TestClock.adjust("12 minutes");
    yield* run;
    yield* run;
    assert.deepEqual(sent, ["debtor", "observer", "pm"]);
  }).pipe(Effect.provide(fixture)),
);

const post = Effect.fn("test.post")(function* (
  ordinal: number,
  text: string,
  status = "completed",
  threadId = "child",
  senderThreadId?: string,
) {
  const sql = yield* SqlClient.SqlClient;
  const id = "user-" + ordinal;
  const at = DateTime.formatIso(DateTime.makeUnsafe(ordinal * 1000));
  const item = {
    id,
    threadId,
    senderThreadId,
    messageId: id,
    type: "user_message",
    createdBy: "user",
    creationSource: "web",
    inputIntent: "steer",
    text,
    attachments: [],
    ordinal,
    status,
    runId: null,
    nodeId: null,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    parentItemId: null,
    title: null,
    driver: null,
    startedAt: at,
    completedAt: null,
    updatedAt: at,
  };
  yield* sql`INSERT OR REPLACE INTO orchestration_v2_projection_turn_items
        (turn_item_id,thread_id,ordinal,type,status,updated_at,payload_json)
        VALUES (${id},${threadId},${ordinal},'user_message',${status},${at},${JSON.stringify(item)})`;
});

function recorder(...ids: string[]) {
  const delivered: string[] = [];
  const restart = () =>
    sweep.pipe(
      Effect.provide(
        bind({
          getShellSnapshot: shells(ids.map(idle)),
          dispatch: (command) =>
            Effect.sync(() => {
              if (command.type === "message.dispatch") delivered.push(command.threadId);
              return { sequence: 1, storedEvents: [] };
            }),
        }),
      ),
    );
  return { delivered, restart };
}

const deferralCases = [
  "verification",
  "other work",
  "new work after a prior reminder",
  "new work before a closure retry",
] as const;

it.effect.each(deferralCases)("preserves %s when the original issue is deferred", (scenario) =>
  Effect.gen(function* () {
    const store = yield* T4Store.T4Store;
    const orchestrator = yield* Orchestrator.OrchestratorV2;
    const sql = yield* SqlClient.SqlClient;
    const threadId = ThreadId.make("child");
    yield* orchestrator.dispatch(createThread(threadId));
    const shell = (yield* orchestrator.getThreadShell(threadId))!;
    const identifier = "TEST-1";
    const linkedAt = DateTime.formatIso(yield* DateTime.now);
    yield* store.linkIssue({
      threadId,
      provider: "linear",
      identifier,
      linkedAt,
      title: null,
      url: null,
    });
    let attempts = 0;
    let late = post(1, "Defer TEST-1.");
    const layer = bind({
      getShellSnapshot: orchestrator.getShellSnapshot,
      dispatch: (command) =>
        Effect.gen(function* () {
          if (++attempts === 1)
            yield* late.pipe(Effect.provideService(SqlClient.SqlClient, sql), Effect.orDie);
          return yield* orchestrator.dispatch(command);
        }),
    });
    const issue = {
      identifier,
      completed: true,
      checked: 0,
      total: 1,
      openChildren: 0,
      revision: "3836a99c820e58976931925bf40954ae970375a7fb36668db8a5529af8d062c1",
      outcomes: ["ZJHD0g05Rzta4mYStwlrzg"],
    };
    const dependencies = Layer.mergeAll(
      layer,
      Layer.mock(T4Delivery.T4Delivery)({}),
      Layer.succeed(ReleaseVerifier, {
        supports: () => true,
        resolve: () => Effect.die("Unexpected verification"),
      }),
      Layer.mock(ProcessRunner.ProcessRunner)({
        run: () =>
          Effect.succeed({
            stdout: JSON.stringify({ version: 1, status: "ok", issues: [issue] }),
            stderr: "",
            code: ChildProcessSpawner.ExitCode(0),
            timedOut: false,
            stdoutTruncated: false,
            stdoutInvalidUtf8: false,
            stderrTruncated: false,
            stderrInvalidUtf8: false,
          }),
      }),
    );
    const guard = yield* T4Settle.T4Settle.pipe(
      Effect.provide(T4Settle.layer.pipe(Layer.provide(dependencies))),
    );
    assert.isTrue(isScopeRefusal(yield* guard.refusal(shell)));
    const scan = () => sweep.pipe(Effect.provide(Layer.fresh(layer)));
    yield* TestClock.adjust("11 minutes");
    const earlier = scenario === "new work after a prior reminder";
    if (earlier || scenario === "new work before a closure retry") {
      const { restart, delivered } = recorder(threadId);
      late = post(3, earlier ? "Pause this project." : "Stop this project.");
      if (earlier) yield* restart();
      yield* post(1, "Defer TEST-1.");
      yield* restart();
      const prior = Number(earlier);
      assert.lengthOf(delivered, prior);
      yield* post(2, "Also add support for UTF-8 text files and verify it.");
      yield* TestClock.adjust("11 minutes");
      yield* scan();
      assert.equal(attempts, 1);
      assert.isEmpty((yield* orchestrator.getThreadRecords(threadId, ["messages"])).messages);
      yield* post(4, "Thanks for the update!");
      yield* post(5, "What is the current status?");
      yield* TestClock.adjust("11 minutes");
      yield* restart();
      assert.lengthOf(delivered, prior);
      yield* post(6, "Resume this project.");
      yield* TestClock.adjust("11 minutes");
      yield* Effect.all([restart(), restart()], { concurrency: 2 });
      assert.lengthOf(delivered, prior + 1);
      assert.isTrue(isScopeRefusal(yield* guard.refusal(shell)));
      yield* post(7, "Thanks!");
      yield* TestClock.adjust("1 day");
      yield* restart();
      assert.lengthOf(delivered, prior + 1);
      return;
    }
    yield* scan();
    yield* scan();
    assert.equal(attempts, 1);
    if (scenario === "other work") {
      const { restart, delivered } = recorder(threadId);
      yield* post(2, "Thanks for the update!");
      yield* post(3, "What is the current status?");
      yield* restart();
      assert.isEmpty(delivered);
      const requests = ["Do the other work first.", "Add UTF-8 support and verify it."];
      for (const [i, text] of requests.entries()) {
        yield* post(i + 4, text);
        yield* TestClock.adjust("11 minutes");
        yield* restart();
        assert.lengthOf(delivered, i + 1);
        assert.isTrue(isScopeRefusal(yield* guard.refusal(shell)));
        yield* TestClock.adjust("1 day");
        yield* restart();
        assert.lengthOf(delivered, i + 1);
      }
      return;
    }
    const release = { projectId: shell.projectId, pr: 1, ownerThreadId: threadId };
    yield* store.updateRelease({ ...release, state: "merged" });
    assert.equal(yield* guard.refusal(shell), recovery.release);
    yield* scan();
    assert.isEmpty((yield* orchestrator.getThreadRecords(threadId, ["messages"])).messages);
    yield* store.updateRelease({ ...release, state: "shipped" });
    yield* TestClock.adjust("11 minutes");
    yield* scan();
    yield* scan();
    const result = yield* orchestrator.getThreadRecords(threadId, ["messages", "runs"]);
    assert.lengthOf(result.runs, 1);
    assert.lengthOf(result.messages, 1);
    assert.include(result.messages[0]!.text, "verification");
    assert.notInclude(result.messages[0]!.text, identifier);
  }).pipe(Effect.provide(app)),
);

it.effect(
  "recovers only the refused idle goal and checks its identity again under the dispatch lock",
  () =>
    Effect.gen(function* () {
      const orchestrator = yield* Orchestrator.OrchestratorV2;
      const sink = yield* EventSink.EventSinkV2;
      const store = yield* T4Store.T4Store;
      const receipts = yield* Receipts.OrchestrationCommandReceiptRepository;
      const threadId = ThreadId.make("native-goal");
      yield* orchestrator.dispatch(createThread(threadId));
      const objective = "private objective";
      const active = { objective, status: "active" } as const;
      let sequence = 0;
      const update = (goal: OrchestrationV2ThreadShell["goal"], id = "provider") =>
        Effect.gen(function* () {
          const now = yield* DateTime.now;
          yield* sink.write({
            events: [
              {
                id: EventId.make("native-" + ++sequence),
                type: "provider-thread.updated",
                threadId,
                occurredAt: now,
                payload: {
                  id: ProviderThreadId.make(id),
                  driver: adapter.driver,
                  providerInstanceId: instanceId,
                  providerSessionId: null,
                  appThreadId: threadId,
                  ownerNodeId: null,
                  nativeThreadRef: null,
                  nativeConversationHeadRef: null,
                  status: "idle",
                  firstRunOrdinal: 1,
                  lastRunOrdinal: 1,
                  handoffIds: [],
                  forkedFrom: null,
                  createdAt: now,
                  updatedAt: now,
                  goal,
                },
              },
            ],
          });
        }).pipe(Effect.orDie);
      let race = Effect.void;
      const attempts: CommandId[] = [];
      const layer = bind({
        getShellSnapshot: orchestrator.getShellSnapshot,
        dispatch: (command) =>
          Effect.gen(function* () {
            attempts.push(command.commandId);
            yield* race;
            return yield* orchestrator.dispatch(command);
          }),
      });
      const scan = () => sweep.pipe(Effect.provide(Layer.fresh(layer)));
      yield* update(active);
      yield* TestClock.adjust("11 minutes");
      yield* scan();
      assert.isEmpty(attempts);
      const shell = (yield* orchestrator.getThreadShell(threadId))!;
      assert.deepEqual(shell.goal, active);
      const dependencies = Layer.mergeAll(
        layer,
        Layer.mock(T4Delivery.T4Delivery)({}),
        Layer.mock(ProcessRunner.ProcessRunner)({}),
      );
      const guard = yield* T4Settle.T4Settle.pipe(
        Effect.provide(T4Settle.layer.pipe(Layer.provide(dependencies))),
      );
      assert.isFalse(yield* Effect.isSuccess(guard.request(shell)));
      const marker = (yield* store.meta("completion-open:" + threadId))!;
      assert.include(marker, '"only":true');
      assert.notInclude(marker, objective);
      const outbox = yield* EffectOutbox.EffectOutboxV2;
      const changes = [
        update({ ...active, status: "complete" }),
        update({ ...active, objective: "replacement" }),
        update(active, "different-provider"),
        update({ ...active, status: "paused", resumeOnWake: true }),
        update({ ...active, status: "blocked" }),
        update({ ...active, status: "budget_limited" }),
        update({ ...active, status: "usage_limited" }),
        update({ ...active, tokenBudget: 10, tokensUsed: 10 }),
        outbox
          .enqueue([
            {
              id: "effect:restart-continuation:native",
              commandId: CommandId.make("native-restart"),
              threadId,
              request: { type: "provider-runtime.continue", sourceRunId: RunId.make("native") },
            },
          ])
          .pipe(Effect.orDie),
      ];
      for (const change of changes) {
        yield* update(active);
        yield* TestClock.adjust("11 minutes");
        race = change;
        const before = attempts.length;
        yield* scan();
        assert.lengthOf(attempts, before + 1);
        yield* TestClock.adjust("11 minutes");
        yield* scan();
        assert.lengthOf(attempts, before + 1);
      }
      yield* outbox.cancelUnsettled({
        threadId,
        effectTypes: ["provider-runtime.continue"],
        reason: "fixture complete",
      });
      assert.equal((yield* receipts.getByCommandId({ commandId: attempts[0]! }))._tag, "None");
      assert.isEmpty((yield* orchestrator.getThreadRecords(threadId, ["messages"])).messages);
      race = Effect.void;
      yield* update(active);
      yield* post(1, "Pause this project.", "completed", threadId);
      yield* TestClock.adjust("11 minutes");
      yield* scan();
      yield* post(2, "Stop this project.", "completed", threadId);
      yield* scan();
      assert.lengthOf(attempts, changes.length);
      yield* post(3, "Resume this project.", "completed", threadId);
      yield* TestClock.adjust("11 minutes");
      yield* scan();
      yield* scan();
      assert.lengthOf(attempts, changes.length + 1);
      assert.equal(new Set(attempts).size, 1);
      const result = yield* orchestrator.getThreadRecords(threadId, ["messages", "runs"]);
      assert.lengthOf(result.messages, 1);
      assert.equal(result.messages[0]!.createdBy, "system");
      assert.notInclude(result.messages[0]!.text, objective);
      assert.lengthOf(result.runs, 1);
    }).pipe(Effect.provide(app)),
);

it.effect.each(["pm", "child", "unavailable", "late"] as const)(
  "honors a forked %s pause until a direct target resume, including after restart",
  (scenario) =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      const sql = yield* SqlClient.SqlClient;
      const targetThreadId = scenario === "pm" ? "pm" : "child";
      yield* store.linkIssue({
        threadId: "source",
        provider: "linear",
        identifier: "DEMO-1",
        title: null,
        url: null,
        linkedAt: DateTime.formatIso(DateTime.makeUnsafe(0)),
      });
      yield* post(1, "Pause this project.", "completed", "source");
      if (scenario === "unavailable")
        yield* sql`UPDATE orchestration_v2_projection_turn_items SET payload_json='not-json-private' WHERE thread_id='source'`;
      const transfer = store.transferLinearIssues({
        sourceThreadId: "source",
        targetThreadId,
        forkedAt: DateTime.formatIso(DateTime.makeUnsafe(2000)),
      });
      yield* store.recordHandoff(ask("pm", "child"));
      yield* TestClock.adjust("11 minutes");
      const { restart, delivered } = recorder("pm", "child");
      if (scenario === "late") {
        let reads = 0;
        const snapshot = shells([idle("pm"), idle("child")]);
        yield* sweep.pipe(
          Effect.provide(
            bind({
              getShellSnapshot: (options) =>
                Effect.gen(function* () {
                  if (++reads === 2) yield* transfer.pipe(Effect.orDie);
                  return yield* snapshot(options);
                }),
              dispatch: () =>
                Effect.sync(() => {
                  delivered.push("stale");
                  return { sequence: 1, storedEvents: [] };
                }),
            }),
          ),
        );
      } else yield* transfer;
      const inherited = yield* store.meta("completion-fork:" + targetThreadId);
      assert.include(inherited!, scenario === "unavailable" ? "unavailable" : "pause");
      assert.notInclude(inherited!, "Pause this project");
      yield* restart();
      yield* post(3, "Resume this project.", "completed", "source");
      yield* post(4, "Resume this project.", "completed", targetThreadId, "source");
      yield* post(5, "Thanks!", "completed", targetThreadId);
      yield* TestClock.adjust("1 day");
      yield* restart();
      assert.isEmpty(delivered);
      yield* post(6, "Resume this project.", "completed", targetThreadId);
      yield* restart();
      yield* restart();
      assert.deepEqual(delivered, ["child"]);
    }).pipe(Effect.provide(fixture)),
);

it.effect("isolates sibling CI only on independent assignments directly from one PM", () =>
  Effect.gen(function* () {
    const store = yield* T4Store.T4Store;
    yield* store.recordHandoff(ask("pm", "child"));
    yield* store.recordHandoff(ask("pm", "ci"));
    yield* store.setMeta("workflow-run-watches", '[{"threadId":"ci"}]');
    yield* TestClock.adjust("1 hour");
    const { restart, delivered } = recorder("pm", "child", "ci");
    yield* restart();
    assert.isEmpty(delivered, "unknown coordination");
    yield* store.setThreadRole("pm", "pm");
    yield* restart();
    yield* restart();
    assert.deepEqual(delivered, ["child"]);
    yield* store.recordHandoff(ask("child", "pm"));
    yield* TestClock.adjust("1 hour");
    yield* restart();
    assert.deepEqual(delivered, ["child"], "cycle waiting on CI");
    yield* store.setMeta("workflow-run-watches", "[]");
    yield* store.settleHandoffs({ fromThreadId: "pm", toThreadId: "ci" });
    yield* restart();
    assert.deepEqual(delivered, ["child", "pm"]);
  }).pipe(Effect.provide(fixture)),
);

it.effect("reports overflow once per hour while recovering unrelated assignments", () =>
  Effect.gen(function* () {
    const store = yield* T4Store.T4Store;
    const projectId = "4f9dedae-6916-41b7-97bc-88330eeffbeb";
    const handoffs: string[] = [];
    for (let i = 0; i < 256; i++) {
      const { id } = yield* store.recordHandoff({ ...ask("large", "private-" + i), projectId });
      handoffs.push(id);
    }
    yield* store.recordHandoff(ask("small", "child"));
    yield* TestClock.adjust("11 minutes");
    const { restart, delivered } = recorder("small", "child");
    const warnings: string[] = [];
    const logs = Logger.layer(
      [
        Logger.make((entry) => {
          if (entry.logLevel === "Warn") warnings.push(Logger.formatLogFmt.log(entry));
        }),
      ],
      { mergeWithExisting: false },
    );
    yield* restart().pipe(Effect.provide(logs));
    yield* restart().pipe(Effect.provide(logs));
    assert.deepEqual(delivered, ["child"]);
    assert.lengthOf(warnings, 1);
    assert.include(warnings[0]!, "256");
    assert.include(warnings[0]!, "t3_owed");
    assert.include(warnings[0]!, projectId);
    assert.isTrue(handoffs.some((id) => warnings[0]!.includes(id)));
    assert.notInclude(warnings[0]!, "private");
    yield* TestClock.adjust("1 hour");
    yield* restart().pipe(Effect.provide(logs));
    assert.lengthOf(warnings, 2);
    assert.deepEqual(delivered, ["child"]);
  }).pipe(Effect.provide(fixture)),
);

it.effect.each([64, 65, 200, 256, 257])(
  "passes consecutive senders of a held %i-thread chain in one scan",
  (size) =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      const ids = Array.from({ length: size }, (_, i) => "a-" + String(i).padStart(3, "0"));
      for (let i = 1; i < size; i++) yield* store.recordHandoff(ask(ids[i - 1]!, ids[i]!));
      yield* store.recordHandoff(ask("z", "neighbor"));
      const leaf = ids[Math.min(size, 256) - 1]!;
      yield* store.setKeepOpen(leaf, { at: "now", by: "user" });
      const { restart, delivered } = recorder(...ids, "z", "neighbor");
      yield* TestClock.adjust("11 minutes");
      yield* restart();
      assert.isEmpty(delivered);
      yield* TestClock.adjust("1 minute");
      yield* restart();
      assert.deepEqual(delivered, ["neighbor"]);
      if (size === 257) yield* store.settleHandoffs({ fromThreadId: leaf, toThreadId: ids[256]! });
      yield* restart();
      assert.deepEqual(delivered, ["neighbor"]);
      yield* store.setKeepOpen(leaf, null);
      for (let i = 0; i < 4; i++) yield* restart();
      assert.deepEqual(delivered, ["neighbor", leaf]);
    }).pipe(Effect.provide(fixture)),
);

it.effect.each([64, 65, 200, 256])(
  "checks every member of a %i-thread chain after selection and at dispatch",
  (size) =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      const ids = Array.from({ length: size }, (_, i) => "member-" + i);
      const leaf = ids[size - 1]!;
      for (let i = 1; i < size; i++) yield* store.recordHandoff(ask(ids[i - 1]!, ids[i]!));
      yield* store.setMeta("completion-open:other", open("independent"));
      yield* TestClock.adjust("11 minutes");
      const owners = [...ids, "other"].map(idle);
      const delivered: string[] = [];
      const attempts: string[] = [];
      let partial = true;
      let race = "none";
      const restart = () =>
        sweep.pipe(
          Effect.provide(
            bind({
              getShellSnapshot: (options) =>
                shells(owners.filter((t) => !partial || t.id !== leaf))(options),
              dispatch: (command) =>
                Effect.gen(function* () {
                  if (command.type !== "message.dispatch")
                    return yield* Effect.die("unexpected command");
                  attempts.push(command.threadId);
                  if (race === "partial") partial = true;
                  if (race === "hold")
                    yield* store.setKeepOpen(leaf, { at: "now", by: "user" }).pipe(Effect.orDie);
                  if (race === "watch")
                    yield* store
                      .setMeta("workflow-commit-watches", JSON.stringify([{ threadId: leaf }]))
                      .pipe(Effect.orDie);
                  const check = yield* Orchestrator.T4RecoveryCheck;
                  if (!check || !(yield* check.current))
                    return yield* new Orchestrator.OrchestratorDispatchError({
                      commandId: command.commandId,
                      commandType: command.type,
                      cause: "stale",
                    });
                  delivered.push(command.threadId);
                  return { sequence: 1, storedEvents: [] };
                }),
            }),
          ),
        );
      yield* restart();
      assert.deepEqual(attempts, ["other"]);
      for (race of ["partial", "watch", "hold"]) {
        partial = false;
        yield* restart();
        assert.deepEqual(delivered, ["other"]);
        yield* store.setMeta("workflow-commit-watches", "[]");
        yield* store.setKeepOpen(leaf, null);
      }
      race = "none";
      yield* restart();
      yield* TestClock.adjust("1 day");
      yield* restart();
      assert.deepEqual(attempts, ["other", leaf, leaf, leaf, leaf]);
      assert.deepEqual(delivered, ["other", leaf]);
    }).pipe(Effect.provide(fixture)),
);

it.effect.each(["unreadable", "truncated"] as const)(
  "isolates %s history from a second stranded family on the same page",
  (fault) =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      const sql = yield* SqlClient.SqlClient;
      yield* store.recordHandoff(ask("pm", "child"));
      yield* store.recordHandoff(ask("requester", "worker"));
      yield* post(1, "Pause this project.");
      if (fault === "unreadable") {
        yield* sql`UPDATE orchestration_v2_projection_turn_items SET payload_json = 'not-json-private'
        WHERE thread_id = 'child'`;
      } else {
        // Eight pages of substantive messages hide the original pause.
        for (let i = 2; i <= 129; i++) yield* post(i, "Review milestone " + i);
      }
      yield* TestClock.adjust("15 minutes");
      const { restart, delivered } = recorder("pm", "child", "requester", "worker");
      yield* restart();
      yield* TestClock.adjust("1 day");
      yield* restart();
      assert.deepEqual(delivered, ["worker"]);
      yield* sql`DELETE FROM orchestration_v2_projection_turn_items WHERE thread_id = 'child'`;
      yield* post(130, "Resume this project.");
      yield* restart();
      yield* restart();
      assert.deepEqual(delivered, ["worker", "child"]);
    }).pipe(Effect.provide(fixture)),
);

it.effect.each(["Thanks!", "Where are we at with this?", "Any updates?"])(
  "keeps a paused assignment quiet after %s and restart, then recovers once on resume",
  (followUp) =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      yield* store.recordHandoff(ask("pm", "child"));
      yield* post(1, "Pause this project.");
      yield* TestClock.adjust("11 minutes");
      const { delivered, restart } = recorder("pm", "child");
      yield* restart();
      assert.isEmpty(delivered);
      yield* post(2, followUp);
      yield* TestClock.adjust("1 hour");
      yield* restart();
      assert.isEmpty(delivered, followUp);
      yield* post(3, "Resume this project and implement the pending milestones.");
      yield* TestClock.adjust("11 minutes");
      yield* restart();
      yield* TestClock.adjust("1 day");
      yield* restart();
      assert.deepEqual(delivered, ["child"]);
    }).pipe(Effect.provide(fixture)),
);

it.effect("leaves stopped, active, held, externally waiting, released and dead peers alone", () =>
  Effect.gen(function* () {
    const store = yield* T4Store.T4Store;
    const sql = yield* SqlClient.SqlClient;
    const owners = [idle("pm"), idle("child")];
    yield* store.recordHandoff(ask("pm", "child"));
    yield* TestClock.adjust("15 minutes");
    let sends = 0;
    const run = sweep.pipe(
      Effect.provide(
        bind({
          getShellSnapshot: shells(owners),
          dispatch: () =>
            Effect.sync(() => {
              sends++;
              return { sequence: 1, storedEvents: [] };
            }),
        }),
      ),
    );
    const at = yield* DateTime.now;
    const holds: ReadonlyArray<Partial<OrchestrationV2ThreadShell>> = [
      { status: "running" },
      { status: "queued" },
      { status: "waiting" },
      { status: "preparing" },
      { status: "interrupted" },
      { status: "cancelled" },
      { status: "failed" },
      { latestRunStopRequested: true },
      { latestRunCompletedAt: at },
      { latestUserMessageAt: at },
      { snoozedUntil: DateTime.add(at, { minutes: 15 }) },
      { settledOverride: "settled" },
      { archivedAt: at },
      { deletedAt: at },
      { blockedOnThreadWait: true },
      { runningSubagentCount: 1 },
      { pendingRuntimeRequest: { kind: "user_input" } as never },
      { pendingRuntimeRequest: { kind: "command" } as never },
      { pullRequests: [{ number: 42, watch: {} } as never] },
      { pendingBackgroundTasks: [{ kind: "command" } as never] },
      { goal: { status: "paused", objective: "private" } },
      { delegatedFrom: {} as never },
      { worktreePath: "/missing/synthetic/recovery-worktree" },
    ];
    for (const hold of holds) {
      owners[1] = { ...idle("child"), ...hold };
      yield* run;
      assert.equal(sends, 0);
    }
    owners[1] = idle("child");
    owners[0] = { ...idle("pm"), settledOverride: "settled" };
    yield* run;
    owners[0] = idle("pm");
    for (const key of ["workflow-commit-watches", "reply-watches"]) {
      yield* store.setMeta(key, '[{"threadId":"pm"}]');
      yield* run;
      yield* store.setMeta(key, "[]");
    }
    yield* store.setSettleRequest("pm", "now");
    yield* run;
    yield* store.clearSettleRequest("pm");
    yield* store.addReleaseWaiter({ projectId: "p", pr: 4, threadId: "child" });
    yield* run;
    yield* store.removeReleaseWaiter({ projectId: "p", pr: 4, threadId: "child" });
    for (const state of ["queued", "merged", "staging", "held"] as const) {
      yield* store.updateRelease({ projectId: "p", pr: 42, state, ownerThreadId: "child" });
      yield* run;
    }
    yield* store.updateRelease({ projectId: "p", pr: 42, state: "shipped" });
    yield* sql`INSERT INTO scheduled_tasks(task_id,title,prompt,enabled,schedule_json,project_id,
        thread_id,workspace_strategy_json,model_selection_json,runtime_mode,interaction_mode,
        created_by,creation_source,created_at,updated_at,next_run_at,last_run_status,run_count)
      VALUES ('s','x','private',1,'{}','p','child','{}','{}','default','default','user','web','now','now','later','idle',0)`;
    yield* run;
    yield* sql`DELETE FROM scheduled_tasks WHERE task_id='s'`;
    yield* sql`INSERT INTO orchestration_v2_projection_runs
      (run_id,thread_id,ordinal,provider,status,requested_at,payload_json)
      VALUES ('held','pm',1,'codex','queued','now','{"queueHeld":true}')`;
    yield* run;
    yield* sql`DELETE FROM orchestration_v2_projection_runs WHERE run_id='held'`;
    yield* post(1, "Pause this project");
    yield* run;
    assert.equal(sends, 0, "user pause");
    yield* post(2, "What is the current status?");
    yield* run;
    assert.equal(sends, 0, "progress query after pause");
    for (let i = 3; i <= 10; i++) yield* post(i, "Status?");
    yield* run;
    assert.equal(sends, 0, "eight status questions after pause");
    yield* post(11, "Resume this project", "pending");
    yield* run;
    assert.equal(sends, 0, "unread steer");
    yield* post(11, "Resume this project");
    yield* run;
    assert.equal(sends, 1);
  }).pipe(Effect.provide(fixture)),
);

it.effect("cancels after claim on reassignment, completion or a late watch", () =>
  Effect.gen(function* () {
    const store = yield* T4Store.T4Store;
    const id = "completion-open:solo";
    yield* store.setMeta(id, open("milestone"));
    yield* store.recordHandoff(ask("pm", "a"));
    yield* TestClock.adjust("12 minutes");
    const owners = ["solo", "pm", "a", "b"].map(idle);
    const snapshot = shells(owners);
    const sent: string[] = [];
    const warnings: string[] = [];
    const logs = Logger.layer(
      [
        Logger.make((entry) => {
          if (entry.logLevel === "Warn") warnings.push(Logger.formatLogFmt.log(entry));
        }),
      ],
      { mergeWithExisting: false },
    );
    let reads = 0;
    const run = sweep.pipe(
      Effect.provide([
        logs,
        bind({
          getShellSnapshot: (options) =>
            Effect.gen(function* () {
              reads++;
              if (reads === 2) {
                yield* store.setMeta(id, "").pipe(Effect.orDie);
                yield* store
                  .settleHandoffs({ fromThreadId: "pm", toThreadId: "a" })
                  .pipe(Effect.orDie);
                yield* store.recordHandoff(ask("pm", "b")).pipe(Effect.orDie);
                yield* store.setMeta("reply-watches", '[{"threadId":"pm"}]').pipe(Effect.orDie);
              }
              return yield* snapshot(options);
            }),
          dispatch: (command) =>
            Effect.sync(() => {
              if (command.type === "message.dispatch") sent.push(command.threadId);
              return { sequence: 1, storedEvents: [] };
            }),
        }),
      ]),
    );
    yield* run;
    yield* TestClock.adjust("12 minutes");
    yield* run;
    assert.isEmpty(sent);
    for (const unavailable of [
      "not-json-private",
      "{}",
      "[{}]",
      '["private"]',
      '[{"threadId":" "}]',
    ]) {
      yield* store.setMeta("reply-watches", unavailable);
      yield* Effect.all([run, run], { concurrency: 2 });
      assert.equal(yield* store.meta("reply-watches"), unavailable);
      assert.isEmpty(sent);
    }
    assert.lengthOf(warnings, 1);
    assert.include(warnings[0]!, "reply-watches");
    assert.include(warnings[0]!, "Repair");
    assert.notInclude(warnings[0]!, "private");
    yield* store.setMeta("reply-watches", "[]");
    yield* run;
    assert.deepEqual(sent, ["b"]);
    yield* store.setMeta("workflow-commit-watches", "not-json-private");
    yield* run;
    assert.lengthOf(warnings, 2);
    assert.include(warnings[1]!, "workflow-commit-watches");
    assert.notInclude(warnings[1]!, "private");
    yield* store.setMeta("workflow-commit-watches", "[]");
    yield* run;
    assert.deepEqual(sent, ["b"]);
  }).pipe(Effect.provide(fixture)),
);

it.effect(
  "reconciles an accepted command after a lost response and caps failed retries across restarts",
  () =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      const receipts = yield* Receipts.OrchestrationCommandReceiptRepository;
      yield* store.setMeta("completion-open:accepted", open("one"));
      yield* store.setMeta("completion-open:failed", open("two"));
      yield* TestClock.adjust("11 minutes");
      const attempts: string[] = [];
      const restart = () =>
        sweep.pipe(
          Effect.provide(
            bind({
              getShellSnapshot: shells([idle("accepted"), idle("failed")]),
              dispatch: (command) =>
                Effect.gen(function* () {
                  if (command.type !== "message.dispatch")
                    return yield* Effect.die("unexpected command");
                  attempts.push(command.threadId);
                  if (command.threadId === "accepted") {
                    yield* receipts
                      .insertIfAbsent({
                        commandId: command.commandId,
                        aggregateId: command.threadId,
                        aggregateKind: "thread",
                        commandType: command.type,
                        status: "accepted",
                        resultSequence: 1,
                        error: null,
                        acceptedAt: DateTime.formatIso(yield* DateTime.now),
                      })
                      .pipe(Effect.orDie);
                  }
                  return yield* new Orchestrator.OrchestratorDispatchError({
                    commandId: command.commandId,
                    commandType: command.type,
                    cause: "private failure",
                  });
                }),
            }),
          ),
        );
      yield* restart();
      yield* restart();
      assert.lengthOf(attempts, 2);
      for (const delay of ["2 minutes", "4 minutes", "8 minutes", "1 day"] as const) {
        yield* TestClock.adjust(delay);
        yield* restart();
      }
      assert.deepEqual(attempts.sort(), ["accepted", "failed", "failed", "failed"]);
    }).pipe(Effect.provide(fixture)),
);
