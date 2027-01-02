import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import {
  CommandId,
  EnvironmentId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  ProviderThreadId,
  ProviderTurnId,
  RunAttemptId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2RuntimeRequest,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import { checkpointWorkspace } from "@t3tools/provider-testing/replayWorkspace";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as Result from "effect/Result";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as McpToolkitSupport from "../../testkit/McpToolkitSupport.ts";
import * as OrchestratorMcpService from "../mcp/OrchestratorMcpService.ts";
import type { McpInvocationScope } from "../mcp/McpInvocationContext.ts";
import * as ServerConfig from "../config.ts";
import { descriptorOf } from "../peer/PeerLinks.testkit.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as ServerSettings from "../serverSettings.ts";
import { resetResumePace, takeStart } from "../t4/limitResumePace.ts";
import { assembleQuestionBrief } from "../t4/questionBrief.ts";
import * as T4Ledger from "../t4/T4Ledger.ts";
import * as T4LedgerTestkit from "../t4/T4Ledger.testkit.ts";
import * as T4Store from "../t4/T4Store.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import { ClaudeProviderCapabilities } from "./Adapters/ClaudeAdapter.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderEventIngestor from "./ProviderEventIngestor.ts";
import * as ThreadManagementService from "./ThreadManagementService.ts";
import * as UsageLimitRecoveryWorker from "./UsageLimitRecoveryWorker.ts";
import {
  makeMessage,
  makeRun,
  makeThread,
  messageUpdatedEvent,
  runEvent,
  TEST_PROVIDER_DRIVER,
  TEST_PROVIDER_INSTANCE_ID,
  threadCreatedEvent,
  turnItemUpdatedEvent,
} from "../../testkit/PersistenceFixtures.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import { limitRecoveryCommand } from "./usageLimitRecovery.ts";

const layerWorker = UsageLimitRecoveryWorker.layer.pipe(Layer.provide(T4LedgerTestkit.layerMemory));

it.effect("idle sweeps skip SQL until the next wake time or a relevant event", () =>
  Effect.gen(function* () {
    const startMs = Date.parse("2026-07-01T09:00:00.000Z");
    yield* TestClock.setTime(startMs);
    const startAt = DateTime.makeUnsafe(startMs);
    const queries = yield* Queue.unbounded<number>();
    const settings = {
      autoResumeLimitedThreads: true,
      snoozeLimitedThreads: false,
    };

    const databaseLayer = SqlitePersistence.layerMemory;
    const baseRuntime = ProviderReplayHarness.layerWithRegistry(
      { name: "usage-limit-recovery-worker" },
      ProviderAdapterRegistry.layerFromAdapters([]),
      { databaseLayer, runEffectWorker: false, settings },
    );
    const observedProjectionStore = Layer.effect(
      ProjectionStore.ProjectionStoreV2,
      Effect.gen(function* () {
        const store = yield* ProjectionStore.ProjectionStoreV2;
        return ProjectionStore.ProjectionStoreV2.of({
          ...store,
          getLimitRecoveryCandidates: (now) =>
            Clock.currentTimeMillis.pipe(
              Effect.flatMap((nowMs) => Queue.offer(queries, nowMs - startMs)),
              Effect.andThen(store.getLimitRecoveryCandidates(now)),
            ),
        });
      }),
    ).pipe(Layer.provide(baseRuntime));

    const workerDeps = Layer.mergeAll(
      baseRuntime,
      observedProjectionStore,
      Scheduler.layer,
      ServerSettings.layerTest(settings),
    );

    const threadId = ThreadId.make("thread:limit-recovery-idle-sweep");
    const armedRunId = RunId.make("run:limit-recovery-armed");
    const failedRunId = RunId.make("run:limit-recovery-failed");

    yield* Effect.gen(function* () {
      const sink = yield* EventSink.EventSinkV2;
      // Seed one armed thread whose resetAt is 60s ahead so SQLite reports a 60s wake time.
      const thread = makeThread(threadId, startAt, {
        limitRecovery: {
          runId: armedRunId,
          resetAt: DateTime.formatIso(DateTime.makeUnsafe(startMs + 60_000)),
          autoResume: true,
        },
      });
      yield* sink.write({
        events: [
          threadCreatedEvent("event:limit-sweep:thread", thread, startAt),
          runEvent(
            "event:limit-sweep:armed-run",
            "run.created",
            makeRun(threadId, armedRunId, startAt, {
              status: "completed",
              completedAt: startAt,
            }),
            startAt,
          ),
        ],
      });

      yield* Layer.build(layerWorker);

      assert.equal(yield* Queue.take(queries), 0);
      // Eleven idle ticks before the recorded wake time, then the wake tick itself.
      yield* TestClock.adjust("60 seconds");
      assert.equal(yield* Queue.take(queries), 60_000);

      const streamingEvent: OrchestrationV2DomainEvent = turnItemUpdatedEvent(
        "event:limit-sweep:assistant-delta",
        {
          id: TurnItemId.make("item:limit-sweep:assistant"),
          threadId,
          runId: armedRunId,
          nodeId: null,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 1,
          status: "running",
          title: null,
          startedAt: DateTime.makeUnsafe(startMs + 60_000),
          completedAt: null,
          updatedAt: DateTime.makeUnsafe(startMs + 60_000),
          type: "assistant_message",
          messageId: MessageId.make("message:limit-sweep:assistant"),
          text: "working",
          streaming: true,
        },
        DateTime.makeUnsafe(startMs + 60_000),
      );
      yield* sink.write({ events: [streamingEvent] });
      yield* TestClock.adjust("30 seconds");

      const failedAt = DateTime.makeUnsafe(startMs + 90_000);
      yield* sink.write({
        events: [
          runEvent(
            "event:limit-sweep:failed-run",
            "run.updated",
            makeRun(threadId, failedRunId, failedAt, {
              ordinal: 2,
              status: "failed",
              completedAt: failedAt,
            }),
            failedAt,
          ),
        ],
      });
      yield* TestClock.adjust("5 seconds");
      // A streaming item does not wake the worker; the failed run does on the 95s tick.
      assert.equal(yield* Queue.take(queries), 95_000);
    }).pipe(Effect.provide(workerDeps));
  }),
);

const HOUR_MS = 60 * 60 * 1000;
const nowMs = Date.parse("2026-10-19T12:00:00.000Z");

const failedThread = (failedAgoMs: number, resetAgoMs: number) => {
  const failedAt = DateTime.makeUnsafe(nowMs - failedAgoMs);
  const candidate: ProjectionStore.ProjectionLimitRecoveryCandidate = {
    id: ThreadId.make("thread:limited"),
    modelSelection: {
      instanceId: ProviderInstanceId.make("claudeAgent"),
      model: "claude-opus-5-5",
    },
    providerInstanceId: ProviderInstanceId.make("claudeAgent"),
    status: "failed",
    lastErrorClass: "usage_limit",
    usageLimitResetAt: DateTime.formatIso(DateTime.makeUnsafe(nowMs - resetAgoMs)),
    latestRunId: RunId.make("run:limited"),
    latestRunCompletedAt: failedAt,
    updatedAt: failedAt,
    archivedAt: null,
    settledOverride: null,
    pendingRuntimeRequest: null,
    limitRecovery: null,
    snoozedUntil: null,
  };
  return candidate;
};

describe("limitRecoveryCommand arming", () => {
  it("does not freshly arm a failure whose reset passed days ago", () => {
    const thread = failedThread(5 * 24 * HOUR_MS, 4 * 24 * HOUR_MS);
    assert.isNull(limitRecoveryCommand(thread, true, nowMs));
    assert.isNull(limitRecoveryCommand(thread, true, nowMs, true));
  });

  it("still arms a failure whose reset only just passed", () => {
    const thread = failedThread(6 * HOUR_MS, HOUR_MS);
    const arm = limitRecoveryCommand(thread, true, nowMs);
    assert.equal(arm?.type, "thread.metadata.update");
  });

  it.effect.each([
    { cancel: "after its limit", cancelStatus: "failed", resumed: false, resetIn: 1, savedLate: 0 },
    // t4 fork (AI-856): its parent was told about this stop before it cancels.
    {
      cancel: "after its limit",
      cancelStatus: "failed",
      resumed: false,
      resetIn: 30,
      savedLate: 0,
    },
    // t4 fork (AI-856): a command it waits on still runs.
    {
      cancel: "after its limit",
      cancelStatus: "failed",
      resumed: false,
      resetIn: 1,
      savedLate: 0,
      command: true,
    },
    {
      cancel: "after its limit",
      cancelStatus: "cancel_requested",
      resumed: false,
      resetIn: 30,
      savedLate: 0,
      command: true,
    },
    {
      cancel: "as its limit lands",
      cancelStatus: "cancel_requested",
      resumed: false,
      resetIn: 1,
      savedLate: 0,
    },
    { cancel: "never", cancelStatus: null, resumed: true, resetIn: 1, savedLate: 0 },
    // t4 fork (AI-856)
    { cancel: "never", cancelStatus: null, resumed: true, resetIn: 30, savedLate: 0 },
    // t4 fork (AI-852)
    { cancel: "never", cancelStatus: null, resumed: true, resetIn: 1, savedLate: 6 },
  ] as const)(
    "a delegated child whose task is cancelled $cancel resumes at the reset: $resumed (limit resets after $resetIn minutes, saved $savedLate minutes late, command running: $command)",
    ({ cancel, cancelStatus, resumed, resetIn, savedLate, ...options }) =>
      Effect.gen(function* () {
        const driver = ProviderDriverKind.make("claudeAgent");
        const instanceId = ProviderInstanceId.make("claudeAgent");
        const modelSelection = { instanceId, model: "claude-test" };
        const cwd = yield* checkpointWorkspace("task-cancel-usage-limit");
        let limitInFlight: Effect.Effect<void> = Effect.void;
        const turns: Array<McpToolkitSupport.ScriptedStartedTurn> = [];
        const adapter = McpToolkitSupport.makeScriptedProviderAdapter({
          instanceId,
          driver,
          model: modelSelection.model,
          cwd,
          capabilities: ClaudeProviderCapabilities,
          turns,
          onInterrupt: () => Effect.suspend(() => limitInFlight),
        });
        const sweeps = new Map<string, Effect.Effect<void>>();
        const base = McpToolkitSupport.makeMcpTestBaseLayer({
          prefix: "t3-task-cancel-usage-limit-",
          name: "task-cancel-usage-limit",
          adapterRegistry: ProviderAdapterRegistry.layerSingle(adapter),
          settings: { autoResumeLimitedThreads: true },
          environmentDescriptor: descriptorOf(
            EnvironmentId.make("environment:task-cancel-limit"),
            "Task Cancel Limit",
          ),
        });
        const layerTest = Layer.merge(
          OrchestratorMcpService.layer,
          layerWorker.pipe(
            Layer.provide(
              Layer.succeed(Scheduler.Scheduler, {
                register: <E, R>(name: string, work: Effect.Effect<void, E, R>) =>
                  Effect.gen(function* () {
                    const context = yield* Effect.context<R>();
                    sweeps.set(name, work.pipe(Effect.provideContext(context), Effect.orDie));
                  }),
              }),
            ),
          ),
        ).pipe(Layer.provideMerge(base));

        yield* Effect.gen(function* () {
          const service = yield* OrchestratorMcpService.OrchestratorMcpService;
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
          const eventSink = yield* EventSink.EventSinkV2;
          const parentThreadId = ThreadId.make("thread:task-cancel-limit-parent");
          // Read the cursor before forking: `streamDomainEvents` reads it only once the fiber
          // runs, so an event committed in between would be missed and the join would hang.
          const watch = (predicate: (event: OrchestrationV2DomainEvent) => boolean) =>
            eventSink
              .latestSequence()
              .pipe(
                Effect.flatMap((afterSequence) =>
                  orchestrator
                    .streamDomainEventsFrom(afterSequence)
                    .pipe(
                      Stream.filter(predicate),
                      Stream.take(1),
                      Stream.runDrain,
                      Effect.forkScoped,
                    ),
                ),
              );
          const turnRunning = () =>
            watch(
              (event) =>
                event.type === "provider-turn.updated" && event.payload.status === "running",
            );
          yield* orchestrator.dispatch({
            type: "thread.create",
            commandId: CommandId.make("create-parent"),
            threadId: parentThreadId,
            projectId: ProjectId.make("project:task-cancel-limit"),
            title: "Parent",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: cwd,
            createdBy: "user",
            creationSource: "web",
          });
          const parentRunning = yield* turnRunning();
          yield* orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("start-parent"),
            threadId: parentThreadId,
            messageId: MessageId.make("message:start-parent"),
            text: "Delegate a review",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* worker.drain();
          yield* Fiber.join(parentRunning);
          const parentRun = (yield* orchestrator.getThreadProjection(parentThreadId)).runs[0]!;
          const childRunning = yield* turnRunning();
          const delegation = {
            type: "delegated_task.request",
            commandId: CommandId.make("delegate"),
            parentThreadId,
            parentRunId: parentRun.id,
            parentNodeId: parentRun.rootNodeId!,
            task: "Review the change",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            completionWake: "always",
            createdBy: "agent",
            creationSource: "mcp",
          } as const;
          yield* orchestrator.dispatch(delegation);
          yield* worker.drain();
          yield* Fiber.join(childRunning);
          const task = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents[0]!;
          const childThreadId = task.childThreadId!;
          const child = turns.find((entry) => entry.turn.threadId === childThreadId)!;
          const childTurn = (yield* orchestrator.getThreadProjection(childThreadId))
            .providerTurns[0]!;
          const sweep = Effect.andThen(
            Effect.suspend(() => sweeps.get("usage-limit-recovery")!),
            worker.drain(),
          );
          const scope: McpInvocationScope = {
            environmentId: EnvironmentId.make("environment:task-cancel-limit"),
            requestNamespace: "provider-session:task-cancel-limit",
            thread: {
              threadId: parentThreadId,
              providerSessionId: "provider-session:task-cancel-limit",
              providerInstanceId: instanceId,
            },
            client: undefined,
            capabilities: new Set(["orchestration"]),
            issuedAt: 1,
          };
          const cancelTask = Effect.gen(function* () {
            const result = yield* service.cancelTask(scope, {
              taskId: task.id,
              clientRequestId: "cancel-task",
            });
            yield* worker.drain();
            return result.status;
          });
          const now = yield* DateTime.now;
          // t4 fork (AI-856)
          if ("command" in options) {
            const commandRuns = yield* watch((event) => event.type === "provider-thread.updated");
            yield* Queue.offer(child.events, {
              type: "provider_thread.updated",
              driver,
              providerThread: {
                ...(yield* orchestrator.getThreadProjection(childThreadId)).providerThreads[0]!,
                pendingBackgroundTasks: [{ taskId: "tests", kind: "command", awaited: true }],
              },
              pendingBackgroundWork: true,
            });
            yield* Fiber.join(commandRuns);
          }
          const beforeLimit = yield* eventSink.latestSequence();
          const firstResult = yield* orchestrator.streamDomainEventsFrom(beforeLimit).pipe(
            Stream.filterMap((event) =>
              event.type === "subagent.updated" &&
              event.payload.id === task.id &&
              event.payload.result !== null
                ? Result.succeed(event.payload)
                : Result.failVoid,
            ),
            Stream.runHead,
            Effect.map(Option.getOrThrow),
            Effect.forkScoped,
          );
          const childFailed = yield* watch(
            (event) =>
              event.type === "run.updated" &&
              event.payload.id === child.turn.runId &&
              event.payload.status === "failed",
          );
          const hitLimit = Effect.forEach(
            [
              {
                type: "provider_turn.updated",
                driver,
                providerTurn: { ...childTurn, status: "failed", completedAt: now },
              },
              {
                type: "turn.terminal",
                driver,
                providerThreadId: childTurn.providerThreadId,
                providerTurnId: childTurn.id,
                runOrdinal: child.turn.runOrdinal,
                failureItemOrdinal: 1,
                status: "failed",
                failure: {
                  class: "usage_limit",
                  message: "Claude usage limit reached.",
                  code: null,
                  retryable: null,
                  resetAt: DateTime.formatIso(DateTime.add(now, { minutes: resetIn })),
                },
                threadDisposition: "reusable",
              },
            ] satisfies ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>,
            (event) => Queue.offer(child.events, event),
            { discard: true },
          );
          let cancelled: string | null = null;
          if (cancel === "as its limit lands") {
            limitInFlight = hitLimit;
            cancelled = yield* cancelTask;
          } else {
            yield* TestClock.adjust(`${savedLate} minutes`);
            yield* hitLimit;
          }
          yield* Fiber.join(childFailed);
          yield* worker.drain();
          yield* sweep;
          // A long stop is told at once, unless a command still runs.
          const toldBefore = resetIn > 5 && !("command" in options);
          if (toldBefore)
            assert.notEqual((yield* Fiber.join(firstResult)).completionDelivery?.state, "disposed");
          if (cancel === "after its limit") {
            cancelled = yield* cancelTask;
            if (!toldBefore)
              assert.equal((yield* Fiber.join(firstResult)).completionDelivery?.state, "disposed");
          }
          if (cancel === "never") {
            const sibling = { ...delegation, commandId: CommandId.make("waiting-sibling") };
            yield* orchestrator.dispatch(sibling);
            const siblings = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents;
            const parked = yield* Deferred.make<void>();
            const start = yield* worker
              .runOnce({
                launchSlot: { capacity: 1, release: Deferred.succeed(parked, undefined) },
              })
              .pipe(Effect.forkScoped);
            yield* Deferred.await(parked);
            yield* TestClock.adjust("59 seconds");
            yield* orchestrator.dispatch(sibling);
            assert.deepEqual(
              (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.map(
                (item) => item.id,
              ),
              siblings.map((item) => item.id),
            );
            assert.lengthOf(turns, 2);
            yield* service.cancelTask(scope, {
              taskId: siblings.find((item) => item.id !== task.id)!.id,
              clientRequestId: "cancel-waiting",
            });
            yield* Fiber.join(start);
            yield* TestClock.adjust("1 second");
            assert.lengthOf(turns, 2);
          }
          assert.equal(cancelled, cancelStatus);
          yield* TestClock.adjust(`${cancel === "never" ? resetIn - 1 : resetIn + 5} minutes`);
          const resumedTurn = resumed ? yield* turnRunning() : undefined;
          yield* sweep;
          const childAfter = yield* orchestrator.getThreadProjection(childThreadId);
          assert.deepEqual(
            childAfter.messages.flatMap((message) =>
              message.role === "user" ? [message.text] : [],
            ),
            resumed ? ["Review the change", "Continue where you left off."] : ["Review the change"],
          );
          // t4 fork (AI-856): the parent's first word about the helper is its answer, or nothing.
          if (resumedTurn === undefined) {
            const { messages, subagents } = yield* orchestrator.getThreadProjection(parentThreadId);
            assert.equal(
              subagents.find((item) => item.id === task.id)?.completionDelivery?.state,
              "disposed",
            );
            assert.isFalse(messages.some((message) => message.delegatedCompletion !== undefined));
            return;
          }
          yield* Fiber.join(resumedTurn);
          const open = (yield* orchestrator.getThreadProjection(parentThreadId)).subagents.findLast(
            (item) => item.childThreadId === childThreadId,
          )!;
          const working = yield* service.taskStatus(scope, open.id);
          assert.deepEqual(
            [working.status, working.latestTerminalSummary],
            ["running", resetIn > 5 ? "It stopped at a usage limit and has gone on since." : null],
          );
          // The story tests follow the answer of a helper whose stop was told.
          if (resetIn > 5) return;
          const { turn, events } = turns.at(-1)!;
          const providerTurn = (yield* orchestrator.getThreadProjection(
            childThreadId,
          )).providerTurns.find((item) => item.runAttemptId === turn.attemptId)!;
          const answeredAt = yield* DateTime.now;
          yield* Queue.offerAll(events, [
            {
              type: "message.updated",
              driver,
              message: makeMessage(childThreadId, MessageId.make("message:answer"), answeredAt, {
                runId: turn.runId,
                nodeId: turn.rootNodeId,
                text: "The change is fine.",
              }),
            },
            {
              type: "provider_turn.updated",
              driver,
              providerTurn: { ...providerTurn, status: "completed", completedAt: answeredAt },
            },
            {
              type: "turn.terminal",
              driver,
              providerThreadId: providerTurn.providerThreadId,
              providerTurnId: providerTurn.id,
              runOrdinal: turn.runOrdinal,
              status: "completed",
              failure: null,
              threadDisposition: "reusable",
            },
          ] satisfies ReadonlyArray<ProviderAdapter.ProviderAdapterEvent>);
          const { status, result } = yield* Fiber.join(firstResult);
          assert.deepEqual([status, result], ["completed", "The change is fine."]);
        }).pipe(Effect.provide(layerTest));
      }),
  );

  it("arms and resumes a limit-stopped thread whose only pending request is a non-blocking message card (AI-561)", () => {
    const base = failedThread(6 * HOUR_MS, HOUR_MS);
    const nonBlocking = {
      ...base,
      pendingRuntimeRequest: {
        id: "req-msg" as never,
        kind: "user_input" as const,
        createdAt: base.updatedAt,
        blocking: false,
      },
    };
    const arm = limitRecoveryCommand(nonBlocking, true, nowMs);
    assert.equal(arm?.type, "thread.metadata.update");

    const armed = {
      ...nonBlocking,
      limitRecovery: {
        runId: nonBlocking.latestRunId!,
        resetAt: nonBlocking.usageLimitResetAt!,
        autoResume: true,
        snooze: false,
      },
    };
    const dispatch = limitRecoveryCommand(armed, true, nowMs);
    assert.equal(dispatch?.type, "message.dispatch");
    if (dispatch?.type === "message.dispatch") {
      assert.include(dispatch.text, "without reposting a duplicate card");
    }

    // Blocking live runtime requests still refuse automatic limit recovery.
    const blocking = {
      ...base,
      pendingRuntimeRequest: {
        id: "req-live" as never,
        kind: "user_input" as const,
        createdAt: base.updatedAt,
        blocking: true,
      },
    };
    assert.isNull(limitRecoveryCommand(blocking, true, nowMs));
  });
});

// t4 fork (AI-832)
it.effect("a resume that keeps failing is tried at 0, 1, 3, 7 and 12 minutes", () =>
  Effect.gen(function* () {
    const startMs = Date.parse("2026-12-31T12:00:00.000Z");
    yield* TestClock.setTime(startMs);
    resetResumePace();
    yield* Effect.addFinalizer(() => Effect.sync(resetResumePace));
    const settings = { autoResumeLimitedThreads: true, snoozeLimitedThreads: false };
    const baseRuntime = ProviderReplayHarness.layerWithRegistry(
      { name: "usage-limit-recovery-retry" },
      ProviderAdapterRegistry.layerFromAdapters([]),
      { databaseLayer: SqlitePersistence.layerMemory, runEffectWorker: false, settings },
    );
    const attempts: number[] = [];
    const refusingThreads = Layer.effect(
      ThreadManagementService.ThreadManagementService,
      Effect.map(ThreadManagementService.ThreadManagementService, (threads) =>
        ThreadManagementService.ThreadManagementService.of({
          ...threads,
          dispatch: () =>
            Clock.currentTimeMillis.pipe(
              Effect.tap((at) => Effect.sync(() => attempts.push((at - startMs) / 60_000))),
              Effect.andThen(Effect.die("the resume is refused")),
            ),
        }),
      ),
    ).pipe(Layer.provide(baseRuntime));

    yield* Effect.gen(function* () {
      const sink = yield* EventSink.EventSinkV2;
      const threadId = ThreadId.make("thread:limit-retry");
      const runId = RunId.make("run:limit-retry");
      const rootNodeId = NodeId.make("node:limit-retry");
      const failedAt = DateTime.makeUnsafe(startMs - 60 * 60_000);
      const resetAt = DateTime.formatIso(DateTime.makeUnsafe(startMs - 1_000));
      yield* sink.write({
        events: [
          threadCreatedEvent(
            "event:limit-retry:thread",
            makeThread(threadId, failedAt, {
              limitRecovery: { runId, resetAt, autoResume: true },
            }),
            failedAt,
          ),
          runEvent(
            "event:limit-retry:run",
            "run.created",
            makeRun(threadId, runId, failedAt, {
              status: "failed",
              rootNodeId,
              completedAt: failedAt,
            }),
            failedAt,
          ),
          turnItemUpdatedEvent("event:limit-retry:error", {
            id: TurnItemId.make("item:limit-retry"),
            type: "error",
            threadId,
            runId,
            nodeId: rootNodeId,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 1,
            status: "failed",
            title: null,
            startedAt: failedAt,
            completedAt: failedAt,
            updatedAt: failedAt,
            failure: {
              class: "usage_limit",
              message: "Claude usage limit reached.",
              code: null,
              retryable: null,
              resetAt,
            },
          }),
        ],
      });
      yield* Layer.build(layerWorker);
      yield* TestClock.adjust("2 minutes");
      assert.deepEqual(attempts, [0, 1]);
      // A refused resume gives its slot back, and the waiting command took none.
      const freeSlots = ["1", "2", "3", "4"].filter(
        (other) =>
          takeStart(
            { threadId: other, instanceId: TEST_PROVIDER_INSTANCE_ID, model: "test-model" },
            startMs + 2 * 60_000,
          ).login !== undefined,
      );
      assert.lengthOf(freeSlots, 3);
      resetResumePace();
      yield* TestClock.adjust("11 minutes");
      assert.deepEqual(attempts, [0, 1, 3, 7, 12]);
    }).pipe(
      Effect.provide(
        Layer.mergeAll(
          baseRuntime,
          refusingThreads,
          Scheduler.layer,
          ServerSettings.layerTest(settings),
        ),
      ),
    );
  }),
);

describe("a limited thread with an open request (AI-832)", () => {
  it.effect.each([
    { request: "question card", queued: false },
    { request: "question card", queued: true },
    { request: "live question", queued: false },
  ] as const)("$request, another message queued: $queued", ({ request, queued }) =>
    Effect.gen(function* () {
      const driver = ProviderDriverKind.make("claudeAgent");
      const instanceId = ProviderInstanceId.make("claudeAgent");
      const modelSelection = { instanceId, model: "claude-test" };
      const cwd = yield* checkpointWorkspace("limit-open-request");
      const turns: Array<McpToolkitSupport.ScriptedStartedTurn> = [];
      let runSweep: Effect.Effect<void> = Effect.void;
      const base = McpToolkitSupport.makeMcpTestBaseLayer({
        prefix: "t3-limit-open-request-",
        name: "limit-open-request",
        adapterRegistry: ProviderAdapterRegistry.layerSingle(
          McpToolkitSupport.makeScriptedProviderAdapter({
            instanceId,
            driver,
            model: modelSelection.model,
            cwd,
            capabilities: ClaudeProviderCapabilities,
            turns,
          }),
        ),
        settings: { autoResumeLimitedThreads: true },
      });
      const layerSweep = layerWorker.pipe(
        Layer.provide(
          Layer.succeed(Scheduler.Scheduler, {
            register: <E, R>(_name: string, work: Effect.Effect<void, E, R>) =>
              Effect.gen(function* () {
                const context = yield* Effect.context<R>();
                runSweep = work.pipe(Effect.provideContext(context), Effect.orDie);
              }),
          }),
        ),
      );

      yield* Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
        const sink = yield* EventSink.EventSinkV2;
        const threadId = ThreadId.make("thread:limit-open-request");
        const requestId = RuntimeRequestId.make("request:limit-open-request");
        const projection = orchestrator.getThreadProjection(threadId);
        // Read the cursor before acting, so an event committed in between is not missed.
        const waitFor = <A, E, R>(
          act: Effect.Effect<A, E, R>,
          predicate: (event: OrchestrationV2DomainEvent) => boolean,
        ) =>
          Effect.gen(function* () {
            const cursor = yield* sink.latestSequence();
            yield* act;
            yield* orchestrator
              .streamDomainEventsFrom(cursor)
              .pipe(Stream.filter(predicate), Stream.take(1), Stream.runDrain);
          });
        const startsTurn = <A, E, R>(act: Effect.Effect<A, E, R>) =>
          waitFor(
            Effect.andThen(act, worker.drain()),
            (event) => event.type === "provider-turn.updated" && event.payload.status === "running",
          );
        const send = (
          name: string,
          text: string,
          type: "start_immediately" | "queue_after_active",
        ) =>
          orchestrator.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make(`send:${name}`),
            threadId,
            messageId: MessageId.make(`message:${name}`),
            text,
            attachments: [],
            dispatchMode: { type },
            createdBy: "user",
            creationSource: "web",
          });
        const endTurn = (outcome: { readonly reply: string } | { readonly resetAt: string }) =>
          Effect.gen(function* () {
            const { turn, events } = turns.at(-1)!;
            const now = yield* DateTime.now;
            const providerTurn = (yield* projection).providerTurns.find(
              (candidate) => candidate.runAttemptId === turn.attemptId,
            )!;
            const status = "reply" in outcome ? "completed" : "failed";
            const ended = {
              type: "turn.terminal",
              driver,
              providerThreadId: providerTurn.providerThreadId,
              providerTurnId: providerTurn.id,
              runOrdinal: turn.runOrdinal,
              threadDisposition: "reusable",
            } as const;
            const providerEvents: Array<ProviderAdapter.ProviderAdapterEvent> = [
              {
                type: "provider_turn.updated",
                driver,
                providerTurn: { ...providerTurn, status, completedAt: now },
              },
            ];
            if ("reply" in outcome) {
              const reply = makeMessage(
                threadId,
                MessageId.make(`message:reply:${turn.runId}`),
                now,
                { runId: turn.runId, nodeId: turn.rootNodeId, text: outcome.reply },
              );
              providerEvents.unshift({ type: "message.updated", driver, message: reply });
              providerEvents.push({ ...ended, status: "completed", failure: null });
            } else {
              providerEvents.push({
                ...ended,
                status: "failed",
                failureItemOrdinal: 10,
                failure: {
                  class: "usage_limit",
                  message: "Claude usage limit reached.",
                  code: null,
                  retryable: null,
                  resetAt: outcome.resetAt,
                },
              });
            }
            yield* waitFor(
              Effect.forEach(providerEvents, (event) => Queue.offer(events, event)),
              (event) =>
                event.type === "run.updated" &&
                event.payload.id === turn.runId &&
                event.payload.status === status,
            );
          });
        const openRequest = (
          responseCapability: OrchestrationV2RuntimeRequest["responseCapability"],
        ) =>
          Effect.gen(function* () {
            const now = yield* DateTime.now;
            const run = (yield* projection).runs[0]!;
            const nodeId = NodeId.make("node:limit-open-request");
            yield* sink.write({
              events: [
                {
                  id: EventId.make("event:limit-open-request:request"),
                  type: "runtime-request.updated",
                  threadId,
                  nodeId,
                  occurredAt: now,
                  payload: {
                    id: requestId,
                    nodeId,
                    providerTurnId: null,
                    nativeRequestRef: null,
                    kind: "user_input",
                    status: "pending",
                    responseCapability,
                    createdAt: now,
                    resolvedAt: null,
                  },
                },
                turnItemUpdatedEvent("event:limit-open-request:item", {
                  id: TurnItemId.make("item:limit-open-request"),
                  type: "user_input_request",
                  threadId,
                  runId: run.id,
                  nodeId,
                  providerThreadId: null,
                  providerTurnId: null,
                  nativeItemRef: null,
                  parentItemId: null,
                  ordinal: 5,
                  status: "waiting",
                  title: null,
                  startedAt: now,
                  completedAt: null,
                  updatedAt: now,
                  requestId,
                  questions: [
                    {
                      id: "plan",
                      header: "Plan",
                      question: "Build it?",
                      options: [{ label: "Approve", description: "Build it" }],
                    },
                  ],
                  responseMode: "message",
                }),
              ],
            });
          });
        const brief = Effect.map(projection, (thread) => {
          const card = thread.runtimeRequests.find((candidate) => candidate.id === requestId)!;
          assert.equal(card.status, "pending");
          const assembled = assembleQuestionBrief({
            messages: thread.messages,
            dynamicTools: thread.turnItems,
            requestItems: thread.turnItems,
            runtimeRequests: thread.runtimeRequests,
            askedAt: DateTime.toEpochMillis(card.createdAt),
            askedRunId: thread.runs[0]!.id,
            openRequestId: requestId,
            runs: thread.runs,
            errorItems: thread.turnItems,
            responseMode: "message",
          });
          return [assembled.briefStatus, assembled.brief?.text];
        });

        yield* orchestrator.dispatch({
          type: "thread.create",
          commandId: CommandId.make("create"),
          threadId,
          projectId: ProjectId.make("project:limit-open-request"),
          title: "Limited thread",
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: cwd,
          createdBy: "user",
          creationSource: "web",
        });
        yield* startsTurn(send("first", "Plan the change", "start_immediately"));
        if (request === "question card") yield* openRequest({ type: "message" });
        if (queued) yield* send("second", "Also check the phone view", "queue_after_active");
        const resetAt = DateTime.formatIso(DateTime.add(yield* DateTime.now, { minutes: 1 }));
        yield* endTurn({ resetAt });
        yield* worker.drain();
        const limitedRun = (yield* projection).runs[0]!;

        if (request === "live question") {
          yield* openRequest({
            type: "live",
            providerSessionId: ProviderSessionId.make("session:limit-open-request"),
          });
          const refused = yield* orchestrator
            .autoArmLimitRecovery({
              commandId: CommandId.make("arm"),
              threadId,
              limitRecovery: { runId: limitedRun.id, resetAt, autoResume: true },
            })
            .pipe(Effect.flip);
          assert.equal(
            "cause" in refused ? refused.cause : null,
            "The provider limit changed before recovery could be configured. The thread is waiting for an answer to an open question.",
          );
          return;
        }

        yield* runSweep;
        assert.deepInclude((yield* projection).thread.limitRecovery, {
          runId: limitedRun.id,
          resetAt,
          autoResume: true,
        });
        assert.deepEqual(yield* brief, ["interrupted", undefined]);
        yield* TestClock.adjust("1 minute");
        yield* startsTurn(Effect.suspend(() => runSweep));
        assert.lengthOf(turns, 2);
        const resumed = (yield* projection).runs.find((run) => run.id === turns[1]!.turn.runId);
        assert.equal(resumed?.usageLimitContinuationOfRunId, limitedRun.id);

        const plan = "## Plan\n\nThe finished brief.";
        if (!queued) {
          yield* endTurn({ reply: plan });
          assert.deepEqual(yield* brief, ["ready", plan]);
          return;
        }
        const waiting = (yield* projection).runs.find((run) => run.status === "queued")!;
        yield* waitFor(
          Effect.andThen(endTurn({ reply: plan }), worker.drain()),
          (event) =>
            event.type === "run.updated" &&
            event.payload.id === waiting.id &&
            event.payload.status === "starting",
        );
        yield* startsTurn(Effect.void);
        assert.equal(turns[2]?.turn.message.text, "Also check the phone view");
        // A later run that the limit stops is set up and resumed too, outside the card's brief.
        yield* endTurn({
          resetAt: DateTime.formatIso(DateTime.add(yield* DateTime.now, { minutes: 1 })),
        });
        yield* worker.drain();
        yield* runSweep;
        yield* TestClock.adjust("1 minute");
        yield* startsTurn(Effect.suspend(() => runSweep));
        assert.equal(
          (yield* projection).runs.find((run) => run.id === turns[3]?.turn.runId)
            ?.usageLimitContinuationOfRunId,
          waiting.id,
        );
        yield* endTurn({ reply: "The phone view is fine." });
        assert.deepEqual(yield* brief, ["ready", plan]);
      }).pipe(Effect.provide(layerSweep.pipe(Layer.provideMerge(base))));
    }),
  );
});

// t4 fork (AI-852)
describe("a limit stop that T3 saves late", () => {
  const MINUTE = 60_000;
  it.effect.each([
    { limit: "another account is free", reset: 1, late: 6, resumesAt: 7, slots: 0 },
    { limit: "reset while T3 was behind", reset: 120, late: 126, resumesAt: 129, slots: 1 },
    { limit: "resets later", reset: 120, late: 6, resumesAt: 120, slots: 1 },
    { limit: "had reset when the turn ended", reset: -1, late: 6, resumesAt: null, slots: 0 },
  ] as const)("$limit: resumes at minute $resumesAt", ({ reset, late, resumesAt, slots }) =>
    Effect.gen(function* () {
      const endedMs = Date.parse("2027-01-01T17:28:00.000Z");
      yield* TestClock.setTime(endedMs);
      const endedAt = yield* DateTime.now;
      const minutesAfterEnd = (ms: number) => (ms - endedMs) / MINUTE;
      resetResumePace();
      yield* Effect.addFinalizer(() => Effect.sync(resetResumePace));
      const settings = { autoResumeLimitedThreads: true, snoozeLimitedThreads: false };
      const baseRuntime = ProviderReplayHarness.layerWithRegistry(
        { name: "usage-limit-saved-late" },
        ProviderAdapterRegistry.layerFromAdapters([]),
        { databaseLayer: SqlitePersistence.layerMemory, runEffectWorker: false, settings },
      );
      const resumes: number[] = [];
      const layerThreads = Layer.effect(
        ThreadManagementService.ThreadManagementService,
        Effect.map(ThreadManagementService.ThreadManagementService, (threads) =>
          ThreadManagementService.ThreadManagementService.of({
            ...threads,
            dispatch: () =>
              Clock.currentTimeMillis.pipe(
                Effect.tap((at) => Effect.sync(() => resumes.push(minutesAfterEnd(at)))),
                Effect.as({ sequence: 1, storedEvents: [] }),
              ),
          }),
        ),
      );
      const layerIngestor = ProviderEventIngestor.layer.pipe(
        Layer.provide(
          Layer.mergeAll(
            IdAllocator.layer,
            ProviderInstanceRegistry.layerEmpty,
            GitVcsDriver.layer.pipe(
              Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "limit-late-" })),
            ),
          ),
        ),
        Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
      );

      yield* Effect.gen(function* () {
        const sink = yield* EventSink.EventSinkV2;
        const ingestor = yield* ProviderEventIngestor.ProviderEventIngestorV2;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const threadId = ThreadId.make("thread:limit-late");
        const nodeId = NodeId.make("node:limit-late");
        const providerThreadId = ProviderThreadId.make("provider-thread:limit-late");
        const providerTurnId = ProviderTurnId.make("provider-turn:limit-late");
        const run = makeRun(threadId, RunId.make("run:limit-late"), endedAt, {
          status: "running",
          rootNodeId: nodeId,
        });
        yield* sink.write({
          events: [
            threadCreatedEvent("event:limit-late:thread", makeThread(threadId, endedAt), endedAt),
            runEvent("event:limit-late:run", "run.created", run),
          ],
        });
        yield* Layer.build(layerWorker);

        yield* TestClock.adjust(late * MINUTE);
        const events: ReadonlyArray<ProviderAdapter.ProviderAdapterEvent> = [
          {
            type: "provider_turn.updated",
            driver: TEST_PROVIDER_DRIVER,
            providerTurn: {
              id: providerTurnId,
              providerThreadId,
              nodeId,
              runAttemptId: RunAttemptId.make("attempt:limit-late"),
              nativeTurnRef: null,
              ordinal: 1,
              status: "failed",
              startedAt: endedAt,
              completedAt: endedAt,
            },
          },
          {
            type: "turn.terminal",
            driver: TEST_PROVIDER_DRIVER,
            providerThreadId,
            providerTurnId,
            runOrdinal: 1,
            failureItemOrdinal: 1,
            status: "failed",
            failure: {
              class: "usage_limit",
              message: "Usage limit reached.",
              code: null,
              retryable: null,
              resetAt: DateTime.formatIso(DateTime.add(endedAt, { minutes: reset })),
            },
            threadDisposition: "reusable",
          },
        ];
        yield* Effect.forEach(events, (event) =>
          ingestor.ingestNormalized({
            providerSessionId: ProviderSessionId.make("session:limit-late"),
            providerInstanceId: TEST_PROVIDER_INSTANCE_ID,
            threadId,
            runId: run.id,
            nodeId,
            event,
          }),
        );
        // The run's end is saved a few seconds after the failure.
        yield* TestClock.adjust("5 seconds");
        yield* sink.write({
          events: [
            runEvent(
              "event:limit-late:run-ended",
              "run.updated",
              { ...run, status: "failed", completedAt: yield* DateTime.now },
              yield* DateTime.now,
            ),
          ],
        });
        yield* TestClock.adjust("5 seconds");
        const { limitRecovery } = yield* projections.getThread(threadId);
        assert.equal(
          limitRecovery == null ? null : minutesAfterEnd(Date.parse(limitRecovery.resetAt)),
          resumesAt,
        );

        yield* TestClock.setTime(endedMs + (resumesAt ?? late + 10) * MINUTE);
        assert.deepEqual(resumes, resumesAt === null ? [] : [resumesAt]);
        const now = yield* Clock.currentTimeMillis;
        const free = ["1", "2", "3"].filter(
          (other) =>
            takeStart(
              { threadId: other, instanceId: TEST_PROVIDER_INSTANCE_ID, model: "test-model" },
              now,
            ).login !== undefined,
        );
        assert.lengthOf(free, 3 - slots);
      }).pipe(
        Effect.provide(
          Layer.mergeAll(
            layerIngestor,
            layerThreads,
            Scheduler.layer,
            ServerSettings.layerTest(settings),
          ).pipe(Layer.provideMerge(baseRuntime)),
        ),
      );
    }),
  );
});

// t4 fork (AI-868)
describe("the order in which a usage limit's threads resume", () => {
  const MINUTE = 60_000;
  const resetMs = Date.parse("2027-01-01T22:00:00.000Z");
  const ago = (minutes: number) => DateTime.makeUnsafe(resetMs - minutes * MINUTE);
  const NOTE = "Note from t4, not the user: your detached job finished.";

  /** Minutes before the reset at which each thread stopped and its messages arrived. */
  const sessions: ReadonlyArray<{
    readonly name: string;
    readonly stop: number;
    readonly title?: string;
    readonly parent?: string;
    readonly messages?: ReadonlyArray<readonly [minutes: number, text: string]>;
  }> = [
    { name: "no-word", stop: 90 },
    {
      name: "only-a-note",
      stop: 80,
      messages: [
        [3_000, "Fix the import"],
        [81, NOTE],
      ],
    },
    { name: "older-word", stop: 70, messages: [[300, "Ship it"]] },
    { name: "newer-word", stop: 60, messages: [[65, "Also the phone view"]] },
    { name: "helper", stop: 50, parent: "newer-word" },
    { name: "release-manager", stop: 40, title: "Release manager — shop" },
    { name: "late-no-word", stop: 30 },
  ];

  const seed = Effect.fnUntraced(function* (names: ReadonlyArray<string>) {
    const sink = yield* EventSink.EventSinkV2;
    const resetAt = DateTime.formatIso(DateTime.makeUnsafe(resetMs));
    for (const session of sessions.filter(({ name }) => names.includes(name))) {
      const { name } = session;
      const stoppedAt = ago(session.stop);
      const threadId = ThreadId.make(`thread:${name}`);
      const runId = RunId.make(`run:${name}`);
      const nodeId = NodeId.make(`node:${name}`);
      const parentThreadId =
        session.parent === undefined ? null : ThreadId.make(`thread:${session.parent}`);
      yield* sink.write({
        events: [
          threadCreatedEvent(
            `event:${name}:thread`,
            makeThread(threadId, stoppedAt, {
              ...(session.title === undefined ? {} : { title: session.title }),
              lineage: {
                parentThreadId,
                relationshipToParent: parentThreadId === null ? null : "subagent",
                rootThreadId: parentThreadId ?? threadId,
              },
              limitRecovery: { runId, resetAt, autoResume: true },
            }),
          ),
          ...(session.messages ?? []).map(([minutes, text]) =>
            messageUpdatedEvent(
              `event:${name}:message:${minutes}`,
              makeMessage(threadId, MessageId.make(`message:${name}:${minutes}`), ago(minutes), {
                role: "user",
                text,
              }),
            ),
          ),
          runEvent(
            `event:${name}:run`,
            "run.created",
            makeRun(threadId, runId, stoppedAt, {
              status: "failed",
              rootNodeId: nodeId,
              completedAt: stoppedAt,
            }),
          ),
          turnItemUpdatedEvent(`event:${name}:error`, {
            id: TurnItemId.make(`item:${name}`),
            type: "error",
            threadId,
            runId,
            nodeId,
            providerThreadId: null,
            providerTurnId: null,
            nativeItemRef: null,
            parentItemId: null,
            ordinal: 1,
            status: "failed",
            title: null,
            startedAt: stoppedAt,
            completedAt: stoppedAt,
            updatedAt: stoppedAt,
            failure: {
              class: "usage_limit",
              message: "Usage limit reached.",
              code: null,
              retryable: null,
              resetAt,
            },
          }),
        ],
      });
    }
  });

  /** Runs the sweep from the reset on, for threads that leave the list once they are resumed. */
  const resumesOf = (names: ReadonlyArray<string>, ledgerFails: boolean, savedNote?: string) =>
    Effect.gen(function* () {
      yield* TestClock.setTime(resetMs);
      resetResumePace();
      yield* Effect.addFinalizer(() => Effect.sync(resetResumePace));
      const settings = { autoResumeLimitedThreads: true, snoozeLimitedThreads: false };
      const baseRuntime = ProviderReplayHarness.layerWithRegistry(
        { name: "usage-limit-order" },
        ProviderAdapterRegistry.layerFromAdapters([]),
        { databaseLayer: SqlitePersistence.layerMemory, runEffectWorker: false, settings },
      );
      const minute = Clock.currentTimeMillis.pipe(Effect.map((at) => (at - resetMs) / MINUTE));
      const resumes: Array<readonly [minute: number, name: string]> = [];
      const texts: string[] = [];
      const ledgerReads: number[] = [];
      const layerThreads = Layer.effect(
        ThreadManagementService.ThreadManagementService,
        Effect.gen(function* () {
          const threads = yield* ThreadManagementService.ThreadManagementService;
          const sink = yield* EventSink.EventSinkV2;
          const start = Effect.fnUntraced(function* (message: {
            readonly threadId: ThreadId;
            readonly commandId: string;
            readonly text: string;
          }) {
            const now = yield* DateTime.now;
            resumes.push([yield* minute, message.threadId.slice("thread:".length)]);
            texts.push(message.text);
            const run = makeRun(message.threadId, RunId.make(message.commandId), now, {
              ordinal: 2,
              status: "running",
            });
            yield* sink
              .write({ events: [runEvent(`event:${message.commandId}`, "run.created", run)] })
              .pipe(Effect.orDie);
            return { sequence: 0, delivery: "started" } as never;
          });
          return ThreadManagementService.ThreadManagementService.of({
            ...threads,
            dispatch: (command) =>
              command.type === "message.dispatch" ? start(command) : Effect.die(command.type),
            sendToThread: start,
          });
        }),
      );
      const layerCountedLedger = Layer.effect(
        T4Ledger.T4Ledger,
        Effect.map(T4Ledger.T4Ledger, (ledger) =>
          T4Ledger.T4Ledger.of({
            ...ledger,
            world: (options) =>
              minute.pipe(
                Effect.tap((at) => Effect.sync(() => ledgerReads.push(at))),
                Effect.andThen(
                  ledgerFails
                    ? Effect.fail(new T4Ledger.T4LedgerError({ cause: "t4.sqlite is gone" }))
                    : ledger.world(options),
                ),
              ),
          }),
        ),
      ).pipe(Layer.provideMerge(T4LedgerTestkit.layerMemory));
      yield* Effect.gen(function* () {
        yield* seed(names);
        const t4 = yield* Layer.build(layerCountedLedger);
        if (savedNote !== undefined) {
          yield* Context.get(t4, T4Store.T4Store).setMeta(
            "rm-alert:thread:release-manager",
            JSON.stringify({
              blockedSince: resetMs - 40 * MINUTE,
              providerInstanceId: TEST_PROVIDER_INSTANCE_ID,
              model: "test-model",
              notes: [savedNote],
            }),
          );
        }
        yield* Layer.build(
          UsageLimitRecoveryWorker.layer.pipe(Layer.provide(Layer.succeedContext(t4))),
        );
        yield* TestClock.adjust("20 minutes");
      }).pipe(
        Effect.provide(
          Layer.mergeAll(layerThreads, Scheduler.layer, ServerSettings.layerTest(settings)).pipe(
            Layer.provideMerge(baseRuntime),
          ),
        ),
      );
      return { resumes, texts, ledgerReads };
    });

  it.effect("release manager, then the user's newest word, then the oldest stop", () =>
    Effect.gen(function* () {
      const { resumes, ledgerReads } = yield* resumesOf(
        sessions.map(({ name }) => name),
        false,
      );
      assert.deepEqual(resumes, [
        [0, "release-manager"],
        [0, "newer-word"],
        [0, "helper"],
        [5, "older-word"],
        [5, "no-word"],
        [5, "only-a-note"],
        [10, "late-no-word"],
      ]);
      // Not while the pace has no free slot, and not for the last thread: there is nothing to order.
      assert.deepEqual(ledgerReads, [0, 5]);
    }),
  );

  // The note can hold back a release that the plain resume would ship first.
  it.effect("a saved note is what resumes the release manager (AI-871)", () =>
    Effect.gen(function* () {
      const { resumes, texts } = yield* resumesOf(
        ["release-manager", "no-word"],
        false,
        "Hold #42 until Monday.",
      );
      assert.deepEqual(resumes, [
        [0, "release-manager"],
        [0, "no-word"],
      ]);
      assert.match(texts[0]!, /carry on with the releases\.[^]*Hold #42 until Monday\.$/);
      assert.equal(texts[1], "Continue where you left off.");
    }),
  );

  it.effect("oldest stop first when the ledger cannot be read", () =>
    Effect.gen(function* () {
      const { resumes, ledgerReads } = yield* resumesOf(
        ["release-manager", "newer-word", "older-word", "no-word"],
        true,
      );
      assert.deepEqual(resumes, [
        [0, "no-word"],
        [0, "older-word"],
        [0, "newer-word"],
        [5, "release-manager"],
      ]);
      assert.deepEqual(ledgerReads, [0]);
    }),
  );
});
