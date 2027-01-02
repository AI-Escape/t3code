import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it, vi } from "@effect/vitest";
import { ProviderSessionId, type ThreadId } from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";
import * as SqlitePersistence from "../src/persistence/Sqlite.ts";
import * as ProjectionStore from "../src/orchestration-v2/ProjectionStore.ts";
import * as ThreadManagementService from "../src/orchestration-v2/ThreadManagementService.ts";
import * as ServerSettings from "../src/serverSettings.ts";
import { resetClaudeAccountState } from "../src/t4/claudeAccounts.ts";
import { resetCodexAccountState } from "../src/t4/codexAccounts.ts";
import { resetResumePace, takeStart } from "../src/t4/limitResumePace.ts";
import {
  readHelperConversations,
  type SessionBoxConversation,
} from "../src/t4/remote/sessionBoxConversations.ts";
import * as T4Delivery from "../src/t4/T4Delivery.ts";
import * as T4Http from "../src/t4/T4Http.ts";
import * as T4Sql from "../src/t4/T4Sql.ts";
import * as T4Store from "../src/t4/T4Store.ts";
import { limitSweep } from "../testkit/story/LimitSweep.ts";
import { Provider, Story, type StoryOptions, Thread } from "../testkit/story/Story.ts";

describe("Spec: Delegated Completion Delivery", () => {
  const story = Story.make({ name: "delegated-completion" });

  const referenceStory = Story.make({
    name: "delegated-references",
    providers: { codex: { prefersMessageReferences: true } },
  });

  const taskReference = /^.*task_status .*"taskId":"node:delegated-task:[^"]+"}$/;

  it.effect("waits for an unread child steer before waking the parent", () => {
    const parent = Thread.ref("steer-parent");
    const child = Thread.ref("steer-child");
    return story(
      Story.runningTurn(parent, "delegate a review"),
      Story.when(Thread.delegate(parent, "review diff", { as: child, completionWake: "always" })),
      Story.turnStarts(child),
      Story.emit(Provider.turnCompleted(parent)),
      Story.emit(Provider.assistantMessage(child, "DIFF_REVIEWED")),
      Story.emit(Provider.turnCompleted(child)),
      Story.turnStarts(parent, /DIFF_REVIEWED/),
      Story.emit(Provider.turnCompleted(parent)),
      Story.when(Thread.send(child, "review the follow-up")),
      Story.turnStarts(child, "review the follow-up"),
      Story.when(Thread.steer(child, "check the tests too")),
      Story.call(Provider.steerTurn, { threadId: child }),
      Story.succeed(Provider.steerTurn),
      Story.emit(Provider.steerUpdated(child, { status: "pending" })),
      Story.emit(Provider.turnCompleted(child)),
      Story.turnStarts(child, "check the tests too"),
      Story.projection(parent, (p) => {
        assert.lengthOf(p.subagents, 2);
        assert.isNull(p.subagents[1]?.result);
      }),
      Story.emit(Provider.assistantMessage(child, "TESTS_REVIEWED")),
      Story.emit(Provider.turnCompleted(child)),
      Story.turnStarts(parent, /TESTS_REVIEWED/),
      Story.emit(Provider.turnCompleted(parent)),
    );
  });

  it.effect(
    "wakes an idle parent when an async delegated child finishes and marks delivery delivered",
    () => {
      const parent = Thread.ref("wake-parent");
      const child = Thread.ref("wake-child");
      return referenceStory(
        Story.runningTurn(parent, "delegate a review"),
        Story.when(Thread.delegate(parent, "review diff", { as: child, completionWake: "always" })),
        Story.turnStarts(child, /review diff/),

        // Parent finishes its own turn while the child is still running.
        Story.emit(Provider.turnCompleted(parent)),

        // Child produces its answer and completes -> continuation worker automatically wakes parent.
        Story.emit(Provider.assistantMessage(child, "FOUND_BUG_42")),
        Story.emit(Provider.turnCompleted(child)),

        Story.turnStarts(parent, taskReference),
        Story.emit(Provider.turnCompleted(parent)),

        Story.runs(parent, ["completed", "completed"]),
        Story.projection(parent, (p) => {
          const task = p.subagents[0];
          assert.isDefined(task);
          assert.equal(task.status, "completed");
          assert.equal(task.result, "FOUND_BUG_42");
          assert.equal(task.completionDelivery?.state, "delivered");
        }),
      );
    },
  );

  it.effect(
    "batches sibling completions into one queued wake, rewrites on partial ack, and cancels once all are acked",
    () => {
      const parent = Thread.ref("batch-parent");
      const first = Thread.ref("batch-first");
      const second = Thread.ref("batch-second");
      return referenceStory(
        Story.runningTurn(parent, "spawn two workers"),
        Story.when(Thread.delegate(parent, "worker one", { as: first, completionWake: "always" })),
        Story.turnStarts(first, /worker one/),

        Story.when(Thread.delegate(parent, "worker two", { as: second, completionWake: "always" })),
        Story.turnStarts(second, /worker two/),

        // First child finishes while parent is running; provider declines live steer -> queues wake.
        Story.emit(Provider.assistantMessage(first, "RESULT_ONE")),
        Story.emit(Provider.turnCompleted(first)),
        Story.call(Provider.steerTurn, { threadId: parent, text: taskReference }),
        Story.fail(Provider.steerTurn, Provider.steerDeclined()),

        // Second child finishes while wake is queued -> batched into the same queued wake.
        Story.emit(Provider.assistantMessage(second, "RESULT_TWO")),
        Story.emit(Provider.turnCompleted(second)),

        Story.runs(parent, ["running", "queued"]),

        // Acknowledging the first child rewrites the queued wake to contain only the second child.
        Story.when(Thread.acknowledgeDelegated(parent, first)),
        Story.projection(parent, (p) => {
          const queuedWake = p.runs.find((r) => r.status === "queued");
          assert.isDefined(queuedWake);
          const wakeMessage = p.messages.find((m) => m.id === queuedWake.userMessageId);
          assert.isDefined(wakeMessage);
          assert.notInclude(wakeMessage.text, "RESULT_ONE");
          assert.include(wakeMessage.text, "RESULT_TWO");
        }),

        // Acknowledging the second child cancels the queued wake completely.
        Story.when(Thread.acknowledgeDelegated(parent, second)),
        Story.runs(parent, ["running", "cancelled"]),
        Story.projection(parent, (p) => {
          assert.isNull(p.runs[0]?.delegatedCompletion?.delivery ?? null);
        }),

        Story.emit(Provider.turnCompleted(parent)),
      );
    },
  );

  it.effect(
    "treats repeated acknowledge and dispose with distinct command IDs as idempotent no-ops and never revives disposed",
    () => {
      const parent = Thread.ref("idempotent-parent");
      const child = Thread.ref("idempotent-child");
      return story(
        Story.runningTurn(parent, "start task"),
        Story.when(Thread.delegate(parent, "child job", { as: child, completionWake: "always" })),
        Story.turnStarts(child, /child job/),
        Story.emit(Provider.turnCompleted(parent)),

        Story.emit(Provider.assistantMessage(child, "DONE_JOB")),
        Story.emit(Provider.turnCompleted(child)),
        Story.turnStarts(parent, /DONE_JOB/),
        Story.emit(Provider.turnCompleted(parent)),

        // Repeated acknowledge stays acknowledged.
        Story.when(Thread.acknowledgeDelegated(parent, child)),
        Story.when(Thread.acknowledgeDelegated(parent, child)),
        Story.projection(parent, (p) => {
          assert.equal(p.subagents[0]?.completionDelivery?.state, "acknowledged");
        }),

        // Repeated dispose stays disposed, and a stale acknowledge after dispose never revives it.
        Story.when(Thread.disposeDelegated(parent, child)),
        Story.when(Thread.disposeDelegated(parent, child)),
        Story.when(Thread.acknowledgeDelegated(parent, child)),
        Story.projection(parent, (p) => {
          assert.equal(p.subagents[0]?.completionDelivery?.state, "disposed");
        }),
      );
    },
  );

  it.effect(
    "interrupting a completion wake disposes both cohorts and ignores late child results",
    () => {
      const parent = Thread.ref("interrupt-wake-parent");
      const round1 = Thread.ref("interrupt-wake-round1");
      const round2 = Thread.ref("interrupt-wake-round2");
      return story(
        Story.runningTurn(parent, "kick off round 1"),
        Story.when(Thread.delegate(parent, "round 1", { as: round1, completionWake: "always" })),
        Story.turnStarts(round1, /round 1/),
        Story.emit(Provider.turnCompleted(parent)),

        // Round 1 finishes -> wake run starts on parent and delegates round 2.
        Story.emit(Provider.assistantMessage(round1, "ROUND_1_DONE")),
        Story.emit(Provider.turnCompleted(round1)),
        Story.turnStarts(parent, /ROUND_1_DONE/),
        Story.when(Thread.delegate(parent, "round 2", { as: round2, completionWake: "always" })),
        Story.turnStarts(round2, /round 2/),

        // User interrupts the wake run -> both cohorts are stopped and both tasks are disposed.
        Story.when(Thread.interrupt(parent)),
        Story.turnInterrupts(parent),
        Story.projection(parent, (p) => {
          assert.equal(p.runs[0]?.delegatedCompletion?.disposition, "stopped");
          assert.equal(p.runs[1]?.delegatedCompletion?.disposition, "stopped");
          assert.equal(p.subagents[0]?.completionDelivery?.state, "disposed");
          assert.equal(p.subagents[1]?.completionDelivery?.state, "disposed");
        }),

        // Round 2 finishes later -> records result while staying disposed and never wakes parent.
        Story.emit(Provider.assistantMessage(round2, "LATE_ROUND_2")),
        Story.emit(Provider.turnCompleted(round2)),
        Story.runs(parent, ["completed", "interrupted"]),
        Story.projection(parent, (p) => {
          const late = p.subagents[1];
          assert.equal(late?.status, "completed");
          assert.equal(late?.completionDelivery?.state, "disposed");
        }),
      );
    },
  );

  it.effect("waits for a child's self-queued run before settling and waking the parent", () => {
    const parent = Thread.ref("self-queued-parent");
    const child = Thread.ref("self-queued-child");
    return story(
      Story.runningTurn(parent, "delegate multi-step child"),
      Story.when(Thread.delegate(parent, "step 1", { as: child, completionWake: "always" })),
      Story.turnStarts(child, /step 1/),
      Story.emit(Provider.turnCompleted(parent)),

      // Child queues a follow-up on its own thread before finishing step 1.
      Story.when(Thread.queue(child, "step 2")),
      Story.emit(Provider.assistantMessage(child, "INTERMEDIATE_STEP_1")),
      Story.emit(Provider.turnCompleted(child)),

      // Step 2 starts on child; parent's delegated task is still running (not settled on step 1).
      Story.turnStarts(child, "step 2"),
      Story.projection(parent, (p) => {
        assert.notEqual(p.subagents[0]?.status, "completed");
      }),

      // Once step 2 finishes, child settles and wakes parent with step 2's final answer.
      Story.emit(Provider.assistantMessage(child, "FINAL_STEP_2")),
      Story.emit(Provider.turnCompleted(child)),
      Story.turnStarts(parent, /FINAL_STEP_2/),
      Story.emit(Provider.turnCompleted(parent)),
      Story.runs(parent, ["completed", "completed"]),
    );
  });
});

/**
 * High-consequence regression guards migrated from DelegatedCompletionDelivery & RestartContinuation.
 */
describe("Regressions: Delegated Completion & Restart Recovery", () => {
  const autoContinueStory = Story.make({
    name: "delegated-restart-regressions-on",
    continueThreadsAfterServerUpdate: true,
  });

  const noContinueStory = Story.make({
    name: "delegated-restart-regressions-off",
    continueThreadsAfterServerUpdate: false,
  });

  it.effect(
    "[PR #15323] holds a restart-cancelled child for its continuation's result before waking the parent",
    () => {
      const parent = Thread.ref("hold-child-parent");
      const child = Thread.ref("hold-child-worker");
      return autoContinueStory(
        Story.runningTurn(parent, "delegate resilient worker"),
        Story.when(Thread.delegate(parent, "deep audit", { as: child, completionWake: "always" })),
        Story.turnStarts(child, /deep audit/),
        Story.emit(Provider.turnCompleted(parent)),

        // Server restarts while child is running -> child continues; parent does NOT prematurely settle it.
        Story.reconcile("startup"),
        Story.turnStarts(child),
        Story.projection(parent, (p) => {
          assert.equal(p.subagents[0]?.status, "running");
          assert.equal(p.runs.length, 1);
        }),

        // Continuation finishes -> parent wakes with the continuation's result.
        Story.emit(Provider.assistantMessage(child, "RESUMED_AUDIT_RESULT")),
        Story.emit(Provider.turnCompleted(child)),
        Story.turnStarts(parent, /RESUMED_AUDIT_RESULT/),
        Story.emit(Provider.turnCompleted(parent)),
      );
    },
  );

  it.effect("[PR #15323] settles a restart-cancelled child when continuation is disabled", () => {
    const parent = Thread.ref("no-cont-child-parent");
    const child = Thread.ref("no-cont-child-worker");
    return noContinueStory(
      Story.runningTurn(parent, "delegate worker"),
      Story.when(Thread.delegate(parent, "work", { as: child, completionWake: "always" })),
      Story.turnStarts(child, /work/),
      Story.emit(Provider.turnCompleted(parent)),

      // Restart with continuation disabled cancels child -> child settles and wakes parent.
      Story.reconcile("startup"),
      Story.turnStarts(parent),
      Story.emit(Provider.turnCompleted(parent)),
      Story.projection(parent, (p) => {
        assert.notEqual(p.subagents[0]?.status, "running");
      }),
    );
  });

  it.effect(
    "stopping a delegated child with a queued message does not report the task ended until discarded",
    () => {
      const parent = Thread.ref("stop-race-parent");
      const child = Thread.ref("stop-race-child");
      return noContinueStory(
        Story.runningTurn(parent, "Delegate the work"),
        Story.when(Thread.delegate(parent, "Do the work", { as: child, completionWake: "always" })),
        Story.turnStarts(child),
        Story.emit(Provider.turnCompleted(parent)),

        // User queues a follow-up in the child pane, then presses Stop there.
        Story.when(
          Thread.queue(child, "Actually, do it this way"),
          Thread.interrupt(child, { holdQueue: true }),
        ),
        Story.turnInterrupts(child),
        Story.runs(child, ["interrupted", "queued:held"]),
        Story.projection(parent, (p) => {
          const task = p.subagents[0];
          assert.isDefined(task);
          assert.notInclude(["completed", "failed", "cancelled", "interrupted"], task.status);
          assert.isFalse(
            p.messages.some((message) => message.delegatedCompletion?.taskIds.includes(task.id)),
          );
        }),

        // Discarding the held message leaves the stopped run as the task's result.
        Story.when(Thread.cancelQueued(child)),
        Story.turnStarts(parent),
        Story.emit(Provider.turnCompleted(parent)),
        Story.projection(parent, (p) => {
          assert.equal(p.subagents[0]?.status, "interrupted");
        }),
      );
    },
  );

  it.effect(
    "stopping a usage-limited delegated child with a queued agent follow-up settles the parent task",
    () => {
      const parent = Thread.ref("stop-limit-agent-parent");
      const child = Thread.ref("stop-limit-agent-child");
      return noContinueStory(
        Story.runningTurn(parent, "Delegate the work"),
        Story.when(Thread.delegate(parent, "Do the work", { as: child, completionWake: "always" })),
        Story.turnStarts(child),
        Story.emit(Provider.turnCompleted(parent)),

        // An agent follow-up (no delegatedTaskId) is queued while the child hits its usage limit.
        Story.when(
          Thread.queue(child, "Check one more case", {
            createdBy: "agent",
            creationSource: "mcp",
          }),
        ),
        Story.emit(
          Provider.turnFailed(child, {
            message: "Usage limit reached",
            class: "usage_limit",
            code: "usage_limit",
            resetInMs: 60 * 60_000,
          }),
        ),
        Story.runs(child, ["failed", "queued"]),

        // Stopping the child holds the queued agent run, so the parent must receive the failure.
        Story.when(Thread.stop(child)),
        Story.runs(child, ["failed", "queued:held"]),
        Story.turnStarts(parent),
        Story.emit(Provider.turnCompleted(parent)),
        Story.projection(parent, (p) => {
          const task = p.subagents[0];
          assert.isDefined(task);
          assert.equal(task.status, "failed");
          assert.isTrue(
            p.messages.some((message) => message.delegatedCompletion?.taskIds.includes(task.id)),
          );
        }),
      );
    },
  );

  it.effect("a delegated child that fails to start reaches its parent after a failed read", () => {
    const parent = Thread.ref("terminal-retry-parent");
    const child = Thread.ref("terminal-retry-child");
    const childError = "Failed to initialize session: No space left on device";
    let failNextRead = false;
    const retryStory = Story.make({
      name: "delegated-terminal-retry",
      providers: { codex: { driver: "codex", scriptEnsureThread: true } },
      wrapProjectionStore: (store) => ({
        ...store,
        getThreadRecords: Effect.fn("test.getThreadRecords")(function* (threadId, fields, filter) {
          if (failNextRead && filter?.subagentChildThreadIds !== undefined) {
            failNextRead = false;
            return yield* new ProjectionStore.ProjectionStoreReadError({ threadId });
          }
          return yield* store.getThreadRecords(threadId, fields, filter);
        }),
      }),
    });
    return retryStory(
      Story.when(Thread.create(parent), Thread.send(parent, "Delegate a review")),
      Story.call(Provider.ensureThread, { threadId: parent }),
      Story.succeed(Provider.ensureThread),
      Story.turnStarts(parent, "Delegate a review"),

      Story.when(
        Thread.delegate(parent, "Review the change", { as: child, completionWake: "always" }),
      ),
      Story.call(Provider.ensureThread, { threadId: child }),
      Story.projection(parent, () => {
        failNextRead = true;
      }),
      // Child startup attempts fail until retries exhaust, and the first parent lookup fails once.
      Story.fail(Provider.ensureThread, Provider.ensureThreadError(new Error(childError))),
      ...[1, 2, 4, 8].flatMap((seconds) => [
        Story.advance(`${seconds} seconds`),
        Story.call(Provider.ensureThread, { threadId: child }),
        Story.fail(Provider.ensureThread, Provider.ensureThreadError(new Error(childError))),
      ]),
      Story.emit(Provider.turnCompleted(parent)),
      Story.advance("30 seconds"),

      Story.turnStarts(parent),
      Story.emit(Provider.turnCompleted(parent)),
      Story.projection(parent, (p) => {
        assert.isFalse(failNextRead, "the injected read failed once");
        const task = p.subagents[0];
        assert.isDefined(task);
        assert.equal(task.status, "failed");
        assert.equal(task.result, childError);
        assert.isTrue(
          p.messages.some((message) => message.delegatedCompletion?.taskIds.includes(task.id)),
        );
      }),
    );
  });

  it.effect(
    "retries a delegated completion wake after backoff when the delivery run fails before its prompt lands",
    () => {
      const parent = Thread.ref("wake-retry-parent");
      const child = Thread.ref("wake-retry-child");
      const startStory = Story.make({ name: "delegated-wake-start-retry" });
      return startStory(
        Story.runningTurn(parent, "Delegate work"),
        Story.when(Thread.delegate(parent, "Run checks", { as: child, completionWake: "always" })),
        Story.turnStarts(child, /Run checks/),
        Story.emit(Provider.turnCompleted(parent)),

        Story.emit(Provider.assistantMessage(child, "CHECKS_PASSED")),
        Story.emit(Provider.turnCompleted(child)),

        // First wake run fails before the provider accepts the prompt.
        Story.call(Provider.startTurn, { threadId: parent, text: /CHECKS_PASSED/ }),
        Story.fail(Provider.startTurn, Provider.startError("transient session busy")),

        // Still claimed (not falsely marked delivered) while waiting for backoff.
        Story.runs(parent, ["completed", "failed"]),
        Story.projection(parent, (p) => {
          const task = p.subagents[0];
          assert.isDefined(task);
          assert.equal(task.completionDelivery?.state, "claimed");
        }),

        // After 5s backoff, the retry wake starts and delivers the child result.
        Story.advance("5 seconds"),
        Story.turnStarts(parent, /CHECKS_PASSED/),
        Story.emit(Provider.turnCompleted(parent)),

        Story.runs(parent, ["completed", "failed", "completed"]),
        Story.projection(parent, (p) => {
          const task = p.subagents[0];
          assert.isDefined(task);
          assert.equal(task.completionDelivery?.state, "delivered");
        }),
      );
    },
  );

  it.effect(
    "stops retrying a delegated completion wake after the retry budget is exhausted",
    () => {
      const parent = Thread.ref("wake-retry-cap-parent");
      const child = Thread.ref("wake-retry-cap-child");
      const capStory = Story.make({ name: "delegated-wake-start-retry-cap" });
      return capStory(
        Story.runningTurn(parent, "Delegate work"),
        Story.when(Thread.delegate(parent, "Run checks", { as: child, completionWake: "always" })),
        Story.turnStarts(child, /Run checks/),
        Story.emit(Provider.turnCompleted(parent)),

        Story.emit(Provider.assistantMessage(child, "CHECKS_PASSED")),
        Story.emit(Provider.turnCompleted(child)),

        // Attempt 1 fails -> 5s backoff.
        Story.call(Provider.startTurn, { threadId: parent, text: /CHECKS_PASSED/ }),
        Story.fail(
          Provider.startTurn,
          Provider.startError("transient failure 1", { refusedBeforePrompt: true }),
        ),
        Story.advance("5 seconds"),

        // Attempt 2 fails -> 30s backoff.
        Story.call(Provider.startTurn, { threadId: parent, text: /CHECKS_PASSED/ }),
        Story.fail(
          Provider.startTurn,
          Provider.startError("transient failure 2", { refusedBeforePrompt: true }),
        ),
        Story.advance("30 seconds"),

        // Attempt 3 fails -> budget exhausted, no further retry.
        Story.call(Provider.startTurn, { threadId: parent, text: /CHECKS_PASSED/ }),
        Story.fail(
          Provider.startTurn,
          Provider.startError("transient failure 3", { refusedBeforePrompt: true }),
        ),
        Story.advance("10 minutes"),

        Story.runs(parent, ["completed", "failed", "failed", "failed"]),
        Story.projection(parent, (p) => {
          const task = p.subagents[0];
          assert.isDefined(task);
          assert.equal(task.completionDelivery?.state, "delivered");
        }),
      );
    },
  );

  it.effect(
    "does not retry a delegated completion wake that failed after the provider accepted its prompt",
    () => {
      const parent = Thread.ref("wake-delivered-fail-parent");
      const child = Thread.ref("wake-delivered-fail-child");
      const deliveredFailStory = Story.make({ name: "delegated-wake-delivered-fail" });
      return deliveredFailStory(
        Story.runningTurn(parent, "Delegate work"),
        Story.when(Thread.delegate(parent, "Run checks", { as: child, completionWake: "always" })),
        Story.turnStarts(child, /Run checks/),
        Story.emit(Provider.turnCompleted(parent)),

        Story.emit(Provider.assistantMessage(child, "CHECKS_PASSED")),
        Story.emit(Provider.turnCompleted(child)),

        Story.turnStarts(parent, /CHECKS_PASSED/),
        Story.emit(Provider.turnFailed(parent, { message: "mid-turn provider failure" })),
        Story.advance("1 minute"),

        Story.runs(parent, ["completed", "failed"]),
        Story.projection(parent, (p) => {
          const task = p.subagents[0];
          assert.isDefined(task);
          assert.equal(task.completionDelivery?.state, "delivered");
        }),
      );
    },
  );
});

// t4 fork (AI-856)
describe("A delegated child that a usage limit stops [AI-856]", () => {
  const parent = Thread.ref("limit-parent");
  const child = Thread.ref("limit-child");
  const RESUME = "Continue where you left off.";
  const ANSWER = /\[completed\]:\nREVIEWED$/;
  const PROVIDER_LINE = "You've hit your weekly limit · resets Jan 2, 12pm (America/Los_Angeles)";

  /** A server that resumes limited threads by itself. Every story stops its helper at 7:13 AM PT. */
  const limitServer = Effect.fn("limitServer")(function* (
    options: Pick<StoryOptions, "name" | "databaseLayer" | "launchQueue"> & {
      readonly provider?: "codex" | "claudeAgent";
      readonly autoResume?: boolean;
      readonly backgroundWork?: boolean;
      /** Each helper has a process of its own, as with Claude. */
      readonly ownProcess?: boolean;
    } = {},
  ) {
    const {
      provider = "codex",
      autoResume = true,
      backgroundWork = false,
      ownProcess = false,
      ...storyOptions
    } = options;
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
    const sweep = limitSweep(settings);
    const story = Story.make({
      name: "delegated-limit",
      ...storyOptions,
      serverSettings: settings,
      providers: {
        [provider]: {
          driver: provider,
          ...(backgroundWork ? { hasPendingBackgroundWork: Effect.succeed(true) } : {}),
          ...(ownProcess
            ? { capabilities: { sessions: { supportsMultipleProviderThreadsPerSession: false } } }
            : {}),
        },
      },
    });
    return { story, settings, sweep };
  });

  const atStopTime = Effect.fn("atStopTime")(function* <A, E, R>(test: Effect.Effect<A, E, R>) {
    yield* TestClock.setTime(Date.parse("2027-01-01T15:13:00.000Z"));
    yield* Effect.acquireRelease(Effect.sync(resetResumePace), () => Effect.sync(resetResumePace));
    return yield* test;
  }, Effect.scoped);

  const delegates = [
    ...Story.runningTurn(parent, "Delegate a review"),
    Story.when(
      Thread.delegate(parent, "Review the change", { as: child, completionWake: "always" }),
    ),
    ...Story.turnStarts(child),
    Story.emit(Provider.turnCompleted(parent)),
  ];
  const stops = (resetInMinutes: number) =>
    Story.emit(
      Provider.turnFailed(child, {
        class: "usage_limit",
        message: PROVIDER_LINE,
        resetInMs: resetInMinutes * 60_000,
      }),
    );
  const wakes = (text: RegExp) => [
    ...Story.turnStarts(parent, text),
    Story.emit(Provider.turnCompleted(parent)),
  ];
  const answers = (from: ThreadId = child, text = "REVIEWED") => [
    Story.emit(Provider.assistantMessage(from, text)),
    Story.emit(Provider.turnCompleted(from)),
    ...wakes(new RegExp(`\\[completed\\]:\\n${text}$`)),
  ];
  /** Every message the parent got about its helper so far. */
  const told = (...expected: ReadonlyArray<RegExp>) =>
    Story.projection(parent, ({ messages, subagents }) => {
      const texts = messages.flatMap((message) =>
        message.delegatedCompletion === undefined ? [] : [message.text],
      );
      assert.lengthOf(texts, expected.length, texts.join("\n\n"));
      expected.forEach((text, index) => assert.match(texts[index]!, text));
      // Each message is about its own task, and one the parent heard nothing about is still open.
      assert.deepEqual(
        subagents.slice(0, expected.length).filter((task) => task.result === null),
        [],
      );
      assert.deepEqual(
        subagents.slice(expected.length).filter((task) => task.result !== null),
        [],
      );
    });

  /** Another agent waits for the helper's stopped run and the work it leads to. */
  const parentWait = () => {
    let waiting: Fiber.Fiber<
      ThreadManagementService.ThreadManagementWaitResult,
      ThreadManagementService.ThreadManagementError
    >;
    return {
      starts: Story.server(
        "a wait for the helper starts",
        Effect.gen(function* () {
          const threads = yield* ThreadManagementService.ThreadManagementService;
          const { thread, subagents } = yield* threads.getThreadProjection(parent);
          const threadId = subagents.at(-1)!.childThreadId!;
          waiting = yield* threads
            .waitForThread({
              projectId: thread.projectId,
              threadId,
              runId: (yield* threads.getThreadProjection(threadId)).runs.at(-1)!.id,
              timeoutMs: 60 * 60_000,
              untilDelegatedWorkSettled: true,
            })
            .pipe(Effect.forkDetach);
        }),
      ),
      endsWith: (status: "completed" | "failed") =>
        Story.server(
          `the wait ends with the ${status} run`,
          Effect.gen(function* () {
            const { timedOut, resultRun } = yield* Fiber.join(waiting);
            assert.deepEqual([timedOut, resultRun?.status], [false, status]);
          }),
        ),
    };
  };

  it.effect.each([{ task: "its first task" }, { task: "a follow-up" }])(
    "tells its parent only the answer of $task once T3 resumed it, also after a second stop",
    ({ task }) =>
      Effect.gen(function* () {
        const { story, sweep } = yield* limitServer();
        const earlier = task === "a follow-up" ? [/FIRST_ANSWER/] : [];
        const wait = parentWait();
        yield* story(
          ...delegates,
          ...(task === "a follow-up"
            ? [
                ...answers(child, "FIRST_ANSWER"),
                Story.when(
                  Thread.send(child, "Check the tests too", {
                    createdBy: "agent",
                    creationSource: "mcp",
                    senderThreadId: parent,
                  }),
                ),
                ...Story.turnStarts(child),
              ]
            : []),
          stops(1),
          told(...earlier),
          wait.starts,
          sweep,
          Story.advance("1 minute"),
          sweep,
          ...Story.turnStarts(child, RESUME),
          // The first stop's 5 minutes end while the helper works.
          Story.advance("5 minutes"),
          told(...earlier),
          stops(1),
          Story.advance("299 seconds"),
          told(...earlier),
          sweep,
          sweep,
          ...Story.turnStarts(child, RESUME),
          ...answers(),
          Story.advance("10 minutes"),
          told(...earlier, ANSWER),
          Story.projection(parent, ({ subagents }) =>
            assert.deepEqual(
              subagents.map(({ status }) => status),
              [...earlier.map(() => "completed" as const), "completed"],
            ),
          ),
          wait.endsWith("completed"),
        );
      }).pipe(atStopTime),
  );

  it.effect("tells its parent once when no resume comes within 5 minutes", () =>
    Effect.gen(function* () {
      const { story, sweep } = yield* limitServer();
      const wait = parentWait();
      const due =
        /\[failed\]:\n.* T3 resumes it by itself as soon as it can \(it was due at about 7:14 AM PT\), and its answer then comes as a new message\./;
      yield* story(
        ...delegates,
        stops(1),
        wait.starts,
        Story.advance("299 seconds"),
        told(),
        Story.advance("1 second"),
        ...wakes(due),
        wait.endsWith("failed"),
        Story.advance("10 minutes"),
        told(due),
        sweep,
        sweep,
        ...Story.turnStarts(child, RESUME),
        ...answers(),
        told(due, ANSWER),
      );
    }).pipe(atStopTime),
  );

  const waitsForTests = Story.emit(
    Provider.backgroundTasks(child, [{ taskId: "tests", kind: "command", awaited: true }]),
  );
  const notice = (text: string, kind: "command" | "monitor" = "command") =>
    Story.when(
      Thread.queue(child, text, {
        createdBy: "agent",
        creationSource: "provider",
        notification: {
          source: { kind },
          outcome: kind === "monitor" ? "updated" : "completed",
          summary: text,
        },
      }),
    );
  const testsNotice = notice("TESTS ENDED");
  const noTestsLeft = Story.emit(Provider.backgroundTasks(child, []));
  /** The command ends and its notice queues behind the stop. */
  const testsEnd = [noTestsLeft, testsNotice];
  /** As with Claude, whose ended command stays in the list until its notice is read. */
  const testsEndOwed = Story.emit(
    Provider.backgroundTasks(child, [
      { taskId: "tests", kind: "command", awaited: true, ended: true },
    ]),
  );
  const testsNoticeRead = [...Story.turnStarts(child, "TESTS ENDED"), noTestsLeft];
  const grandchild = Thread.ref("limit-grandchild");
  const delegatesPart = [
    Story.when(
      Thread.delegate(child, "Check one part", { as: grandchild, completionWake: "always" }),
    ),
    ...Story.turnStarts(grandchild),
  ];
  const partEnds = [
    Story.emit(Provider.assistantMessage(grandchild, "PART_OK")),
    Story.emit(Provider.turnCompleted(grandchild)),
  ];
  const DUE_IN_AN_HOUR =
    /\[failed\]:\nIt stopped at a usage limit\. T3 resumes it by itself at about 8:13 AM PT, and its answer then comes as a new message\./;

  const followUp = [
    ...answers(child, "FIRST_ANSWER"),
    Story.when(
      Thread.send(child, "Check the tests too", {
        createdBy: "agent",
        creationSource: "mcp",
        senderThreadId: parent,
      }),
    ),
    ...Story.turnStarts(child),
  ];
  const says = (text: string) => [
    Story.emit(Provider.assistantMessage(child, text)),
    Story.emit(Provider.turnCompleted(child)),
  ];

  it.effect.each([
    { task: "its first task", lastWord: "REVIEWED" },
    { task: "its first task", lastWord: null },
    { task: "a follow-up", lastWord: "REVIEWED" },
  ] as const)(
    "tells its parent of a long stop once the command that $task left running ends, and the answer once (after the notice it says: $lastWord)",
    ({ task, lastWord }) =>
      Effect.gen(function* () {
        const { story, sweep } = yield* limitServer({ ownProcess: true, backgroundWork: true });
        const wait = parentWait();
        const earlier = task === "a follow-up" ? [/FIRST_ANSWER/] : [];
        yield* story(
          ...delegates,
          ...(task === "a follow-up" ? followUp : []),
          waitsForTests,
          wait.starts,
          stops(60),
          sweep,
          Story.advance("6 minutes"),
          told(...earlier),
          testsEndOwed,
          ...wakes(DUE_IN_AN_HOUR),
          wait.endsWith("failed"),
          testsNotice,
          Story.advance("54 minutes"),
          told(...earlier, DUE_IN_AN_HOUR),
          sweep,
          // After a long stop, T3 puts a note about the time in front.
          ...Story.turnStarts(child, /Continue where you left off\./),
          ...says(lastWord === null ? "REVIEWED" : "WAITING FOR TESTS"),
          ...testsNoticeRead,
          ...(lastWord === null ? [] : [Story.emit(Provider.assistantMessage(child, lastWord))]),
          Story.emit(Provider.turnCompleted(child)),
          ...wakes(ANSWER),
          Story.advance("10 minutes"),
          told(...earlier, DUE_IN_AN_HOUR, ANSWER),
        );
      }).pipe(atStopTime),
  );

  const dashboardResume = Story.server(
    "the dashboard resumes the helper",
    Effect.gen(function* () {
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const { subagents } = yield* threads.getThreadProjection(parent);
      const shell = yield* threads.getThreadShell(subagents[0]!.childThreadId!);
      assert.deepEqual(yield* T4Http.resumeOnPace([shell!]), [shell!.id]);
    }).pipe(
      Effect.provide(
        T4Delivery.layer.pipe(
          Layer.provideMerge(T4Store.layer.pipe(Layer.provide(T4Sql.layerMemory))),
          Layer.provideMerge(NodeCrypto.layer),
        ),
      ),
    ),
  );

  it.effect.each([
    { task: "its first task", resumedBy: "T3" },
    { task: "a follow-up", resumedBy: "T3" },
    { task: "a follow-up", resumedBy: "the dashboard" },
  ] as const)(
    "tells its parent only the answer when the command that $task left running outlasts the reset (resumed by $resumedBy)",
    ({ task, resumedBy }) =>
      Effect.gen(function* () {
        const { story, sweep } = yield* limitServer({ ownProcess: true, backgroundWork: true });
        const earlier = task === "a follow-up" ? [/FIRST_ANSWER/] : [];
        yield* story(
          ...delegates,
          ...(task === "a follow-up" ? followUp : []),
          waitsForTests,
          stops(60),
          sweep,
          Story.advance("60 minutes"),
          resumedBy === "T3" ? sweep : dashboardResume,
          ...Story.turnStarts(child, /Continue where you left off\./),
          ...says("WAITING FOR TESTS"),
          Story.advance("1 minute"),
          told(...earlier),
          testsEndOwed,
          testsNotice,
          ...testsNoticeRead,
          ...answers(),
          Story.advance("10 minutes"),
          told(...earlier, ANSWER),
        );
      }).pipe(atStopTime),
  );

  it.effect.each(
    (["its first task", "a follow-up"] as const).flatMap((task) =>
      (["another command's notice", "its own helper's result", "a Monitor update"] as const).map(
        (wokenBy) => ({ task, wokenBy }),
      ),
    ),
  )(
    "tells its parent only the answer of $task when the limit stops a run that $wokenBy started, and an earlier command outlasts the reset",
    ({ task, wokenBy }) =>
      Effect.gen(function* () {
        const { story, sweep } = yield* limitServer({ backgroundWork: true });
        const earlier = task === "a follow-up" ? [/FIRST_ANSWER/] : [];
        yield* story(
          ...delegates,
          ...(task === "a follow-up" ? followUp : []),
          ...(wokenBy === "its own helper's result" ? delegatesPart : []),
          waitsForTests,
          ...says("WAITING FOR ALL OF IT"),
          ...(wokenBy === "its own helper's result"
            ? [...partEnds, ...Story.turnStarts(child, /PART_OK/)]
            : [
                notice("LINT SAYS", wokenBy === "a Monitor update" ? "monitor" : "command"),
                ...Story.turnStarts(child, "LINT SAYS"),
              ]),
          stops(60),
          sweep,
          Story.advance("60 minutes"),
          sweep,
          ...Story.turnStarts(child, /Continue where you left off\./),
          ...says("WAITING FOR TESTS"),
          Story.advance("1 minute"),
          told(...earlier),
          testsEndOwed,
          testsNotice,
          ...testsNoticeRead,
          ...answers(),
          Story.advance("10 minutes"),
          told(...earlier, ANSWER),
        );
      }).pipe(atStopTime),
  );

  it.effect.each([{ stopped: "a Monitor update" }, { stopped: "another follow-up" }] as const)(
    "keeps a follow-up open that waits for its command when the limit stops the run of $stopped",
    ({ stopped }) =>
      Effect.gen(function* () {
        const { story, sweep } = yield* limitServer({ backgroundWork: true });
        const other = stopped === "another follow-up";
        const settled = (...expected: ReadonlyArray<boolean>) =>
          Story.projection(parent, ({ subagents }) =>
            assert.deepEqual(
              subagents.map(({ result }) => result !== null),
              expected,
            ),
          );
        const open = settled(true, false, ...(other ? [true] : []));
        yield* story(
          ...delegates,
          ...followUp,
          waitsForTests,
          ...says("WAITING FOR TESTS"),
          ...(other
            ? [
                Story.when(
                  Thread.send(child, "And the docs", {
                    createdBy: "agent",
                    creationSource: "mcp",
                    senderThreadId: parent,
                  }),
                ),
              ]
            : [notice("ONE CHECK LEFT", "monitor")]),
          ...Story.turnStarts(child),
          stops(60),
          ...(other ? wakes(DUE_IN_AN_HOUR) : []),
          open,
          sweep,
          Story.advance("6 minutes"),
          // Its command ends, and the notice waits for the reset.
          testsEndOwed,
          testsNotice,
          open,
          Story.advance("54 minutes"),
          sweep,
          ...Story.turnStarts(child, /Continue where you left off\./),
          ...says("DOCS CHECKED"),
          ...(other ? wakes(/\[completed\]:\nDOCS CHECKED$/) : []),
          ...testsNoticeRead,
          ...answers(),
          Story.advance("10 minutes"),
          settled(true, true, ...(other ? [true, true] : [])),
        );
      }).pipe(atStopTime),
  );

  it.effect.each([{ owed: true }, { owed: false }])(
    "keeps its process after a long stop only for the notice of a command that is still in it: $owed",
    ({ owed }) =>
      Effect.gen(function* () {
        const { story } = yield* limitServer({ ownProcess: true });
        yield* story(
          ...delegates,
          ...(owed ? [waitsForTests] : []),
          stops(60),
          ...(owed ? [testsEndOwed] : []),
          ...wakes(DUE_IN_AN_HOUR),
          Story.projection(child, ({ providerSessions }) =>
            assert.deepEqual(
              providerSessions.map(({ status }) => status),
              owed ? ["ready"] : [],
            ),
          ),
        );
      }).pipe(atStopTime),
  );

  it.effect.each([{ resumed: true }, { resumed: false }])(
    "with a notice behind a short stop, tells its parent the answer once (resumed within 5 minutes: $resumed)",
    ({ resumed }) =>
      Effect.gen(function* () {
        const { story, sweep } = yield* limitServer();
        const due = /\[failed\]:\n.* \(it was due at about 7:14 AM PT\)/;
        yield* story(
          ...delegates,
          waitsForTests,
          stops(1),
          ...testsEnd,
          Story.advance("1 minute"),
          told(),
          ...(resumed ? [] : [Story.advance("4 minutes"), ...wakes(due), told(due)]),
          sweep,
          sweep,
          ...Story.turnStarts(child, RESUME),
          Story.emit(Provider.assistantMessage(child, "WAITING FOR TESTS")),
          Story.emit(Provider.turnCompleted(child)),
          ...Story.turnStarts(child, "TESTS ENDED"),
          ...answers(),
          Story.advance("10 minutes"),
          told(...(resumed ? [] : [due]), ANSWER),
        );
      }).pipe(atStopTime),
  );

  it.effect("keeps its answer when a Monitor update waited behind a long stop", () =>
    Effect.gen(function* () {
      const { story, sweep } = yield* limitServer();
      yield* story(
        ...delegates,
        stops(60),
        ...wakes(DUE_IN_AN_HOUR),
        sweep,
        Story.when(
          Thread.queue(child, "TWO CHECKS LEFT", {
            createdBy: "agent",
            creationSource: "provider",
            notification: {
              source: { kind: "monitor" },
              outcome: "updated",
              summary: "TWO CHECKS LEFT",
            },
          }),
        ),
        Story.advance("60 minutes"),
        sweep,
        ...Story.turnStarts(child, /Continue where you left off\./),
        Story.emit(Provider.assistantMessage(child, "REVIEWED")),
        Story.emit(Provider.turnCompleted(child)),
        ...Story.turnStarts(child, "TWO CHECKS LEFT"),
        Story.emit(Provider.assistantMessage(child, "NOTHING NEW")),
        Story.emit(Provider.turnCompleted(child)),
        ...wakes(ANSWER),
        Story.advance("10 minutes"),
        told(DUE_IN_AN_HOUR, ANSWER),
      );
    }).pipe(atStopTime),
  );

  // The result of a helper's own delegated task starts the helper at once, also before the reset.
  it.effect.each([{ stopsAgain: false }, { stopsAgain: true }])(
    "waits for its own helper after a long stop, which starts it at once (stopped again: $stopsAgain)",
    ({ stopsAgain }) =>
      Effect.gen(function* () {
        const { story, sweep } = yield* limitServer();
        yield* story(
          ...delegates,
          ...delegatesPart,
          stops(60),
          Story.advance("6 minutes"),
          told(),
          ...partEnds,
          ...Story.turnStarts(child, /PART_OK/),
          ...(stopsAgain
            ? [
                stops(54),
                ...wakes(DUE_IN_AN_HOUR),
                sweep,
                Story.advance("54 minutes"),
                sweep,
                ...Story.turnStarts(child, /Continue where you left off\./),
              ]
            : []),
          ...answers(),
          Story.advance("10 minutes"),
          told(...(stopsAgain ? [DUE_IN_AN_HOUR] : []), ANSWER),
        );
      }).pipe(atStopTime),
  );

  it.effect.each([{ result: "read" }, { result: "queued" }] as const)(
    "tells its parent at once when its own helper ended before a long stop, and the answer once (result: $result)",
    ({ result }) =>
      Effect.gen(function* () {
        const { story, sweep } = yield* limitServer();
        yield* story(
          ...delegates,
          ...delegatesPart,
          ...partEnds,
          Story.call(Provider.steerTurn, { threadId: child, text: /PART_OK/ }),
          result === "read"
            ? Story.succeed(Provider.steerTurn)
            : Story.fail(Provider.steerTurn, Provider.steerDeclined()),
          stops(60),
          ...wakes(DUE_IN_AN_HOUR),
          sweep,
          Story.advance("60 minutes"),
          told(DUE_IN_AN_HOUR),
          sweep,
          ...Story.turnStarts(child, /Continue where you left off\./),
          ...(result === "read"
            ? []
            : [...says("WAITING FOR THE PART"), ...Story.turnStarts(child, /PART_OK/)]),
          ...answers(),
          Story.advance("10 minutes"),
          told(DUE_IN_AN_HOUR, ANSWER),
        );
      }).pipe(atStopTime),
  );

  it.effect.each([
    { task: "its first task", ends: "before" },
    { task: "its first task", ends: "after" },
    { task: "a follow-up", ends: "before" },
    { task: "a follow-up", ends: "after" },
  ] as const)(
    "with one result of its own helpers queued behind a long stop, tells its parent the answer of $task once (the other ends $ends the reset)",
    ({ task, ends }) =>
      Effect.gen(function* () {
        const second = Thread.ref("limit-second-grandchild");
        const secondEnds = [
          Story.emit(Provider.assistantMessage(second, "SECOND_OK")),
          Story.emit(Provider.turnCompleted(second)),
        ];
        const earlier = task === "a follow-up" ? [/FIRST_ANSWER/] : [];
        const { story, sweep } = yield* limitServer();
        yield* story(
          ...delegates,
          ...(task === "a follow-up" ? followUp : []),
          ...delegatesPart,
          Story.when(
            Thread.delegate(child, "Check the other part", {
              as: second,
              completionWake: "always",
            }),
          ),
          ...Story.turnStarts(second),
          ...partEnds,
          Story.call(Provider.steerTurn, { threadId: child, text: /PART_OK/ }),
          Story.fail(Provider.steerTurn, Provider.steerDeclined()),
          stops(60),
          sweep,
          Story.advance("6 minutes"),
          told(...earlier),
          ...(ends === "before" ? [...secondEnds, ...wakes(DUE_IN_AN_HOUR)] : []),
          Story.advance("54 minutes"),
          sweep,
          ...Story.turnStarts(child, /Continue where you left off\./),
          ...says("WAITING FOR THE PARTS"),
          ...(ends === "before"
            ? Story.turnStarts(child, /PART_OK[^]*SECOND_OK/)
            : [
                ...Story.turnStarts(child, /PART_OK/),
                ...says("WAITING FOR THE SECOND"),
                Story.advance("1 minute"),
                ...secondEnds,
                ...Story.turnStarts(child, /SECOND_OK/),
              ]),
          ...answers(),
          Story.advance("10 minutes"),
          told(...earlier, ...(ends === "before" ? [DUE_IN_AN_HOUR] : []), ANSWER),
        );
      }).pipe(atStopTime),
  );

  /** Two accounts. `useUp` marks one of them used up for the next 3 hours. */
  const twoAccounts = Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const root = yield* fs.makeTempDirectoryScoped({ prefix: "t4-limit-accounts-" });
    const keys = ["acct-1", "acct-2"];
    for (const key of keys) {
      yield* fs.writeFileString(`${root}/${key}.token`, "token");
      yield* fs.makeDirectory(`${root}/${key}`);
      yield* fs.writeFileString(`${root}/${key}/auth.json`, '{"OPENAI_API_KEY":"test"}');
    }
    yield* fs.writeFileString(
      `${root}/codex.json`,
      `{"accounts":[${keys.map((key) => `{"key":"${key}","home":"${root}/${key}"}`).join(",")}]}`,
    );
    const resetState = Effect.sync(() => {
      resetClaudeAccountState();
      resetCodexAccountState();
    });
    yield* Effect.acquireRelease(
      Effect.sync(() => {
        vi.stubEnv("T4_CLAUDE_ACCOUNTS", keys.map((key) => `${root}/${key}.token`).join(","));
        vi.stubEnv("CLAUDE_CONFIG_DIR", root);
        vi.stubEnv("T4_CODEX_ACCOUNTS_FILE", `${root}/codex.json`);
      }).pipe(Effect.andThen(resetState)),
      () => Effect.sync(() => vi.unstubAllEnvs()).pipe(Effect.andThen(resetState)),
    );
    return (...used: ReadonlyArray<string>) =>
      Story.server(
        `${used.join(" and ")} used up`,
        Effect.gen(function* () {
          const until = (yield* Clock.currentTimeMillis) + 180 * 60_000;
          yield* fs.writeFileString(
            `${root}/state.json`,
            `{"exhaustedUntil":{${used.map((key) => `"${key}":${until}`).join(",")}}}`,
          );
        }),
      );
  }).pipe(Effect.provide(NodeServices.layer));

  it.effect.each([
    {
      stop: "resets tomorrow",
      resetInMinutes: 30 * 60,
      note: "It stopped at a usage limit. T3 resumes it by itself at about Jan 2, 1:13 PM PT, and its answer then comes as a new message. To use another model now, first stop this one with `task_cancel`.",
      resumedBy: "T3",
    },
    {
      stop: "comes while automatic resume is off",
      autoResume: false,
      resetInMinutes: 1,
      note: "It stopped at a usage limit and will not go on by itself.",
      resumedBy: "the dashboard",
    },
    {
      stop: "uses up the last account",
      provider: "claudeAgent",
      resetInMinutes: 1,
      note: "It stopped at a usage limit. T3 resumes it by itself at about 10:13 AM PT, and its answer then comes as a new message. To use another model now, first stop this one with `task_cancel`.",
      resumedBy: null,
    },
  ] as const)(
    "tells its parent at once about a limit that $stop, and later the answer",
    ({ resetInMinutes, note, resumedBy, ...server }) =>
      Effect.gen(function* () {
        const { story, sweep } = yield* limitServer(server);
        const usedUp = resumedBy === null ? [(yield* twoAccounts)("acct-1", "acct-2")] : [];
        const stopped = new RegExp(
          `\\[failed\\]:\\n${RegExp.escape(note)}\n\nLast assistant message before the run failed:\n\nHALF DONE$`,
        );
        yield* story(
          ...delegates,
          Story.emit(Provider.assistantMessage(child, "HALF DONE")),
          Story.emit(Provider.assistantMessage(child, PROVIDER_LINE)),
          ...usedUp,
          stops(resetInMinutes),
          ...wakes(stopped),
          sweep,
          Story.advance(`${resetInMinutes} minutes`),
          ...(resumedBy === null
            ? [Story.advance("10 minutes"), told(stopped)]
            : [
                resumedBy === "T3" ? sweep : dashboardResume,
                ...Story.turnStarts(child),
                ...answers(),
                told(stopped, ANSWER),
              ]),
        );
      }).pipe(atStopTime),
  );

  it.effect.each([
    { ended: "automatic resume is switched off" },
    { ended: "the helper is stopped by hand" },
    { ended: "the helper is settled by hand" },
  ] as const)("tells its parent at once when $ended before the resume", ({ ended }) =>
    Effect.gen(function* () {
      const { story, settings, sweep } = yield* limitServer();
      const stopped = /\[failed\]:\nIt stopped at a usage limit and will not go on by itself\.$/;
      yield* story(
        ...delegates,
        stops(1),
        sweep,
        told(),
        ended === "automatic resume is switched off"
          ? Story.server(ended, settings.updateSettings({ autoResumeLimitedThreads: false }))
          : Story.when(
              ended === "the helper is stopped by hand" ? Thread.stop(child) : Thread.settle(child),
            ),
        ...wakes(stopped),
        Story.advance("10 minutes"),
        sweep,
        told(stopped),
        Story.runs(child, ["failed"]),
      );
    }).pipe(atStopTime),
  );

  it.effect.each([
    { resumed: true, notice: false },
    { resumed: false, notice: false },
    { resumed: true, notice: true },
    { resumed: false, notice: true },
  ])(
    "keeps its 5 minutes over a T3 restart (resumed in them: $resumed, a notice waits: $notice)",
    ({ resumed, notice }) =>
      Effect.gen(function* () {
        const databaseLayer = Layer.succeedContext(
          yield* Layer.build(SqlitePersistence.layerMemory),
        );
        let helper: ThreadId = child;
        const before = yield* limitServer({ databaseLayer });
        yield* before.story(
          ...delegates,
          ...(notice ? [waitsForTests] : []),
          stops(1),
          before.sweep,
          ...(notice ? testsEnd : []),
          Story.advance("2 minutes"),
          Story.projection(parent, ({ subagents }) => {
            helper = subagents[0]!.childThreadId!;
          }),
        );
        const { story, sweep } = yield* limitServer({ name: "restarted", databaseLayer });
        const due = /\[failed\]:\n.* \(it was due at about 7:14 AM PT\)/;
        yield* story(
          Story.reconcile("startup"),
          Story.advance("179 seconds"),
          told(),
          ...(resumed
            ? [
                sweep,
                ...Story.turnStarts(helper, RESUME),
                Story.advance("10 minutes"),
                ...answers(helper),
                told(ANSWER),
              ]
            : [Story.advance("1 second"), ...wakes(due), told(due)]),
        );
      }).pipe(atStopTime),
  );

  // AI-877: a resume at the reset goes where the pace has room, its own account first.
  it.effect.each([
    { ranOn: "acct-1", others: 2, backgroundWork: false, account: "acct-1" },
    { ranOn: "acct-1", others: 3, backgroundWork: false, account: "acct-2" },
    { ranOn: "acct-1", others: 3, backgroundWork: true, account: "acct-1" },
    { ranOn: "acct-2", others: 0, backgroundWork: false, account: "acct-2" },
  ])(
    "resumes its helper of $ranOn on $account after $others other starts (background work: $backgroundWork)",
    ({ ranOn, others, backgroundWork, account }) =>
      Effect.gen(function* () {
        const { story, sweep } = yield* limitServer({ backgroundWork });
        const useUp = yield* twoAccounts;
        yield* story(
          ...(ranOn === "acct-2" ? [useUp("acct-1")] : []),
          ...delegates,
          useUp(),
          stops(3),
          sweep,
          Story.advance("3 minutes"),
          Story.server(
            "other starts on the first account",
            Effect.gen(function* () {
              const now = yield* Clock.currentTimeMillis;
              for (const other of ["1", "2", "3"].slice(0, others))
                takeStart({ threadId: other, instanceId: "codex", model: "test-model" }, now);
            }),
          ),
          sweep,
          ...Story.turnStarts(child, RESUME),
          Story.projection(child, ({ providerThreads }) =>
            assert.equal(
              providerThreads[0]?.providerSessionId,
              ProviderSessionId.make(`provider-session:codex:t4-acct:${account}`),
            ),
          ),
        );
      }).pipe(atStopTime),
  );

  // t4 fork (AI-914)
  it.effect(
    "the saved copy of its box keeps the conversation of a helper a limit stopped, not a closed one's",
    () =>
      Effect.gen(function* () {
        const { story } = yield* limitServer();
        const fs = yield* FileSystem.FileSystem;
        const worktreePath = yield* fs.makeTempDirectoryScoped({ prefix: "t4-helper-box-" });
        const read = (check: (found: ReadonlyArray<SessionBoxConversation>) => void) =>
          Story.server(
            "the box asks for its helpers' conversations",
            Effect.gen(function* () {
              const threads = yield* ThreadManagementService.ThreadManagementService;
              const { thread } = yield* threads.getThreadProjection(parent);
              check(yield* readHelperConversations({ threadId: thread.id, worktreePath }));
            }),
          );
        yield* story(
          Story.when(Thread.create(parent, { worktreePath })),
          // Without the step that creates the parent outside a worktree.
          ...delegates.slice(1),
          stops(180),
          ...wakes(/\[failed\]:/),
          read((found) => {
            assert.deepEqual(
              found.map(({ driver }) => driver),
              ["codex"],
            );
            assert.isNotEmpty(found[0]?.nativeSessionId);
          }),
          Story.when(Thread.settle(child)),
          Story.call(Provider.unloadThread, { threadId: child }),
          Story.succeed(Provider.unloadThread),
          read((found) => assert.isEmpty(found)),
        );
      }).pipe(atStopTime, Effect.provide(NodeServices.layer)),
  );

  // t4 fork (AI-932)
  it.effect.each(["codex", "claudeAgent"] as const)(
    "does not hold a %s helper whose accounts are used up for hours: its parent hears it at once",
    (provider) =>
      Effect.gen(function* () {
        const { story, sweep } = yield* limitServer({ provider, launchQueue: true });
        const useUp = yield* twoAccounts;
        const usedUp =
          /\[failed\]:\nIt stopped at a usage limit\. T3 resumes it by itself at about 10:13 AM PT, and its answer then comes as a new message\./;
        yield* story(
          ...Story.runningTurn(parent, "Delegate a review"),
          useUp("acct-1", "acct-2"),
          Story.when(
            Thread.delegate(parent, "Review the change", { as: child, completionWake: "always" }),
          ),
          // The parent hears it while it still works.
          Story.call(Provider.steerTurn, { threadId: parent, text: usedUp }),
          Story.succeed(Provider.steerTurn),
          Story.emit(Provider.turnCompleted(parent)),
          Story.runs(child, ["failed"]),
          sweep,
          Story.advance("180 minutes"),
          sweep,
          // It never started, so what it goes on with is its task.
          ...Story.turnStarts(child, /Review the change/),
          ...answers(),
          told(usedUp, ANSWER),
        );
      }).pipe(atStopTime),
  );

  // t4 fork (AI-856)
  it.effect.each([
    { task: "its first task", otherCommand: false },
    { task: "its first task", otherCommand: true },
    { task: "a follow-up", otherCommand: false },
    { task: "a follow-up", otherCommand: true },
  ])(
    "tells its parent of the limit that refuses the start of a command's notice, not what $task said before it (another command runs: $otherCommand)",
    ({ task, otherCommand }) =>
      Effect.gen(function* () {
        const { story, sweep } = yield* limitServer({ launchQueue: true });
        const useUp = yield* twoAccounts;
        const earlier = task === "a follow-up" ? [/FIRST_ANSWER/] : [];
        const usedUp =
          /\[failed\]:\nIt stopped at a usage limit\. T3 resumes it by itself at about 10:13 AM PT, and its answer then comes as a new message\./;
        // As with Claude, whose ended command stays in the list until its notice is read.
        const commands = (tests: "runs" | "ended", build?: "runs" | "ended") =>
          Story.emit(
            Provider.backgroundTasks(
              child,
              Object.entries({ tests, ...(otherCommand ? { build } : {}) }).map(
                ([taskId, state]) => ({
                  taskId,
                  kind: "command",
                  awaited: true,
                  ...(state === "ended" ? { ended: true } : {}),
                }),
              ),
            ),
          );
        yield* story(
          ...delegates,
          ...(task === "a follow-up" ? followUp : []),
          commands("runs", "runs"),
          ...says("WAITING FOR TESTS"),
          useUp("acct-1", "acct-2"),
          commands("ended", "runs"),
          told(...earlier),
          testsNotice,
          ...(otherCommand
            ? [
                Story.runs(child, [
                  ...earlier.map(() => "completed" as const),
                  "completed",
                  "failed",
                ]),
                Story.advance("1 minute"),
                told(...earlier),
                commands("ended", "ended"),
                notice("BUILD ENDED"),
              ]
            : []),
          ...wakes(usedUp),
          told(...earlier, usedUp),
          sweep,
          Story.advance("180 minutes"),
          sweep,
          ...Story.turnStarts(child, /Continue where you left off\./),
          ...(otherCommand
            ? [...says("WAITING FOR THE BUILD"), ...Story.turnStarts(child, "BUILD ENDED")]
            : []),
          noTestsLeft,
          ...answers(),
          told(...earlier, usedUp, ANSWER),
        );
      }).pipe(atStopTime),
  );

  it.effect("goes on with its helper on the free Codex account", () =>
    Effect.gen(function* () {
      const { story, sweep } = yield* limitServer();
      const useUp = yield* twoAccounts;
      const isOn = (account: string) =>
        Story.projection(child, ({ providerThreads }) =>
          assert.equal(
            providerThreads[0]?.providerSessionId,
            ProviderSessionId.make(`provider-session:codex:t4-acct:${account}`),
          ),
        );
      yield* story(
        ...delegates,
        isOn("acct-1"),
        useUp("acct-1"),
        stops(1),
        sweep,
        Story.advance("1 minute"),
        sweep,
        Story.call(Provider.unloadThread),
        Story.succeed(Provider.unloadThread),
        ...Story.turnStarts(child, RESUME),
        isOn("acct-2"),
      );
    }).pipe(atStopTime),
  );
});
