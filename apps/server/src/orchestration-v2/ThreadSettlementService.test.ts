import { describe, expect, it } from "@effect/vitest";
import {
  CommandId,
  NodeId,
  ProjectId,
  ProviderInstanceId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2ServerCommand,
  type OrchestrationV2ThreadShell,
} from "@t3tools/contracts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import {
  makeRun,
  makeThread,
  runEvent,
  threadCreatedEvent,
  turnItemUpdatedEvent,
} from "../../testkit/PersistenceFixtures.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import {
  gitManagerTestLayer,
  pullRequestServiceTestLayer,
  repositoryIdentityResolverTestLayer,
} from "../../testkit/PullRequestFixtures.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProjectSetupScriptRunner from "../project/ProjectSetupScriptRunner.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as ServerConfig from "../config.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as TerminalManager from "../terminal/Manager.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as VcsProcess from "../vcs/VcsProcess.ts";
import * as EventSink from "./EventSink.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as PendingSettleScripts from "./PendingSettleScripts.ts";
import * as ProjectStore from "./ProjectStore.ts";
import type * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ThreadSettlementService from "./ThreadSettlementService.ts";

const NOW_MS = Date.parse("2026-06-10T12:00:00.000Z");
const DAY_MS = 24 * 60 * 60 * 1_000;

function at(offsetMs: number): DateTime.Utc {
  return DateTime.makeUnsafe(NOW_MS + offsetMs);
}

type SettlementShell = OrchestrationV2ThreadShell &
  Pick<ProjectionStore.ProjectionSettlementCandidate, "latestResumingMessageAt">;

function shell(overrides: Partial<SettlementShell> = {}): SettlementShell {
  return {
    id: ThreadId.make("thread-1"),
    projectId: ProjectId.make("project-1"),
    title: "Thread",
    providerInstanceId: ProviderInstanceId.make("codex"),
    modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" },
    runtimeMode: "full-access",
    interactionMode: "default",
    worktreePath: null,
    activeProviderThreadId: null,
    lineage: {
      rootThreadId: ThreadId.make("thread-1"),
      parentThreadId: null,
      relationshipToParent: null,
    },
    forkedFrom: null,
    createdBy: "user",
    creationSource: "web",
    activeRunId: null,
    latestVisibleMessage: null,
    hasActionableProposedPlan: false,
    itemCount: 0,
    visibleItemCount: 0,
    lastVisitedAt: null,
    deletedAt: null,
    branch: null,
    linkedPullRequest: null,
    status: "idle",
    activityRunStatus: null,
    pendingRuntimeRequest: null,
    pendingBackgroundTasks: [],
    latestRunId: null,
    latestRunRequestedAt: null,
    latestRunStartedAt: null,
    latestRunCompletedAt: null,
    latestUserMessageAt: null,
    latestResumingMessageAt: overrides.latestUserMessageAt ?? null,
    createdAt: at(-30 * DAY_MS),
    updatedAt: at(-10 * DAY_MS),
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    snoozedUntil: null,
    snoozedAt: null,
    pinnedAt: null,
    ...overrides,
  };
}

function persistedLink(
  state: "open" | "merged" | null,
  linkedAt: DateTime.Utc,
): NonNullable<SettlementShell["pullRequests"]>[number] {
  return {
    host: "example.test",
    repository: "owner/repository",
    number: 42,
    url: "https://example.test/owner/repository/pull/42",
    source: "manual",
    linkedAt: DateTime.formatIso(linkedAt),
    snapshot:
      state === null
        ? null
        : {
            state,
            title: "Pull request",
            headBranch: "feature",
            baseBranch: "main",
            isDraft: false,
            updatedAt: DateTime.formatIso(linkedAt),
            syncedAt: DateTime.formatIso(linkedAt),
            ...(state === "merged" && { mergedAt: DateTime.formatIso(at(-1_000)) }),
          },
    stack: null,
  };
}

describe("isAutoSettlementCandidate", () => {
  it("settles a thread whose only background work is a command left running", () => {
    expect(
      ThreadSettlementService.isAutoSettlementCandidate(
        shell({
          pendingBackgroundTasks: [
            { taskId: "dev", kind: "command", description: "vp run dev --share" },
          ],
        }),
        NOW_MS,
      ),
    ).toBe(true);
    // A pull request watch whose checks finished holds nothing, yet still keeps the thread.
    expect(
      ThreadSettlementService.isAutoSettlementCandidate(
        shell({
          pendingBackgroundTasks: [
            { taskId: "pull-request-watch:github.com/acme/app#1", kind: "monitor" },
          ],
        }),
        NOW_MS,
      ),
    ).toBe(false);
  });

  it("holds delegated children during the grace window for unrecognized non-daemon background commands (AI-698)", () => {
    const parentId = ThreadId.make("parent-1");
    const delegatedChild = (overrides: Partial<SettlementShell> = {}) =>
      shell({
        id: ThreadId.make("child-1"),
        lineage: {
          rootThreadId: parentId,
          parentThreadId: parentId,
          relationshipToParent: "subagent",
        },
        latestRunCompletedAt: at(-5 * 60 * 1_000),
        ...overrides,
      });
    const unknownFiniteTask = {
      taskId: "bg-1",
      kind: "command" as const,
      command: 'bash -c "cd backend/api && $(cat $R/run_old.sh)"',
    };

    // Within 30-minute grace window: holds delegated child.
    expect(
      ThreadSettlementService.isAutoSettlementCandidate(
        delegatedChild({ pendingBackgroundTasks: [unknownFiniteTask] }),
        NOW_MS,
      ),
    ).toBe(false);

    // At/past 30-minute grace window: allows auto-settlement.
    expect(
      ThreadSettlementService.isAutoSettlementCandidate(
        delegatedChild({
          latestRunCompletedAt: at(
            -ThreadSettlementService.DELEGATED_UNAWAITED_BACKGROUND_GRACE_MS,
          ),
          pendingBackgroundTasks: [unknownFiniteTask],
        }),
        NOW_MS,
      ),
    ).toBe(true);

    // Once pendingBackgroundTasks clears: settles immediately.
    expect(
      ThreadSettlementService.isAutoSettlementCandidate(
        delegatedChild({ pendingBackgroundTasks: [] }),
        NOW_MS,
      ),
    ).toBe(true);

    // Delegated child with only daemon/watcher commands still settles immediately.
    for (const daemonCommand of [
      "pnpm dev",
      "bash -c 'pnpm dev'",
      "tail -f server.log",
      "devbox run -- bash -c 'pnpm vitest --watch'",
    ]) {
      expect(
        ThreadSettlementService.isAutoSettlementCandidate(
          delegatedChild({
            pendingBackgroundTasks: [{ taskId: "dev", kind: "command", command: daemonCommand }],
          }),
          NOW_MS,
        ),
      ).toBe(true);
    }

    // Top-level threads retain existing behavior for unawaited non-daemon commands.
    expect(
      ThreadSettlementService.isAutoSettlementCandidate(
        shell({
          latestRunCompletedAt: at(-5 * 60 * 1_000),
          pendingBackgroundTasks: [unknownFiniteTask],
        }),
        NOW_MS,
      ),
    ).toBe(true);
  });

  it("keeps snoozed threads snoozed until a fresh failure or timer wake", () => {
    const snoozed = shell({
      snoozedUntil: at(60 * 60 * 1_000),
      snoozedAt: at(-60 * 60 * 1_000),
    });
    expect(ThreadSettlementService.isSnoozed(snoozed, NOW_MS)).toBe(true);
    expect(
      ThreadSettlementService.isSnoozed(
        shell({ ...snoozed, status: "failed", latestRunCompletedAt: at(-30 * 60 * 1_000) }),
        NOW_MS,
      ),
    ).toBe(false);
    expect(
      ThreadSettlementService.isSnoozed(
        shell({ ...snoozed, status: "failed", latestRunCompletedAt: at(-2 * 60 * 60 * 1_000) }),
        NOW_MS,
      ),
    ).toBe(true);
    expect(
      ThreadSettlementService.isSnoozed(
        shell({ ...snoozed, status: "failed", latestRunCompletedAt: snoozed.snoozedAt }),
        NOW_MS,
      ),
    ).toBe(true);
    expect(
      ThreadSettlementService.isSnoozed(
        shell({ ...snoozed, status: "failed", latestRunCompletedAt: null }),
        NOW_MS,
      ),
    ).toBe(true);
    expect(
      ThreadSettlementService.isSnoozed(shell({ ...snoozed, snoozedUntil: at(-1) }), NOW_MS),
    ).toBe(false);
  });
});

describe("resolveAutoSettlementAt", () => {
  it("keeps a planning thread active when the agent merges a PR from another checkout", () => {
    const link = { ...persistedLink("merged", at(-5 * 60_000)), source: "agent" as const };
    const thread = shell({
      branch: "planning",
      latestUserMessageAt: at(-6 * 60_000),
      latestRunCompletedAt: at(-100),
      pullRequests: [link],
    });
    const input = {
      thread,
      pullRequest: null,
      nowMs: NOW_MS,
      autoSettleAfterDays: 7,
      autoSettleOnMerge: true,
    };
    expect(ThreadSettlementService.resolveAutoSettlementAt(input)).toBeNull();

    const review = { ...link, reviewTarget: true };
    const worktree = {
      ...thread,
      branch: "review/pr-42",
      worktreePath: "/reviews/pr-42",
      branchPullRequest: null,
    };
    expect(
      ThreadSettlementService.resolveAutoSettlementAt({
        ...input,
        thread: { ...worktree, pullRequests: [review] },
      }),
    ).toEqual(thread.latestRunCompletedAt);
    const open = { ...persistedLink("open", at(-60_000)), number: 43 };
    expect(
      ThreadSettlementService.resolveAutoSettlementAt({
        ...input,
        thread: { ...worktree, pullRequests: [review, open] },
      }),
    ).toBeNull();

    // A checked-out fork can have a different local branch name.
    const branchPullRequest = { ...link, projectId: thread.projectId };
    expect(
      ThreadSettlementService.resolveAutoSettlementAt({
        ...input,
        thread: { ...thread, branchPullRequest },
      }),
    ).toEqual(thread.latestRunCompletedAt);
  });

  it("keeps threads with a PR from inactivity settlement only when asked", () => {
    const input = {
      thread: shell({
        latestUserMessageAt: at(-4 * DAY_MS),
        linkedPullRequest: {
          projectId: ProjectId.make("project-1"),
          repository: "owner/repo",
          number: 1,
          url: "https://example.test/owner/repo/pull/1",
        },
      }),
      pullRequest: null,
      nowMs: NOW_MS,
      autoSettleAfterDays: 3,
      autoSettleOnMerge: true,
      autoSettleKeepPullRequests: true,
    };
    expect(ThreadSettlementService.resolveAutoSettlementAt(input)).toBeNull();
    expect(
      ThreadSettlementService.resolveAutoSettlementAt({
        ...input,
        autoSettleKeepPullRequests: false,
      }),
    ).toEqual(at(-4 * DAY_MS));
    expect(
      ThreadSettlementService.resolveAutoSettlementAt({
        ...input,
        pullRequest: { state: "merged", mergedAt: DateTime.formatIso(at(-1)) },
      }),
    ).toEqual(at(-4 * DAY_MS));
  });

  it("settles an idle thread with an open persisted link only while retention is off", () => {
    const input = {
      thread: shell({
        latestUserMessageAt: at(-4 * DAY_MS),
        pullRequests: [{ ...persistedLink("open", at(-5 * DAY_MS)), source: "agent" }],
      }),
      pullRequest: null,
      nowMs: NOW_MS,
      autoSettleAfterDays: 3,
      autoSettleOnMerge: true,
      autoSettleKeepPullRequests: false,
    };
    expect(ThreadSettlementService.resolveAutoSettlementAt(input)).toEqual(at(-4 * DAY_MS));
    expect(
      ThreadSettlementService.resolveAutoSettlementAt({
        ...input,
        autoSettleKeepPullRequests: true,
      }),
    ).toBeNull();
    // Even a PR from another checkout keeps the thread's own merge from settling it.
    expect(
      ThreadSettlementService.resolveAutoSettlementAt({
        ...input,
        pullRequest: { state: "merged", mergedAt: DateTime.formatIso(at(-1)) },
        autoSettleAfterDays: null,
      }),
    ).toBeNull();
  });

  it("settles an idle thread whose link was never synced only while retention is off", () => {
    const input = {
      thread: shell({
        latestUserMessageAt: at(-4 * DAY_MS),
        pullRequests: [persistedLink(null, at(-5 * DAY_MS))],
      }),
      pullRequest: null,
      nowMs: NOW_MS,
      autoSettleAfterDays: 3,
      autoSettleOnMerge: true,
      autoSettleKeepPullRequests: false,
    };
    expect(ThreadSettlementService.resolveAutoSettlementAt(input)).toEqual(at(-4 * DAY_MS));
    expect(
      ThreadSettlementService.resolveAutoSettlementAt({
        ...input,
        autoSettleKeepPullRequests: true,
      }),
    ).toBeNull();
  });

  it("uses the latest activity time when the inactivity window elapses", () => {
    const idle = shell({
      latestUserMessageAt: at(-4 * DAY_MS),
      latestRunRequestedAt: at(-4 * DAY_MS),
      latestRunStartedAt: at(-4 * DAY_MS),
      latestRunCompletedAt: at(-3 * DAY_MS),
    });
    const input = {
      thread: idle,
      pullRequest: null,
      nowMs: NOW_MS,
      autoSettleAfterDays: 2,
      autoSettleOnMerge: true,
    };
    expect(ThreadSettlementService.resolveAutoSettlementAt(input)).toEqual(at(-3 * DAY_MS));
    expect(
      ThreadSettlementService.resolveAutoSettlementAt({ ...input, autoSettleAfterDays: 5 }),
    ).toBeNull();
    expect(
      ThreadSettlementService.resolveAutoSettlementAt({ ...input, autoSettleAfterDays: null }),
    ).toBeNull();
  });

  it("anchors an empty thread's inactivity at its creation time", () => {
    const input = {
      thread: shell({ createdAt: at(-3 * DAY_MS) }),
      pullRequest: null,
      nowMs: NOW_MS,
      autoSettleAfterDays: 2,
      autoSettleOnMerge: false,
    };
    expect(ThreadSettlementService.resolveAutoSettlementAt(input)).toEqual(at(-3 * DAY_MS));
    expect(
      ThreadSettlementService.resolveAutoSettlementAt({
        ...input,
        thread: shell({ createdAt: at(-DAY_MS) }),
      }),
    ).toBeNull();
    expect(
      ThreadSettlementService.resolveAutoSettlementAt({
        ...input,
        thread: { ...input.thread, lastSnoozeWakeAt: at(-DAY_MS) },
      }),
    ).toBeNull();
  });

  it.each(["manual", "timer"])("restarts inactivity on a %s snooze wake", (wake) => {
    const thread = {
      ...shell({ latestRunCompletedAt: at(-4 * DAY_MS) }),
      ...(wake === "manual"
        ? { lastSnoozeWakeAt: at(-1_000) }
        : { snoozedAt: at(-3 * DAY_MS), snoozedUntil: at(-1_000) }),
    };
    const input = {
      thread,
      pullRequest: null,
      nowMs: NOW_MS,
      autoSettleAfterDays: 1,
      autoSettleOnMerge: false,
    };
    expect(ThreadSettlementService.resolveAutoSettlementAt(input)).toBeNull();
    expect(
      ThreadSettlementService.resolveAutoSettlementAt({ ...input, nowMs: NOW_MS + DAY_MS }),
    ).toEqual(at(-1_000));
  });

  it("settles on merge only after the user's last action and preserves the activity time", () => {
    const thread = shell({
      latestUserMessageAt: at(-2 * 60 * 60 * 1_000),
      latestRunCompletedAt: at(-90 * 60 * 1_000),
    });
    const input = {
      thread,
      pullRequest: {
        state: "merged" as const,
        mergedAt: DateTime.formatIso(at(-60 * 60 * 1_000)),
      },
      nowMs: NOW_MS,
      autoSettleAfterDays: null,
      autoSettleOnMerge: true,
    };
    expect(ThreadSettlementService.resolveAutoSettlementAt(input)).toEqual(at(-90 * 60 * 1_000));
    expect(
      ThreadSettlementService.resolveAutoSettlementAt({ ...input, autoSettleOnMerge: false }),
    ).toBeNull();
    expect(
      ThreadSettlementService.resolveAutoSettlementAt({
        ...input,
        pullRequest: { state: "merged", mergedAt: DateTime.formatIso(at(-3 * 60 * 60 * 1_000)) },
      }),
    ).toBeNull();
    expect(
      ThreadSettlementService.resolveAutoSettlementAt({
        ...input,
        thread: shell(),
        pullRequest: { state: "closed", closedAt: DateTime.formatIso(at(-1)) },
        autoSettleOnMerge: false,
      }),
    ).toEqual(shell().createdAt);
  });
});

describe("isSnoozed", () => {
  const snoozed = { snoozedAt: at(-2 * DAY_MS), snoozedUntil: at(DAY_MS) };
  it("defers existing input while new questions and approvals wake the thread", () => {
    const request = {
      id: RuntimeRequestId.make("question"),
      kind: "user_input" as const,
      createdAt: snoozed.snoozedAt,
    };
    expect(
      ThreadSettlementService.isSnoozed(
        shell({ ...snoozed, pendingRuntimeRequest: request }),
        NOW_MS,
      ),
    ).toBe(true);
    expect(
      ThreadSettlementService.isSnoozed(
        shell({ ...snoozed, pendingRuntimeRequest: { ...request, createdAt: at(-DAY_MS) } }),
        NOW_MS,
      ),
    ).toBe(false);
    expect(
      ThreadSettlementService.isSnoozed(
        shell({ ...snoozed, pendingRuntimeRequest: { ...request, kind: "command" } }),
        NOW_MS,
      ),
    ).toBe(false);
    expect(
      ThreadSettlementService.isSnoozed(
        shell({ ...snoozed, snoozedAt: null, pendingRuntimeRequest: request }),
        NOW_MS,
      ),
    ).toBe(false);
  });
  it("keeps a run completed after snoozing parked until the timer or a merge", () => {
    const thread = shell({
      ...snoozed,
      status: "completed",
      latestRunRequestedAt: at(-2 * DAY_MS + 1),
      latestRunStartedAt: at(-DAY_MS - 1),
      latestRunCompletedAt: at(-DAY_MS),
    });

    const input = {
      thread,
      pullRequest: { state: "merged" as const, mergedAt: DateTime.formatIso(at(-1)) },
      nowMs: NOW_MS,
      autoSettleAfterDays: 0,
      autoSettleOnMerge: true,
    };
    expect(ThreadSettlementService.isSnoozed(thread, NOW_MS)).toBe(true);
    expect(ThreadSettlementService.resolveAutoSettlementAt(input)).toEqual(at(-DAY_MS));
    const reopened = { ...thread, settledOverride: "active" as const };
    expect(ThreadSettlementService.resolveAutoSettlementAt({ ...input, thread: reopened })).toEqual(
      at(-DAY_MS),
    );
    expect(
      ThreadSettlementService.resolveAutoSettlementAt({
        ...input,
        thread: reopened,
        pullRequest: { state: "merged", mergedAt: DateTime.formatIso(at(-3 * DAY_MS)) },
      }),
    ).toBeNull();
    expect(
      ThreadSettlementService.resolveAutoSettlementAt({ ...input, pullRequest: null }),
    ).toBeNull();
  });
});

describe("worktreeUsedByOtherThread", () => {
  it("waits for the last open thread in the worktree, not for children of a thread there", () => {
    const settling = ThreadId.make("thread-1");
    const sibling = (id: string, overrides: Partial<SettlementShell> = {}) =>
      shell({ id: ThreadId.make(id), ...overrides });
    const childOf = (parentThreadId: ThreadId) =>
      sibling("child", {
        lineage: { rootThreadId: parentThreadId, parentThreadId, relationshipToParent: "subagent" },
      });
    const used = (
      others: ReadonlyArray<SettlementShell>,
      archivedThreads: ReadonlyArray<SettlementShell> = [],
    ) =>
      ThreadSettlementService.worktreeUsedByOtherThread(settling, {
        threads: [shell(), ...others],
        archivedThreads,
      });

    expect(used([sibling("open")])).toBe(true);
    expect(used([sibling("settled", { settledOverride: "settled" })])).toBe(false);
    expect(used([childOf(settling)])).toBe(false);
    const archivedParent = sibling("archived-parent", { archivedAt: at(-1) });
    expect(used([childOf(archivedParent.id)], [archivedParent])).toBe(false);
  });
});

describe("ThreadSettlementServiceV2 usage-limit recovery guard (AI-708)", () => {
  it.effect(
    "skips delegated children waiting for usage-limit recovery and settles once recovery is disarmed",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(NOW_MS);
        const now = yield* DateTime.now;
        const failedAt = DateTime.subtract(now, { minutes: 5 });
        const resetAt = DateTime.formatIso(DateTime.add(now, { hours: 12 }));
        const parentId = ThreadId.make("parent-limit-guard");
        const armedId = ThreadId.make("child-limit-armed");
        const unarmedId = ThreadId.make("child-limit-unarmed");
        const stoppedId = ThreadId.make("child-limit-stopped");
        const armedRunId = RunId.make("run-armed");
        const unarmedRunId = RunId.make("run-unarmed");
        const stoppedRunId = RunId.make("run-stopped");

        const dispatched: Array<OrchestrationV2ServerCommand> = [];
        const settings = { autoResumeLimitedThreads: true, snoozeLimitedThreads: false };
        const databaseLayer = SqlitePersistence.layerMemory;
        const serverConfigLayer = Layer.effect(
          ServerConfig.ServerConfig,
          ProviderReplayHarness.makeReplayServerConfig("settlement-limit-guard").pipe(Effect.orDie),
        ).pipe(Layer.provide(NodeServices.layer));
        const baseRuntime = ProviderReplayHarness.layerWithRegistry(
          { name: "settlement-limit-guard" },
          ProviderAdapterRegistry.layerFromAdapters([]),
          { databaseLayer, runEffectWorker: false, settings },
        );
        const observedOrchestrator = Layer.effect(
          Orchestrator.OrchestratorV2,
          Effect.map(Orchestrator.OrchestratorV2, (real) =>
            Orchestrator.OrchestratorV2.of({
              ...real,
              dispatch: (command) =>
                Effect.sync(() => {
                  dispatched.push(command);
                }).pipe(Effect.andThen(real.dispatch(command))),
            }),
          ),
        ).pipe(Layer.provide(baseRuntime));
        const terminalLayer = Layer.effect(
          TerminalManager.TerminalManager,
          Effect.flatMap(ServerConfig.ServerConfig, (config) =>
            TerminalManager.makeWithOptions({
              logsDir: config.terminalLogsDir,
              ptyAdapter: { spawn: () => Effect.die("unused pty") },
            }),
          ),
        ).pipe(Layer.provide(Layer.mergeAll(serverConfigLayer, NodeServices.layer)));

        const vcsLayer = GitVcsDriver.layer.pipe(Layer.provide(VcsProcess.layer));
        const baseServices = Layer.mergeAll(
          ProcessRunner.layer,
          NodeCrypto.layer,
          serverConfigLayer,
        ).pipe(Layer.provideMerge(NodeServices.layer));
        const layer = Layer.mergeAll(
          baseRuntime,
          observedOrchestrator,
          ProjectStore.layer.pipe(Layer.provide(databaseLayer)),
          PendingSettleScripts.layer.pipe(Layer.provide(databaseLayer)),
          ServerSettings.layerTest(settings),
          gitManagerTestLayer(),
          pullRequestServiceTestLayer(),
          repositoryIdentityResolverTestLayer(),
          vcsLayer,
          Layer.succeed(
            ProjectSetupScriptRunner.ProjectSetupScriptRunner,
            ProjectSetupScriptRunner.ProjectSetupScriptRunner.of({
              runForThread: () => Effect.succeed({ status: "no-script" as const }),
            }),
          ),
          terminalLayer,
        ).pipe(Layer.provideMerge(baseServices));

        yield* Effect.gen(function* () {
          const sink = yield* EventSink.EventSinkV2;
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          const seedDelegatedFailedChild = (input: {
            readonly id: ThreadId;
            readonly runId: RunId;
            readonly limitRecovery?: NonNullable<Parameters<typeof makeThread>[2]>["limitRecovery"];
            readonly stopped?: boolean;
          }) => {
            const rootNodeId = NodeId.make(`node:root:${input.runId}`);
            return sink.write({
              events: [
                threadCreatedEvent(
                  `event:create:${input.id}`,
                  makeThread(input.id, failedAt, {
                    lineage: {
                      rootThreadId: parentId,
                      parentThreadId: parentId,
                      relationshipToParent: "subagent",
                    },
                    ...(input.limitRecovery === undefined
                      ? {}
                      : { limitRecovery: input.limitRecovery }),
                  }),
                  failedAt,
                ),
                runEvent(
                  `event:run:${input.runId}`,
                  "run.updated",
                  makeRun(input.id, input.runId, failedAt, {
                    rootNodeId,
                    status: "failed",
                    completedAt: failedAt,
                  }),
                  failedAt,
                ),
                turnItemUpdatedEvent(
                  `event:error:${input.runId}`,
                  {
                    id: TurnItemId.make(`item:error:${input.runId}`),
                    threadId: input.id,
                    runId: input.runId,
                    nodeId: rootNodeId,
                    providerThreadId: null,
                    providerTurnId: null,
                    nativeItemRef: null,
                    parentItemId: null,
                    ordinal: 1,
                    status: "failed",
                    title: "Usage limit",
                    startedAt: failedAt,
                    completedAt: failedAt,
                    updatedAt: failedAt,
                    type: "error",
                    failure: {
                      class: "usage_limit",
                      message: "Usage limit reached",
                      code: null,
                      retryable: true,
                      resetAt,
                    },
                  },
                  failedAt,
                ),
                ...(input.stopped === true
                  ? [
                      turnItemUpdatedEvent(
                        `event:stop:${input.runId}`,
                        {
                          id: TurnItemId.make(`item:stop:${input.runId}`),
                          threadId: input.id,
                          runId: input.runId,
                          nodeId: rootNodeId,
                          providerThreadId: null,
                          providerTurnId: null,
                          nativeItemRef: null,
                          parentItemId: null,
                          ordinal: 2,
                          status: "completed",
                          title: null,
                          startedAt: failedAt,
                          completedAt: failedAt,
                          updatedAt: failedAt,
                          type: "run_interrupt_request",
                          message: "Stopped by user",
                        },
                        failedAt,
                      ),
                    ]
                  : []),
              ],
            });
          };

          yield* sink.write({
            events: [
              threadCreatedEvent(
                "event:create:parent",
                makeThread(parentId, DateTime.subtract(now, { minutes: 10 })),
                DateTime.subtract(now, { minutes: 10 }),
              ),
            ],
          });
          yield* seedDelegatedFailedChild({
            id: armedId,
            runId: armedRunId,
            limitRecovery: { runId: armedRunId, resetAt, autoResume: true, snooze: false },
          });
          yield* seedDelegatedFailedChild({ id: unarmedId, runId: unarmedRunId });
          yield* seedDelegatedFailedChild({ id: stoppedId, runId: stoppedRunId, stopped: true });

          const service = yield* ThreadSettlementService.make;
          yield* service.start();
          yield* TestClock.adjust(0);
          yield* service.drain;

          // Only the stopped child dispatches auto-settle; armed and auto-armable children are skipped.
          expect(
            dispatched
              .filter((cmd) => cmd.type === "thread.auto-settle")
              .map((cmd) => cmd.threadId),
          ).toEqual([stoppedId]);
          expect((yield* orchestrator.getThreadShell(stoppedId))?.settledOverride).toBe("settled");
          expect((yield* orchestrator.getThreadShell(armedId))?.settledOverride).toBeNull();
          expect((yield* orchestrator.getThreadShell(unarmedId))?.settledOverride).toBeNull();

          // Disarming usage-limit recovery on the armed child immediately re-evaluates and settles it.
          yield* orchestrator.dispatch({
            type: "thread.metadata.update",
            commandId: CommandId.make("cmd:disarm-armed"),
            threadId: armedId,
            limitRecovery: { runId: armedRunId, resetAt, autoResume: false, snooze: false },
          });
          yield* TestClock.adjust(0);
          yield* service.drain;

          expect(
            dispatched
              .filter((cmd) => cmd.type === "thread.auto-settle")
              .map((cmd) => cmd.threadId),
          ).toEqual([stoppedId, armedId]);
          expect((yield* orchestrator.getThreadShell(armedId))?.settledOverride).toBe("settled");
        }).pipe(Effect.provide(layer));
      }),
  );
});
