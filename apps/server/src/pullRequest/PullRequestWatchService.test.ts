import {
  ProjectId,
  ProviderInstanceId,
  ThreadId,
  PullRequestOperationError,
  PullRequestUnavailableError,
  type PullRequestSummary,
  type PullRequestWatchUntil,
  type OrchestrationV2ServerCommand as OrchestrationCommand,
  type OrchestrationProjectShell,
  type ThreadPullRequestLink,
  SourceControlProviderKind,
} from "@t3tools/contracts";
import { describe, expect, it } from "@effect/vitest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Ref from "effect/Ref";

import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import {
  type PullRequestTestThread,
  v2PullRequestThread,
} from "../orchestration-v2/testkit/pullRequestFixtures.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as PullRequestService from "./PullRequestService.ts";
import * as PullRequestWatchService from "./PullRequestWatchService.ts";
import type { PullRequestTarget } from "./pullRequestTarget.ts";

const PROJECT_ID = ProjectId.make("project-1");
const THREAD_ID = ThreadId.make("thread-1");
const testCrypto = SecureRandom.make((size) => new Uint8Array(size).fill(7));

function makeProject(
  repositoryIdentity: OrchestrationProjectShell["repositoryIdentity"] = {
    canonicalKey: "github.com/t3tools/t3code",
    locator: {
      source: "git-remote",
      remoteName: "origin",
      remoteUrl: "git@github.com:T3Tools/T3Code.git",
    },
    provider: SourceControlProviderKind.make("github"),
    displayName: "T3Tools/T3Code",
    owner: "T3Tools",
    name: "T3Code",
  },
): OrchestrationProjectShell {
  return {
    id: PROJECT_ID,
    title: "Project",
    workspaceRoot: "/workspace/project",
    defaultModelSelection: null,
    scripts: [],
    repositoryIdentity,
    createdAt: "2026-08-01T00:00:00.000Z",
    updatedAt: "2026-08-01T00:00:00.000Z",
  };
}

function makeThread(pullRequests: ReadonlyArray<ThreadPullRequestLink>): PullRequestTestThread {
  return {
    id: THREAD_ID,
    projectId: PROJECT_ID,
    title: "Thread",
    modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5" },
    runtimeMode: "full-access",
    interactionMode: "default",
    branch: null,
    worktreePath: null,
    pullRequests,
    createdAt: "2026-08-01T00:00:00.000Z",
    updatedAt: "2026-08-20T00:00:00.000Z",
    archivedAt: null,
    settledOverride: null,
    settledAt: null,
    latestUserMessageAt: "2026-08-20T00:00:00.000Z",
  };
}

function makeLink(
  number: number,
  overrides: Partial<ThreadPullRequestLink> & {
    readonly headBranch?: string;
    readonly baseBranch?: string;
  } = {},
): ThreadPullRequestLink {
  const { headBranch, baseBranch, ...rest } = overrides;
  return {
    host: "github.com",
    repository: "t3tools/t3code",
    number,
    url: `https://github.com/t3tools/t3code/pull/${number}`,
    source: "manual",
    linkedAt: "2026-08-10T00:00:00.000Z",
    snapshot:
      headBranch === undefined
        ? null
        : {
            state: "open",
            title: `PR ${number}`,
            headBranch,
            baseBranch: baseBranch ?? "main",
            isDraft: false,
            updatedAt: null,
            syncedAt: "2026-08-27T00:00:00.000Z",
          },
    stack: null,
    ...rest,
  };
}

interface HarnessOptions {
  readonly thread?: PullRequestTestThread | null;
  readonly project?: OrchestrationProjectShell | null;
  readonly readFailure?: PullRequestService.PullRequestError;
  readonly readState?: PullRequestSummary["state"];
  readonly readChecksState?: PullRequestSummary["checksState"];
  readonly originRemoteUrl?: string;
  /** Holds only the first project lookup, so a later call can finish first. */
  readonly holdProject?: {
    readonly reached: Deferred.Deferred<void>;
    readonly release: Deferred.Deferred<void>;
  };
  /** Holds every summary read until this many reads are in flight at once. */
  readonly holdReadsUntil?: number;
}

const makeHarness = Effect.fn("makePullRequestWatchHarness")(function* (
  options: HarnessOptions = {},
) {
  const commands = yield* Ref.make<ReadonlyArray<OrchestrationCommand>>([]);
  const thread = options.thread === undefined ? makeThread([]) : options.thread;
  const project = options.project === undefined ? makeProject() : options.project;
  let projectLookups = 0;
  const { holdReadsUntil } = options;
  let reads = 0;
  const readsArrived = yield* Deferred.make<void>();
  const dependencies = Layer.mergeAll(
    Layer.mock(Orchestrator.OrchestratorV2)({
      getThreadShell: (id) =>
        Effect.succeed(id === thread?.id ? v2PullRequestThread(thread) : null),
      dispatch: (command) =>
        Ref.update(commands, (recorded) => [...recorded, command]).pipe(
          Effect.as({ sequence: 1, storedEvents: [] }),
        ),
    }),
    Layer.mock(PullRequestService.PullRequestService)({
      addressedProject: () =>
        (options.holdProject === undefined || projectLookups++ > 0
          ? Effect.void
          : Deferred.succeed(options.holdProject.reached, undefined).pipe(
              Effect.andThen(Deferred.await(options.holdProject.release)),
            )
        ).pipe(Effect.as(project ?? undefined)),
      summary: (input) =>
        (holdReadsUntil === undefined
          ? Effect.void
          : Effect.suspend(() =>
              ++reads >= holdReadsUntil
                ? Deferred.succeed(readsArrived, undefined)
                : Deferred.await(readsArrived),
            )
        ).pipe(
          Effect.andThen(() =>
            options.readFailure !== undefined
              ? Effect.fail(options.readFailure)
              : Effect.succeed({
                  ...input,
                  provider: SourceControlProviderKind.make("github"),
                  title: "Pull request",
                  url: `https://github.com/${input.repository}/pull/${input.number}`,
                  state: options.readState ?? "open",
                  ...(options.readChecksState !== undefined && {
                    checksState: options.readChecksState,
                  }),
                  headBranch: "feature",
                  baseBranch: "main",
                  updatedAt: "2026-08-20T00:00:00.000Z",
                }),
          ),
        ),
    }),
    Layer.succeed(SecureRandom.SecureRandom, testCrypto),
    ...(options.originRemoteUrl === undefined
      ? []
      : [
          Layer.mock(ProcessRunner.ProcessRunner)({
            run: () =>
              Effect.succeed({
                code: 0 as never,
                stdout: `${options.originRemoteUrl}\n`,
                stderr: "",
                timedOut: false,
                stdoutTruncated: false,
                stderrTruncated: false,
                stdoutInvalidUtf8: false,
                stderrInvalidUtf8: false,
              }),
          }),
        ]),
  );
  const service = yield* PullRequestWatchService.PullRequestWatchService.pipe(
    Effect.provide(PullRequestWatchService.layer.pipe(Layer.provide(dependencies))),
  );
  return {
    commands,
    setWatching: (watching: boolean, target: PullRequestTarget, until?: PullRequestWatchUntil) =>
      service.setWatching({
        threadId: THREAD_ID,
        target,
        watching,
        ...(until !== undefined && { until }),
      }),
  };
});

describe("PullRequestWatchService", () => {
  it.effect("links an unlinked watch even while the host has a transient read failure", () =>
    Effect.gen(function* () {
      const readFailure = new PullRequestOperationError({
        operation: "summary",
        detail: "The host is temporarily unavailable.",
      });
      const linkedPassing = makeLink(9, { headBranch: "feature" });
      const cases: ReadonlyArray<
        readonly [
          HarnessOptions,
          PullRequestWatchUntil | undefined,
          boolean | undefined,
          boolean | undefined,
        ]
      > = [
        [{ readChecksState: "pending" }, undefined, true, undefined],
        [{ readChecksState: "failing" }, undefined, false, undefined],
        [{ readChecksState: "passing" }, undefined, false, undefined],
        // t4 (AI-158): no checks reported yet - CI may still register and finish before the first read.
        [{}, undefined, true, undefined],
        [{ readFailure }, undefined, undefined, true],
        [{ readFailure }, "checks", undefined, true],
        [{ readFailure }, "merged", undefined, undefined],
        [
          {
            readFailure,
            thread: makeThread([
              {
                ...linkedPassing,
                snapshot: linkedPassing.snapshot && {
                  ...linkedPassing.snapshot,
                  checksState: "passing",
                },
              },
            ]),
          },
          "checks",
          undefined,
          true,
        ],
      ];
      for (const [options, until, checksPending, notifyBaselineChecks] of cases) {
        const harness = yield* makeHarness(options);
        const result = yield* harness.setWatching(
          true,
          {
            url: "https://github.com/t3tools/t3code/pull/9",
          },
          until,
        );
        expect(result).toMatchObject({ number: 9, wasWatching: false });
        if (options.readFailure !== undefined) {
          expect(result.checksState).toBeUndefined();
        }
        const commands = yield* Ref.get(harness.commands);
        expect(commands).toMatchObject([
          {
            type: "thread.pull-request.watch",
            number: 9,
            watching: true,
            link: { url: "https://github.com/t3tools/t3code/pull/9", source: "agent" },
          },
        ]);
        const [command] = commands;
        expect(command?.type === "thread.pull-request.watch" ? command.checksPending : null).toBe(
          checksPending,
        );
        expect(
          command?.type === "thread.pull-request.watch" ? command.notifyBaselineChecks : null,
        ).toBe(notifyBaselineChecks);
      }
    }),
  );

  it.effect("tells the caller when the checks already passed, since no wake will report it", () =>
    Effect.gen(function* () {
      const harness = yield* makeHarness({ readChecksState: "passing" });
      const result = yield* harness.setWatching(true, {
        url: "https://github.com/t3tools/t3code/pull/9",
      });
      expect(result).toMatchObject({ wasWatching: false, checksState: "passing" });
    }),
  );

  it.effect("reports merged PRs without watching and keeps an active watch usable offline", () =>
    Effect.gen(function* () {
      const freshMerged = yield* makeHarness({ readState: "merged" });
      expect(
        yield* freshMerged.setWatching(true, { repository: "t3tools/t3code", number: 1 }),
      ).toMatchObject({ number: 1, watching: false, wasWatching: false, state: "merged" });
      expect(yield* Ref.get(freshMerged.commands)).toEqual([]);

      const watch = {
        startedAt: "2026-08-20T00:00:00.000Z",
        headSha: null,
        failedChecks: [],
        passed: false,
        passedChecks: [],
        remarksThrough: "2026-08-20T00:00:00.000Z",
        remarkIds: [],
        conflicting: false,
        wakes: 0,
      };
      const merged = makeLink(1, { headBranch: "done" });
      const harness = yield* makeHarness({
        readFailure: new PullRequestUnavailableError({ reason: "cli-missing" }),
        thread: makeThread([
          { ...merged, snapshot: merged.snapshot && { ...merged.snapshot, state: "merged" } },
          makeLink(2, { headBranch: "idle" }),
          makeLink(3, { headBranch: "watched", watch }),
        ]),
      });
      expect(
        yield* harness.setWatching(true, { repository: "t3tools/t3code", number: 1 }),
      ).toMatchObject({ number: 1, watching: false, state: "merged" });
      expect(
        yield* harness.setWatching(true, { repository: "t3tools/t3code", number: 3 }),
      ).toMatchObject({ watching: true, wasWatching: true });
      expect(
        yield* harness.setWatching(false, { repository: "t3tools/t3code", number: 3 }),
      ).toMatchObject({ wasWatching: true });
      expect(yield* Ref.get(harness.commands)).toMatchObject([
        { type: "thread.pull-request.watch", number: 3, watching: true },
        { type: "thread.pull-request.watch", number: 3, watching: false },
      ]);
    }),
  );

  it.effect("refuses a watch from a subagent thread, whose parent owns the pull request", () =>
    Effect.gen(function* () {
      const harness = yield* makeHarness({
        thread: {
          ...makeThread([makeLink(1, { headBranch: "feature" })]),
          lineage: {
            rootThreadId: ThreadId.make("parent"),
            parentThreadId: ThreadId.make("parent"),
            relationshipToParent: "subagent",
          },
        },
      });
      const error = yield* harness
        .setWatching(true, { repository: "t3tools/t3code", number: 1 })
        .pipe(Effect.flip);
      expect(error).toMatchObject({ _tag: "PullRequestWatchFromSubagentError" });
      expect(yield* Ref.get(harness.commands)).toEqual([]);
    }),
  );

  it.effect(
    "defaults repository from project identity or worktree git origin when number is given without url (AI-561)",
    () =>
      Effect.gen(function* () {
        // From project.repositoryIdentity
        const fromProject = yield* makeHarness();
        const res1 = yield* fromProject.setWatching(true, { number: 42 });
        expect(res1).toMatchObject({
          host: "github.com",
          repository: "t3tools/t3code",
          number: 42,
          url: "https://github.com/t3tools/t3code/pull/42",
          wasWatching: false,
        });
        expect(yield* Ref.get(fromProject.commands)).toMatchObject([
          {
            type: "thread.pull-request.watch",
            host: "github.com",
            repository: "t3tools/t3code",
            number: 42,
            watching: true,
          },
        ]);

        // Fallback to worktree's `git remote get-url origin` when project.repositoryIdentity is null
        const fromGit = yield* makeHarness({
          project: makeProject(null),
          thread: { ...makeThread([]), worktreePath: "/t3/worktrees/usa-42" },
          originRemoteUrl: "git@github.com:AI-Escape/t3code.git",
        });
        const res2 = yield* fromGit.setWatching(true, { number: 99 });
        expect(res2).toMatchObject({
          host: "github.com",
          repository: "ai-escape/t3code",
          number: 99,
          url: "https://github.com/ai-escape/t3code/pull/99",
          wasWatching: false,
        });
        expect(yield* Ref.get(fromGit.commands)).toMatchObject([
          {
            type: "thread.pull-request.watch",
            host: "github.com",
            repository: "ai-escape/t3code",
            number: 99,
            watching: true,
          },
        ]);
      }),
  );
});
