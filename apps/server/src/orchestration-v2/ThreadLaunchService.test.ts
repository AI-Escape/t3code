import { assert, it } from "@effect/vitest";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import {
  CommandId,
  MessageId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderTurnId,
  type RunId,
  ThreadId,
} from "@t3tools/contracts";
import * as Cause from "effect/Cause";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Queue from "effect/Queue";
import * as Result from "effect/Result";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import * as McpToolkitSupport from "../../testkit/McpToolkitSupport.ts";
import * as ServerConfig from "../config.ts";
import * as GitWorkflow from "../git/GitWorkflowService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ManagedProjectFolders from "../project/ManagedProjectFolders.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as ProjectSetupScriptRunner from "../project/ProjectSetupScriptRunner.ts";
import * as WorktreeSetupTracker from "../project/WorktreeSetupTracker.ts";
import type * as ServerSettings from "../serverSettings.ts";
import * as T4SessionBoxManager from "../t4/remote/T4SessionBoxManager.ts";
import * as TextGeneration from "../textGeneration/TextGeneration.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as TaskFolders from "../workspace/TaskFolders.ts";
import {
  approveLayoutCommands,
  layerTaskFoldersWithGit,
  type TaskFoldersTestState,
} from "../workspace/TaskFolders.testkit.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as EffectOutbox from "./EffectOutbox.ts";
import * as EffectWorker from "./EffectWorker.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";
import * as ProviderRuntimeRecovery from "./ProviderRuntimeRecoveryService.ts";
import * as ThreadLaunch from "./ThreadLaunchService.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";

const projectId = ProjectId.make("project:launch-test");
const modelSelection = {
  instanceId: ProviderInstanceId.make("codex"),
  model: "gpt-5.1-codex",
} as const;

const codexAdapter: ProviderAdapter.ProviderAdapter["Service"] = {
  instanceId: modelSelection.instanceId,
  driver: ProviderDriverKind.make("codex"),
  getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
  openSession: () => Effect.die("provider execution is disabled in launch tests"),
};

interface LaunchFixtureOptions {
  readonly workspaceRoot: string;
  /** Where the checkouts go. Default: a folder that is deleted with the server. */
  readonly worktreesDirectory?: string;
  readonly runSetup?: ProjectSetupScriptRunner.ProjectSetupScriptRunner["Service"]["runForThread"];
  readonly taskFolders?: Layer.Layer<TaskFolders.TaskFolders>;
  readonly generateBranchName?: TextGeneration.TextGeneration["Service"]["generateBranchName"];
  readonly serverSettings?: Parameters<typeof ServerSettings.layerTest>[0];
  readonly databaseLayer?: NonNullable<
    Parameters<typeof McpToolkitSupport.makeMcpTestBaseLayer>[0]
  >["databaseLayer"];
  readonly adapter?: ProviderAdapter.ProviderAdapter["Service"];
  /** Runs before Git makes a checkout. */
  readonly beforeCheckout?: Effect.Effect<void>;
}

const makeLaunchFixture = (options: LaunchFixtureOptions) => {
  const project = {
    id: projectId,
    title: "Project",
    workspaceRoot: options.workspaceRoot,
    repositoryIdentity: null,
    faviconPath: null,
    defaultModelSelection: modelSelection,
    defaultThreadEnvMode: null,
    scripts: [],
    trackedFolders: [],
    pinnedAt: null,
    archivedAt: null,
    createdAt: "2026-06-20T00:00:00.000Z",
    updatedAt: "2026-06-20T00:00:00.000Z",
    deletedAt: null,
  } as const;

  const setupCalls: Array<ProjectSetupScriptRunner.ProjectSetupScriptRunnerInput> = [];
  const base = McpToolkitSupport.makeMcpTestBaseLayer({
    prefix: "t3-launch-test-",
    name: "thread-launch",
    baseDir: options.workspaceRoot,
    adapterRegistry: ProviderAdapterRegistry.layerFromAdapters([options.adapter ?? codexAdapter]),
    ...(options.databaseLayer === undefined ? {} : { databaseLayer: options.databaseLayer }),
    ...(options.serverSettings === undefined ? {} : { settings: options.serverSettings }),
  });
  const overrides = Layer.mergeAll(
    Layer.effect(
      ProjectService.ProjectService,
      Effect.map(ProjectService.ProjectService, (service) =>
        ProjectService.ProjectService.of({
          ...service,
          getById: (id) => Effect.succeed(id === projectId ? Option.some(project) : Option.none()),
          getByWorkspaceRoot: () => Effect.succeedSome(project),
        }),
      ),
    ),
    Layer.succeed(
      ProjectSetupScriptRunner.ProjectSetupScriptRunner,
      ProjectSetupScriptRunner.ProjectSetupScriptRunner.of({
        runForThread: (input) => {
          setupCalls.push(input);
          return options.runSetup?.(input) ?? Effect.succeed({ status: "no-script" as const });
        },
      }),
    ),
    Layer.effect(
      TextGeneration.TextGeneration,
      Effect.map(TextGeneration.TextGeneration, (service) =>
        TextGeneration.TextGeneration.of({
          ...service,
          generateThreadTitle: () => Effect.succeed({ title: "Generated title" }),
          generateBranchName:
            options.generateBranchName ?? (() => Effect.succeed({ branch: "generated-branch" })),
        }),
      ),
    ),
    Layer.effect(
      GitWorkflow.GitWorkflowService,
      Effect.map(GitWorkflow.GitWorkflowService, (service) =>
        GitWorkflow.GitWorkflowService.of({
          ...service,
          createWorktree: (input, checkout) =>
            (options.beforeCheckout ?? Effect.void).pipe(
              Effect.andThen(
                service.createWorktree(input, {
                  ...checkout,
                  ...(options.worktreesDirectory === undefined
                    ? {}
                    : { worktreesDirectory: options.worktreesDirectory }),
                }),
              ),
            ),
        }),
      ),
    ),
    options.taskFolders ??
      layerTaskFoldersWithGit({
        workspaceRoot: options.workspaceRoot,
        trackedFolders: [],
        thread: null,
      }).pipe(Layer.orDie),
    Layer.effect(
      ManagedProjectFolders.ManagedProjectFolders,
      Effect.map(ManagedProjectFolders.ManagedProjectFolders, (service) =>
        ManagedProjectFolders.ManagedProjectFolders.of({
          ...service,
          scratchRoot: Effect.succeedNone,
          settledScratchRoot: Effect.succeedNone,
          isScratchProject: () => Effect.succeed(false),
          folderForThread: () => Effect.succeedNone,
          namedProjectsRoot: "/projects",
        }),
      ),
    ),
  ).pipe(Layer.provideMerge(base));
  const layerLaunch = Layer.fresh(ThreadLaunch.layer).pipe(Layer.provideMerge(overrides));
  return {
    setupCalls,
    layer: Layer.merge(layerLaunch, EffectOutbox.layer.pipe(Layer.provide(overrides))),
  };
};

const makeGitRepo = Effect.fn("launchTest.makeGitRepo")(function* (prefix: string) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const git = yield* GitVcsDriver.GitVcsDriver;
  const tmp = yield* fs.realPath(yield* fs.makeTempDirectoryScoped({ prefix }));
  const repo = path.join(tmp, "repo");
  yield* fs.makeDirectory(repo);
  for (const args of [
    ["init", "-b", "main"],
    ["config", "user.email", "launch@example.test"],
    ["config", "user.name", "Launch"],
    ["commit", "--allow-empty", "-m", "initial"],
  ]) {
    yield* git.execute({ operation: "launch-test", cwd: repo, args });
  }
  return { tmp, repo, git };
});

const withGitRepo = <A, E>(
  prefix: string,
  run: (ctx: {
    readonly tmp: string;
    readonly repo: string;
    readonly git: GitVcsDriver.GitVcsDriver["Service"];
  }) => Effect.Effect<A, E, FileSystem.FileSystem | Path.Path>,
) =>
  Effect.gen(function* () {
    const ctx = yield* makeGitRepo(prefix);
    return yield* run(ctx);
  }).pipe(
    Effect.provide(
      GitVcsDriver.layer.pipe(
        Layer.provideMerge(ServerConfig.layerTest(process.cwd(), { prefix })),
        Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
      ),
    ),
    Effect.scoped,
  );

function launchInput(options: {
  readonly command: string;
  readonly thread?: string;
  readonly message?: string;
  readonly workspace?: ThreadLaunch.ThreadLaunchInput["workspaceStrategy"];
}): ThreadLaunch.ThreadLaunchInput {
  return {
    commandId: CommandId.make(options.command),
    ...(options.thread === undefined ? {} : { threadId: ThreadId.make(options.thread) }),
    projectId,
    title: "New thread",
    modelSelection,
    runtimeMode: "full-access",
    interactionMode: "default",
    workspaceStrategy: options.workspace ?? { type: "root" },
    ...(options.message === undefined
      ? {}
      : {
          initialMessage: {
            messageId: MessageId.make(`${options.command}:message`),
            text: options.message,
            attachments: [],
          },
        }),
    createdBy: "user",
    creationSource: "web",
  };
}

const preparationSettled = (threadId: ThreadId, afterSequence = 0) =>
  Effect.gen(function* () {
    const threads = yield* ThreadManagement.ThreadManagementService;
    const initial = yield* threads.getThreadProjection(threadId);
    const initialStatus = initial.runs[0]?.status;
    if (
      initialStatus === "starting" ||
      initialStatus === "failed" ||
      initialStatus === "cancelled" ||
      initialStatus === "interrupted"
    ) {
      return initial;
    }
    yield* threads.streamStoredEventsFrom({ threadId, afterSequence }).pipe(
      Stream.filter((stored) => {
        if (stored.event.type !== "run.updated") return false;
        const status = stored.event.payload.status;
        return (
          status === "starting" ||
          status === "failed" ||
          status === "cancelled" ||
          status === "interrupted"
        );
      }),
      Stream.take(1),
      Stream.runDrain,
    );
    return yield* threads.getThreadProjection(threadId);
  });

it.live("bounds concurrent first launches to one thread per command and replays idempotently", () =>
  withGitRepo("launch-concurrent-", ({ repo }) =>
    Effect.gen(function* () {
      const setupEntered = yield* Deferred.make<void>();
      const allowSetup = yield* Deferred.make<void>();
      const fixture = makeLaunchFixture({
        workspaceRoot: repo,
        runSetup: () =>
          Deferred.succeed(setupEntered, undefined).pipe(
            Effect.andThen(Deferred.await(allowSetup)),
            Effect.as({ status: "no-script" as const }),
          ),
      });
      yield* Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const threads = yield* ThreadManagement.ThreadManagementService;
        const reviewPullRequest = {
          host: "github.com",
          repository: "acme/app",
          number: 42,
          url: "https://github.com/acme/app/pull/42",
        };
        const request = {
          reviewPullRequest,
          ...launchInput({
            command: "command:launch:concurrent",
            message: "Race me",
            workspace: { type: "worktree", baseRef: "main" },
          }),
        };
        const results = yield* Effect.all(
          [launches.launch(request).pipe(Effect.exit), launches.launch(request).pipe(Effect.exit)],
          { concurrency: "unbounded" },
        );
        const winner = results.find(Exit.isSuccess);
        assert.isDefined(winner);
        const threadId = winner!.value.threadId;
        for (const result of results) {
          if (Exit.isSuccess(result)) {
            assert.equal(result.value.threadId, threadId);
            continue;
          }
          const error = Cause.findErrorOption(result.cause).pipe(Option.getOrThrow);
          assert.equal(error._tag, "ThreadLaunchError");
          const retried = yield* launches.launch(request);
          assert.equal(retried.threadId, threadId);
        }

        const replayed = yield* launches.launch(request);
        assert.equal(replayed.threadId, threadId);

        const listed = yield* threads.listProjectThreads({
          projectId,
          includeSubagents: false,
        });
        assert.equal(listed.length, 1);
        const projection = yield* threads.getThreadProjection(threadId);
        assert.deepEqual(projection.thread.pullRequests, [
          {
            ...reviewPullRequest,
            source: "agent",
            reviewTarget: true,
            linkedAt: DateTime.formatIso(projection.thread.createdAt),
            snapshot: null,
            stack: null,
          },
        ]);
        assert.equal(projection.messages.length, 1);
        assert.equal(projection.runs.length, 1);
        yield* Deferred.await(setupEntered);
        assert.equal(fixture.setupCalls.length, 1);
        yield* Deferred.succeed(allowSetup, undefined);
        const settled = yield* preparationSettled(threadId);
        assert.equal(settled.runs[0]?.status, "starting");
      }).pipe(Effect.provide(fixture.layer));
    }),
  ),
);

it.live(
  "a client without a base can launch in a plain folder but must choose a branch in a Git repository",
  () =>
    withGitRepo("launch-check-project-", ({ tmp, repo }) =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const plain = (yield* Path.Path).join(tmp, "plain");
        yield* fs.makeDirectory(plain);
        const request = { projectId, workspaceStrategy: { type: "worktree" } } as const;
        const resolve = Effect.flatMap(ThreadLaunch.ThreadLaunchService, (launches) =>
          launches.resolveClientWorkspaceStrategy(request),
        );
        assert.deepEqual(
          yield* resolve.pipe(Effect.provide(makeLaunchFixture({ workspaceRoot: plain }).layer)),
          { type: "root" },
        );
        const error = yield* resolve.pipe(
          Effect.provide(makeLaunchFixture({ workspaceRoot: repo }).layer),
          Effect.flip,
        );
        assert.instanceOf(error, ThreadLaunch.ThreadLaunchBaseRefRequiredError);
        const selected = yield* Effect.flatMap(ThreadLaunch.ThreadLaunchService, (launches) =>
          launches.resolveClientWorkspaceStrategy({
            projectId,
            workspaceStrategy: {
              type: "worktree",
              plainProjectBaseRef: "release",
              repositories: [{ path: repo }],
            },
          }),
        ).pipe(Effect.provide(makeLaunchFixture({ workspaceRoot: tmp }).layer));
        assert.deepEqual(selected, {
          type: "worktree",
          baseRef: "release",
          repositories: [{ path: repo }],
        });
      }),
    ),
);

it.live("an agent's launch never starts work above the modes it asks for", () =>
  withGitRepo("launch-mode-ceiling-", ({ repo }) => {
    const fixture = makeLaunchFixture({ workspaceRoot: repo });
    return Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const created = yield* launches.launch(
        launchInput({ command: "command:launch:narrowed-retry", thread: "thread:narrowed" }),
      );
      const failed = yield* launches
        .launch({
          ...launchInput({
            command: "command:launch:narrowed-retry",
            thread: "thread:narrowed",
            message: "Run this",
          }),
          runtimeMode: "approval-required",
          interactionMode: "plan",
          createdBy: "agent",
          creationSource: "mcp",
        })
        .pipe(Effect.flip);
      assert.equal(failed._tag, "ThreadLaunchError");
      if (failed._tag === "ThreadLaunchError") {
        assert.equal(failed.operation, "dispatch-message");
      }
      const projection = yield* threads.getThreadProjection(created.threadId);
      assert.equal(projection.runs.length, 0);
      assert.equal(projection.messages.length, 0);
    }).pipe(Effect.provide(fixture.layer));
  }),
);

it.live("a run asked for a result stores what its agent submits once it fits the schema", () =>
  withGitRepo("launch-output-schema-", ({ repo }) => {
    const fixture = makeLaunchFixture({ workspaceRoot: repo, runSetup: () => Effect.never });
    const outputSchema = {
      type: "object",
      properties: { verdict: { enum: ["merge", "fix-first"] } },
      required: ["verdict"],
    };
    return Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const threads = yield* ThreadManagement.ThreadManagementService;
      const input = launchInput({
        command: "command:output:launch",
        thread: "thread:output",
        message: "Review it",
        workspace: { type: "worktree", baseRef: "main" },
      });
      const launched = yield* launches.launch({
        ...input,
        initialMessage: { ...input.initialMessage!, outputSchema },
      });
      const submit = (command: string, json: string) =>
        threads.submitRunOutput({
          threadId: launched.threadId,
          commandId: CommandId.make(command),
          json,
        });

      const rejected = yield* submit("command:output:bad", '{"verdict":"maybe"}').pipe(Effect.flip);
      assert.equal(rejected._tag, "ThreadManagementRunOutputRejectedError");
      const unparsed = yield* submit("command:output:text", "merge").pipe(Effect.flip);
      assert.include(unparsed.message, "not valid JSON");

      const accepted = yield* submit("command:output:good", '{"verdict":"merge","note":"kept"}');
      const stored = (yield* threads.getThreadProjection(launched.threadId)).runs.find(
        (run) => run.id === accepted.runId,
      );
      assert.deepStrictEqual(stored?.outputSchema, outputSchema);
      assert.deepStrictEqual(stored?.output?.value, { verdict: "merge", note: "kept" });

      // Asking for a structured result queues instead of steering into an active run.
      const next = yield* threads.sendToThread({
        projectId,
        commandId: CommandId.make("command:output:next"),
        threadId: launched.threadId,
        messageId: MessageId.make("message:output:next"),
        text: "Review it again",
        attachments: [],
        mode: "steer",
        outputSchema,
        createdBy: "agent",
        creationSource: "mcp",
      });
      assert.equal(next.delivery, "queued");
      assert.deepStrictEqual(next.run.outputSchema, outputSchema);
      assert.isUndefined(next.run.output);

      const unusable = yield* threads
        .sendToThread({
          projectId,
          commandId: CommandId.make("command:output:unusable"),
          threadId: launched.threadId,
          messageId: MessageId.make("message:output:unusable"),
          text: "Review it again",
          attachments: [],
          mode: "queue",
          outputSchema: { $ref: "#/$defs/Missing" },
          createdBy: "agent",
          creationSource: "mcp",
        })
        .pipe(Effect.result);
      assert.isTrue(Result.isFailure(unusable));
    }).pipe(Effect.provide(fixture.layer));
  }),
);

it.live(
  "a worktree launch runs setup scripts and layout commands only with full-access permission",
  () =>
    withGitRepo("launch-layout-auth-", ({ tmp, repo }) =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const ran = path.join(tmp, "ran");
        yield* fs.writeFileString(
          path.join(repo, "t3.json"),
          JSON.stringify({
            worktreeLayout: {
              create: `echo create >> "${ran}" && git worktree add -q -b "$T3_WORKTREE_BRANCH" "$T3_WORKTREE_PROJECT_PATH"`,
            },
          }),
        );
        const state: TaskFoldersTestState = {
          workspaceRoot: repo,
          trackedFolders: [],
          thread: null,
        };
        const layerGit = GitVcsDriver.layer.pipe(
          Layer.provideMerge(ServerConfig.layerTest(repo, { prefix: "t3-launch-layout-" })),
          Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
        );
        const layerTaskFolders = layerTaskFoldersWithGit(state).pipe(
          Layer.provide(layerGit),
          Layer.orDie,
        );
        const readRan = fs.readFileString(ran).pipe(Effect.orElseSucceed(() => ""));

        yield* Effect.gen(function* () {
          yield* approveLayoutCommands;
          const fixture = makeLaunchFixture({
            workspaceRoot: repo,
            taskFolders: Layer.succeed(TaskFolders.TaskFolders, yield* TaskFolders.TaskFolders),
          });
          yield* Effect.gen(function* () {
            const launches = yield* ThreadLaunch.ThreadLaunchService;
            const threads = yield* ThreadManagement.ThreadManagementService;

            // Link below full access is refused before running the layout command.
            const limitedLink = yield* launches.launch({
              ...launchInput({
                command: "launch:limited-link",
                thread: "thread:limited-link",
                message: "Start",
                workspace: { type: "worktree", baseRef: "main", branch: "feature/limited-link" },
              }),
              createdBy: "agent",
              creationSource: "mcp",
              linkOrigin: {
                sessionId: "mcp-session:linked",
                label: "Linked laptop",
                access: "auto-accept-edits",
              },
            });
            const limitedResult = yield* preparationSettled(limitedLink.threadId);
            assert.equal(limitedResult.runs[0]?.status, "failed");
            assert.isNull(limitedResult.thread.worktreePath);
            assert.equal(yield* readRan, "");

            // Agent asker below full access is also refused even when requesting full-access child.
            const askerId = ThreadId.make("thread:asker-auto");
            yield* threads.dispatch({
              type: "thread.create",
              commandId: CommandId.make("asker:auto"),
              threadId: askerId,
              projectId,
              title: "Asker",
              modelSelection,
              runtimeMode: "auto",
              interactionMode: "default",
              branch: null,
              worktreePath: null,
              createdBy: "user",
              creationSource: "web",
            });
            const belowInput = launchInput({
              command: "launch:below-asker",
              thread: "thread:below-asker",
              message: "Start",
              workspace: { type: "worktree", baseRef: "main", branch: "feature/below-asker" },
            });
            const below = yield* launches.launch({
              ...belowInput,
              initialMessage: { ...belowInput.initialMessage!, senderThreadId: askerId },
              createdBy: "agent",
              creationSource: "mcp",
            });
            assert.equal((yield* preparationSettled(below.threadId)).runs[0]?.status, "failed");
            assert.equal(yield* readRan, "");

            // Full-access link runs both the approved layout command and setup script.
            const full = yield* launches.launch({
              ...launchInput({
                command: "launch:full",
                thread: "thread:full",
                message: "Start",
                workspace: { type: "worktree", baseRef: "main", branch: "feature/full" },
              }),
              createdBy: "agent",
              creationSource: "mcp",
              linkOrigin: {
                sessionId: "mcp-session:linked",
                label: "Linked laptop",
                access: "full-access",
              },
            });
            const fullSettled = yield* preparationSettled(full.threadId);
            assert.equal(fullSettled.runs[0]?.status, "starting");
            assert.equal(yield* readRan, "create\n");
            assert.equal(fixture.setupCalls.length, 1);
          }).pipe(Effect.provide(fixture.layer));
        }).pipe(Effect.provide(layerTaskFolders));
      }),
    ),
);

it.live("a plain worktree checkout skips project setup scripts for links below full access", () =>
  withGitRepo("launch-plain-setup-auth-", ({ repo }) => {
    const fixture = makeLaunchFixture({ workspaceRoot: repo });
    return Effect.gen(function* () {
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const limited = yield* launches.launch({
        ...launchInput({
          command: "launch:plain-limited",
          thread: "thread:plain-limited",
          message: "Start",
          workspace: { type: "worktree", baseRef: "main", branch: "feature/plain-limited" },
        }),
        createdBy: "agent",
        creationSource: "mcp",
        linkOrigin: {
          sessionId: "mcp-session:linked",
          label: "Linked laptop",
          access: "auto-accept-edits",
        },
      });
      assert.equal((yield* preparationSettled(limited.threadId)).runs[0]?.status, "starting");
      assert.equal(fixture.setupCalls.length, 0);

      const full = yield* launches.launch({
        ...launchInput({
          command: "launch:plain-full",
          thread: "thread:plain-full",
          message: "Start",
          workspace: { type: "worktree", baseRef: "main", branch: "feature/plain-full" },
        }),
        createdBy: "agent",
        creationSource: "mcp",
        linkOrigin: {
          sessionId: "mcp-session:linked",
          label: "Linked laptop",
          access: "full-access",
        },
      });
      assert.equal((yield* preparationSettled(full.threadId)).runs[0]?.status, "starting");
      assert.equal(fixture.setupCalls.length, 1);
    }).pipe(Effect.provide(fixture.layer));
  }),
);

it.live(
  "cancels tracked worktree setup before provider work is released and cleans up the worktree",
  () =>
    withGitRepo("launch-cancel-setup-", ({ repo, git }) =>
      Effect.gen(function* () {
        const setupEntered = yield* Deferred.make<void>();
        const fixture = makeLaunchFixture({
          workspaceRoot: repo,
          runSetup: () =>
            Deferred.succeed(setupEntered, undefined).pipe(Effect.andThen(Effect.never)),
        });
        yield* Effect.gen(function* () {
          const launches = yield* ThreadLaunch.ThreadLaunchService;
          const tracker = yield* WorktreeSetupTracker.WorktreeSetupTracker;
          const threads = yield* ThreadManagement.ThreadManagementService;
          const outbox = yield* EffectOutbox.EffectOutboxV2;
          const input = launchInput({
            command: "command:launch:cancel-setup",
            thread: "thread:cancel-setup",
            message: "Start",
            workspace: { type: "worktree", baseRef: "main" },
          });
          const launched = yield* launches.launch(input);
          yield* Deferred.await(setupEntered);
          assert.equal((yield* tracker.get(launched.threadId))?.phase, "running");
          assert.isTrue(yield* tracker.cancel(launched.threadId));
          assert.equal((yield* tracker.get(launched.threadId))?.phase, "cancelled");
          const projection = yield* threads.getThreadProjection(launched.threadId);
          assert.equal(projection.runs[0]?.status, "failed");
          assert.isNull(projection.thread.worktreePath);
          assert.isEmpty(
            yield* outbox.listByCommandId(CommandId.make(`${input.commandId}:release`)),
          );
          assert.notInclude(yield* git.listLocalBranchNames(repo), "generated-branch");
        }).pipe(Effect.provide(fixture.layer));
      }),
    ),
);

it.live("refuses a new worktree whose explicit branch already exists", () =>
  withGitRepo("launch-branch-exists-", ({ tmp, repo, git }) =>
    Effect.gen(function* () {
      const temporaryBranch = "t3code/0b5e7a1c-3f2d-4e8a-9b6c-1d2e3f4a5b6c";
      const command = (args: ReadonlyArray<string>) =>
        git.execute({ operation: "launch-test", cwd: repo, args });
      yield* command(["branch", "feature/idle"]);
      yield* command(["branch", temporaryBranch]);
      yield* command(["tag", "refs/heads/feature/tagged"]);
      yield* command(["worktree", "add", "-b", "feature/taken", `${tmp}/taken`]);

      const fixture = makeLaunchFixture({ workspaceRoot: repo });
      yield* Effect.gen(function* () {
        const launches = yield* ThreadLaunch.ThreadLaunchService;
        const check = (branch: string, baseRef = "main") =>
          launches
            .checkWorktreeBase({
              projectId,
              workspaceStrategy: { type: "worktree", baseRef, branch },
            })
            .pipe(
              Effect.match({
                onSuccess: () => [branch, "accepted"],
                onFailure: (error) => [branch, error._tag],
              }),
            );
        assert.deepEqual(
          yield* Effect.forEach(
            ["feature/idle", "feature/taken", temporaryBranch, "feature/fresh", "feature/tagged"],
            (branch) => check(branch),
          ),
          [
            ["feature/idle", "ThreadLaunchBranchExistsError"],
            ["feature/taken", "ThreadLaunchBranchExistsError"],
            [temporaryBranch, "ThreadLaunchBranchExistsError"],
            ["feature/fresh", "accepted"],
            ["feature/tagged", "accepted"],
          ],
        );
        assert.deepEqual(yield* check("feature/taken", ":/initial"), [
          "feature/taken",
          "ThreadLaunchBranchExistsError",
        ]);
      }).pipe(Effect.provide(fixture.layer));
    }),
  ),
);

it.live(
  "a worktree child of a thread at the root of a plain folder with more than 8 repositories gets a checkout",
  () =>
    withGitRepo("launch-child-many-repos-", ({ tmp, git }) =>
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const umbrella = path.join(tmp, "umbrella");
        const repositories = Array.from({ length: 9 }, (_, index) =>
          path.join(umbrella, `repo${index + 1}`),
        );
        for (const repository of repositories) {
          yield* fs.makeDirectory(repository, { recursive: true });
          for (const args of [
            ["init", "-b", "main"],
            ["config", "user.email", "launch@example.test"],
            ["config", "user.name", "Launch"],
            ["commit", "--allow-empty", "-m", "initial"],
          ]) {
            yield* git.execute({ operation: "launch-test", cwd: repository, args });
          }
        }
        const state: TaskFoldersTestState = {
          workspaceRoot: umbrella,
          trackedFolders: repositories.map((repository) => ({
            path: repository,
            name: path.basename(repository),
          })),
          thread: null,
        };
        const layerGit = GitVcsDriver.layer.pipe(
          Layer.provideMerge(ServerConfig.layerTest(umbrella, { prefix: "t3-launch-many-" })),
          Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
        );
        const layerTaskFolders = layerTaskFoldersWithGit(state).pipe(
          Layer.provide(layerGit),
          Layer.orDie,
        );

        yield* Effect.gen(function* () {
          const fixture = makeLaunchFixture({
            workspaceRoot: umbrella,
            taskFolders: Layer.succeed(TaskFolders.TaskFolders, yield* TaskFolders.TaskFolders),
          });
          yield* Effect.gen(function* () {
            const launches = yield* ThreadLaunch.ThreadLaunchService;
            // delegate_task has no way to name repositories, so a parent at the project root
            // must still get a worktree child that holds some of them.
            const exit = yield* Effect.exit(
              launches.childWorktreeRepositories({ projectId, parentWorktreePath: null }),
            );
            assert.isTrue(Exit.isSuccess(exit), String(exit));
            assert.deepStrictEqual(
              Exit.isSuccess(exit) ? exit.value?.map((repository) => repository.path) : null,
              repositories,
            );
            // A layout command chooses its own checkouts from an empty selection.
            yield* fs.writeFileString(
              path.join(umbrella, "t3.json"),
              JSON.stringify({ worktreeLayout: { create: "true" } }),
            );
            assert.isUndefined(
              yield* launches.childWorktreeRepositories({ projectId, parentWorktreePath: null }),
            );
          }).pipe(Effect.provide(fixture.layer));
        }).pipe(Effect.provide(layerTaskFolders));
      }),
    ),
);

it.live(
  "a worktree child of a root thread with more than 8 discovered repositories skips a broken one",
  () =>
    withGitRepo("launch-child-broken-", ({ tmp, git }) =>
      Effect.gen(function* () {
        const count = 9;
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const umbrella = path.join(tmp, "umbrella");
        const repositories = Array.from({ length: count }, (_, index) =>
          path.join(umbrella, `repo${index + 1}`),
        );
        for (const repository of repositories) {
          yield* fs.makeDirectory(repository, { recursive: true });
          for (const args of [
            ["init", "-b", "main"],
            ["config", "user.email", "launch@example.test"],
            ["config", "user.name", "Launch"],
            ["commit", "--allow-empty", "-m", "initial"],
          ]) {
            yield* git.execute({ operation: "launch-test", cwd: repository, args });
          }
        }
        // Make one auto-discovered nested repository unable to create a worktree.
        yield* fs.writeFileString(path.join(repositories.at(-1)!, ".git", "worktrees"), "");
        const state: TaskFoldersTestState = {
          workspaceRoot: umbrella,
          trackedFolders: [],
          thread: null,
        };
        const layerGit = GitVcsDriver.layer.pipe(
          Layer.provideMerge(ServerConfig.layerTest(umbrella, { prefix: "t3-launch-broken-" })),
          Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
        );
        const layerTaskFolders = layerTaskFoldersWithGit(state).pipe(
          Layer.provide(layerGit),
          Layer.orDie,
        );

        yield* Effect.gen(function* () {
          const taskFolders = yield* TaskFolders.TaskFolders;
          const fixture = makeLaunchFixture({
            workspaceRoot: umbrella,
            taskFolders: Layer.succeed(TaskFolders.TaskFolders, taskFolders),
          });
          yield* Effect.gen(function* () {
            const launches = yield* ThreadLaunch.ThreadLaunchService;
            const childRepositories = yield* launches.childWorktreeRepositories({
              projectId,
              parentWorktreePath: null,
            });
            const launched = yield* launches.launch({
              ...launchInput({
                command: "launch:child-broken",
                thread: "thread:child-broken",
                message: "Start",
                workspace: {
                  type: "worktree",
                  baseRef: "HEAD",
                  // As delegate_task passes them for a parent at the project root.
                  ...(childRepositories === undefined
                    ? {}
                    : { repositories: childRepositories, discoveredOptional: true }),
                },
              }),
              createdBy: "agent",
              creationSource: "mcp",
            });
            const settled = yield* preparationSettled(launched.threadId);
            assert.equal(settled.runs[0]?.status, "starting");
            const worktreePath = settled.thread.worktreePath;
            assert(worktreePath !== null);
            const createdFolder = yield* taskFolders.find(worktreePath);
            assert.lengthOf(createdFolder?.repositories ?? [], count - 1);
          }).pipe(Effect.provide(fixture.layer));
        }).pipe(Effect.provide(layerTaskFolders));
      }),
    ),
);

/** Servers that run one after the other on one database, as a restart leaves them. */
const withRestarts = <A, E>(
  prefix: string,
  run: (ctx: {
    readonly repo: string;
    readonly git: GitVcsDriver.GitVcsDriver["Service"];
    readonly turns: Array<McpToolkitSupport.ScriptedStartedTurn>;
    readonly startServer: (
      options?: Omit<LaunchFixtureOptions, "workspaceRoot"> & {
        readonly sessionBoxes?: T4SessionBoxManager.T4SessionBoxManager["Service"];
      },
    ) => Effect.Effect<
      {
        readonly setupCalls: ReadonlyArray<ProjectSetupScriptRunner.ProjectSetupScriptRunnerInput>;
        readonly use: <B, F>(effect: Effect.Effect<B, F, LaunchServer>) => Effect.Effect<B, F>;
        readonly close: Effect.Effect<void>;
      },
      never,
      Scope.Scope
    >;
  }) => Effect.Effect<A, E, FileSystem.FileSystem | Path.Path | Scope.Scope>,
) =>
  withGitRepo(prefix, ({ tmp, repo, git }) =>
    Effect.gen(function* () {
      const path = yield* Path.Path;
      const databaseLayer = SqlitePersistence.layerFromPath(path.join(tmp, "state.sqlite")).pipe(
        Layer.provide(NodeServices.layer),
      );
      // Migrate the file first, as an existing install's database already is.
      yield* Effect.provide(Effect.void, databaseLayer);
      const turns: Array<McpToolkitSupport.ScriptedStartedTurn> = [];
      const adapter = McpToolkitSupport.makeScriptedProviderAdapter({
        instanceId: modelSelection.instanceId,
        driver: ProviderDriverKind.make("codex"),
        model: modelSelection.model,
        cwd: repo,
        capabilities: CodexProviderCapabilities,
        turns,
      });
      return yield* run({
        repo,
        git,
        turns,
        startServer: ({ sessionBoxes, ...options } = {}) =>
          Effect.gen(function* () {
            const scope = yield* Scope.make();
            yield* Effect.addFinalizer(() => Scope.close(scope, Exit.void));
            const fixture = makeLaunchFixture({
              workspaceRoot: repo,
              worktreesDirectory: path.join(tmp, "worktrees"),
              databaseLayer,
              adapter,
              ...options,
            });
            const context = yield* Layer.buildWithScope(Layer.fresh(fixture.layer), scope).pipe(
              Effect.orDie,
            );
            return {
              setupCalls: fixture.setupCalls,
              use: (effect) =>
                (sessionBoxes === undefined
                  ? effect
                  : Effect.provideService(
                      effect,
                      T4SessionBoxManager.T4SessionBoxManager,
                      sessionBoxes,
                    )
                ).pipe(Effect.provideContext(context)),
              close: Scope.close(scope, Exit.void),
            };
          }),
      });
    }).pipe(Effect.scoped),
  );

type LaunchServer = Layer.Success<ReturnType<typeof makeLaunchFixture>["layer"]>;

/** What the server does with the runs its recovery kept, once it accepts commands. */
const recoverAndPrepare = Effect.gen(function* () {
  const recovery = yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService;
  const launches = yield* ThreadLaunch.ThreadLaunchService;
  const { preparingRuns } = yield* recovery.recover;
  for (const { threadId, runId } of preparingRuns) {
    yield* launches.prepareRun({
      commandId: CommandId.make(`command:restart:${runId}`),
      threadId,
      runId,
    });
  }
  return preparingRuns;
});

const hold = Effect.gen(function* () {
  const entered = yield* Deferred.make<void>();
  const release = yield* Deferred.make<void>();
  return {
    entered: Deferred.await(entered),
    release: Deferred.succeed(release, undefined),
    wait: Deferred.succeed(entered, undefined).pipe(Effect.andThen(Deferred.await(release))),
  };
});

const noScript = { status: "no-script" as const };

it.live.each([
  { createdBy: "user", cut: "stop" },
  { createdBy: "agent", cut: "stop" },
  { createdBy: "user", cut: "crash" },
  { createdBy: "agent", cut: "crash before the checkout" },
  { createdBy: "user", cut: "crash, and the worktree is gone" },
  { createdBy: "user", cut: "stop, while the setup ends" },
] as const)("a setup for a $createdBy that a restart cuts is done once more: $cut", (scenario) =>
  withRestarts("launch-restart-", ({ repo, git, turns, startServer }) =>
    Effect.gen(function* () {
      const fs = yield* FileSystem.FileSystem;
      const cut = yield* hold;
      const beforeCheckout = scenario.cut === "crash before the checkout";
      const first = yield* startServer(
        beforeCheckout
          ? { beforeCheckout: cut.wait }
          : { runSetup: () => cut.wait.pipe(Effect.as(noScript)) },
      );
      const request = {
        ...launchInput({
          command: "command:launch:cut",
          message: "Start",
          workspace: { type: "worktree", baseRef: "main", branch: "feature/cut" },
        }),
        createdBy: scenario.createdBy,
        creationSource: scenario.createdBy === "agent" ? "mcp" : "web",
      } as const;
      const threads = ThreadManagement.ThreadManagementService;
      const threadId = yield* first.use(
        Effect.gen(function* () {
          const { threadId } = yield* (yield* ThreadLaunch.ThreadLaunchService).launch(request);
          yield* cut.entered;
          const recovery = yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService;
          const { thread } = yield* (yield* threads).getThreadProjection(threadId);
          assert.equal(thread.worktreePath === null, beforeCheckout);
          if (scenario.cut.startsWith("stop")) yield* recovery.reconcile("shutdown");
          if (scenario.cut === "stop, while the setup ends") {
            yield* cut.release;
            yield* preparationSettled(threadId);
          }
          if (scenario.cut === "crash, and the worktree is gone") {
            yield* git.removeWorktree({ cwd: repo, path: thread.worktreePath!, force: true });
          }
          return threadId;
        }),
      );
      // A crashed server wrote nothing more, so that one just stays open and idle.
      if (scenario.cut.startsWith("stop")) yield* first.close;

      const again = yield* hold;
      const second = yield* startServer({
        runSetup: () => again.wait.pipe(Effect.as(noScript)),
      });
      const settled = yield* second.use(
        Effect.gen(function* () {
          const launches = yield* ThreadLaunch.ThreadLaunchService;
          const before = yield* (yield* threads).getThreadProjection(threadId);
          const kept = yield* recoverAndPrepare;
          const after = yield* (yield* threads).getThreadProjection(threadId);
          if (scenario.cut === "stop, while the setup ends") {
            assert.deepEqual(kept, []);
            assert.equal(after.runs[0]?.status, "starting");
            return after;
          }
          assert.deepEqual(kept, [{ threadId, runId: before.runs[0]!.id }]);
          for (const { runs, turnItems } of [before, after]) {
            assert.deepEqual(
              runs.map((run) => run.status),
              ["preparing"],
            );
            assert.deepEqual(
              turnItems.filter(
                ({ type, status }) =>
                  type === "system_notice" ||
                  type === "run_interrupt_result" ||
                  status === "cancelled",
              ),
              [],
            );
          }
          // The caller asks again under its own key while the setup runs.
          const repeated = yield* launches.launch(request);
          assert.equal(repeated.threadId, threadId);
          yield* again.entered;
          yield* launches.launch(request);
          yield* again.release;
          return yield* preparationSettled(threadId);
        }),
      );
      assert.deepEqual(
        settled.runs.map((run) => run.status),
        ["starting"],
      );
      assert.equal(second.setupCalls.length, scenario.cut === "stop, while the setup ends" ? 0 : 1);
      assert.equal(settled.thread.branch, "feature/cut");
      assert.isTrue(yield* fs.exists(settled.thread.worktreePath!));
      const { stdout } = yield* git.execute({
        operation: "launch-test",
        cwd: repo,
        args: ["worktree", "list", "--porcelain"],
      });
      assert.equal(stdout.split("\n").filter((line) => line.startsWith("worktree ")).length, 2);
      yield* second.use(
        Effect.gen(function* () {
          yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
        }),
      );
      assert.deepEqual(
        turns.map(({ turn }) => turn.threadId),
        [threadId],
      );
    }),
  ),
);

it.live("a helper whose setup a restart cuts still gives its parent a result", () =>
  withRestarts("launch-restart-helper-", ({ repo, turns, startServer }) =>
    Effect.gen(function* () {
      const parentThreadId = ThreadId.make("thread:restart-parent");
      const delegate = Effect.fn("launchTest.delegate")(function* (parentRunId: RunId) {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        const parent = yield* orchestrator.getThreadProjection(parentThreadId);
        const parentRun = parent.runs.find((run) => run.id === parentRunId)!;
        const commandId = CommandId.make("command:restart-delegate");
        const { storedEvents } = yield* orchestrator.dispatch({
          type: "delegated_task.request",
          commandId,
          parentThreadId,
          parentRunId,
          parentNodeId: parentRun.rootNodeId!,
          task: "Review the change",
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          workspaceStrategy: { type: "worktree", baseRef: "main" },
          completionWake: "always",
          createdBy: "agent",
          creationSource: "mcp",
        });
        const created = storedEvents.find(({ event }) => event.type === "run.created")!.event;
        if (created.type !== "run.created") return assert.fail("no run was created");
        yield* (yield* ThreadLaunch.ThreadLaunchService).prepareRun({
          commandId,
          threadId: created.threadId,
          runId: created.payload.id,
        });
        return { threadId: created.threadId, runId: created.payload.id };
      });
      const task = Effect.gen(function* () {
        const orchestrator = yield* Orchestrator.OrchestratorV2;
        return (yield* orchestrator.getThreadProjection(parentThreadId)).subagents[0]!;
      });

      const cut = yield* hold;
      const first = yield* startServer({ runSetup: () => cut.wait.pipe(Effect.as(noScript)) });
      const { parentRunId, child } = yield* first.use(
        Effect.gen(function* () {
          const threads = yield* ThreadManagement.ThreadManagementService;
          yield* threads.dispatch({
            type: "thread.create",
            commandId: CommandId.make("command:restart-parent"),
            threadId: parentThreadId,
            projectId,
            title: "Parent",
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            branch: null,
            worktreePath: repo,
            createdBy: "user",
            creationSource: "web",
          });
          yield* threads.dispatch({
            type: "message.dispatch",
            commandId: CommandId.make("command:restart-parent:message"),
            threadId: parentThreadId,
            messageId: MessageId.make("message:restart-parent"),
            text: "Have it reviewed",
            attachments: [],
            dispatchMode: { type: "start_immediately" },
            createdBy: "user",
            creationSource: "web",
          });
          yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
          const parentRunId = (yield* threads.getThreadProjection(parentThreadId)).runs[0]!.id;
          const child = yield* delegate(parentRunId);
          yield* cut.entered;
          yield* (yield* ProviderRuntimeRecovery.ProviderRuntimeRecoveryService).reconcile(
            "shutdown",
          );
          return { parentRunId, child };
        }),
      );
      yield* first.close;
      turns.splice(0);

      const second = yield* startServer();
      yield* second.use(
        Effect.gen(function* () {
          const orchestrator = yield* Orchestrator.OrchestratorV2;
          assert.deepEqual(yield* recoverAndPrepare, [child]);
          yield* orchestrator.recoverDelegatedTasks;
          assert.include(yield* task, { status: "running", result: null });
          assert.deepEqual(yield* delegate(parentRunId), child);
          yield* preparationSettled(child.threadId);
          yield* (yield* EffectWorker.OrchestrationEffectWorkerV2).drain();
          assert.equal(second.setupCalls.length, 1);
          const started = turns.filter(({ turn }) => turn.threadId === child.threadId);
          assert.equal(started.length, 1);

          const { events, turn } = started[0]!;
          const driver = ProviderDriverKind.make("codex");
          const providerTurnId = ProviderTurnId.make(`provider-turn:${turn.attemptId}`);
          const finished = yield* (yield* ThreadManagement.ThreadManagementService)
            .streamStoredEventsFrom({ threadId: parentThreadId })
            .pipe(
              Stream.filter(
                ({ event }) =>
                  event.type === "subagent.updated" && event.payload.status === "completed",
              ),
              Stream.runHead,
              Effect.forkScoped,
            );
          yield* Queue.offer(events, {
            type: "turn.terminal",
            driver,
            providerThreadId: turn.providerThread.id,
            providerTurnId,
            runOrdinal: turn.runOrdinal,
            status: "completed",
            failure: null,
            threadDisposition: "reusable",
          });
          yield* Fiber.join(finished);
          assert.include(yield* task, { status: "completed" });
        }).pipe(Effect.scoped),
      );
    }),
  ),
);

/** Session Boxes in memory. They outlive the servers, as the machines do. */
const makeSessionBoxes = () => {
  const boxes: Array<{
    readonly boxId: string;
    readonly threadId: string;
    readonly worktreePath: string;
    hasWorktree: boolean;
    state: "running" | "terminated";
  }> = [];
  const state = { mayEnd: true, afterProvision: Effect.void as Effect.Effect<void> };
  const live = (match: (box: (typeof boxes)[number]) => boolean) =>
    boxes.find((box) => box.state === "running" && match(box)) ?? null;
  const service = {
    getConfig: () => ({ worktreesDir: "/boxes" }),
    isProjectOptedIn: () => true,
    getBoxForPath: (worktreePath: string) =>
      Effect.sync(() => live((box) => box.worktreePath === worktreePath)),
    getBoxForThread: (threadId: string) =>
      Effect.sync(() => live((box) => box.threadId === threadId)),
    attachThreadToWorktree: () => Effect.succeed(null),
    fsStat: (box: (typeof boxes)[number]) => Effect.sync(() => ({ exists: box.hasWorktree })),
    endEmptyBoxes: (threadId: string) =>
      Effect.suspend(() => {
        const box = live((candidate) => candidate.threadId === threadId);
        if (box === null) return Effect.void;
        if (!state.mayEnd) {
          return Effect.fail(
            new T4SessionBoxManager.T4SessionBoxError({
              operation: "terminate",
              boxId: box.boxId,
              reason: "terminate_failed",
            }),
          );
        }
        box.state = "terminated";
        return Effect.void;
      }),
    provisionBoxForThread: (input: { readonly threadId: string; readonly worktreePath: string }) =>
      Effect.suspend(() => {
        const box = {
          boxId: `box-${boxes.length + 1}`,
          threadId: input.threadId,
          worktreePath: input.worktreePath,
          hasWorktree: false,
          state: "running" as const,
        };
        boxes.push(box);
        return Effect.as(state.afterProvision, { box });
      }),
    runCommand: (boxId: string, command: { readonly args: ReadonlyArray<string> }) =>
      Effect.sync(() => {
        if (command.args[0] === "worktree") {
          live((box) => box.boxId === boxId)!.hasWorktree = true;
        }
        return { code: 0, timedOut: false, stdout: "", stderr: "" };
      }),
    terminateBox: () => Effect.succeed({ ok: true }),
  } as unknown as T4SessionBoxManager.T4SessionBoxManager["Service"];
  return { boxes, state, service };
};

it.live.each(["empty", "not ended", "with its worktree", "without its worktree"] as const)(
  "a Session Box that a crash during the setup left: $0",
  (left) =>
    withRestarts("launch-restart-box-", ({ startServer }) =>
      Effect.gen(function* () {
        const { boxes, state, service } = makeSessionBoxes();
        const cut = yield* hold;
        const made = left === "with its worktree" || left === "without its worktree";
        if (!made) state.afterProvision = cut.wait;
        const first = yield* startServer({
          sessionBoxes: service,
          runSetup: () => cut.wait.pipe(Effect.as(noScript)),
        });
        const threadId = yield* first.use(
          Effect.gen(function* () {
            const launched = yield* (yield* ThreadLaunch.ThreadLaunchService).launch(
              launchInput({
                command: "command:launch:box",
                message: "Start",
                workspace: { type: "worktree", baseRef: "main", branch: "feature/cut" },
              }),
            );
            yield* cut.entered;
            return launched.threadId;
          }),
        );
        state.afterProvision = Effect.void;
        if (left === "without its worktree") boxes[0]!.hasWorktree = false;
        if (left === "not ended") state.mayEnd = false;

        const second = yield* startServer({ sessionBoxes: service });
        const settled = yield* second.use(
          Effect.gen(function* () {
            const launches = yield* ThreadLaunch.ThreadLaunchService;
            const [run] = yield* recoverAndPrepare;
            const settled = yield* preparationSettled(threadId);
            if (left !== "not ended") return settled;
            assert.equal(settled.runs[0]?.status, "failed");
            const failure = settled.turnItems.find((item) => item.type === "error");
            assert.include(
              failure?.type === "error" ? failure.failure.message : "",
              "Session box terminate failed (box-1): terminate_failed",
            );
            assert.equal(boxes.length, 1);
            state.mayEnd = true;
            const retried = yield* launches.retryPreparation({
              ...run!,
              commandId: CommandId.make("retry-box"),
            });
            return yield* preparationSettled(threadId, retried.sequence);
          }),
        );
        assert.equal(settled.runs[0]?.status, "starting");
        assert.equal(settled.thread.worktreePath, "/boxes/feature-cut");
        assert.deepEqual(
          boxes.map((box) => [box.worktreePath, box.state]),
          left === "with its worktree"
            ? [["/boxes/feature-cut", "running"]]
            : [
                ["/boxes/feature-cut", "terminated"],
                ["/boxes/feature-cut", "running"],
              ],
        );
      }),
    ),
);
