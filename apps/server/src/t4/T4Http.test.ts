// oxlint-disable effecttsgo/node-builtin-import -- tests write temporary account state files.
// oxlint-disable effecttsgo/process-env-in-effect -- tests configure T4_*_ACCOUNTS env vars.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeHttpServer from "@effect/platform-node/NodeHttpServer";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  AuthSessionId,
  CommandId,
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderThreadId,
  ProviderSessionId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2ThreadShell,
  type Project as ProjectRecord,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Digest from "effect/crypto/Digest";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import { Tool } from "effect/ai";
import * as HttpRouter from "effect/http/HttpRouter";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";
import { vi } from "vite-plus/test";

import { EnvironmentAuth } from "../auth/EnvironmentAuth.ts";
import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import { McpSessionRegistry } from "../mcp/McpSessionRegistry.ts";
import {
  idleThreadProjection,
  liveThreadShell,
  liveThreadsLayer,
} from "../mcp/McpToolAccess.testkit.ts";
import { ToolSearchToolkit } from "../mcp/toolkits/toolSearch/tools.ts";
import { CodexProviderCapabilities } from "../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as CommandReceiptStore from "../orchestration-v2/CommandReceiptStore.ts";
import { EventSinkV2 } from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProviderAdapterRegistry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ProviderSessionManager from "../orchestration-v2/ProviderSessionManager.ts";
import * as ThreadLaunch from "../orchestration-v2/ThreadLaunchService.ts";
import { limitRecoveryCommand } from "../orchestration-v2/usageLimitRecovery.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import {
  ThreadManagementService,
  type ThreadManagementServiceShape,
} from "../orchestration-v2/ThreadManagementService.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as Project from "../project/ProjectService.ts";
import * as ProjectSetupScriptRunner from "../project/ProjectSetupScriptRunner.ts";
import * as ScheduledTasks from "../scheduledTasks/ScheduledTaskService.ts";
import * as ServerConfig from "../config.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import { QUESTION_POSTED_NOTE } from "./questionsAsMessages.ts";
import { accountStateWritten } from "./accountStateFile.ts";
import { markClaudeAccountExhausted, resetClaudeAccountState } from "./claudeAccounts.ts";
import { bookedLogin, findStart, resetResumePace, takeStart, setLine } from "./limitResumePace.ts";
import { codexAccountSessionId, resetCodexAccountState } from "./codexAccounts.ts";
import * as T4Config from "./T4Config.ts";
import * as T4ColdArchive from "./T4ColdArchive.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4Http from "./T4Http.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4ReplyStreams from "./T4ReplyStreams.ts";
import * as T4ReplyWatch from "./T4ReplyWatch.ts";
import * as T4Spawn from "./T4Spawn.ts";
import * as T4Sql from "./T4Sql.ts";
import * as T4Store from "./T4Store.ts";
import * as T4Usage from "./T4Usage.ts";
import { loadSessionBoxConfig } from "./remote/sessionBoxConfig.ts";
import * as T4SessionBoxManager from "./remote/T4SessionBoxManager.ts";

it.effect(
  "requires read access and returns just the registered tool names and original descriptions",
  () =>
    Effect.gen(function* () {
      const mcp = McpHttpServer.layerMcpTransport(McpHttpServer.layerToolSearch).pipe(
        Layer.provide(liveThreadsLayer),
        Layer.provide(ServerSettings.layerTest()),
        Layer.provide(Layer.mock(McpSessionRegistry)({})),
        Layer.provide(NodeServices.layer),
      );
      const { handler, dispose } = HttpRouter.toWebHandler(
        T4Http.layer.pipe(HttpRouter.provideRequest(mcp)),
        { disableLogger: true },
      );
      yield* Effect.addFinalizer(() => Effect.promise(dispose));
      const services = yield* Layer.build(
        Layer.mock(EnvironmentAuth)({
          authenticateHttpRequest: (request) =>
            Effect.succeed({
              sessionId: AuthSessionId.make("dashboard"),
              subject: "dashboard",
              method: "bearer-access-token",
              scopes: request.headers.authorization ? [AuthOrchestrationReadScope] : [],
            }),
        }),
      );
      const get = (read: boolean) =>
        Effect.promise(() =>
          handler(
            new Request("http://t4.local/api/t4/tool-descriptions", {
              headers: read ? { authorization: "Bearer fixture" } : {},
            }),
            Context.makeUnsafe(services.mapUnsafe),
          ),
        );
      expect((yield* get(false)).status).toBe(403);
      const response = yield* get(true);
      expect(response.status).toBe(200);
      expect(yield* Effect.promise(() => response.json())).toEqual({
        tools: [
          { name: "tool_call", description: expect.any(String) },
          {
            name: "tool_search",
            description: Tool.getDescription(ToolSearchToolkit.tools.tool_search),
          },
        ],
      });
    }),
);

it.effect("requires read access and pages shipped releases by deployment time with all ties", () =>
  Effect.gen(function* () {
    const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
    yield* Effect.addFinalizer(() => Effect.promise(dispose));
    const services = yield* Layer.build(
      Layer.mergeAll(
        T4Store.layer.pipe(
          Layer.provide(T4Sql.layerMemory),
          Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
        ),
        Layer.mock(EnvironmentAuth)({
          authenticateHttpRequest: (request) =>
            Effect.succeed({
              sessionId: AuthSessionId.make("dashboard"),
              subject: "dashboard",
              method: "bearer-access-token",
              scopes: request.headers.authorization ? [AuthOrchestrationReadScope] : [],
            }),
        }),
      ),
    );
    const store = Context.get(services, T4Store.T4Store);
    const get = (query: string, read = true) =>
      Effect.promise(() =>
        handler(
          new Request(`http://t4.local/api/t4/releases?${query}`, {
            headers: read ? { authorization: "Bearer fixture" } : {},
          }),
          Context.makeUnsafe(services.mapUnsafe),
        ),
      );
    const at = "2026-12-12T09:15:00.000Z";
    const run = { projectId: "p", state: "shipped", releaseId: "run:1", deployedAt: at } as const;
    yield* store.updateRelease({ ...run, pr: 3, at: "2026-12-12T10:00:00.000Z" });
    yield* store.updateRelease({ ...run, pr: 4, at: "2026-12-12T10:01:00.000Z" });
    yield* store.updateRelease({
      projectId: "p",
      pr: 3,
      state: "shipped",
      releaseId: "manual:2",
      issue: "AI-20, AI-25",
      ownerThreadId: "owner",
      at: "2026-12-12T10:02:00.000Z",
    });
    yield* store.updateRelease({ ...run, projectId: "other", pr: 3, at });
    yield* store.updateRelease({
      projectId: "p",
      pr: 1,
      state: "shipped",
      at: "2026-12-01T01:00:00Z",
    });
    expect((yield* get("", false)).status).toBe(403);
    for (const query of ["limit=0", "limit=101", "before=invalid", "projectId="]) {
      expect((yield* get(query)).status).toBe(400);
    }
    const first = yield* get("limit=1");
    expect(first.status).toBe(200);
    const release = {
      id: `p:run:1:${at}`,
      projectId: "p",
      at,
      confirmed: false,
      items: [
        { pr: 3, issue: "AI-20, AI-25", ownerThreadId: "owner" },
        { pr: 4, issue: null, ownerThreadId: null },
      ],
    };
    expect(yield* Effect.promise(() => first.json())).toEqual({
      releases: [
        {
          ...release,
          id: `other:run:1:${at}`,
          projectId: "other",
          items: [{ pr: 3, issue: null, ownerThreadId: null }],
        },
        release,
      ],
      hasMore: true,
    });
    const scoped = yield* get("projectId=p&limit=1");
    expect(yield* Effect.promise(() => scoped.json())).toEqual({
      releases: [release],
      hasMore: true,
    });
    const next = yield* get(`before=${encodeURIComponent(at)}`);
    expect(yield* Effect.promise(() => next.json())).toMatchObject({
      releases: [{ at: "2026-12-01T01:00:00.000Z", confirmed: true, items: [{ pr: 1 }] }],
      hasMore: false,
    });
  }),
);

it.effect("returns option previews verbatim on live and message-mode question cards", () =>
  Effect.gen(function* () {
    const shell = liveThreadShell(ThreadId.make("thread"));
    const options = [
      { label: "Columns", description: "Side by side", preview: "\n  Left\t│ Right\n  A   │ B\n" },
      { label: "List", description: "One per row" },
      { label: "Blank", description: "Empty preview", preview: "" },
    ];
    const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
    yield* Effect.addFinalizer(() => Effect.promise(dispose));

    for (const mode of ["live", "message"] as const) {
      const requestId = RuntimeRequestId.make(mode);
      const services = yield* Layer.build(
        Layer.mergeAll(
          Layer.mock(EnvironmentAuth)({
            authenticateHttpRequest: () =>
              Effect.succeed({
                sessionId: AuthSessionId.make("dashboard"),
                subject: "dashboard",
                method: "bearer-access-token",
                scopes: [AuthOrchestrationReadScope],
              }),
          }),
          Layer.mock(ThreadManagementService)({
            getThreadShell: () => Effect.succeed(shell),
            getProjectThreadRecords: () =>
              Effect.succeed({
                ...idleThreadProjection(shell),
                runtimeRequests: [
                  {
                    id: requestId,
                    nodeId: NodeId.make("node"),
                    kind: "user_input",
                    status: "pending",
                    createdAt: shell.createdAt,
                    resolvedAt: null,
                    providerTurnId: null,
                    nativeRequestRef: null,
                    responseCapability:
                      mode === "live"
                        ? { type: mode, providerSessionId: ProviderSessionId.make("session") }
                        : { type: mode },
                  },
                ],
                turnItems: [
                  {
                    type: "user_input_request",
                    id: TurnItemId.make("item"),
                    requestId,
                    threadId: shell.id,
                    nodeId: null,
                    runId: null,
                    providerThreadId: null,
                    providerTurnId: null,
                    nativeItemRef: null,
                    parentItemId: null,
                    ordinal: 0,
                    status: "running",
                    title: null,
                    startedAt: shell.createdAt,
                    completedAt: null,
                    updatedAt: shell.updatedAt,
                    ...(mode === "message" ? { responseMode: mode } : {}),
                    questions: [
                      { id: "layout", header: "Layout", question: "Which layout?", options },
                    ],
                  },
                ],
              }),
          }),
        ),
      );
      const url = `http://t4.local/api/t4/threads/${shell.id}/question?requestId=${requestId}`;
      // Other routes in the operator API use services this GET never requests.
      const response = yield* Effect.promise(() =>
        handler(new Request(url), Context.makeUnsafe(services.mapUnsafe)),
      );
      expect(response.status).toBe(200);
      const card = yield* Effect.promise(() => response.json());
      expect(card).toHaveProperty("responseMode", mode);
      expect(card).toHaveProperty("questions.0.options", options);
    }
  }),
);

it.effect("drops send_to_user before a refused ask while keeping the accepted card brief", () =>
  Effect.gen(function* () {
    const shell = liveThreadShell(ThreadId.make("thread"));
    const runId = RunId.make("run-1");
    const requestId = RuntimeRequestId.make("req-open");
    const base = DateTime.toEpochMillis(shell.createdAt);
    const at = (offsetMs: number) => DateTime.makeUnsafe(base + offsetMs);
    const toolBase = {
      threadId: shell.id,
      nodeId: null,
      runId,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      title: null,
      input: {},
    };
    const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
    yield* Effect.addFinalizer(() => Effect.promise(dispose));

    const services = yield* Layer.build(
      Layer.mergeAll(
        Layer.mock(EnvironmentAuth)({
          authenticateHttpRequest: () =>
            Effect.succeed({
              sessionId: AuthSessionId.make("dashboard"),
              subject: "dashboard",
              method: "bearer-access-token",
              scopes: [AuthOrchestrationReadScope],
            }),
        }),
        Layer.mock(ThreadManagementService)({
          getThreadShell: () => Effect.succeed(shell),
          getProjectThreadRecords: (_target, _fields, options) => {
            const projection = idleThreadProjection(shell);
            const toolItems = [
              {
                ...toolBase,
                type: "dynamic_tool" as const,
                id: TurnItemId.make("send-stale"),
                ordinal: 0,
                status: "completed" as const,
                toolName: "mcp__t3-code__send_to_user",
                output: { sentMessage: "Stale brief" },
                startedAt: at(1_000),
                completedAt: at(1_000),
                updatedAt: at(1_000),
              },
              {
                ...toolBase,
                type: "dynamic_tool" as const,
                id: TurnItemId.make("ask-refused"),
                ordinal: 1,
                status: "failed" as const,
                toolName: "AskUserQuestion",
                output: "UI gate refused: origin/main moved",
                startedAt: at(2_000),
                completedAt: at(3_000),
                updatedAt: at(3_000),
              },
              {
                ...toolBase,
                type: "dynamic_tool" as const,
                id: TurnItemId.make("send-fresh"),
                ordinal: 2,
                status: "completed" as const,
                toolName: "mcp__t3-code__send_to_user",
                output: { sentMessage: "Fresh brief" },
                startedAt: at(10_000),
                completedAt: at(10_000),
                updatedAt: at(10_000),
              },
              {
                ...toolBase,
                type: "dynamic_tool" as const,
                id: TurnItemId.make("ask-accepted"),
                ordinal: 3,
                status: "failed" as const,
                toolName: "AskUserQuestion",
                output: QUESTION_POSTED_NOTE,
                startedAt: at(11_000),
                completedAt: at(11_990),
                updatedAt: at(11_990),
              },
            ];
            const requestItems = [
              {
                type: "user_input_request" as const,
                id: TurnItemId.make("item-open"),
                requestId,
                threadId: shell.id,
                nodeId: null,
                runId,
                providerThreadId: null,
                providerTurnId: null,
                nativeItemRef: null,
                parentItemId: null,
                ordinal: 4,
                status: "running" as const,
                title: null,
                startedAt: at(12_000),
                completedAt: null,
                updatedAt: at(12_000),
                responseMode: "message" as const,
                questions: [{ id: "q", header: "UI", question: "Approve?", options: [] }],
              },
            ];
            return Effect.succeed({
              ...projection,
              runtimeRequests: [
                {
                  id: requestId,
                  nodeId: NodeId.make("node"),
                  kind: "user_input" as const,
                  status: "pending" as const,
                  createdAt: at(12_000),
                  resolvedAt: null,
                  providerTurnId: null,
                  nativeRequestRef: null,
                  responseCapability: { type: "message" as const },
                },
              ],
              turnItems: options?.turnItemTypes?.includes("dynamic_tool")
                ? toolItems
                : requestItems,
              messages: [
                {
                  id: MessageId.make("msg-final"),
                  threadId: shell.id,
                  runId,
                  nodeId: null,
                  createdBy: "agent" as const,
                  creationSource: "provider" as const,
                  role: "assistant" as const,
                  text: "Card is open.",
                  createdAt: at(15_000),
                  updatedAt: at(15_000),
                  streaming: false,
                  attachments: [],
                },
              ],
            });
          },
        }),
      ),
    );
    const url = `http://t4.local/api/t4/threads/${shell.id}/question?requestId=${requestId}`;
    const response = yield* Effect.promise(() =>
      handler(new Request(url), Context.makeUnsafe(services.mapUnsafe)),
    );
    expect(response.status).toBe(200);
    const card = (yield* Effect.promise(() => response.json())) as {
      brief: { text: string; parts?: Array<{ text: string }> };
    };
    expect(card.brief.parts?.map((p) => p.text)).toEqual(["Fresh brief", "Card is open."]);
  }),
);

const makeLaunchHttpHarness = Effect.fn("test.makeLaunchHttpHarness")(function* (options?: {
  readonly onFirstLaunch?: () => Effect.Effect<void, string>;
  readonly gitBranches?: ReadonlyArray<string>;
  readonly isGitRepo?: boolean;
}) {
  const projectId = ProjectId.make("project:usa-rs");
  const threads = new Map<ThreadId, OrchestrationV2ThreadShell>();
  const pendingBranches = new Map<ProjectId, Set<string>>();
  const launchedInputs: Array<ThreadLaunch.ThreadLaunchInput> = [];
  let firstCall = true;

  const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
  yield* Effect.addFinalizer(() => Effect.promise(dispose));

  const storeLayer = T4Store.layer.pipe(
    Layer.provideMerge(T4Sql.layerMemory),
    Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  );

  const services = yield* Layer.build(
    Layer.mergeAll(
      storeLayer,
      T4Spawn.layer,
      NodeCrypto.layer,
      Layer.succeed(T4Config.T4ServerConfig, {
        ...T4Config.defaultT4ServerConfig,
        launchPresets: {
          codex: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-6.2-astra" },
        },
      }),
      Layer.mock(EnvironmentAuth)({
        authenticateHttpRequest: () =>
          Effect.succeed({
            sessionId: AuthSessionId.make("dashboard"),
            subject: "dashboard",
            method: "bearer-access-token",
            scopes: [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
          }),
      }),
      Layer.mock(T4Ledger.T4Ledger)({
        world: () =>
          Effect.sync(() => {
            const list = [...threads.values()];
            return {
              threads: list,
              byId: new Map(list.map((thread) => [thread.id as string, thread])),
              releaseManagers: new Set<string>(),
              open: [],
              live: [],
            };
          }),
        isReleaseManager: () => false,
        facts: () => ({ isReleaseManager: false, owes: 0, owedBy: 0 }),
      }),
      Layer.mock(Project.ProjectService)({
        getById: (id) =>
          Effect.succeed(
            id === projectId
              ? Option.some({
                  id,
                  title: "usa-rs",
                  workspaceRoot: "/srv/Code/usa-rs",
                } as unknown as ProjectRecord)
              : Option.none(),
          ),
      }),
      Layer.mock(ProcessRunner.ProcessRunner)({
        run: (cmd) => {
          const ok = (stdout: string, code = 0): ProcessRunner.ProcessRunOutput => ({
            code: ChildProcessSpawner.ExitCode(code),
            stdout,
            stderr: "",
            timedOut: false,
            stdoutTruncated: false,
            stderrTruncated: false,
            stdoutInvalidUtf8: false,
            stderrInvalidUtf8: false,
          });
          if (cmd.args.includes("--is-inside-work-tree")) {
            return Effect.succeed(options?.isGitRepo === false ? ok("", 128) : ok("true\n", 0));
          }
          if (cmd.args.includes("for-each-ref")) {
            return Effect.succeed(ok(`${(options?.gitBranches ?? ["main"]).join("\n")}\n`));
          }
          return Effect.succeed(ok(""));
        },
      }),
      Layer.mock(ThreadLaunch.ThreadLaunchService)({
        pendingWorktreeBranches: (pid) => Effect.sync(() => [...(pendingBranches.get(pid) ?? [])]),
        launch: (input) =>
          Effect.gen(function* () {
            if (firstCall) {
              firstCall = false;
              if (options?.onFirstLaunch !== undefined) {
                yield* options.onFirstLaunch().pipe(
                  Effect.mapError(
                    (cause) =>
                      new ThreadLaunch.ThreadLaunchError({
                        operation: "create-thread",
                        commandId: input.commandId,
                        projectId: input.projectId,
                        cause,
                      }),
                  ),
                );
              }
            }
            launchedInputs.push(input);
            const branch =
              input.workspaceStrategy.type === "worktree"
                ? (input.workspaceStrategy.branch ?? null)
                : null;
            if (input.workspaceStrategy.type === "worktree" && branch !== null) {
              let set = pendingBranches.get(input.projectId);
              if (set === undefined) pendingBranches.set(input.projectId, (set = new Set()));
              set.add(branch);
            }
            const threadId = input.threadId ?? ThreadId.make(`t4-${launchedInputs.length}`);
            const shell: OrchestrationV2ThreadShell = {
              ...liveThreadShell(threadId),
              projectId: input.projectId,
              title: input.title,
              status: "preparing",
              branch,
              worktreePath: null,
            };
            threads.set(threadId, shell);
            return {
              threadId,
              projection: idleThreadProjection(shell),
              resumed: false,
            };
          }),
      }),
    ),
  );

  const postLaunch = (
    payload: Record<string, unknown>,
    headers: Readonly<Record<string, string>> = {},
  ) =>
    Effect.promise(() =>
      handler(
        new Request("http://t4.local/api/t4/launch", {
          method: "POST",
          headers: { "content-type": "application/json", ...headers },
          body: JSON.stringify(payload),
        }),
        Context.makeUnsafe(services.mapUnsafe),
      ),
    ).pipe(
      Effect.flatMap((response) =>
        Effect.promise(() => response.json() as Promise<Record<string, unknown>>).pipe(
          Effect.map((body) => ({ status: response.status, body })),
        ),
      ),
    );

  return { projectId, postLaunch, launchedInputs, threads };
});

it.effect(
  "POST /api/t4/launch directs an overlapping ordinary start to the first working owner with HTTP 409",
  () =>
    Effect.gen(function* () {
      const entered = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const harness = yield* makeLaunchHttpHarness({
        onFirstLaunch: () =>
          Deferred.succeed(entered, undefined).pipe(Effect.andThen(Deferred.await(release))),
      });
      const payload = {
        projectId: harness.projectId,
        title: "USA-4581 Confirm how ATS Manufacturing can get set up for EDI",
        message: "Own USA-4581 end to end",
        branch: "max/usa-4581-confirm-edi",
        issues: ["USA-4581"],
        modelPreset: "codex",
      };

      const firstFiber = yield* harness.postLaunch(payload).pipe(Effect.forkChild);
      yield* Deferred.await(entered);
      const secondFiber = yield* harness
        .postLaunch({ ...payload, message: "Second overlapping launch with user notes" })
        .pipe(Effect.forkChild);

      yield* Deferred.succeed(release, undefined);
      const [first, second] = yield* Effect.all([Fiber.join(firstFiber), Fiber.join(secondFiber)]);

      expect(first.status).toBe(200);
      expect(second.status).toBe(409);
      expect(first.body).toMatchObject({
        title: payload.title,
        branch: "max/usa-4581-confirm-edi",
      });
      expect(harness.launchedInputs).toHaveLength(1);

      expect(second.body).toEqual({
        error: expect.stringContaining("USA-4581 is owned by"),
        owner: {
          threadId: first.body.threadId,
          title: payload.title,
          state: "running",
        },
      });
    }),
);

it.effect(
  "POST /api/t4/launch gives an overlapping forced start its own branch even while the first checkout is pending",
  () =>
    Effect.gen(function* () {
      const entered = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const harness = yield* makeLaunchHttpHarness({
        onFirstLaunch: () =>
          Deferred.succeed(entered, undefined).pipe(Effect.andThen(Deferred.await(release))),
      });
      const base = {
        projectId: harness.projectId,
        title: "USA-4581 Confirm how ATS Manufacturing can get set up for EDI",
        message: "Own USA-4581",
        branch: "max/usa-4581-confirm-edi",
        issues: ["USA-4581"],
        modelPreset: "codex",
      };

      const firstFiber = yield* harness.postLaunch(base).pipe(Effect.forkChild);
      yield* Deferred.await(entered);
      const forcedFiber = yield* harness
        .postLaunch({ ...base, force: true })
        .pipe(Effect.forkChild);

      yield* Deferred.succeed(release, undefined);
      const [first, forced] = yield* Effect.all([Fiber.join(firstFiber), Fiber.join(forcedFiber)]);

      expect(first.status).toBe(200);
      expect(forced.status).toBe(200);
      expect(first.body.threadId).not.toBe(forced.body.threadId);
      expect(first.body.branch).toBe("max/usa-4581-confirm-edi");
      expect(forced.body.branch).toMatch(/^max\/usa-4581-confirm-edi-[0-9a-f]{4}$/);
      expect(harness.launchedInputs).toHaveLength(2);
    }),
);

it.effect(
  "POST /api/t4/launch lets a waiting start proceed when the first attempt fails and keeps non-conflict error shapes",
  () =>
    Effect.gen(function* () {
      const entered = yield* Deferred.make<void>();
      const release = yield* Deferred.make<void>();
      const harness = yield* makeLaunchHttpHarness({
        onFirstLaunch: () =>
          Deferred.succeed(entered, undefined).pipe(
            Effect.andThen(Deferred.await(release)),
            Effect.andThen(Effect.fail("simulated launch error")),
          ),
      });
      const payload = {
        projectId: harness.projectId,
        title: "USA-4581 Retry after failure",
        message: "Own USA-4581",
        branch: "max/usa-4581-retry",
        issues: ["USA-4581"],
        modelPreset: "codex",
      };

      const firstFiber = yield* harness.postLaunch(payload).pipe(Effect.forkChild);
      yield* Deferred.await(entered);
      const secondFiber = yield* harness.postLaunch(payload).pipe(Effect.forkChild);

      yield* Deferred.succeed(release, undefined);
      const [first, second] = yield* Effect.all([Fiber.join(firstFiber), Fiber.join(secondFiber)]);

      expect(first.status).toBe(500);
      expect(first.body).toEqual({ error: "t4 api request failed" });
      expect(second.status).toBe(200);
      expect(second.body.branch).toBe("max/usa-4581-retry");
      expect(harness.launchedInputs).toHaveLength(1);

      const missingModel = yield* harness.postLaunch({
        projectId: harness.projectId,
        title: "No model",
        message: "Hello",
      });
      expect(missingModel.status).toBe(400);
      expect(missingModel.body).toEqual({
        error: "pass modelPreset or modelSelection (the client has no default model)",
      });

      const missingProject = yield* harness.postLaunch({
        projectId: ProjectId.make("project:missing"),
        title: "Missing project",
        message: "Hello",
        branch: "feat/missing",
        modelPreset: "codex",
      });
      expect(missingProject.status).toBe(404);
      expect(missingProject.body).toEqual({ error: "project not found" });
    }),
);

it.effect("POST /api/t4/launch marks the first message of a session a script starts (AI-891)", () =>
  Effect.gen(function* () {
    const harness = yield* makeLaunchHttpHarness();
    const payload = { projectId: harness.projectId, message: "Own it", modelPreset: "codex" };
    for (const headers of [{ "x-t4-sender": "script" }, { "x-t4-sender": "dashboard" }, {}])
      expect((yield* harness.postLaunch({ ...payload, title: "Own it" }, headers)).status).toBe(
        200,
      );
    const uuid = "[0-9a-f-]{36}";
    for (const [index, id] of ["t4:launch:script:", "t4:launch:", "t4:launch:"].entries()) {
      const launched = harness.launchedInputs[index]!;
      expect(launched.initialMessage?.messageId).toMatch(new RegExp(`^${id}${uuid}$`));
      expect(launched.commandId).toMatch(new RegExp(`^t4:launch:${uuid}$`));
      expect(launched.threadId).toMatch(new RegExp(`^t4-${uuid}$`));
      expect(launched).toMatchObject({ createdBy: "user", creationSource: "web" });
    }
  }),
);

const FUTURE_EXHAUSTION_EPOCH_MS = Date.UTC(2099, 0, 1);

it.effect(
  "rechecks a queued Claude retry after the pace wait and shares the timer's dispatch",
  () =>
    Effect.gen(function* () {
      const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-paced-resume-"));
      try {
        vi.stubEnv("T4_CLAUDE_ACCOUNTS_FILE", undefined);
        vi.stubEnv("T4_CLAUDE_ACCOUNTS_STATE", NodePath.join(dir, "state.json"));
        NodeFS.writeFileSync(NodePath.join(dir, "seat.token"), "token");
        vi.stubEnv("T4_CLAUDE_ACCOUNTS", NodePath.join(dir, "seat.token"));
        vi.stubEnv("CLAUDE_CONFIG_DIR", dir);
        resetClaudeAccountState();
        resetResumePace();
        const start = Date.UTC(2026, 11, 18, 18, 30);
        yield* TestClock.setTime(start);
        const pace = { batch: 1, gapMs: 300_000 };
        const resetAt = "2026-12-18T18:00:00.000Z";
        const runId = RunId.make("stopped-on-answer");
        const instanceId = ProviderInstanceId.make("claudeAgent");
        const queued: OrchestrationV2ThreadShell = {
          ...liveThreadShell(ThreadId.make("waiting"), { activeRunId: null }),
          providerInstanceId: instanceId,
          modelSelection: { instanceId, model: "claude-opus-5-5" },
          status: "failed",
          latestRunId: runId,
          latestRunCompletedAt: DateTime.makeUnsafe(start - 3_600_000),
          lastErrorClass: "usage_limit",
          usageLimitResetAt: resetAt,
          limitRecovery: { runId, resetAt, autoResume: true, snooze: false },
        };
        let current = queued;
        const sent: Array<Parameters<ThreadManagementServiceShape["dispatch"]>[0]> = [];
        const retry = T4Http.resumeOnPace([queued], pace).pipe(
          Effect.provide(
            Layer.mergeAll(
              Layer.mock(T4Delivery.T4Delivery)({}),
              Layer.mock(T4Store.T4Store)({ metaValues: () => Effect.succeed(new Map()) }),
              Layer.mock(ThreadManagementService)({
                getThreadShell: () => Effect.sync(() => current),
                dispatch: (command) =>
                  Effect.sync(() => {
                    sent.push(command);
                    return { sequence: 1, storedEvents: [] };
                  }),
              }),
            ),
          ),
        );
        const other = { threadId: "other", instanceId, model: "claude-opus-5-5" };
        takeStart(other, start, { pace });
        const pending = yield* retry.pipe(Effect.forkChild);
        yield* TestClock.adjust("1 minute");
        const free = start + 30 * 60_000;
        markClaudeAccountExhausted("seat", free, start + 60_000);
        yield* TestClock.adjust("4 minutes");
        expect(yield* Fiber.join(pending)).toEqual([]);
        // It took no slot: the login's one slot is free at its reset.
        expect(findStart({ ...other, threadId: "next" }, start + pace.gapMs, { pace })).toEqual({
          retryAt: free,
          blocked: true,
        });
        yield* TestClock.adjust("25 minutes");
        current = { ...queued, latestRunId: RunId.make("another-failure") };
        expect(yield* retry).toEqual([]);
        current = queued;
        expect(yield* retry).toEqual([queued.id]);
        expect(sent).toEqual([limitRecoveryCommand(queued, true, free)]);
      } finally {
        vi.unstubAllEnvs();
        resetClaudeAccountState();
        resetResumePace();
        yield* Effect.promise(() => accountStateWritten(NodePath.join(dir, "state.json")));
        NodeFS.rmSync(dir, { recursive: true, force: true });
      }
    }),
);

it.effect(
  "resumeOnPace attaches t4:brief-resume and open-card prompt only when the open question briefStatus is interrupted (AI-803)",
  () =>
    Effect.gen(function* () {
      resetResumePace();
      try {
        const start = Date.UTC(2026, 11, 30, 18, 30);
        yield* TestClock.setTime(start);
        const at = (sec: number) => DateTime.makeUnsafe(start - 600_000 + sec * 1_000);
        const pace = { batch: 10, gapMs: 60_000 };
        const threadId = ThreadId.make("thread:usa-6117-resume");
        const requestId = RuntimeRequestId.make("req-ui-6117");
        const askRunId = RunId.make("run-26");
        const bgLimitRunId = RunId.make("run-30");
        const instanceId = ProviderInstanceId.make("antigravity");

        const makeQueued = (latestRunId: RunId): OrchestrationV2ThreadShell => ({
          ...liveThreadShell(threadId, { activeRunId: null }),
          providerInstanceId: instanceId,
          modelSelection: { instanceId, model: "gemini-4-neon" },
          status: "failed",
          latestRunId,
          latestRunCompletedAt: at(120),
          lastErrorClass: "usage_limit",
          pendingRuntimeRequest: {
            id: requestId,
            kind: "user_input",
            createdAt: at(10),
            blocking: false,
          },
        });

        const runCase = (mode: "ready" | "interrupted" | "missing") =>
          Effect.gen(function* () {
            const queued = makeQueued(mode === "ready" ? bgLimitRunId : askRunId);
            const delivered: Array<Parameters<T4Delivery.T4DeliveryShape["deliver"]>[0]> = [];
            const recordReads: Array<{
              readonly fields: ReadonlyArray<string>;
              readonly options: unknown;
            }> = [];

            const runs =
              mode === "ready"
                ? [
                    {
                      id: askRunId,
                      threadId,
                      ordinal: 26,
                      status: "completed" as const,
                      providerInstanceId: instanceId,
                      modelSelection: queued.modelSelection,
                      userMessageId: MessageId.make("u-26"),
                      rootNodeId: NodeId.make("n-26"),
                      activeAttemptId: null,
                      providerThreadId: null,
                      requestedAt: at(0),
                      startedAt: at(1),
                      completedAt: at(30),
                      checkpointId: null,
                      contextHandoffId: null,
                    },
                    {
                      id: bgLimitRunId,
                      threadId,
                      ordinal: 30,
                      status: "failed" as const,
                      providerInstanceId: instanceId,
                      modelSelection: queued.modelSelection,
                      userMessageId: MessageId.make("u-30"),
                      rootNodeId: NodeId.make("n-30"),
                      activeAttemptId: null,
                      providerThreadId: null,
                      requestedAt: at(100),
                      startedAt: at(101),
                      completedAt: at(120),
                      checkpointId: null,
                      contextHandoffId: null,
                    },
                  ]
                : [
                    {
                      id: askRunId,
                      threadId,
                      ordinal: 26,
                      status: "failed" as const,
                      providerInstanceId: instanceId,
                      modelSelection: queued.modelSelection,
                      userMessageId: MessageId.make("u-26"),
                      rootNodeId: NodeId.make("n-26"),
                      activeAttemptId: null,
                      providerThreadId: null,
                      requestedAt: at(0),
                      startedAt: at(1),
                      completedAt: at(15),
                      checkpointId: null,
                      contextHandoffId: null,
                    },
                  ];

            const messages =
              mode === "ready"
                ? [
                    {
                      id: MessageId.make("m-26-ready"),
                      threadId,
                      runId: askRunId,
                      nodeId: null,
                      role: "assistant" as const,
                      text: "Ready for review.\n\n![Desktop](/home/max/artifacts/usa-6117/proof/after.png)",
                      attachments: [],
                      streaming: false,
                      createdBy: "agent" as const,
                      creationSource: "provider" as const,
                      createdAt: at(25),
                      updatedAt: at(25),
                    },
                  ]
                : [
                    {
                      id: MessageId.make("m-26-limit"),
                      threadId,
                      runId: askRunId,
                      nodeId: null,
                      role: "assistant" as const,
                      text: "You've hit your usage limit",
                      attachments: [],
                      streaming: false,
                      createdBy: "agent" as const,
                      creationSource: "provider" as const,
                      createdAt: at(14),
                      updatedAt: at(14),
                    },
                  ];

            const resumed = yield* T4Http.resumeOnPace([queued], pace).pipe(
              Effect.provide(
                Layer.mergeAll(
                  NodeCrypto.layer,
                  Layer.mock(T4Store.T4Store)({ metaValues: () => Effect.succeed(new Map()) }),
                  Layer.mock(T4Delivery.T4Delivery)({
                    deliver: (input) =>
                      Effect.sync(() => {
                        delivered.push(input);
                        return {
                          messageId: input.messageId ?? MessageId.make(`msg-${delivered.length}`),
                          delivery: "started" as const,
                          how: "delivered",
                        };
                      }),
                  }),
                  Layer.mock(ThreadManagementService)({
                    getThreadShell: () => Effect.succeed(queued),
                    getProjectThreadRecords: (_target, fields, options) => {
                      recordReads.push({ fields, options });
                      return Effect.succeed({
                        ...idleThreadProjection(queued),
                        runs,
                        messages,
                        runtimeRequests:
                          mode === "missing"
                            ? []
                            : [
                                {
                                  id: requestId,
                                  nodeId: NodeId.make("node-ask"),
                                  kind: "user_input" as const,
                                  status: "pending" as const,
                                  createdAt: at(10),
                                  resolvedAt: null,
                                  providerTurnId: null,
                                  nativeRequestRef: null,
                                  responseCapability: { type: "message" as const },
                                },
                              ],
                        turnItems:
                          mode === "missing" || options?.turnItemTypes?.includes("dynamic_tool")
                            ? []
                            : [
                                {
                                  type: "user_input_request" as const,
                                  id: TurnItemId.make("item-ask-6117"),
                                  threadId,
                                  runId: askRunId,
                                  nodeId: NodeId.make("node-ask"),
                                  providerThreadId: null,
                                  providerTurnId: null,
                                  nativeItemRef: null,
                                  parentItemId: null,
                                  ordinal: 1,
                                  status: "running" as const,
                                  title: null,
                                  requestId,
                                  questions: [
                                    {
                                      id: "q1",
                                      header: "UI",
                                      question: "Approve the updated screen?",
                                      options: [
                                        { label: "Approve", description: "Ship it" },
                                        { label: "Changes needed", description: "Revise" },
                                      ],
                                    },
                                  ],
                                  responseMode: "message" as const,
                                  startedAt: at(10),
                                  completedAt: null,
                                  updatedAt: at(10),
                                },
                              ],
                      });
                    },
                  }),
                ),
              ),
            );
            return { resumed, delivered, recordReads };
          });

        // (a) Ready open card: plain RESUME_NOTE, NO t4:brief-resume: messageId, bounded read.
        const readyCase = yield* runCase("ready");
        expect(readyCase.resumed).toEqual([threadId]);
        expect(readyCase.delivered).toHaveLength(1);
        expect(readyCase.delivered[0]!.messageId).toBeUndefined();
        expect(readyCase.delivered[0]!.text).toContain("stopped on the provider's usage limit");
        expect(readyCase.delivered[0]!.text).not.toContain("stopped before its full brief landed");
        expect(readyCase.recordReads[0]).toEqual({
          fields: ["turnItems", "runtimeRequests"],
          options: { turnItemTypes: ["user_input_request"] },
        });

        // (b) Interrupted open card: t4:brief-resume:<requestId>: messageId + RESUME_OPEN_CARD_NOTE.
        const interruptedCase = yield* runCase("interrupted");
        expect(interruptedCase.resumed).toEqual([threadId]);
        expect(interruptedCase.delivered).toHaveLength(1);
        expect(interruptedCase.delivered[0]!.messageId).toMatch(
          new RegExp(`^t4:brief-resume:${requestId}:`),
        );
        expect(interruptedCase.delivered[0]!.text).toContain(
          "stopped before its full brief landed",
        );

        // (c) Unverifiable open question record: fail safe to plain RESUME_NOTE with no brief-resume id.
        const missingCase = yield* runCase("missing");
        expect(missingCase.resumed).toEqual([threadId]);
        expect(missingCase.delivered).toHaveLength(1);
        expect(missingCase.delivered[0]!.messageId).toBeUndefined();
        expect(missingCase.delivered[0]!.text).not.toContain(
          "stopped before its full brief landed",
        );
      } finally {
        resetResumePace();
      }
    }),
);

it.effect(
  "POST /api/t4/resume-limited filters exhausted providers independently so a blocked Claude account does not block Codex",
  () =>
    Effect.gen(function* () {
      const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-resume-limited-"));
      const claudeTok = NodePath.join(dir, "c1.token");
      NodeFS.writeFileSync(claudeTok, "tok-claude");
      const codexHome = NodePath.join(dir, "codex-1");
      NodeFS.mkdirSync(codexHome, { recursive: true });
      NodeFS.writeFileSync(
        NodePath.join(codexHome, "auth.json"),
        JSON.stringify({ tokens: { access_token: "tok-codex" } }),
      );
      const codexList = NodePath.join(dir, "codex-accounts.json");
      NodeFS.writeFileSync(
        codexList,
        JSON.stringify({ accounts: [{ key: "fleet-1", home: codexHome }] }),
      );
      // HttpRouter.toWebHandler uses the live system clock rather than TestClock, so use a fixed far-future epoch.
      const future = FUTURE_EXHAUSTION_EPOCH_MS;
      const claudeState = NodePath.join(dir, "state.json");
      const codexState = NodePath.join(dir, "codex-state.json");
      NodeFS.writeFileSync(claudeState, JSON.stringify({ exhaustedUntil: { c1: future } }));
      NodeFS.writeFileSync(codexState, JSON.stringify({ exhaustedUntil: {} }));

      yield* Effect.acquireRelease(
        Effect.sync(() => {
          process.env.T4_CLAUDE_ACCOUNTS = claudeTok;
          process.env.CLAUDE_CONFIG_DIR = dir;
          process.env.T4_CODEX_ACCOUNTS_FILE = codexList;
          process.env.T4_CODEX_ACCOUNTS_STATE = codexState;
          resetClaudeAccountState();
          resetCodexAccountState();
        }),
        () =>
          Effect.sync(() => {
            delete process.env.T4_CLAUDE_ACCOUNTS;
            delete process.env.CLAUDE_CONFIG_DIR;
            delete process.env.T4_CODEX_ACCOUNTS_FILE;
            delete process.env.T4_CODEX_ACCOUNTS_STATE;
            resetClaudeAccountState();
            resetCodexAccountState();
            NodeFS.rmSync(dir, { recursive: true, force: true });
          }),
      );

      const claudeThread: OrchestrationV2ThreadShell = {
        ...liveThreadShell(ThreadId.make("thread:claude-limited")),
        title: "Claude limited",
        providerInstanceId: ProviderInstanceId.make("claudeAgent"),
        modelSelection: {
          instanceId: ProviderInstanceId.make("claudeAgent"),
          model: "claude-opus-5-5",
        },
        status: "failed",
        lastErrorClass: "usage_limit",
      };
      const codexThread: OrchestrationV2ThreadShell = {
        ...liveThreadShell(ThreadId.make("thread:codex-limited")),
        title: "Codex limited",
        providerInstanceId: ProviderInstanceId.make("codex"),
        modelSelection: {
          instanceId: ProviderInstanceId.make("codex"),
          model: "gpt-5.4",
        },
        status: "failed",
        lastErrorClass: "usage_limit",
      };

      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));
      const services = yield* Layer.build(
        Layer.mergeAll(
          Layer.mock(EnvironmentAuth)({
            authenticateHttpRequest: () =>
              Effect.succeed({
                sessionId: AuthSessionId.make("dashboard"),
                subject: "dashboard",
                method: "bearer-access-token",
                scopes: [AuthOrchestrationOperateScope],
              }),
          }),
          Layer.mock(T4Ledger.T4Ledger)({
            world: () =>
              Effect.succeed({
                threads: [claudeThread, codexThread],
                byId: new Map(),
                projects: [],
                handoffs: [],
                releaseManagers: new Map(),
              } as never),
            isReleaseManager: () => false,
            facts: () => ({ isReleaseManager: false, owes: 0, owedBy: 0 }),
          }),
          Layer.mock(ThreadManagementService)({}),
          Layer.mock(T4Delivery.T4Delivery)({}),
        ),
      );
      const dryRun = () =>
        Effect.promise(async () => {
          const res = await handler(
            new Request("http://t4.local/api/t4/resume-limited", {
              method: "POST",
              headers: { "content-type": "application/json", authorization: "Bearer fixture" },
              body: JSON.stringify({ dryRun: true }),
            }),
            Context.makeUnsafe(services.mapUnsafe),
          );
          return res.json() as Promise<{ threads: ReadonlyArray<{ threadId: string }> }>;
        });

      // Claude exhausted, Codex free -> only Codex thread scheduled to resume.
      expect((yield* dryRun()).threads.map((t) => t.threadId)).toEqual(["thread:codex-limited"]);

      // Flip: Claude free, Codex exhausted -> only Claude thread scheduled to resume.
      NodeFS.writeFileSync(claudeState, JSON.stringify({ exhaustedUntil: {} }));
      NodeFS.writeFileSync(codexState, JSON.stringify({ exhaustedUntil: { "fleet-1": future } }));
      resetClaudeAccountState();
      resetCodexAccountState();
      expect((yield* dryRun()).threads.map((t) => t.threadId)).toEqual(["thread:claude-limited"]);

      // Both exhausted (no candidate provider free) -> neither resumed (AI-556).
      NodeFS.writeFileSync(claudeState, JSON.stringify({ exhaustedUntil: { c1: future } }));
      NodeFS.writeFileSync(codexState, JSON.stringify({ exhaustedUntil: { "fleet-1": future } }));
      resetClaudeAccountState();
      resetCodexAccountState();
      expect((yield* dryRun()).threads.map((t) => t.threadId)).toEqual([]);
    }),
);

it.effect(
  "POST /api/t4/resume-limited skips exhausted Codex even when Claude is free and no Claude candidate is stopped (AI-556)",
  () =>
    Effect.gen(function* () {
      const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-resume-codex-only-"));
      const claudeTok = NodePath.join(dir, "c1.token");
      NodeFS.writeFileSync(claudeTok, "tok-claude");
      const codexHome = NodePath.join(dir, "codex-1");
      NodeFS.mkdirSync(codexHome, { recursive: true });
      NodeFS.writeFileSync(
        NodePath.join(codexHome, "auth.json"),
        JSON.stringify({ tokens: { access_token: "tok-codex" } }),
      );
      const codexList = NodePath.join(dir, "codex-accounts.json");
      NodeFS.writeFileSync(
        codexList,
        JSON.stringify({ accounts: [{ key: "fleet-1", home: codexHome }] }),
      );
      const claudeState = NodePath.join(dir, "state.json");
      const codexState = NodePath.join(dir, "codex-state.json");
      NodeFS.writeFileSync(claudeState, JSON.stringify({ exhaustedUntil: {} }));
      NodeFS.writeFileSync(
        codexState,
        JSON.stringify({ exhaustedUntil: { "fleet-1": FUTURE_EXHAUSTION_EPOCH_MS } }),
      );

      yield* Effect.acquireRelease(
        Effect.sync(() => {
          process.env.T4_CLAUDE_ACCOUNTS = claudeTok;
          process.env.CLAUDE_CONFIG_DIR = dir;
          process.env.T4_CODEX_ACCOUNTS_FILE = codexList;
          process.env.T4_CODEX_ACCOUNTS_STATE = codexState;
          resetClaudeAccountState();
          resetCodexAccountState();
        }),
        () =>
          Effect.sync(() => {
            delete process.env.T4_CLAUDE_ACCOUNTS;
            delete process.env.CLAUDE_CONFIG_DIR;
            delete process.env.T4_CODEX_ACCOUNTS_FILE;
            delete process.env.T4_CODEX_ACCOUNTS_STATE;
            resetClaudeAccountState();
            resetCodexAccountState();
            NodeFS.rmSync(dir, { recursive: true, force: true });
          }),
      );

      const codexRm: OrchestrationV2ThreadShell = {
        ...liveThreadShell(ThreadId.make("thread:codex-rm")),
        title: "Release manager — usa-rs",
        providerInstanceId: ProviderInstanceId.make("codex"),
        modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-6.2-sol" },
        status: "failed",
        lastErrorClass: "usage_limit",
        usageLimitResetAt: "2099-01-01T00:00:00.000Z",
      };
      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));
      const services = yield* operatorServices(
        [codexRm, antigravityLimited("thread:ag-out", "2099-01-01T00:00:00.000Z")],
        {},
      );
      const dryRun = () =>
        Effect.promise(async () => {
          const res = await handler(
            new Request("http://t4.local/api/t4/resume-limited", {
              method: "POST",
              headers: { "content-type": "application/json", authorization: "Bearer fixture" },
              body: JSON.stringify({ dryRun: true }),
            }),
            Context.makeUnsafe(services.mapUnsafe),
          );
          return res.json() as Promise<{ threads: ReadonlyArray<{ threadId: string }> }>;
        });

      // Exact usa-rs scenario: Codex RM + Antigravity stopped while Claude is free -> 0 resumed.
      expect((yield* dryRun()).threads).toEqual([]);

      // Without multi-account Codex file, still respects usageLimitResetAt until reset.
      delete process.env.T4_CODEX_ACCOUNTS_FILE;
      delete process.env.T4_CODEX_ACCOUNTS_STATE;
      resetCodexAccountState();
      expect((yield* dryRun()).threads).toEqual([]);
    }),
);

const operatorServices = (
  world: ReadonlyArray<OrchestrationV2ThreadShell>,
  threads: Partial<ThreadManagementServiceShape>,
) =>
  Layer.build(
    Layer.mergeAll(
      NodeCrypto.layer,
      Layer.mock(EnvironmentAuth)({
        authenticateHttpRequest: () =>
          Effect.succeed({
            sessionId: AuthSessionId.make("dashboard"),
            subject: "dashboard",
            method: "bearer-access-token",
            scopes: [AuthOrchestrationOperateScope],
          }),
      }),
      Layer.mock(T4Ledger.T4Ledger)({
        world: () =>
          Effect.succeed({
            threads: world,
            byId: new Map(world.map((thread) => [thread.id, thread])),
            projects: [],
            handoffs: [],
            releaseManagers: new Map(),
          } as never),
        isReleaseManager: (_world, thread) => thread.title.startsWith("Release manager"),
        facts: () => ({ isReleaseManager: false, owes: 0, owedBy: 0 }),
      }),
      Layer.mock(ThreadManagementService)(threads),
      Layer.mock(T4Delivery.T4Delivery)({}),
    ),
  );

const antigravityLimited = (id: string, usageLimitResetAt: string): OrchestrationV2ThreadShell => ({
  ...liveThreadShell(ThreadId.make(id)),
  title: id,
  providerInstanceId: ProviderInstanceId.make("antigravity"),
  modelSelection: { instanceId: ProviderInstanceId.make("antigravity"), model: "gemini-4-neon" },
  status: "failed",
  lastErrorClass: "usage_limit",
  usageLimitResetAt,
});

it.effect(
  "POST /api/t4/resume-limited leaves an Antigravity thread alone until the reset it named (AI-539)",
  () =>
    Effect.gen(function* () {
      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));
      const services = yield* operatorServices(
        [
          antigravityLimited("thread:quota-out", "2099-01-01T00:00:00.000Z"),
          antigravityLimited("thread:quota-back", "2000-01-01T00:00:00.000Z"),
        ],
        {},
      );
      const res = yield* Effect.promise(() =>
        handler(
          new Request("http://t4.local/api/t4/resume-limited", {
            method: "POST",
            headers: { "content-type": "application/json", authorization: "Bearer fixture" },
            body: JSON.stringify({ dryRun: true }),
          }),
          Context.makeUnsafe(services.mapUnsafe),
        ),
      );
      const body = (yield* Effect.promise(() => res.json())) as {
        threads: ReadonlyArray<{ threadId: string }>;
      };
      expect(body.threads.map((t) => t.threadId)).toEqual(["thread:quota-back"]);
    }),
);

it.effect(
  "POST /api/t4/resume-limited lists who the user waits on first, and in `order` every stopped thread (AI-868)",
  () =>
    Effect.gen(function* () {
      const at = (hour: number) => DateTime.makeUnsafe(Date.UTC(2027, 0, 1, hour));
      const limited = (
        name: string,
        stop: number,
        word: number | null,
        overrides: Partial<OrchestrationV2ThreadShell> = {},
      ): OrchestrationV2ThreadShell => ({
        ...antigravityLimited(`thread:${name}`, "2000-01-01T00:00:00.000Z"),
        latestRunCompletedAt: at(stop),
        latestUserAuthoredMessageAt: word === null ? null : at(word),
        ...overrides,
      });
      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));
      const services = yield* operatorServices(
        [
          limited("no-word", 1, null),
          limited("older-word", 2, 1),
          limited("used-up", 3, 2, { usageLimitResetAt: "2099-01-01T00:00:00.000Z" }),
          limited("other-failure", 4, 3, { lastErrorClass: "provider_error" }),
          limited("newest-word", 6, 5),
          limited("release-manager", 7, null, { title: "Release manager — shop" }),
          limited("settled", 1, 6, { settledOverride: "settled" }),
          limited("running", 1, 6, { status: "running" }),
        ],
        {},
      );
      const res = yield* Effect.promise(() =>
        handler(
          new Request("http://t4.local/api/t4/resume-limited", {
            method: "POST",
            headers: { "content-type": "application/json", authorization: "Bearer fixture" },
            body: JSON.stringify({ dryRun: true }),
          }),
          Context.makeUnsafe(services.mapUnsafe),
        ),
      );
      const body = (yield* Effect.promise(() => res.json())) as {
        threads: ReadonlyArray<{ threadId: string }>;
        order: ReadonlyArray<string>;
        sharedPace?: boolean;
      };
      expect(body.sharedPace).toBe(true);
      expect(body.threads.map((t) => t.threadId)).toEqual([
        "thread:release-manager",
        "thread:newest-word",
        "thread:older-word",
        "thread:no-word",
      ]);
      expect(body.order).toEqual([
        "thread:release-manager",
        "thread:newest-word",
        "thread:other-failure",
        "thread:used-up",
        "thread:older-word",
        "thread:no-word",
      ]);
    }),
);

// t4 fork (AI-877)
const claudeLogins = (keys: ReadonlyArray<string>) =>
  Effect.acquireRelease(
    Effect.sync(() => {
      const dir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-resume-logins-"));
      for (const key of keys) NodeFS.writeFileSync(NodePath.join(dir, `${key}.token`), key);
      vi.stubEnv("T4_CLAUDE_ACCOUNTS_FILE", undefined);
      vi.stubEnv("T4_CODEX_ACCOUNTS_FILE", undefined);
      vi.stubEnv("T4_CLAUDE_ACCOUNTS_STATE", NodePath.join(dir, "state.json"));
      vi.stubEnv(
        "T4_CLAUDE_ACCOUNTS",
        keys.map((key) => NodePath.join(dir, `${key}.token`)).join(","),
      );
      vi.stubEnv("CLAUDE_CONFIG_DIR", dir);
      resetClaudeAccountState();
      resetResumePace();
      return dir;
    }),
    (dir) =>
      Effect.promise(async () => {
        vi.unstubAllEnvs();
        await accountStateWritten(NodePath.join(dir, "state.json"));
        resetClaudeAccountState();
        resetCodexAccountState();
        resetResumePace();
        NodeFS.rmSync(dir, { recursive: true, force: true });
      }),
  );

it.effect("resume-limited goes on with the other logins when one login's probe is refused", () =>
  Effect.gen(function* () {
    yield* claudeLogins(["a", "b"]);
    const start = Date.UTC(2027, 0, 1, 23);
    yield* TestClock.setTime(start);
    const limited = (provider: string, name: string): OrchestrationV2ThreadShell => ({
      ...antigravityLimited(`${provider}-${name}`, "2027-01-01T22:59:00.000Z"),
      providerInstanceId: ProviderInstanceId.make(provider),
      modelSelection: { instanceId: ProviderInstanceId.make(provider), model: "test-model" },
      latestRunCompletedAt: DateTime.makeUnsafe(start - 3_600_000),
    });
    const numbers = ["1", "2", "3", "4", "5", "6"];
    const queue = [
      ...numbers.map((name) => limited("claudeAgent", name)),
      ...numbers.map((name) => limited("antigravity", name)),
    ];
    const running = new Set<string>();
    const sent: Array<readonly [second: number, threadId: string]> = [];
    const run = yield* T4Http.resumeOnPace(queue).pipe(
      Effect.provide(
        Layer.mergeAll(
          Layer.mock(T4Store.T4Store)({ metaValues: () => Effect.succeed(new Map()) }),
          Layer.mock(T4Delivery.T4Delivery)({
            deliver: ({ target }) =>
              Effect.gen(function* () {
                const now = yield* Clock.currentTimeMillis;
                sent.push([(now - start) / 1_000, target.id]);
                // `a` and Antigravity refuse: their limits have not reset.
                if (target.id === "claudeAgent-1")
                  markClaudeAccountExhausted("a", start + 7_200_000, now);
                else if (target.id !== "antigravity-1") running.add(target.id);
                return {
                  messageId: MessageId.make(target.id),
                  delivery: "started" as const,
                  how: "delivered",
                };
              }),
          }),
          Layer.mock(ThreadManagementService)({
            getThreadShell: (id) =>
              Effect.succeed({
                ...queue.find((thread) => thread.id === id)!,
                ...(running.has(id) ? { status: "running" as const } : {}),
              }),
          }),
        ),
      ),
      Effect.forkChild,
    );
    yield* TestClock.adjust("10 minutes");
    yield* Fiber.join(run);
    expect(sent).toEqual([
      [0, "claudeAgent-1"],
      [0, "claudeAgent-2"],
      [0, "antigravity-1"],
      [20, "claudeAgent-3"],
      [20, "claudeAgent-4"],
      [300, "claudeAgent-5"],
      [320, "claudeAgent-6"],
    ]);
  }),
);

it.effect(
  "POST /api/t4/resume-pace books the dashboard's starts on the logins that have room",
  () =>
    Effect.gen(function* () {
      const dir = yield* claudeLogins(["a", "b", "c", "d"]);
      const shells = new Map<string, OrchestrationV2ThreadShell>();
      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));
      const services = yield* operatorServices([], {
        getThreadShell: (id) => Effect.succeed(shells.get(id) ?? null),
        getProjectThreadRecords: () =>
          Effect.succeed({
            providerThreads: [{ id: "on-y", providerSessionId: codexAccountSessionId("y") }],
          } as never),
      });
      const post = (body: unknown) =>
        Effect.promise(async () => {
          const res = await handler(
            new Request("http://t4.local/api/t4/resume-pace", {
              method: "POST",
              headers: { "content-type": "application/json", authorization: "Bearer fixture" },
              body: JSON.stringify(body),
            }),
            Context.makeUnsafe(services.mapUnsafe),
          );
          return { status: res.status, body: (await res.json()) as Record<string, unknown> };
        });
      const items = (provider: string, from: number, to: number) =>
        Array.from({ length: to - from + 1 }, (_, index) => ({
          threadId: `${provider}-${from + index}`,
          provider,
          model: "test-model",
          resetAt: null,
        }));
      const ids = (provider: string, from: number, to: number) =>
        items(provider, from, to).map(({ threadId }) => threadId);

      expect((yield* post({ probe: true })).status).toBe(400);
      const reading = { window: "seven_day", resetsAt: null };
      expect(
        yield* post({
          provider: "claudeAgent",
          weekly: [
            { ...reading, key: "b", usedPercent: 92 },
            { ...reading, key: "not-ours", usedPercent: 99 },
          ],
        }),
      ).toEqual({ status: 200, body: { ok: true } });

      const probe = yield* post({ items: items("claudeAgent", 1, 14), probe: true });
      expect(probe.body).toEqual({
        granted: ids("claudeAgent", 1, 1),
        retryAfterMs: 1,
        batch: 10,
        gapMs: 300_000,
      });
      const rest = yield* post({ items: items("claudeAgent", 2, 14), probe: false });
      expect(rest.body).toMatchObject({ granted: ids("claudeAgent", 2, 10), batch: 10 });
      expect(rest.body.retryAfterMs).toBeGreaterThan(200_000);
      expect(rest.body.retryAfterMs).toBeLessThanOrEqual(300_000);
      expect((yield* post({ items: items("claudeAgent", 2, 3), probe: false })).body).toMatchObject(
        {
          granted: ids("claudeAgent", 2, 3),
          retryAfterMs: null,
        },
      );

      // AI-885: a click goes ahead of those nobody wrote in, and behind a release manager.
      resetResumePace();
      const inLine = (group: number, nowMs: number) =>
        setLine(
          [
            {
              request: { threadId: "waits", instanceId: "claudeAgent", model: "test-model" },
              place: { group, wordMs: 0, sinceMs: 0 },
            },
          ],
          nowMs,
        );
      inLine(1, yield* Effect.sync(Date.now));
      const behind = yield* post({ items: items("claudeAgent", 1, 2), probe: false });
      expect(behind.body.granted).toEqual([]);
      expect(behind.body.retryAfterMs).toBeGreaterThan(4_000);
      inLine(3, yield* Effect.sync(Date.now));
      const before = yield* post({ items: items("claudeAgent", 1, 2), probe: false });
      expect(before.body).toMatchObject({ granted: ids("claudeAgent", 1, 2), retryAfterMs: null });
      // A click that got no place is expected again, and those behind it leave the place free then.
      resetResumePace();
      const asked = yield* Effect.sync(Date.now);
      inLine(1, asked);
      yield* post({ items: items("claudeAgent", 1, 1), probe: false });
      inLine(3, asked);
      const sweeps = (threadId: string, group: number) =>
        findStart({ threadId, instanceId: "claudeAgent", model: "test-model" }, asked + 10_000, {
          place: { group, wordMs: 0, sinceMs: 0 },
        }).login;
      expect([sweeps("waits", 3), sweeps("release-manager", 1)]).toEqual([undefined, "a"]);

      // A refused probe marks its login, so the next probe goes to another one, until none is left.
      resetResumePace();
      const now = yield* Effect.sync(Date.now);
      markClaudeAccountExhausted("a", now + 7_200_000, now);
      const next = yield* post({ items: items("claudeAgent", 1, 2), probe: true });
      expect(next.body).toMatchObject({ granted: ids("claudeAgent", 1, 1), batch: 9 });
      for (const key of ["b", "c", "d"]) markClaudeAccountExhausted(key, now + 3_600_000, now);
      const none = yield* post({ items: items("claudeAgent", 2, 2), probe: true });
      expect(none.body).toMatchObject({ granted: [], batch: 0 });
      expect(none.body.retryAfterMs).toBeGreaterThan(3_500_000);

      // A provider with one login: T3 sees from the thread that its probe was refused.
      const single = items("antigravity", 1, 3);
      expect((yield* post({ items: single, probe: true })).body).toMatchObject({
        granted: ids("antigravity", 1, 1),
        batch: 3,
      });
      shells.set("antigravity-1", {
        ...antigravityLimited("antigravity-1", "2099-01-01T00:00:00.000Z"),
        latestRunCompletedAt: DateTime.makeUnsafe(yield* Effect.sync(Date.now)),
      });
      expect((yield* post({ items: single.slice(1), probe: true })).body).toMatchObject({
        granted: [],
        batch: 0,
      });

      // A Codex thread is booked on the login it last ran on, a new one on the first.
      const accounts = ["x", "y"].map((key) => ({ key, home: NodePath.join(dir, key) }));
      for (const { key, home } of accounts) {
        NodeFS.mkdirSync(home);
        NodeFS.writeFileSync(
          NodePath.join(home, "auth.json"),
          JSON.stringify({ OPENAI_API_KEY: key }),
        );
      }
      NodeFS.writeFileSync(NodePath.join(dir, "codex.json"), JSON.stringify({ accounts }));
      vi.stubEnv("T4_CODEX_ACCOUNTS_FILE", NodePath.join(dir, "codex.json"));
      vi.stubEnv("T4_CODEX_ACCOUNTS_STATE", NodePath.join(dir, "codex-state.json"));
      resetCodexAccountState();
      shells.set("codex-1", {
        ...antigravityLimited("codex-1", "2000-01-01T00:00:00.000Z"),
        providerInstanceId: ProviderInstanceId.make("codex"),
        activeProviderThreadId: ProviderThreadId.make("on-y"),
      });
      expect((yield* post({ items: items("codex", 1, 2), probe: false })).body).toMatchObject({
        granted: ids("codex", 1, 2),
        batch: 6,
      });
      const booked = yield* Effect.sync(Date.now);
      expect(ids("codex", 1, 2).map((id) => bookedLogin(id, "codex", booked))).toEqual(["y", "x"]);
    }),
);

it.effect(
  "POST /api/t4/threads/:threadId/settle-stopped settles only a thread a usage limit stopped (AI-539)",
  () =>
    Effect.gen(function* () {
      const stopped = antigravityLimited("thread:stopped", "2099-01-01T00:00:00.000Z");
      const idle: OrchestrationV2ThreadShell = {
        ...liveThreadShell(ThreadId.make("thread:idle")),
        status: "completed",
      };
      const dispatched: Array<{ type: string; threadId: string }> = [];
      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));
      const services = yield* operatorServices([stopped, idle], {
        getThreadShell: (id) =>
          Effect.succeed(id === stopped.id ? stopped : id === idle.id ? idle : null),
        dispatch: (command) =>
          Effect.sync(() => {
            dispatched.push({
              type: command.type,
              threadId: "threadId" in command ? String(command.threadId) : "",
            });
            return {} as never;
          }),
      });
      const settle = (threadId: string) =>
        Effect.promise(async () => {
          const res = await handler(
            new Request(
              `http://t4.local/api/t4/threads/${encodeURIComponent(threadId)}/settle-stopped`,
              { method: "POST", headers: { authorization: "Bearer fixture" } },
            ),
            Context.makeUnsafe(services.mapUnsafe),
          );
          return { status: res.status, body: (await res.json()) as unknown };
        });

      expect(yield* settle("thread:stopped")).toEqual({
        status: 200,
        body: { threadId: "thread:stopped", settled: true },
      });
      expect(dispatched).toEqual([{ type: "thread.settle", threadId: "thread:stopped" }]);
      expect(yield* settle("thread:idle")).toEqual({
        status: 200,
        body: { threadId: "thread:idle", settled: false },
      });
      expect((yield* settle("thread:missing")).status).toBe(404);
      expect(dispatched).toHaveLength(1);
    }),
);

it.effect(
  "POST /api/t4/threads/:threadId/message stamps system provenance only when requested (AI-442)",
  () =>
    Effect.gen(function* () {
      const threadId = ThreadId.make("thread:msg-provenance");
      const shell = liveThreadShell(threadId);
      const delivered: Array<T4Delivery.T4DeliverInput> = [];

      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));
      const services = yield* Layer.build(
        Layer.mergeAll(
          Layer.mock(EnvironmentAuth)({
            authenticateHttpRequest: () =>
              Effect.succeed({
                sessionId: AuthSessionId.make("dashboard"),
                subject: "dashboard",
                method: "bearer-access-token",
                scopes: [AuthOrchestrationOperateScope],
              }),
          }),
          Layer.mock(ThreadManagementService)({
            getThreadShell: (id) => Effect.succeed(id === threadId ? shell : null),
          }),
          Layer.mock(T4Delivery.T4Delivery)({
            deliver: (input) =>
              Effect.sync(() => {
                delivered.push(input);
                return {
                  messageId: MessageId.make(`msg-${delivered.length}`),
                  delivery: "started" as const,
                  how: "delivered",
                };
              }),
          }),
        ),
      );

      const post = (payload: Record<string, unknown>) =>
        Effect.promise(() =>
          handler(
            new Request(`http://t4.local/api/t4/threads/${threadId}/message`, {
              method: "POST",
              headers: { "content-type": "application/json", authorization: "Bearer fixture" },
              body: JSON.stringify(payload),
            }),
            Context.makeUnsafe(services.mapUnsafe),
          ),
        );

      expect((yield* post({ text: "Real user reply" })).status).toBe(200);
      expect((yield* post({ text: "Explicit user reply", createdBy: "user" })).status).toBe(200);
      expect(
        (yield* post({
          text: "Note from t4, not the user: Escalation resolved.",
          createdBy: "system",
        })).status,
      ).toBe(200);
      expect((yield* post({ text: "Invalid actor", createdBy: "agent" })).status).not.toBe(200);

      expect(
        delivered.map((d) => ({
          text: d.text,
          createdBy: d.createdBy,
          creationSource: d.creationSource,
        })),
      ).toEqual([
        { text: "Real user reply", createdBy: "user", creationSource: "web" },
        { text: "Explicit user reply", createdBy: "user", creationSource: "web" },
        {
          text: "Note from t4, not the user: Escalation resolved.",
          createdBy: "system",
          creationSource: "server",
        },
      ]);
    }),
);

it.effect(
  "GET /question finds the brief in the later turn that holds the card's own question call (AI-850)",
  () =>
    Effect.gen(function* () {
      const threadId = ThreadId.make("thread:wake-card");
      const shell = liveThreadShell(threadId);
      const filedRunId = RunId.make("run-filed");
      const wakeRunId = RunId.make("run-wake");
      const requestId = RuntimeRequestId.make("req-wake");
      const driver = ProviderDriverKind.make("claudeAgent");
      const callRef = { driver, nativeId: "toolu_wake_ask", strength: "strong" as const };
      const baseMs = Date.parse("2026-12-19T08:57:00.000Z");
      const at = (sec: number) => DateTime.makeUnsafe(baseMs + sec * 1_000);
      let wakeDone = false;

      const run = (id: RunId, ordinal: number, status: string, endedAt: number | null) => ({
        id,
        threadId,
        ordinal,
        status,
        providerInstanceId: ProviderInstanceId.make("claude"),
        modelSelection: shell.modelSelection,
        userMessageId: MessageId.make(`trigger-${ordinal}`),
        requestedAt: at(ordinal),
        startedAt: endedAt === null ? null : at(ordinal),
        completedAt: endedAt === null ? null : at(endedAt),
      });
      const message = (id: string, runId: RunId, text: string, sec: number, extra = {}) => ({
        id: MessageId.make(id),
        threadId,
        runId,
        nodeId: null,
        role: "assistant",
        text,
        attachments: [],
        streaming: false,
        createdBy: "agent",
        creationSource: "provider",
        createdAt: at(sec),
        updatedAt: at(sec),
        ...extra,
      });
      const turnItem = (
        id: string,
        runId: RunId,
        ordinal: number,
        sec: number,
        extra: { readonly type: string; readonly nodeId?: NodeId; readonly [key: string]: unknown },
      ) => ({
        id: TurnItemId.make(id),
        threadId,
        runId,
        nodeId: NodeId.make(`node-${id}`),
        nativeItemRef: null,
        ordinal,
        status: "completed",
        title: null,
        startedAt: at(sec),
        completedAt: at(sec),
        updatedAt: at(sec),
        ...extra,
      });

      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));
      const services = yield* Layer.build(
        Layer.mergeAll(
          NodeCrypto.layer,
          Layer.mock(EnvironmentAuth)({
            authenticateHttpRequest: () =>
              Effect.succeed({
                sessionId: AuthSessionId.make("dashboard"),
                subject: "dashboard",
                method: "bearer-access-token",
                scopes: [AuthOrchestrationReadScope],
              }),
          }),
          Layer.mock(ThreadManagementService)({
            getThreadShell: () =>
              Effect.succeed({
                ...shell,
                pendingRuntimeRequest: {
                  id: requestId,
                  kind: "user_input",
                  createdAt: at(5),
                  blocking: false,
                },
              }),
            getProjectThreadRecords: (_target, _fields, filter) => {
              const messages = [
                message("trigger-8", wakeRunId, "Recording finished", 4, {
                  role: "user",
                  creationSource: "provider",
                  notification: {
                    source: { kind: "background_task" },
                    outcome: "completed",
                    summary: "Recording finished",
                  },
                }),
                message("m-filed", filedRunId, "That review is already handled.", 8),
                ...(wakeDone ? [message("m-brief", wakeRunId, "The labels are ready.", 20)] : []),
              ];
              const turnItems = [
                turnItem("card", filedRunId, 2, 5, {
                  type: "user_input_request",
                  status: "running",
                  completedAt: null,
                  requestId,
                  responseMode: "message",
                  questions: [
                    {
                      id: "q1",
                      header: "Question",
                      question: "Print the labels?",
                      options: [{ label: "Yes", description: "Print" }],
                    },
                  ],
                }),
                turnItem("call", wakeDone ? wakeRunId : filedRunId, 1, wakeDone ? 20 : 5, {
                  type: "dynamic_tool",
                  status: "failed",
                  nodeId: IdAllocator.derive.nodeFromProviderItem({
                    driver,
                    nativeItemId: callRef.nativeId,
                  }),
                  nativeItemRef: callRef,
                  toolName: "AskUserQuestion",
                  input: {},
                  ...(wakeDone ? { output: QUESTION_POSTED_NOTE } : {}),
                }),
              ];
              const wanted = <A>(list: ReadonlyArray<A> | undefined, value: A) =>
                list === undefined || list.includes(value);
              return Effect.succeed({
                ...idleThreadProjection(shell),
                runs: [
                  run(filedRunId, 1, "completed", 9),
                  // More turns than the card's reader looks through after the one it was filed under.
                  ...[2, 3, 4, 5, 6, 7].map((n) =>
                    run(RunId.make(`run-${n}`), n, "completed", 9 + n),
                  ),
                  run(wakeRunId, 8, wakeDone ? "completed" : "queued", wakeDone ? 21 : null),
                ],
                messages: messages.filter((m) => wanted(filter?.messageRunIds, m.runId)),
                runtimeRequests: [
                  {
                    id: requestId,
                    nodeId: NodeId.make("node-card"),
                    kind: "user_input",
                    status: "pending",
                    createdAt: at(5),
                    resolvedAt: null,
                    providerTurnId: null,
                    nativeRequestRef: callRef,
                    responseCapability: { type: "message" },
                  },
                ],
                turnItems: turnItems.filter(
                  (item) =>
                    wanted<string>(filter?.turnItemTypes, item.type) &&
                    wanted(filter?.turnItemNodeIds, item.nodeId) &&
                    wanted(filter?.turnItemRunIds, item.runId),
                ),
              } as never);
            },
          }),
        ),
      );
      const body = () =>
        Effect.promise(async () => {
          const response = await handler(
            new Request(`http://t4.local/api/t4/threads/${threadId}/question`),
            Context.makeUnsafe(services.mapUnsafe),
          );
          return (await response.json()) as Record<string, unknown>;
        });

      expect(yield* body()).toMatchObject({ requestId, briefStatus: "pending", brief: null });
      wakeDone = true;
      expect(yield* body()).toMatchObject({
        requestId,
        briefStatus: "ready",
        brief: { runId: wakeRunId, text: "The labels are ready." },
      });
    }),
);

it.effect(
  "GET /pending, GET /question, and POST /answer enforce briefStatus hold across interrupted and resumed UI runs (AI-561)",
  () =>
    Effect.gen(function* () {
      const threadId = ThreadId.make("thread:ui-brief-hold");
      const askRunId = RunId.make("run-ask");
      const resumeRunId = RunId.make("run-resume");
      const requestId = RuntimeRequestId.make("req-ui-1");
      const baseMs = Date.parse("2026-12-19T08:57:00.000Z");
      const at = (sec: number) => DateTime.makeUnsafe(baseMs + sec * 1_000);
      let phase: "interrupted" | "resumed_ready" = "interrupted";
      const dispatched: Array<unknown> = [];

      const currentShell = () => ({
        ...liveThreadShell(threadId),
        status: phase === "interrupted" ? ("failed" as const) : ("idle" as const),
        latestRunId: phase === "interrupted" ? askRunId : resumeRunId,
        activeRunId: null,
        updatedAt: phase === "interrupted" ? at(10) : at(90),
        pendingRuntimeRequest: {
          id: requestId,
          kind: "user_input" as const,
          createdAt: at(5),
          blocking: false,
        },
      });

      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));
      const services = yield* Layer.build(
        Layer.mergeAll(
          NodeCrypto.layer,
          Layer.mock(EnvironmentAuth)({
            authenticateHttpRequest: () =>
              Effect.succeed({
                sessionId: AuthSessionId.make("dashboard"),
                subject: "dashboard",
                method: "bearer-access-token",
                scopes: [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
              }),
          }),
          Layer.mock(ThreadManagementService)({
            getThreadShell: (id) => Effect.succeed(id === threadId ? currentShell() : null),
            getShellSnapshot: () =>
              Effect.succeed({ threads: [currentShell()], archivedThreads: [] } as never),
            getProjectThreadRecords: (_target, _fields, options) => {
              const shell = currentShell();
              const runs = [
                {
                  id: askRunId,
                  threadId,
                  ordinal: 1,
                  status: "failed" as const,
                  providerInstanceId: ProviderInstanceId.make("claude"),
                  modelSelection: shell.modelSelection,
                  runtimeMode: "full-access" as const,
                  interactionMode: "default" as const,
                  userMessageId: MessageId.make("u-1"),
                  rootNodeId: NodeId.make("n-root-1"),
                  activeAttemptId: null,
                  providerThreadId: null,
                  requestedAt: at(0),
                  startedAt: at(1),
                  completedAt: at(10),
                },
                ...(phase === "resumed_ready"
                  ? [
                      {
                        id: resumeRunId,
                        threadId,
                        ordinal: 2,
                        status: "completed" as const,
                        providerInstanceId: ProviderInstanceId.make("claude"),
                        modelSelection: shell.modelSelection,
                        runtimeMode: "full-access" as const,
                        interactionMode: "default" as const,
                        userMessageId: MessageId.make("u-2"),
                        rootNodeId: NodeId.make("n-root-2"),
                        activeAttemptId: null,
                        providerThreadId: null,
                        usageLimitContinuationOfRunId: askRunId,
                        requestedAt: at(60),
                        startedAt: at(61),
                        completedAt: at(90),
                      },
                    ]
                  : []),
              ];
              const messages = [
                {
                  id: MessageId.make("m-pre"),
                  threadId,
                  runId: askRunId,
                  nodeId: null,
                  role: "assistant" as const,
                  text: "Checking the payment screen.",
                  attachments: [],
                  streaming: false,
                  createdBy: "agent" as const,
                  creationSource: "provider" as const,
                  createdAt: at(2),
                  updatedAt: at(2),
                },
                {
                  id: MessageId.make("m-limit"),
                  threadId,
                  runId: askRunId,
                  nodeId: null,
                  role: "assistant" as const,
                  text: "You've hit your limit · resets 5pm (America/Los_Angeles)",
                  attachments: [],
                  streaming: false,
                  createdBy: "agent" as const,
                  creationSource: "provider" as const,
                  createdAt: at(9),
                  updatedAt: at(9),
                },
                ...(phase === "resumed_ready"
                  ? [
                      {
                        id: MessageId.make("m-ready"),
                        threadId,
                        runId: resumeRunId,
                        nodeId: null,
                        role: "assistant" as const,
                        text: "Updated screen ready.\n\n![Desktop](/home/max/artifacts/usa-5387/after.png)",
                        attachments: [],
                        streaming: false,
                        createdBy: "agent" as const,
                        creationSource: "provider" as const,
                        createdAt: at(85),
                        updatedAt: at(85),
                      },
                    ]
                  : []),
              ];
              return Effect.succeed({
                ...idleThreadProjection(shell),
                runs,
                messages,
                runtimeRequests: [
                  {
                    id: requestId,
                    nodeId: NodeId.make("node-ask"),
                    kind: "user_input" as const,
                    status: "pending" as const,
                    createdAt: at(5),
                    resolvedAt: null,
                    providerTurnId: null,
                    nativeRequestRef: null,
                    responseCapability: { type: "message" as const },
                  },
                ],
                turnItems: options?.turnItemTypes?.includes("dynamic_tool")
                  ? []
                  : [
                      {
                        type: "user_input_request" as const,
                        id: TurnItemId.make("item-ask"),
                        requestId,
                        threadId,
                        nodeId: NodeId.make("node-ask"),
                        runId: askRunId,
                        providerThreadId: null,
                        providerTurnId: null,
                        nativeItemRef: null,
                        parentItemId: null,
                        ordinal: 1,
                        status: "running" as const,
                        title: null,
                        startedAt: at(5),
                        completedAt: null,
                        updatedAt: at(5),
                        responseMode: "message" as const,
                        questions: [
                          {
                            id: "q1",
                            header: "UI",
                            question: "Ship Wire payment method?",
                            options: [
                              { label: "Approve", description: "Test and ship" },
                              { label: "Changes needed", description: "Revise" },
                            ],
                          },
                        ],
                      },
                    ],
              } as never);
            },
            dispatch: (command) =>
              Effect.sync(() => {
                dispatched.push(command);
                return { sequence: dispatched.length, storedEvents: [] };
              }),
          }),
        ),
      );

      const call = (path: string, init?: RequestInit) =>
        Effect.promise(async () => {
          const res = await handler(
            new Request(`http://t4.local${path}`, init),
            Context.makeUnsafe(services.mapUnsafe),
          );
          return { status: res.status, body: (await res.json()) as Record<string, unknown> };
        });

      // Interrupted UI card: brief is null, briefStatus is interrupted on both /pending and /question.
      const pending1 = yield* call("/api/t4/pending");
      expect(pending1.status).toBe(200);
      expect((pending1.body.pending as Array<Record<string, unknown>>)[0]).toMatchObject({
        requestId,
        briefStatus: "interrupted",
      });
      const q1 = yield* call(`/api/t4/threads/${threadId}/question?requestId=${requestId}`);
      expect(q1.status).toBe(200);
      expect(q1.body).toMatchObject({ requestId, briefStatus: "interrupted", brief: null });

      // Approve is held with 409 while briefStatus is interrupted.
      const blockedApprove = yield* call(`/api/t4/threads/${threadId}/answer`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ requestId, answer: "Approve" }),
      });
      expect(blockedApprove.status).toBe(409);
      expect(blockedApprove.body.briefStatus).toBe("interrupted");
      expect(dispatched).toHaveLength(0);

      // Changes needed is still allowed while interrupted.
      const allowedReject = yield* call(`/api/t4/threads/${threadId}/answer`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ requestId, answer: "Changes needed\n\nAttach screenshots" }),
      });
      expect(allowedReject.status).toBe(200);
      expect(dispatched).toHaveLength(1);

      // Once resumed run completes with UI media, /pending and /question report ready and Approve succeeds.
      phase = "resumed_ready";
      const pending2 = yield* call("/api/t4/pending");
      expect((pending2.body.pending as Array<Record<string, unknown>>)[0]).toMatchObject({
        requestId,
        briefStatus: "ready",
      });
      const q2 = yield* call(`/api/t4/threads/${threadId}/question?requestId=${requestId}`);
      expect(q2.body).toMatchObject({
        requestId,
        briefStatus: "ready",
        brief: { runId: resumeRunId },
      });
      const okApprove = yield* call(`/api/t4/threads/${threadId}/answer`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ requestId, answer: "Approve" }),
      });
      expect(okApprove.status).toBe(200);
      expect(dispatched).toHaveLength(2);
    }),
);

it.effect(
  "serves GET /api/t4/reply-streams, POST /api/t4/reply-streams/restart, and replyWatches eventMode in /api/t4/state (AI-655)",
  () =>
    Effect.gen(function* () {
      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));
      let restartCalls = 0;
      const sampleStatus: ReadonlyArray<T4ReplyStreams.ReplyStreamStatus> = [
        {
          name: "usars-events",
          command: "usars events",
          running: true,
          connected: true,
          pid: 4242,
          lastEventId: "8123",
          lastEventAt: "2026-12-23T20:01:00.000Z",
          lastHeartbeatAt: "2026-12-23T20:02:00.000Z",
          disconnectedSince: null,
          fallbackActive: false,
          subscribedWatchCount: 2,
          eventsReceived: 12,
          checksTriggered: 4,
          restarts: 1,
          lastError: null,
        },
      ];
      const services = yield* Layer.build(
        Layer.mergeAll(
          T4Store.layer.pipe(
            Layer.provide(T4Sql.layerMemory),
            Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
          ),
          Layer.mock(EnvironmentAuth)({
            authenticateHttpRequest: (request) => {
              const token = request.headers.authorization ?? "";
              const scopes =
                token === "Bearer operate"
                  ? [AuthOrchestrationReadScope, AuthOrchestrationOperateScope]
                  : token === "Bearer read"
                    ? [AuthOrchestrationReadScope]
                    : [];
              return Effect.succeed({
                sessionId: AuthSessionId.make("dashboard"),
                subject: "dashboard",
                method: "bearer-access-token",
                scopes,
              });
            },
          }),
          Layer.mock(T4Ledger.T4Ledger)({
            world: () => Effect.succeed({ threads: [], projects: [] } as never),
            isReleaseManager: () => false,
            facts: () => ({ isReleaseManager: false, owes: 0, owedBy: 0 }),
          }),
          Layer.mock(T4ReplyStreams.T4ReplyStreams)({
            currentSeq: () => 0,
            hasMatchingEventSince: () => false,
            isHealthyForFallback: () => true,
            fallbackSince: () => null,
            status: Effect.succeed(sampleStatus),
            restart: Effect.sync(() => {
              restartCalls += 1;
              return { restarted: true, streams: sampleStatus };
            }),
          }),
          Layer.mock(T4ReplyWatch.T4ReplyWatch)({
            watches: Effect.succeed([
              {
                id: "w1",
                threadId: "t1",
                who: "Dolma",
                about: null,
                check: "usars chat replies",
                via: "chat",
                cwd: null,
                since: Date.parse("2026-12-23T20:00:00Z"),
                // Far-future deadline so active bundled status is independent of wall clock.
                deadline: Date.parse("2099-01-01T00:00:00Z"),
                everyMs: 60_000,
                lastCheck: Date.parse("2026-12-23T20:01:00Z"),
                failures: 0,
                lastError: null,
                bumps: 1,
                lastBumpAt: Date.parse("2026-12-23T20:05:00Z"),
                bundledAt: Date.parse("2026-12-23T20:05:00Z"),
                events: [{ kind: "chat", key: "USA-1" }],
                eventsPoll: false,
              },
              {
                id: "w2",
                threadId: "t2",
                who: "Devon",
                about: null,
                check: "usars chat replies",
                via: "chat",
                cwd: null,
                since: Date.parse("2026-12-23T20:00:00Z"),
                deadline: Date.parse("2026-12-23T21:00:00Z"),
                everyMs: 60_000,
                lastCheck: Date.parse("2026-12-23T20:01:00Z"),
                failures: 0,
                lastError: null,
                bumps: 1,
                lastBumpAt: Date.parse("2026-12-23T20:02:00Z"),
                bundledAt: Date.parse("2026-12-23T20:02:00Z"),
                events: [
                  { kind: "chat", key: "USA-2" },
                  { kind: "chat", key: "USA-3" },
                ],
                eventsPoll: true,
              },
              {
                id: "w3",
                threadId: "t3",
                who: "Vendor",
                about: null,
                check: "email replies --from a@b.com",
                via: "email",
                cwd: null,
                since: Date.parse("2026-12-23T20:00:00Z"),
                deadline: Date.parse("2026-12-23T21:00:00Z"),
                everyMs: 60_000,
                lastCheck: 0,
                failures: 0,
                lastError: null,
              },
            ]),
          }),
        ),
      );

      const req = (method: "GET" | "POST", path: string, token?: string) =>
        Effect.promise(async () => {
          const res = await handler(
            new Request(`http://t4.local${path}`, {
              method,
              headers: token ? { authorization: `Bearer ${token}` } : {},
            }),
            Context.makeUnsafe(services.mapUnsafe),
          );
          return { status: res.status, body: (await res.json()) as Record<string, unknown> };
        });

      expect((yield* req("GET", "/api/t4/reply-streams")).status).toBe(403);
      const getStreams = yield* req("GET", "/api/t4/reply-streams", "read");
      expect(getStreams.status).toBe(200);
      expect(getStreams.body).toEqual({ streams: sampleStatus });

      expect((yield* req("POST", "/api/t4/reply-streams/restart", "read")).status).toBe(403);
      const postRestart = yield* req("POST", "/api/t4/reply-streams/restart", "operate");
      expect(postRestart.status).toBe(200);
      expect(postRestart.body).toEqual({ restarted: true, streams: sampleStatus });
      expect(restartCalls).toBe(1);

      const state = yield* req("GET", "/api/t4/state?threads=0", "read");
      expect(state.status).toBe(200);
      expect(state.body.messageSubmissionId).toBe(true);
      const replyWatches = state.body.replyWatches as Array<Record<string, unknown>>;
      expect(
        replyWatches.map((w) => ({
          id: w.id,
          eventMode: w.eventMode,
          eventCount: w.eventCount,
          bundled: w.bundled,
          bundledAt: w.bundledAt,
          lastBumpAt: w.lastBumpAt,
        })),
      ).toEqual([
        {
          id: "w1",
          eventMode: "events",
          eventCount: 1,
          bundled: true,
          bundledAt: "2026-12-23T20:05:00.000Z",
          lastBumpAt: "2026-12-23T20:05:00.000Z",
        },
        {
          id: "w2",
          eventMode: "hybrid",
          eventCount: 2,
          bundled: false,
          bundledAt: "2026-12-23T20:02:00.000Z",
          lastBumpAt: "2026-12-23T20:02:00.000Z",
        },
        {
          id: "w3",
          eventMode: "poll",
          eventCount: 0,
          bundled: false,
          bundledAt: null,
          lastBumpAt: null,
        },
      ]);
    }),
);

it.effect(
  "POST /api/t4/threads/:threadId/message validates submissionId, keeps exact 200 shape, and maps archived/rejected failures to 409 (AI-763)",
  () =>
    Effect.gen(function* () {
      const liveId = ThreadId.make("thread:msg-live");
      const archivedId = ThreadId.make("thread:msg-archived");
      const liveShell = liveThreadShell(liveId);
      const archivedShell: OrchestrationV2ThreadShell = {
        ...liveThreadShell(archivedId),
        title: "Old Thread",
        archivedAt: liveShell.createdAt,
      };
      const delivered: Array<T4Delivery.T4DeliverInput> = [];
      let nextError: T4Delivery.T4DeliveryError | null = null;

      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));
      const services = yield* Layer.build(
        Layer.mergeAll(
          Layer.mock(EnvironmentAuth)({
            authenticateHttpRequest: () =>
              Effect.succeed({
                sessionId: AuthSessionId.make("dashboard"),
                subject: "dashboard",
                method: "bearer-access-token",
                scopes: [AuthOrchestrationOperateScope],
              }),
          }),
          Layer.mock(ThreadManagementService)({
            getThreadShell: (id) =>
              Effect.succeed(id === liveId ? liveShell : id === archivedId ? archivedShell : null),
          }),
          Layer.mock(T4Delivery.T4Delivery)({
            deliver: (input) =>
              Effect.gen(function* () {
                delivered.push(input);
                if (nextError !== null) {
                  const err = nextError;
                  nextError = null;
                  return yield* err;
                }
                return {
                  messageId: MessageId.make(`msg-${delivered.length}`),
                  delivery: "started" as const,
                  how: "delivered",
                };
              }),
          }),
        ),
      );

      const post = (threadId: ThreadId, payload: Record<string, unknown>) =>
        Effect.promise(async () => {
          const res = await handler(
            new Request(`http://t4.local/api/t4/threads/${threadId}/message`, {
              method: "POST",
              headers: { "content-type": "application/json", authorization: "Bearer fixture" },
              body: JSON.stringify(payload),
            }),
            Context.makeUnsafe(services.mapUnsafe),
          );
          return { status: res.status, body: (await res.json()) as Record<string, unknown> };
        });

      // Valid submissionId forwards idempotencyKey and keeps exact 200 response keys.
      const ok = yield* post(liveId, { text: "Hello", submissionId: "sub-valid-123456" });
      expect(ok.status).toBe(200);
      expect(Object.keys(ok.body).toSorted()).toEqual(["delivery", "messageId", "threadId"]);
      expect(ok.body).toEqual({
        threadId: liveId,
        messageId: "msg-1",
        delivery: "started",
      });
      expect(delivered[0]!.idempotencyKey).toBe("sub-valid-123456");

      // Invalid submissionId values omit idempotencyKey (fall back to random IDs).
      for (const bad of ["short", "bad id!", "a".repeat(81)]) {
        const res = yield* post(liveId, { text: "Hello", submissionId: bad });
        expect(res.status).toBe(200);
        expect(delivered.at(-1)!.idempotencyKey).toBeUndefined();
      }

      // Already-archived thread returns 409 directly without calling deliver.
      const countBeforeArchived = delivered.length;
      const archivedRes = yield* post(archivedId, {
        text: "Too late",
        submissionId: "sub-valid-123456",
      });
      expect(archivedRes.status).toBe(409);
      expect(archivedRes.body).toEqual({
        error: '"Old Thread" is archived - its work is closed; start a new thread instead',
      });
      expect(delivered).toHaveLength(countBeforeArchived);

      // Thread archived concurrently during delivery returns 409.
      nextError = new T4Delivery.T4DeliveryError({
        message: "archived concurrently",
        cause: new ThreadManagement.ThreadManagementThreadArchivedError({ threadId: liveId }),
      });
      const concurrentArchive = yield* post(liveId, {
        text: "Race",
        submissionId: "sub-valid-123456",
      });
      expect(concurrentArchive.status).toBe(409);
      expect(concurrentArchive.body).toEqual({
        error: `"${liveShell.title}" is archived - its work is closed; start a new thread instead`,
      });

      // Exhausted rejected slots return 409 with the rejection detail.
      nextError = new T4Delivery.T4DeliveryError({
        message: "exhausted",
        cause: new Orchestrator.OrchestratorCommandPreviouslyRejectedError({
          commandId: CommandId.make("t4:dashboard-message:test:retry:4"),
          commandType: "message.dispatch",
          detail: "All retry slots rejected",
        }),
      });
      const rejectedRes = yield* post(liveId, {
        text: "Rejected",
        submissionId: "sub-valid-123456",
      });
      expect(rejectedRes.status).toBe(409);
      expect(rejectedRes.body).toEqual({ error: "All retry slots rejected" });

      // Transient non-rejection delivery failures remain 500 so clients retry.
      nextError = new T4Delivery.T4DeliveryError({
        message: "db busy",
        cause: new Error("SQLITE_BUSY"),
      });
      const transientRes = yield* post(liveId, {
        text: "Transient",
        submissionId: "sub-valid-123456",
      });
      expect(transientRes.status).toBe(500);
    }),
);

it.effect(
  "POST /api/t4/threads/:threadId/message replays receipts across settled->running, distinct threads, deterministic rejected-slot recovery, exhaustion, and archival (AI-763)",
  () => {
    const projectId = ProjectId.make("project:ai-763-http");
    const threadA = ThreadId.make("thread:ai-763-a");
    const threadB = ThreadId.make("thread:ai-763-b");
    const codexId = ProviderInstanceId.make("codex");
    const modelSelection = { instanceId: codexId, model: "gpt-5.4" };
    const stubAdapter: ProviderAdapter.ProviderAdapter["Service"] = {
      instanceId: codexId,
      driver: ProviderDriverKind.make("codex"),
      getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
      planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
      openSession: () => Effect.die("T4Http idempotency test does not execute provider turns"),
    };

    const layerDb = SqlitePersistence.layerMemory;
    const layerSettings = ServerSettings.layerTest();
    const layerCore = ProviderReplayHarness.layerWithRegistry(
      { name: "t4-http-message-idempotency" },
      ProviderAdapterRegistry.layerFromAdapters([stubAdapter]),
      { databaseLayer: layerDb, runEffectWorker: false },
    );
    const layerReceipts = CommandReceiptStore.layer.pipe(Layer.provide(layerDb));
    const layerMgmt = Layer.fresh(ThreadManagement.layerWithLegacyImporter).pipe(
      Layer.provide(Layer.mergeAll(layerCore, layerReceipts, layerSettings)),
    );
    const layerDelivery = T4Delivery.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          layerMgmt,
          Layer.mock(T4Store.T4Store)({ addNotice: () => Effect.void }),
          NodeCrypto.layer,
        ),
      ),
    );
    const layerAuth = Layer.mock(EnvironmentAuth)({
      authenticateHttpRequest: () =>
        Effect.succeed({
          sessionId: AuthSessionId.make("dashboard"),
          subject: "dashboard",
          method: "bearer-access-token",
          scopes: [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
        }),
    });
    const fullLayer = Layer.mergeAll(
      layerCore,
      layerReceipts,
      layerSettings,
      layerMgmt,
      layerDelivery,
      layerAuth,
      NodeCrypto.layer,
    );

    return Effect.gen(function* () {
      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));
      const services = yield* Layer.build(fullLayer);
      const orchestrator = Context.get(services, Orchestrator.OrchestratorV2);
      const receipts = Context.get(services, CommandReceiptStore.CommandReceiptStoreV2);
      const hashes = Context.get(services, Digest.Digest);

      for (const [id, title] of [
        [threadA, "Thread A"],
        [threadB, "Thread B"],
      ] as const) {
        yield* orchestrator.dispatch({
          type: "thread.create",
          commandId: CommandId.make(`create:${id}`),
          threadId: id,
          projectId,
          title,
          modelSelection,
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          createdBy: "user",
          creationSource: "web",
        });
      }
      // Settle Thread A before sending a follow-up with submissionId.
      yield* orchestrator.dispatch({
        type: "thread.settle",
        commandId: CommandId.make("settle:thread-a"),
        threadId: threadA,
      });

      const postMessage = (
        threadId: ThreadId,
        payload: Record<string, unknown>,
        headers: Readonly<Record<string, string>> = {},
      ) =>
        Effect.promise(async () => {
          const res = await handler(
            new Request(`http://t4.local/api/t4/threads/${threadId}/message`, {
              method: "POST",
              headers: {
                "content-type": "application/json",
                authorization: "Bearer fixture",
                ...headers,
              },
              body: JSON.stringify(payload),
            }),
            Context.makeUnsafe(services.mapUnsafe),
          );
          return { status: res.status, body: (await res.json()) as Record<string, unknown> };
        });

      // 1. Settled thread accepts submissionId, transitions to running, and retry replays with 1 message.
      const sub1 = "sub-settled-replay-001";
      const first = yield* postMessage(threadA, { text: "Reopen and check", submissionId: sub1 });
      expect(first.status).toBe(200);
      expect(Object.keys(first.body).toSorted()).toEqual(["delivery", "messageId", "threadId"]);
      const shellAfterFirst = yield* orchestrator.getThreadShell(threadA);
      expect(shellAfterFirst?.settledOverride).toBeNull();
      expect(shellAfterFirst?.activeRunId).not.toBeNull();

      const replay = yield* postMessage(threadA, { text: "Reopen and check", submissionId: sub1 });
      expect(replay.status).toBe(200);
      expect(Object.keys(replay.body).toSorted()).toEqual(["delivery", "messageId", "threadId"]);
      expect(replay.body.messageId).toBe(first.body.messageId);
      expect((yield* orchestrator.getThreadProjection(threadA)).messages).toHaveLength(1);

      // 2. Same submissionId on another thread stays independent.
      const onThreadB = yield* postMessage(threadB, {
        text: "Independent thread",
        submissionId: sub1,
      });
      expect(onThreadB.status).toBe(200);
      expect(onThreadB.body.messageId).not.toBe(first.body.messageId);
      expect((yield* orchestrator.getThreadProjection(threadB)).messages).toHaveLength(1);

      // 3. Rejected receipt on slot 0 advances deterministically to :retry:1, and replay never double-posts.
      const subRejected = "sub-slot0-rejected-002";
      const slot0Base =
        "t4:dashboard-message:" +
        (yield* hashes.digestHex(
          Digest.sha256,
          new TextEncoder().encode(`${threadB}:${subRejected}`),
        ));
      yield* receipts.insertIfAbsent({
        commandId: CommandId.make(slot0Base),
        threadId: threadB,
        commandType: "message.dispatch",
        acceptedAt: yield* DateTime.now,
        resultSequence: 0,
        status: "rejected",
        error: "transient slot 0 planning failure",
      });

      const slot1First = yield* postMessage(threadB, {
        text: "Recovered after slot 0 rejection",
        submissionId: subRejected,
      });
      expect(slot1First.status).toBe(200);
      expect(slot1First.body.messageId).toBe(`message:${slot0Base}:retry:1`);
      expect((yield* orchestrator.getThreadProjection(threadB)).messages).toHaveLength(2);

      const slot1Replay = yield* postMessage(threadB, {
        text: "Recovered after slot 0 rejection",
        submissionId: subRejected,
      });
      expect(slot1Replay.status).toBe(200);
      expect(slot1Replay.body.messageId).toBe(slot1First.body.messageId);
      expect((yield* orchestrator.getThreadProjection(threadB)).messages).toHaveLength(2);

      // 4. All 5 slots rejected returns 409 (not 500) and creates no message.
      const subExhausted = "sub-all-slots-rejected";
      const exhaustedBase =
        "t4:dashboard-message:" +
        (yield* hashes.digestHex(
          Digest.sha256,
          new TextEncoder().encode(`${threadB}:${subExhausted}`),
        ));
      const now = yield* DateTime.now;
      for (let slot = 0; slot < 5; slot += 1) {
        const commandId = CommandId.make(
          slot === 0 ? exhaustedBase : `${exhaustedBase}:retry:${slot}`,
        );
        yield* receipts.insertIfAbsent({
          commandId,
          threadId: threadB,
          commandType: "message.dispatch",
          acceptedAt: now,
          resultSequence: 0,
          status: "rejected",
          error: `slot ${slot} rejected`,
        });
      }
      const exhaustedRes = yield* postMessage(threadB, {
        text: "Cannot deliver",
        submissionId: subExhausted,
      });
      expect(exhaustedRes.status).toBe(409);
      expect(exhaustedRes.body).toEqual({ error: "slot 4 rejected" });
      expect((yield* orchestrator.getThreadProjection(threadB)).messages).toHaveLength(2);

      // 5. Archiving thread returns 409 (not 500).
      yield* orchestrator.dispatch({
        type: "thread.archive",
        commandId: CommandId.make("archive:thread-b"),
        threadId: threadB,
      });
      const archivedRes = yield* postMessage(threadB, {
        text: "After archive",
        submissionId: "sub-after-archive-001",
      });
      expect(archivedRes.status).toBe(409);
      expect(archivedRes.body).toEqual({
        error: '"Thread B" is archived - its work is closed; start a new thread instead',
      });

      // 6. Archived delegated subagent whose parent is still open transparently unarchives on follow-up send.
      const eventSink = Context.get(services, EventSinkV2);
      const subId = ThreadId.make("thread:delegated-task:follow-up-sub");
      const subNow = yield* DateTime.now;
      yield* eventSink.write({
        events: [
          {
            id: EventId.make("create:sub"),
            type: "thread.created",
            threadId: subId,
            occurredAt: subNow,
            payload: {
              id: subId,
              projectId,
              title: "Delegated Subagent",
              providerInstanceId: codexId,
              modelSelection,
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: null,
              activeProviderThreadId: null,
              lineage: {
                rootThreadId: threadA,
                parentThreadId: threadA,
                relationshipToParent: "subagent",
              },
              forkedFrom: null,
              createdBy: "agent",
              creationSource: "mcp",
              createdAt: subNow,
              updatedAt: subNow,
              archivedAt: null,
              settledOverride: null,
              settledAt: null,
              lastVisitedAt: null,
              deletedAt: null,
            },
          },
        ],
      });
      yield* orchestrator.dispatch({
        type: "thread.archive",
        commandId: CommandId.make("archive:sub"),
        threadId: subId,
      });
      expect((yield* orchestrator.getThreadShell(subId))?.archivedAt).not.toBeNull();
      const subFollowUp = yield* postMessage(subId, {
        text: "Resume delegated task",
        submissionId: "sub-follow-up-001",
      });
      expect(subFollowUp.status).toBe(200);
      expect((yield* orchestrator.getThreadShell(subId))?.archivedAt).toBeNull();

      // 7. A script's note says so by its id, posts once, and is delivered like the user's (AI-891).
      const helperId = ThreadId.make("thread:delegated-task:script-note");
      const taskId = NodeId.make("node:script-note-task");
      const { thread: sub } = yield* orchestrator.getThreadProjection(subId);
      const parentRun = (yield* orchestrator.getThreadProjection(threadA)).runs[0]!;
      yield* eventSink.write({
        events: [
          {
            id: EventId.make("create:helper"),
            type: "thread.created",
            threadId: helperId,
            occurredAt: subNow,
            payload: {
              ...sub,
              id: helperId,
              activeProviderThreadId: null,
              forkedFrom: { type: "node", nodeId: taskId },
            },
          },
          {
            id: EventId.make("create:helper-task"),
            type: "subagent.updated",
            threadId: threadA,
            occurredAt: subNow,
            payload: {
              id: taskId,
              threadId: threadA,
              runId: parentRun.id,
              parentNodeId: parentRun.rootNodeId!,
              origin: "app_owned",
              createdBy: "agent",
              driver: ProviderDriverKind.make("codex"),
              providerInstanceId: codexId,
              providerThreadId: null,
              childThreadId: helperId,
              nativeTaskRef: null,
              prompt: "Check CI",
              title: "Check CI",
              model: null,
              completionDelivery: { state: "acknowledged", observedByRunId: null },
              status: "completed",
              result: "CI is red.",
              startedAt: subNow,
              completedAt: subNow,
              updatedAt: subNow,
            },
          },
        ],
      });
      const script = { "x-t4-sender": "script" };
      const note = { text: "CI is green, go on.", submissionId: "sub-script-note-001" };
      const noted = yield* postMessage(helperId, note, script);
      expect(noted.body.messageId).toMatch(/^t4:script:message:t4:dashboard-message:[0-9a-f]{64}$/);
      expect((yield* postMessage(helperId, note, script)).body.messageId).toBe(
        noted.body.messageId,
      );
      expect((yield* orchestrator.getThreadProjection(helperId)).messages).toMatchObject([
        { id: noted.body.messageId, createdBy: "user", creationSource: "web" },
      ]);
      // The helper works for its parent again, which gets the answer.
      const tasks = (yield* orchestrator.getThreadProjection(threadA)).subagents;
      expect(tasks.find((task) => task.id !== taskId)).toMatchObject({
        childThreadId: helperId,
        prompt: note.text,
        result: null,
      });

      // What the user had waiting goes out, as after their own message.
      yield* postMessage(threadA, { text: "Also the phone view" });
      const waiting = (yield* orchestrator.getThreadProjection(threadA)).runs.at(-1)!;
      expect(waiting.status).toBe("queued");
      yield* eventSink.write({
        events: [
          {
            id: EventId.make("hold:thread-a"),
            type: "run.updated",
            threadId: threadA,
            runId: waiting.id,
            occurredAt: yield* DateTime.now,
            payload: { ...waiting, queueHeld: true },
          },
        ],
      });
      const unkeyed = yield* postMessage(threadA, { text: "CI is green." }, script);
      expect(unkeyed.body.messageId).toMatch(/^t4:script:[0-9a-f-]{36}$/);
      const held = (yield* orchestrator.getThreadProjection(threadA)).runs.find(
        (run) => run.id === waiting.id,
      );
      expect(held?.queueHeld).toBe(false);
    });
  },
);

it.effect(
  "GET /api/t4/archived filters subagents before sorting and slicing to 500 unless ?includeSubagents=1",
  () =>
    Effect.gen(function* () {
      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));

      const baseMs = Date.parse("2026-12-28T00:00:00.000Z");
      const realOld = {
        ...liveThreadShell(ThreadId.make("real-archived")),
        title: "Real Archived Session",
        archivedAt: DateTime.makeUnsafe(baseMs),
        updatedAt: DateTime.makeUnsafe(baseMs),
      };
      // 505 newer archived subagents would crowd out realOld if filtering ran after slice(0, 500).
      const subagents = Array.from({ length: 505 }, (_, i) => ({
        ...liveThreadShell(ThreadId.make(`sub-${i}`)),
        title: `Subagent ${i}`,
        archivedAt: DateTime.makeUnsafe(baseMs + (i + 1) * 1_000),
        updatedAt: DateTime.makeUnsafe(baseMs + (i + 1) * 1_000),
        lineage: {
          rootThreadId: ThreadId.make("real-archived"),
          parentThreadId: ThreadId.make("real-archived"),
          relationshipToParent: "subagent" as const,
        },
      }));

      const services = yield* Layer.build(
        Layer.mergeAll(
          Layer.mock(EnvironmentAuth)({
            authenticateHttpRequest: () =>
              Effect.succeed({
                sessionId: AuthSessionId.make("dashboard"),
                subject: "dashboard",
                method: "bearer-access-token",
                scopes: [AuthOrchestrationReadScope],
              }),
          }),
          Layer.mock(ThreadManagementService)({
            getShellSnapshot: () =>
              Effect.succeed({
                schemaVersion: 1,
                snapshotSequence: 1,
                threads: [],
                archivedThreads: [realOld, ...subagents],
              }),
          }),
        ),
      );
      const get = (path: string) =>
        Effect.promise(() =>
          handler(
            new Request(`http://t4.local${path}`, {
              headers: { authorization: "Bearer fixture" },
            }),
            Context.makeUnsafe(services.mapUnsafe),
          ),
        );

      const defaultRes = yield* get("/api/t4/archived");
      expect(defaultRes.status).toBe(200);
      const defaultBody = (yield* Effect.promise(() => defaultRes.json())) as {
        threads: Array<{ id: string }>;
      };
      expect(defaultBody.threads.map((t) => t.id)).toEqual(["real-archived"]);

      const withSubsRes = yield* get("/api/t4/archived?includeSubagents=1");
      expect(withSubsRes.status).toBe(200);
      const withSubsBody = (yield* Effect.promise(() => withSubsRes.json())) as {
        threads: Array<{ id: string }>;
      };
      expect(withSubsBody.threads).toHaveLength(500);
      expect(withSubsBody.threads[0]?.id).toBe("sub-504");
    }),
);

/** `GET /api/t4/state` on t4's real store, for these threads and scheduled tasks. */
const serveState = Effect.fnUntraced(function* (input: {
  readonly shells: ReadonlyArray<OrchestrationV2ThreadShell>;
  readonly tasks?: Partial<ScheduledTasks.ScheduledTaskService["Service"]>;
}) {
  const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
  yield* Effect.addFinalizer(() => Effect.promise(dispose));
  const testClock = yield* Clock.Clock;
  const services = yield* Layer.build(
    Layer.mergeAll(
      Layer.succeed(Clock.Clock, testClock),
      T4Store.layer.pipe(
        Layer.provide(T4Sql.layerMemory),
        Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
      ),
      Layer.mock(EnvironmentAuth)({
        authenticateHttpRequest: () =>
          Effect.succeed({
            sessionId: AuthSessionId.make("dashboard"),
            subject: "dashboard",
            method: "bearer-access-token",
            scopes: [AuthOrchestrationReadScope],
          }),
      }),
      Layer.mock(ThreadManagementService)({
        getShellSnapshot: () =>
          Effect.succeed({
            schemaVersion: 1,
            snapshotSequence: 1,
            threads: input.shells.filter((s) => s.archivedAt === null),
            archivedThreads: input.shells.filter((s) => s.archivedAt !== null),
          }),
      }),
      Layer.mock(ScheduledTasks.ScheduledTaskService)({
        list: () => Effect.succeed({ tasks: [], timeZone: "UTC" }),
        pendingWakes: () => Effect.succeed([]),
        ...input.tasks,
      }),
    ),
  );
  const get = (path: string) =>
    Effect.promise(async () => {
      const response = await handler(
        new Request(`http://t4.local${path}`, { headers: { authorization: "Bearer fixture" } }),
        Context.makeUnsafe(services.mapUnsafe),
      );
      return { status: response.status, json: await response.json() };
    });
  return { store: Context.get(services, T4Store.T4Store), get };
});

it.effect(
  "GET /api/t4/state?threads=0&scope=active scopes issueLinks to active+48h threads while preserving full ancestor parent chains",
  () =>
    Effect.gen(function* () {
      const nowMs = Date.parse("2026-12-28T18:00:00.000Z");
      yield* TestClock.setTime(nowMs);
      const pmId = ThreadId.make("t4-pm-root");
      const archivedMidId = ThreadId.make("t4-archived-mid");
      const activeLeafId = ThreadId.make("t4-active-leaf");
      const recentClosedId = ThreadId.make("t4-recent-closed");
      const oldUnrelatedRoot = ThreadId.make("t4-old-root");
      const oldUnrelatedLeaf = ThreadId.make("t4-old-leaf");

      const shells = [
        { ...liveThreadShell(pmId), archivedAt: null },
        { ...liveThreadShell(activeLeafId), archivedAt: null },
        {
          ...liveThreadShell(recentClosedId),
          archivedAt: DateTime.makeUnsafe(nowMs - 12 * 3600_000),
        },
        {
          ...liveThreadShell(archivedMidId),
          archivedAt: DateTime.makeUnsafe(nowMs - 120 * 3600_000),
        },
        {
          ...liveThreadShell(oldUnrelatedRoot),
          archivedAt: DateTime.makeUnsafe(nowMs - 120 * 3600_000),
        },
        {
          ...liveThreadShell(oldUnrelatedLeaf),
          archivedAt: DateTime.makeUnsafe(nowMs - 120 * 3600_000),
        },
      ];

      const { store, get } = yield* serveState({ shells });
      const linkedAt = "2026-12-20T00:00:00.000Z";
      // Spawn chains: pmId -> archivedMidId (>48h archived) -> activeLeafId (active);
      //               oldUnrelatedRoot -> oldUnrelatedLeaf (both >48h archived).
      yield* store.recordHandoff({
        kind: "spawn",
        fromThreadId: pmId,
        fromTitle: "PM",
        toThreadId: archivedMidId,
        projectId: "p1",
        summary: "mid",
      });
      yield* store.recordHandoff({
        kind: "spawn",
        fromThreadId: archivedMidId,
        fromTitle: "Mid",
        toThreadId: activeLeafId,
        projectId: "p1",
        summary: "leaf",
      });
      yield* store.recordHandoff({
        kind: "spawn",
        fromThreadId: oldUnrelatedRoot,
        fromTitle: "Old Root",
        toThreadId: oldUnrelatedLeaf,
        projectId: "p1",
        summary: "old leaf",
      });

      for (const [threadId, identifier] of [
        [pmId, "AI-1"],
        [activeLeafId, "AI-2"],
        [recentClosedId, "AI-3"],
        [archivedMidId, "AI-4"],
        [oldUnrelatedLeaf, "AI-5"],
      ] as const) {
        yield* store.linkIssue({
          threadId,
          provider: "linear",
          identifier,
          url: null,
          title: identifier,
          linkedAt,
        });
      }

      // Unscoped stays 100% unchanged.
      const unscoped = yield* get("/api/t4/state?threads=0");
      expect(unscoped.status).toBe(200);
      const unscopedBody = unscoped.json as {
        parents: Record<string, string>;
        issueLinks: Array<{ identifier: string }>;
      };
      expect(unscopedBody.parents).toEqual({
        [archivedMidId]: pmId,
        [activeLeafId]: archivedMidId,
        [oldUnrelatedLeaf]: oldUnrelatedRoot,
      });
      expect(unscopedBody.issueLinks.map((l) => l.identifier).toSorted()).toEqual([
        "AI-1",
        "AI-2",
        "AI-3",
        "AI-4",
        "AI-5",
      ]);

      // Scoped keeps active + 48h-recently-closed issueLinks, and walks parents up through archivedMidId -> pmId!
      const scoped = yield* get("/api/t4/state?threads=0&scope=active");
      expect(scoped.status).toBe(200);
      const scopedBody = scoped.json as {
        parents: Record<string, string>;
        issueLinks: Array<{ identifier: string }>;
      };
      expect(
        scopedBody.issueLinks.toSorted((a, b) => (a.identifier < b.identifier ? -1 : 1)),
      ).toEqual([
        { threadId: pmId, identifier: "AI-1" },
        { threadId: activeLeafId, identifier: "AI-2" },
        { threadId: recentClosedId, identifier: "AI-3" },
      ]);
      expect(scopedBody.parents).toEqual({
        [activeLeafId]: archivedMidId,
        [archivedMidId]: pmId,
      });
    }),
);

it.effect("GET /api/t4/state?scope=active sends of each list only what the overview reads", () =>
  Effect.gen(function* () {
    const nowMs = Date.parse("2026-12-28T18:00:00.000Z");
    yield* TestClock.setTime(nowMs);
    const at = (time: string) => `2026-12-28T${time}:00.000Z`;
    const mine = ThreadId.make("t4-mine");
    const other = ThreadId.make("t4-other");
    const closed = ThreadId.make("t4-closed");

    const header = 'WAKE (scheduled 2026-12-28 17:00 UTC by "Fix"):\n\n';
    const wakes = [
      { threadId: mine, nextRunAt: at("19:00"), prompt: `${header}later` },
      { threadId: mine, nextRunAt: at("18:30"), prompt: `${header}first ${"n".repeat(300)}` },
      { threadId: mine, nextRunAt: at("18:30"), prompt: `${header}loses the tie` },
      { threadId: other, nextRunAt: at("20:00"), prompt: `${header}${header}${"o".repeat(300)}` },
      { threadId: closed, nextRunAt: at("18:10"), prompt: `${header}closed` },
    ].map((wake, i) => ({
      ...wake,
      id: `task-${i}`,
      title: `Wake ${i}`,
      schedule: { type: "once" as const, runAt: wake.nextRunAt },
    }));
    const { store, get } = yield* serveState({
      shells: [
        { ...liveThreadShell(mine), archivedAt: null },
        { ...liveThreadShell(other), archivedAt: null },
        { ...liveThreadShell(closed), archivedAt: DateTime.makeUnsafe(nowMs - 120 * 3600_000) },
      ],
      tasks: {
        list: () =>
          Effect.succeed({
            tasks: wakes.map((wake) => ({ ...wake, enabled: true })) as never,
            timeZone: "UTC",
          }),
        pendingWakes: () =>
          Effect.succeed(
            wakes.map(({ threadId, prompt, schedule, nextRunAt }) => ({
              threadId,
              prompt,
              schedule,
              nextRunAt,
            })),
          ),
      },
    });

    for (const [pr, ownerThreadId, state, queued, updated] of [
      [1, mine, "shipped", "10:00", "12:00"],
      [2, mine, "shipped", "10:05", "12:00"],
      [3, mine, "shipped", "09:00", "11:00"],
      [4, mine, "merged", "08:00", "10:30"],
      [5, closed, "held", "09:30", "09:40"],
      [6, closed, "shipped", "09:45", "12:00"],
      [7, other, "failed", "10:02", "10:03"],
      [8, undefined, "queued", "10:10", "10:10"],
      [9, undefined, "shipped", "10:15", "12:00"],
    ] as const) {
      const key = { projectId: "p", pr };
      yield* store.queueRelease({ ...key, ownerThreadId, title: `PR ${pr}`, at: at(queued) });
      yield* store.updateRelease({ ...key, state, at: at(updated) });
    }
    yield* store.updateRelease({
      projectId: "p",
      pr: 10,
      ownerThreadId: other,
      state: "shipped",
      at: "2026-12-25T17:59:00.000Z",
    });
    yield* store.recordHandoff({
      kind: "handoff",
      fromThreadId: mine,
      fromTitle: "Mine",
      toThreadId: other,
      projectId: "p",
      summary: "s".repeat(500),
    });

    type State = {
      readonly wakes: unknown;
      readonly releaseQueue: ReadonlyArray<{ readonly pr: number }>;
      readonly handoffs: ReadonlyArray<{ readonly summary: string }>;
    };
    const full = (yield* get("/api/t4/state?threads=0")).json as State;
    expect(full.wakes).toEqual(wakes);
    expect(full.releaseQueue.map((row) => row.pr)).toEqual([4, 3, 5, 6, 1, 7, 2, 8, 9]);
    expect(full.handoffs[0]?.summary).toHaveLength(500);

    const active = (yield* get("/api/t4/state?threads=0&scope=active")).json as State;
    const row = (pr: number) => full.releaseQueue.find((item) => item.pr === pr);
    // PR 1 is its owner's newest and first in the queue's order. An open row stays whoever owns it.
    expect(active.releaseQueue).toEqual([
      row(4),
      row(5),
      { pr: 1, state: "shipped", ownerThreadId: mine, updatedAt: at("12:00") },
      row(7),
    ]);
    expect(active.handoffs).toEqual([{ ...full.handoffs[0], summary: "s".repeat(200) }]);
    const sent = (wake: (typeof wakes)[number], prompt: string) => ({
      threadId: wake.threadId,
      prompt,
      schedule: wake.schedule,
      nextRunAt: wake.nextRunAt,
    });
    expect(active.wakes).toEqual([
      sent(wakes[1]!, `first ${"n".repeat(274)}`),
      // The overview takes one header off itself, so it still reads this note as before.
      sent(wakes[3]!, `${header}${header}${"o".repeat(280 - header.length)}`),
    ]);
  }),
);

it.effect(
  "POST /api/t4/usage/ingest and POST /api/t4/cold-archive/rehearse enforce operate scope and validate payloads",
  () =>
    Effect.gen(function* () {
      const ingested: Array<T4Usage.IngestUsageInput> = [];
      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));

      const services = yield* Layer.build(
        Layer.mergeAll(
          Layer.mock(EnvironmentAuth)({
            authenticateHttpRequest: (req) =>
              Effect.succeed({
                sessionId: AuthSessionId.make("dashboard"),
                subject: "dashboard",
                method: "bearer-access-token",
                scopes:
                  req.headers.authorization === "Bearer operate"
                    ? [AuthOrchestrationOperateScope]
                    : [AuthOrchestrationReadScope],
              }),
          }),
          Layer.mock(T4Usage.T4Usage)({
            ingestUsage: (input) =>
              Effect.sync(() => {
                ingested.push(input);
                return {
                  sourcePath: `remote:${input.sourceKey}`,
                  provider: input.provider,
                  inserted: input.records.length,
                };
              }),
          }),
          Layer.mock(T4ColdArchive.T4ColdArchive)({
            rehearse: (input) =>
              Effect.succeed({
                days: input?.days ?? 30,
                cutoffIso: "2026-11-28T00:00:00.000Z",
                fsCheck: {
                  ok: true,
                  dir: "/cold-archive",
                  exists: true,
                  writable: true,
                  sameFs: false,
                  allowSameFs: false,
                },
                eligibleThreads: 2,
                sampledThreads: 2,
                turnItemCount: 100,
                nodeCount: 4,
                positionCount: 100,
                userInputRequestsKeptHot: 3,
                estimatedPayloadBytes: 500_000,
                roundTripSamples: [],
              }),
          }),
        ),
      );

      const post = (path: string, body: unknown, token = "operate") =>
        Effect.promise(() =>
          handler(
            new Request(`http://t4.local${path}`, {
              method: "POST",
              headers: {
                authorization: `Bearer ${token}`,
                "content-type": "application/json",
              },
              body: JSON.stringify(body),
            }),
            Context.makeUnsafe(services.mapUnsafe),
          ),
        );

      // Read-only token is rejected with 403.
      expect((yield* post("/api/t4/usage/ingest", {}, "read")).status).toBe(403);
      expect((yield* post("/api/t4/usage/ingest-delta", {}, "read")).status).toBe(403);
      expect((yield* post("/api/t4/cold-archive/rehearse", {}, "read")).status).toBe(403);

      // Invalid ingest payload returns 400.
      expect(
        (yield* post("/api/t4/usage/ingest", { sourceKey: "", provider: "claude", records: [] }))
          .status,
      ).toBe(400);
      expect(
        (yield* post("/api/t4/usage/ingest-delta", {
          sourceKey: "",
          provider: "claude",
          records: [],
        })).status,
      ).toBe(400);

      // Valid ingest payload forwards normalized UsageRecord[] to T4Usage.ingestUsage in replace mode.
      const okIngest = yield* post("/api/t4/usage/ingest", {
        sourceKey: "box-7/session-1",
        provider: "claude",
        records: [
          {
            sessionId: "sess-1",
            timestampMs: 1797789900000,
            model: "claude-opus-5-5",
            totals: {
              uncachedInputTokens: 100,
              cachedInputTokens: 200,
              cacheCreationTokens: 0,
              outputTokens: 50,
              reasoningTokens: 10,
            },
            speed: "standard",
            dedupeKey: "k1",
          },
        ],
      });
      expect(okIngest.status).toBe(200);
      expect(yield* Effect.promise(() => okIngest.json())).toEqual({
        ok: true,
        sourcePath: "remote:box-7/session-1",
        provider: "claude",
        inserted: 1,
      });
      expect(ingested).toHaveLength(1);
      expect(ingested[0]?.mode).toBe("replace");
      expect(ingested[0]?.records[0]?.totals.uncachedInputTokens).toBe(100);

      // Valid ingest-delta payload forwards normalized UsageRecord[] in append mode.
      const okDelta = yield* post("/api/t4/usage/ingest-delta", {
        sourceKey: "box-7/session-1",
        provider: "claude",
        records: [
          {
            sessionId: "sess-1",
            timestampMs: 1797789905000,
            model: "claude-opus-5-5",
            totals: {
              uncachedInputTokens: 25,
              cachedInputTokens: 0,
              cacheCreationTokens: 0,
              outputTokens: 15,
              reasoningTokens: 0,
            },
            speed: "standard",
            dedupeKey: "k2",
          },
        ],
      });
      expect(okDelta.status).toBe(200);
      expect(yield* Effect.promise(() => okDelta.json())).toEqual({
        ok: true,
        sourcePath: "remote:box-7/session-1",
        provider: "claude",
        inserted: 1,
      });
      expect(ingested).toHaveLength(2);
      expect(ingested[1]?.mode).toBe("append");
      expect(ingested[1]?.records[0]?.dedupeKey).toBe("k2");

      // Cold archive rehearse returns structured summary.
      const okRehearse = yield* post("/api/t4/cold-archive/rehearse", { days: 14, limit: 10 });
      expect(okRehearse.status).toBe(200);
      expect(yield* Effect.promise(() => okRehearse.json())).toMatchObject({
        days: 14,
        eligibleThreads: 2,
        userInputRequestsKeptHot: 3,
      });
    }),
);

it.effect(
  "POST /api/t4/session-boxes/migrate enforces operate scope, resolves siblings/provider metadata, maps status codes, and triggers setup on wake",
  () =>
    Effect.gen(function* () {
      const worktreePath = "/t3/worktrees/migrate-http-test";
      const projectId = ProjectId.make("project:usa-rs");
      const primaryId = ThreadId.make("thread:mig-primary");
      const siblingId = ThreadId.make("thread:mig-sibling");
      const noWorktreeId = ThreadId.make("thread:mig-no-wt");
      const deletedId = ThreadId.make("thread:mig-deleted");

      const primaryShell: OrchestrationV2ThreadShell = {
        ...liveThreadShell(primaryId, { activeRunId: null }),
        status: "idle",
        projectId,
        worktreePath,
        branch: "feat/migrate-http",
        providerInstanceId: ProviderInstanceId.make("codex"),
        modelSelection: {
          instanceId: ProviderInstanceId.make("codex"),
          model: "gpt-5.4",
        },
        activeProviderThreadId:
          "pt-primary" as OrchestrationV2ThreadShell["activeProviderThreadId"],
      };
      const siblingShell: OrchestrationV2ThreadShell = {
        ...liveThreadShell(siblingId, { activeRunId: null }),
        status: "idle",
        projectId,
        worktreePath,
        branch: "feat/migrate-http",
        providerInstanceId: ProviderInstanceId.make("codex"),
        modelSelection: {
          instanceId: ProviderInstanceId.make("codex"),
          model: "gpt-5.4",
        },
      };
      const bgTaskShell: OrchestrationV2ThreadShell = {
        ...primaryShell,
        id: ThreadId.make("thread:mig-bg-task"),
        pendingBackgroundTasks: [
          {
            kind: "background_task",
            taskId: "bg-1",
            command: "npm run build",
          },
        ],
      };
      const subagentShell: OrchestrationV2ThreadShell = {
        ...primaryShell,
        id: ThreadId.make("thread:mig-subagent"),
        runningSubagentCount: 1,
      };
      const messageCardShell: OrchestrationV2ThreadShell = {
        ...primaryShell,
        id: ThreadId.make("thread:mig-msg-card"),
        status: "completed",
        pendingRuntimeRequest: {
          id: RuntimeRequestId.make("req-msg-card"),
          kind: "user_input",
          createdAt: DateTime.makeUnsafe("2026-12-29T11:00:00.000Z"),
          blocking: false,
        },
      };
      const userOnlyCardShell: OrchestrationV2ThreadShell = {
        ...primaryShell,
        id: ThreadId.make("thread:mig-user-only-card"),
        status: "completed",
        pendingRuntimeRequest: {
          id: RuntimeRequestId.make("req-user-only-card"),
          kind: "user_input",
          createdAt: DateTime.makeUnsafe("2026-12-29T11:00:00.000Z"),
          blocking: true,
          userOnly: true,
        },
      };
      const blockingCardShell: OrchestrationV2ThreadShell = {
        ...primaryShell,
        id: ThreadId.make("thread:mig-blocking-card"),
        status: "completed",
        pendingRuntimeRequest: {
          id: RuntimeRequestId.make("req-blocking-card"),
          kind: "command",
          createdAt: DateTime.makeUnsafe("2026-12-29T11:00:00.000Z"),
          blocking: true,
        },
      };
      const noWorktreeShell: OrchestrationV2ThreadShell = {
        ...liveThreadShell(noWorktreeId, { activeRunId: null }),
        status: "idle",
        projectId,
        worktreePath: null,
      };
      const deletedShell: OrchestrationV2ThreadShell = {
        ...liveThreadShell(deletedId, { activeRunId: null }),
        status: "idle",
        projectId,
        worktreePath,
        deletedAt: DateTime.makeUnsafe("2026-12-29T10:00:00.000Z"),
      };

      const projectRecord = {
        id: projectId,
        title: "usa-rs",
        workspaceRoot: "/srv/Code/usa-rs",
      } as unknown as ProjectRecord;

      const migrateCalls: Array<T4SessionBoxManager.MigrateLocalThreadInput> = [];
      const setupCalls: Array<ProjectSetupScriptRunner.ProjectSetupScriptRunnerInput> = [];
      const setupCompletionRan = yield* Deferred.make<void>();
      const detachedSessions: Array<{
        readonly providerSessionId: string;
        readonly threadId: string;
      }> = [];
      let failShellSnapshot = false;
      let failProjection = false;
      const primarySessId = ProviderSessionId.make("provider-session:claude:mig-primary");
      const siblingSessId = ProviderSessionId.make("provider-session:claude:mig-sibling");
      let nextMigrateOutcome: Effect.Effect<
        T4SessionBoxManager.MigrateLocalThreadResult,
        T4SessionBoxManager.T4SessionBoxError
      > = Effect.succeed({
        ok: true,
        alreadyMigrated: false,
        box: {
          boxId: "box-http-mig",
          threadId: primaryId,
          projectId,
          worktreePath,
          branch: "feat/migrate-http",
          instanceId: "i-mig",
          privateIp: "172.31.1.5",
          directEndpoint: null,
          az: "us-west-2a",
          instanceType: "r8i.large",
          pricingMode: "spot-first",
          state: "running",
          lastActiveAt: "2026-12-29T12:00:00.000Z",
          stoppedAt: null,
          hibernatedAt: null,
          terminatedAt: null,
          snapshotPath: "/tmp/box-http-mig.tar.zst",
          snapshotSha256: "a".repeat(64),
          snapshotCreatedAt: "2026-12-29T12:00:00.000Z",
          cachedGitStatusJson: null,
          preferredPortLo: null,
          sessionMetadataJson: null,
          attachedThreadsJson: JSON.stringify([siblingId]),
          error: null,
          createdAt: "2026-12-29T12:00:00.000Z",
          updatedAt: "2026-12-29T12:00:00.000Z",
        },
        snapshotBytes: 4096,
        snapshotSha256: "a".repeat(64),
        localWorktreeRemoved: true,
      });

      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));

      const services = yield* Layer.build(
        Layer.mergeAll(
          NodeServices.layer,
          NodeCrypto.layer,
          ServerConfig.layerTest("/tmp/t4-http-mig-state", { prefix: "t4-http-mig-" }).pipe(
            Layer.provide(NodeServices.layer),
          ),
          Layer.mock(EnvironmentAuth)({
            authenticateHttpRequest: (req) =>
              Effect.succeed({
                sessionId: AuthSessionId.make("dashboard"),
                subject: "dashboard",
                method: "bearer-access-token",
                scopes:
                  req.headers.authorization === "Bearer operate"
                    ? [AuthOrchestrationOperateScope]
                    : [AuthOrchestrationReadScope],
              }),
          }),
          Layer.mock(Project.ProjectService)({
            getById: (id) =>
              Effect.succeed(id === projectId ? Option.some(projectRecord) : Option.none()),
          }),
          Layer.mock(ThreadManagementService)({
            getThreadShell: (tid) => {
              if (tid === primaryId) return Effect.succeed(primaryShell);
              if (tid === siblingId) return Effect.succeed(siblingShell);
              if (tid === bgTaskShell.id) return Effect.succeed(bgTaskShell);
              if (tid === subagentShell.id) return Effect.succeed(subagentShell);
              if (tid === messageCardShell.id) return Effect.succeed(messageCardShell);
              if (tid === userOnlyCardShell.id) return Effect.succeed(userOnlyCardShell);
              if (tid === blockingCardShell.id) return Effect.succeed(blockingCardShell);
              if (tid === noWorktreeId) return Effect.succeed(noWorktreeShell);
              if (tid === deletedId) return Effect.succeed(deletedShell);
              return Effect.succeed(null);
            },
            getShellSnapshot: () =>
              failShellSnapshot
                ? Effect.fail(
                    new Orchestrator.OrchestratorProjectionError({
                      threadId: primaryId,
                      cause: new Error("sqlite busy"),
                    }),
                  )
                : Effect.succeed({
                    threads: [primaryShell, siblingShell],
                    archivedThreads: [],
                  } as unknown as Effect.Success<
                    ReturnType<ThreadManagementServiceShape["getShellSnapshot"]>
                  >),
            getThreadProjection: (tid) => {
              if (failProjection) {
                return Effect.fail(
                  new Orchestrator.OrchestratorProjectionError({
                    threadId: tid,
                    cause: new Error("projection read failed"),
                  }),
                );
              }
              const shell = tid === siblingId ? siblingShell : primaryShell;
              const base = idleThreadProjection(shell);
              if (tid === primaryId) {
                return Effect.succeed({
                  ...base,
                  providerSessions: [{ id: primarySessId }],
                  providerThreads: [
                    {
                      id: "pt-primary",
                      driver: ProviderDriverKind.make("codex"),
                      providerInstanceId: ProviderInstanceId.make("codex"),
                      providerSessionId: primarySessId,
                      nativeThreadRef: {
                        driver: ProviderDriverKind.make("codex"),
                        nativeId: "codex-native-1",
                        strength: "strong",
                      },
                    },
                  ],
                } as unknown as typeof base);
              }
              if (tid === siblingId) {
                return Effect.succeed({
                  ...base,
                  providerSessions: [{ id: siblingSessId }],
                  providerThreads: [
                    {
                      id: "pt-sibling",
                      driver: ProviderDriverKind.make("codex"),
                      providerInstanceId: ProviderInstanceId.make("codex"),
                      providerSessionId: siblingSessId,
                      nativeThreadRef: {
                        driver: ProviderDriverKind.make("codex"),
                        nativeId: "codex-native-2",
                        strength: "strong",
                      },
                    },
                  ],
                } as unknown as typeof base);
              }
              return Effect.succeed(base);
            },
          }),
          Layer.mock(ProviderSessionManager.ProviderSessionManagerV2)({
            isLive: (id) => Effect.succeed(id === primarySessId || id === siblingSessId),
            detach: (input) =>
              Effect.sync(() => {
                detachedSessions.push({
                  providerSessionId: input.providerSessionId,
                  threadId: input.threadId,
                });
              }),
          }),
          Layer.mock(T4SessionBoxManager.T4SessionBoxManager)({
            getConfig: () =>
              ({}) as ReturnType<T4SessionBoxManager.T4SessionBoxManager["Service"]["getConfig"]>,
            isProjectOptedIn: () => true,
            targetForRunningBox: () => null,
            setThreadActivityChecker: () => {},
            setIdleAgentCloser: () => undefined,
            setConversationReader: () => undefined,
            setSetupCommandReader: () => undefined,
            spawnNodeChildProcess: (() => {
              throw new Error("unused");
            }) as T4SessionBoxManager.T4SessionBoxManager["Service"]["spawnNodeChildProcess"],
            migrateLocalThread: (input) =>
              Effect.suspend(() => {
                migrateCalls.push(input);
                return nextMigrateOutcome;
              }),
          }),
          Layer.mock(ProjectSetupScriptRunner.ProjectSetupScriptRunner)({
            runForThread: (input) =>
              Effect.sync(() => {
                setupCalls.push(input);
                return {
                  status: "started" as const,
                  scriptId: "setup",
                  scriptName: "Setup",
                  scriptCommand: "echo ok",
                  terminalId: "term-setup",
                  cwd: input.worktreePath,
                  async: true,
                  completion: Deferred.succeed(setupCompletionRan, undefined).pipe(
                    Effect.as({ exitCode: 0, durationMs: 1 }),
                  ),
                  commandWritten: Effect.succeed(true),
                };
              }),
          }),
        ),
      );

      const post = (body: unknown, token = "operate") =>
        Effect.promise(() =>
          handler(
            new Request("http://t4.local/api/t4/session-boxes/migrate", {
              method: "POST",
              headers: {
                authorization: `Bearer ${token}`,
                "content-type": "application/json",
              },
              body: JSON.stringify(body),
            }),
            Context.makeUnsafe(services.mapUnsafe),
          ),
        );

      // 403 on read-only scope.
      expect((yield* post({ threadId: primaryId }, "read")).status).toBe(403);
      // 400 on invalid body and thread without worktreePath.
      expect((yield* post({ threadId: "" })).status).toBe(400);
      expect((yield* post({ threadId: noWorktreeId })).status).toBe(400);
      // 404 on missing or deleted thread.
      expect((yield* post({ threadId: "thread:does-not-exist" })).status).toBe(404);
      expect((yield* post({ threadId: deletedId })).status).toBe(404);

      // 200 on wake: true -> forwards sibling threads, nativeSessionIds, claudeProjectSlug, and triggers setup.
      const okRes = yield* post({
        threadId: primaryId,
        wake: true,
        retireLocalWorktree: true,
      });
      expect(okRes.status).toBe(200);
      expect(yield* Effect.promise(() => okRes.json())).toMatchObject({
        ok: true,
        alreadyMigrated: false,
        snapshotBytes: 4096,
        localWorktreeRemoved: true,
      });
      expect(migrateCalls).toHaveLength(1);
      expect(migrateCalls[0]).toMatchObject({
        threadId: primaryId,
        projectId,
        worktreePath,
        branch: "feat/migrate-http",
        attachedThreadIds: [siblingId],
        provider: "codex",
        nativeSessionId: "codex-native-1",
        nativeSessionIds: ["codex-native-1", "codex-native-2"],
        claudeProjectSlug: worktreePath.replace(/[^A-Za-z0-9]/g, "-"),
        wake: true,
        retireLocalWorktree: true,
      });
      expect(setupCalls).toEqual([
        {
          threadId: primaryId,
          projectId,
          worktreePath,
          trigger: "setup",
          observeCompletion: {},
        },
      ]);
      yield* Deferred.await(setupCompletionRan);

      // isThreadActive blocks pending background tasks, running subagents & blocking cards,
      // while allowing idle threads and non-blocking message-mode / user-only cards.
      const checkActive = migrateCalls[0]!.isThreadActive!;
      expect(yield* checkActive(primaryId)).toBe(false);
      expect(yield* checkActive(messageCardShell.id)).toBe(false);
      expect(yield* checkActive(userOnlyCardShell.id)).toBe(false);
      expect(yield* checkActive(blockingCardShell.id)).toBe(true);
      expect(yield* checkActive(bgTaskShell.id)).toBe(true);
      expect(yield* checkActive(subagentShell.id)).toBe(true);

      // detachLocalSessions detaches live warm sessions for primary and attached sibling threads.
      yield* migrateCalls[0]!.detachLocalSessions!();
      expect(detachedSessions).toEqual([
        { providerSessionId: primarySessId, threadId: primaryId },
        { providerSessionId: siblingSessId, threadId: siblingId },
      ]);

      // Fail-closed 500 when sibling lookup or projection lookup fails (never calls migrateLocalThread).
      const callsBeforeFailures = migrateCalls.length;
      failShellSnapshot = true;
      expect((yield* post({ threadId: primaryId })).status).toBe(500);
      failShellSnapshot = false;
      failProjection = true;
      expect((yield* post({ threadId: primaryId })).status).toBe(500);
      failProjection = false;
      expect(migrateCalls).toHaveLength(callsBeforeFailures);

      // 409 on thread_active.
      nextMigrateOutcome = Effect.succeed({ ok: false, reason: "thread_active" });
      const conflictRes = yield* post({ threadId: primaryId });
      expect(conflictRes.status).toBe(409);
      expect(yield* Effect.promise(() => conflictRes.json())).toEqual({
        ok: false,
        reason: "thread_active",
      });

      // 413 on snapshot_too_large.
      nextMigrateOutcome = Effect.succeed({
        ok: false,
        reason: "snapshot_too_large",
        totalBytes: 900_000_000,
        maxBytes: 524_288_000,
        offenders: [{ path: "big.bin", sizeBytes: 900_000_000 }],
      });
      const tooLargeRes = yield* post({ threadId: primaryId });
      expect(tooLargeRes.status).toBe(413);
      expect(yield* Effect.promise(() => tooLargeRes.json())).toMatchObject({
        ok: false,
        reason: "snapshot_too_large",
        offenders: [{ path: "big.bin", sizeBytes: 900_000_000 }],
      });

      // 400 on not_opted_in / main_repo_checkout.
      nextMigrateOutcome = Effect.succeed({ ok: false, reason: "main_repo_checkout" });
      expect((yield* post({ threadId: primaryId })).status).toBe(400);

      // 500 on unexpected T4SessionBoxError.
      nextMigrateOutcome = Effect.fail(
        new T4SessionBoxManager.T4SessionBoxError({
          operation: "migrate-verify-head",
          threadId: primaryId,
          reason: "remote HEAD mismatch",
        }),
      );
      const errRes = yield* post({ threadId: primaryId });
      expect(errRes.status).toBe(500);
      expect(yield* Effect.promise(() => errRes.json())).toMatchObject({ ok: false });
    }),
);

it.effect(
  "POST /api/t4/session-boxes/reap treats non-blocking user cards as idle while blocking live work",
  () =>
    Effect.gen(function* () {
      const now = DateTime.makeUnsafe("2026-12-29T12:00:00.000Z");
      const baseShell = (
        id: string,
        overrides: Partial<OrchestrationV2ThreadShell> = {},
      ): OrchestrationV2ThreadShell => ({
        ...liveThreadShell(ThreadId.make(id), { activeRunId: null }),
        status: "completed",
        ...overrides,
      });

      const shells = new Map<string, OrchestrationV2ThreadShell>([
        [
          "thread:reap-msg-card",
          baseShell("thread:reap-msg-card", {
            pendingRuntimeRequest: {
              id: RuntimeRequestId.make("req-msg"),
              kind: "user_input",
              createdAt: now,
              blocking: false,
            },
          }),
        ],
        [
          "thread:reap-user-only",
          baseShell("thread:reap-user-only", {
            pendingRuntimeRequest: {
              id: RuntimeRequestId.make("req-secret"),
              kind: "user_input",
              createdAt: now,
              blocking: true,
              userOnly: true,
            },
          }),
        ],
        [
          "thread:reap-blocking",
          baseShell("thread:reap-blocking", {
            pendingRuntimeRequest: {
              id: RuntimeRequestId.make("req-blocking"),
              kind: "command",
              createdAt: now,
              blocking: true,
            },
          }),
        ],
        [
          "thread:reap-running",
          baseShell("thread:reap-running", {
            activeRunId: RunId.make("run-active"),
            status: "running",
          }),
        ],
        [
          "thread:reap-bg-task",
          baseShell("thread:reap-bg-task", {
            pendingBackgroundTasks: [
              { kind: "background_task", taskId: "bg-1", command: "pnpm test" },
            ],
          }),
        ],
        [
          "thread:reap-subagent",
          baseShell("thread:reap-subagent", {
            runningSubagentCount: 2,
          }),
        ],
        [
          "thread:reap-deleted",
          baseShell("thread:reap-deleted", {
            deletedAt: now,
            activeRunId: RunId.make("run-deleted"),
            status: "running",
          }),
        ],
      ]);

      let capturedChecker: ((threadId: string) => Effect.Effect<boolean>) | undefined;
      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));

      const services = yield* Layer.build(
        Layer.mergeAll(
          NodeServices.layer,
          Layer.mock(EnvironmentAuth)({
            authenticateHttpRequest: () =>
              Effect.succeed({
                sessionId: AuthSessionId.make("dashboard"),
                subject: "dashboard",
                method: "bearer-access-token",
                scopes: [AuthOrchestrationOperateScope],
              }),
          }),
          Layer.mock(ThreadManagementService)({
            getThreadShell: (tid) => Effect.succeed(shells.get(tid) ?? null),
          }),
          Layer.mock(T4SessionBoxManager.T4SessionBoxManager)({
            getConfig: () =>
              ({}) as ReturnType<T4SessionBoxManager.T4SessionBoxManager["Service"]["getConfig"]>,
            isProjectOptedIn: () => true,
            targetForRunningBox: () => null,
            setThreadActivityChecker: () => {},
            setIdleAgentCloser: () => undefined,
            setConversationReader: () => undefined,
            setSetupCommandReader: () => undefined,
            spawnNodeChildProcess: (() => {
              throw new Error("unused");
            }) as T4SessionBoxManager.T4SessionBoxManager["Service"]["spawnNodeChildProcess"],
            reap: (opts) =>
              Effect.sync(() => {
                capturedChecker = opts?.isThreadActive;
                return {
                  ok: true as const,
                  stopped: [],
                  hibernated: [],
                  terminated: [],
                  prunedSnapshots: 0,
                  skipped: [],
                };
              }),
          }),
        ),
      );

      const res = yield* Effect.promise(() =>
        handler(
          new Request("http://t4.local/api/t4/session-boxes/reap", {
            method: "POST",
            headers: { authorization: "Bearer operate" },
          }),
          Context.makeUnsafe(services.mapUnsafe),
        ),
      );
      expect(res.status).toBe(200);
      expect(capturedChecker).toBeDefined();

      expect(yield* capturedChecker!("thread:reap-msg-card")).toBe(false);
      expect(yield* capturedChecker!("thread:reap-user-only")).toBe(false);
      expect(yield* capturedChecker!("thread:reap-deleted")).toBe(false);
      expect(yield* capturedChecker!("thread:reap-missing")).toBe(false);
      expect(yield* capturedChecker!("thread:reap-blocking")).toBe(true);
      expect(yield* capturedChecker!("thread:reap-running")).toBe(true);
      expect(yield* capturedChecker!("thread:reap-bg-task")).toBe(true);
      expect(yield* capturedChecker!("thread:reap-subagent")).toBe(true);
    }),
);

it.effect(
  "POST /api/t4/internal/box-event detaches spot_reclaim and idle_poweroff with 202 Accepted while keeping heartbeat synchronous 200 (AI-802)",
  () =>
    Effect.gen(function* () {
      const enqueued: Array<T4SessionBoxManager.BoxEventInput> = [];
      const recorded: Array<T4SessionBoxManager.BoxEventInput> = [];
      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));

      const services = yield* Layer.build(
        Layer.mergeAll(
          NodeServices.layer,
          Layer.mock(EnvironmentAuth)({
            authenticateHttpRequest: () =>
              Effect.succeed({
                sessionId: AuthSessionId.make("box-agent"),
                subject: "box-agent",
                method: "bearer-access-token",
                scopes: [AuthOrchestrationOperateScope],
              }),
          }),
          Layer.mock(T4SessionBoxManager.T4SessionBoxManager)({
            getConfig: () =>
              ({}) as ReturnType<T4SessionBoxManager.T4SessionBoxManager["Service"]["getConfig"]>,
            isProjectOptedIn: () => true,
            targetForRunningBox: () => null,
            setThreadActivityChecker: () => {},
            setIdleAgentCloser: () => undefined,
            setConversationReader: () => undefined,
            setSetupCommandReader: () => undefined,
            spawnNodeChildProcess: (() => {
              throw new Error("unused");
            }) as T4SessionBoxManager.T4SessionBoxManager["Service"]["spawnNodeChildProcess"],
            enqueueBoxEvent: (input) =>
              Effect.sync(() => {
                enqueued.push(input);
                return { ok: true as const, accepted: true as const };
              }),
            recordBoxEvent: (input) =>
              Effect.sync(() => {
                recorded.push(input);
                return { ok: true as const, box: null };
              }),
          }),
        ),
      );

      const postEvent = (body: unknown) =>
        Effect.promise(() =>
          handler(
            new Request("http://t4.local/api/t4/internal/box-event", {
              method: "POST",
              headers: {
                authorization: "Bearer operate",
                "content-type": "application/json",
              },
              body: JSON.stringify(body),
            }),
            Context.makeUnsafe(services.mapUnsafe),
          ),
        );

      const spotRes = yield* postEvent({
        boxId: "box-spot-1",
        event: "spot_reclaim",
        detail: {
          emergencyFlushIncomplete: true,
          emergencyFlushTimedOut: true,
          action: "stop",
          time: "2026-12-30T18:00:00Z",
        },
      });
      expect(spotRes.status).toBe(202);
      expect(yield* Effect.promise(() => spotRes.json())).toEqual({ ok: true, accepted: true });

      const idleRes = yield* postEvent({
        boxId: "box-idle-1",
        event: "idle_poweroff",
        detail: { idleMs: 600_000 },
      });
      expect(idleRes.status).toBe(202);
      expect(yield* Effect.promise(() => idleRes.json())).toEqual({ ok: true, accepted: true });

      const hbRes = yield* postEvent({
        boxId: "box-hb-1",
        event: "heartbeat",
      });
      expect(hbRes.status).toBe(200);
      expect(yield* Effect.promise(() => hbRes.json())).toEqual({ ok: true, box: null });

      const badRes = yield* postEvent({ boxId: "", event: "unknown" });
      expect(badRes.status).toBe(400);

      expect(enqueued).toEqual([
        {
          boxId: "box-spot-1",
          event: "spot_reclaim",
          detail:
            '{"emergencyFlushIncomplete":true,"emergencyFlushTimedOut":true,"action":"stop","time":"2026-12-30T18:00:00Z"}',
        },
        {
          boxId: "box-idle-1",
          event: "idle_poweroff",
          detail: '{"idleMs":600000}',
        },
      ]);
      expect(recorded).toEqual([{ boxId: "box-hb-1", event: "heartbeat" }]);
    }),
);

it.effect(
  "GET /api/t4/pending uses pendingRuntimeRequestOnly and metaByPrefix without extra RM snapshot calls when no alert exists (AI-770)",
  () =>
    Effect.gen(function* () {
      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));

      const snapshotCalls: Array<unknown> = [];
      const rmAlertsMeta = new Map<string, string>();
      const rmShell: OrchestrationV2ThreadShell = {
        ...liveThreadShell(ThreadId.make("t4-rm-alert")),
        projectId: ProjectId.make("proj-1"),
        title: "Release manager — usa-rs",
        status: "failed",
        activeRunId: null,
        lastErrorClass: "usage_limit",
        pendingRuntimeRequest: null,
      };
      const ownerShell: OrchestrationV2ThreadShell = {
        ...liveThreadShell(ThreadId.make("t4-owner-1")),
        projectId: ProjectId.make("proj-1"),
        title: "USA-770 Fix",
      };

      const world = {
        threads: [rmShell, ownerShell],
        byId: new Map([
          [rmShell.id, rmShell],
          [ownerShell.id, ownerShell],
        ]),
        releaseManagers: new Set([rmShell.id]),
        open: [],
        live: [
          {
            id: "h-1",
            kind: "handoff",
            fromThreadId: ownerShell.id,
            fromTitle: ownerShell.title,
            toThreadId: rmShell.id,
            projectId: "proj-1",
            summary: "PR #999",
            createdAt: "2026-12-28T00:00:00.000Z",
            updatedAt: "2026-12-28T00:00:00.000Z",
            settledAt: null,
          },
        ],
      };

      const services = yield* Layer.build(
        Layer.mergeAll(
          Layer.mock(EnvironmentAuth)({
            authenticateHttpRequest: () =>
              Effect.succeed({
                sessionId: AuthSessionId.make("dashboard"),
                subject: "dashboard",
                method: "bearer-access-token",
                scopes: [AuthOrchestrationReadScope],
              }),
          }),
          Layer.mock(ThreadManagementService)({
            getShellSnapshot: (options) =>
              Effect.sync(() => {
                snapshotCalls.push(options);
                const threads =
                  options?.threadIds !== undefined
                    ? [rmShell].filter((t) => options.threadIds!.includes(t.id))
                    : [];
                return { schemaVersion: 1, snapshotSequence: 1, threads, archivedThreads: [] };
              }),
          }),
          Layer.mock(T4Store.T4Store)({
            metaByPrefix: (prefix) =>
              Effect.sync(
                () => new Map([...rmAlertsMeta.entries()].filter(([k]) => k.startsWith(prefix))),
              ),
            metaValues: (keys) =>
              Effect.sync(
                () =>
                  new Map(
                    keys.flatMap((k) =>
                      rmAlertsMeta.has(k) ? [[k, rmAlertsMeta.get(k)!] as const] : [],
                    ),
                  ),
              ),
            releaseManagers: () => Effect.succeed(new Map([["proj-1", rmShell.id]])),
            releaseQueue: () =>
              Effect.succeed([
                {
                  projectId: "proj-1",
                  pr: 999,
                  state: "queued",
                  title: "PR #999",
                  ownerThreadId: ownerShell.id,
                  ownerTitle: ownerShell.title,
                  queuedAt: "2026-12-28T00:00:00.000Z",
                  updatedAt: "2026-12-28T00:00:00.000Z",
                } as never,
              ]),
          }),
          Layer.mock(T4Ledger.T4Ledger)({
            world: () => Effect.succeed(world as never),
            worldForOpenHandoffs: () => Effect.succeed(world as never),
            isReleaseManager: (_w, t) => t.id === rmShell.id,
            facts: () => ({ isReleaseManager: false, owes: 0, owedBy: 0 }),
          }),
        ),
      );
      const getPending = () =>
        Effect.promise(async () => {
          const res = await handler(
            new Request("http://t4.local/api/t4/pending", {
              headers: { authorization: "Bearer fixture" },
            }),
            Context.makeUnsafe(services.mapUnsafe),
          );
          return (await res.json()) as { pending: ReadonlyArray<Record<string, unknown>> };
        });

      // 1. No rm-alert meta: exactly 1 getShellSnapshot call with pendingRuntimeRequestOnly: true.
      expect((yield* getPending()).pending).toEqual([]);
      expect(snapshotCalls).toEqual([{ location: "active", pendingRuntimeRequestOnly: true }]);

      // 2. Active rm-alert meta: targeted second getShellSnapshot fetches only the alerted RM threadId.
      snapshotCalls.length = 0;
      rmAlertsMeta.set(
        `rm-alert:${rmShell.id}`,
        JSON.stringify({
          blockedSince: Date.parse("2026-12-28T00:00:00.000Z"),
          requestId: `t4:rm-blocked:${rmShell.id}:1`,
          openedAt: Date.parse("2026-12-28T00:15:00.000Z"),
          providerInstanceId: "codex",
          model: "gpt-6.2-sol",
          reason: "usage_limit",
          resetAt: null,
          errorSnippet: "limit",
          acknowledgedAt: null,
          ackUntil: null,
          lastSubmissionId: null,
        }),
      );
      const withAlert = yield* getPending();
      expect(withAlert.pending).toHaveLength(1);
      expect(withAlert.pending[0]?.requestId).toBe(`t4:rm-blocked:${rmShell.id}:1`);
      expect(snapshotCalls).toEqual([
        { location: "active", pendingRuntimeRequestOnly: true },
        { location: "active", threadIds: [rmShell.id] },
      ]);
    }),
);

it.effect(
  "GET /api/t4/archived pre-selects at most 500 newest archived threadIds via SqlClient before building shells (AI-770)",
  () =>
    Effect.gen(function* () {
      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));

      const sql = yield* SqlClient.SqlClient;
      yield* sql`CREATE TABLE orchestration_v2_projection_threads (
        thread_id TEXT PRIMARY KEY,
        updated_at TEXT NOT NULL,
        archived_at TEXT,
        deleted_at TEXT,
        payload_json TEXT NOT NULL
      )`;

      const baseMs = Date.parse("2026-12-01T00:00:00.000Z");
      const shells = new Map<string, OrchestrationV2ThreadShell>();
      // Seed 510 archived normal threads + 15 newer archived subagents + 2 deleted threads.
      for (let i = 0; i < 510; i += 1) {
        const id = ThreadId.make(`arch-${String(i).padStart(3, "0")}`);
        const at = DateTime.formatIso(DateTime.makeUnsafe(baseMs + i * 1_000));
        shells.set(id, {
          ...liveThreadShell(id),
          title: `Archived ${i}`,
          archivedAt: DateTime.makeUnsafe(baseMs + i * 1_000),
          updatedAt: DateTime.makeUnsafe(baseMs + i * 1_000),
        });
        yield* sql`INSERT INTO orchestration_v2_projection_threads VALUES (${id}, ${at}, ${at}, NULL, ${JSON.stringify({ lineage: { relationshipToParent: null } })})`;
      }
      for (let i = 0; i < 15; i += 1) {
        const id = ThreadId.make(`sub-${String(i).padStart(2, "0")}`);
        const at = DateTime.formatIso(DateTime.makeUnsafe(baseMs + (600 + i) * 1_000));
        shells.set(id, {
          ...liveThreadShell(id),
          title: `Sub ${i}`,
          archivedAt: DateTime.makeUnsafe(baseMs + (600 + i) * 1_000),
          updatedAt: DateTime.makeUnsafe(baseMs + (600 + i) * 1_000),
          lineage: {
            rootThreadId: ThreadId.make("arch-509"),
            parentThreadId: ThreadId.make("arch-509"),
            relationshipToParent: "subagent",
          },
        });
        yield* sql`INSERT INTO orchestration_v2_projection_threads VALUES (${id}, ${at}, ${at}, NULL, ${JSON.stringify({ lineage: { relationshipToParent: "subagent" } })})`;
      }
      yield* sql`INSERT INTO orchestration_v2_projection_threads VALUES ('del-1', '2026-12-30T00:00:00.000Z', '2026-12-30T00:00:00.000Z', '2026-12-30T00:00:00.000Z', '{}')`;

      const snapshotCalls: Array<{ location?: string; threadIds?: ReadonlyArray<ThreadId> }> = [];
      const services = yield* Layer.build(
        Layer.mergeAll(
          Layer.succeed(SqlClient.SqlClient, sql),
          Layer.mock(EnvironmentAuth)({
            authenticateHttpRequest: () =>
              Effect.succeed({
                sessionId: AuthSessionId.make("dashboard"),
                subject: "dashboard",
                method: "bearer-access-token",
                scopes: [AuthOrchestrationReadScope],
              }),
          }),
          Layer.mock(ThreadManagementService)({
            getShellSnapshot: (options) =>
              Effect.sync(() => {
                snapshotCalls.push(options ?? {});
                const wanted = options?.threadIds ?? [];
                return {
                  schemaVersion: 1,
                  snapshotSequence: 1,
                  threads: [],
                  archivedThreads: wanted.flatMap((id) => {
                    const s = shells.get(id);
                    return s === undefined ? [] : [s];
                  }),
                };
              }),
          }),
        ),
      );
      const get = (path: string) =>
        Effect.promise(async () => {
          const res = await handler(
            new Request(`http://t4.local${path}`, {
              headers: { authorization: "Bearer fixture" },
            }),
            Context.makeUnsafe(services.mapUnsafe),
          );
          return (await res.json()) as { threads: ReadonlyArray<{ id: string }> };
        });

      const withoutSubs = yield* get("/api/t4/archived");
      expect(snapshotCalls).toHaveLength(1);
      expect(snapshotCalls[0]?.location).toBe("archive");
      expect(snapshotCalls[0]?.threadIds).toHaveLength(500);
      expect(withoutSubs.threads).toHaveLength(500);
      expect(withoutSubs.threads[0]?.id).toBe("arch-509");
      expect(withoutSubs.threads[499]?.id).toBe("arch-010");

      const withSubs = yield* get("/api/t4/archived?includeSubagents=1");
      expect(snapshotCalls).toHaveLength(2);
      expect(snapshotCalls[1]?.threadIds).toHaveLength(500);
      expect(withSubs.threads).toHaveLength(500);
      expect(withSubs.threads[0]?.id).toBe("sub-14");
      expect(withSubs.threads[15]?.id).toBe("arch-509");
    }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
);

it.effect(
  "GET /api/t4/threads/:id/context scopes ledger.world to active unsettled non-subagent project threads (AI-770)",
  () =>
    Effect.gen(function* () {
      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));

      const projectId = ProjectId.make("proj-ctx");
      const threadId = ThreadId.make("t4-ctx-target");
      const targetShell: OrchestrationV2ThreadShell = {
        ...liveThreadShell(threadId),
        projectId,
        title: "USA-770 Performance audit",
      };
      const worldCalls: Array<unknown> = [];

      const services = yield* Layer.build(
        Layer.mergeAll(
          SqlitePersistence.layerMemory,
          Layer.mock(EnvironmentAuth)({
            authenticateHttpRequest: () =>
              Effect.succeed({
                sessionId: AuthSessionId.make("dashboard"),
                subject: "dashboard",
                method: "bearer-access-token",
                scopes: [AuthOrchestrationReadScope],
              }),
          }),
          Layer.mock(ThreadManagementService)({
            getThreadShell: (id) => Effect.succeed(id === threadId ? targetShell : null),
            getProjectThreadRecords: () =>
              Effect.succeed({ messages: [], runtimeRequests: [], turnItems: [] } as never),
          }),
          Layer.mock(T4Store.T4Store)({
            spawnParents: () => Effect.succeed(new Map()),
            issueLinks: () => Effect.succeed([]),
          }),
          Layer.mock(T4Ledger.T4Ledger)({
            world: (arg) =>
              Effect.sync(() => {
                worldCalls.push(arg);
                return {
                  threads: [targetShell],
                  byId: new Map([[targetShell.id, targetShell]]),
                  releaseManagers: new Set<string>(),
                  standingRoles: new Map(),
                  open: [],
                  live: [],
                };
              }),
            isReleaseManager: () => false,
            facts: () => ({ isReleaseManager: false, owes: 0, owedBy: 0 }),
          }),
        ),
      );

      const res = yield* Effect.promise(() =>
        handler(
          new Request(`http://t4.local/api/t4/threads/${threadId}/context`, {
            headers: { authorization: "Bearer fixture" },
          }),
          Context.makeUnsafe(services.mapUnsafe),
        ),
      );
      expect(res.status).toBe(200);
      const body = (yield* Effect.promise(() => res.json())) as {
        readonly issues?: ReadonlyArray<string>;
      };
      expect(body.issues).toEqual([]);
      expect(worldCalls).toEqual([
        {
          location: "active",
          projectId,
          unsettledOnly: true,
          excludeSubagents: true,
        },
      ]);
    }),
);

it.effect(
  "GET /api/t4/threads/:id/context returns linked issues from t4_issue_links (AI-805)",
  () =>
    Effect.gen(function* () {
      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));

      const projectId = ProjectId.make("proj-ctx-issues");
      const threadId = ThreadId.make("t4-ctx-issues-target");
      const otherThreadId = ThreadId.make("t4-ctx-issues-other");
      const targetShell: OrchestrationV2ThreadShell = {
        ...liveThreadShell(threadId),
        projectId,
        title: "Session box review durability",
      };

      const services = yield* Layer.build(
        Layer.mergeAll(
          SqlitePersistence.layerMemory,
          T4Store.layer.pipe(
            Layer.provide(T4Sql.layerMemory),
            Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
          ),
          Layer.mock(EnvironmentAuth)({
            authenticateHttpRequest: () =>
              Effect.succeed({
                sessionId: AuthSessionId.make("dashboard"),
                subject: "dashboard",
                method: "bearer-access-token",
                scopes: [AuthOrchestrationReadScope],
              }),
          }),
          Layer.mock(ThreadManagementService)({
            getThreadShell: (id) => Effect.succeed(id === threadId ? targetShell : null),
            getProjectThreadRecords: () =>
              Effect.succeed({ messages: [], runtimeRequests: [], turnItems: [] } as never),
          }),
          Layer.mock(T4Ledger.T4Ledger)({
            world: () =>
              Effect.succeed({
                threads: [targetShell],
                byId: new Map([[targetShell.id, targetShell]]),
                releaseManagers: new Set<string>(),
                standingRoles: new Map(),
                open: [],
                live: [],
              }),
            isReleaseManager: () => false,
            facts: () => ({ isReleaseManager: false, owes: 0, owedBy: 0 }),
          }),
        ),
      );

      const store = Context.get(services, T4Store.T4Store);
      yield* store.linkIssue({
        threadId,
        provider: "linear",
        identifier: "USA-6166",
        url: null,
        title: "First linked issue",
        linkedAt: "2026-12-30T10:00:00.000Z",
      });
      yield* store.linkIssue({
        threadId,
        provider: "linear",
        identifier: "AI-805",
        url: null,
        title: "Second linked issue",
        linkedAt: "2026-12-30T10:05:00.000Z",
      });
      yield* store.linkIssue({
        threadId: otherThreadId,
        provider: "linear",
        identifier: "USA-9999",
        url: null,
        title: "Other thread issue",
        linkedAt: "2026-12-30T10:01:00.000Z",
      });

      const res = yield* Effect.promise(() =>
        handler(
          new Request(`http://t4.local/api/t4/threads/${threadId}/context`, {
            headers: { authorization: "Bearer fixture" },
          }),
          Context.makeUnsafe(services.mapUnsafe),
        ),
      );
      expect(res.status).toBe(200);
      const body = (yield* Effect.promise(() => res.json())) as {
        readonly threadId: string;
        readonly title: string;
        readonly issues: ReadonlyArray<string>;
      };
      expect(body.threadId).toBe(threadId);
      expect(body.title).toBe("Session box review durability");
      expect(body.issues).toEqual(["USA-6166", "AI-805"]);
    }),
);

it.effect(
  "GET /api/t4/threads/:id/context returns the launch message and the project's other sessions on the issue (AI-906)",
  () =>
    Effect.gen(function* () {
      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));

      const projectId = ProjectId.make("proj-same-issue");
      const shell = (id: string): OrchestrationV2ThreadShell => ({
        ...liveThreadShell(ThreadId.make(id)),
        projectId,
        title: `Session ${id}`,
      });
      const shells = new Map(["mine", "unlinked", "alone"].map((id) => [id, shell(id)]));
      // What T3 still has: `gone` is deleted. Only `mine` is in the ledger's open world below.
      const known: Record<string, { title: string; projectId: ProjectId }> = {
        settled: { title: "Session settled", projectId },
        both: { title: "Session both", projectId },
        elsewhere: { title: "Session elsewhere", projectId: ProjectId.make("proj-other") },
        mine: { title: "Session mine", projectId },
      };

      const services = yield* Layer.build(
        Layer.mergeAll(
          SqlitePersistence.layerMemory,
          T4Store.layer.pipe(
            Layer.provide(T4Sql.layerMemory),
            Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
          ),
          Layer.mock(EnvironmentAuth)({
            authenticateHttpRequest: () =>
              Effect.succeed({
                sessionId: AuthSessionId.make("dashboard"),
                subject: "dashboard",
                method: "bearer-access-token",
                scopes: [AuthOrchestrationReadScope],
              }),
          }),
          Layer.mock(ThreadManagementService)({
            getThreadShell: (id) => Effect.succeed(shells.get(id) ?? null),
            getThreadLinkMetadata: (ids) =>
              Effect.succeed(
                Object.fromEntries(ids.flatMap((id) => (known[id] ? [[id, known[id]]] : []))),
              ),
          }),
          Layer.mock(T4Ledger.T4Ledger)({
            world: () =>
              Effect.succeed({
                threads: [shell("mine")],
                byId: new Map([["mine", shell("mine")]]),
                releaseManagers: new Set<string>(),
                standingRoles: new Map(),
                open: [],
                live: [],
              }),
            isReleaseManager: () => false,
            facts: () => ({ isReleaseManager: false, owes: 0, owedBy: 0 }),
          }),
        ),
      );

      const sql = Context.get(services, SqlClient.SqlClient);
      const startedAt = "2026-12-30T09:00:00.000Z";
      yield* sql`INSERT INTO orchestration_v2_projection_turn_items
        (turn_item_id, thread_id, type, status, ordinal, updated_at, payload_json) VALUES
        ('launch-item', 'mine', 'user_message', 'completed', 0, ${startedAt}, ${JSON.stringify({
          id: "launch-item",
          threadId: "mine",
          runId: null,
          nodeId: null,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 0,
          status: "completed",
          title: null,
          driver: null,
          startedAt,
          completedAt: startedAt,
          updatedAt: startedAt,
          type: "user_message",
          messageId: "launch-message",
          inputIntent: "turn_start",
          text: "Build the search box.",
          createdBy: "agent",
          creationSource: "mcp",
          attachments: [],
        })})`;

      const store = Context.get(services, T4Store.T4Store);
      const links = [
        ["mine", "USA-1"],
        ["both", "USA-1"],
        ["settled", "USA-1"],
        ["elsewhere", "USA-1"],
        ["gone", "USA-1"],
        ["mine", "USA-2"],
        ["both", "USA-2"],
        ["alone", "USA-3"],
      ] as const;
      for (const [index, [threadId, identifier]] of links.entries()) {
        yield* store.linkIssue({
          threadId,
          provider: "linear",
          identifier,
          url: null,
          title: null,
          linkedAt: `2026-12-30T10:0${index}:00.000Z`,
        });
      }

      const read = (path: string) =>
        Effect.promise(async () => {
          const res = await handler(
            new Request(`http://t4.local/api/t4/threads/${path}`, {
              headers: { authorization: "Bearer fixture" },
            }),
            Context.makeUnsafe(services.mapUnsafe),
          );
          expect(res.status).toBe(200);
          return (await res.json()) as {
            readonly issues: ReadonlyArray<string>;
            readonly launch: unknown;
            readonly sameIssue: ReadonlyArray<{ readonly threadId: string }>;
          };
        });

      const mine = yield* read("mine/context");
      expect(mine.launch).toEqual({ at: startedAt, by: "agent", text: "Build the search box." });
      expect(mine.sameIssue).toEqual([
        { threadId: "both", title: "Session both", issues: ["USA-2", "USA-1"] },
        { threadId: "settled", title: "Session settled", issues: ["USA-1"] },
      ]);

      expect((yield* read("alone/context")).sameIssue).toEqual([]);

      const unlinked = yield* read("unlinked/context");
      expect(unlinked).toMatchObject({ launch: null, sameIssue: [] });
      const asked = yield* read("unlinked/context?issue=usa-1");
      expect(asked.issues).toEqual([]);
      expect(asked.sameIssue.map(({ threadId }) => threadId)).toEqual(["settled", "both", "mine"]);

      for (let index = 0; index < 25; index++) {
        known[`many-${index}`] = { title: `Session ${index}`, projectId };
        yield* store.linkIssue({
          threadId: `many-${index}`,
          provider: "linear",
          identifier: "USA-3",
          url: null,
          title: null,
          linkedAt: `2026-12-30T11:${index + 10}:00.000Z`,
        });
      }
      const many = (yield* read("alone/context")).sameIssue;
      expect(many).toHaveLength(20);
      expect(many[0]?.threadId).toBe("many-24");
    }),
);

it.effect(
  "POST /api/t4/internal/devbox-job and GET /api/t4/internal/devbox-job/:jobId/fetch enforce operate auth, validate payloads, strip spoofed fields, and stream archive headers (AI-766)",
  () =>
    Effect.gen(function* () {
      let lastJobInput: T4SessionBoxManager.DevboxJobInput | null = null;
      let nextJobResult: T4SessionBoxManager.DevboxJobHttpResult = {
        status: 200,
        body: { ok: true, state: "queued", activeJobs: 6, maxJobs: 6 },
      };
      let lastFetchInput: { readonly boxId: string; readonly jobId: string } | null = null;
      let nextFetchResult: T4SessionBoxManager.DevboxJobFetchResult = {
        ok: true,
        format: "zstd",
        size: 11,
        stream: Stream.fromIterable([new TextEncoder().encode("archive-bin")]),
      };

      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));

      const services = yield* Layer.build(
        Layer.mergeAll(
          NodeServices.layer,
          Layer.mock(EnvironmentAuth)({
            authenticateHttpRequest: (request) => {
              const auth = request.headers.authorization;
              if (auth === "Bearer operate") {
                return Effect.succeed({
                  sessionId: AuthSessionId.make("box-agent"),
                  subject: "box-agent",
                  method: "bearer-access-token",
                  scopes: [AuthOrchestrationOperateScope],
                });
              }
              if (auth === "Bearer readonly") {
                return Effect.succeed({
                  sessionId: AuthSessionId.make("reader"),
                  subject: "reader",
                  method: "bearer-access-token",
                  scopes: [AuthOrchestrationReadScope],
                });
              }
              return Effect.fail({ _tag: "Unauthorized" } as never);
            },
          }),
          Layer.mock(T4SessionBoxManager.T4SessionBoxManager)({
            getConfig: () =>
              ({}) as ReturnType<T4SessionBoxManager.T4SessionBoxManager["Service"]["getConfig"]>,
            isProjectOptedIn: () => true,
            targetForRunningBox: () => null,
            setThreadActivityChecker: () => {},
            setIdleAgentCloser: () => undefined,
            setConversationReader: () => undefined,
            setSetupCommandReader: () => undefined,
            spawnNodeChildProcess: (() => {
              throw new Error("unused");
            }) as T4SessionBoxManager.T4SessionBoxManager["Service"]["spawnNodeChildProcess"],
            handleDevboxJob: (input) => {
              lastJobInput = input;
              return Effect.succeed(nextJobResult);
            },
            openDevboxJobFetch: (input) => {
              lastFetchInput = input;
              return Effect.succeed(nextFetchResult);
            },
          }),
        ),
      );

      const send = (req: Request) =>
        Effect.promise(() => handler(req, Context.makeUnsafe(services.mapUnsafe)));

      // Auth checks: 401 without token, 403 with read-only scope.
      expect(
        (yield* send(
          new Request("http://t4.local/api/t4/internal/devbox-job", {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ boxId: "box-1", action: "list" }),
          }),
        )).status,
      ).toBe(401);
      expect(
        (yield* send(
          new Request("http://t4.local/api/t4/internal/devbox-job", {
            method: "POST",
            headers: {
              authorization: "Bearer readonly",
              "content-type": "application/json",
            },
            body: JSON.stringify({ boxId: "box-1", action: "list" }),
          }),
        )).status,
      ).toBe(403);
      expect(
        (yield* send(
          new Request("http://t4.local/api/t4/internal/devbox-job/abcdef012345/fetch?boxId=box-1", {
            headers: { authorization: "Bearer readonly" },
          }),
        )).status,
      ).toBe(403);

      // Invalid action returns 400 before calling manager.
      expect(
        (yield* send(
          new Request("http://t4.local/api/t4/internal/devbox-job", {
            method: "POST",
            headers: {
              authorization: "Bearer operate",
              "content-type": "application/json",
            },
            body: JSON.stringify({ boxId: "box-1", action: "shell" }),
          }),
        )).status,
      ).toBe(400);
      expect(lastJobInput).toBeNull();

      // Valid POST strips spoofed fields, tolerates null optionals, and returns service status + JSON.
      const okPost = yield* send(
        new Request("http://t4.local/api/t4/internal/devbox-job", {
          method: "POST",
          headers: {
            authorization: "Bearer operate",
            "content-type": "application/json",
          },
          body: JSON.stringify({
            boxId: "box-1",
            action: "start",
            sshPublicKey:
              "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl",
            cpus: 16,
            cwd: null,
            threadId: "spoofed-thread",
            worktree: "/etc",
            repo: "evil",
            client: "other",
          }),
        }),
      );
      expect(okPost.status).toBe(200);
      expect(yield* Effect.promise(() => okPost.json())).toEqual({
        ok: true,
        state: "queued",
        activeJobs: 6,
        maxJobs: 6,
      });
      expect(lastJobInput).toEqual({
        boxId: "box-1",
        action: "start",
        sshPublicKey:
          "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIOMqqnkVzrm0SdG6UOoqKLsabgH5C9okWi0dh2l9GKJl",
        cpus: 16,
      });

      nextJobResult = { status: 404, body: { ok: false, error: "session box not found" } };
      const notFoundPost = yield* send(
        new Request("http://t4.local/api/t4/internal/devbox-job", {
          method: "POST",
          headers: {
            authorization: "Bearer operate",
            "content-type": "application/json",
          },
          body: JSON.stringify({ boxId: "box-missing", action: "list" }),
        }),
      );
      expect(notFoundPost.status).toBe(404);

      // GET fetch streams bytes + headers cleanly and maps error statuses.
      const fetchOk = yield* send(
        new Request("http://t4.local/api/t4/internal/devbox-job/abcdef012345/fetch?boxId=box-1", {
          headers: { authorization: "Bearer operate" },
        }),
      );
      expect(fetchOk.status).toBe(200);
      expect(fetchOk.headers.get("content-type")).toBe("application/octet-stream");
      expect(fetchOk.headers.get("content-length")).toBe("11");
      expect(fetchOk.headers.get("x-job-archive-format")).toBe("zstd");
      expect(yield* Effect.promise(() => fetchOk.text())).toBe("archive-bin");
      expect(lastFetchInput).toEqual({ boxId: "box-1", jobId: "abcdef012345" });

      nextFetchResult = { ok: false, status: 403, error: "forbidden" };
      const fetchDenied = yield* send(
        new Request("http://t4.local/api/t4/internal/devbox-job/abcdef012345/fetch?boxId=box-2", {
          headers: { authorization: "Bearer operate" },
        }),
      );
      expect(fetchDenied.status).toBe(403);
    }),
);

it.effect.each([
  { when: "Session Boxes are set up", opened: [{ host: "127.0.0.1", port: 3774 }] },
  { when: "another port is set", env: "4774", opened: [{ host: "127.0.0.1", port: 4774 }] },
  { when: "the port is 0", env: "0", opened: [] },
  { when: "no Session Boxes are set up", enabled: false, opened: [] },
  { when: "T3 takes its own network only", privateNetworkOnly: true, opened: [] },
])(
  "the port for the files of boxes when $when (AI-923)",
  ({ env, enabled = true, privateNetworkOnly = false, opened }) =>
    Effect.gen(function* () {
      yield* Effect.acquireRelease(
        Effect.sync(() => vi.stubEnv("T4_BOX_FILES_PORT", env)),
        () => Effect.sync(() => vi.unstubAllEnvs()),
      );
      const asked: Array<{ readonly host: string | undefined; readonly port: number }> = [];
      const config = Context.get(
        yield* Layer.build(ServerConfig.layerTest(process.cwd(), { prefix: "t4-box-files-port-" })),
        ServerConfig.ServerConfig,
      );
      yield* Layer.build(
        T4Http.layerBoxFilesPort.pipe(
          Layer.provide([
            Layer.mock(T4SessionBoxManager.T4SessionBoxManager)({
              getConfig: () => ({ ...loadSessionBoxConfig({}), enabled }),
              isProjectOptedIn: vi.fn(),
              targetForRunningBox: vi.fn(),
              setThreadActivityChecker: vi.fn(),
              setIdleAgentCloser: vi.fn(),
              setConversationReader: vi.fn(),
              setSetupCommandReader: vi.fn(),
              spawnNodeChildProcess: vi.fn(),
              openBoxFilesPort: ({ host, port }) =>
                Effect.sync(() => {
                  asked.push({ host, port });
                  return port;
                }),
            }),
            Layer.succeed(ServerConfig.ServerConfig, { ...config, privateNetworkOnly }),
            Layer.mock(EnvironmentAuth)({}),
            NodeHttpServer.layerTest,
          ]),
        ),
      );
      expect(asked).toEqual(opened);
    }).pipe(Effect.provide(NodeServices.layer)),
);
