// @effect-diagnostics nodeBuiltinImport:off -- tests write temporary account state files.
// @effect-diagnostics processEnvInEffect:off -- tests configure T4_*_ACCOUNTS env vars.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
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
  ProviderSessionId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2ServerCommand,
  type OrchestrationV2ThreadShell,
  type Project as ProjectRecord,
} from "@t3tools/contracts";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import { Tool } from "effect/ai";
import * as HttpRouter from "effect/http/HttpRouter";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";

import { EnvironmentAuth } from "../auth/EnvironmentAuth.ts";
import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import { McpSessionRegistry } from "../mcp/McpSessionRegistry.ts";
import {
  idleThreadProjection,
  liveThreadShell,
  liveThreadsLayer,
} from "../mcp/McpToolAccess.testkit.ts";
import { ToolSearchToolkit } from "../mcp/toolkits/toolSearch/tools.ts";
import { CodexProviderCapabilitiesV2 } from "../orchestration-v2/Adapters/CodexAdapterV2.ts";
import * as EventSink from "../orchestration-v2/EventSink.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as Registry from "../orchestration-v2/ProviderAdapterRegistry.ts";
import * as Harness from "../orchestration-v2/testkit/ProviderReplayHarness.ts";
import * as ThreadLaunch from "../orchestration-v2/ThreadLaunchService.ts";
import { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";
import * as Receipts from "../persistence/OrchestrationCommandReceipts.ts";
import * as Sqlite from "../persistence/Sqlite.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as Project from "../project/ProjectService.ts";
import * as ServerSettings from "../serverSettings.ts";
import { QUESTION_POSTED_NOTE } from "./questionsAsMessages.ts";
import { resetClaudeAccountState } from "./claudeAccounts.ts";
import { resetCodexAccountState } from "./codexAccounts.ts";
import * as T4Config from "./T4Config.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4Http from "./T4Http.ts";
import * as T4Ledger from "./T4Ledger.ts";
import { T4Settle } from "./T4Settle.ts";
import * as T4Spawn from "./T4Spawn.ts";
import * as T4Sql from "./T4Sql.ts";
import * as T4Store from "./T4Store.ts";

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
  readonly onCapture?: () => Effect.Effect<void>;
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
      Layer.mock(T4Settle)({ capture: () => options?.onCapture?.() ?? Effect.void }),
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

  const postLaunch = (payload: Record<string, unknown>) =>
    Effect.promise(() =>
      handler(
        new Request("http://t4.local/api/t4/launch", {
          method: "POST",
          headers: { "content-type": "application/json" },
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
      const enteredCapture = yield* Deferred.make<boolean>();
      const releaseCapture = yield* Deferred.make<void>();
      const harness = yield* makeLaunchHttpHarness({
        onCapture: () =>
          Deferred.succeed(enteredCapture, true).pipe(
            Effect.andThen(Deferred.await(releaseCapture)),
          ),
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

      const firstFiber = yield* harness.postLaunch(payload).pipe(
        Effect.tap(() => Deferred.succeed(enteredCapture, false)),
        Effect.forkChild,
      );
      yield* Deferred.await(entered);
      const secondFiber = yield* harness
        .postLaunch({ ...payload, message: "Second overlapping launch with user notes" })
        .pipe(Effect.forkChild);

      yield* Deferred.succeed(release, undefined);
      expect(yield* Deferred.await(enteredCapture)).toBe(true);
      // The second request can inspect the owner while the first awaits evidence.
      const second = yield* Fiber.join(secondFiber);
      expect(second.status).toBe(409);
      yield* Deferred.succeed(releaseCapture, undefined);
      const first = yield* Fiber.join(firstFiber);

      expect(first.status).toBe(200);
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

const FUTURE_EXHAUSTION_EPOCH_MS = Date.UTC(2099, 0, 1);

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
    }),
);

it.effect(
  "returns immutable per-snapshot reconciliationOffer on GET /question and validates every staleness/fault/33-link edge case on POST /answer (AI-436)",
  () =>
    Effect.gen(function* () {
      const threadId = ThreadId.make("thread:reconcile-http");
      const shell = liveThreadShell(threadId);
      const openReqId = RuntimeRequestId.make("req-open-14");
      const feedbackAt1 = "2026-12-14T18:10:00.000Z";
      const feedbackAt2 = "2026-12-14T19:08:27.082Z";
      const feedbackAnswer1 =
        "Changes needed\n\nAlso finish the deletion request and the audit log.";
      const feedbackAnswer2 =
        "Changes needed\n\nImplement CSV export and verify download." +
        " Include every invoice reversal and ledger row.".repeat(5) +
        " Do not drop partial refunds.";
      const rev1 = "9ab4b8ca3a4903a85a24e9b3171911425702f5b36e76fa1a455a00498864719f";
      const rev1Swap = "1111111111111111111111111111111111111111111111111111111111111111";
      const rev1Loss = "2222222222222222222222222222222222222222222222222222222222222222";
      const rev2 = "9a66be3dc50c81bf7f0922c5815c53d852379181d9eea39c2da9b85751a30a0d";
      const outcomes1 = [
        "k00ltAP5P22sOVXn0He-sQ",
        "o7CzYMnBXuJvUGrzg3sz2A",
        "qdzCkZ-9YwBHqySow02pTA",
        "r11111111111111111111Q",
      ];
      const outcomes1Swap = [
        "k00ltAP5P22sOVXn0He-sQ",
        "o7CzYMnBXuJvUGrzg3sz2A",
        "qdzCkZ-9YwBHqySow02pTA",
        "s22222222222222222222Q",
      ];
      const outcomes1Loss = [
        "k00ltAP5P22sOVXn0He-sQ",
        "o7CzYMnBXuJvUGrzg3sz2A",
        "qdzCkZ-9YwBHqySow02pTA",
      ];
      const outcomes2 = ["k00ltAP5P22sOVXn0He-sQ", "o7CzYMnBXuJvUGrzg3sz2A"];
      const dispatched: Array<OrchestrationV2ServerCommand> = [];
      let openStatus: "pending" | "resolved" = "pending";
      let openHeader = "UI";
      let openOptions = [
        { label: "Approve", description: "Ship it" },
        { label: "Changes needed", description: "Needs work" },
      ];
      let evidenceMode: "initial" | "swap-4-to-4" | "loss-4-to-3" | "fail" = "initial";
      let checkedOne = 4;
      let issuesCompleted = false;
      let sqlFailSubstring = "";
      let onReadIssues: (() => Effect.Effect<void>) | undefined;
      let ownerCounter = 0;
      const setIssueOwnerMeta = (
        identifier: string,
        owner: string | null,
        assignment: { readonly at: string; readonly id: string } | null,
      ) =>
        store.setMeta(
          `completion-issue-owner:${identifier}`,
          JSON.stringify({
            owner,
            binding: `bind-${++ownerCounter}`,
            assignment,
          }),
        );
      const setReleaseOwnerMeta = (
        projectId: string,
        pr: number,
        owner: string | null,
        assignment: { readonly at: string; readonly id: string } | null,
      ) =>
        store.setMeta(
          `completion-release-owner:${projectId}:${pr}`,
          JSON.stringify({
            owner,
            binding: `rel-bind-${++ownerCounter}`,
            assignment,
          }),
        );
      let nowMs = Date.parse("2026-12-14T20:00:00.000Z");
      yield* TestClock.setTime(nowMs);
      const testClock = yield* Clock.Clock;

      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));
      const storeLayer = T4Store.layer.pipe(
        Layer.provide(T4Sql.layerMemory),
        Layer.provide(NodeCrypto.layer),
        Layer.provide(NodeServices.layer),
      );
      const rawSqlLayer = NodeSqliteClient.layer({ filename: ":memory:" });
      const baseServices = yield* Layer.build(
        Layer.mergeAll(storeLayer, rawSqlLayer, NodeCrypto.layer, NodeServices.layer),
      );
      const store = Context.get(baseServices, T4Store.T4Store);
      const rawSql = Context.get(baseServices, SqlClient.SqlClient);
      const instrumentedSql = new Proxy(rawSql, {
        apply(target, thisArg, argArray) {
          if (
            sqlFailSubstring &&
            Array.isArray(argArray[0]) &&
            argArray[0].join(" ").includes(sqlFailSubstring)
          ) {
            return Effect.fail(`injected sql fault: ${sqlFailSubstring}`);
          }
          return Reflect.apply(target, thisArg, argArray);
        },
      });
      const services = yield* Layer.build(
        Layer.mergeAll(
          Layer.succeed(T4Store.T4Store, store),
          Layer.succeed(SqlClient.SqlClient, instrumentedSql),
          Layer.succeed(Clock.Clock, testClock),
          NodeCrypto.layer,
          NodeServices.layer,
          Layer.mock(EnvironmentAuth)({
            authenticateHttpRequest: () =>
              Effect.succeed({
                sessionId: AuthSessionId.make("dashboard"),
                subject: "dashboard",
                method: "bearer-access-token",
                scopes: [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
              }),
          }),
          Layer.mock(ProcessRunner.ProcessRunner)({
            run: (input) =>
              Effect.gen(function* () {
                if (onReadIssues) {
                  const hook = onReadIssues;
                  onReadIssues = undefined;
                  yield* hook();
                }
                if (evidenceMode === "fail") {
                  return yield* Effect.fail(new Error("injected evidence read failure") as never);
                }
                const requested =
                  (JSON.parse(input.stdin ?? "{}") as { issues?: string[] }).issues ?? [];
                const issues = requested.map((identifier) => {
                  if (identifier === "DEMO-1") {
                    if (evidenceMode === "swap-4-to-4") {
                      return {
                        identifier,
                        completed: false,
                        total: 4,
                        checked: 4,
                        openChildren: 0,
                        revision: rev1Swap,
                        outcomes: outcomes1Swap,
                      };
                    }
                    if (evidenceMode === "loss-4-to-3") {
                      return {
                        identifier,
                        completed: false,
                        total: 3,
                        checked: 3,
                        openChildren: 0,
                        revision: rev1Loss,
                        outcomes: outcomes1Loss,
                      };
                    }
                    return {
                      identifier,
                      completed: issuesCompleted,
                      total: 4,
                      checked: checkedOne,
                      openChildren: 0,
                      revision: rev1,
                      outcomes: outcomes1,
                    };
                  }
                  return {
                    identifier,
                    completed: issuesCompleted,
                    total: 2,
                    checked: 2,
                    openChildren: 0,
                    revision: rev2,
                    outcomes: outcomes2,
                  };
                });
                return {
                  code: ChildProcessSpawner.ExitCode(0),
                  timedOut: false,
                  stdoutTruncated: false,
                  stdoutInvalidUtf8: false,
                  stderr: "",
                  stderrTruncated: false,
                  stderrInvalidUtf8: false,
                  stdout: JSON.stringify({ version: 1, status: "ok", issues }),
                } as never;
              }),
          }),
          Layer.mock(ThreadManagementService)({
            getThreadShell: () => Effect.succeed(shell),
            getProjectThreadRecords: () =>
              Effect.succeed({
                ...idleThreadProjection(shell),
                runtimeRequests: [
                  {
                    id: openReqId,
                    nodeId: NodeId.make("node-open"),
                    kind: "user_input",
                    status: openStatus,
                    createdAt: shell.createdAt,
                    resolvedAt: null,
                    providerTurnId: null,
                    nativeRequestRef: null,
                    responseCapability: { type: "message" },
                  },
                ],
                turnItems: [
                  {
                    type: "user_input_request",
                    id: TurnItemId.make("item-open"),
                    requestId: openReqId,
                    threadId,
                    nodeId: null,
                    runId: null,
                    providerThreadId: null,
                    providerTurnId: null,
                    nativeItemRef: null,
                    parentItemId: null,
                    ordinal: 14,
                    status: openStatus === "pending" ? "waiting" : "completed",
                    title: null,
                    startedAt: shell.createdAt,
                    completedAt: null,
                    updatedAt: shell.updatedAt,
                    responseMode: "message",
                    questions: [
                      {
                        id: "q1",
                        header: openHeader,
                        question: "DEMO-1: Ship the revised report screen?",
                        options: openOptions,
                      },
                    ],
                  },
                ],
              }),
            dispatch: (command) =>
              Effect.sync(() => {
                dispatched.push(command);
                return { sequence: dispatched.length, replayed: false, storedEvents: [] } as never;
              }),
          }),
        ),
      );
      yield* rawSql`CREATE TABLE orchestration_v2_projection_turn_items (
        thread_id TEXT, ordinal INTEGER, type TEXT, status TEXT, payload_json TEXT
      )`;
      yield* store.linkIssue({
        threadId,
        provider: "linear",
        identifier: "DEMO-1",
        linkedAt: "2026-12-14T18:00:00.000Z",
        title: null,
        url: null,
      });
      yield* setIssueOwnerMeta("DEMO-1", threadId, null);
      yield* store.linkIssue({
        threadId,
        provider: "linear",
        identifier: "DEMO-2",
        linkedAt: "2026-12-14T18:00:00.000Z",
        title: null,
        url: null,
      });
      yield* setIssueOwnerMeta("DEMO-2", threadId, null);
      const insertFeedback = (ordinal: number, requestId: string, at: string, answer: string) => {
        const feedbackItem = {
          id: `card-${ordinal}`,
          threadId,
          runId: null,
          nodeId: null,
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal,
          status: "completed",
          title: null,
          startedAt: at,
          updatedAt: at,
          completedAt: at,
          type: "user_input_request",
          requestId,
          questions: [
            {
              id: "q1",
              header: "UI",
              question: `Ship draft ${ordinal}?`,
              options: [
                { label: "Approve", description: "Approve" },
                { label: "Changes needed", description: "Changes needed" },
              ],
            },
          ],
          questionAnswer: {
            requestId,
            answers: { q1: answer },
            attachmentsByQuestionId: {},
            answeredBy: "user",
          },
        };
        return rawSql`INSERT INTO orchestration_v2_projection_turn_items VALUES (
          ${threadId}, ${ordinal}, 'user_input_request', 'completed', ${JSON.stringify(feedbackItem)}
        )`;
      };
      yield* insertFeedback(11, "req-11", feedbackAt1, feedbackAnswer1);
      yield* insertFeedback(13, "req-13", feedbackAt2, feedbackAnswer2);

      type OfferPayload = {
        offerId: string;
        expiresAt: string;
        questionId: string;
        targetOptionLabels: string[];
        feedback: Array<{
          requestId: string;
          questionId: string;
          at: string;
          header: string;
          question: string;
          option?: string;
          text: string;
        }>;
        issues: Array<{ identifier: string; checked: number; total: number }>;
      };
      const getQuestion = () =>
        Effect.promise(async () => {
          const res = await handler(
            new Request(
              `http://t4.local/api/t4/threads/${threadId}/question?requestId=${openReqId}`,
            ),
            Context.makeUnsafe(services.mapUnsafe),
          );
          expect(res.status).toBe(200);
          return res.json() as Promise<{
            questions: Array<{ options: Array<{ label: string; description?: string }> }>;
            reconciliationOffer?: OfferPayload;
          }>;
        });
      const postAnswer = (answer: string, reconciliationOfferId?: string) =>
        Effect.promise(() =>
          handler(
            new Request(`http://t4.local/api/t4/threads/${threadId}/answer`, {
              method: "POST",
              headers: { "content-type": "application/json" },
              body: JSON.stringify({
                requestId: openReqId,
                answer,
                ...(reconciliationOfferId === undefined ? {} : { reconciliationOfferId }),
              }),
            }),
            Context.makeUnsafe(services.mapUnsafe),
          ),
        );

      // 1. GET /question leaves options 100% untouched and returns BOTH full untruncated feedback notes + sorted issues.
      const cardA = yield* getQuestion();
      expect(cardA.questions[0]!.options.map((o) => o.label)).toEqual([
        "Approve",
        "Changes needed",
      ]);
      const offerA = cardA.reconciliationOffer!;
      expect(offerA).toBeDefined();
      expect(offerA.offerId).toMatch(/^[0-9a-f]{64}$/);
      expect(offerA.targetOptionLabels).toEqual(["Approve"]);
      expect(offerA.issues).toEqual([
        { identifier: "DEMO-1", checked: 4, total: 4 },
        { identifier: "DEMO-2", checked: 2, total: 2 },
      ]);
      expect(offerA.feedback).toHaveLength(2);
      expect(offerA.feedback[0]!.text).toBe("Also finish the deletion request and the audit log.");
      expect(offerA.feedback[1]!.text).toContain("Do not drop partial refunds.");
      expect(offerA.feedback[1]!.option).toBe("Changes needed");

      // 2. Unchanged refresh keeps the same immutable offerId and accepts POST A.
      const cardA2 = yield* getQuestion();
      expect(cardA2.reconciliationOffer?.offerId).toBe(offerA.offerId);

      // 3. Plain Approve (no reconciliationOfferId) stays fail-closed (no reconciliation attached).
      const plainRes = yield* postAnswer("Approve");
      expect(plainRes.status).toBe(200);
      expect(dispatched.at(-1)).toMatchObject({
        type: "runtime-request.respond",
        answers: { q1: "Approve" },
        answeredBy: "user",
      });
      expect(dispatched.at(-1)).not.toHaveProperty("reconciliation");

      // 4. Resolve with added note, negative pick, or empty offerId is rejected 409 without dispatching.
      const freshCard = yield* getQuestion();
      const freshOffer = freshCard.reconciliationOffer!;
      const beforeRejects = dispatched.length;
      expect(
        (yield* postAnswer("Approve\n\nAlso adjust padding.", freshOffer.offerId)).status,
      ).toBe(409);
      expect((yield* postAnswer("Changes needed", freshOffer.offerId)).status).toBe(409);
      expect((yield* postAnswer("Approve", "")).status).toBe(409);
      expect(dispatched.length).toBe(beforeRejects);

      // 5. Two-view 4->4 replacement-refresh: GET A -> swap task 4 -> GET B -> POST A MUST fail 409; POST B succeeds!
      evidenceMode = "swap-4-to-4";
      const cardSwapB = yield* getQuestion();
      expect(cardSwapB.reconciliationOffer?.offerId).not.toBe(freshOffer.offerId);
      const beforeSwap = dispatched.length;
      expect((yield* postAnswer("Approve", freshOffer.offerId)).status).toBe(409);
      expect(dispatched.length).toBe(beforeSwap);
      expect((yield* postAnswer("Approve", cardSwapB.reconciliationOffer!.offerId)).status).toBe(
        200,
      );
      expect(dispatched.at(-1)).toMatchObject({
        reconciliation: {
          issues: [
            { identifier: "DEMO-1", revision: rev1Swap, outcomes: outcomes1Swap },
            { identifier: "DEMO-2", revision: rev2, outcomes: outcomes2 },
          ],
        },
      });
      evidenceMode = "initial";

      // 6. Two-view 4->3 loss-refresh: GET A -> lose task 4 -> GET B -> POST A MUST fail 409!
      const offerBeforeLoss = (yield* getQuestion()).reconciliationOffer!;
      evidenceMode = "loss-4-to-3";
      yield* getQuestion();
      expect((yield* postAnswer("Approve", offerBeforeLoss.offerId)).status).toBe(409);
      evidenceMode = "initial";

      // 6b. Checked-count downgrade (4/4 -> 3/4 with identical revision/outcomes):
      // BOTH unrefreshed and refreshed old offers fail 409, while the fresh 3/4 offer succeeds 200!
      const offer4of4 = (yield* getQuestion()).reconciliationOffer!;
      checkedOne = 3;
      expect((yield* postAnswer("Approve", offer4of4.offerId)).status).toBe(409);
      const offer3of4 = (yield* getQuestion()).reconciliationOffer!;
      expect(offer3of4.offerId).not.toBe(offer4of4.offerId);
      expect(offer3of4.issues[0]!.checked).toBe(3);
      expect((yield* postAnswer("Approve", offer4of4.offerId)).status).toBe(409);
      expect((yield* postAnswer("Approve", offer3of4.offerId)).status).toBe(200);
      checkedOne = 4;

      // 6c. Expiry is strictly fixed per issued offerId: neither a refresh at +18h (tested at +25h)
      // nor a refresh at +72h can extend or revive the original offerId, while the fresh offerId succeeds!
      const baseOffer = (yield* getQuestion()).reconciliationOffer!;
      yield* TestClock.setTime(nowMs + 18 * 60 * 60 * 1000);
      const renewedAt18h = (yield* getQuestion()).reconciliationOffer!;
      expect(renewedAt18h.offerId).not.toBe(baseOffer.offerId);
      yield* TestClock.setTime(nowMs + 25 * 60 * 60 * 1000);
      expect((yield* postAnswer("Approve", baseOffer.offerId)).status).toBe(409);
      expect((yield* postAnswer("Approve", renewedAt18h.offerId)).status).toBe(200);
      yield* TestClock.setTime(nowMs);
      const baseOffer2 = (yield* getQuestion()).reconciliationOffer!;
      yield* TestClock.setTime(nowMs + 72 * 60 * 60 * 1000);
      const refreshedAt72h = (yield* getQuestion()).reconciliationOffer!;
      expect(refreshedAt72h.offerId).not.toBe(baseOffer2.offerId);
      expect((yield* postAnswer("Approve", baseOffer2.offerId)).status).toBe(409);
      expect((yield* postAnswer("Approve", refreshedAt72h.offerId)).status).toBe(200);
      yield* TestClock.setTime(nowMs);

      // 7. Two-view issue add + remove: GET A -> add DEMO-3 -> GET B -> POST A fails 409; remove DEMO-2 -> GET B -> POST A fails 409!
      const offerBeforeAdd = (yield* getQuestion()).reconciliationOffer!;
      yield* store.linkIssue({
        threadId,
        provider: "linear",
        identifier: "DEMO-3",
        linkedAt: "2026-12-14T19:30:00.000Z",
        title: null,
        url: null,
      });
      yield* setIssueOwnerMeta("DEMO-3", threadId, null);
      const offerWith3 = (yield* getQuestion()).reconciliationOffer!;
      expect((yield* postAnswer("Approve", offerBeforeAdd.offerId)).status).toBe(409);
      yield* store.unlinkIssue({ threadId, provider: "linear", identifier: "DEMO-3" });
      yield* getQuestion();
      expect((yield* postAnswer("Approve", offerWith3.offerId)).status).toBe(409);

      // 7b. Ownership-change invalidation (AI-403 evidence): same-owner relink succeeds, while
      // genuine reassignment/transfer, missing/shared ownership, and mid-validation races fail 409.
      const offerBeforeSameRelink = (yield* getQuestion()).reconciliationOffer!;
      yield* store.unlinkIssue({ threadId, provider: "linear", identifier: "DEMO-1" });
      yield* store.linkIssue({
        threadId,
        provider: "linear",
        identifier: "DEMO-1",
        linkedAt: "2026-12-14T19:40:00.000Z",
        title: null,
        url: null,
      });
      yield* setIssueOwnerMeta("DEMO-1", threadId, null);
      expect((yield* postAnswer("Approve", offerBeforeSameRelink.offerId)).status).toBe(200);

      // Same-instant reassignment (owner -> peer -> owner): old offer fails 409, fresh GET mints
      // a distinct offerId at the same instant, and survives a fresh HTTP handler ("restart").
      const offerBeforeTransfer = (yield* getQuestion()).reconciliationOffer!;
      const beforeTransferDispatches = dispatched.length;
      const reassignedId = "assign-transfer-1";
      yield* setIssueOwnerMeta("DEMO-1", threadId, {
        at: DateTime.formatIso(DateTime.makeUnsafe(nowMs)),
        id: reassignedId,
      });
      const restarted = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(restarted.dispose));
      const postRestarted = (answer: string, reconciliationOfferId?: string) =>
        Effect.promise(() =>
          restarted.handler(
            new Request(`http://t4.local/api/t4/threads/${threadId}/answer`, {
              method: "POST",
              headers: { "content-type": "application/json" },
              body: JSON.stringify({
                requestId: openReqId,
                answer,
                ...(reconciliationOfferId === undefined ? {} : { reconciliationOfferId }),
              }),
            }),
            Context.makeUnsafe(services.mapUnsafe),
          ),
        );
      expect((yield* postRestarted("Approve", offerBeforeTransfer.offerId)).status).toBe(409);
      expect(dispatched.length).toBe(beforeTransferDispatches);
      const freshAfterTransfer = (yield* getQuestion()).reconciliationOffer!;
      expect(freshAfterTransfer.offerId).not.toBe(offerBeforeTransfer.offerId);
      expect((yield* postRestarted("Approve", freshAfterTransfer.offerId)).status).toBe(200);
      expect(dispatched.at(-1)).toMatchObject({
        reconciliation: {
          issues: [
            { identifier: "DEMO-1", assignmentId: reassignedId },
            { identifier: "DEMO-2", assignmentId: null },
          ],
        },
      });

      // Missing ownership evidence -> GET omits offer and old POST returns 409 with zero dispatch.
      const offerBeforeMissing = (yield* getQuestion()).reconciliationOffer!;
      const beforeMissingDispatches = dispatched.length;
      yield* store.deleteMeta("completion-issue-owner:DEMO-1");
      expect((yield* getQuestion()).reconciliationOffer).toBeUndefined();
      expect((yield* postAnswer("Approve", offerBeforeMissing.offerId)).status).toBe(409);
      expect(dispatched.length).toBe(beforeMissingDispatches);
      yield* setIssueOwnerMeta("DEMO-1", threadId, {
        at: DateTime.formatIso(DateTime.makeUnsafe(nowMs)),
        id: reassignedId,
      });

      // Ambiguous shared link (peer also holds DEMO-1) -> GET omits offer and old POST returns 409.
      const offerBeforeShared = (yield* getQuestion()).reconciliationOffer!;
      const beforeSharedDispatches = dispatched.length;
      const peerThreadId = ThreadId.make("peer:shared");
      yield* store.linkIssue({
        threadId: peerThreadId,
        provider: "linear",
        identifier: "DEMO-1",
        linkedAt: "2026-12-14T19:41:00.000Z",
        title: null,
        url: null,
      });
      expect((yield* getQuestion()).reconciliationOffer).toBeUndefined();
      expect((yield* postAnswer("Approve", offerBeforeShared.offerId)).status).toBe(409);
      expect(dispatched.length).toBe(beforeSharedDispatches);
      yield* store.unlinkIssue({
        threadId: peerThreadId,
        provider: "linear",
        identifier: "DEMO-1",
      });

      // Change after answer validation (during readIssues I/O) before dispatch -> 409, zero dispatch!
      const offerBeforeRace = (yield* getQuestion()).reconciliationOffer!;
      const beforeRaceDispatches = dispatched.length;
      onReadIssues = () =>
        setIssueOwnerMeta("DEMO-1", threadId, {
          at: DateTime.formatIso(DateTime.makeUnsafe(nowMs)),
          id: "assign-mid-validation-race",
        }).pipe(Effect.orDie);
      expect((yield* postAnswer("Approve", offerBeforeRace.offerId)).status).toBe(409);
      expect(dispatched.length).toBe(beforeRaceDispatches);
      const offerAfterRace = (yield* getQuestion()).reconciliationOffer!;
      expect((yield* postAnswer("Approve", offerAfterRace.offerId)).status).toBe(200);
      yield* setIssueOwnerMeta("DEMO-1", threadId, null);

      // 8. Two-view new feedback + edited feedback: GET A -> new/edited feedback -> GET B -> POST A fails 409!
      const offerBeforeNewFb = (yield* getQuestion()).reconciliationOffer!;
      yield* insertFeedback(
        12,
        "req-12",
        "2026-12-14T19:15:00.000Z",
        "Changes needed\n\nAdd PDF export.",
      );
      yield* getQuestion();
      expect((yield* postAnswer("Approve", offerBeforeNewFb.offerId)).status).toBe(409);
      const offerWith3Fb = (yield* getQuestion()).reconciliationOffer!;
      yield* rawSql`UPDATE orchestration_v2_projection_turn_items
        SET payload_json = json_set(payload_json, '$.questionAnswer.answers.q1', 'Changes needed\n\nAdd JSON export.')
        WHERE thread_id = ${threadId} AND ordinal = 12`;
      yield* getQuestion();
      expect((yield* postAnswer("Approve", offerWith3Fb.offerId)).status).toBe(409);

      // 9. Missing offer, expired 72h offer, and typed SQL/evidence read faults ALL return 409 with zero dispatch!
      const offerForFaults = (yield* getQuestion()).reconciliationOffer!;
      const beforeFaults = dispatched.length;
      sqlFailSubstring = "json_extract(payload_json, '$.requestId') IN";
      expect((yield* postAnswer("Approve", offerForFaults.offerId)).status).toBe(409);
      sqlFailSubstring = "ORDER BY ordinal ASC LIMIT";
      expect((yield* postAnswer("Approve", offerForFaults.offerId)).status).toBe(409);
      sqlFailSubstring = "";
      evidenceMode = "fail";
      expect((yield* postAnswer("Approve", offerForFaults.offerId)).status).toBe(409);
      evidenceMode = "initial";
      nowMs += 72 * 60 * 60 * 1000;
      yield* TestClock.setTime(nowMs);
      expect((yield* postAnswer("Approve", offerForFaults.offerId)).status).toBe(409);
      nowMs -= 72 * 60 * 60 * 1000;
      yield* TestClock.setTime(nowMs);
      yield* store.deleteMeta(`card-reconcile-offer:${threadId}:${openReqId}`);
      expect((yield* postAnswer("Approve", offerForFaults.offerId)).status).toBe(409);
      expect(dispatched.length).toBe(beforeFaults);

      // 10. Narrow/spoofed option labels never become reconciliation targets.
      openOptions = [
        { label: "Approve footer only", description: "Narrow" },
        { label: "Approve & resolve earlier feedback", description: "Spoofed" },
        { label: "Changes needed", description: "Needs work" },
      ];
      const spoofedCard = yield* getQuestion();
      expect(spoofedCard.reconciliationOffer).toBeUndefined();
      openOptions = [
        { label: "Approve", description: "Ship it" },
        { label: "Changes needed", description: "Needs work" },
      ];

      // 11. Closed card with reconciliationOfferId returns 409 (never falls back to a thread message).
      const offerBeforeClose = (yield* getQuestion()).reconciliationOffer!;
      openStatus = "resolved";
      const beforeClosed = dispatched.length;
      expect((yield* postAnswer("Approve", offerBeforeClose.offerId)).status).toBe(409);
      expect(dispatched.length).toBe(beforeClosed);
      openStatus = "pending";

      // 11b. Post-ship Update card (USA-4883): never resolves UI feedback; resolves Plan feedback
      // ONLY after a shipped release (no pending releases) with all active issues completed & 100% checked.
      openHeader = "Update";
      openOptions = [
        { label: "Got it", description: "Acknowledge" },
        { label: "Something's off", description: "Report an issue" },
      ];
      issuesCompleted = true;
      yield* store.queueRelease({
        projectId: "project:demo",
        pr: 6413,
        ownerThreadId: threadId,
        state: "shipped",
        releaseId: "rel-6413",
        deployedSha: "a".repeat(40),
        at: "2026-12-14T19:45:00.000Z",
      });
      yield* store.updateRelease({
        projectId: "project:demo",
        pr: 6413,
        ownerThreadId: threadId,
        state: "shipped",
        releaseId: "rel-6413",
        deployedSha: "a".repeat(40),
        at: "2026-12-14T19:50:00.000Z",
      });
      // UI feedback alone MUST NOT be offered on an Update card.
      expect((yield* getQuestion()).reconciliationOffer).toBeUndefined();
      // Replace feedback with a Plan redirect: now post-ship Update card offers resolve on "Got it".
      yield* rawSql`DELETE FROM orchestration_v2_projection_turn_items WHERE thread_id = ${threadId}`;
      const planFeedbackItem = {
        id: "card-plan-10",
        threadId,
        runId: null,
        nodeId: null,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 10,
        status: "completed",
        title: null,
        startedAt: feedbackAt1,
        updatedAt: feedbackAt1,
        completedAt: feedbackAt1,
        type: "user_input_request",
        requestId: "req-plan-10",
        questions: [
          {
            id: "q1",
            header: "Plan",
            question: "Approve backend rollout?",
            options: [
              { label: "Approve", description: "Approve" },
              { label: "Changes needed", description: "Changes needed" },
            ],
          },
        ],
        questionAnswer: {
          requestId: "req-plan-10",
          answers: { q1: "Approve\n\nUse the queue helper instead and go ahead." },
          attachmentsByQuestionId: {},
          answeredBy: "user",
        },
      };
      yield* rawSql`INSERT INTO orchestration_v2_projection_turn_items VALUES (
        ${threadId}, 10, 'user_input_request', 'completed', ${JSON.stringify(planFeedbackItem)}
      )`;
      // Unchecked or incomplete issues cannot offer Update resolve.
      checkedOne = 3;
      expect((yield* getQuestion()).reconciliationOffer).toBeUndefined();
      checkedOne = 4;
      issuesCompleted = false;
      expect((yield* getQuestion()).reconciliationOffer).toBeUndefined();
      issuesCompleted = true;
      const updateCard = yield* getQuestion();
      expect(updateCard.reconciliationOffer).toBeDefined();
      expect(updateCard.reconciliationOffer?.targetOptionLabels).toEqual(["Got it"]);
      expect(updateCard.reconciliationOffer?.feedback[0]?.text).toBe(
        "Use the queue helper instead and go ahead.",
      );
      // Plain Got it stays ack-only; re-open and verify Something's off + offerId fails 409, while Got it + offerId attaches exact binding.
      expect((yield* postAnswer("Got it")).status).toBe(200);
      expect(dispatched.at(-1)).not.toHaveProperty("reconciliation");
      const updateCard2 = yield* getQuestion();
      expect(
        (yield* postAnswer("Something's off", updateCard2.reconciliationOffer!.offerId)).status,
      ).toBe(409);
      // Release reassignment invalidates the existing Update resolve offer with zero dispatch.
      const beforeRelReassign = dispatched.length;
      yield* setReleaseOwnerMeta("project:demo", 6413, threadId, {
        at: DateTime.formatIso(DateTime.makeUnsafe(nowMs)),
        id: "rel-assign-1",
      });
      expect((yield* postAnswer("Got it", updateCard2.reconciliationOffer!.offerId)).status).toBe(
        409,
      );
      expect(dispatched.length).toBe(beforeRelReassign);
      const updateCard3 = yield* getQuestion();
      expect(updateCard3.reconciliationOffer!.offerId).not.toBe(
        updateCard2.reconciliationOffer!.offerId,
      );
      expect((yield* postAnswer("Got it", updateCard3.reconciliationOffer!.offerId)).status).toBe(
        200,
      );
      expect(dispatched.at(-1)).toHaveProperty("reconciliation");
      openHeader = "UI";
      openOptions = [
        { label: "Approve", description: "Ship it" },
        { label: "Changes needed", description: "Needs work" },
      ];
      issuesCompleted = false;

      // 12. 33 linked issues returns HTTP 200 with normal card (omitting optional offer, NEVER 500!).
      for (let i = 3; i <= 33; i++) {
        yield* store.linkIssue({
          threadId,
          provider: "linear",
          identifier: `DEMO-${i}`,
          linkedAt: "2026-12-14T18:00:00.000Z",
          title: null,
          url: null,
        });
      }
      const hugeCard = yield* getQuestion();
      expect(hugeCard.questions[0]!.options.map((o) => o.label)).toEqual([
        "Approve",
        "Changes needed",
      ]);
      expect(hugeCard.reconciliationOffer).toBeUndefined();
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
  "guards serialized OrchestratorV2 runtime-request.respond acceptance against late ownership mutations, retries, and plain-submission replays (AI-436)",
  () => {
    const database = Sqlite.layerMemory;
    const codexId = ProviderInstanceId.make("codex");
    const offlineAdapter = {
      instanceId: codexId,
      driver: ProviderDriverKind.make("codex"),
      getCapabilities: () => Effect.succeed(CodexProviderCapabilitiesV2),
      planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" as const }),
      openSession: () => Effect.die("Provider must stay offline"),
    } as ProviderAdapter.ProviderAdapterV2["Service"];
    const appLayer = Layer.mergeAll(
      Receipts.layer.pipe(Layer.provideMerge(database)),
      T4Store.layer.pipe(Layer.provide(T4Sql.layerMemory)),
      Layer.succeed(T4Config.T4ServerConfig, T4Config.defaultT4ServerConfig),
      Harness.layerWithRegistry(
        { name: "ai-436-dispatch-boundary" },
        Registry.layerFromAdapters([offlineAdapter]),
        { databaseLayer: database, runEffectWorker: false, recoverOnStartup: false },
      ),
    ).pipe(Layer.provideMerge(Layer.mergeAll(NodeCrypto.layer, NodeServices.layer)));

    return Effect.gen(function* () {
      const core = yield* Orchestrator.OrchestratorV2;
      const sql = yield* SqlClient.SqlClient;
      const store = yield* T4Store.T4Store;
      const sink = yield* EventSink.EventSinkV2;
      const ctx = yield* Effect.context();
      const testClock = yield* Clock.Clock;
      const nowMs = Date.parse("2026-12-14T20:00:00.000Z");
      yield* TestClock.setTime(nowMs);
      const now = DateTime.makeUnsafe(nowMs);
      const rev = "9ab4b8ca3a4903a85a24e9b3171911425702f5b36e76fa1a455a00498864719f";
      const outcomes = ["k00ltAP5P22sOVXn0He-sQ", "o7CzYMnBXuJvUGrzg3sz2A"];
      const questions = [
        {
          id: "q0",
          header: "UI",
          question: "Ship the updated export screen?",
          options: [
            { label: "Approve", description: "Approve" },
            { label: "Changes needed", description: "Changes needed" },
          ],
        },
      ];
      let seq = 0;
      let dispatchHook: ((cmd: OrchestrationV2ServerCommand) => Effect.Effect<void>) | undefined;
      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));
      const services = yield* Layer.build(
        Layer.mergeAll(
          Layer.succeed(Clock.Clock, testClock),
          Layer.succeed(T4Store.T4Store, store),
          Layer.succeed(SqlClient.SqlClient, sql),
          NodeCrypto.layer,
          NodeServices.layer,
          Layer.mock(EnvironmentAuth)({
            authenticateHttpRequest: () =>
              Effect.succeed({
                sessionId: AuthSessionId.make("boundary"),
                subject: "dashboard",
                method: "bearer-access-token",
                scopes: [AuthOrchestrationReadScope, AuthOrchestrationOperateScope],
              }),
          }),
          Layer.mock(ProcessRunner.ProcessRunner)({
            run: (input) =>
              Effect.sync(() => {
                const requested = (JSON.parse(input.stdin ?? "{}") as { issues?: string[] })
                  .issues ?? ["DEMO-1"];
                return {
                  code: ChildProcessSpawner.ExitCode(0),
                  timedOut: false,
                  stdoutTruncated: false,
                  stdoutInvalidUtf8: false,
                  stderr: "",
                  stderrTruncated: false,
                  stderrInvalidUtf8: false,
                  stdout: JSON.stringify({
                    version: 1,
                    status: "ok",
                    issues: requested.map((identifier) => ({
                      identifier,
                      completed: true,
                      openChildren: 0,
                      total: 2,
                      checked: 2,
                      revision: rev,
                      outcomes,
                    })),
                  }),
                };
              }),
          }),
          Layer.mock(ThreadManagementService)({
            getThreadShell: core.getThreadShell,
            getProjectThreadRecords: (input, fields, filter) =>
              core.getThreadRecords(input.threadId, fields, filter) as never,
            dispatch: (cmd) =>
              Effect.gen(function* () {
                if (dispatchHook && cmd.type === "runtime-request.respond") {
                  yield* dispatchHook(cmd);
                }
                return yield* core.dispatch(cmd).pipe(Effect.provide(ctx));
              }),
          }),
        ),
      );

      const setupScenario = (tag: string, issueId: string) =>
        Effect.gen(function* () {
          const owner = ThreadId.make(`thread:bound-${tag}`);
          const peer = ThreadId.make(`thread:peer-${tag}`);
          const reqId = RuntimeRequestId.make(`req-open-${tag}`);
          const nodeId = NodeId.make(`node-open-${tag}`);
          for (const threadId of [owner, peer]) {
            yield* core.dispatch({
              type: "thread.create",
              commandId: CommandId.make(`create-${threadId}`),
              threadId,
              projectId: ProjectId.make("p"),
              title: `Scenario ${tag}`,
              modelSelection: { instanceId: codexId, model: "gpt-5.1-codex" },
              runtimeMode: "full-access",
              interactionMode: "default",
              branch: null,
              worktreePath: null,
              createdBy: "user",
              creationSource: "web",
            });
          }
          yield* store.linkIssue({
            threadId: owner,
            provider: "linear",
            identifier: issueId,
            linkedAt: "2026-12-14T18:00:00.000Z",
            title: null,
            url: null,
          });
          yield* store.setMeta(
            `completion-issue-owner:${issueId}`,
            JSON.stringify({
              owner,
              binding: `bind-${++seq}`,
              assignment: { at: "2026-12-14T18:00:00.000Z", id: `assign-orig-${tag}` },
            }),
          );
          const fbAt = DateTime.makeUnsafe("2026-12-14T19:00:00.000Z");
          yield* sink.write({
            events: [
              {
                id: EventId.make(`evt-fb-${tag}`),
                type: "turn-item.updated",
                threadId: owner,
                occurredAt: fbAt,
                payload: {
                  id: TurnItemId.make(`item-fb-${tag}`),
                  threadId: owner,
                  runId: null,
                  nodeId: null,
                  providerThreadId: null,
                  providerTurnId: null,
                  nativeItemRef: null,
                  parentItemId: null,
                  ordinal: 10,
                  status: "completed",
                  title: null,
                  startedAt: fbAt,
                  updatedAt: fbAt,
                  completedAt: fbAt,
                  type: "user_input_request",
                  requestId: RuntimeRequestId.make(`req-fb-${tag}`),
                  questions,
                  questionAnswer: {
                    requestId: RuntimeRequestId.make(`req-fb-${tag}`),
                    answers: { q0: "Changes needed\n\nFinish the CSV export." },
                    attachmentsByQuestionId: {},
                    answeredBy: "user",
                  },
                },
              },
              {
                id: EventId.make(`evt-req-${tag}`),
                type: "runtime-request.updated",
                threadId: owner,
                occurredAt: now,
                payload: {
                  id: reqId,
                  nodeId,
                  kind: "user_input",
                  status: "pending",
                  createdAt: now,
                  resolvedAt: null,
                  providerTurnId: null,
                  nativeRequestRef: null,
                  responseCapability: { type: "message" },
                },
              },
              {
                id: EventId.make(`evt-node-${tag}`),
                type: "node.updated",
                threadId: owner,
                occurredAt: now,
                payload: {
                  id: nodeId,
                  threadId: owner,
                  runId: null,
                  parentNodeId: null,
                  rootNodeId: nodeId,
                  kind: "user_input_request",
                  status: "waiting",
                  countsForRun: false,
                  providerThreadId: null,
                  providerTurnId: null,
                  nativeItemRef: null,
                  runtimeRequestId: reqId,
                  checkpointScopeId: null,
                  startedAt: now,
                  completedAt: null,
                },
              },
              {
                id: EventId.make(`evt-open-${tag}`),
                type: "turn-item.updated",
                threadId: owner,
                occurredAt: now,
                payload: {
                  id: TurnItemId.make(`item-open-${tag}`),
                  threadId: owner,
                  runId: null,
                  nodeId,
                  providerThreadId: null,
                  providerTurnId: null,
                  nativeItemRef: null,
                  parentItemId: null,
                  ordinal: 14,
                  status: "waiting",
                  title: null,
                  startedAt: now,
                  updatedAt: now,
                  completedAt: null,
                  type: "user_input_request",
                  requestId: reqId,
                  responseMode: "message",
                  questions,
                },
              },
            ],
          });
          const getOffer = () =>
            Effect.promise(async () => {
              const res = await handler(
                new Request(`http://t4.local/api/t4/threads/${owner}/question?requestId=${reqId}`),
                Context.makeUnsafe(services.mapUnsafe),
              );
              expect(res.status).toBe(200);
              const parsed = (await res.json()) as {
                reconciliationOffer?: { offerId: string };
              };
              return parsed.reconciliationOffer?.offerId;
            });
          const post = (submissionId: string, reconciliationOfferId?: string) =>
            Effect.promise(async () => {
              const res = await handler(
                new Request(`http://t4.local/api/t4/threads/${owner}/answer`, {
                  method: "POST",
                  headers: { "content-type": "application/json" },
                  body: JSON.stringify({
                    requestId: reqId,
                    submissionId,
                    answers: { q0: "Approve" },
                    ...(reconciliationOfferId === undefined ? {} : { reconciliationOfferId }),
                  }),
                }),
                Context.makeUnsafe(services.mapUnsafe),
              );
              return { status: res.status, body: (await res.json()) as Record<string, unknown> };
            });
          const countAccepted = () =>
            sql<{ readonly n: number }>`
              SELECT COUNT(*) AS n FROM orchestration_command_receipts
              WHERE aggregate_id = ${owner} AND command_type = 'runtime-request.respond' AND status = 'accepted'
            `.pipe(Effect.map((rows) => Number(rows[0]?.n ?? 0)));
          return { owner, peer, reqId, getOffer, post, countAccepted };
        });

      const lateCases = [
        "return",
        "oneway",
        "ambiguous",
        "missing",
        "relink",
        "retry-return",
      ] as const;
      for (const mode of lateCases) {
        const issueId = `BOUND-${++seq}`;
        const s = yield* setupScenario(mode, issueId);
        const offerA = yield* s.getOffer();
        expect(offerA).toBeTruthy();

        if (mode === "retry-return") {
          // Pre-seed a prior rejected receipt for this submissionId so T4Http enters its retry branch.
          yield* sql`
            INSERT INTO orchestration_command_receipts
              (command_id, aggregate_kind, aggregate_id, accepted_at, result_sequence, status, error, command_type)
            VALUES (
              ${`t4:dashboard-answer:${s.reqId}:sub-retry`},
              'thread',
              ${s.owner},
              '2026-12-14T19:59:00.000Z',
              1,
              'rejected',
              'lock timeout',
              'runtime-request.respond'
            )
          `;
        }

        let mutated = false;
        dispatchHook = (cmd) =>
          Effect.gen(function* () {
            if (mutated) return;
            // On retry-return, inject the owner change ONLY on the retry command after the rejected replay.
            if (
              mode === "retry-return" &&
              cmd.commandId === `t4:dashboard-answer:${s.reqId}:sub-retry`
            ) {
              return;
            }
            mutated = true;
            if (mode === "return" || mode === "retry-return") {
              yield* store.setMeta(
                `completion-issue-owner:${issueId}`,
                JSON.stringify({
                  owner: s.owner,
                  binding: `bind-${++seq}`,
                  assignment: { at: "2026-12-14T19:59:30.000Z", id: `assign-returned-${mode}` },
                }),
              );
            } else if (mode === "oneway") {
              yield* store.unlinkIssue({
                threadId: s.owner,
                provider: "linear",
                identifier: issueId,
              });
              yield* store.linkIssue({
                threadId: s.peer,
                provider: "linear",
                identifier: issueId,
                linkedAt: "2026-12-14T19:59:30.000Z",
                title: null,
                url: null,
              });
              yield* store.setMeta(
                `completion-issue-owner:${issueId}`,
                JSON.stringify({
                  owner: s.peer,
                  binding: `bind-${++seq}`,
                  assignment: { at: "2026-12-14T19:59:30.000Z", id: `assign-peer-${mode}` },
                }),
              );
            } else if (mode === "ambiguous") {
              yield* store.linkIssue({
                threadId: s.peer,
                provider: "linear",
                identifier: issueId,
                linkedAt: "2026-12-14T19:59:30.000Z",
                title: null,
                url: null,
              });
            } else if (mode === "missing") {
              yield* store.deleteMeta(`completion-issue-owner:${issueId}`);
            } else if (mode === "relink") {
              yield* store.unlinkIssue({
                threadId: s.owner,
                provider: "linear",
                identifier: issueId,
              });
              yield* store.linkIssue({
                threadId: s.owner,
                provider: "linear",
                identifier: issueId,
                linkedAt: "2026-12-14T19:59:30.000Z",
                title: null,
                url: null,
              });
              // Same-owner relink refreshes binding while preserving assignment.id.
              yield* store.setMeta(
                `completion-issue-owner:${issueId}`,
                JSON.stringify({
                  owner: s.owner,
                  binding: `bind-${++seq}`,
                  assignment: { at: "2026-12-14T18:00:00.000Z", id: `assign-orig-${mode}` },
                }),
              );
            }
          }).pipe(Effect.orDie);

        const res = yield* s.post(mode === "retry-return" ? "sub-retry" : `sub-${mode}`, offerA);
        dispatchHook = undefined;
        expect(mutated).toBe(true);
        const records = yield* core.getThreadRecords(s.owner, [
          "runtimeRequests",
          "turnItems",
          "runs",
        ]);
        const reqRow = records.runtimeRequests.find((r) => r.id === s.reqId);
        const itemRow = records.turnItems.find(
          (i) => i.type === "user_input_request" && i.requestId === s.reqId,
        );
        if (mode === "relink") {
          expect(res.status).toBe(200);
          expect(yield* s.countAccepted()).toBe(1);
          expect(reqRow?.status).toBe("resolved");
          expect(records.runs).toHaveLength(1);
          expect(
            itemRow?.type === "user_input_request" &&
              itemRow.questionAnswer?.reconciliation !== undefined,
          ).toBe(true);
        } else {
          expect(res.status).toBe(409);
          expect(yield* s.countAccepted()).toBe(0);
          expect(reqRow?.status).toBe("pending");
          expect(records.runs).toHaveLength(0);
          expect(itemRow?.type === "user_input_request" && itemRow.questionAnswer).toBeUndefined();
          if (mode === "return") {
            // Fresh offer after owner return succeeds once, and same-submissionId replay is idempotent.
            const offerB = yield* s.getOffer();
            expect(offerB).toBeTruthy();
            expect(offerB).not.toBe(offerA);
            const ok = yield* s.post("sub-fresh-return", offerB);
            expect(ok.status).toBe(200);
            expect(yield* s.countAccepted()).toBe(1);
            const replayed = yield* s.post("sub-fresh-return", offerB);
            expect(replayed.status).toBe(200);
            expect(replayed.body.replayed).toBe(true);
            expect(yield* s.countAccepted()).toBe(1);
          }
        }
      }

      // Reusing a plain-approval submissionId with a reconciliationOfferId never reports replayed success.
      const plainScenario = yield* setupScenario("plain-replay", `BOUND-${++seq}`);
      const plainOffer = yield* plainScenario.getOffer();
      expect(plainOffer).toBeTruthy();
      expect((yield* plainScenario.post("sub-plain-only")).status).toBe(200);
      expect((yield* plainScenario.post("sub-plain-only", plainOffer)).status).toBe(409);
    }).pipe(Effect.provide(appLayer));
  },
);
