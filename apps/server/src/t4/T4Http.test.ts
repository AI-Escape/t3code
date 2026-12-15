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
  MessageId,
  NodeId,
  ProjectId,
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
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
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

import { EnvironmentAuth } from "../auth/EnvironmentAuth.ts";
import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import { McpSessionRegistry } from "../mcp/McpSessionRegistry.ts";
import {
  idleThreadProjection,
  liveThreadShell,
  liveThreadsLayer,
} from "../mcp/McpToolAccess.testkit.ts";
import { ToolSearchToolkit } from "../mcp/toolkits/toolSearch/tools.ts";
import * as ThreadLaunch from "../orchestration-v2/ThreadLaunchService.ts";
import { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";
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
import { cardFeedbackAnswerDigest } from "./T4ThreadContext.ts";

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
  "offers server-verified card reconciliation on GET /question and validates it on POST /answer (AI-436)",
  () =>
    Effect.gen(function* () {
      const threadId = ThreadId.make("thread:reconcile-http");
      const shell = liveThreadShell(threadId);
      const openReqId = RuntimeRequestId.make("req-open-14");
      const feedbackAt = "2026-12-14T19:08:27.082Z";
      const feedbackAnswer = "Changes needed\n\nImplement CSV export and verify download.";
      const rev1 = "9ab4b8ca3a4903a85a24e9b3171911425702f5b36e76fa1a455a00498864719f";
      const rev2 = "9a66be3dc50c81bf7f0922c5815c53d852379181d9eea39c2da9b85751a30a0d";
      const outcomes1 = [
        "k00ltAP5P22sOVXn0He-sQ",
        "o7CzYMnBXuJvUGrzg3sz2A",
        "qdzCkZ-9YwBHqySow02pTA",
      ];
      const outcomes2 = ["k00ltAP5P22sOVXn0He-sQ", "o7CzYMnBXuJvUGrzg3sz2A"];
      const dispatched: Array<OrchestrationV2ServerCommand> = [];
      let openOptions = [
        { label: "Approve", description: "Ship it" },
        { label: "Changes needed", description: "Needs work" },
      ];

      const { handler, dispose } = HttpRouter.toWebHandler(T4Http.layer, { disableLogger: true });
      yield* Effect.addFinalizer(() => Effect.promise(dispose));
      const storeLayer = T4Store.layer.pipe(
        Layer.provide(T4Sql.layerMemory),
        Layer.provide(NodeCrypto.layer),
        Layer.provide(NodeServices.layer),
      );
      const services = yield* Layer.build(
        Layer.mergeAll(
          storeLayer,
          NodeSqliteClient.layer({ filename: ":memory:" }),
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
            run: () =>
              Effect.succeed({
                code: 0,
                timedOut: false,
                stdoutTruncated: false,
                stdoutInvalidUtf8: false,
                stdout: JSON.stringify({
                  version: 1,
                  status: "ok",
                  issues: [
                    {
                      identifier: "DEMO-1",
                      completed: false,
                      total: 3,
                      checked: 3,
                      openChildren: 0,
                      revision: rev1,
                      outcomes: outcomes1,
                    },
                    {
                      identifier: "DEMO-2",
                      completed: false,
                      total: 2,
                      checked: 2,
                      openChildren: 0,
                      revision: rev2,
                      outcomes: outcomes2,
                    },
                  ],
                }),
              } as never),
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
                    status: "pending",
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
                    status: "waiting",
                    title: null,
                    startedAt: shell.createdAt,
                    completedAt: null,
                    updatedAt: shell.updatedAt,
                    responseMode: "message",
                    questions: [
                      {
                        id: "q1",
                        header: "UI",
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
      const store = Context.get(services, T4Store.T4Store);
      const sql = Context.get(services, SqlClient.SqlClient);
      yield* sql`CREATE TABLE orchestration_v2_projection_turn_items (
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
      yield* store.linkIssue({
        threadId,
        provider: "linear",
        identifier: "DEMO-2",
        linkedAt: "2026-12-14T18:00:00.000Z",
        title: null,
        url: null,
      });
      const feedbackItem = {
        id: "card-13",
        threadId,
        runId: null,
        nodeId: null,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 13,
        status: "completed",
        title: null,
        startedAt: feedbackAt,
        updatedAt: feedbackAt,
        completedAt: feedbackAt,
        type: "user_input_request",
        requestId: "req-13",
        questions: [
          {
            id: "q1",
            header: "UI",
            question: "Ship initial screen?",
            options: [
              { label: "Approve", description: "Approve" },
              { label: "Changes needed", description: "Changes needed" },
            ],
          },
        ],
        questionAnswer: {
          requestId: "req-13",
          answers: { q1: feedbackAnswer },
          attachmentsByQuestionId: {},
          answeredBy: "user",
        },
      };
      yield* sql`INSERT INTO orchestration_v2_projection_turn_items VALUES (
        ${threadId}, 13, 'user_input_request', 'completed', ${JSON.stringify(feedbackItem)}
      )`;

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
          }>;
        });
      const postAnswer = (answer: string) =>
        Effect.promise(() =>
          handler(
            new Request(`http://t4.local/api/t4/threads/${threadId}/answer`, {
              method: "POST",
              headers: { "content-type": "application/json" },
              body: JSON.stringify({ requestId: openReqId, answer }),
            }),
            Context.makeUnsafe(services.mapUnsafe),
          ),
        );

      // 1. GET /question keeps Approve first (fail-closed) and inserts server-authored resolve option second.
      const card = yield* getQuestion();
      const opts = card.questions[0]!.options;
      expect(opts.map((o) => o.label)).toEqual([
        "Approve",
        "Approve & resolve earlier feedback",
        "Changes needed",
      ]);
      expect(opts[1]!.description).toContain("DEMO-1 (3/3 checked), DEMO-2 (2/2 checked)");
      expect(opts[1]!.description).toContain("Implement CSV export and verify download.");

      // 2. Plain Approve does not attach reconciliation.
      const plainRes = yield* postAnswer("Approve");
      expect(plainRes.status).toBe(200);
      expect(dispatched.at(-1)).toMatchObject({
        type: "runtime-request.respond",
        answers: { q1: "Approve" },
        answeredBy: "user",
      });
      expect(dispatched.at(-1)).not.toHaveProperty("reconciliation");

      // 3. Re-opening and clicking Approve & resolve earlier feedback + note strips the synthetic prefix and does not reconcile.
      yield* getQuestion();
      const noteRes = yield* postAnswer(
        "Approve & resolve earlier feedback\n\nAlso adjust padding.",
      );
      expect(noteRes.status).toBe(200);
      expect(dispatched.at(-1)).toMatchObject({
        type: "runtime-request.respond",
        answers: { q1: "Approve\n\nAlso adjust padding." },
        answeredBy: "user",
      });
      expect(dispatched.at(-1)).not.toHaveProperty("reconciliation");

      // 4. Re-opening and clicking unmodified Approve & resolve earlier feedback rewrites to Approve and attaches exact binding.
      yield* getQuestion();
      const resolveRes = yield* postAnswer("Approve & resolve earlier feedback");
      expect(resolveRes.status).toBe(200);
      expect(dispatched.at(-1)).toMatchObject({
        type: "runtime-request.respond",
        answers: { q1: "Approve" },
        answeredBy: "user",
        reconciliation: {
          feedback: [
            {
              requestId: "req-13",
              questionId: "q1",
              at: feedbackAt,
              answerDigest: cardFeedbackAnswerDigest("q1", feedbackAnswer),
            },
          ],
          issues: [
            { identifier: "DEMO-1", revision: rev1, outcomes: outcomes1 },
            { identifier: "DEMO-2", revision: rev2, outcomes: outcomes2 },
          ],
        },
      });

      // 5. Spoofing: an adversarial agent naming its own option "Approve & resolve earlier feedback" gets a distinct server label.
      openOptions = [
        { label: "Approve", description: "Ship" },
        { label: "Approve & resolve earlier feedback", description: "Spoofed label" },
        { label: "Changes needed", description: "Needs work" },
      ];
      const spoofedCard = yield* getQuestion();
      expect(spoofedCard.questions[0]!.options.map((o) => o.label)).toEqual([
        "Approve",
        "Approve & confirm earlier feedback resolved",
        "Approve & resolve earlier feedback",
        "Changes needed",
      ]);
      const spoofClick = yield* postAnswer("Approve & resolve earlier feedback");
      expect(spoofClick.status).toBe(200);
      expect(dispatched.at(-1)).not.toHaveProperty("reconciliation");

      // 6. Stale offer: if earlier feedback mutates in SQLite after GET /question, POST /answer refuses with 409.
      openOptions = [
        { label: "Approve", description: "Ship it" },
        { label: "Changes needed", description: "Needs work" },
      ];
      yield* getQuestion();
      yield* sql`UPDATE orchestration_v2_projection_turn_items
        SET payload_json = json_set(payload_json, '$.questionAnswer.answers.q1', 'Changes needed\n\nAlso add JSON export.')
        WHERE thread_id = ${threadId} AND ordinal = 13`;
      const beforeCount = dispatched.length;
      const staleRes = yield* postAnswer("Approve & resolve earlier feedback");
      expect(staleRes.status).toBe(409);
      expect(dispatched.length).toBe(beforeCount);
    }),
);
