import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import {
  ChatImageAttachment,
  CommandId,
  DEFAULT_SERVER_SETTINGS,
  EnvironmentId,
  EventId,
  GitRefName,
  MessageId,
  NodeId,
  OrchestratorMcpThreadReadResult,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  RunId,
  RuntimeRequestId,
  ScheduledTaskId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ProjectedTurnItem,
  type OrchestrationV2ServerCommand,
  type OrchestrationV2ThreadShell,
  type ScheduledTask,
} from "@t3tools/contracts";
import * as McpProviderSessions from "@t3tools/provider-core/server/McpProviderSessions";
import { htmlRenderFromToolItem } from "@t3tools/shared/toolOutput";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import { FetchHttpClient } from "effect/http";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as TestClock from "effect/testing/TestClock";
import { McpSchema, McpServer } from "effect/ai";

import * as McpToolkitSupport from "../../../testkit/McpToolkitSupport.ts";
import * as AssetSigner from "../../assets/AssetSigner.ts";
import * as ServerConfig from "../../config.ts";
import { CodexProviderCapabilities } from "../../orchestration-v2/Adapters/CodexAdapterSupport.ts";
import * as EffectWorker from "../../orchestration-v2/EffectWorker.ts";
import * as EventSink from "../../orchestration-v2/EventSink.ts";
import {
  OrchestratorCommandRejectedError,
  OrchestratorDispatchError,
  OrchestratorProjectionError,
  OrchestratorProviderSelectionBusyError,
} from "../../orchestration-v2/Orchestrator.ts";
import * as ProviderAdapterRegistry from "../../orchestration-v2/ProviderAdapterRegistry.ts";
import * as ThreadManagement from "../../orchestration-v2/ThreadManagementService.ts";
import * as ThreadViewers from "../../orchestration-v2/ThreadViewers.ts";
import * as PreviewBrowser from "../../preview/PreviewBrowser.ts";
import * as ProjectService from "../../project/ProjectService.ts";
import * as DocumentText from "../../provider/DocumentText.ts";
import * as ScheduledTaskService from "../../scheduledTasks/ScheduledTaskService.ts";
import * as ServerSettings from "../../serverSettings.ts";
import * as T4Config from "../../t4/T4Config.ts";
import * as T4Ledger from "../../t4/T4Ledger.ts";
import * as T4Sql from "../../t4/T4Sql.ts";
import * as T4Store from "../../t4/T4Store.ts";
import * as McpHttpServer from "../McpHttpServer.ts";
import * as McpInvocationContext from "../McpInvocationContext.ts";
import * as McpToolAccessTestkit from "../McpToolAccess.testkit.ts";
import { dispatchFailure } from "../threadAccess.ts";
import * as ToolFailures from "../ToolFailures.ts";
import * as AttachmentHandlers from "./attachment/handlers.ts";
import { McpAttachmentInput } from "./attachment/input.ts";
import * as EnvironmentHandlers from "./environment/handlers.ts";

const environmentId = EnvironmentId.make("mcp-core-environment");
const threadId = ThreadId.make("mcp-core-thread");
const fullAccessThreadId = ThreadId.make("mcp-core-full-access-thread");

const declaredFailure = (result: McpSchema.CallToolResult) => {
  const text = result.content[0];
  return result.isError === true && text?.type === "text" ? JSON.parse(text.text) : undefined;
};

const decodeMcpAttachmentInput = Schema.decodeUnknownEffect(McpAttachmentInput);
const decodeThreadReadResult = Schema.decodeUnknownEffect(OrchestratorMcpThreadReadResult);

const scope: McpInvocationContext.McpInvocationScope = {
  environmentId,
  requestNamespace: "mcp-core-session",
  thread: {
    threadId,
    providerSessionId: "mcp-core-session",
    providerInstanceId: ProviderInstanceId.make("codex"),
  },
  client: undefined,
  issuedAt: 0,
  capabilities: new Set(["orchestration"]),
};

const clientScope = (
  access: McpInvocationContext.McpClientCaller["access"],
  sessionId = "session-1",
): McpInvocationContext.McpInvocationScope => ({
  environmentId,
  requestNamespace: `client:${sessionId}`,
  thread: undefined,
  client: { sessionId, label: "Claude Code", access },
  issuedAt: 0,
  capabilities: new Set(["orchestration", "worktree", "pull-requests", "issues"]),
});

const client = McpSchema.McpServerClient.of({
  clientId: 1,
  protocolVersion: "2025-06-18",
  clientCapabilities: {},
  clientInfo: { name: "mcp-core", version: "1" },
  initializePayload: {
    protocolVersion: "2025-06-18",
    capabilities: {},
    clientInfo: { name: "mcp-core", version: "1" },
  },
  getClient: Effect.die("unused"),
});

interface CoreSupportOptions {
  readonly adapterRegistry?: Layer.Layer<ProviderAdapterRegistry.ProviderAdapterRegistryV2>;
  readonly prefix?: string;
  readonly seedThreads?: ReadonlyArray<OrchestrationV2ThreadShell>;
  readonly wrapThreads?: (
    real: ThreadManagement.ThreadManagementService["Service"],
  ) => Partial<ThreadManagement.ThreadManagementService["Service"]>;
  readonly wrapScheduledTasks?: (
    real: ScheduledTaskService.ScheduledTaskService["Service"],
  ) => Partial<ScheduledTaskService.ScheduledTaskService["Service"]>;
  readonly wrapProjects?: (
    real: ProjectService.ProjectService["Service"],
  ) => Partial<ProjectService.ProjectService["Service"]>;
}

const seedThreadsLayer = (shells: ReadonlyArray<OrchestrationV2ThreadShell>) =>
  Layer.effectDiscard(
    Effect.gen(function* () {
      if (shells.length === 0) return;
      const eventSink = yield* EventSink.EventSinkV2;
      const events: ReadonlyArray<OrchestrationV2DomainEvent> = shells.flatMap((shell, index) => {
        const threadEvent: OrchestrationV2DomainEvent = {
          id: EventId.make(`seed:core:thread:${index}`),
          type: "thread.created",
          threadId: shell.id,
          occurredAt: shell.createdAt,
          payload: McpToolAccessTestkit.idleThreadProjection(shell).thread,
        };
        if (shell.activeRunId === null) return [threadEvent];
        const runEvent: OrchestrationV2DomainEvent = {
          id: EventId.make(`seed:core:run:${index}`),
          type: "run.created",
          threadId: shell.id,
          runId: shell.activeRunId,
          occurredAt: shell.createdAt,
          payload: {
            id: shell.activeRunId,
            threadId: shell.id,
            ordinal: 1,
            providerInstanceId: shell.providerInstanceId,
            modelSelection: shell.modelSelection,
            providerThreadId: null,
            userMessageId: MessageId.make(`msg:core:${index}`),
            rootNodeId: null,
            activeAttemptId: null,
            status: "running",
            requestedAt: shell.createdAt,
            startedAt: null,
            completedAt: null,
            checkpointId: null,
            contextHandoffId: null,
          },
        };
        return [threadEvent, runEvent];
      });
      yield* eventSink.write({ events });
    }),
  );

const layerCoreSupport = (options: CoreSupportOptions = {}) => {
  const layerBase = McpToolkitSupport.makeMcpTestBaseLayer({
    ...(options.adapterRegistry ? { adapterRegistry: options.adapterRegistry } : {}),
    prefix: options.prefix ?? "t3-mcp-core-",
    name: "mcp-core",
    environmentDescriptor: {
      environmentId,
      label: "Test",
      platform: { os: "linux", arch: "x64" },
      serverVersion: "0.0.0",
      capabilities: { repositoryIdentity: false },
    },
  });
  const layerSupport = seedThreadsLayer(options.seedThreads ?? []).pipe(
    Layer.provideMerge(layerBase),
  );
  const layerThreads =
    options.wrapThreads === undefined
      ? Layer.empty
      : Layer.effect(
          ThreadManagement.ThreadManagementService,
          Effect.map(ThreadManagement.ThreadManagementService, (real) =>
            ThreadManagement.ThreadManagementService.of({
              ...real,
              ...options.wrapThreads!(real),
            }),
          ),
        ).pipe(Layer.provide(layerSupport));
  const layerScheduledTasks =
    options.wrapScheduledTasks === undefined
      ? Layer.empty
      : Layer.effect(
          ScheduledTaskService.ScheduledTaskService,
          Effect.map(ScheduledTaskService.ScheduledTaskService, (real) =>
            ScheduledTaskService.ScheduledTaskService.of({
              ...real,
              ...options.wrapScheduledTasks!(real),
            }),
          ),
        ).pipe(Layer.provide(layerSupport));
  const layerProjects =
    options.wrapProjects === undefined
      ? Layer.empty
      : Layer.effect(
          ProjectService.ProjectService,
          Effect.map(ProjectService.ProjectService, (real) =>
            ProjectService.ProjectService.of({
              ...real,
              ...options.wrapProjects!(real),
            }),
          ),
        ).pipe(Layer.provide(layerSupport));

  return Layer.mergeAll(
    layerSupport,
    layerThreads,
    layerScheduledTasks,
    layerProjects,
    DocumentText.layer.pipe(Layer.provide(layerSupport)),
    FetchHttpClient.layer,
  );
};

const layerThreadServer = (options: CoreSupportOptions = {}) =>
  McpHttpServer.layerThreadToolkit.pipe(
    Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
    Layer.provide(layerCoreSupport(options)),
  );

const layerOrchestratorServer = (options: CoreSupportOptions = {}) =>
  McpHttpServer.layerOrchestratorToolkit.pipe(
    Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
    Layer.provide(layerCoreSupport(options)),
  );

it.effect("checks capability through the production registration", () =>
  Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    expect(server.tools.some(({ tool }) => tool.name === "t3_thread_organize")).toBe(true);
    const result = yield* server
      .callTool({ name: "t3_thread_organize", arguments: { action: "pin" } })
      .pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, {
          ...scope,
          capabilities: new Set<never>(),
        }),
        Effect.provideService(McpSchema.McpServerClient, client),
      );
    expect(declaredFailure(result)).toMatchObject({ code: "capability_denied" });
    expect(result.isError).toBe(true);
    expect(result.structuredContent).toBeUndefined();
  }).pipe(
    Effect.provide(
      layerThreadServer({ seedThreads: [McpToolAccessTestkit.liveThreadShell(threadId)] }),
    ),
  ),
);

it("bounds public command rejections and redacts internal dispatch causes", () => {
  const command = { commandId: CommandId.make("mcp-core-command"), commandType: "thread.settle" };
  expect(
    dispatchFailure(new OrchestratorDispatchError({ ...command, cause: "🙂".repeat(1001) }))
      .message,
  ).toBe("🙂".repeat(1000));
  expect(
    dispatchFailure(
      new OrchestratorCommandRejectedError({ ...command, cause: "Run is not queued." }),
    ).message,
  ).toBe("Run is not queued.");
  const busy = new OrchestratorProviderSelectionBusyError({
    commandId: command.commandId,
    threadId,
  });
  expect(dispatchFailure(busy)).toMatchObject({ code: "invalid_request", message: busy.message });
  for (const cause of [
    undefined,
    "",
    new Error("private-storage-path"),
    { message: "private-storage-path" },
  ]) {
    expect(dispatchFailure(new OrchestratorDispatchError({ ...command, cause }))).toMatchObject({
      code: "orchestration_error",
      message: "The operation could not be completed.",
    });
    expect(
      dispatchFailure(new OrchestratorCommandRejectedError({ ...command, cause })),
    ).toMatchObject({
      code: "orchestration_error",
      message: "The operation could not be completed.",
    });
  }
  expect(
    dispatchFailure(new OrchestratorProjectionError({ threadId, cause: "private-storage-path" })),
  ).toMatchObject({
    code: "orchestration_error",
    message: "The operation could not be completed.",
  });
});

it.effect("returns an HTML render reference that Codex and Claude tool rows both carry", () =>
  Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const result = yield* server
      .callTool({
        name: "html_render",
        arguments: { html: "<p>Revenue</p>", title: "Revenue", height: 240 },
      })
      .pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
        Effect.provideService(McpSchema.McpServerClient, client),
      );
    const reference = htmlRenderFromToolItem({
      toolName: "t3-code.html_render",
      output: result.structuredContent,
    });
    expect(reference).toMatchObject({ title: "Revenue", height: 240 });
    expect(
      htmlRenderFromToolItem({ toolName: "mcp__t3-code__html_render", output: result.content }),
    ).toEqual(reference);
    // Only a full-access thread may have the server read a file for it.
    const byPath = (name: string, caller: McpInvocationContext.McpInvocationScope) =>
      server
        .callTool({
          name,
          arguments: {
            path: "/t3-missing-dir/revenue.html",
            ...(name === "html_render" ? { title: "Revenue", height: 240 } : {}),
          },
        })
        .pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, caller),
          Effect.provideService(McpSchema.McpServerClient, client),
          // html_preview reports failures as plain text, html_render as a declared failure.
          Effect.map((result) => (result.isError ? JSON.stringify(result.content) : undefined)),
        );
    const fullAccess = { ...scope, thread: { ...scope.thread!, threadId: fullAccessThreadId } };
    for (const name of ["html_preview", "html_render"]) {
      expect(yield* byPath(name, scope), name).toContain("only full-access threads");
      expect(yield* byPath(name, fullAccess), name).toContain("does not exist");
    }
    // Inlining a local image is a read the server does for the caller as well, however the
    // reference is spelled.
    const withLocalImage = (
      name: string,
      caller: McpInvocationContext.McpInvocationScope,
      html: string,
    ) =>
      server
        .callTool({
          name,
          arguments: {
            html,
            ...(name === "html_render" ? { title: "Revenue", height: 240 } : {}),
          },
        })
        .pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, caller),
          Effect.provideService(McpSchema.McpServerClient, client),
          Effect.map((result) => (result.isError ? JSON.stringify(result.content) : undefined)),
        );
    const localImagePages = [
      '<img src="/t3-missing-dir/private.png">',
      '<p title="<head>">"/t3-missing-dir/private.png"</p>',
    ];
    for (const name of ["html_preview", "html_render"]) {
      for (const html of localImagePages) {
        expect(yield* withLocalImage(name, scope, html), `${name}: ${html}`).toContain(
          "Only full-access threads may pass a local image path",
        );
      }
    }
    expect(yield* withLocalImage("html_render", fullAccess, localImagePages[0]!)).toContain(
      "could not be read: /t3-missing-dir/private.png",
    );
  }).pipe(
    Effect.provide(
      McpHttpServer.layerHtmlToolkit.pipe(
        Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
        Layer.provide(McpProviderSessions.layer),
        Layer.provide(ThreadViewers.layer),
        Layer.provide(PreviewBrowser.layer),
        Layer.provide(
          layerCoreSupport({
            prefix: "t3-mcp-html-render-",
            seedThreads: [
              McpToolAccessTestkit.liveThreadShell(threadId, {
                runtimeMode: "approval-required",
                activeRunId: RunId.make("mcp-core-run"),
              }),
              McpToolAccessTestkit.liveThreadShell(fullAccessThreadId, {
                runtimeMode: "full-access",
                activeRunId: RunId.make("mcp-core-full-run"),
              }),
            ],
          }),
        ),
      ),
    ),
  ),
);

it.effect("captures send_to_user results for providers that drop MCP outputs", () =>
  Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const mcpSessions = yield* McpProviderSessions.McpProviderSessions;
    const draft = "### Status\n\nAll checks passed.";
    const result = yield* server
      .callTool({ name: "send_to_user", arguments: { message: draft } })
      .pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
        Effect.provideService(McpSchema.McpServerClient, client),
      );
    expect(result.isError).not.toBe(true);
    expect(yield* mcpSessions.takeToolResult(threadId, "send_to_user", { message: draft })).toEqual(
      { sentMessage: draft },
    );
    expect(yield* mcpSessions.takeToolResult(threadId, "send_to_user", { message: draft })).toBe(
      undefined,
    );

    const invalid = yield* server
      .callTool({ name: "send_to_user", arguments: { message: "" } })
      .pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
        Effect.provideService(McpSchema.McpServerClient, client),
        Effect.flip,
      );
    expect(invalid).toMatchObject({ _tag: "InvalidParams" });
    expect(yield* mcpSessions.takeToolResult(threadId, "send_to_user", { message: "" })).toEqual({
      isError: true,
    });
  }).pipe(
    Effect.provide(
      McpHttpServer.layerMessageToolkit.pipe(
        Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
        Layer.provideMerge(McpProviderSessions.layer),
        Layer.provide(
          layerCoreSupport({ seedThreads: [McpToolAccessTestkit.liveThreadShell(threadId)] }),
        ),
      ),
    ),
  ),
);

it.effect("posts a durable question using the calling provider session", () => {
  const dispatched: OrchestrationV2ServerCommand[] = [];
  return Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const ask = server
      .callTool({
        name: "request_user_input_async",
        arguments: {
          questions: [
            {
              header: "Plan",
              question: "Proceed?",
              options: [{ label: "Approve", preview: "![Mockup](/tmp/mockup.png)" }],
            },
          ],
        },
      })
      .pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
        Effect.provideService(McpSchema.McpServerClient, client),
      );
    const result = yield* ask;
    expect(result.isError).not.toBe(true);
    expect(result.structuredContent).toMatchObject({
      message: expect.stringContaining("End your turn"),
    });
    expect(dispatched).toMatchObject([
      {
        type: "runtime-request.ask",
        threadId,
        mcpCredentialId: scope.thread?.providerSessionId,
        questions: [
          {
            id: "question-1",
            header: "Plan",
            question: "Proceed?",
            options: [
              { label: "Approve", description: "Approve", preview: "![Mockup](/tmp/mockup.png)" },
            ],
            allowCustomAnswer: true,
          },
        ],
      },
    ]);

    // On usa-rs a Plan card waits for the end of its turn, and a cut-off turn loses it (AI-829).
    expect(result.structuredContent).not.toMatchObject({
      message: expect.stringContaining("the card is lost"),
    });
    // oxlint-disable-next-line effecttsgo/process-env-in-effect -- t4 runtime helper
    const previous = process.env.T4_CLIENT;
    // oxlint-disable-next-line effecttsgo/process-env-in-effect -- t4 runtime helper
    process.env.T4_CLIENT = "usa-rs";
    const held = yield* ask.pipe(
      Effect.ensuring(
        Effect.sync(() => {
          // oxlint-disable-next-line effecttsgo/process-env-in-effect -- t4 runtime helper
          if (previous === undefined) delete process.env.T4_CLIENT;
          // oxlint-disable-next-line effecttsgo/process-env-in-effect -- t4 runtime helper
          else process.env.T4_CLIENT = previous;
        }),
      ),
    );
    expect(held.structuredContent).toMatchObject({
      message: expect.stringMatching(
        /when this turn ends.*the card is lost.*ask it again. End your turn now/,
      ),
    });
  }).pipe(
    Effect.provide(
      McpHttpServer.layerMessageToolkit.pipe(
        Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
        Layer.provide(NodeCrypto.layer),
        Layer.provide(
          Layer.mock(ProjectService.ProjectService)({
            getById: () => Effect.succeedNone,
          }),
        ),
        Layer.provide(
          Layer.mock(ThreadManagement.ThreadManagementService)({
            getThreadShell: (id) => Effect.succeed(McpToolAccessTestkit.liveThreadShell(id)),
            dispatch: (command) =>
              Effect.sync(() => {
                dispatched.push(command);
                return { sequence: 1, storedEvents: [] };
              }),
          }),
        ),
      ),
    ),
  );
});

it.effect(
  "withdraw_question cancels open message-mode question and secret cards without recording a user answer (AI-561, AI-708)",
  () => {
    const dispatched: OrchestrationV2ServerCommand[] = [];
    const openMsgId = RuntimeRequestId.make("req-msg-open");
    const openLiveId = RuntimeRequestId.make("req-live-open");
    const openSecretId = TurnItemId.make("turn-item:secret-request:open-1");
    let posted = true;
    return Effect.gen(function* () {
      const server = yield* McpServer.McpServer;
      const call = (args: Record<string, unknown>) =>
        server
          .callTool({ name: "withdraw_question", arguments: args })
          .pipe(
            Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
            Effect.provideService(McpSchema.McpServerClient, client),
          );

      // Refuses live blocking questions.
      const liveRefused = yield* call({ requestId: openLiveId });
      expect(liveRefused.isError).toBe(true);
      expect(declaredFailure(liveRefused)).toMatchObject({ code: "invalid_request" });

      // Withdraws a specific open secret_request card by its TurnItemId.
      const secretOnly = yield* call({
        requestId: openSecretId,
        reason: "Obsolete secret card",
      });
      expect(secretOnly.isError).not.toBe(true);
      expect(secretOnly.structuredContent).toMatchObject({
        withdrawn: true,
        requestIds: [openSecretId],
      });
      expect(dispatched).toMatchObject([
        {
          type: "runtime-request.withdraw",
          threadId,
          requestId: openSecretId,
          reason: "Obsolete secret card",
        },
      ]);

      // Withdraws both open message-mode question and secret cards when requestId is omitted.
      const withdrawn = yield* call({ reason: "Duplicate card" });
      expect(withdrawn.isError).not.toBe(true);
      expect(withdrawn.structuredContent).toMatchObject({
        withdrawn: true,
        requestIds: [openMsgId, openSecretId],
      });
      expect(dispatched.at(-1)).toMatchObject({
        type: "runtime-request.withdraw",
        threadId,
        reason: "Duplicate card",
      });

      // Missing requestId returns withdrawn: false cleanly without dispatching.
      const missing = yield* call({ requestId: RuntimeRequestId.make("req-missing") });
      expect(missing.isError).not.toBe(true);
      expect(missing.structuredContent).toMatchObject({ withdrawn: false, requestIds: [] });
      expect(dispatched).toHaveLength(2);

      // AI-888: a Plan card held until the turn ends is not among the open ones.
      posted = false;
      const held = yield* call({});
      expect(held.structuredContent).toMatchObject({ withdrawn: false, requestIds: [] });
      expect(dispatched).toHaveLength(3);
    }).pipe(
      Effect.provide(
        McpHttpServer.layerMessageToolkit.pipe(
          Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
          Layer.provide(NodeCrypto.layer),
          Layer.provide(
            Layer.mock(ProjectService.ProjectService)({
              getById: () => Effect.succeedNone,
            }),
          ),
          Layer.provide(
            Layer.mock(ThreadManagement.ThreadManagementService)({
              getThreadShell: (id) => Effect.succeed(McpToolAccessTestkit.liveThreadShell(id)),
              getThreadRecords: () =>
                Effect.sync(
                  () =>
                    ({
                      ...McpToolAccessTestkit.idleThreadProjection(
                        McpToolAccessTestkit.liveThreadShell(threadId),
                      ),
                      runtimeRequests: !posted
                        ? []
                        : [
                            {
                              id: openMsgId,
                              nodeId: NodeId.make("node-msg"),
                              kind: "user_input",
                              status: "pending",
                              createdAt: McpToolAccessTestkit.liveThreadShell(threadId).createdAt,
                              resolvedAt: null,
                              providerTurnId: null,
                              nativeRequestRef: null,
                              responseCapability: { type: "message" },
                            },
                            {
                              id: openLiveId,
                              nodeId: NodeId.make("node-live"),
                              kind: "user_input",
                              status: "pending",
                              createdAt: McpToolAccessTestkit.liveThreadShell(threadId).createdAt,
                              resolvedAt: null,
                              providerTurnId: null,
                              nativeRequestRef: null,
                              responseCapability: {
                                type: "live",
                                providerSessionId: scope.thread!.providerSessionId,
                              },
                            },
                          ],
                      turnItems: !posted
                        ? []
                        : [
                            {
                              id: openSecretId,
                              threadId,
                              runId: null,
                              nodeId: null,
                              providerThreadId: null,
                              providerTurnId: null,
                              nativeItemRef: null,
                              parentItemId: null,
                              ordinal: 1,
                              status: "waiting",
                              title: "API Key",
                              startedAt: McpToolAccessTestkit.liveThreadShell(threadId).createdAt,
                              completedAt: null,
                              updatedAt: McpToolAccessTestkit.liveThreadShell(threadId).createdAt,
                              type: "secret_request",
                              label: "API Key",
                              reason: "Needed for deploy",
                              secretStatus: "pending",
                            },
                          ],
                    }) as never,
                ),
              dispatch: (command) =>
                Effect.sync(() => {
                  dispatched.push(command);
                  return { sequence: dispatched.length, storedEvents: [] };
                }),
            }),
          ),
        ),
      ),
    );
  },
);

it.effect("refuses request_user_input_async when T4_CODEX_ASK_GUARD denies the card", () => {
  const dispatched: OrchestrationV2ServerCommand[] = [];
  return Effect.gen(function* () {
    const fileSystem = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const dir = yield* fileSystem.makeTempDirectoryScoped({ prefix: "t4-mcp-ask-guard-" });
    const hook = path.join(dir, "ui-gate");
    yield* fileSystem.writeFileString(
      hook,
      `#!/usr/bin/env node
const data = JSON.parse(require("node:fs").readFileSync(0, "utf8"));
if ((data.tool_input?.questions ?? []).some((q) => q.header === "UI")) {
  process.stdout.write(JSON.stringify({
    hookSpecificOutput: { permissionDecision: "deny", permissionDecisionReason: "missing ui-proof in " + (data.cwd ?? "") },
  }));
}
`,
    );
    yield* fileSystem.chmod(hook, 0o755);
    // oxlint-disable-next-line effecttsgo/process-env-in-effect -- t4 runtime helper
    const previous = process.env.T4_CODEX_ASK_GUARD;
    // oxlint-disable-next-line effecttsgo/process-env-in-effect -- t4 runtime helper
    process.env.T4_CODEX_ASK_GUARD = hook;
    yield* Effect.addFinalizer(() =>
      Effect.sync(() => {
        // oxlint-disable-next-line effecttsgo/process-env-in-effect -- t4 runtime helper
        if (previous === undefined) delete process.env.T4_CODEX_ASK_GUARD;
        // oxlint-disable-next-line effecttsgo/process-env-in-effect -- t4 runtime helper
        else process.env.T4_CODEX_ASK_GUARD = previous;
      }),
    );
    const server = yield* McpServer.McpServer;
    const result = yield* server
      .callTool({
        name: "request_user_input_async",
        arguments: {
          questions: [{ header: "UI", question: "Ship screen?", options: [{ label: "Approve" }] }],
        },
      })
      .pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
        Effect.provideService(McpSchema.McpServerClient, client),
      );
    expect(result.isError).toBe(true);
    expect(declaredFailure(result)).toMatchObject({
      code: "invalid_request",
      message: expect.stringContaining("/t3/worktrees/ui-card-test"),
    });
    expect(dispatched).toEqual([]);
  }).pipe(
    Effect.scoped,
    Effect.provide(
      McpHttpServer.layerMessageToolkit.pipe(
        Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
        Layer.provide(NodeCrypto.layer),
        Layer.provideMerge(NodeServices.layer),
        Layer.provide(
          Layer.mock(ProjectService.ProjectService)({
            getById: () => Effect.succeedNone,
          }),
        ),
        Layer.provide(
          Layer.mock(ThreadManagement.ThreadManagementService)({
            getThreadShell: (id) =>
              Effect.succeed({
                ...McpToolAccessTestkit.liveThreadShell(id),
                worktreePath: "/t3/worktrees/ui-card-test",
              }),
            dispatch: (command) =>
              Effect.sync(() => {
                dispatched.push(command);
                return { sequence: 1, storedEvents: [] };
              }),
          }),
        ),
      ),
    ),
  );
});

it.effect("rejects an unknown organize target instead of archiving the calling thread", () => {
  const dispatched: Array<unknown> = [];
  return Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const outcome = yield* server
      .callTool({
        name: "t3_thread_organize",
        arguments: { action: "archive", threadIds: ["other-thread"] },
      })
      .pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
        Effect.provideService(McpSchema.McpServerClient, client),
        Effect.result,
      );
    expect(dispatched).toEqual([]);
    expect(outcome).toMatchObject({
      _tag: "Failure",
      failure: { message: expect.stringContaining('Unknown argument "threadIds"') },
    });
  }).pipe(
    Effect.provide(
      layerThreadServer({
        seedThreads: [McpToolAccessTestkit.liveThreadShell(threadId)],
        wrapThreads: (real) => ({
          dispatch: (command) =>
            Effect.sync(() => {
              dispatched.push(command);
            }).pipe(Effect.andThen(real.dispatch(command))),
        }),
      }),
    ),
  );
});

it.effect("snoozes a thread indefinitely when an agent gives no wake time", () => {
  const dispatched: Array<unknown> = [];
  return Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const result = yield* server
      .callTool({ name: "t3_thread_organize", arguments: { action: "snooze" } })
      .pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
        Effect.provideService(McpSchema.McpServerClient, client),
      );
    expect(result.content).toEqual([
      { type: "text", text: expect.not.stringContaining("snooze requires snoozedUntil") },
    ]);
    expect(dispatched).toMatchObject([
      { type: "thread.snooze", snoozedUntil: "9999-12-31T23:59:59.000Z" },
    ]);
  }).pipe(
    Effect.provide(
      layerThreadServer({
        seedThreads: [McpToolAccessTestkit.liveThreadShell(threadId)],
        wrapThreads: (real) => ({
          dispatch: (command) =>
            Effect.sync(() => {
              dispatched.push(command);
            }).pipe(Effect.andThen(real.dispatch(command))),
        }),
      }),
    ),
  );
});

it.effect(
  "a thread the user kept open refuses settle and archive until it is lifted (AI-167)",
  () => {
    const dispatched: Array<unknown> = [];
    const kept = new Map<string, T4Store.T4KeepOpen>([
      [threadId, { at: "2026-11-29T23:00:00.000Z", by: "user" }],
    ]);
    const store = Layer.mock(T4Store.T4Store)({
      keepOpen: () => Effect.succeed(new Map(kept)),
      setKeepOpen: (threadId, value) =>
        Effect.sync(() => (value === null ? kept.delete(threadId) : kept.set(threadId, value))),
      clearSettleRequest: () => Effect.void,
    });
    return Effect.gen(function* () {
      const server = yield* McpServer.McpServer;
      const call = (action: string) =>
        server
          .callTool({ name: "t3_thread_organize", arguments: { action } })
          .pipe(
            Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
            Effect.provideService(McpSchema.McpServerClient, client),
          );
      for (const action of ["settle", "archive"]) {
        const refused = yield* call(action);
        expect(refused.isError).toBe(true);
        expect(JSON.stringify(refused.content)).toContain(
          "the user asked to keep this thread open",
        );
      }
      expect(dispatched).toEqual([]);
      yield* call("allow_settle");
      expect(kept.size).toBe(0);
      yield* call("archive");
      expect(dispatched).toMatchObject([{ type: "thread.archive" }]);
    }).pipe(
      Effect.provide(
        McpHttpServer.layerThreadToolkit.pipe(
          Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
          Layer.provideMerge(store),
          Layer.provide(
            Layer.merge(
              layerCoreSupport({
                seedThreads: [McpToolAccessTestkit.liveThreadShell(threadId)],
                wrapThreads: () => ({
                  getThreadShell: (id) => Effect.succeed(McpToolAccessTestkit.liveThreadShell(id)),
                  getProjectThreadRecords: ({ threadId: id }) =>
                    Effect.succeed(
                      McpToolAccessTestkit.idleThreadProjection(
                        McpToolAccessTestkit.liveThreadShell(id),
                      ),
                    ),
                  dispatch: (command) => {
                    dispatched.push(command);
                    return Effect.succeed({ sequence: 1 } as never);
                  },
                }),
              }),
              store,
            ),
          ),
        ),
      ),
    );
  },
);

it.effect("keeps unexpected handler defects private through the production registration", () =>
  Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const result = yield* server
      .callTool({ name: "t3_thread_organize", arguments: { action: "pin" } })
      .pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
        Effect.provideService(McpSchema.McpServerClient, client),
      );
    expect(result.isError).toBe(true);
    expect(result.structuredContent).toBeUndefined();
    expect(result.content).toEqual([
      { type: "text", text: "Tool execution failed due to an internal server error." },
    ]);
  }).pipe(
    Effect.provide(
      layerThreadServer({
        wrapThreads: () => ({
          getThreadShell: () => Effect.die(new Error("private-storage-path")),
        }),
      }),
    ),
  ),
);

it("keeps MCP preference output allowlisted and Unicode-bounded", () => {
  const settings = {
    ...DEFAULT_SERVER_SETTINGS,
    privateCredential: "must-not-escape",
    sourceControlWritingStyle: {
      ...DEFAULT_SERVER_SETTINGS.sourceControlWritingStyle,
      customInstructions: "🙂".repeat(4001),
    },
  };
  const result = EnvironmentHandlers.preferences(settings);
  expect(result).not.toHaveProperty("privateCredential");
  expect(result).not.toHaveProperty("providers");
  expect(result.sourceControlWritingStyle).toMatchObject({
    customInstructions: "🙂".repeat(4000),
    truncated: true,
  });
});

it.effect("resolves reused attachment references from stored metadata", () =>
  Effect.gen(function* () {
    const stored = ChatImageAttachment.make({
      type: "image",
      id: "owned-image",
      name: "original.png",
      mimeType: "image/png",
      sizeBytes: 12,
      source: {
        kind: "snap-shot",
        capturedAt: "2026-09-10T00:00:00.000Z",
        appName: "Terminal",
        windowTitle: "Test",
        accessibility: { format: "flat-text", text: "Stored context", truncated: false },
      },
    });
    const forged = yield* decodeMcpAttachmentInput({
      type: "image",
      id: stored.id,
      name: "changed.jpg",
      mimeType: "image/jpeg",
      sizeBytes: 99,
    });
    const result = yield* AttachmentHandlers.resolveAttachmentReferences([forged], [stored]);
    expect(result).toEqual([stored]);
    const failure = yield* AttachmentHandlers.resolveAttachmentReferences(
      [{ ...forged, id: "other-image" }],
      [stored],
    ).pipe(Effect.flip);
    expect(failure.code).toBe("invalid_request");
  }),
);

it.effect(
  "a client caller targets any thread within its ceiling and cannot act as a thread",
  () => {
    const otherThreadId = ThreadId.make("other-project-thread");
    return Effect.gen(function* () {
      const server = yield* McpServer.McpServer;
      const call = (
        name: string,
        args: Record<string, unknown>,
        invocation: McpInvocationContext.McpInvocationScope,
      ) =>
        server
          .callTool({ name, arguments: args })
          .pipe(
            Effect.provideService(McpInvocationContext.McpInvocationContext, invocation),
            Effect.provideService(McpSchema.McpServerClient, client),
          );

      const untargeted = yield* call("t3_thread_organize", { action: "pin" }, clientScope("auto"));
      expect(declaredFailure(untargeted)).toMatchObject({ code: "target_required" });

      const pinned = yield* call(
        "t3_thread_organize",
        { action: "pin", threadId: otherThreadId },
        clientScope("auto"),
      );
      expect(pinned.isError).toBe(false);
      expect(pinned.structuredContent).toMatchObject({ sequence: expect.any(Number) });

      const aboveCeiling = yield* call(
        "t3_thread_organize",
        { action: "pin", threadId: otherThreadId },
        clientScope("approval-required"),
      );
      expect(declaredFailure(aboveCeiling)).toMatchObject({
        code: "runtime_mode_escalation_denied",
      });

      const forked = yield* call(
        "t3_thread_transfer",
        { action: "fork", sourcePoint: { type: "latest_stable" } },
        clientScope("auto"),
      );
      expect(declaredFailure(forked)).toMatchObject({ code: "target_required" });
    }).pipe(
      Effect.provide(
        layerThreadServer({
          seedThreads: [
            {
              ...McpToolAccessTestkit.liveThreadShell(otherThreadId, { runtimeMode: "auto" }),
              projectId: ProjectId.make("other-project"),
            },
          ],
        }),
      ),
    );
  },
);

it.effect("a read-only client reads threads and is refused every write before it runs", () => {
  const otherThreadId = ThreadId.make("other-project-thread");
  const dispatched: Array<string> = [];
  return Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const call = (name: string, args: Record<string, unknown>) =>
      server
        .callTool({ name, arguments: args })
        .pipe(
          Effect.provideService(
            McpInvocationContext.McpInvocationContext,
            clientScope("read-only"),
          ),
          Effect.provideService(McpSchema.McpServerClient, client),
        );

    const configuration = yield* call("t3_thread_configure", {
      threadId: otherThreadId,
    });
    expect(configuration.isError).toBe(false);
    expect(configuration.structuredContent).toMatchObject({ runtimeMode: "auto" });

    const pinned = yield* call("t3_thread_organize", {
      action: "pin",
      threadId: otherThreadId,
    });
    expect(declaredFailure(pinned)).toMatchObject({ code: "capability_denied" });
    expect(dispatched).toEqual([]);

    const configure = yield* call("t3_thread_configure", {
      threadId: otherThreadId,
      modelSelection: { instanceId: "codex", model: "gpt-5" },
    });
    expect(declaredFailure(configure)).toMatchObject({ code: "capability_denied" });
    expect(dispatched).toEqual([]);
  }).pipe(
    Effect.provide(
      layerThreadServer({
        seedThreads: [
          {
            ...McpToolAccessTestkit.liveThreadShell(otherThreadId, { runtimeMode: "auto" }),
            projectId: ProjectId.make("other-project"),
          },
        ],
        wrapThreads: (real) => ({
          dispatch: (command) =>
            Effect.sync(() => {
              dispatched.push(command.type);
            }).pipe(Effect.andThen(real.dispatch(command))),
        }),
      }),
    ),
  );
});

it.effect("only a full-access client may change a thread's own agent mode", () => {
  const agentThreadId = ThreadId.make("agent-thread");
  const picks: Array<unknown> = [];
  return Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const configure = (access: "approval-required" | "full-access", mode: string) =>
      server
        .callTool({
          name: "t3_thread_configure",
          arguments: {
            threadId: agentThreadId,
            modelSelection: {
              instanceId: "acp-agent",
              model: "default",
              options: [{ id: "_t3/session-mode", value: mode }],
            },
          },
        })
        .pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, clientScope(access)),
          Effect.provideService(McpSchema.McpServerClient, client),
        );

    expect(declaredFailure(yield* configure("approval-required", "yolo"))).toMatchObject({
      code: "runtime_mode_escalation_denied",
    });
    expect(picks).toEqual([]);

    // The mode the thread already runs in can be sent again.
    expect((yield* configure("approval-required", "ask")).isError).toBe(false);
    expect((yield* configure("full-access", "yolo")).isError).toBe(false);
    expect(picks).toHaveLength(2);
  }).pipe(
    Effect.provide(
      layerThreadServer({
        seedThreads: [
          {
            ...McpToolAccessTestkit.liveThreadShell(agentThreadId, {
              runtimeMode: "approval-required",
              interactionMode: "default",
              activeRunId: null,
            }),
            projectId: ProjectId.make("project"),
            providerInstanceId: ProviderInstanceId.make("acp-agent"),
            modelSelection: {
              instanceId: ProviderInstanceId.make("acp-agent"),
              model: "default",
              options: [{ id: "_t3/session-mode", value: "ask" }],
            },
          },
        ],
        wrapThreads: (real) => ({
          dispatch: (command) =>
            "modelSelection" in command
              ? Effect.sync(() => {
                  picks.push(command.modelSelection);
                  return { sequence: 7, storedEvents: [] };
                })
              : real.dispatch(command),
        }),
      }),
    ),
  );
});

// t4 fork (AI-515): told "use Codex", a PM switched nine threads onto the release manager's model.
it.effect("an agent switches a thread only onto a model the user chose", () =>
  Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const codex = ProviderInstanceId.make("codex");
    const astra = { instanceId: codex, model: "gpt-6.3-astra" };
    const sol = { instanceId: codex, model: "gpt-6.2-sol" };
    const neon = { instanceId: ProviderInstanceId.make("antigravity"), model: "gemini-4-neon" };
    const opus = { instanceId: ProviderInstanceId.make("claudeAgent"), model: "claude-opus-5-5" };
    const picks: Array<unknown> = [];
    const configure = (modelSelection: Record<string, unknown>) =>
      server
        .callTool({
          name: "t3_thread_configure",
          arguments: { threadId: "worker-thread", modelSelection },
        })
        .pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, scope),
          Effect.provideService(McpSchema.McpServerClient, client),
          Effect.provideService(T4Config.T4ServerConfig, {
            ...T4Config.defaultT4ServerConfig,
            releaseManagerModel: sol,
            launchPresets: { codex: astra, claude: opus },
          }),
          Effect.provide(ServerSettings.layerTest({ defaultModelSelection: neon })),
          Effect.provideService(
            ThreadManagement.ThreadManagementService,
            ThreadManagement.ThreadManagementService.of({
              getThreadShell: (id: string) =>
                Effect.succeed(
                  (id === threadId
                    ? {
                        id: threadId,
                        projectId: "project",
                        providerInstanceId: codex,
                        activeRunId: "run-pm",
                        archivedAt: null,
                        modelSelection: { ...astra, options: [] },
                        runtimeMode: "full-access",
                        interactionMode: "default",
                        deletedAt: null,
                      }
                    : {
                        id: ThreadId.make("worker-thread"),
                        projectId: "project",
                        runtimeMode: "full-access",
                        interactionMode: "default",
                        deletedAt: null,
                      }) as never,
                ),
              getProjectThreadRecords: () =>
                Effect.succeed({
                  thread: {
                    id: ThreadId.make("worker-thread"),
                    projectId: "project",
                    providerInstanceId: "antigravity",
                    modelSelection: {
                      ...neon,
                      options: [{ id: "thought_level", value: "xhigh" }],
                    },
                    runtimeMode: "full-access",
                    interactionMode: "default",
                    deletedAt: null,
                  },
                } as never),
              dispatch: (command: { readonly modelSelection?: unknown }) =>
                Effect.sync(() => {
                  picks.push(command.modelSelection);
                  return { sequence: 7 } as never;
                }),
            } as never),
          ),
        );

    const releaseManagers = yield* configure({ ...sol, options: { reasoningEffort: "high" } });
    expect(declaredFailure(releaseManagers)).toMatchObject({ code: "invalid_request" });
    expect(JSON.stringify(declaredFailure(releaseManagers))).toContain(
      "gpt-6.2-sol (codex) is not one of the models the user set",
    );
    expect(JSON.stringify(declaredFailure(releaseManagers))).toContain(
      "the thread's current model gemini-4-neon (antigravity)",
    );
    expect(
      declaredFailure(yield* configure({ instanceId: "codex", model: "gpt-6.1-terra" })),
    ).toMatchObject({ code: "invalid_request" });
    expect(picks).toEqual([]);

    // A preset, the caller's own model and new options on the thread's current model pass.
    expect((yield* configure({ ...opus, options: { effort: "xhigh" } })).isError).toBe(false);
    expect((yield* configure({ ...astra, options: { reasoningEffort: "high" } })).isError).toBe(
      false,
    );
    expect((yield* configure({ ...neon, options: { thought_level: "high" } })).isError).toBe(false);
    expect(picks).toHaveLength(3);
  }).pipe(Effect.provide(layerThreadServer())),
);

it.effect("hides act-as-caller tools from a client caller", () =>
  Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const error = yield* server
      .callTool({
        name: "delegate_task",
        arguments: { task: "Review", mode: "async" },
      })
      .pipe(
        Effect.flip,
        Effect.provideService(
          McpInvocationContext.McpInvocationContext,
          clientScope("full-access"),
        ),
        Effect.provideService(McpSchema.McpServerClient, client),
      );
    expect(error.message).toContain("Tool 'delegate_task' not found");
  }).pipe(Effect.provide(layerOrchestratorServer())),
);

function scheduledTask(id: string, runtimeMode: "auto" | "full-access"): ScheduledTask {
  return {
    id: ScheduledTaskId.make(id),
    title: id,
    prompt: "Check the build",
    enabled: true,
    projectId: ProjectId.make("project-a"),
    threadId: null,
    sendMode: "queue",
    schedule: { type: "interval", everyMs: 3_600_000 },
    workspaceStrategy: {
      type: "worktree",
      baseRef: GitRefName.make("main"),
      startFromOrigin: true,
    },
    modelSelection: { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5" },
    runtimeMode,
    interactionMode: "default",
    createdBy: "user",
    creationSource: "web",
    nextRunAt: null,
    lastRunStatus: "never",
    lastRunAt: null,
    lastRunError: null,
    runCount: 0,
    createdAt: "2026-10-01T00:00:00.000Z",
    updatedAt: "2026-10-01T00:00:00.000Z",
  };
}

it.effect("a caller cannot rewrite a scheduled task that runs above its own modes", () => {
  const upserts: Array<unknown> = [];
  return Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const call = (name: string, args: Record<string, unknown>) =>
      server
        .callTool({ name, arguments: args })
        .pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, clientScope("auto")),
          Effect.provideService(McpSchema.McpServerClient, client),
        );
    const update = yield* call("schedule_task", {
      scheduledTaskId: "task-full-access",
      prompt: "Run something else",
    });
    expect(declaredFailure(update)).toMatchObject({ code: "runtime_mode_escalation_denied" });
    const remove = yield* call("delete_scheduled_task", { scheduledTaskId: "task-full-access" });
    expect(declaredFailure(remove)).toMatchObject({ code: "runtime_mode_escalation_denied" });
    const allowed = yield* call("schedule_task", {
      scheduledTaskId: "task-auto",
      enabled: false,
    });
    expect(allowed.isError).toBe(false);
    const fresh = yield* call("schedule_task", {
      scheduledTaskId: "task-auto",
      freshSession: true,
    });
    expect(fresh.structuredContent).toMatchObject({ freshSession: true });
    const steering = yield* call("schedule_task", {
      scheduledTaskId: "task-auto",
      sendMode: "auto",
    });
    // Stored for when the task binds a thread; a new thread per run has no turn to steer.
    expect(upserts.at(-1)).toMatchObject({ sendMode: "auto" });
    expect(steering.structuredContent).toMatchObject({ sendMode: "queue" });
    const incomplete = yield* call("schedule_task", { prompt: "Run nightly" });
    expect(declaredFailure(incomplete)).toMatchObject({ code: "invalid_request" });
  }).pipe(
    Effect.provide(
      layerOrchestratorServer({
        wrapScheduledTasks: () => ({
          list: () =>
            Effect.succeed({
              tasks: [
                scheduledTask("task-full-access", "full-access"),
                scheduledTask("task-auto", "auto"),
              ],
            }),
          upsert: (input) =>
            Effect.sync(() => {
              upserts.push(input);
              const base = scheduledTask(input.id ?? "task-auto", "auto");
              return {
                task: {
                  ...base,
                  ...(input.title === undefined ? {} : { title: input.title }),
                  ...(input.prompt === undefined ? {} : { prompt: input.prompt }),
                  ...(input.enabled === undefined ? {} : { enabled: input.enabled }),
                  ...(input.threadId === undefined ? {} : { threadId: input.threadId }),
                  ...(input.threadMode === undefined ? {} : { threadMode: input.threadMode }),
                  ...(input.sendMode === undefined ? {} : { sendMode: input.sendMode }),
                  ...(input.workspaceStrategy === undefined
                    ? {}
                    : { workspaceStrategy: input.workspaceStrategy }),
                  ...(input.modelSelection === undefined
                    ? {}
                    : { modelSelection: input.modelSelection }),
                  ...(input.runtimeMode === undefined ? {} : { runtimeMode: input.runtimeMode }),
                  ...(input.interactionMode === undefined
                    ? {}
                    : { interactionMode: input.interactionMode }),
                },
              };
            }),
        }),
      }),
    ),
  );
});

it.effect.each([
  { toolName: "t3_thread_interrupt", args: {} },
  { toolName: "t3_thread_force_stop", args: { runId: "run:active" } },
  { toolName: "t3_workflow_stop", args: { subagentId: "workflow-coordinator" } },
])(
  "a caller cannot use $toolName on a thread that runs above its own modes",
  ({ toolName, args }) => {
    const targetThreadId = ThreadId.make("full-access-thread");
    return Effect.gen(function* () {
      const server = yield* McpServer.McpServer;
      const result = yield* server
        .callTool({
          name: toolName,
          arguments: {
            threadId: targetThreadId,
            ...args,
          },
        })
        .pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, clientScope("auto")),
          Effect.provideService(McpSchema.McpServerClient, client),
        );
      expect(declaredFailure(result)).toMatchObject({ code: "runtime_mode_escalation_denied" });
    }).pipe(
      Effect.provide(
        layerOrchestratorServer({
          seedThreads: [
            {
              ...McpToolAccessTestkit.liveThreadShell(targetThreadId, {
                runtimeMode: "full-access",
                interactionMode: "default",
                activeRunId: null,
              }),
              projectId: ProjectId.make("project-a"),
            },
          ],
          wrapThreads: () => ({
            stopWorkflow: () => Effect.die("workflow stop must not dispatch above the ceiling"),
            interruptThread: () => Effect.die("interrupt must not dispatch above the ceiling"),
            forceStopThread: () => Effect.die("force stop must not dispatch above the ceiling"),
          }),
        }),
      ),
    );
  },
);

it.effect.each(["running", "completed"] as const)(
  "t3_background_wait handles %s work from a turn Claude started before T3 started its run and reports unmatched tasks as task_not_found",
  (status) =>
    Effect.gen(function* () {
      const server = yield* McpServer.McpServer;
      const callWait = (taskIds: ReadonlyArray<string>) =>
        server.callTool({ name: "t3_background_wait", arguments: { taskIds } }).pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, {
            ...scope,
            capabilities: new Set<McpInvocationContext.McpCapability>([
              "orchestration",
              "background-wait",
            ]),
          }),
          Effect.provideService(McpSchema.McpServerClient, client),
        );
      const result = yield* callWait(["checks"]);
      expect(result.structuredContent).toEqual(
        status === "running"
          ? { matched: ["checks"], unmatched: [] }
          : {
              matched: [],
              unmatched: [],
              status: "already_completed",
              taskIds: ["checks"],
              alreadyCompleted: ["checks"],
            },
      );
      const analytics: { code?: string } = {};
      const missing = yield* callWait(["missing"]).pipe(
        Effect.provideService(ToolFailures.ToolCallFailure, analytics),
      );
      expect(declaredFailure(missing)).toMatchObject({ code: "task_not_found" });
      expect(analytics.code).toBe("task_not_found");
      const finished = yield* callWait(["finished"]).pipe(
        Effect.provideService(ToolFailures.ToolCallFailure, analytics),
      );
      // The agent reads the same failure either way; only analytics tells the two apart.
      expect(declaredFailure(finished)).toEqual(declaredFailure(missing));
      expect(analytics.code).toBe("task_not_found_finished");
    }).pipe(
      Effect.provide(
        layerOrchestratorServer({
          seedThreads: [McpToolAccessTestkit.liveThreadShell(threadId, { activeRunId: null })],
          wrapThreads: () => ({
            awaitBackgroundTasks: ({ threadId, taskIds }) =>
              taskIds.includes("checks")
                ? Effect.succeed(
                    status === "running"
                      ? { matched: taskIds, unmatched: [] }
                      : { matched: [], unmatched: [], alreadyCompleted: taskIds },
                  )
                : Effect.fail(
                    new ThreadManagement.ThreadManagementBackgroundWaitError({
                      threadId,
                      reason: "unmatched",
                      ...(taskIds.includes("finished")
                        ? { unmatchedKind: "finished" as const }
                        : {}),
                    }),
                  ),
          }),
        }),
      ),
    ),
);

it.effect(
  "t3_background_wait tells the agent when every matched or completed task was already auto-awaited",
  () =>
    Effect.gen(function* () {
      const server = yield* McpServer.McpServer;
      const callWait = (args: {
        readonly taskIds?: ReadonlyArray<string>;
        readonly waiting?: boolean;
      }) =>
        server.callTool({ name: "t3_background_wait", arguments: args }).pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, {
            ...scope,
            capabilities: new Set<McpInvocationContext.McpCapability>([
              "orchestration",
              "background-wait",
            ]),
          }),
          Effect.provideService(McpSchema.McpServerClient, client),
        );

      const liveAuto = yield* callWait({ taskIds: ["devbox-job"] });
      expect(liveAuto.structuredContent).toEqual({
        matched: ["devbox-job"],
        unmatched: [],
        note: "already waited on for you - checks, tests, builds, devbox jobs and Monitors need no call",
      });

      const doneAuto = yield* callWait({ taskIds: ["fast-check"] });
      expect(doneAuto.structuredContent).toEqual({
        matched: [],
        unmatched: [],
        alreadyCompleted: ["fast-check"],
        status: "already_completed",
        taskIds: ["fast-check"],
        note: "already waited on for you - checks, tests, builds, devbox jobs and Monitors need no call",
      });

      const customNote = yield* callWait({ taskIds: ["agy-cmd"] });
      expect(customNote.structuredContent).toEqual({
        matched: ["agy-cmd"],
        unmatched: [],
        note: "custom already-held note",
      });

      // Mixed auto-awaited + manually awaited task needs the call, so no unnecessary-call note.
      const mixed = yield* callWait({ taskIds: ["devbox-job", "manual"] });
      expect(mixed.structuredContent).toEqual({
        matched: ["devbox-job", "manual"],
        unmatched: [],
      });

      // Releasing with waiting=false never says it was already waited on.
      const cleared = yield* callWait({ taskIds: ["devbox-job"], waiting: false });
      expect(cleared.structuredContent).toEqual({
        matched: ["devbox-job"],
        unmatched: [],
      });

      // t4 fork (AI-561): omitting taskIds with waiting=true (default) attaches to all running non-daemon tasks.
      const omitted = yield* callWait({});
      expect(omitted.isError).not.toBe(true);
      expect(omitted.structuredContent).toEqual({
        matched: ["running-task"],
        unmatched: [],
      });
    }).pipe(
      Effect.provide(
        layerOrchestratorServer({
          wrapThreads: () => ({
            getThreadShell: (id) =>
              Effect.succeed(McpToolAccessTestkit.liveThreadShell(id, { activeRunId: null })),
            awaitBackgroundTasks: ({ taskIds, awaited }) => {
              if (taskIds.length === 0 && awaited) {
                return Effect.succeed({
                  matched: ["running-task"],
                  unmatched: [],
                });
              }
              if (taskIds.includes("fast-check")) {
                return Effect.succeed({
                  matched: [],
                  unmatched: [],
                  alreadyCompleted: ["fast-check"],
                  ...(awaited ? { autoAwaited: ["fast-check"] } : {}),
                });
              }
              if (taskIds.includes("agy-cmd")) {
                return Effect.succeed({
                  matched: ["agy-cmd"],
                  unmatched: [],
                  ...(awaited
                    ? { autoAwaited: ["agy-cmd"], autoAwaitedNote: "custom already-held note" }
                    : {}),
                });
              }
              return Effect.succeed({
                matched: taskIds,
                unmatched: [],
                ...(awaited ? { autoAwaited: taskIds.filter((id) => id === "devbox-job") } : {}),
              });
            },
          }),
        }),
      ),
    ),
);

it.effect("discovers workflow stop targets and requires orchestration capability", () => {
  const workflowThreadId = ThreadId.make("workflow-parent");
  const shell = McpToolAccessTestkit.liveThreadShell(workflowThreadId);
  const subagentId = NodeId.make("workflow-coordinator");
  const itemId = TurnItemId.make("workflow-coordinator-activity");
  const row: OrchestrationV2ProjectedTurnItem = {
    position: 0,
    visibility: "local",
    sourceThreadId: workflowThreadId,
    sourceItemId: itemId,
    item: {
      id: itemId,
      threadId: workflowThreadId,
      runId: shell.activeRunId,
      nodeId: subagentId,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: 0,
      status: "running",
      title: "Workflow: checkout review",
      startedAt: shell.createdAt,
      completedAt: null,
      updatedAt: shell.updatedAt,
      type: "subagent",
      subagentId,
      origin: "provider_native",
      driver: ProviderDriverKind.make("claudeAgent"),
      providerInstanceId: ProviderInstanceId.make("claudeAgent"),
      childThreadId: ThreadId.make("workflow-child"),
      prompt: "Review checkout",
      result: null,
    },
  };
  const stopped: Array<{ readonly threadId: ThreadId; readonly subagentId: string }> = [];
  return Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const callerScope = clientScope("full-access");
    const read = yield* server
      .callTool({
        name: "t3_thread_read",
        arguments: { threadId: workflowThreadId, view: "activity" },
      })
      .pipe(
        Effect.provideService(McpInvocationContext.McpInvocationContext, callerScope),
        Effect.provideService(McpSchema.McpServerClient, client),
      );
    expect(read.isError).toBe(false);
    const result = yield* decodeThreadReadResult(read.structuredContent);
    expect(result.items[0]?.subagentId).toBe(subagentId);
    const call = (invocation: McpInvocationContext.McpInvocationScope) =>
      server
        .callTool({
          name: "t3_workflow_stop",
          arguments: { threadId: workflowThreadId, subagentId: result.items[0]?.subagentId },
        })
        .pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, invocation),
          Effect.provideService(McpSchema.McpServerClient, client),
        );
    const denied = yield* call({ ...callerScope, capabilities: new Set(["worktree"]) });
    expect(declaredFailure(denied)).toMatchObject({ code: "capability_denied" });
    expect(stopped).toEqual([]);
    const allowed = yield* call(callerScope);
    expect(allowed.isError).toBe(false);
    expect(stopped).toEqual([{ threadId: "workflow-parent", subagentId: "workflow-coordinator" }]);
  }).pipe(
    Effect.provide(
      layerOrchestratorServer({
        seedThreads: [shell],
        wrapThreads: () => ({
          getRunCount: () => Effect.succeed(1),
          getTimelinePage: () =>
            Effect.succeed({ items: [row], totalItems: 1, hasMore: false, hasEarlier: false }),
          stopWorkflow: (input) =>
            Effect.sync(() => {
              stopped.push(input);
            }),
        }),
      }),
    ),
  );
});

it.effect("only the caller that prepared a pending upload can discard it", () => {
  const otherThreadId = ThreadId.make("other-thread");
  return Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const call = (
      name: string,
      args: Record<string, unknown>,
      invocation: McpInvocationContext.McpInvocationScope,
    ) =>
      server
        .callTool({ name, arguments: args })
        .pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, invocation),
          Effect.provideService(McpSchema.McpServerClient, client),
        );
    const prepared = yield* call(
      "t3_attachment_prepare_upload",
      { upload: { name: "shot.png", mimeType: "image/png", sizeBytes: 4 } },
      scope,
    );
    const { attachmentId } = prepared.structuredContent as { readonly attachmentId: string };
    const otherThread = {
      ...scope,
      requestNamespace: "other-session",
      thread: { ...scope.thread!, threadId: otherThreadId },
    };

    const refused = yield* call("t3_attachment_discard", { attachmentId }, otherThread);
    expect(declaredFailure(refused)).toMatchObject({ code: "invalid_request" });

    yield* TestClock.adjust(24 * 60 * 60 * 1000 + 5 * 60_000);
    yield* call(
      "t3_attachment_prepare_upload",
      { upload: { name: "later.png", mimeType: "image/png", sizeBytes: 4 } },
      scope,
    );

    const discarded = yield* call(
      "t3_attachment_discard",
      { attachmentId },
      { ...scope, requestNamespace: "mcp-core-session-2" },
    );
    expect(discarded.isError).toBe(false);
  }).pipe(
    Effect.provide(
      McpHttpServer.layerAttachmentToolkit.pipe(
        Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
        Layer.provide(AssetSigner.layer),
        Layer.provide(
          layerCoreSupport({
            prefix: "t3-mcp-attachment-",
            seedThreads: [
              McpToolAccessTestkit.liveThreadShell(threadId, {
                activeRunId: RunId.make("run:mcp-core-attachment-1"),
              }),
              McpToolAccessTestkit.liveThreadShell(otherThreadId, {
                activeRunId: RunId.make("run:mcp-core-attachment-2"),
              }),
            ],
          }),
        ),
      ),
    ),
  );
});

const callAsClient = (name: string, args: Record<string, unknown>) =>
  Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    return yield* server
      .callTool({ name, arguments: args })
      .pipe(
        Effect.provideService(
          McpInvocationContext.McpInvocationContext,
          clientScope("full-access"),
        ),
        Effect.provideService(McpSchema.McpServerClient, client),
      );
  });

it.effect(
  "t3_thread_list settled:false with an empty statuses list lists the unsettled threads",
  () => {
    const unsettled = McpToolAccessTestkit.liveThreadShell(ThreadId.make("unsettled-thread"));
    const settled = {
      ...McpToolAccessTestkit.liveThreadShell(ThreadId.make("settled-thread")),
      settledOverride: "settled",
    } as const;
    return Effect.gen(function* () {
      const args = { projectId: unsettled.projectId, settled: false, statuses: [] };
      const result = yield* callAsClient("t3_thread_list", args);
      expect(result.isError).toBe(false);
      // Compact rows: what agents pick a thread by, and where the rest is.
      expect(result.structuredContent).toEqual({
        projectId: unsettled.projectId,
        currentThreadId: null,
        threads: [
          {
            threadId: unsettled.id,
            title: unsettled.title,
            link: expect.any(String),
            status: "running",
            updatedAt: expect.any(String),
          },
        ],
        nextCursor: null,
        total: 1,
        more: expect.stringContaining("`detail: true`"),
      });

      const detailed = yield* callAsClient("t3_thread_list", { ...args, detail: true });
      expect(detailed.structuredContent).toMatchObject({
        threads: [
          {
            threadId: unsettled.id,
            projectId: unsettled.projectId,
            model: "gpt-5",
            runtimeMode: "full-access",
            settled: false,
            createdAt: expect.any(String),
          },
        ],
        total: 1,
      });
      expect(detailed.structuredContent).not.toHaveProperty("more");
    }).pipe(
      Effect.provide(
        layerOrchestratorServer({
          wrapThreads: () => ({
            listProjectThreads: () => Effect.succeed([unsettled, settled]),
            getShellSnapshot: () => Effect.succeed({ threads: [unsettled, settled] } as never),
          }),
          wrapProjects: () => ({
            getById: (projectId) =>
              Effect.succeedSome({
                id: projectId,
                title: "MCP test",
                workspaceRoot: "/repo",
                defaultModelSelection: null,
                scripts: [],
                createdAt: "2026-10-18T00:00:00.000Z",
                updatedAt: "2026-10-18T00:00:00.000Z",
                deletedAt: null,
              }),
          }),
        }),
      ),
    );
  },
);

// t4 fork: the ledger used to rebuild every active and archived shell after paging.
it.effect("t3_thread_list counts off-page handoffs without loading unrelated sessions", () => {
  const shell = (id: string) => McpToolAccessTestkit.liveThreadShell(ThreadId.make(id));
  const owner = shell("owner");
  const sender = { ...shell("sender"), projectId: ProjectId.make("other-project") };
  const settled = { ...shell("settled"), settledOverride: "settled" as const };
  const unrelated = shell("unrelated");
  const active = [owner, sender, settled, unrelated];
  const reads: Array<ReadonlyArray<ThreadId>> = [];
  const threads = {
    listProjectThreads: () => Effect.succeed(active),
    getShellSnapshot: (options) => {
      expect(options?.location).toBe("active");
      const selected = active.filter((t) => options?.threadIds?.includes(t.id) ?? true);
      reads.push(selected.map((t) => t.id));
      return Effect.succeed({
        schemaVersion: 1,
        snapshotSequence: 1,
        threads: selected,
        archivedThreads: [],
      });
    },
  } satisfies Partial<ThreadManagement.ThreadManagementService["Service"]>;
  const ledger = T4Ledger.layer.pipe(
    Layer.provide(Layer.mock(ThreadManagement.ThreadManagementService)(threads)),
    Layer.provide(Layer.succeed(T4Config.T4ServerConfig, T4Config.defaultT4ServerConfig)),
    Layer.provideMerge(T4Store.layer.pipe(Layer.provide(T4Sql.layerMemory))),
    Layer.provide(NodeCrypto.layer),
  );
  return Effect.gen(function* () {
    const store = yield* T4Store.T4Store;
    for (const [from, to] of [
      [sender, owner],
      [settled, owner],
      [owner, settled],
      [sender, unrelated],
    ] as const) {
      yield* store.recordHandoff({
        kind: "handoff",
        fromThreadId: from.id,
        fromTitle: from.title,
        toThreadId: to.id,
        projectId: to.projectId,
        summary: "Please check",
      });
    }
    const result = yield* callAsClient("t3_thread_list", { allProjects: true, limit: 1 });
    expect(result.structuredContent).toMatchObject({
      total: 4,
      nextCursor: 1,
      threads: [{ threadId: owner.id, t4: { owes: 1, owedBy: 1 } }],
    });
    expect(reads).toEqual([[owner.id], [sender.id, settled.id]]);
    const empty = yield* callAsClient("t3_thread_list", { allProjects: true, cursor: 4 });
    expect(empty.structuredContent).toMatchObject({ total: 4, threads: [] });
    expect(reads).toHaveLength(2);
  }).pipe(
    Effect.provide(
      layerOrchestratorServer({ wrapThreads: () => threads }).pipe(Layer.provideMerge(ledger)),
    ),
  );
});

it.effect("list_scheduled_tasks rows preview each prompt and read one task in full by id", () => {
  const longPrompt = `WAKE note: ${"check the deploy and report. ".repeat(40)}`;
  const heldReason = "Waiting for a Claude account to become available.";
  const tasks = [
    {
      ...(scheduledTask("task-long", "auto") as object),
      prompt: longPrompt,
      nextRunAt: "2026-10-02T00:00:00.000Z",
      heldReason,
      webhook: { path: "/hooks/x", url: "https://t3.example/hooks/x", hasSecret: false },
    },
    scheduledTask("task-short", "auto"),
    {
      ...(scheduledTask("task-ran", "auto") as object),
      schedule: { type: "once", runAt: "2026-10-02T00:00:00.000Z" },
    },
  ] as never;
  return Effect.gen(function* () {
    const listed = yield* callAsClient("list_scheduled_tasks", {});
    expect(listed.isError).toBe(false);
    expect(listed.structuredContent).toEqual({
      tasks: [
        {
          scheduledTaskId: "task-long",
          title: "task-long",
          enabled: true,
          boundThreadId: null,
          schedule: { type: "interval", everyMs: 3_600_000 },
          nextRunAt: "2026-10-02T00:00:00.000Z",
          lastRunStatus: "never",
          heldReason,
          promptPreview: longPrompt.slice(0, 120),
          promptLength: longPrompt.length,
        },
        expect.objectContaining({ promptPreview: "Check the build", promptLength: 15 }),
      ],
      more: expect.stringContaining("`scheduledTaskId`"),
    });
    // A one-shot that already ran is left out unless asked for (AI-125).
    expect((listed.structuredContent as { more: string }).more).toContain(
      "1 one-shot task that already ran left out - pass `finished` to include them.",
    );
    const withFinished = yield* callAsClient("list_scheduled_tasks", { finished: true });
    expect(
      (withFinished.structuredContent as { tasks: Array<{ scheduledTaskId: string }> }).tasks.map(
        (task) => task.scheduledTaskId,
      ),
    ).toEqual(["task-long", "task-short", "task-ran"]);

    const full = yield* callAsClient("list_scheduled_tasks", { scheduledTaskId: "task-long" });
    expect(full.structuredContent).toEqual({
      tasks: [],
      task: expect.objectContaining({
        scheduledTaskId: "task-long",
        prompt: longPrompt,
        webhookUrl: "https://t3.example/hooks/x",
        heldReason,
      }),
    });

    const missing = yield* callAsClient("list_scheduled_tasks", { scheduledTaskId: "task-gone" });
    expect(declaredFailure(missing)).toMatchObject({ code: "task_not_found" });
  }).pipe(
    Effect.provide(
      layerOrchestratorServer({
        wrapScheduledTasks: () => ({ list: () => Effect.succeed({ tasks }) }),
      }),
    ),
  );
});

it.effect("replays an attachment send after the client loses the reply", () => {
  const turns: Array<McpToolkitSupport.ScriptedStartedTurn> = [];
  return Effect.gen(function* () {
    const server = yield* McpServer.McpServer;
    const threads = yield* ThreadManagement.ThreadManagementService;
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const config = yield* ServerConfig.ServerConfig;
    const call = (
      name: string,
      args: Record<string, unknown>,
      invocation = clientScope("full-access"),
    ) =>
      server
        .callTool({ name, arguments: args })
        .pipe(
          Effect.provideService(McpInvocationContext.McpInvocationContext, invocation),
          Effect.provideService(McpSchema.McpServerClient, client),
        );
    const upload = { type: "image", name: "shot.png", mimeType: "image/png", sizeBytes: 4 };
    const prepared = yield* call("t3_attachment_prepare_upload", { upload });
    const { attachmentId } = prepared.structuredContent as { readonly attachmentId: string };
    yield* fs.writeFile(path.join(config.attachmentsDir, `${attachmentId}.png`), new Uint8Array(4));
    const input = {
      threadId,
      clientRequestId: "lost-reply",
      message: "Check this",
      attachments: [{ ...upload, id: attachmentId }],
    };
    const send = (args: Record<string, unknown>, caller = clientScope("full-access")) =>
      call("t3_thread_send_attachments", args, caller);
    const [original, concurrent] = yield* Effect.all([send(input), send(input)], {
      concurrency: 2,
    });
    expect(original.isError).toBe(false);
    expect(concurrent.structuredContent).toEqual(original.structuredContent);
    expect((yield* call("t3_attachment_discard", { attachmentId })).isError).toBe(false);

    const retry = yield* send(input);
    expect(retry.structuredContent).toEqual(original.structuredContent);
    expect(declaredFailure(yield* send(input, clientScope("approval-required")))).toMatchObject({
      code: "runtime_mode_escalation_denied",
    });
    expect(declaredFailure(yield* send({ ...input, message: "Different" }))).toMatchObject({
      code: "invalid_request",
    });
    expect(
      declaredFailure(
        yield* send({
          ...input,
          attachments: [{ ...upload, id: attachmentId, name: "other.png" }],
        }),
      ),
    ).toMatchObject({ code: "invalid_request" });
    const records = yield* threads.getThreadRecords(threadId, ["messages", "runs"]);
    expect(records.messages).toHaveLength(1);
    expect(records.runs).toHaveLength(1);
    expect(retry.structuredContent).toMatchObject({
      threadId,
      messageId: records.messages[0]!.id,
      runId: records.runs[0]!.id,
    });
    expect(yield* fs.readDirectory(config.attachmentsDir)).toHaveLength(1);

    const worker = yield* EffectWorker.OrchestrationEffectWorkerV2;
    yield* worker.drain();
    expect(turns).toHaveLength(1);
    expect(turns[0]!.turn).toMatchObject({
      runId: records.runs[0]!.id,
      message: {
        messageId: records.messages[0]!.id,
        attachments: records.messages[0]!.attachments,
      },
    });

    const fresh = {
      threadId,
      message: input.message,
      attachments: records.messages[0]!.attachments,
    };
    const other = clientScope("full-access", "other");
    expect((yield* send({ ...fresh, clientRequestId: input.clientRequestId }, other)).isError).toBe(
      false,
    );
    expect((yield* send({ ...fresh, clientRequestId: "next" })).isError).toBe(false);
    expect((yield* send(fresh)).isError).toBe(false);
    expect((yield* send(fresh)).isError).toBe(false);
    const after = yield* threads.getThreadRecords(threadId, ["messages"]);
    expect(after.messages.filter((message) => message.createdBy === "agent")).toHaveLength(5);
  }).pipe(
    Effect.provide(
      McpHttpServer.layerAttachmentToolkit.pipe(
        Layer.provideMerge(McpHttpServer.layerInProcessMcpServer),
        Layer.provide(AssetSigner.layer),
        Layer.provideMerge(
          layerCoreSupport({
            seedThreads: [McpToolAccessTestkit.liveThreadShell(threadId, { activeRunId: null })],
            adapterRegistry: ProviderAdapterRegistry.layerSingle(
              McpToolkitSupport.makeScriptedProviderAdapter({
                instanceId: ProviderInstanceId.make("codex"),
                driver: ProviderDriverKind.make("codex"),
                model: "gpt-5",
                cwd: process.cwd(),
                capabilities: CodexProviderCapabilities,
                turns,
              }),
            ),
          }),
        ),
      ),
    ),
  );
});
