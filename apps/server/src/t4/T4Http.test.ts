import { expect, it } from "@effect/vitest";
import {
  AuthOrchestrationReadScope,
  AuthSessionId,
  MessageId,
  NodeId,
  ProviderSessionId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as HttpRouter from "effect/http/HttpRouter";

import { EnvironmentAuth } from "../auth/EnvironmentAuth.ts";
import { idleThreadProjection, liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";
import { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";
import { QUESTION_POSTED_NOTE } from "./questionsAsMessages.ts";
import * as T4Http from "./T4Http.ts";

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
