import { expect, it } from "@effect/vitest";
import {
  AuthOrchestrationReadScope,
  AuthSessionId,
  NodeId,
  ProviderSessionId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as HttpRouter from "effect/http/HttpRouter";

import { EnvironmentAuth } from "../auth/EnvironmentAuth.ts";
import { idleThreadProjection, liveThreadShell } from "../mcp/McpToolAccess.testkit.ts";
import { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";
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
