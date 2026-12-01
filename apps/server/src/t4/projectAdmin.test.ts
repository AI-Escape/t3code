import { EnvironmentId, ProviderInstanceId, ThreadId } from "@t3tools/contracts";
import { assert, it } from "@effect/vitest";
import * as Effect from "effect/Effect";

import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";
import { refuseAgentThread, T4_PROJECT_ADMIN_REFUSAL } from "./projectAdmin.ts";

const outside: McpInvocationContext.McpInvocationScope = {
  environmentId: EnvironmentId.make("environment:project-admin"),
  requestNamespace: "project-admin",
  thread: undefined,
  client: undefined,
  capabilities: new Set(["orchestration"]),
  issuedAt: 1,
};
const agentThread: McpInvocationContext.McpInvocationScope = {
  ...outside,
  thread: {
    threadId: ThreadId.make("thread:project-admin"),
    providerSessionId: "provider-session:project-admin",
    providerInstanceId: ProviderInstanceId.make("codex"),
  },
};

it.effect("refuses project changes from an agent thread and lets other callers through", () =>
  Effect.gen(function* () {
    const refused = yield* refuseAgentThread.pipe(
      Effect.provideService(McpInvocationContext.McpInvocationContext, agentThread),
      Effect.flip,
    );
    assert.equal(refused.code, "capability_denied");
    assert.equal(refused.message, T4_PROJECT_ADMIN_REFUSAL);
    yield* refuseAgentThread.pipe(
      Effect.provideService(McpInvocationContext.McpInvocationContext, outside),
    );
  }),
);
