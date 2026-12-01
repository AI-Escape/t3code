/**
 * t4 fork (AI-163): agent threads don't add, change or delete projects - t4's dashboard does, and
 * writes t4's worktree setup with it. A Codex thread made one with t3_project_create and its
 * worktrees ran without t4's instructions. Outside clients (no calling thread) keep the tools.
 */
import { OrchestratorMcpFailure } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";

import * as McpInvocationContext from "../mcp/McpInvocationContext.ts";

export const T4_PROJECT_ADMIN_REFUSAL =
  "Agent threads don't add, change or delete projects in t4. The user adds a project from the t4 dashboard (the client's Settings -> Projects -> Add project, with the GitHub repo), which also sets up t4's instructions and skills for its worktrees. Ask the user in a card with the repo to add, then launch the work there once it exists.";

/** `McpSchema.EnabledWhen`: offered only to callers that are not an agent thread. */
export const hiddenFromAgentThreads = (): boolean => {
  const fiber = Fiber.getCurrent();
  const scope =
    fiber && Context.getOrUndefined(fiber.context, McpInvocationContext.McpInvocationContext);
  return scope === undefined || scope.thread === undefined;
};

/** Fails the call when an agent thread makes it. */
export const refuseAgentThread = McpInvocationContext.McpInvocationContext.pipe(
  Effect.flatMap((scope) =>
    scope.thread === undefined
      ? Effect.void
      : Effect.fail(
          new OrchestratorMcpFailure({
            code: "capability_denied",
            message: T4_PROJECT_ADMIN_REFUSAL,
          }),
        ),
  ),
);
