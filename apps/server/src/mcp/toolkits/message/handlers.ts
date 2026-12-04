import { OrchestratorMcpFailure } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";

import * as ThreadManagement from "../../../orchestration-v2/ThreadManagementService.ts";
import { ProjectService } from "../../../project/ProjectService.ts";
import { codexAskGuard } from "../../../t4/codexAskGuard.ts";
import { QUESTION_POSTED_NOTE } from "../../../t4/questionsAsMessages.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { dispatchFailure, newCommandId } from "../../threadAccess.ts";
import { MessageToolkit } from "./tools.ts";

const handlers = {
  send_to_user: McpToolAccess.actsAsCaller((input) =>
    Effect.succeed({
      sentMessage: input.message,
      message: "Shown to the user. Don't repeat it.",
    }),
  ),
  request_user_input_async: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const { thread } = yield* McpInvocationContext.requireThreadScope(
        scope,
        "request_user_input_async",
      );
      const threads = yield* ThreadManagement.ThreadManagementService;
      const question = (value: (typeof input.questions)[number], index: number) => ({
        id: `question-${index + 1}`,
        header: value.header,
        question: value.question,
        options: (value.options ?? []).map((option) => ({
          label: option.label,
          description: option.description ?? option.label,
          ...(option.preview === undefined ? {} : { preview: option.preview }),
        })),
        allowCustomAnswer: true,
      });
      const [first, ...rest] = input.questions;
      const questions = [
        question(first, 0),
        ...rest.map((value, index) => question(value, index + 1)),
      ] as const;

      // t4 fork (AI-200): enforce t4-rules-hook and claude-ui-gate on MCP async cards too
      // (protecting Codex and Antigravity the same way Claude's PreToolUse hook does).
      const shell = yield* threads
        .getThreadShell(thread.threadId)
        .pipe(Effect.orElseSucceed(() => null));
      let cwd: string | null = shell?.worktreePath ?? null;
      if (cwd === null && shell !== null) {
        const projects = yield* ProjectService;
        const project = Option.getOrUndefined(
          yield* projects.getById(shell.projectId).pipe(Effect.orElseSucceed(() => Option.none())),
        );
        cwd = project?.workspaceRoot ?? null;
      }
      const refused = yield* codexAskGuard(thread.threadId, questions, { cwd });
      if (refused !== undefined) {
        return yield* new OrchestratorMcpFailure({
          code: "invalid_request",
          message: refused,
        });
      }

      yield* threads
        .dispatch({
          type: "runtime-request.ask",
          commandId: yield* newCommandId(),
          threadId: thread.threadId,
          mcpCredentialId: thread.providerSessionId,
          questions: [questions[0], ...questions.slice(1)],
        })
        .pipe(Effect.mapError(dispatchFailure));
      return { message: QUESTION_POSTED_NOTE };
    }),
  ),
} satisfies McpToolAccess.Handlers<typeof MessageToolkit.tools>;

export const layer = McpToolAccess.toLayer(MessageToolkit, handlers);
