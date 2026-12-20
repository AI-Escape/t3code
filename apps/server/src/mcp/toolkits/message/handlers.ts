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
  // t4 fork (AI-561): withdraw open message-mode question card(s) without recording an answer (PER-73).
  withdraw_question: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const scope = yield* McpInvocationContext.McpInvocationContext;
      const { thread } = yield* McpInvocationContext.requireThreadScope(scope, "withdraw_question");
      const threads = yield* ThreadManagement.ThreadManagementService;
      const records = yield* threads
        .getThreadRecords(thread.threadId, ["runtimeRequests"])
        .pipe(Effect.mapError(dispatchFailure));
      const pending = records.runtimeRequests.filter(
        (request) => request.status === "pending" && request.kind === "user_input",
      );
      if (input.requestId !== undefined) {
        const target = pending.find((request) => request.id === input.requestId);
        if (target === undefined) {
          return {
            withdrawn: false,
            requestIds: [],
            message: `No open question card matching ${input.requestId} on this thread.`,
          };
        }
        if (target.responseCapability.type !== "message") {
          return yield* new OrchestratorMcpFailure({
            code: "invalid_request",
            message:
              "Live blocking questions cannot be withdrawn with withdraw_question; answer it or stop the turn.",
          });
        }
      }
      const targets = pending.filter(
        (request) =>
          request.responseCapability.type === "message" &&
          (input.requestId === undefined || request.id === input.requestId),
      );
      if (targets.length === 0) {
        return {
          withdrawn: false,
          requestIds: [],
          message: "No open async question card to withdraw on this thread.",
        };
      }
      yield* threads
        .dispatch({
          type: "runtime-request.withdraw",
          commandId: yield* newCommandId(),
          threadId: thread.threadId,
          ...(input.requestId === undefined ? {} : { requestId: input.requestId }),
          ...(input.reason === undefined ? {} : { reason: input.reason }),
        })
        .pipe(Effect.mapError(dispatchFailure));
      const requestIds = targets.map((request) => request.id);
      return {
        withdrawn: true,
        requestIds,
        message:
          requestIds.length === 1
            ? `Withdrew open question card ${requestIds[0]} without recording a user answer.`
            : `Withdrew ${requestIds.length} open question cards without recording a user answer.`,
      };
    }),
  ),
} satisfies McpToolAccess.Handlers<typeof MessageToolkit.tools>;

export const layer = McpToolAccess.toLayer(MessageToolkit, handlers);
