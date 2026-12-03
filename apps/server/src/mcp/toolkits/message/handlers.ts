import * as Effect from "effect/Effect";

import * as ThreadManagement from "../../../orchestration-v2/ThreadManagementService.ts";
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
        })),
        allowCustomAnswer: true,
      });
      const [first, ...rest] = input.questions;
      yield* threads
        .dispatch({
          type: "runtime-request.ask",
          commandId: yield* newCommandId(),
          threadId: thread.threadId,
          mcpCredentialId: thread.providerSessionId,
          questions: [
            question(first, 0),
            ...rest.map((value, index) => question(value, index + 1)),
          ],
        })
        .pipe(Effect.mapError(dispatchFailure));
      return { message: QUESTION_POSTED_NOTE };
    }),
  ),
} satisfies McpToolAccess.Handlers<typeof MessageToolkit.tools>;

export const layer = McpToolAccess.toLayer(MessageToolkit, handlers);
