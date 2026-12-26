import {
  OrchestratorMcpFailure,
  RuntimeRequestId,
  TrimmedNonEmptyString,
  TurnItemId,
} from "@t3tools/contracts";
import {
  REQUEST_USER_INPUT_ASYNC_TOOL_NAME,
  SEND_TO_USER_MAX_LENGTH,
  SEND_TO_USER_TOOL_NAME,
} from "@t3tools/shared/toolOutput";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Schema from "effect/Schema";
import { McpSchema, Tool, Toolkit } from "effect/ai";

import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import { ProjectService } from "../../../project/ProjectService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

// Claude 5.1+ returns text written before a tool call only as a short summary; tool input arrives intact.
// It affects only the caller's thread, so read-only sandboxes and plan mode may use it.
const SendToUserTool = Tool.make(SEND_TO_USER_TOOL_NAME, {
  // t4 fork (AI-215): question card briefs belong in the final reply, not send_to_user.
  description:
    "Show the user a Markdown message in this thread, exactly as written, when your turn will keep running (such as a draft or code block). Don't use it for a question card's brief; put that in your final reply after asking.",
  parameters: Schema.Struct({
    message: Schema.String.check(
      Schema.isMinLength(1),
      Schema.isMaxLength(SEND_TO_USER_MAX_LENGTH),
    ).annotate({ description: "Markdown, shown verbatim." }),
  }),
  success: Schema.Struct({
    sentMessage: Schema.String,
    message: Schema.String,
  }),
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
  ],
})
  .annotate(Tool.Title, "Send a message to the user")
  .annotate(Tool.Readonly, true)
  .annotate(Tool.Destructive, false)
  .annotate(Tool.Idempotent, false)
  .annotate(Tool.OpenWorld, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients)
  // Claude Code defers MCP tools behind ToolSearch; Anthropic says to declare this from the first request.
  .annotate(Tool.Meta, { "anthropic/alwaysLoad": true });

const shortText = TrimmedNonEmptyString.check(Schema.isMaxLength(300));
const RequestUserInputAsyncTool = Tool.make(REQUEST_USER_INPUT_ASYNC_TOOL_NAME, {
  description:
    "Post a question card and return immediately; the answer arrives as the next message. End your turn with the full brief, links, and screenshots.",
  parameters: Schema.Struct({
    questions: Schema.NonEmptyArray(
      Schema.Struct({
        header: shortText,
        question: TrimmedNonEmptyString.check(Schema.isMaxLength(2000)),
        options: Schema.optional(
          Schema.Array(
            Schema.Struct({
              label: shortText,
              description: Schema.optional(TrimmedNonEmptyString.check(Schema.isMaxLength(2000))),
              preview: Schema.optional(TrimmedNonEmptyString.check(Schema.isMaxLength(20_000))),
            }),
          ).check(Schema.isMaxLength(10)),
        ),
      }),
    ).check(Schema.isMaxLength(10)),
  }),
  success: Schema.Struct({ message: Schema.String }),
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    ProjectService,
    SecureRandom.SecureRandom,
  ],
})
  .annotate(Tool.Title, "Ask the user a question")
  .annotate(Tool.Destructive, false)
  .annotate(Tool.OpenWorld, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

// t4 fork (AI-561, AI-708): let agents withdraw duplicate or superseded open question/secret cards
// without faking a user answer via `t3_pending_request` (PER-73).
const WithdrawQuestionCardId = Schema.Union([RuntimeRequestId, TurnItemId]);

const WithdrawQuestionTool = Tool.make("withdraw_question", {
  description:
    "Withdraw an open question or secret card you posted without recording a reply. Omit `requestId` to withdraw all open cards on this thread.",
  parameters: Schema.Struct({
    requestId: Schema.optional(WithdrawQuestionCardId),
    reason: Schema.optional(TrimmedNonEmptyString.check(Schema.isMaxLength(500))),
  }),
  success: Schema.Struct({
    withdrawn: Schema.Boolean,
    requestIds: Schema.Array(WithdrawQuestionCardId),
    message: Schema.String,
  }),
  failure: OrchestratorMcpFailure,
  failureMode: "return",
  dependencies: [
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
    SecureRandom.SecureRandom,
  ],
})
  .annotate(Tool.Title, "Withdraw an open question or secret card")
  .annotate(Tool.Destructive, false)
  .annotate(Tool.OpenWorld, false)
  .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromOutsideClients);

export const MessageToolkit = Toolkit.make(
  SendToUserTool,
  RequestUserInputAsyncTool,
  WithdrawQuestionTool,
);
