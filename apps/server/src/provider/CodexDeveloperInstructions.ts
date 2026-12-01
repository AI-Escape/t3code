import type { AgentFeedbackMode } from "@t3tools/contracts";
import type { V2TurnStartParams__AdditionalContextEntry } from "effect-codex-app-server/schema";
import { buildRuntimeInstructions } from "@t3tools/provider-core/server/runtimeInstructions";

import {
  T3_CODE_BROWSER_TOOL_INSTRUCTIONS,
  T3_CODE_DEVICE_TOOL_INSTRUCTIONS,
  T3_CODE_ORCHESTRATION_SECTIONS,
} from "@t3tools/provider-core/server/orchestrationInstructions";

/** Codex silently truncates additionalContext values over 1,000 tokens, counted as UTF-8 bytes / 4. */
export const CODEX_ADDITIONAL_CONTEXT_VALUE_MAX_BYTES = 4_000;

export interface T3CodeToolAvailability {
  readonly browser: boolean;
  readonly device: boolean;
}

const normalizeAvailability = (
  availability: boolean | T3CodeToolAvailability,
): T3CodeToolAvailability =>
  typeof availability === "boolean" ? { browser: availability, device: false } : availability;

/** Instructions for unavailable tools would steer the model away from its remaining automation. */
const toolInstructions = (availability: boolean | T3CodeToolAvailability): string => {
  const tools = normalizeAvailability(availability);
  return [
    tools.browser ? T3_CODE_BROWSER_TOOL_INSTRUCTIONS : "",
    tools.device ? T3_CODE_DEVICE_TOOL_INSTRUCTIONS : "",
  ]
    .filter(Boolean)
    .join("\n\n");
};

/**
 * t4 fork (AI-163): Codex's own base prompt says not to end a turn while a next step exists and
 * to sleep between checks when monitoring - the opposite of how T3 brings a thread back. Claude
 * Code's prompt has no such rule. A Codex thread on personal polled its child for minutes while
 * a handoff to it sat queued behind its own turn (2026-11-29).
 */
export const T4_CODEX_WAITING_INSTRUCTIONS = `## Waiting in T3

This overrides your base instructions about not ending the turn and sleeping between checks.

- In T3, ending your turn is how you wait. Another thread reports back with \`t3_handoff\`; PR checks (\`watch_pull_request\`), deploys (\`watch_workflow_run\`), people outside T3 (\`wait_for_reply\`), the user's answer to a question and \`schedule_task\` wakes each start a new turn for you. A message sent to you while your turn runs is held until it ends.
- When the next step is someone else's - another thread, CI, a deploy, a reply, the user - set the watch or wake that brings you back and end your turn. Never sleep and check again, never call \`t3_thread_wait\` again on a top-level thread, and never loop on a log or a process.
- Ask the user with your question tool (\`request_user_input_async\`): it becomes a card on their dashboard and phone. Then end your turn with everything they decide from as your final message.
- Your native subagents (\`spawn_agent\`) take slices of this task in this checkout; separate work is a new thread (\`t3_thread_launch\`).`;

export interface CodexRuntimeInfo {
  readonly agentFeedback?: AgentFeedbackMode;
  readonly model: string;
  readonly modelName?: string | undefined;
  readonly reasoningEffort?: string | undefined;
}

/** Keep this outside collaboration mode; model-catalog mode text overrides client developer_instructions. */
export function buildCodexAdditionalContext(
  runtime: CodexRuntimeInfo,
  toolsAvailable: boolean | T3CodeToolAvailability = true,
): Record<string, V2TurnStartParams__AdditionalContextEntry> {
  const tools = toolInstructions(toolsAvailable);
  // Split values to fit per-entry caps; number keys because Codex emits them in key order.
  return {
    ...Object.fromEntries(
      T3_CODE_ORCHESTRATION_SECTIONS.map((section, index) => [
        `t3_code_orchestration_${String(index + 1).padStart(2, "0")}`,
        { kind: "application" as const, value: section },
      ]),
    ),
    t4_codex_waiting: { kind: "application", value: T4_CODEX_WAITING_INSTRUCTIONS },
    t3_code_runtime: {
      kind: "application",
      value: buildRuntimeInstructions({ harness: "Codex", ...runtime }),
    },
    ...(tools ? { t3_code_tools: { kind: "application", value: tools } } : {}),
  };
}
