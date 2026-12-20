import type { AgentFeedbackMode } from "@t3tools/contracts";
import type { V2TurnStartParams__AdditionalContextEntry } from "effect-codex-app-server/schema";
import { buildRuntimeInstructions } from "@t3tools/provider-core/server/runtimeInstructions";

import {
  T3_CODE_BROWSER_TOOL_INSTRUCTIONS,
  T3_CODE_DEVICE_TOOL_INSTRUCTIONS,
  t3CodeOrchestrationSections,
} from "@t3tools/provider-core/server/orchestrationInstructions";

/** Codex silently truncates additionalContext values over 1,000 tokens, counted as UTF-8 bytes / 4. */
export const CODEX_ADDITIONAL_CONTEXT_VALUE_MAX_BYTES = 4_000;

export interface T3CodeToolAvailability {
  readonly browser: boolean;
  readonly device: boolean;
  readonly nativeSubagents?: boolean;
  readonly homeWidgets?: boolean;
}

const normalizeAvailability = (
  availability: boolean | T3CodeToolAvailability,
): T3CodeToolAvailability =>
  typeof availability === "boolean" ? { browser: availability, device: false } : availability;

/** Instructions for unavailable tools would steer the model away from its remaining automation. */
const toolInstructions = (tools: T3CodeToolAvailability): string =>
  [
    tools.browser ? T3_CODE_BROWSER_TOOL_INSTRUCTIONS : "",
    tools.device ? T3_CODE_DEVICE_TOOL_INSTRUCTIONS : "",
  ]
    .filter(Boolean)
    .join("\n\n");

/**
 * t4 fork (AI-163): Codex's own base prompt says not to end a turn while a next step exists and
 * to sleep between checks when monitoring - the opposite of how T3 brings a thread back. Claude
 * Code's prompt has no such rule. A Codex thread on personal polled its child for minutes while
 * a handoff to it sat queued behind its own turn (2026-11-29).
 */
const T4_CODEX_WAITING_INSTRUCTIONS = `## Waiting and cards in T3

- Ending your turn is how you wait: \`t3_handoff\`, \`watch_pull_request\`, \`watch_workflow_run\`, \`wait_for_reply\`, question answers, and \`schedule_task\` each start a new turn. Messages sent mid-turn wait until it ends.
- When the next step is someone else's, set the watch/wake and end your turn. Never sleep-poll, never call \`t3_thread_wait\` on a top-level thread, and never loop on logs.
- For user cards, call the \`t3-code-direct\` MCP tool \`request_user_input_async\` (\`header\`: \`Plan\`/\`UI\`/\`Production\`/\`Spend\`/\`Update\`/\`Reminder\`/\`Question\`, \`question\`, \`options\`) - not built-in \`functions.request_user_input_async\` or \`send_message_to_user_async\` - then end your turn with the full brief.
- Native subagents (\`spawn_agent\`) take slices of this task here; separate work is \`t3_thread_launch\`.`;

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
  const availability = normalizeAvailability(toolsAvailable);
  const tools = toolInstructions(availability);
  // Split values to fit per-entry caps; number keys because Codex emits them in key order.
  return {
    ...Object.fromEntries(
      t3CodeOrchestrationSections(availability.nativeSubagents, {
        themeRouting: true,
        widgetRouting: availability.homeWidgets === true,
      }).map((section, index) => [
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
