/**
 * t4 fork (AI-865): which running T3 tools are hung once a turn was silent for the stall time. Git
 * and host work ends within two minutes, waits for other agents within 45 s, the rest sooner than it.
 */
import { type T3McpToolId, resolveT3McpToolId } from "@t3tools/shared/t3McpToolPresentation";

/** They wait for a person, or for a download, a build or a clone with no end of its own. */
const UNLIMITED_T3_TOOLS: ReadonlySet<string> = new Set<T3McpToolId>([
  "request_secret",
  "request_user_input_async",
  "t3_project_clone",
  "device_open",
]);

/** The T3 tool a provider's name for it means, unless it may take as long as it likes. */
export const limitedT3Tool = (toolName: string | null | undefined): string | null => {
  const tool = resolveT3McpToolId(toolName);
  return tool === null || UNLIMITED_T3_TOOLS.has(tool) ? null : tool;
};
