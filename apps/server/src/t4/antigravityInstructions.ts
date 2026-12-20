// oxlint-disable effecttsgo/node-builtin-import -- small synchronous reads of local instruction files at session start.
/**
 * t4 fork (AI-230): send `/defaults/AGENTS.md` and `/client/AGENTS.md` via ACP `systemPrompt.append`
 * so Antigravity 1.5.24+ cannot drop them before workspace rules when a project exceeds the rules budget.
 */
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

import { assembleT4RoleInstructions } from "./roleInstructions.ts";

export interface BuildT4AntigravitySystemPromptAppendOptions {
  readonly env?: NodeJS.ProcessEnv | undefined;
  readonly threadId?: string | null | undefined;
  readonly cwd?: string | null | undefined;
  readonly defaultsDir?: string | undefined;
  readonly clientDir?: string | undefined;
}

function isAntigravityAppendOptions(
  value: NodeJS.ProcessEnv | BuildT4AntigravitySystemPromptAppendOptions,
): value is BuildT4AntigravitySystemPromptAppendOptions {
  return (
    "env" in value ||
    "threadId" in value ||
    "cwd" in value ||
    "defaultsDir" in value ||
    "clientDir" in value
  );
}

export function t4AntigravitySystemInstructionsActive(
  env: NodeJS.ProcessEnv = process.env,
): boolean {
  const flag = env.T4_ANTIGRAVITY_SYSTEM_INSTRUCTIONS?.trim();
  if (flag === "0") return false;
  if (flag === "1") return true;
  return Boolean(env.T4_SERVER_CONFIG?.trim());
}

function readTrimmedFile(filePath: string): string | undefined {
  try {
    const text = NodeFS.readFileSync(filePath, "utf8").trim();
    return text.length > 0 ? text : undefined;
  } catch {
    return undefined;
  }
}

/** Reads fleet and client instructions for Antigravity's `systemPrompt.append`, deduplicated by real path. */
export function assembleT4AntigravitySystemInstructions(input?: {
  readonly defaultsDir?: string | undefined;
  readonly clientDir?: string | undefined;
  readonly env?: NodeJS.ProcessEnv | undefined;
}): string | undefined {
  const env = input?.env ?? process.env;
  const defaultsDir = input?.defaultsDir ?? env.T4_DEFAULTS_DIR?.trim() ?? "/defaults";
  const clientDir = input?.clientDir ?? env.T4_CLIENT_DIR?.trim() ?? "/client";
  const entries = [
    { tag: "t4_fleet_instructions", path: NodePath.join(defaultsDir, "AGENTS.md") },
    { tag: "t4_client_instructions", path: NodePath.join(clientDir, "AGENTS.md") },
  ];

  const seen = new Set<string>();
  const parts: Array<string> = [];
  for (const entry of entries) {
    let resolved: string;
    try {
      resolved = NodeFS.realpathSync(entry.path);
    } catch {
      continue;
    }
    if (seen.has(resolved)) continue;
    seen.add(resolved);
    const text = readTrimmedFile(resolved);
    if (text !== undefined) {
      parts.push(`<${entry.tag}>\n${text}\n</${entry.tag}>`);
    }
  }
  return parts.length > 0 ? parts.join("\n\n") : undefined;
}

/**
 * Prepends t4 fleet/client instructions before T3's base system-prompt append and appends any
 * standing-role override after it when active.
 */
export function buildT4AntigravitySystemPromptAppend(
  base: string,
  optionsOrEnv?: NodeJS.ProcessEnv | BuildT4AntigravitySystemPromptAppendOptions,
): string {
  const opts =
    optionsOrEnv === undefined
      ? {}
      : isAntigravityAppendOptions(optionsOrEnv)
        ? optionsOrEnv
        : { env: optionsOrEnv };
  const env = opts.env ?? process.env;
  if (!t4AntigravitySystemInstructionsActive(env)) return base;
  const t4Instructions = assembleT4AntigravitySystemInstructions({
    defaultsDir: opts.defaultsDir,
    clientDir: opts.clientDir,
    env,
  });
  const roleInstructions = assembleT4RoleInstructions({
    threadId: opts.threadId,
    cwd: opts.cwd,
    defaultsDir: opts.defaultsDir,
    clientDir: opts.clientDir,
    env,
  });
  const parts = [
    ...(t4Instructions === undefined ? [] : [t4Instructions]),
    base,
    ...(roleInstructions === undefined
      ? []
      : [`<t4_role_instructions>\n${roleInstructions}\n</t4_role_instructions>`]),
  ];
  return parts.join("\n\n");
}
