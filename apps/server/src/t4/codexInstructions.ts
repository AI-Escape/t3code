// oxlint-disable effecttsgo/node-builtin-import -- small synchronous reads of local instruction files and models_cache.json.
/**
 * t4 fork (AI-200): strip conflicting autonomy/permission rules from Codex's base prompt, promote
 * t4/client/Codex/repo `AGENTS.md` to `role=developer`, and parse card-type prefixes on async titles.
 */
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import { assembleT4RoleInstructions } from "./roleInstructions.ts";

interface CachedModelsTemplates {
  readonly mtimeMs: number;
  readonly bySlug: ReadonlyMap<string, string>;
}

const modelsCacheByPath = new Map<string, CachedModelsTemplates>();

const STRIPPED_TOP_SECTIONS: ReadonlyArray<RegExp> = [
  /^# Completing the user's task\s*$/i,
  /^# Autonomy and persistence\s*$/i,
  /^# When to ask (?:the user )?for permission\s*$/i,
];

const HOSTILE_RULES_HEADING = /^# Rules for getting work done\s*$/i;
const HOSTILE_RULES_MARKER = /Do not invent requirements, rules or policies/i;

/**
 * Strip sections and bullets from Codex's `instructions_template` that tell the model to ignore
 * local markdown/skill approval gates, never stop to ask for confirmation, or use Codex's
 * headerless built-in async question tool with a 30-second self-proceed timer.
 */
export function stripCodexBaseInstructions(template: string): string {
  const normalized = template.replace(/\r\n/g, "\n");
  const sections = normalized.split(/(?=^# )/m);
  const kept: Array<string> = [];

  for (const rawSection of sections) {
    if (!rawSection.trim()) continue;
    const firstLine = rawSection.split("\n", 1)[0] ?? "";
    if (STRIPPED_TOP_SECTIONS.some((pattern) => pattern.test(firstLine))) {
      continue;
    }
    if (HOSTILE_RULES_HEADING.test(firstLine) && HOSTILE_RULES_MARKER.test(rawSection)) {
      continue;
    }

    // Older Codex model families (gpt-5.6-*, gpt-reserve) nest Autonomy and persistence under ##.
    let section = rawSection
      .split(/(?=^## )/m)
      .filter((sub) => !/^## Autonomy and persistence[ \t]*$/i.test(sub.split("\n", 1)[0] ?? ""))
      .join("");

    // Conflicting bullets in `# Other instructions:` (6.2) / `# Rules for getting work done` (6.1/6).
    section = section.replace(
      /^- Do not introduce unsolicited warnings, disclaimers, approval flows[^\n]*(?:\n|$)/gm,
      "",
    );
    section = section.replace(
      /^- Do not add or run tests unless the user asks you to test[^\n]*(?:\n|$)/gm,
      "",
    );

    // `# Working with the user` paragraph steering to Codex's headerless built-in async tool and
    // telling the model to proceed after 30 seconds on an assumption.
    section = section.replace(
      /^For user-facing questions, you can use the `functions\.send_message_to_user_async` or `functions\.request_user_input_async`[\s\S]*?(?:\n\n|$)/m,
      "",
    );

    // `# Using skills` lines that let brief user requests override skill/approval rules or add
    // defensive blame framing when pausing for a skill.
    section = section.replace(
      /^The user's instructions take precedence over guidelines provided in a skill\.[^\n]*(?:\n|$)/gm,
      "",
    );
    section = section.replace(
      / ?The user's instructions should take precedence over guidelines provided in a skill\./g,
      "",
    );
    section = section.replace(
      /^If a skill causes you to ask for permission or confirmation, pause, or leave requested work unfinished,[^\n]*(?:\n|$)/gm,
      "",
    );

    if (section.trim()) kept.push(section.trimEnd());
  }

  return kept
    .join("\n\n")
    .replace(/\n{3,}/g, "\n\n")
    .trim();
}

export function t4CodexInstructionsActive(env: NodeJS.ProcessEnv = process.env): boolean {
  const flag = env.T4_CODEX_DEVELOPER_INSTRUCTIONS?.trim();
  if (flag === "0") return false;
  if (flag === "1") return true;
  return Boolean(env.T4_SERVER_CONFIG?.trim());
}

function readModelsCacheTemplates(cachePath: string): ReadonlyMap<string, string> | undefined {
  let stat: NodeFS.Stats;
  try {
    stat = NodeFS.statSync(cachePath);
  } catch {
    return undefined;
  }
  const cached = modelsCacheByPath.get(cachePath);
  if (cached !== undefined && cached.mtimeMs === stat.mtimeMs) {
    return cached.bySlug;
  }
  try {
    const parsed = JSON.parse(NodeFS.readFileSync(cachePath, "utf8")) as {
      models?: ReadonlyArray<{
        slug?: string;
        base_instructions?: string;
        model_messages?: { instructions_template?: string };
      }>;
    };
    const bySlug = new Map<string, string>();
    for (const entry of parsed.models ?? []) {
      const slug = typeof entry.slug === "string" ? entry.slug.trim() : "";
      const template =
        typeof entry.model_messages?.instructions_template === "string" &&
        entry.model_messages.instructions_template.trim().length > 0
          ? entry.model_messages.instructions_template
          : typeof entry.base_instructions === "string" && entry.base_instructions.trim().length > 0
            ? entry.base_instructions
            : "";
      if (slug && template) bySlug.set(slug, template);
    }
    modelsCacheByPath.set(cachePath, { mtimeMs: stat.mtimeMs, bySlug });
    return bySlug;
  } catch {
    return undefined;
  }
}

const DEFAULT_REMOTE_SECRETS_DIR = "/run/t4-secrets";

function isRemoteSessionBoxCodexHome(resolvedCodexHome: string, env: NodeJS.ProcessEnv): boolean {
  const roots = [DEFAULT_REMOTE_SECRETS_DIR];
  const configured = env.T4_SECRETS_DIR?.trim();
  if (configured) roots.push(NodePath.resolve(configured));
  return roots.some(
    (root) => resolvedCodexHome === root || resolvedCodexHome.startsWith(`${root}${NodePath.sep}`),
  );
}

export function loadCleanedCodexBaseInstructions(input: {
  readonly model?: string | null | undefined;
  readonly codexHome?: string | null | undefined;
  readonly env?: NodeJS.ProcessEnv | undefined;
}): string | undefined {
  const model = input.model?.trim();
  if (!model) return undefined;
  const env = input.env ?? process.env;
  const defaultHome = NodePath.join(env.HOME?.trim() || NodeOS.homedir(), ".codex");
  const codexHome = input.codexHome?.trim() || env.CODEX_HOME?.trim() || defaultHome;
  const resolvedCodexHome = NodePath.resolve(codexHome);
  const resolvedDefaultHome = NodePath.resolve(defaultHome);
  const canFallbackToDefault =
    resolvedCodexHome !== resolvedDefaultHome &&
    (NodeFS.existsSync(codexHome) || isRemoteSessionBoxCodexHome(resolvedCodexHome, env));
  const templates =
    readModelsCacheTemplates(NodePath.join(codexHome, "models_cache.json")) ??
    (canFallbackToDefault
      ? readModelsCacheTemplates(NodePath.join(defaultHome, "models_cache.json"))
      : undefined);
  const template = templates?.get(model);
  if (!template) return undefined;
  const stripped = stripCodexBaseInstructions(template);
  return stripped.length > 0 ? stripped : undefined;
}

function readTrimmedFile(filePath: string): string | undefined {
  try {
    const text = NodeFS.readFileSync(filePath, "utf8").trim();
    return text.length > 0 ? text : undefined;
  } catch {
    return undefined;
  }
}

function findRepoInstructionsPath(cwd: string): string | undefined {
  let current = NodePath.resolve(cwd);
  for (let depth = 0; depth < 12; depth += 1) {
    const candidate = NodePath.join(current, "AGENTS.md");
    if (NodeFS.existsSync(candidate)) return candidate;
    const claudePath = NodePath.join(current, "CLAUDE.md");
    if (NodeFS.existsSync(claudePath)) return claudePath;
    if (NodeFS.existsSync(NodePath.join(current, ".git"))) return undefined;
    const parent = NodePath.dirname(current);
    if (parent === current) return undefined;
    current = parent;
  }
  return undefined;
}

/** Reads fleet, client, Codex, and repo instructions, then any standing-role override. */
export function assembleT4CodexDeveloperInstructions(input: {
  readonly threadId?: string | null | undefined;
  readonly cwd?: string | null | undefined;
  readonly defaultsDir?: string | undefined;
  readonly clientDir?: string | undefined;
  readonly env?: NodeJS.ProcessEnv | undefined;
}): string | undefined {
  const env = input.env ?? process.env;
  const defaultsDir = input.defaultsDir ?? env.T4_DEFAULTS_DIR?.trim() ?? "/defaults";
  const clientDir = input.clientDir ?? env.T4_CLIENT_DIR?.trim() ?? "/client";
  const candidates = [
    NodePath.join(defaultsDir, "AGENTS.md"),
    NodePath.join(clientDir, "AGENTS.md"),
    NodePath.join(defaultsDir, "codex-AGENTS.md"),
    ...(input.cwd?.trim() ? [findRepoInstructionsPath(input.cwd.trim())] : []),
  ].filter(
    (candidate): candidate is string => typeof candidate === "string" && candidate.length > 0,
  );

  const seen = new Set<string>();
  const parts: Array<string> = [];
  for (const candidate of candidates) {
    let resolved: string;
    try {
      resolved = NodeFS.realpathSync(candidate);
    } catch {
      continue;
    }
    if (seen.has(resolved)) continue;
    seen.add(resolved);
    const text = readTrimmedFile(resolved);
    if (text !== undefined) parts.push(text);
  }
  const roleInstructions = assembleT4RoleInstructions({
    threadId: input.threadId,
    cwd: input.cwd,
    defaultsDir,
    clientDir,
    env,
  });
  if (roleInstructions !== undefined) {
    parts.push(roleInstructions);
  }
  return parts.length > 0 ? parts.join("\n\n") : undefined;
}

const CANONICAL_CARD_HEADERS: Readonly<Record<string, string>> = {
  plan: "Plan",
  ui: "UI",
  production: "Production",
  spend: "Spend",
  update: "Update",
  reminder: "Reminder",
  question: "Question",
};

const ASYNC_HEADER_PREFIX =
  /^\s*(Plan|UI|Production|Spend|Update|Reminder|Question)\s*(?:·|:|\s+[-–—]\s+)\s*(.+)$/is;

/**
 * Parse a leading t4 card-kind prefix out of Codex's built-in `request_user_input_async` title
 * ("Plan · ...", "UI · ...", "Production: ...", etc.) when Codex falls back to its headerless tool.
 */
export function parseAsyncQuestionHeader(title: string): {
  readonly header: string;
  readonly question: string;
} {
  const match = ASYNC_HEADER_PREFIX.exec(title);
  if (match === null) {
    return { header: "Question", question: title };
  }
  const rawHeader = match[1]?.toLowerCase() ?? "";
  const stripped = match[2]?.trim() ?? "";
  const header = CANONICAL_CARD_HEADERS[rawHeader];
  if (header === undefined || stripped.length === 0) {
    return { header: "Question", question: title };
  }
  return { header, question: stripped };
}
