/**
 * t4 fork (AI-442): read-only host-verified `(threadId, messageId)` provenance map.
 * Missing, unreadable, oversized, or malformed files fail closed (empty map).
 */
// @effect-diagnostics-next-line nodeBuiltinImport:off -- small read-only host-verified provenance file.
import * as NodeFS from "node:fs";

const DEFAULT_SYSTEM_MESSAGES_FILE = "/client/.t4-system-messages.json";
const MAX_SYSTEM_MESSAGES_BYTES = 1_048_576;
const EMPTY_MAP: ReadonlyMap<string, ReadonlySet<string>> = new Map();

let cache: {
  readonly file: string;
  readonly mtimeMs: number;
  readonly size: number;
  readonly byThread: ReadonlyMap<string, ReadonlySet<string>>;
} | null = null;

function systemMessagesPath(): string {
  // @effect-diagnostics-next-line processEnvInEffect:off -- T4_SYSTEM_MESSAGES_FILE configures the read-only host provenance path.
  const configured = process.env.T4_SYSTEM_MESSAGES_FILE;
  if (configured !== undefined) return configured.trim();
  return DEFAULT_SYSTEM_MESSAGES_FILE;
}

function parseSystemMessages(raw: string): ReadonlyMap<string, ReadonlySet<string>> | null {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    return null;
  }
  if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) return null;
  const record = parsed as { readonly version?: unknown; readonly messages?: unknown };
  if (record.version !== 1) return null;
  if (!record.messages || typeof record.messages !== "object" || Array.isArray(record.messages)) {
    return null;
  }
  const byThread = new Map<string, Set<string>>();
  for (const [threadId, ids] of Object.entries(record.messages as Record<string, unknown>)) {
    if (!threadId || !Array.isArray(ids)) return null;
    const set = new Set<string>();
    for (const id of ids) {
      if (typeof id !== "string") return null;
      const trimmed = id.trim();
      if (trimmed.length > 0) set.add(trimmed);
    }
    if (set.size > 0) byThread.set(threadId, set);
  }
  return byThread;
}

function loadSystemMessages(): ReadonlyMap<string, ReadonlySet<string>> {
  const file = systemMessagesPath();
  if (!file) {
    cache = null;
    return EMPTY_MAP;
  }
  let stat: NodeFS.Stats;
  try {
    stat = NodeFS.statSync(file);
  } catch {
    if (cache?.file === file) cache = null;
    return EMPTY_MAP;
  }
  if (!stat.isFile() || stat.size > MAX_SYSTEM_MESSAGES_BYTES) {
    if (cache?.file === file) cache = null;
    return EMPTY_MAP;
  }
  if (cache?.file === file && cache.mtimeMs === stat.mtimeMs && cache.size === stat.size) {
    return cache.byThread;
  }
  let raw: string;
  try {
    raw = NodeFS.readFileSync(file, "utf8");
  } catch {
    cache = null;
    return EMPTY_MAP;
  }
  const byThread = parseSystemMessages(raw);
  if (byThread === null) {
    // Fail closed on corrupt or wrong-version files so user messages are never dropped.
    cache = { file, mtimeMs: stat.mtimeMs, size: stat.size, byThread: EMPTY_MAP };
    return EMPTY_MAP;
  }
  cache = { file, mtimeMs: stat.mtimeMs, size: stat.size, byThread };
  return byThread;
}

/** True only when `(threadId, messageId)` is listed in the read-only host provenance file. */
export function isHostVerifiedSystemMessage(
  threadId: string,
  messageId: string | undefined,
): boolean {
  if (!messageId) return false;
  return loadSystemMessages().get(threadId)?.has(messageId) ?? false;
}

export function resetSystemMessagesCache(): void {
  cache = null;
}
