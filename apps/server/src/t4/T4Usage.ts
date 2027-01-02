// oxlint-disable effecttsgo/node-builtin-import -- t4 runtime helper
// oxlint-disable effecttsgo/global-date -- t4 runtime helper
/**
 * t4 fork (AI-216): client-scoped token and cost usage analytics (`GET /api/t4/usage`).
 * Filters shared Claude/Codex transcripts to this client's own sessions without reading events.
 */
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";

import type { UsageCategoryCost, UsagePricing, UsageProviderKind } from "@t3tools/contracts";
import type { TranscriptUsageFormat, UsageRecord } from "@t3tools/provider-core/server/usage";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import { writeFileStringAtomically } from "@t3tools/shared/atomicWrite";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as SqlClient from "effect/sql/SqlClient";
import { HttpClient, HttpClientResponse } from "effect/http";

import * as ServerConfig from "../config.ts";
import * as ServerSettings from "../serverSettings.ts";
import {
  antigravityRateModel,
  makeAntigravityUsageCache,
  readAntigravityUsageChanged,
} from "../provider/Drivers/antigravityUsageReader.ts";
import { CLAUDE_SYNTHETIC_MODEL, claudeUsageFormat } from "../provider/Drivers/claudeUsage.ts";
import { codexUsageFormat } from "../provider/Drivers/codexUsage.ts";
import { mergeUsageCopies, resolveModelAliases } from "../usage/usageAggregation.ts";
import {
  cacheSavingsUsd,
  createOverrideRateTable,
  isUnlistedModel,
  lookupRate,
  parseRateTable,
  priceUsage,
  type RateTable,
} from "../usage/usagePricing.ts";
import { decodeScanCache, SCAN_CACHE_FILE_NAME, type CachedFile } from "../usage/usageScanCache.ts";
import { listTranscriptFiles, readTranscriptRecords } from "../usage/usageTranscriptReader.ts";
import * as T4Store from "./T4Store.ts";
import {
  migrateJsonUsageCacheInWorker,
  USAGE_DB_FILE_NAME,
  type IngestRemoteMode,
  type IngestRemoteResult,
  type UsageFileMeta,
} from "./T4UsageStore.ts";
import { T4UsageStoreThread } from "./T4UsageStoreThread.ts";

const LITELLM_RATES_URL =
  "https://raw.githubusercontent.com/BerriAI/litellm/main/model_prices_and_context_window.json";
const LITELLM_RATES_API_URL =
  "https://api.github.com/repos/BerriAI/litellm/contents/model_prices_and_context_window.json?ref=main";

const RATES_CACHE_FILE_NAME = "usage-model-rates.json";
const RATES_TTL_MS = 24 * 60 * 60 * 1000;
const RATES_REFRESH_FLOOR_MS = 60 * 1000;
const MTIME_SLACK_MS = 36 * 60 * 60 * 1000;
const HOUR_MS = 60 * 60 * 1000;
const DAY_MS = 24 * HOUR_MS;
const RESPONSE_TTL_MS = 2 * 60 * 1000;
const RESPONSE_STALE_MS = 30 * 60 * 1000;
const TRANSCRIPT_READ_CONCURRENCY = 4;
const AGGREGATE_YIELD_EVERY = 8_000;
const COMPACT_INITIAL_DELAY_MS = 5_000;
const COMPACT_TICK_INTERVAL_MS = 2_000;
const COMPACT_BATCH_FILES = 25;
const COMPACT_VACUUM_PAGES = 200;
const MAX_ROLE_TOP_THREADS = 25;
const MAX_PM_CHILDREN = 100;
const MAX_ISSUES = 1000;
const MAX_ISSUE_THREADS = 15;
const DEFAULT_TIME_ZONE = "America/Los_Angeles";
const REMOTE_SESSION_BOX_PREFIX = "remote:session-box:";

const yieldToEventLoop = (): Promise<void> => new Promise((resolve) => setImmediate(resolve));

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;
const TRAILING_UUID_RE =
  /([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})\.jsonl(?:\.zst)?$/i;
const CLAUDE_SUBAGENT_RE =
  /\/([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})\/subagents\/agent-([^/.]+)\.jsonl(?:\.zst)?$/i;
const DAY_RE = /^\d{4}-\d{2}-\d{2}$/;

const ROLE_LABELS: Record<string, string> = {
  owner: "Owner sessions",
  pm: "PM threads",
  "release-manager": "Release managers",
  "sentry-watch": "Sentry watch",
  "linear-orchestrator": "Linear orchestrator",
  comms: "Comms",
  "ci-devex": "CI and developer experience",
  "ai-monitor": "AI monitor",
  security: "Security",
  "speed-infra": "Speed and infrastructure",
  "product-friction": "Product friction",
};

function labelForRole(key: string): string {
  const known = ROLE_LABELS[key];
  if (known) return known;
  return key
    .split(/[-_]+/)
    .filter(Boolean)
    .map((part, i) => (i === 0 ? part[0]!.toUpperCase() + part.slice(1) : part))
    .join(" ");
}

const GENERIC_ROOTS = new Set([
  "/",
  "/home",
  "/home/max",
  "/srv",
  "/srv/Code",
  "/t3",
  "/t3/worktrees",
]);

function normalizeRoot(root: string): string | null {
  const trimmed = root.trim().replace(/\/+$/, "");
  if (!trimmed.startsWith("/")) return null;
  if (GENERIC_ROOTS.has(trimmed)) return null;
  const segments = trimmed.split("/").filter(Boolean);
  if (segments.length < 3) return null;
  return trimmed;
}

export interface CategoryCost {
  readonly input: number;
  readonly cacheRead: number;
  readonly cacheWrite: number;
  readonly output: number;
  readonly unsplit: number;
}

export interface UsageQueryInput {
  readonly days?: number;
  readonly timeZone?: string;
  readonly projectId?: string | null;
  readonly sinceDay?: string;
  readonly untilDay?: string;
  readonly sinceTime?: string;
  readonly untilTime?: string;
  readonly fresh?: boolean;
}

export interface T4UsageThreadItem {
  readonly id: string;
  readonly title: string;
  readonly projectId: string;
  readonly projectTitle: string;
  readonly role: string;
  readonly roleTitle: string | null;
  readonly costUsd: number;
  readonly totalTokens: number;
  readonly mainCostUsd: number;
  readonly subagentCostUsd: number;
  readonly issues: readonly string[];
  readonly splitCount?: number;
}

export interface T4UsageReport {
  readonly readAt: string;
  readonly timeZone: string;
  readonly days: 1 | 7 | 30 | 90;
  readonly resolution: "day" | "hour";
  readonly sinceDay: string;
  readonly untilDay: string;
  readonly sinceTime?: string;
  readonly untilTime?: string;
  readonly projectId: string | null;
  readonly scanDurationMs: number;
  readonly cached: boolean;
  readonly refreshing?: boolean;
  readonly pricing: {
    readonly status: UsagePricing["status"];
    readonly fetchedAt: string | null;
    readonly knownModels: number;
  };
  readonly totals: {
    readonly costUsd: number;
    readonly cacheSavingsUsd: number;
    readonly totalTokens: number;
    readonly uncachedInputTokens: number;
    readonly cachedInputTokens: number;
    readonly cacheCreationTokens: number;
    readonly outputTokens: number;
    readonly reasoningTokens: number;
    readonly records: number;
    readonly unpricedRecords: number;
    readonly unpricedTokens: number;
    readonly sessions: number;
    readonly threads: number;
    readonly activeDays: number;
    readonly mainCostUsd: number;
    readonly mainTokens: number;
    readonly subagentCostUsd: number;
    readonly subagentTokens: number;
    readonly nativeSubagentCostUsd: number;
    readonly nativeSubagentTokens: number;
    readonly delegatedSubagentCostUsd: number;
    readonly delegatedSubagentTokens: number;
    readonly categoryCost: CategoryCost;
  };
  readonly series: ReadonlyArray<{
    readonly key: string;
    readonly day: string;
    readonly costUsd: number;
    readonly totalTokens: number;
    readonly byProvider: Readonly<
      Record<string, { readonly costUsd: number; readonly totalTokens: number }>
    >;
  }>;
  readonly providers: ReadonlyArray<{
    readonly provider: string;
    readonly costUsd: number;
    readonly cacheSavingsUsd: number;
    readonly totalTokens: number;
    readonly uncachedInputTokens: number;
    readonly cachedInputTokens: number;
    readonly cacheCreationTokens: number;
    readonly outputTokens: number;
    readonly reasoningTokens: number;
    readonly records: number;
    readonly unpricedRecords: number;
    readonly unpricedTokens: number;
    readonly sessions: number;
    readonly categoryCost: CategoryCost;
  }>;
  readonly models: ReadonlyArray<{
    readonly provider: string;
    readonly model: string;
    readonly costUsd: number;
    readonly cacheSavingsUsd: number;
    readonly totalTokens: number;
    readonly uncachedInputTokens: number;
    readonly cachedInputTokens: number;
    readonly cacheCreationTokens: number;
    readonly outputTokens: number;
    readonly reasoningTokens: number;
    readonly records: number;
    readonly unpricedRecords: number;
    readonly unpricedTokens: number;
    readonly categoryCost: CategoryCost;
  }>;
  readonly projects: ReadonlyArray<{
    readonly id: string;
    readonly title: string;
    readonly costUsd: number;
    readonly totalTokens: number;
    readonly mainCostUsd: number;
    readonly subagentCostUsd: number;
    readonly threads: number;
    readonly byProvider: Readonly<
      Record<string, { readonly costUsd: number; readonly totalTokens: number }>
    >;
  }>;
  readonly roles: ReadonlyArray<{
    readonly key: string;
    readonly label: string;
    readonly group: "owner" | "pm" | "release-manager" | "standing";
    readonly costUsd: number;
    readonly totalTokens: number;
    readonly mainCostUsd: number;
    readonly mainTokens: number;
    readonly subagentCostUsd: number;
    readonly subagentTokens: number;
    readonly threads: number;
    readonly topThreads: ReadonlyArray<T4UsageThreadItem>;
  }>;
  readonly pmTrees: ReadonlyArray<{
    readonly id: string;
    readonly title: string;
    readonly projectId: string;
    readonly projectTitle: string;
    readonly issues: ReadonlyArray<{
      readonly identifier: string;
      readonly url: string | null;
      readonly title: string | null;
    }>;
    readonly selfCostUsd: number;
    readonly selfMainCostUsd: number;
    readonly selfSubagentCostUsd: number;
    readonly selfTokens: number;
    readonly childrenCostUsd: number;
    readonly childrenMainCostUsd: number;
    readonly childrenSubagentCostUsd: number;
    readonly childrenTokens: number;
    readonly totalCostUsd: number;
    readonly totalTokens: number;
    readonly childCount: number;
    readonly children: ReadonlyArray<T4UsageThreadItem>;
  }>;
  readonly issues: ReadonlyArray<{
    readonly identifier: string;
    readonly url: string | null;
    readonly title: string | null;
    readonly projectId: string;
    readonly projectTitle: string;
    readonly isPm: boolean;
    readonly directCostUsd: number;
    readonly directTokens: number;
    readonly directMainCostUsd: number;
    readonly directSubagentCostUsd: number;
    readonly rolledUpCostUsd: number;
    readonly rolledUpTokens: number;
    readonly threadCount: number;
    readonly rolledUpThreadCount: number;
    readonly threads: ReadonlyArray<T4UsageThreadItem>;
  }>;
  readonly unlinkedIssues: {
    readonly costUsd: number;
    readonly totalTokens: number;
    readonly mainCostUsd: number;
    readonly subagentCostUsd: number;
    readonly threadCount: number;
  };
  readonly sources: {
    readonly scannedFiles: number;
    readonly claudeFiles: number;
    readonly codexFiles: number;
    readonly antigravityFiles: number;
    readonly legacyCwdMatches: number;
    readonly unattributedRecords: number;
  };
}

export interface ThreadMeta {
  readonly id: string;
  readonly projectId: string;
  readonly projectTitle: string;
  readonly title: string;
  readonly lineageParent: string | null;
  readonly lineageRel: string | null;
  readonly spawnParent: string | null;
  readonly role: "owner" | "pm" | "release-manager" | "standing";
  readonly roleKey: string;
  readonly roleTitle: string | null;
  readonly issues: ReadonlyArray<{
    readonly identifier: string;
    readonly url: string | null;
    readonly title: string | null;
  }>;
}

export interface SessionOwner {
  readonly threadId: string;
  readonly subagentKind: "main" | "native" | "delegated";
}

export interface WorkspaceRootEntry {
  readonly projectId: string;
  readonly projectTitle: string;
  readonly root: string;
}

export interface ClientAttribution {
  readonly projects: ReadonlyMap<string, string>;
  readonly workspaceRoots: ReadonlyArray<WorkspaceRootEntry>;
  readonly threads: ReadonlyMap<string, ThreadMeta>;
  readonly sessions: ReadonlyMap<string, SessionOwner>;
  readonly claudeAgents: ReadonlyMap<string, string>; // nativeTaskRef -> parent threadId
  readonly boxOwners?: ReadonlyMap<string, T4Store.T4SessionBoxOwner>;
}

export interface AttributedFileRecords {
  readonly provider: UsageProviderKind;
  readonly filePath: string;
  readonly records: readonly UsageRecord[];
  /** Explicit fallback owner when a record's sessionId isn't in `attribution.sessions`. */
  readonly fallbackThreadId?: string | null;
  readonly fallbackProject?: { readonly id: string; readonly title: string } | null;
  readonly forceSubagentKind?: "native" | "delegated" | null;
}

export type FileMatch =
  | {
      readonly matched: true;
      readonly fallbackThreadId?: string | null;
      readonly fallbackProject?: { readonly id: string; readonly title: string } | null;
      readonly forceSubagentKind?: "native" | "delegated" | null;
      readonly legacyCwd?: boolean;
    }
  | { readonly matched: false; readonly needsCwdProbe?: true };

export function matchWorkspaceRoot(
  cwd: string | null | undefined,
  roots: readonly WorkspaceRootEntry[],
): WorkspaceRootEntry | null {
  if (!cwd) return null;
  const clean = cwd.trim().replace(/\/+$/, "");
  if (!clean.startsWith("/")) return null;
  let best: WorkspaceRootEntry | null = null;
  for (const entry of roots) {
    if (clean === entry.root || clean.startsWith(`${entry.root}/`)) {
      if (best === null || entry.root.length > best.root.length) best = entry;
    }
  }
  return best;
}

/** Fast filename-based filter so local clients sharing `~/.claude` / `~/.codex` only read their own files. */
export function classifyTranscriptFile(
  provider: UsageProviderKind,
  filePath: string,
  attribution: ClientAttribution,
): FileMatch {
  const normalized = filePath.replaceAll("\\", "/");
  if (provider === "claude") {
    const sub = CLAUDE_SUBAGENT_RE.exec(normalized);
    if (sub) {
      const parentUuid = sub[1]!;
      const agentId = sub[2]!;
      const bySession = attribution.sessions.get(parentUuid);
      if (bySession) {
        return { matched: true, fallbackThreadId: bySession.threadId, forceSubagentKind: "native" };
      }
      const byAgent = attribution.claudeAgents.get(agentId);
      if (byAgent) {
        return { matched: true, fallbackThreadId: byAgent, forceSubagentKind: "native" };
      }
      return { matched: false };
    }
    const base = NodePath.posix.basename(normalized).replace(/\.jsonl(?:\.zst)?$/i, "");
    if (UUID_RE.test(base)) {
      const owner = attribution.sessions.get(base);
      if (owner) {
        return {
          matched: true,
          fallbackThreadId: owner.threadId,
          forceSubagentKind: owner.subagentKind === "main" ? null : owner.subagentKind,
        };
      }
    }
    return { matched: false };
  }
  if (provider === "codex") {
    const trailing = TRAILING_UUID_RE.exec(normalized);
    if (trailing) {
      const uuid = trailing[1]!;
      const owner = attribution.sessions.get(uuid);
      if (owner) {
        return {
          matched: true,
          fallbackThreadId: owner.threadId,
          forceSubagentKind: owner.subagentKind === "main" ? null : owner.subagentKind,
        };
      }
    }
    if (attribution.workspaceRoots.length > 0 && normalized.endsWith(".jsonl")) {
      return { matched: false, needsCwdProbe: true };
    }
    return { matched: false };
  }
  return { matched: true };
}

function parseRemoteSessionBoxPath(
  storedPath: string,
): { readonly boxId: string; readonly relPath: string } | null {
  if (!storedPath.startsWith(REMOTE_SESSION_BOX_PREFIX)) return null;
  const rest = storedPath.slice(REMOTE_SESSION_BOX_PREFIX.length);
  const sep = rest.indexOf(":");
  if (sep <= 0) return null;
  const boxId = rest.slice(0, sep);
  const relPath = rest
    .slice(sep + 1)
    .replaceAll("\\", "/")
    .replace(/^\/+/, "");
  if (!relPath) return null;
  return { boxId, relPath };
}

/**
 * Attribute a `remote-ingest` file (`remote:session-box:<boxId>:<relPath>`) so remote Claude
 * subagent transcripts keep `forceSubagentKind: "native"` and unmapped Session Box rows fall
 * back to their box owner `(threadId, projectId)` instead of `(unassigned)`.
 */
export function resolveRemoteIngestAttribution(
  provider: UsageProviderKind,
  storedPath: string,
  attribution: ClientAttribution,
): Pick<AttributedFileRecords, "fallbackThreadId" | "fallbackProject" | "forceSubagentKind"> {
  const parsed = parseRemoteSessionBoxPath(storedPath);
  const relPath = parsed
    ? parsed.relPath
    : storedPath
        .replace(/^remote:/, "")
        .replaceAll("\\", "/")
        .replace(/^\/+/, "");
  const virtualPath = `/${relPath}`;
  const match = classifyTranscriptFile(provider, virtualPath, attribution);

  let fallbackThreadId: string | null | undefined = match.matched
    ? match.fallbackThreadId
    : undefined;
  let fallbackProject: { readonly id: string; readonly title: string } | null | undefined =
    match.matched ? match.fallbackProject : undefined;
  let forceSubagentKind: "native" | "delegated" | null | undefined = match.matched
    ? match.forceSubagentKind
    : undefined;

  if (
    provider === "claude" &&
    (forceSubagentKind === undefined || forceSubagentKind === null) &&
    CLAUDE_SUBAGENT_RE.test(virtualPath)
  ) {
    forceSubagentKind = "native";
  }

  if ((fallbackThreadId === undefined || fallbackThreadId === null) && parsed !== null) {
    const boxOwner = attribution.boxOwners?.get(parsed.boxId);
    if (boxOwner !== undefined) {
      fallbackThreadId = boxOwner.threadId;
      if (fallbackProject === undefined || fallbackProject === null) {
        const projectTitle = attribution.projects.get(boxOwner.projectId) ?? boxOwner.projectId;
        fallbackProject = { id: boxOwner.projectId, title: projectTitle };
      }
    }
  }

  return {
    ...(fallbackThreadId !== undefined ? { fallbackThreadId } : {}),
    ...(fallbackProject !== undefined ? { fallbackProject } : {}),
    ...(forceSubagentKind !== undefined ? { forceSubagentKind } : {}),
  };
}

/** Read only the first 4 KB of a Codex rollout to extract `session_meta.payload.cwd`. */
export async function probeCodexRolloutCwd(filePath: string): Promise<string | null> {
  let handle: NodeFSP.FileHandle | null = null;
  try {
    handle = await NodeFSP.open(filePath, "r");
    const buf = Buffer.alloc(4096);
    const { bytesRead } = await handle.read(buf, 0, buf.length, 0);
    if (bytesRead <= 0) return null;
    const text = buf.subarray(0, bytesRead).toString("utf8");
    const nl = text.indexOf("\n");
    const firstLine = (nl === -1 ? text : text.slice(0, nl)).trim();
    if (!firstLine.startsWith("{")) return null;
    // Complete JSON line?
    if (firstLine.endsWith("}")) {
      try {
        const parsed = JSON.parse(firstLine) as {
          type?: string;
          payload?: { cwd?: unknown; runtime_workspace_roots?: unknown };
        };
        if (parsed.type !== "session_meta" || !parsed.payload) return null;
        if (typeof parsed.payload.cwd === "string" && parsed.payload.cwd.trim()) {
          return parsed.payload.cwd.trim();
        }
        if (
          Array.isArray(parsed.payload.runtime_workspace_roots) &&
          typeof parsed.payload.runtime_workspace_roots[0] === "string"
        ) {
          return parsed.payload.runtime_workspace_roots[0].trim();
        }
      } catch {
        // fall through to regex on truncated meta line
      }
    }
    if (!firstLine.includes('"session_meta"')) return null;
    const cwdMatch = /"cwd"\s*:\s*"((?:\\.|[^"\\])*)"/.exec(firstLine);
    if (!cwdMatch) return null;
    try {
      const value = JSON.parse(`"${cwdMatch[1]}"`);
      return typeof value === "string" && value.trim() ? value.trim() : null;
    } catch {
      return null;
    }
  } catch {
    return null;
  } finally {
    if (handle) await handle.close().catch(() => {});
  }
}

function makeDayFormatter(timeZone: string): {
  readonly zone: string;
  readonly formatDay: (ms: number) => string;
} {
  let zone = timeZone.trim() || DEFAULT_TIME_ZONE;
  let fmt: Intl.DateTimeFormat;
  try {
    fmt = new Intl.DateTimeFormat("en-CA", {
      timeZone: zone,
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
    });
  } catch {
    zone = DEFAULT_TIME_ZONE;
    fmt = new Intl.DateTimeFormat("en-CA", {
      timeZone: zone,
      year: "numeric",
      month: "2-digit",
      day: "2-digit",
    });
  }
  const slotCache = new Map<number, string | null>();
  const QUARTER_HOUR = 15 * 60 * 1000;
  return {
    zone,
    formatDay: (ms: number) => {
      const slot = Math.floor(ms / QUARTER_HOUR);
      let day = slotCache.get(slot);
      if (day === undefined) {
        const a = fmt.format(new Date(slot * QUARTER_HOUR));
        const b = fmt.format(new Date((slot + 1) * QUARTER_HOUR - 1));
        day = a === b ? a : null;
        slotCache.set(slot, day);
      }
      return day ?? fmt.format(new Date(ms));
    },
  };
}

function enumerateDays(sinceDay: string, untilDay: string): string[] {
  const days: string[] = [];
  const start = Date.parse(`${sinceDay}T12:00:00Z`);
  const end = Date.parse(`${untilDay}T12:00:00Z`);
  if (!Number.isFinite(start) || !Number.isFinite(end) || start > end) return days;
  for (let t = start; t <= end && days.length < 400; t += DAY_MS) {
    days.push(new Date(t).toISOString().slice(0, 10));
  }
  return days;
}

export interface ResolvedWindow {
  readonly days: 1 | 7 | 30 | 90;
  readonly resolution: "day" | "hour";
  readonly timeZone: string;
  readonly sinceDay: string;
  readonly untilDay: string;
  readonly sinceTimeMs?: number;
  readonly untilTimeMs?: number;
  readonly sinceTime?: string;
  readonly untilTime?: string;
  readonly slots: ReadonlyArray<{ readonly key: string; readonly day: string }>;
  readonly formatDay: (ms: number) => string;
}

export function resolveUsageWindow(input: UsageQueryInput, nowMs: number): ResolvedWindow {
  const rawDays = input.days;
  const days: 1 | 7 | 30 | 90 =
    rawDays === 1 || rawDays === 7 || rawDays === 30 || rawDays === 90 ? rawDays : 30;
  const { zone, formatDay } = makeDayFormatter(input.timeZone ?? DEFAULT_TIME_ZONE);

  if (days === 1) {
    const parsedSince = input.sinceTime ? Date.parse(input.sinceTime) : NaN;
    const parsedUntil = input.untilTime ? Date.parse(input.untilTime) : NaN;
    const validExplicit =
      Number.isFinite(parsedSince) &&
      Number.isFinite(parsedUntil) &&
      parsedUntil > parsedSince &&
      parsedUntil - parsedSince <= 25 * HOUR_MS;
    const untilTimeMs = validExplicit ? parsedUntil : (Math.floor(nowMs / HOUR_MS) + 1) * HOUR_MS;
    const sinceTimeMs = validExplicit ? parsedSince : untilTimeMs - 24 * HOUR_MS;
    const slotCount = Math.max(1, Math.min(24, Math.ceil((untilTimeMs - sinceTimeMs) / HOUR_MS)));
    const slots: Array<{ key: string; day: string }> = [];
    for (let i = 0; i < slotCount; i += 1) {
      const startMs = sinceTimeMs + i * HOUR_MS;
      slots.push({ key: new Date(startMs).toISOString(), day: formatDay(startMs) });
    }
    return {
      days,
      resolution: "hour",
      timeZone: zone,
      sinceDay: formatDay(sinceTimeMs),
      untilDay: formatDay(untilTimeMs - 1),
      sinceTimeMs,
      untilTimeMs,
      sinceTime: new Date(sinceTimeMs).toISOString(),
      untilTime: new Date(untilTimeMs).toISOString(),
      slots,
      formatDay,
    };
  }

  const today = formatDay(nowMs);
  const explicit =
    input.sinceDay &&
    input.untilDay &&
    DAY_RE.test(input.sinceDay) &&
    DAY_RE.test(input.untilDay) &&
    input.sinceDay <= input.untilDay;
  const untilDay = explicit ? input.untilDay! : today;
  const sinceDay = explicit
    ? input.sinceDay!
    : new Date(Date.parse(`${today}T12:00:00Z`) - (days - 1) * DAY_MS).toISOString().slice(0, 10);
  const slots = enumerateDays(sinceDay, untilDay).map((day) => ({ key: day, day }));
  return {
    days,
    resolution: "day",
    timeZone: zone,
    sinceDay,
    untilDay,
    slots,
    formatDay,
  };
}

function emptyCategoryCost(): {
  input: number;
  cacheRead: number;
  cacheWrite: number;
  output: number;
  unsplit: number;
} {
  return { input: 0, cacheRead: 0, cacheWrite: 0, output: 0, unsplit: 0 };
}

function addCategoryCost(
  target: { input: number; cacheRead: number; cacheWrite: number; output: number; unsplit: number },
  category: UsageCategoryCost | null,
  costUsd: number,
): void {
  if (category !== null) {
    target.input += category.input;
    target.cacheRead += category.cacheRead;
    target.cacheWrite += category.cacheWrite;
    target.output += category.output;
  } else if (costUsd > 0) {
    target.unsplit += costUsd;
  }
}

function roundUsd(value: number): number {
  return Math.round(value * 1e6) / 1e6;
}

function roundCat(c: {
  input: number;
  cacheRead: number;
  cacheWrite: number;
  output: number;
  unsplit: number;
}): CategoryCost {
  return {
    input: roundUsd(c.input),
    cacheRead: roundUsd(c.cacheRead),
    cacheWrite: roundUsd(c.cacheWrite),
    output: roundUsd(c.output),
    unsplit: roundUsd(c.unsplit),
  };
}

function rootOwnerThreadId(attribution: ClientAttribution, startId: string): string {
  let cur = startId;
  const seen = new Set<string>();
  while (!seen.has(cur)) {
    seen.add(cur);
    const meta = attribution.threads.get(cur);
    if (!meta || !meta.lineageParent || meta.lineageRel !== "subagent") break;
    cur = meta.lineageParent;
  }
  return cur;
}

function sharedCodexSessions(files: readonly AttributedFileRecords[]): ReadonlySet<string> {
  const firstFile = new Map<string, number>();
  const shared = new Set<string>();
  for (const [index, file] of files.entries()) {
    if (file.provider !== "codex") continue;
    let prev = "";
    for (const { sessionId } of file.records) {
      if (!sessionId || sessionId === prev) continue;
      prev = sessionId;
      const first = firstFile.get(sessionId);
      if (first === undefined) firstFile.set(sessionId, index);
      else if (first !== index) shared.add(sessionId);
    }
  }
  return shared;
}

async function sharedCodexSessionsAsync(
  files: readonly AttributedFileRecords[],
): Promise<ReadonlySet<string>> {
  const firstFile = new Map<string, number>();
  const shared = new Set<string>();
  let seen = 0;
  for (const [index, file] of files.entries()) {
    if (file.provider !== "codex") continue;
    let prev = "";
    for (const { sessionId } of file.records) {
      seen += 1;
      if (seen % AGGREGATE_YIELD_EVERY === 0) {
        await yieldToEventLoop();
      }
      if (!sessionId || sessionId === prev) continue;
      prev = sessionId;
      const first = firstFile.get(sessionId);
      if (first === undefined) firstFile.set(sessionId, index);
      else if (first !== index) shared.add(sessionId);
    }
  }
  return shared;
}

export interface AggregateClientOptions {
  readonly window: ResolvedWindow;
  readonly attribution: ClientAttribution;
  readonly files: readonly AttributedFileRecords[];
  readonly rates: RateTable;
  readonly priceOverrides?: RateTable;
  readonly modelAliases?: ReadonlyMap<string, string>;
  readonly projectId?: string | null;
  readonly pricing: T4UsageReport["pricing"];
  readonly scanDurationMs: number;
  readonly readAt: string;
  readonly cached: boolean;
  readonly legacyCwdMatches?: number;
}

interface PendingContribution {
  record: UsageRecord;
  readonly inWindow: boolean;
  readonly slotKey: string;
  readonly day: string;
  readonly rootThreadId: string | null;
  readonly projectId: string;
  readonly projectTitle: string;
  readonly subagentKind: "main" | "native" | "delegated";
}

function mapModel(
  record: UsageRecord,
  rates: RateTable,
  aliases?: ReadonlyMap<string, string>,
): UsageRecord {
  const mapped = aliases?.get(record.model);
  if (mapped === undefined) {
    if (record.provider === "antigravity") {
      // t4 (AI-229): one row per model, as for Claude and Codex - Antigravity's effort, routing
      // and serving names (gemini-4-neon-xhigh, gemini-4-neon-s) report as the model they price as.
      const { rateModel, ...rest } = record;
      const model = rateModel ?? antigravityRateModel(record.model);
      return model === record.model && rateModel === undefined ? record : { ...rest, model };
    }
    return record;
  }
  const { rateModel: _prev, ...rest } = record;
  const rateModel =
    lookupRate(rates, mapped) === null && record.provider === "antigravity"
      ? antigravityRateModel(mapped)
      : undefined;
  return rateModel === undefined
    ? { ...rest, model: mapped }
    : { ...rest, model: mapped, rateModel };
}

function createClientUsageAggregator(
  options: AggregateClientOptions,
  crossFileCodex: ReadonlySet<string>,
) {
  const { window, attribution, files, rates, priceOverrides, modelAliases } = options;
  const projectFilter = options.projectId?.trim() || null;

  const keyed = new Map<string, PendingContribution>();
  const unkeyed: PendingContribution[] = [];

  const placeSlot = (timestampMs: number): { slotKey: string; day: string } | null => {
    if (window.resolution === "hour") {
      if (
        window.sinceTimeMs === undefined ||
        window.untilTimeMs === undefined ||
        timestampMs < window.sinceTimeMs ||
        timestampMs >= window.untilTimeMs
      ) {
        return null;
      }
      const idx = Math.floor((timestampMs - window.sinceTimeMs) / HOUR_MS);
      const slot = window.slots[idx];
      return slot ? { slotKey: slot.key, day: slot.day } : null;
    }
    const day = window.formatDay(timestampMs);
    if (day < window.sinceDay || day > window.untilDay) return null;
    return { slotKey: day, day };
  };

  const ingestRecord = (
    file: AttributedFileRecords,
    raw: UsageRecord,
    eventOccurrences: Map<string, number>,
  ): void => {
    if (raw.provider === "claude" && raw.model === CLAUDE_SYNTHETIC_MODEL) return;
    const mapped = mapModel(raw, rates, modelAliases);
    let dedupeKey = mapped.dedupeKey;
    if (mapped.provider === "codex" && crossFileCodex.has(mapped.sessionId)) {
      const key = JSON.stringify([
        mapped.provider,
        mapped.sessionId,
        mapped.timestampMs,
        mapped.model,
        mapped.totals,
      ]);
      const occ = (eventOccurrences.get(key) ?? 0) + 1;
      eventOccurrences.set(key, occ);
      dedupeKey = `${key}:${occ}`;
    }

    if (dedupeKey !== null) {
      const held = keyed.get(dedupeKey);
      if (held !== undefined) {
        if (held.inWindow) held.record = mergeUsageCopies(held.record, mapped);
        return;
      }
    }

    const placed = placeSlot(mapped.timestampMs);
    if (placed === null) {
      // Still claim keyed copies before/outside the window so resumed transcripts aren't counted twice.
      if (dedupeKey !== null) {
        keyed.set(dedupeKey, {
          record: mapped,
          inWindow: false,
          slotKey: "",
          day: "",
          rootThreadId: null,
          projectId: "",
          projectTitle: "",
          subagentKind: "main",
        });
      }
      return;
    }

    const sessionOwner = mapped.sessionId ? attribution.sessions.get(mapped.sessionId) : undefined;
    const rawThreadId = sessionOwner?.threadId ?? file.fallbackThreadId ?? null;
    const rootTid = rawThreadId ? rootOwnerThreadId(attribution, rawThreadId) : null;
    const meta = rootTid ? attribution.threads.get(rootTid) : undefined;
    const subagentKind: "main" | "native" | "delegated" =
      file.forceSubagentKind ??
      (sessionOwner && sessionOwner.subagentKind !== "main"
        ? sessionOwner.subagentKind
        : rawThreadId && rootTid && rawThreadId !== rootTid
          ? "native"
          : "main");

    const projId = meta?.projectId ?? file.fallbackProject?.id ?? "(unassigned)";
    const projTitle =
      meta?.projectTitle ??
      file.fallbackProject?.title ??
      attribution.projects.get(projId) ??
      "(unassigned)";

    const contrib: PendingContribution = {
      record: mapped,
      inWindow: true,
      slotKey: placed.slotKey,
      day: placed.day,
      rootThreadId: rootTid,
      projectId: projId,
      projectTitle: projTitle,
      subagentKind,
    };
    if (dedupeKey !== null) keyed.set(dedupeKey, contrib);
    else unkeyed.push(contrib);
  };

  // Mutable accumulators
  const seriesMap = new Map<
    string,
    {
      day: string;
      costUsd: number;
      totalTokens: number;
      byProvider: Map<string, { costUsd: number; totalTokens: number }>;
    }
  >();
  for (const slot of window.slots) {
    seriesMap.set(slot.key, {
      day: slot.day,
      costUsd: 0,
      totalTokens: 0,
      byProvider: new Map(),
    });
  }

  const providerMap = new Map<
    string,
    {
      costUsd: number;
      cacheSavingsUsd: number;
      totalTokens: number;
      uncachedInputTokens: number;
      cachedInputTokens: number;
      cacheCreationTokens: number;
      outputTokens: number;
      reasoningTokens: number;
      records: number;
      unpricedRecords: number;
      unpricedTokens: number;
      sessions: Set<string>;
      categoryCost: ReturnType<typeof emptyCategoryCost>;
    }
  >();

  const modelMap = new Map<
    string,
    {
      provider: string;
      model: string;
      costUsd: number;
      cacheSavingsUsd: number;
      totalTokens: number;
      uncachedInputTokens: number;
      cachedInputTokens: number;
      cacheCreationTokens: number;
      outputTokens: number;
      reasoningTokens: number;
      records: number;
      unpricedRecords: number;
      unpricedTokens: number;
      categoryCost: ReturnType<typeof emptyCategoryCost>;
    }
  >();

  const projectMap = new Map<
    string,
    {
      id: string;
      title: string;
      costUsd: number;
      totalTokens: number;
      mainCostUsd: number;
      subagentCostUsd: number;
      threads: Set<string>;
      byProvider: Map<string, { costUsd: number; totalTokens: number }>;
    }
  >();

  const threadTotals = new Map<
    string,
    {
      costUsd: number;
      totalTokens: number;
      mainCostUsd: number;
      mainTokens: number;
      subagentCostUsd: number;
      subagentTokens: number;
    }
  >();

  const totalSessions = new Set<string>();
  const totalThreads = new Set<string>();
  const activeDaySet = new Set<string>();
  const totalCat = emptyCategoryCost();

  let costUsd = 0;
  let savingsUsd = 0;
  let uncachedInputTokens = 0;
  let cachedInputTokens = 0;
  let cacheCreationTokens = 0;
  let outputTokens = 0;
  let reasoningTokens = 0;
  let records = 0;
  let unpricedRecords = 0;
  let unpricedTokens = 0;
  let mainCostUsd = 0;
  let mainTokens = 0;
  let subagentCostUsd = 0;
  let subagentTokens = 0;
  let nativeSubagentCostUsd = 0;
  let nativeSubagentTokens = 0;
  let delegatedSubagentCostUsd = 0;
  let delegatedSubagentTokens = 0;
  let unattributedRecords = 0;

  let unlinkedThreadlessCost = 0;
  let unlinkedThreadlessTokens = 0;
  let unlinkedThreadlessMainCost = 0;
  let unlinkedThreadlessSubCost = 0;

  const consume = (c: PendingContribution) => {
    if (!c.inWindow) return;
    if (projectFilter !== null && c.projectId !== projectFilter) return;

    const r = c.record;
    const priced = priceUsage(rates, r, priceOverrides);
    const saved = cacheSavingsUsd(rates, r, priceOverrides);
    const tok =
      r.totals.uncachedInputTokens +
      r.totals.cachedInputTokens +
      r.totals.cacheCreationTokens +
      r.totals.outputTokens;
    const isUnpriced = priced.costSource === "unpriced";

    costUsd += priced.costUsd;
    savingsUsd += saved;
    uncachedInputTokens += r.totals.uncachedInputTokens;
    cachedInputTokens += r.totals.cachedInputTokens;
    cacheCreationTokens += r.totals.cacheCreationTokens;
    outputTokens += r.totals.outputTokens;
    reasoningTokens += r.totals.reasoningTokens;
    records += 1;
    if (isUnpriced) {
      unpricedRecords += 1;
      unpricedTokens += tok;
    }
    addCategoryCost(totalCat, priced.categoryCostUsd, priced.costUsd);
    if (r.sessionId) totalSessions.add(`${r.provider}:${r.sessionId}`);
    if (tok > 0 || priced.costUsd > 0) activeDaySet.add(c.day);

    if (c.subagentKind === "main") {
      mainCostUsd += priced.costUsd;
      mainTokens += tok;
    } else {
      subagentCostUsd += priced.costUsd;
      subagentTokens += tok;
      if (c.subagentKind === "delegated") {
        delegatedSubagentCostUsd += priced.costUsd;
        delegatedSubagentTokens += tok;
      } else {
        nativeSubagentCostUsd += priced.costUsd;
        nativeSubagentTokens += tok;
      }
    }

    // Series
    const s = seriesMap.get(c.slotKey);
    if (s) {
      s.costUsd += priced.costUsd;
      s.totalTokens += tok;
      let sp = s.byProvider.get(r.provider);
      if (!sp) {
        sp = { costUsd: 0, totalTokens: 0 };
        s.byProvider.set(r.provider, sp);
      }
      sp.costUsd += priced.costUsd;
      sp.totalTokens += tok;
    }

    // Provider
    let p = providerMap.get(r.provider);
    if (!p) {
      p = {
        costUsd: 0,
        cacheSavingsUsd: 0,
        totalTokens: 0,
        uncachedInputTokens: 0,
        cachedInputTokens: 0,
        cacheCreationTokens: 0,
        outputTokens: 0,
        reasoningTokens: 0,
        records: 0,
        unpricedRecords: 0,
        unpricedTokens: 0,
        sessions: new Set(),
        categoryCost: emptyCategoryCost(),
      };
      providerMap.set(r.provider, p);
    }
    p.costUsd += priced.costUsd;
    p.cacheSavingsUsd += saved;
    p.totalTokens += tok;
    p.uncachedInputTokens += r.totals.uncachedInputTokens;
    p.cachedInputTokens += r.totals.cachedInputTokens;
    p.cacheCreationTokens += r.totals.cacheCreationTokens;
    p.outputTokens += r.totals.outputTokens;
    p.reasoningTokens += r.totals.reasoningTokens;
    p.records += 1;
    if (isUnpriced) {
      p.unpricedRecords += 1;
      p.unpricedTokens += tok;
    }
    if (r.sessionId) p.sessions.add(r.sessionId);
    addCategoryCost(p.categoryCost, priced.categoryCostUsd, priced.costUsd);

    // Model
    const mk = `${r.provider}\0${r.model}`;
    let m = modelMap.get(mk);
    if (!m) {
      m = {
        provider: r.provider,
        model: r.model,
        costUsd: 0,
        cacheSavingsUsd: 0,
        totalTokens: 0,
        uncachedInputTokens: 0,
        cachedInputTokens: 0,
        cacheCreationTokens: 0,
        outputTokens: 0,
        reasoningTokens: 0,
        records: 0,
        unpricedRecords: 0,
        unpricedTokens: 0,
        categoryCost: emptyCategoryCost(),
      };
      modelMap.set(mk, m);
    }
    m.costUsd += priced.costUsd;
    m.cacheSavingsUsd += saved;
    m.totalTokens += tok;
    m.uncachedInputTokens += r.totals.uncachedInputTokens;
    m.cachedInputTokens += r.totals.cachedInputTokens;
    m.cacheCreationTokens += r.totals.cacheCreationTokens;
    m.outputTokens += r.totals.outputTokens;
    m.reasoningTokens += r.totals.reasoningTokens;
    m.records += 1;
    if (isUnpriced) {
      m.unpricedRecords += 1;
      m.unpricedTokens += tok;
    }
    addCategoryCost(m.categoryCost, priced.categoryCostUsd, priced.costUsd);

    // Project
    let proj = projectMap.get(c.projectId);
    if (!proj) {
      proj = {
        id: c.projectId,
        title: c.projectTitle,
        costUsd: 0,
        totalTokens: 0,
        mainCostUsd: 0,
        subagentCostUsd: 0,
        threads: new Set(),
        byProvider: new Map(),
      };
      projectMap.set(c.projectId, proj);
    }
    proj.costUsd += priced.costUsd;
    proj.totalTokens += tok;
    if (c.subagentKind === "main") proj.mainCostUsd += priced.costUsd;
    else proj.subagentCostUsd += priced.costUsd;
    if (c.rootThreadId) proj.threads.add(c.rootThreadId);
    let pp = proj.byProvider.get(r.provider);
    if (!pp) {
      pp = { costUsd: 0, totalTokens: 0 };
      proj.byProvider.set(r.provider, pp);
    }
    pp.costUsd += priced.costUsd;
    pp.totalTokens += tok;

    // Thread
    if (c.rootThreadId) {
      totalThreads.add(c.rootThreadId);
      let tt = threadTotals.get(c.rootThreadId);
      if (!tt) {
        tt = {
          costUsd: 0,
          totalTokens: 0,
          mainCostUsd: 0,
          mainTokens: 0,
          subagentCostUsd: 0,
          subagentTokens: 0,
        };
        threadTotals.set(c.rootThreadId, tt);
      }
      tt.costUsd += priced.costUsd;
      tt.totalTokens += tok;
      if (c.subagentKind === "main") {
        tt.mainCostUsd += priced.costUsd;
        tt.mainTokens += tok;
      } else {
        tt.subagentCostUsd += priced.costUsd;
        tt.subagentTokens += tok;
      }
    } else {
      unattributedRecords += 1;
      unlinkedThreadlessCost += priced.costUsd;
      unlinkedThreadlessTokens += tok;
      if (c.subagentKind === "main") unlinkedThreadlessMainCost += priced.costUsd;
      else unlinkedThreadlessSubCost += priced.costUsd;
    }
  };

  const finalize = (): T4UsageReport => {
    const makeThreadItem = (tid: string, splitCount?: number): T4UsageThreadItem => {
      const meta = attribution.threads.get(tid);
      const tt = threadTotals.get(tid)!;
      const divisor = splitCount && splitCount > 1 ? splitCount : 1;
      return {
        id: tid,
        title: meta?.title || tid,
        projectId: meta?.projectId ?? "(unassigned)",
        projectTitle: meta?.projectTitle ?? "(unassigned)",
        role: meta?.roleKey ?? "owner",
        roleTitle: meta?.roleTitle ?? null,
        costUsd: roundUsd(tt.costUsd / divisor),
        totalTokens: Math.round(tt.totalTokens / divisor),
        mainCostUsd: roundUsd(tt.mainCostUsd / divisor),
        subagentCostUsd: roundUsd(tt.subagentCostUsd / divisor),
        issues: meta ? meta.issues.map((i) => i.identifier) : [],
        ...(splitCount && splitCount > 1 ? { splitCount } : {}),
      };
    };

    // Spawn tree adjacency: parent -> direct spawned children
    const childrenByParent = new Map<string, string[]>();
    for (const meta of attribution.threads.values()) {
      if (!meta.spawnParent || meta.spawnParent === meta.id) continue;
      let list = childrenByParent.get(meta.spawnParent);
      if (!list) {
        list = [];
        childrenByParent.set(meta.spawnParent, list);
      }
      list.push(meta.id);
    }

    const descendantsOf = (rootId: string): string[] => {
      const result: string[] = [];
      const seen = new Set<string>([rootId]);
      const queue = [...(childrenByParent.get(rootId) ?? [])];
      while (queue.length > 0) {
        const next = queue.shift()!;
        if (seen.has(next)) continue;
        seen.add(next);
        result.push(next);
        const kids = childrenByParent.get(next);
        if (kids) queue.push(...kids);
      }
      return result;
    };

    // Roles breakdown
    const roleMap = new Map<
      string,
      {
        key: string;
        label: string;
        group: "owner" | "pm" | "release-manager" | "standing";
        costUsd: number;
        totalTokens: number;
        mainCostUsd: number;
        mainTokens: number;
        subagentCostUsd: number;
        subagentTokens: number;
        threadIds: string[];
      }
    >();

    const ensureRole = (key: string, group: "owner" | "pm" | "release-manager" | "standing") => {
      let entry = roleMap.get(key);
      if (!entry) {
        entry = {
          key,
          label: labelForRole(key),
          group,
          costUsd: 0,
          totalTokens: 0,
          mainCostUsd: 0,
          mainTokens: 0,
          subagentCostUsd: 0,
          subagentTokens: 0,
          threadIds: [],
        };
        roleMap.set(key, entry);
      }
      return entry;
    };

    for (const [tid, tt] of threadTotals) {
      const meta = attribution.threads.get(tid);
      const roleKey = meta?.roleKey ?? "owner";
      const group = meta?.role ?? "owner";
      const entry = ensureRole(roleKey, group);
      entry.costUsd += tt.costUsd;
      entry.totalTokens += tt.totalTokens;
      entry.mainCostUsd += tt.mainCostUsd;
      entry.mainTokens += tt.mainTokens;
      entry.subagentCostUsd += tt.subagentCostUsd;
      entry.subagentTokens += tt.subagentTokens;
      entry.threadIds.push(tid);
    }

    // Legacy cwd-matched / unlinked Antigravity records without a T3 thread id count under owner so totals match.
    if (unlinkedThreadlessTokens > 0 || unlinkedThreadlessCost > 0) {
      const ownerRole = ensureRole("owner", "owner");
      ownerRole.costUsd += unlinkedThreadlessCost;
      ownerRole.totalTokens += unlinkedThreadlessTokens;
      ownerRole.mainCostUsd += unlinkedThreadlessMainCost;
      ownerRole.subagentCostUsd += unlinkedThreadlessSubCost;
      // Approximate split for tokens if threadless had subagents (legacy Codex rollouts are main).
      if (unlinkedThreadlessCost > 0) {
        const mainFrac = unlinkedThreadlessMainCost / unlinkedThreadlessCost;
        ownerRole.mainTokens += Math.round(unlinkedThreadlessTokens * mainFrac);
        ownerRole.subagentTokens += Math.round(unlinkedThreadlessTokens * (1 - mainFrac));
      } else {
        ownerRole.mainTokens += unlinkedThreadlessTokens;
      }
    }

    const roles = [...roleMap.values()]
      .sort((a, b) => b.costUsd - a.costUsd || b.totalTokens - a.totalTokens)
      .map((entry) => ({
        key: entry.key,
        label: entry.label,
        group: entry.group,
        costUsd: roundUsd(entry.costUsd),
        totalTokens: entry.totalTokens,
        mainCostUsd: roundUsd(entry.mainCostUsd),
        mainTokens: entry.mainTokens,
        subagentCostUsd: roundUsd(entry.subagentCostUsd),
        subagentTokens: entry.subagentTokens,
        threads: entry.threadIds.length,
        topThreads: entry.threadIds
          .map((tid) => makeThreadItem(tid))
          .sort((a, b) => b.costUsd - a.costUsd || b.totalTokens - a.totalTokens)
          .slice(0, MAX_ROLE_TOP_THREADS),
      }));

    // PM trees (every PM thread that spent tokens itself OR had spawned descendants with spend)
    const pmTrees: Array<T4UsageReport["pmTrees"][number]> = [];
    for (const meta of attribution.threads.values()) {
      if (meta.role !== "pm") continue;
      const selfTt = threadTotals.get(meta.id);
      const descIds = descendantsOf(meta.id).filter((id) => threadTotals.has(id));
      if (!selfTt && descIds.length === 0) continue;

      let childrenCost = 0;
      let childrenMainCost = 0;
      let childrenSubCost = 0;
      let childrenTokens = 0;
      for (const cid of descIds) {
        const ctt = threadTotals.get(cid)!;
        childrenCost += ctt.costUsd;
        childrenMainCost += ctt.mainCostUsd;
        childrenSubCost += ctt.subagentCostUsd;
        childrenTokens += ctt.totalTokens;
      }
      const selfCost = selfTt?.costUsd ?? 0;
      const selfMainCost = selfTt?.mainCostUsd ?? 0;
      const selfSubCost = selfTt?.subagentCostUsd ?? 0;
      const selfTok = selfTt?.totalTokens ?? 0;
      if (selfCost + childrenCost <= 0 && selfTok + childrenTokens <= 0) continue;

      pmTrees.push({
        id: meta.id,
        title: meta.title || meta.id,
        projectId: meta.projectId,
        projectTitle: meta.projectTitle,
        issues: meta.issues,
        selfCostUsd: roundUsd(selfCost),
        selfMainCostUsd: roundUsd(selfMainCost),
        selfSubagentCostUsd: roundUsd(selfSubCost),
        selfTokens: selfTok,
        childrenCostUsd: roundUsd(childrenCost),
        childrenMainCostUsd: roundUsd(childrenMainCost),
        childrenSubagentCostUsd: roundUsd(childrenSubCost),
        childrenTokens,
        totalCostUsd: roundUsd(selfCost + childrenCost),
        totalTokens: selfTok + childrenTokens,
        childCount: descIds.length,
        children: descIds
          .map((cid) => makeThreadItem(cid))
          .sort((a, b) => b.costUsd - a.costUsd || b.totalTokens - a.totalTokens)
          .slice(0, MAX_PM_CHILDREN),
      });
    }
    pmTrees.sort((a, b) => b.totalCostUsd - a.totalCostUsd || b.totalTokens - a.totalTokens);

    // Linear issues breakdown (multi-issue threads split evenly for directCost so direct + unlinked === total)
    const issueMap = new Map<
      string,
      {
        identifier: string;
        url: string | null;
        title: string | null;
        projectId: string;
        projectTitle: string;
        isPm: boolean;
        directCostUsd: number;
        directTokens: number;
        directMainCostUsd: number;
        directSubagentCostUsd: number;
        directThreads: Array<{ tid: string; splitCount: number }>;
      }
    >();

    let unlinkedCost = unlinkedThreadlessCost;
    let unlinkedTokens = unlinkedThreadlessTokens;
    let unlinkedMainCost = unlinkedThreadlessMainCost;
    let unlinkedSubCost = unlinkedThreadlessSubCost;
    let unlinkedThreadCount = 0;

    for (const [tid, tt] of threadTotals) {
      const meta = attribution.threads.get(tid);
      const linked = meta?.issues ?? [];
      if (linked.length === 0) {
        unlinkedCost += tt.costUsd;
        unlinkedTokens += tt.totalTokens;
        unlinkedMainCost += tt.mainCostUsd;
        unlinkedSubCost += tt.subagentCostUsd;
        unlinkedThreadCount += 1;
        continue;
      }
      const split = linked.length;
      for (const iss of linked) {
        let row = issueMap.get(iss.identifier);
        if (!row) {
          row = {
            identifier: iss.identifier,
            url: iss.url,
            title: iss.title,
            projectId: meta?.projectId ?? "(unassigned)",
            projectTitle: meta?.projectTitle ?? "(unassigned)",
            isPm: meta?.role === "pm",
            directCostUsd: 0,
            directTokens: 0,
            directMainCostUsd: 0,
            directSubagentCostUsd: 0,
            directThreads: [],
          };
          issueMap.set(iss.identifier, row);
        } else {
          if (!row.url && iss.url) row.url = iss.url;
          if (!row.title && iss.title) row.title = iss.title;
          if (meta?.role === "pm") row.isPm = true;
        }
        row.directCostUsd += tt.costUsd / split;
        row.directTokens += tt.totalTokens / split;
        row.directMainCostUsd += tt.mainCostUsd / split;
        row.directSubagentCostUsd += tt.subagentCostUsd / split;
        row.directThreads.push({ tid, splitCount: split });
      }
    }

    // Also include PM issues that had 0 direct spend in this window if their spawned children spent in this window.
    for (const pm of pmTrees) {
      for (const iss of pm.issues) {
        if (issueMap.has(iss.identifier)) continue;
        issueMap.set(iss.identifier, {
          identifier: iss.identifier,
          url: iss.url,
          title: iss.title,
          projectId: pm.projectId,
          projectTitle: pm.projectTitle,
          isPm: true,
          directCostUsd: 0,
          directTokens: 0,
          directMainCostUsd: 0,
          directSubagentCostUsd: 0,
          directThreads: [],
        });
      }
    }

    // Compute rolled-up totals (direct thread(s) + unique spawned descendants with spend).
    const pmByIssue = new Map<string, string[]>();
    for (const meta of attribution.threads.values()) {
      for (const iss of meta.issues) {
        let list = pmByIssue.get(iss.identifier);
        if (!list) {
          list = [];
          pmByIssue.set(iss.identifier, list);
        }
        list.push(meta.id);
      }
    }

    const issues = [...issueMap.values()]
      .map((row) => {
        const directSet = new Set(row.directThreads.map((x) => x.tid));
        const allOwners = pmByIssue.get(row.identifier) ?? [];
        const extraDesc = new Set<string>();
        for (const ownerTid of allOwners) {
          for (const descId of descendantsOf(ownerTid)) {
            if (!directSet.has(descId) && threadTotals.has(descId)) {
              extraDesc.add(descId);
            }
          }
        }
        let extraCost = 0;
        let extraTok = 0;
        for (const did of extraDesc) {
          const dtt = threadTotals.get(did)!;
          extraCost += dtt.costUsd;
          extraTok += dtt.totalTokens;
        }
        return {
          identifier: row.identifier,
          url: row.url,
          title: row.title,
          projectId: row.projectId,
          projectTitle: row.projectTitle,
          isPm: row.isPm || extraDesc.size > 0,
          directCostUsd: roundUsd(row.directCostUsd),
          directTokens: Math.round(row.directTokens),
          directMainCostUsd: roundUsd(row.directMainCostUsd),
          directSubagentCostUsd: roundUsd(row.directSubagentCostUsd),
          rolledUpCostUsd: roundUsd(row.directCostUsd + extraCost),
          rolledUpTokens: Math.round(row.directTokens + extraTok),
          threadCount: row.directThreads.length,
          rolledUpThreadCount: row.directThreads.length + extraDesc.size,
          threads: row.directThreads
            .map(({ tid, splitCount }) => makeThreadItem(tid, splitCount))
            .sort((a, b) => b.costUsd - a.costUsd || b.totalTokens - a.totalTokens)
            .slice(0, MAX_ISSUE_THREADS),
        };
      })
      .sort(
        (a, b) =>
          Math.max(b.directCostUsd, b.rolledUpCostUsd) -
            Math.max(a.directCostUsd, a.rolledUpCostUsd) ||
          Math.max(b.directTokens, b.rolledUpTokens) - Math.max(a.directTokens, a.rolledUpTokens),
      )
      .slice(0, MAX_ISSUES);

    const claudeFiles = files.filter((f) => f.provider === "claude").length;
    const codexFiles = files.filter((f) => f.provider === "codex").length;
    const antigravityFiles = files.filter((f) => f.provider === "antigravity").length;

    const totalTokens =
      uncachedInputTokens + cachedInputTokens + cacheCreationTokens + outputTokens;

    return {
      readAt: options.readAt,
      timeZone: window.timeZone,
      days: window.days,
      resolution: window.resolution,
      sinceDay: window.sinceDay,
      untilDay: window.untilDay,
      ...(window.sinceTime ? { sinceTime: window.sinceTime } : {}),
      ...(window.untilTime ? { untilTime: window.untilTime } : {}),
      projectId: projectFilter,
      scanDurationMs: options.scanDurationMs,
      cached: options.cached,
      pricing: options.pricing,
      totals: {
        costUsd: roundUsd(costUsd),
        cacheSavingsUsd: roundUsd(savingsUsd),
        totalTokens,
        uncachedInputTokens,
        cachedInputTokens,
        cacheCreationTokens,
        outputTokens,
        reasoningTokens,
        records,
        unpricedRecords,
        unpricedTokens,
        sessions: totalSessions.size,
        threads: totalThreads.size,
        activeDays: activeDaySet.size,
        mainCostUsd: roundUsd(mainCostUsd),
        mainTokens,
        subagentCostUsd: roundUsd(subagentCostUsd),
        subagentTokens,
        nativeSubagentCostUsd: roundUsd(nativeSubagentCostUsd),
        nativeSubagentTokens,
        delegatedSubagentCostUsd: roundUsd(delegatedSubagentCostUsd),
        delegatedSubagentTokens,
        categoryCost: roundCat(totalCat),
      },
      series: window.slots.map((slot) => {
        const s = seriesMap.get(slot.key)!;
        const byProvider: Record<string, { costUsd: number; totalTokens: number }> = {};
        for (const [pk, pv] of s.byProvider) {
          byProvider[pk] = { costUsd: roundUsd(pv.costUsd), totalTokens: pv.totalTokens };
        }
        return {
          key: slot.key,
          day: s.day,
          costUsd: roundUsd(s.costUsd),
          totalTokens: s.totalTokens,
          byProvider,
        };
      }),
      providers: [...providerMap.entries()]
        .sort((a, b) => b[1].costUsd - a[1].costUsd || b[1].totalTokens - a[1].totalTokens)
        .map(([provider, p]) => ({
          provider,
          costUsd: roundUsd(p.costUsd),
          cacheSavingsUsd: roundUsd(p.cacheSavingsUsd),
          totalTokens: p.totalTokens,
          uncachedInputTokens: p.uncachedInputTokens,
          cachedInputTokens: p.cachedInputTokens,
          cacheCreationTokens: p.cacheCreationTokens,
          outputTokens: p.outputTokens,
          reasoningTokens: p.reasoningTokens,
          records: p.records,
          unpricedRecords: p.unpricedRecords,
          unpricedTokens: p.unpricedTokens,
          sessions: p.sessions.size,
          categoryCost: roundCat(p.categoryCost),
        })),
      models: [...modelMap.values()]
        .sort((a, b) => b.costUsd - a.costUsd || b.totalTokens - a.totalTokens)
        .map((m) => ({
          provider: m.provider,
          model: m.model,
          costUsd: roundUsd(m.costUsd),
          cacheSavingsUsd: roundUsd(m.cacheSavingsUsd),
          totalTokens: m.totalTokens,
          uncachedInputTokens: m.uncachedInputTokens,
          cachedInputTokens: m.cachedInputTokens,
          cacheCreationTokens: m.cacheCreationTokens,
          outputTokens: m.outputTokens,
          reasoningTokens: m.reasoningTokens,
          records: m.records,
          unpricedRecords: m.unpricedRecords,
          unpricedTokens: m.unpricedTokens,
          categoryCost: roundCat(m.categoryCost),
        })),
      projects: [...projectMap.values()]
        .sort((a, b) => b.costUsd - a.costUsd || b.totalTokens - a.totalTokens)
        .map((proj) => {
          const byProvider: Record<string, { costUsd: number; totalTokens: number }> = {};
          for (const [pk, pv] of proj.byProvider) {
            byProvider[pk] = { costUsd: roundUsd(pv.costUsd), totalTokens: pv.totalTokens };
          }
          return {
            id: proj.id,
            title: proj.title,
            costUsd: roundUsd(proj.costUsd),
            totalTokens: proj.totalTokens,
            mainCostUsd: roundUsd(proj.mainCostUsd),
            subagentCostUsd: roundUsd(proj.subagentCostUsd),
            threads: proj.threads.size,
            byProvider,
          };
        }),
      roles,
      pmTrees,
      issues,
      unlinkedIssues: {
        costUsd: roundUsd(unlinkedCost),
        totalTokens: Math.round(unlinkedTokens),
        mainCostUsd: roundUsd(unlinkedMainCost),
        subagentCostUsd: roundUsd(unlinkedSubCost),
        threadCount: unlinkedThreadCount,
      },
      sources: {
        scannedFiles: files.length,
        claudeFiles,
        codexFiles,
        antigravityFiles,
        legacyCwdMatches: options.legacyCwdMatches ?? 0,
        unattributedRecords,
      },
    };
  };

  return { keyed, unkeyed, ingestRecord, consume, finalize };
}

/** Pure aggregation: deduplicates, prices with T3's rate table, and builds Overview + Role + PM + Issue views. */
export function aggregateClientUsage(options: AggregateClientOptions): T4UsageReport {
  const crossFileCodex = sharedCodexSessions(options.files);
  const agg = createClientUsageAggregator(options, crossFileCodex);
  for (const file of options.files) {
    const eventOccurrences = new Map<string, number>();
    for (const raw of file.records) {
      agg.ingestRecord(file, raw, eventOccurrences);
    }
  }
  for (const c of agg.keyed.values()) agg.consume(c);
  for (const c of agg.unkeyed) agg.consume(c);
  return agg.finalize();
}

/**
 * Chunked async variant of `aggregateClientUsage` that yields with `setImmediate` every
 * `AGGREGATE_YIELD_EVERY` records across Codex session discovery, dedupe, and pricing/consume
 * loops so large ledgers never freeze the event loop. Output is identical to `aggregateClientUsage`.
 */
export async function aggregateClientUsageAsync(
  options: AggregateClientOptions,
): Promise<T4UsageReport> {
  const crossFileCodex = await sharedCodexSessionsAsync(options.files);
  const agg = createClientUsageAggregator(options, crossFileCodex);
  let processed = 0;
  for (const file of options.files) {
    const eventOccurrences = new Map<string, number>();
    for (const raw of file.records) {
      agg.ingestRecord(file, raw, eventOccurrences);
      processed += 1;
      if (processed % AGGREGATE_YIELD_EVERY === 0) {
        await yieldToEventLoop();
      }
    }
  }
  let consumed = 0;
  for (const c of agg.keyed.values()) {
    agg.consume(c);
    consumed += 1;
    if (consumed % AGGREGATE_YIELD_EVERY === 0) {
      await yieldToEventLoop();
    }
  }
  for (const c of agg.unkeyed) {
    agg.consume(c);
    consumed += 1;
    if (consumed % AGGREGATE_YIELD_EVERY === 0) {
      await yieldToEventLoop();
    }
  }
  return agg.finalize();
}

const RatesCacheFile = Schema.Struct({
  fetchedAtMs: Schema.Number,
  document: Schema.Unknown,
});
const decodeRatesCache = Schema.decodeUnknownEffect(Schema.fromJsonString(RatesCacheFile));
const encodeRatesCache = Schema.encodeEffect(Schema.fromJsonString(RatesCacheFile));

const FORMATS: ReadonlyMap<UsageProviderKind, TranscriptUsageFormat<unknown>> = new Map<
  UsageProviderKind,
  TranscriptUsageFormat<unknown>
>([
  ["claude", claudeUsageFormat],
  ["codex", codexUsageFormat],
]);

class T4UsageCompactionError extends Schema.TaggedError<T4UsageCompactionError>()(
  "T4UsageCompactionError",
  { cause: Schema.Defect() },
) {}

export class T4UsageMigrationError extends Schema.TaggedError<T4UsageMigrationError>()(
  "T4UsageMigrationError",
  { cause: Schema.Defect() },
) {}

export class T4UsageStoreError extends Schema.TaggedError<T4UsageStoreError>()(
  "T4UsageStoreError",
  { cause: Schema.Defect() },
) {
  override get message(): string {
    return "Token usage could not be read or updated.";
  }
}

const fromStore = <A>(run: () => Promise<A>) =>
  Effect.tryPromise({ try: run, catch: (cause) => new T4UsageStoreError({ cause }) });

export interface IngestUsageInput {
  readonly sourceKey: string;
  readonly provider: "claude" | "codex" | "antigravity";
  readonly records: readonly UsageRecord[];
  readonly mode?: IngestRemoteMode;
}

export class T4Usage extends Context.Service<
  T4Usage,
  {
    readonly readUsage: (
      input: UsageQueryInput,
    ) => Effect.Effect<T4UsageReport, T4UsageMigrationError | T4UsageStoreError>;
    readonly ingestUsage: (
      input: IngestUsageInput,
    ) => Effect.Effect<IngestRemoteResult, T4UsageMigrationError | T4UsageStoreError>;
  }
>()("t3/t4/T4Usage") {}

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const store = yield* T4Store.T4Store;
  const config = yield* ServerConfig.ServerConfig;
  const settingsService = yield* ServerSettings.ServerSettingsService;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const httpClient = yield* HttpClient.HttpClient;
  const homeDirectory = yield* HostProcess.HomeDirectory;
  const env = yield* HostProcess.Environment;

  const ratesCachePath = path.join(config.stateDir, RATES_CACHE_FILE_NAME);
  const usageDbPath = path.join(config.stateDir, USAGE_DB_FILE_NAME);
  const sharedUpstreamCachePath = path.join(config.stateDir, SCAN_CACHE_FILE_NAME);

  let usageStore: T4UsageStoreThread | null = null;
  let compactorFiber: Fiber.Fiber<void> | null = null;
  let upstreamSeedChecked = false;
  const antigravityCache = makeAntigravityUsageCache();
  const storeLoadLock = yield* Semaphore.make(1);
  const syncLock = yield* Semaphore.make(1);
  yield* Effect.addFinalizer(() =>
    Effect.gen(function* () {
      const fiber = compactorFiber;
      compactorFiber = null;
      if (fiber !== null) {
        yield* Fiber.interrupt(fiber);
      }
      const openStore = usageStore;
      usageStore = null;
      if (openStore !== null) yield* Effect.promise(() => openStore.close());
    }),
  );

  const maybeStartCompactor = Effect.fn("T4Usage.maybeStartCompactor")(function* (
    activeStore: T4UsageStoreThread,
  ) {
    const compactionDone = yield* fromStore(() => activeStore.call("isDedupeCompactionDone"));
    if (compactorFiber !== null || compactionDone) return;
    compactorFiber = yield* Effect.gen(function* () {
      yield* Effect.sleep(Duration.millis(COMPACT_INITIAL_DELAY_MS));
      while (true) {
        const step = yield* Effect.tryPromise({
          try: (signal) =>
            activeStore.compactDuplicatesBatch({
              maxFiles: COMPACT_BATCH_FILES,
              vacuumPages: COMPACT_VACUUM_PAGES,
              signal,
            }),
          catch: (cause) => new T4UsageCompactionError({ cause }),
        }).pipe(
          Effect.catchTags({
            T4UsageCompactionError: (error) =>
              Effect.logWarning("t4: background usage dedupe compaction paused", {
                cause: error.cause,
              }).pipe(
                Effect.as({
                  done: true,
                  filesScanned: 0,
                  filesCompacted: 0,
                  rowsRemoved: 0,
                  vacuumed: false,
                }),
              ),
          }),
        );
        if (step.done) break;
        yield* Effect.sleep(Duration.millis(COMPACT_TICK_INTERVAL_MS));
      }
    }).pipe(
      Effect.onExit(() =>
        Effect.sync(() => {
          compactorFiber = null;
        }),
      ),
      Effect.forkDetach,
    );
  });

  let rates: RateTable = new Map();
  let ratesFetchedAtMs: number | null = null;
  let ratesLastFailedAtMs: number | null = null;
  let ratesStatus: UsagePricing["status"] = "unavailable";
  let savedRatesLoaded = false;
  const ratesLock = yield* Semaphore.make(1);
  const checkedUnlisted = new Set<string>();

  const responseCache = new Map<
    string,
    { readonly atMs: number; readonly report: T4UsageReport }
  >();
  const inflight = new Map<
    string,
    Deferred.Deferred<T4UsageReport, T4UsageMigrationError | T4UsageStoreError>
  >();

  const writeAtomic = (filePath: string, contents: string | Iterable<string>) =>
    writeFileStringAtomically({ filePath, contents }).pipe(
      Effect.provideService(FileSystem.FileSystem, fileSystem),
      Effect.provideService(Path.Path, path),
    );

  const pricingInfo = (): T4UsageReport["pricing"] => ({
    status: ratesStatus,
    fetchedAt:
      ratesFetchedAtMs === null ? null : DateTime.formatIso(DateTime.makeUnsafe(ratesFetchedAtMs)),
    knownModels: rates.size,
  });

  const fetchRates = (url: string, accept = "application/json") =>
    httpClient.get(url, { headers: { accept } }).pipe(
      Effect.flatMap(HttpClientResponse.filterStatusOk),
      Effect.flatMap((res) => res.json),
      Effect.map((doc) => {
        const parsed = parseRateTable(doc);
        return parsed.size > 0 ? { document: doc, parsed } : null;
      }),
      Effect.timeout(10_000),
      Effect.catchCause(() => Effect.succeed(null)),
    );

  const ensureRates = (force: boolean) =>
    ratesLock.withPermit(
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        if (!savedRatesLoaded) {
          savedRatesLoaded = true;
          yield* fileSystem.readFileString(ratesCachePath).pipe(
            Effect.flatMap(decodeRatesCache),
            Effect.map((saved) => {
              const parsed = parseRateTable(saved.document);
              if (parsed.size > 0) {
                rates = parsed;
                ratesFetchedAtMs = saved.fetchedAtMs;
                ratesStatus = "cached";
              }
            }),
            Effect.ignoreCause,
          );
        }
        const maxAge = force ? RATES_REFRESH_FLOOR_MS : RATES_TTL_MS;
        if (ratesFetchedAtMs !== null && now - ratesFetchedAtMs < maxAge) return;
        if (ratesLastFailedAtMs !== null && now - ratesLastFailedAtMs < RATES_REFRESH_FLOOR_MS) {
          return;
        }
        let fetched = yield* fetchRates(LITELLM_RATES_URL);
        if (fetched === null) {
          fetched = yield* fetchRates(LITELLM_RATES_API_URL, "application/vnd.github.raw+json");
        }
        if (fetched === null) {
          ratesLastFailedAtMs = yield* Clock.currentTimeMillis;
          if (rates.size > 0) ratesStatus = "cached";
          return;
        }
        rates = fetched.parsed;
        ratesFetchedAtMs = now;
        ratesLastFailedAtMs = null;
        ratesStatus = "fresh";
        yield* encodeRatesCache({ fetchedAtMs: now, document: fetched.document }).pipe(
          Effect.flatMap((raw) => writeAtomic(ratesCachePath, raw)),
          Effect.ignoreCause,
        );
      }),
    );

  const loadAttribution = Effect.fn("T4Usage.loadAttribution")(function* () {
    const [
      projectRows,
      threadRows,
      providerThreadRows,
      subagentRows,
      v1SessionRows,
      releaseManagers,
      standingRoles,
      givenRoles,
      spawnParents,
      issueLinks,
      boxOwners,
    ] = yield* Effect.all([
      sql<{
        readonly project_id: string;
        readonly title: string;
        readonly workspace_root: string | null;
      }>`SELECT project_id, title, workspace_root FROM projection_projects`.pipe(
        NodeSqliteClient.readOnly,
        Effect.orElseSucceed(() => []),
      ),
      sql<{
        readonly thread_id: string;
        readonly project_id: string;
        readonly title: string;
        readonly parent_id: string | null;
        readonly rel: string | null;
      }>`
        SELECT thread_id, project_id, title,
          json_extract(payload_json, '$.lineage.parentThreadId') AS parent_id,
          json_extract(payload_json, '$.lineage.relationshipToParent') AS rel
        FROM orchestration_v2_projection_threads
      `.pipe(
        NodeSqliteClient.readOnly,
        Effect.orElseSucceed(() => []),
      ),
      sql<{
        readonly provider_thread_id: string;
        readonly thread_id: string | null;
        readonly provider: string;
        readonly native_id: string | null;
      }>`
        SELECT provider_thread_id, thread_id, provider,
          json_extract(payload_json, '$.nativeThreadRef.nativeId') AS native_id
        FROM orchestration_v2_projection_provider_threads
      `.pipe(
        NodeSqliteClient.readOnly,
        Effect.orElseSucceed(() => []),
      ),
      sql<{
        readonly thread_id: string;
        readonly provider: string;
        readonly provider_thread_id: string | null;
        readonly child_thread_id: string | null;
        readonly origin: string;
        readonly native_task_id: string | null;
      }>`
        SELECT thread_id, provider, provider_thread_id, child_thread_id, origin,
          json_extract(payload_json, '$.nativeTaskRef.nativeId') AS native_task_id
        FROM orchestration_v2_projection_subagents
      `.pipe(
        NodeSqliteClient.readOnly,
        Effect.orElseSucceed(() => []),
      ),
      sql<{
        readonly thread_id: string;
        readonly provider_session_id: string | null;
        readonly provider_thread_id: string | null;
      }>`
        SELECT thread_id, provider_session_id, provider_thread_id
        FROM projection_thread_sessions
      `.pipe(
        NodeSqliteClient.readOnly,
        Effect.orElseSucceed(() => []),
      ),
      store.releaseManagers().pipe(Effect.orElseSucceed(() => new Map<string, string>())),
      store.roles().pipe(Effect.orElseSucceed(() => [])),
      store.threadRoles().pipe(Effect.orElseSucceed(() => new Map<string, "pm" | "owner">())),
      store.spawnParents().pipe(Effect.orElseSucceed(() => new Map<string, string>())),
      store.issueLinks().pipe(Effect.orElseSucceed(() => [])),
      store
        .sessionBoxOwners()
        .pipe(Effect.orElseSucceed(() => new Map<string, T4Store.T4SessionBoxOwner>())),
    ]);

    const projects = new Map<string, string>();
    const workspaceRoots: WorkspaceRootEntry[] = [];
    for (const row of projectRows) {
      projects.set(row.project_id, row.title);
      if (row.workspace_root) {
        const clean = normalizeRoot(row.workspace_root);
        if (clean) {
          workspaceRoots.push({
            projectId: row.project_id,
            projectTitle: row.title,
            root: clean,
          });
        }
      }
    }

    const rmSet = new Set<string>(releaseManagers.values());
    const standingByThread = new Map<string, { kind: string; title: string }>();
    for (const r of standingRoles) {
      if (r.threadId) standingByThread.set(r.threadId, { kind: r.kind, title: r.title });
    }

    const issuesByThread = new Map<
      string,
      Array<{ identifier: string; url: string | null; title: string | null }>
    >();
    for (const link of issueLinks) {
      if (link.provider !== "linear") continue;
      let list = issuesByThread.get(link.threadId);
      if (!list) {
        list = [];
        issuesByThread.set(link.threadId, list);
      }
      if (!list.some((x) => x.identifier === link.identifier)) {
        list.push({ identifier: link.identifier, url: link.url, title: link.title });
      }
    }

    // Track subagent child thread origins before finalizing ThreadMeta
    const subagentChildParent = new Map<string, { parentId: string; origin: string }>();
    for (const sub of subagentRows) {
      if (sub.child_thread_id) {
        subagentChildParent.set(sub.child_thread_id, {
          parentId: sub.thread_id,
          origin: sub.origin,
        });
      }
    }

    const threads = new Map<string, ThreadMeta>();
    for (const row of threadRows) {
      const subInfo = subagentChildParent.get(row.thread_id);
      const lineageParent = row.parent_id ?? subInfo?.parentId ?? null;
      const lineageRel = row.rel ?? (subInfo ? "subagent" : null);
      const standing = standingByThread.get(row.thread_id);
      const given = givenRoles.get(row.thread_id);
      const isRm = rmSet.has(row.thread_id);
      let role: ThreadMeta["role"] = "owner";
      let roleKey = "owner";
      let roleTitle: string | null = null;
      if (isRm) {
        role = "release-manager";
        roleKey = "release-manager";
        roleTitle = standing?.title ?? row.title;
      } else if (standing) {
        role = "standing";
        roleKey = standing.kind;
        roleTitle = standing.title;
      } else if (given === "pm") {
        role = "pm";
        roleKey = "pm";
      } else if (given !== "owner" && /\bPM\b/.test(row.title)) {
        role = "pm";
        roleKey = "pm";
      }

      const spawnParent =
        spawnParents.get(row.thread_id) ?? (lineageRel === "fork" ? lineageParent : null);

      threads.set(row.thread_id, {
        id: row.thread_id,
        projectId: row.project_id,
        projectTitle: projects.get(row.project_id) ?? row.project_id,
        title: row.title,
        lineageParent,
        lineageRel,
        spawnParent,
        role,
        roleKey,
        roleTitle,
        issues: issuesByThread.get(row.thread_id) ?? [],
      });
    }

    const sessions = new Map<string, SessionOwner>();
    for (const pt of providerThreadRows) {
      if (!pt.native_id || !pt.thread_id) continue;
      const meta = threads.get(pt.thread_id);
      const subInfo = subagentChildParent.get(pt.thread_id);
      const isDelegated =
        subInfo?.origin === "app_owned" || pt.thread_id.startsWith("thread:delegated-task:");
      const isNativeSub =
        !isDelegated &&
        (meta?.lineageRel === "subagent" ||
          pt.thread_id.startsWith("thread:subagent:") ||
          pt.thread_id.startsWith("thread:provider:"));
      sessions.set(pt.native_id, {
        threadId: pt.thread_id,
        subagentKind: isDelegated ? "delegated" : isNativeSub ? "native" : "main",
      });
    }

    const claudeAgents = new Map<string, string>();
    for (const sub of subagentRows) {
      if (sub.native_task_id) {
        claudeAgents.set(sub.native_task_id, sub.thread_id);
      }
      if (sub.provider_thread_id && sub.provider_thread_id.includes(":native-thread:")) {
        const tail = sub.provider_thread_id.split(":native-thread:").at(-1) ?? "";
        if (tail && !tail.startsWith("pending") && !sessions.has(tail)) {
          sessions.set(tail, {
            threadId: sub.thread_id,
            subagentKind: sub.origin === "app_owned" ? "delegated" : "native",
          });
        }
      }
    }

    for (const v1 of v1SessionRows) {
      for (const nid of [v1.provider_session_id, v1.provider_thread_id]) {
        if (!nid || sessions.has(nid)) continue;
        sessions.set(nid, { threadId: v1.thread_id, subagentKind: "main" });
        if (!threads.has(v1.thread_id)) {
          threads.set(v1.thread_id, {
            id: v1.thread_id,
            projectId: "(unassigned)",
            projectTitle: "(legacy)",
            title: v1.thread_id,
            lineageParent: null,
            lineageRel: null,
            spawnParent: spawnParents.get(v1.thread_id) ?? null,
            role: rmSet.has(v1.thread_id) ? "release-manager" : "owner",
            roleKey: rmSet.has(v1.thread_id) ? "release-manager" : "owner",
            roleTitle: null,
            issues: issuesByThread.get(v1.thread_id) ?? [],
          });
        }
      }
    }

    return {
      projects,
      workspaceRoots,
      threads,
      sessions,
      claudeAgents,
      boxOwners,
    } satisfies ClientAttribution;
  });

  const parseJsonObject = (raw: string): Record<string, unknown> | null => {
    try {
      const val: unknown = JSON.parse(raw);
      return val && typeof val === "object" && !Array.isArray(val)
        ? (val as Record<string, unknown>)
        : null;
    } catch {
      return null;
    }
  };

  const ensureStoreOpen = (attribution?: ClientAttribution) =>
    storeLoadLock.withPermit(
      Effect.gen(function* () {
        const nowIso = DateTime.formatIso(yield* DateTime.now);
        if (usageStore === null) {
          // Fail closed on migration errors so an empty SQLite ledger never suppresses retry.
          const migration = yield* Effect.tryPromise({
            try: (signal) =>
              migrateJsonUsageCacheInWorker({
                stateDir: config.stateDir,
                nowIso,
                signal,
              }),
            catch: (cause) => new T4UsageMigrationError({ cause }),
          }).pipe(
            Effect.tapError((error) =>
              Effect.logWarning("t4: failed to migrate legacy usage JSON cache", {
                cause: error.cause,
              }),
            ),
          );
          if (migration !== null) {
            yield* Effect.logInfo("t4: migrated legacy usage JSON cache to SQLite", {
              files: migration.fileCount,
              records: migration.recordCount,
              totalTokens: migration.totalTokens.toString(),
            });
          }
        }
        const activeStore = usageStore ?? new T4UsageStoreThread(usageDbPath);
        // The first call opens the database. If it cannot, the next one starts from the migration.
        yield* maybeStartCompactor(activeStore).pipe(
          Effect.onError(() =>
            usageStore === null ? Effect.promise(() => activeStore.close()) : Effect.void,
          ),
        );
        usageStore = activeStore;

        if (attribution !== undefined && !upstreamSeedChecked) {
          const isEmpty = yield* fromStore(() => activeStore.call("isEmpty"));
          upstreamSeedChecked = true;
          if (isEmpty && NodeFS.existsSync(sharedUpstreamCachePath)) {
            yield* Effect.promise(async () => {
              try {
                const raw = await NodeFSP.readFile(sharedUpstreamCachePath, "utf8");
                const parsed = parseJsonObject(raw);
                if (!parsed) return;
                const decoded = decodeScanCache(parsed, FORMATS);
                const entries: Array<readonly [string, CachedFile]> = [];
                const cwds = new Map<string, string | null>();
                for (const [fp, entry] of decoded) {
                  let match = classifyTranscriptFile(entry.provider, fp, attribution);
                  if (!match.matched) {
                    const firstSid = entry.records[0]?.sessionId ?? entry.tailRecords[0]?.sessionId;
                    if (firstSid && attribution.sessions.has(firstSid)) {
                      match = { matched: true };
                    }
                  }
                  if (!match.matched) {
                    if (!match.needsCwdProbe) continue;
                    const cwd = await probeCodexRolloutCwd(fp);
                    await activeStore.call(
                      "upsertCwdProbe",
                      fp,
                      entry.size,
                      entry.mtimeMs,
                      cwd,
                      nowIso,
                    );
                    if (!matchWorkspaceRoot(cwd, attribution.workspaceRoots)) continue;
                    cwds.set(fp, cwd);
                  }
                  entries.push([fp, entry]);
                }
                if (entries.length > 0) {
                  await activeStore.call("seedFromCachedFiles", entries, cwds, nowIso);
                }
              } catch {
                // Best-effort one-time warm seed.
              }
            });
          }
        }
        return activeStore;
      }),
    );

  const syncFileIncremental = async (
    activeStore: T4UsageStoreThread,
    existing: UsageFileMeta | undefined,
    filePath: string,
    size: number,
    mtimeMs: number,
    provider: UsageProviderKind,
    format: TranscriptUsageFormat<unknown>,
    codexCwd: string | null | undefined,
    nowIso: string,
  ): Promise<void> => {
    if (
      existing &&
      existing.origin === "local-scan" &&
      existing.size === size &&
      existing.mtimeMs === mtimeMs &&
      existing.provider === provider
    ) {
      return;
    }
    const resumeFrom =
      existing &&
      existing.origin === "local-scan" &&
      existing.provider === provider &&
      existing.size >= 0 &&
      size > existing.size
        ? {
            ...(existing.fileId === undefined ? {} : { fileId: existing.fileId }),
            resumeOffset: existing.byteOffset,
            guardLength: existing.guardLen,
            guardHash: existing.guardHash,
            state: existing.parserState,
          }
        : undefined;
    const parsed = await readTranscriptRecords(filePath, format, resumeFrom);
    if (parsed === null) return;
    if (parsed.resumed && existing) {
      await activeStore.call("appendFileRecords", {
        path: filePath,
        provider,
        size,
        mtimeMs,
        position: parsed.position,
        appendedRecords: parsed.records,
        tailRecords: parsed.tailRecords,
        malformedRecords: [...existing.malformedTimestamps, ...parsed.malformedRecords],
        expectedByteOffset: existing.byteOffset,
        ...(codexCwd === undefined ? {} : { codexCwd }),
        nowIso,
      });
    } else {
      await activeStore.call("replaceFileRecords", {
        path: filePath,
        provider,
        size,
        mtimeMs,
        position: parsed.position,
        records: parsed.records,
        tailRecords: parsed.tailRecords,
        malformedRecords: parsed.malformedRecords,
        ...(codexCwd === undefined ? {} : { codexCwd }),
        origin: "local-scan",
        nowIso,
      });
    }
  };

  const scanFresh = Effect.fn("T4Usage.scanFresh")(function* (
    input: UsageQueryInput,
    window: ResolvedWindow,
  ) {
    const startedMs = yield* Clock.currentTimeMillis;
    const nowIso = DateTime.formatIso(yield* DateTime.now);
    const attribution = yield* loadAttribution();
    const [activeStore] = yield* Effect.all([ensureStoreOpen(attribution), ensureRates(false)], {
      concurrency: 2,
    });

    const settings = yield* settingsService.getSettings.pipe(Effect.orElseSucceed(() => null));
    const windowStartMs =
      (window.sinceTimeMs ?? Date.parse(`${window.sinceDay}T00:00:00Z`)) - MTIME_SLACK_MS;

    const claudeHome = env["CLAUDE_CONFIG_DIR"]?.trim() || path.join(homeDirectory, ".claude");
    const codexHome = env["CODEX_HOME"]?.trim() || path.join(homeDirectory, ".codex");
    const claudeDir = path.resolve(claudeHome, "projects");
    const codexDir = path.resolve(codexHome, "sessions");

    // 1. Incrementally scan live Claude + Codex transcripts into t4-usage.sqlite.
    const scanProviderDir = (
      provider: "claude" | "codex",
      dir: string,
      format: TranscriptUsageFormat<unknown>,
    ) =>
      fromStore(async () => {
        if (!NodeFS.existsSync(dir)) return;
        const listed = await listTranscriptFiles([dir], windowStartMs);
        const existingByPath = new Map(
          (await activeStore.listFiles(provider)).map((entry) => [entry.path, entry] as const),
        );
        const targets: Array<{
          path: string;
          size: number;
          mtimeMs: number;
          existing: UsageFileMeta | undefined;
          codexCwd: string | null | undefined;
        }> = [];

        for (const file of listed.files) {
          const existing = existingByPath.get(file.path);
          let codexCwd: string | null | undefined = existing?.codexCwd;
          let match = classifyTranscriptFile(provider, file.path, attribution);
          if (!match.matched && match.needsCwdProbe) {
            let cwd: string | null;
            if (existing && existing.size === file.size && existing.mtimeMs === file.mtimeMs) {
              cwd = existing.codexCwd;
            } else {
              cwd = await probeCodexRolloutCwd(file.path);
              await activeStore.call(
                "upsertCwdProbe",
                file.path,
                file.size,
                file.mtimeMs,
                cwd,
                nowIso,
              );
            }
            codexCwd = cwd;
            const rootHit = matchWorkspaceRoot(cwd, attribution.workspaceRoots);
            if (rootHit) {
              match = {
                matched: true,
                fallbackProject: { id: rootHit.projectId, title: rootHit.projectTitle },
                legacyCwd: true,
              };
            }
          }
          if (!match.matched) continue;
          if (
            existing &&
            existing.origin === "local-scan" &&
            existing.size === file.size &&
            existing.mtimeMs === file.mtimeMs &&
            existing.provider === provider
          ) {
            continue;
          }
          targets.push({
            path: file.path,
            size: file.size,
            mtimeMs: file.mtimeMs,
            existing,
            codexCwd,
          });
        }

        let cursor = 0;
        const worker = async () => {
          while (cursor < targets.length) {
            const idx = cursor++;
            const t = targets[idx]!;
            await syncFileIncremental(
              activeStore,
              t.existing,
              t.path,
              t.size,
              t.mtimeMs,
              provider,
              format,
              t.codexCwd,
              nowIso,
            );
          }
        };
        // A fixed pool, capped at TRANSCRIPT_READ_CONCURRENCY.
        await Promise.all(
          Array.from({ length: Math.min(TRANSCRIPT_READ_CONCURRENCY, targets.length) }, worker),
        );
      });

    // 2. Scan THIS client's Antigravity profile conversation DBs and persist into t4-usage.sqlite.
    // Compare on-disk (main + wal) fingerprints against t4-usage.sqlite BEFORE opening any `.db`
    // so cold restarts after reboot/deploy skip decoding unchanged DBs completely.
    const scanAntigravity = Effect.gen(function* () {
      const profilesDir = path.join(config.stateDir, "providers", "antigravity");
      const profiles = yield* fileSystem
        .readDirectory(profilesDir)
        .pipe(Effect.orElseSucceed((): readonly string[] => []));
      const convDirs = new Set<string>();
      for (const profile of profiles) {
        const conv = path.join(profilesDir, profile, "antigravity-acp", "conversations");
        if (yield* fileSystem.exists(conv).pipe(Effect.orElseSucceed(() => false))) {
          convDirs.add(conv);
        }
      }
      if (convDirs.size === 0) return;
      const existing = yield* fromStore(() => activeStore.listFiles("antigravity"));
      const existingByPath = new Map(existing.map((entry) => [entry.path, entry] as const));
      // Read full per-conversation DB history (sinceMs = 0) so a short window query never
      // overwrites older rows in t4-usage.sqlite.
      const result = yield* readAntigravityUsageChanged(
        [...convDirs],
        0,
        (entry) => {
          const existing = existingByPath.get(entry.path);
          return Boolean(
            existing &&
            existing.origin === "local-scan" &&
            existing.provider === "antigravity" &&
            existing.fileId === entry.fingerprint,
          );
        },
        antigravityCache,
      ).pipe(
        Effect.provideService(FileSystem.FileSystem, fileSystem),
        Effect.provideService(Path.Path, path),
        Effect.catchCause(() =>
          Effect.succeed({ files: [], emptyFiles: [], skipped: 0, errors: [] }),
        ),
      );
      yield* fromStore(async () => {
        for (const file of result.files) {
          await activeStore.call("replaceFileRecords", {
            path: file.path,
            provider: "antigravity",
            size: file.size,
            mtimeMs: file.mtimeMs,
            position: {
              fileId: file.fingerprint,
              resumeOffset: file.size,
              guardLength: 0,
              guardHash: 0,
              state: null,
            },
            records: file.records,
            tailRecords: [],
            malformedRecords: [],
            origin: "local-scan",
            nowIso,
          });
        }
        for (const empty of result.emptyFiles) {
          await activeStore.call("replaceFileRecords", {
            path: empty.path,
            provider: "antigravity",
            size: empty.size,
            mtimeMs: empty.mtimeMs,
            position: {
              fileId: empty.fingerprint,
              resumeOffset: empty.size,
              guardLength: 0,
              guardHash: 0,
              state: null,
            },
            records: [],
            tailRecords: [],
            malformedRecords: [],
            origin: "local-scan",
            nowIso,
          });
        }
      });
    });

    // Serialize transcript/WAL ingestion across concurrent window reads to prevent duplicate appends.
    yield* syncLock.withPermit(
      Effect.all(
        [
          scanProviderDir("claude", claudeDir, claudeUsageFormat),
          scanProviderDir("codex", codexDir, codexUsageFormat),
          scanAntigravity,
        ],
        { concurrency: 3 },
      ),
    );

    // 3. Read all local-scan + remote-ingest records in the window, in batches.
    const attributedFiles: AttributedFileRecords[] = [];
    let legacyCwdMatches = 0;
    const storedFiles = yield* fromStore(() =>
      activeStore.readFilesWithRecordsSince(windowStartMs),
    );
    for (const stored of storedFiles) {
      if (stored.records.length === 0) continue;
      if (stored.origin === "remote-ingest") {
        const remoteAttribution = resolveRemoteIngestAttribution(
          stored.provider,
          stored.path,
          attribution,
        );
        attributedFiles.push({
          provider: stored.provider,
          filePath: stored.path,
          records: stored.records,
          ...remoteAttribution,
        });
        continue;
      }
      if (stored.provider === "antigravity") {
        const baseId = NodePath.basename(stored.path, ".db");
        const owner = attribution.sessions.get(baseId);
        attributedFiles.push({
          provider: "antigravity",
          filePath: stored.path,
          records: stored.records,
          ...(owner ? { fallbackThreadId: owner.threadId } : {}),
          ...(owner && owner.subagentKind !== "main"
            ? { forceSubagentKind: owner.subagentKind }
            : {}),
        });
        continue;
      }
      let match = classifyTranscriptFile(stored.provider, stored.path, attribution);
      if (!match.matched && match.needsCwdProbe) {
        const rootHit = matchWorkspaceRoot(stored.codexCwd, attribution.workspaceRoots);
        if (rootHit) {
          match = {
            matched: true,
            fallbackProject: { id: rootHit.projectId, title: rootHit.projectTitle },
            legacyCwd: true,
          };
        }
      }
      if (!match.matched) {
        const firstSid = stored.records[0]?.sessionId;
        if (firstSid && attribution.sessions.has(firstSid)) {
          match = { matched: true };
        }
      }
      if (!match.matched) continue;
      if (match.legacyCwd) legacyCwdMatches += 1;
      attributedFiles.push({
        provider: stored.provider,
        filePath: stored.path,
        records: stored.records,
        ...(match.fallbackThreadId !== undefined
          ? { fallbackThreadId: match.fallbackThreadId }
          : {}),
        ...(match.fallbackProject !== undefined ? { fallbackProject: match.fallbackProject } : {}),
        ...(match.forceSubagentKind !== undefined
          ? { forceSubagentKind: match.forceSubagentKind }
          : {}),
      });
    }

    // Refresh LiteLLM rates once if an unlisted model appeared (yielding on large ledgers).
    const priceOverrides = settings
      ? createOverrideRateTable(settings.usagePriceOverrides)
      : undefined;
    const modelAliases = settings ? resolveModelAliases(settings.usageModelAliases) : undefined;
    const unlisted = yield* Effect.promise(async () => {
      const found = new Set<string>();
      const seenRaw = new Set<string>();
      let scanned = 0;
      for (const file of attributedFiles) {
        for (const rec of file.records) {
          scanned += 1;
          if (scanned % AGGREGATE_YIELD_EVERY === 0) {
            await yieldToEventLoop();
          }
          const rawKey = `${rec.provider}\0${rec.model}\0${rec.rateModel ?? ""}`;
          if (seenRaw.has(rawKey)) continue;
          seenRaw.add(rawKey);
          const mapped = mapModel(rec, rates, modelAliases);
          if (priceOverrides?.has(mapped.model.trim())) continue;
          const key = mapped.rateModel ?? mapped.model;
          if (!checkedUnlisted.has(key) && isUnlistedModel(rates, key)) {
            found.add(key);
          }
        }
      }
      return [...found];
    });
    if (unlisted.length > 0) {
      yield* ensureRates(true);
      const now = yield* Clock.currentTimeMillis;
      if (ratesFetchedAtMs !== null && now - ratesFetchedAtMs < RATES_REFRESH_FLOOR_MS) {
        for (const k of unlisted) checkedUnlisted.add(k);
      }
    }

    const finishedMs = yield* Clock.currentTimeMillis;
    const readAt = DateTime.formatIso(yield* DateTime.now);
    return yield* Effect.promise(() =>
      aggregateClientUsageAsync({
        window,
        attribution,
        files: attributedFiles,
        rates,
        ...(priceOverrides ? { priceOverrides } : {}),
        ...(modelAliases ? { modelAliases } : {}),
        projectId: input.projectId ?? null,
        pricing: pricingInfo(),
        scanDurationMs: Math.max(0, finishedMs - startedMs),
        readAt,
        cached: false,
        legacyCwdMatches,
      }),
    );
  });

  const runSingleFlight = (key: string, input: UsageQueryInput, window: ResolvedWindow) =>
    Effect.uninterruptible(
      Effect.gen(function* () {
        const existing = inflight.get(key);
        if (existing) return existing;
        const created = Deferred.makeUnsafe<
          T4UsageReport,
          T4UsageMigrationError | T4UsageStoreError
        >();
        inflight.set(key, created);
        yield* scanFresh(input, window).pipe(
          Effect.tap((report) =>
            Effect.gen(function* () {
              const atMs = yield* Clock.currentTimeMillis;
              responseCache.set(key, { atMs, report });
              // Keep response cache small.
              if (responseCache.size > 32) {
                const oldest = responseCache.keys().next().value;
                if (oldest !== undefined) responseCache.delete(oldest);
              }
            }),
          ),
          Effect.onExit((exit) =>
            Effect.sync(() => inflight.delete(key)).pipe(
              Effect.andThen(Deferred.done(created, exit)),
            ),
          ),
          Effect.forkDetach,
        );
        return created;
      }),
    );

  const readUsage = Effect.fn("T4Usage.readUsage")(function* (input: UsageQueryInput) {
    const nowMs = yield* Clock.currentTimeMillis;
    const window = resolveUsageWindow(input, nowMs);
    const key = [
      window.days,
      window.timeZone,
      window.sinceDay,
      window.untilDay,
      window.sinceTime ?? "",
      window.untilTime ?? "",
      input.projectId?.trim() ?? "",
    ].join("\0");
    const hit = responseCache.get(key);
    if (!input.fresh && hit) {
      const age = nowMs - hit.atMs;
      if (age <= RESPONSE_TTL_MS) {
        return { ...hit.report, cached: true };
      }
      if (age <= RESPONSE_STALE_MS) {
        yield* runSingleFlight(key, input, window);
        return { ...hit.report, cached: true, refreshing: true };
      }
    }
    const deferred = yield* runSingleFlight(key, input, window);
    return yield* Deferred.await(deferred);
  });

  const ingestUsage = Effect.fn("T4Usage.ingestUsage")(function* (input: IngestUsageInput) {
    const activeStore = yield* ensureStoreOpen();
    const nowMs = yield* Clock.currentTimeMillis;
    const nowIso = DateTime.formatIso(DateTime.makeUnsafe(nowMs));
    return yield* fromStore(() =>
      activeStore.call("ingestRemoteRecords", {
        sourceKey: input.sourceKey,
        provider: input.provider,
        records: input.records,
        ...(input.mode !== undefined ? { mode: input.mode } : {}),
        nowIso,
        nowMs,
      }),
    );
  });

  return T4Usage.of({ readUsage, ingestUsage });
});

export const layer = Layer.effect(T4Usage, make);
