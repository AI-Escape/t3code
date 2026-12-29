// oxlint-disable effecttsgo/node-builtin-import -- SQLite ledger uses node:fs, node:path, and node:sqlite directly for atomic single-transaction migration and low-overhead scans.
/**
 * t4 fork (AI-767): SQLite usage ledger (`<userdata>/t4-usage.sqlite`), replacing monolithic
 * `t4-usage-scan-cache-v1.json`. Schema is shared with `t4`'s `scripts/t4-archive-transcripts`.
 */
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";
import * as NodeWorkerThreads from "node:worker_threads";

import type { UsageProviderKind } from "@t3tools/contracts";
import type {
  TranscriptUsageFormat,
  UsageRecord,
  UsageSpeed,
} from "@t3tools/provider-core/server/usage";

import {
  decodeScanCache,
  LEGACY_SCAN_CACHE_FILE_NAMES,
  LEGACY_SCAN_CACHE_FILE_NAMES_WITH_CHANGES,
  type CachedFile,
  type ScanCache,
} from "../usage/usageScanCache.ts";
import type { TranscriptParsePosition } from "../usage/usageTranscriptReader.ts";

export const USAGE_DB_FILE_NAME = "t4-usage.sqlite";
export const LEGACY_SCOPED_CACHE_FILE_NAME = "t4-usage-scan-cache-v1.json";
export const USAGE_LEDGER_SCHEMA_VERSION = "1";
export const USAGE_LEDGER_CACHE_VERSION = "21";

const SPEEDS: readonly UsageSpeed[] = ["standard", "fast", "ultrafast"];
// Never remove SCAN_CACHE_FILE_NAME (usage-scan-cache-v21.json), which UsageService still uses.
const OBSOLETE_UPSTREAM_CACHE_NAMES = new Set<string>([
  ...LEGACY_SCAN_CACHE_FILE_NAMES,
  ...LEGACY_SCAN_CACHE_FILE_NAMES_WITH_CHANGES.map((name) => `${name}.changes`),
]);
const READ_BATCH_SIZE = 4_000;

export type UsageFileOrigin = "local-scan" | "remote-ingest" | "cwd-probe";

export interface UsageFileMeta {
  readonly path: string;
  readonly provider: UsageProviderKind;
  readonly size: number;
  readonly mtimeMs: number;
  readonly byteOffset: number;
  readonly guardLen: number;
  readonly guardHash: number;
  readonly parserState: unknown;
  readonly malformedCount: number;
  readonly malformedTimestamps: readonly number[];
  readonly fileId: string | undefined;
  readonly codexCwd: string | null;
  readonly origin: UsageFileOrigin;
  readonly updatedAt: string;
}

export interface StoredUsageFileWithRecords {
  readonly path: string;
  readonly provider: UsageProviderKind;
  readonly codexCwd: string | null;
  readonly origin: UsageFileOrigin;
  readonly mtimeMs: number;
  readonly records: readonly UsageRecord[];
}

export interface UsageMigrationSummary {
  readonly migrated: boolean;
  readonly fileCount: number;
  readonly recordCount: number;
  readonly totalTokens: bigint;
  readonly removedObsoleteCaches: readonly string[];
}

export interface IngestRemoteResult {
  readonly sourcePath: string;
  readonly provider: "claude" | "codex" | "antigravity";
  readonly inserted: number;
}

interface RawFileRow {
  readonly path: string;
  readonly provider: string;
  readonly size: number;
  readonly mtime_ms: number;
  readonly byte_offset: number;
  readonly guard_len: number;
  readonly guard_hash: number;
  readonly parser_state_json: string | null;
  readonly malformed_count: number;
  readonly malformed_timestamps_json: string | null;
  readonly file_id: string | null;
  readonly codex_cwd: string | null;
  readonly origin: string;
  readonly updated_at: string;
}

interface RawRecordRow {
  readonly id?: number;
  readonly source_path: string;
  readonly is_tail: number;
  readonly provider: string;
  readonly session_id: string;
  readonly timestamp_ms: number;
  readonly model: string;
  readonly rate_model: string | null;
  readonly uncached_input: number;
  readonly cached_input: number;
  readonly cache_creation: number;
  readonly cache_creation_1h: number;
  readonly output_tokens: number;
  readonly reasoning_tokens: number;
  readonly dedupe_key: string | null;
  readonly reported_cost_usd: number | null;
  readonly speed: number;
  readonly unresolved_tier_turn_id: string | null;
  readonly model_calls: number;
  readonly origin: string;
}

interface RawFileLightRow {
  readonly path: string;
  readonly provider: string;
  readonly codex_cwd: string | null;
  readonly origin: string;
  readonly mtime_ms: number;
}

function speedToInt(speed: UsageSpeed): number {
  const index = SPEEDS.indexOf(speed);
  return index >= 0 ? index : 0;
}

function intToSpeed(value: number): UsageSpeed {
  return SPEEDS[value] ?? "standard";
}

function parseJsonSafe<T>(raw: string | null, fallback: T): T {
  if (raw === null) return fallback;
  try {
    return JSON.parse(raw) as T;
  } catch {
    return fallback;
  }
}

function decodeFileRow(row: RawFileRow): UsageFileMeta {
  const rawTimestamps = parseJsonSafe<unknown>(row.malformed_timestamps_json, []);
  const malformedTimestamps = Array.isArray(rawTimestamps)
    ? rawTimestamps.filter((value): value is number => typeof value === "number")
    : [];
  const origin: UsageFileOrigin =
    row.origin === "remote-ingest" || row.origin === "cwd-probe" ? row.origin : "local-scan";
  return {
    path: row.path,
    provider: row.provider as UsageProviderKind,
    size: row.size,
    mtimeMs: row.mtime_ms,
    byteOffset: row.byte_offset,
    guardLen: row.guard_len,
    guardHash: row.guard_hash,
    parserState: parseJsonSafe<unknown>(row.parser_state_json, null),
    malformedCount: row.malformed_count,
    malformedTimestamps,
    fileId: row.file_id ?? undefined,
    codexCwd: row.codex_cwd,
    origin,
    updatedAt: row.updated_at,
  };
}

function decodeRecordRow(row: RawRecordRow): UsageRecord {
  return {
    provider: row.provider as UsageProviderKind,
    timestampMs: row.timestamp_ms,
    model: row.model,
    ...(row.rate_model !== null ? { rateModel: row.rate_model } : {}),
    sessionId: row.session_id,
    totals: {
      uncachedInputTokens: row.uncached_input,
      cachedInputTokens: row.cached_input,
      cacheCreationTokens: row.cache_creation,
      outputTokens: row.output_tokens,
      reasoningTokens: row.reasoning_tokens,
    },
    ...(row.cache_creation_1h > 0 ? { cacheCreation1hTokens: row.cache_creation_1h } : {}),
    reportedCostUsd: row.reported_cost_usd,
    speed: intToSpeed(row.speed),
    ...(row.model_calls > 1 ? { modelCalls: row.model_calls } : {}),
    ...(row.unresolved_tier_turn_id !== null
      ? { unresolvedServiceTierTurnId: row.unresolved_tier_turn_id }
      : {}),
    dedupeKey: row.dedupe_key,
  };
}

function initSchema(db: NodeSqlite.DatabaseSync, options?: { readonly walMode?: boolean }): void {
  const existing = db
    .prepare("SELECT COUNT(*) AS count FROM sqlite_master WHERE type = 'table'")
    .get() as { readonly count: number } | undefined;
  if ((existing?.count ?? 0) === 0) {
    db.exec("PRAGMA auto_vacuum = INCREMENTAL");
  }
  db.exec(
    options?.walMode === false ? "PRAGMA journal_mode = DELETE" : "PRAGMA journal_mode = WAL",
  );
  db.exec("PRAGMA synchronous = NORMAL");
  db.exec("PRAGMA busy_timeout = 5000");
  db.exec(`
    CREATE TABLE IF NOT EXISTS usage_meta (
      key TEXT PRIMARY KEY,
      value TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS usage_files (
      path TEXT PRIMARY KEY,
      provider TEXT NOT NULL,
      size INTEGER NOT NULL,
      mtime_ms REAL NOT NULL,
      byte_offset INTEGER NOT NULL,
      guard_len INTEGER NOT NULL DEFAULT 0,
      guard_hash INTEGER NOT NULL DEFAULT 0,
      parser_state_json TEXT,
      malformed_count INTEGER NOT NULL DEFAULT 0,
      malformed_timestamps_json TEXT,
      file_id TEXT,
      codex_cwd TEXT,
      origin TEXT NOT NULL DEFAULT 'local-scan',
      updated_at TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS usage_records (
      id INTEGER PRIMARY KEY AUTOINCREMENT,
      source_path TEXT NOT NULL,
      is_tail INTEGER NOT NULL DEFAULT 0,
      provider TEXT NOT NULL,
      session_id TEXT NOT NULL,
      timestamp_ms INTEGER NOT NULL,
      model TEXT NOT NULL,
      rate_model TEXT,
      uncached_input INTEGER NOT NULL,
      cached_input INTEGER NOT NULL,
      cache_creation INTEGER NOT NULL,
      cache_creation_1h INTEGER NOT NULL DEFAULT 0,
      output_tokens INTEGER NOT NULL,
      reasoning_tokens INTEGER NOT NULL,
      dedupe_key TEXT,
      reported_cost_usd REAL,
      speed INTEGER NOT NULL DEFAULT 0,
      unresolved_tier_turn_id TEXT,
      model_calls INTEGER NOT NULL DEFAULT 1,
      origin TEXT NOT NULL DEFAULT 'local-scan'
    );
    CREATE INDEX IF NOT EXISTS usage_records_source_idx
      ON usage_records (source_path, is_tail);
    CREATE INDEX IF NOT EXISTS usage_records_ts_provider_idx
      ON usage_records (timestamp_ms, provider);
    CREATE INDEX IF NOT EXISTS usage_records_session_idx
      ON usage_records (session_id);
  `);
  const insertMetaIfMissing = db.prepare(
    "INSERT OR IGNORE INTO usage_meta (key, value) VALUES (?, ?)",
  );
  insertMetaIfMissing.run("schema_version", USAGE_LEDGER_SCHEMA_VERSION);
  insertMetaIfMissing.run("cache_version", USAGE_LEDGER_CACHE_VERSION);
}

function fsyncPath(filePath: string): void {
  const fd = NodeFS.openSync(filePath, "r+");
  try {
    NodeFS.fsyncSync(fd);
  } finally {
    NodeFS.closeSync(fd);
  }
}

function fsyncDirBestEffort(dirPath: string): void {
  try {
    const fd = NodeFS.openSync(dirPath, "r");
    try {
      NodeFS.fsyncSync(fd);
    } finally {
      NodeFS.closeSync(fd);
    }
  } catch {
    // Some filesystems disallow fsync on directory handles.
  }
}

function cleanupTempFiles(tmpPath: string): void {
  for (const candidate of [tmpPath, `${tmpPath}-wal`, `${tmpPath}-shm`]) {
    try {
      NodeFS.unlinkSync(candidate);
    } catch {
      // Ignore missing temp files.
    }
  }
}

export function removeObsoleteUpstreamUsageCaches(stateDir: string): string[] {
  const removed: string[] = [];
  let entries: string[];
  try {
    entries = NodeFS.readdirSync(stateDir);
  } catch {
    return removed;
  }
  for (const name of entries) {
    if (!OBSOLETE_UPSTREAM_CACHE_NAMES.has(name)) continue;
    const full = NodePath.join(stateDir, name);
    try {
      const st = NodeFS.lstatSync(full);
      if (st.isFile()) {
        NodeFS.unlinkSync(full);
        removed.push(name);
      }
    } catch {
      // Best-effort cleanup.
    }
  }
  return removed;
}

function shouldMigrateLegacyJson(dbPath: string, legacyJsonPath: string): boolean {
  if (!NodeFS.existsSync(legacyJsonPath)) return false;
  if (!NodeFS.existsSync(dbPath)) return true;
  // Retry migration if an empty DB was left behind without migrated_from_json_at.
  try {
    const db = new NodeSqlite.DatabaseSync(dbPath, { readOnly: true });
    try {
      const meta = db
        .prepare("SELECT value FROM usage_meta WHERE key = 'migrated_from_json_at'")
        .get() as { readonly value: string } | undefined;
      if (meta !== undefined) return false;
      const files = db.prepare("SELECT COUNT(*) AS count FROM usage_files").get() as
        | { readonly count: number }
        | undefined;
      return (files?.count ?? 0) === 0;
    } finally {
      db.close();
    }
  } catch {
    return false;
  }
}

function parseJsonObject(raw: string): Record<string, unknown> | null {
  try {
    const val: unknown = JSON.parse(raw);
    return val && typeof val === "object" && !Array.isArray(val)
      ? (val as Record<string, unknown>)
      : null;
  } catch {
    return null;
  }
}

function runInsertRecord(
  stmt: NodeSqlite.StatementSync,
  sourcePath: string,
  isTail: 0 | 1,
  record: UsageRecord,
  origin: UsageFileOrigin,
): void {
  stmt.run(
    sourcePath,
    isTail,
    record.provider,
    record.sessionId,
    Math.trunc(record.timestampMs),
    record.model,
    record.rateModel ?? null,
    Math.trunc(record.totals.uncachedInputTokens),
    Math.trunc(record.totals.cachedInputTokens),
    Math.trunc(record.totals.cacheCreationTokens),
    Math.trunc(record.cacheCreation1hTokens ?? 0),
    Math.trunc(record.totals.outputTokens),
    Math.trunc(record.totals.reasoningTokens),
    record.dedupeKey ?? null,
    record.reportedCostUsd ?? null,
    speedToInt(record.speed),
    record.unresolvedServiceTierTurnId ?? null,
    Math.trunc(record.modelCalls ?? 1),
    origin,
  );
}

const INSERT_FILE_SQL = `
  INSERT INTO usage_files (
    path, provider, size, mtime_ms, byte_offset, guard_len, guard_hash,
    parser_state_json, malformed_count, malformed_timestamps_json,
    file_id, codex_cwd, origin, updated_at
  ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  ON CONFLICT(path) DO UPDATE SET
    provider = excluded.provider,
    size = excluded.size,
    mtime_ms = excluded.mtime_ms,
    byte_offset = excluded.byte_offset,
    guard_len = excluded.guard_len,
    guard_hash = excluded.guard_hash,
    parser_state_json = excluded.parser_state_json,
    malformed_count = excluded.malformed_count,
    malformed_timestamps_json = excluded.malformed_timestamps_json,
    file_id = excluded.file_id,
    codex_cwd = COALESCE(excluded.codex_cwd, usage_files.codex_cwd),
    origin = excluded.origin,
    updated_at = excluded.updated_at
`;

const INSERT_RECORD_SQL = `
  INSERT INTO usage_records (
    source_path, is_tail, provider, session_id, timestamp_ms,
    model, rate_model, uncached_input, cached_input, cache_creation,
    cache_creation_1h, output_tokens, reasoning_tokens, dedupe_key,
    reported_cost_usd, speed, unresolved_tier_turn_id, model_calls, origin
  ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
`;

function recordTokenSum(record: UsageRecord): bigint {
  return (
    BigInt(Math.trunc(record.totals.uncachedInputTokens)) +
    BigInt(Math.trunc(record.totals.cachedInputTokens)) +
    BigInt(Math.trunc(record.totals.cacheCreationTokens)) +
    BigInt(Math.trunc(record.totals.outputTokens)) +
    BigInt(Math.trunc(record.totals.reasoningTokens))
  );
}

/**
 * Atomic one-time migration from `<stateDir>/t4-usage-scan-cache-v1.json` into
 * `<stateDir>/t4-usage.sqlite`: imports in a single transaction into `.tmp`, verifies exact file
 * count, record count, and token sums, atomically renames into place, renames the JSON cache to
 * `.migrated`, and cleans up obsolete `usage-scan-cache-v*.json` files.
 */
export function migrateJsonUsageCacheIfNeeded(input: {
  readonly stateDir: string;
  readonly formats: ReadonlyMap<UsageProviderKind, TranscriptUsageFormat<unknown>>;
  readonly nowIso: string;
}): UsageMigrationSummary | null {
  const dbPath = NodePath.join(input.stateDir, USAGE_DB_FILE_NAME);
  const legacyJsonPath = NodePath.join(input.stateDir, LEGACY_SCOPED_CACHE_FILE_NAME);
  if (!shouldMigrateLegacyJson(dbPath, legacyJsonPath)) {
    return null;
  }

  const raw = NodeFS.readFileSync(legacyJsonPath, "utf8");
  const parsed = parseJsonObject(raw);
  if (parsed === null) {
    throw new Error(`Legacy usage cache is not a JSON object: ${legacyJsonPath}`);
  }
  const decoded: ScanCache = decodeScanCache(parsed, input.formats);
  const rawCwds =
    parsed["codexCwds"] && typeof parsed["codexCwds"] === "object"
      ? (parsed["codexCwds"] as Record<string, unknown>)
      : {};
  const codexCwds = new Map<
    string,
    { readonly s: number; readonly m: number; readonly cwd: string | null }
  >();
  for (const [fp, val] of Object.entries(rawCwds)) {
    if (!val || typeof val !== "object") continue;
    const rec = val as { s?: unknown; m?: unknown; cwd?: unknown };
    if (
      typeof rec.s === "number" &&
      typeof rec.m === "number" &&
      (typeof rec.cwd === "string" || rec.cwd === null)
    ) {
      codexCwds.set(fp, { s: rec.s, m: rec.m, cwd: rec.cwd });
    }
  }

  const tmpPath = `${dbPath}.tmp`;
  cleanupTempFiles(tmpPath);
  let tmpDb: NodeSqlite.DatabaseSync | null = null;
  try {
    tmpDb = new NodeSqlite.DatabaseSync(tmpPath);
    initSchema(tmpDb, { walMode: false });

    const insertMeta = tmpDb.prepare(
      "INSERT INTO usage_meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
    );
    const insertFile = tmpDb.prepare(INSERT_FILE_SQL);
    const insertRecord = tmpDb.prepare(INSERT_RECORD_SQL);

    let expectedFiles = 0;
    let expectedRecords = 0;
    let expectedUncached = 0n;
    let expectedCached = 0n;
    let expectedCacheCreation = 0n;
    let expectedOutput = 0n;
    let expectedReasoning = 0n;
    let expectedTotalTokens = 0n;

    tmpDb.exec("BEGIN IMMEDIATE");
    try {
      insertMeta.run("migrated_from_json_at", input.nowIso);

      for (const [filePath, entry] of decoded) {
        expectedFiles += 1;
        const cwdEntry = codexCwds.get(filePath);
        insertFile.run(
          filePath,
          entry.provider,
          entry.size,
          entry.mtimeMs,
          entry.position.resumeOffset,
          entry.position.guardLength,
          entry.position.guardHash,
          entry.position.state === null || entry.position.state === undefined
            ? null
            : JSON.stringify(entry.position.state),
          entry.malformedRecords.length,
          entry.malformedRecords.length === 0 ? null : JSON.stringify(entry.malformedRecords),
          entry.position.fileId ?? null,
          cwdEntry?.cwd ?? null,
          "local-scan",
          input.nowIso,
        );
        for (const rec of entry.records) {
          runInsertRecord(insertRecord, filePath, 0, rec, "local-scan");
          expectedRecords += 1;
          expectedUncached += BigInt(Math.trunc(rec.totals.uncachedInputTokens));
          expectedCached += BigInt(Math.trunc(rec.totals.cachedInputTokens));
          expectedCacheCreation += BigInt(Math.trunc(rec.totals.cacheCreationTokens));
          expectedOutput += BigInt(Math.trunc(rec.totals.outputTokens));
          expectedReasoning += BigInt(Math.trunc(rec.totals.reasoningTokens));
          expectedTotalTokens += recordTokenSum(rec);
        }
        for (const rec of entry.tailRecords) {
          runInsertRecord(insertRecord, filePath, 1, rec, "local-scan");
          expectedRecords += 1;
          expectedUncached += BigInt(Math.trunc(rec.totals.uncachedInputTokens));
          expectedCached += BigInt(Math.trunc(rec.totals.cachedInputTokens));
          expectedCacheCreation += BigInt(Math.trunc(rec.totals.cacheCreationTokens));
          expectedOutput += BigInt(Math.trunc(rec.totals.outputTokens));
          expectedReasoning += BigInt(Math.trunc(rec.totals.reasoningTokens));
          expectedTotalTokens += recordTokenSum(rec);
        }
      }

      // Preserve unmatched Codex cwd probes so subsequent scans do not re-open foreign rollouts.
      for (const [filePath, cwdEntry] of codexCwds) {
        if (decoded.has(filePath)) continue;
        insertFile.run(
          filePath,
          "codex",
          cwdEntry.s,
          cwdEntry.m,
          0,
          0,
          0,
          null,
          0,
          null,
          null,
          cwdEntry.cwd,
          "cwd-probe",
          input.nowIso,
        );
      }

      tmpDb.exec("COMMIT");
    } catch (error) {
      try {
        tmpDb.exec("ROLLBACK");
      } catch {
        // Ignore rollback failure.
      }
      throw error;
    }

    const fileCountStmt = tmpDb.prepare(
      "SELECT COUNT(*) AS count FROM usage_files WHERE origin = 'local-scan'",
    );
    const actualFiles = Number((fileCountStmt.get() as { readonly count: number }).count);
    const verifyStmt = tmpDb.prepare(`
      SELECT
        COUNT(*) AS record_count,
        COALESCE(SUM(uncached_input), 0) AS uncached_sum,
        COALESCE(SUM(cached_input), 0) AS cached_sum,
        COALESCE(SUM(cache_creation), 0) AS cache_creation_sum,
        COALESCE(SUM(output_tokens), 0) AS output_sum,
        COALESCE(SUM(reasoning_tokens), 0) AS reasoning_sum
      FROM usage_records
    `);
    verifyStmt.setReadBigInts(true);
    const actual = verifyStmt.get() as {
      readonly record_count: bigint;
      readonly uncached_sum: bigint;
      readonly cached_sum: bigint;
      readonly cache_creation_sum: bigint;
      readonly output_sum: bigint;
      readonly reasoning_sum: bigint;
    };
    const actualTotalTokens =
      actual.uncached_sum +
      actual.cached_sum +
      actual.cache_creation_sum +
      actual.output_sum +
      actual.reasoning_sum;
    if (
      actualFiles !== expectedFiles ||
      actual.record_count !== BigInt(expectedRecords) ||
      actual.uncached_sum !== expectedUncached ||
      actual.cached_sum !== expectedCached ||
      actual.cache_creation_sum !== expectedCacheCreation ||
      actual.output_sum !== expectedOutput ||
      actual.reasoning_sum !== expectedReasoning ||
      actualTotalTokens !== expectedTotalTokens
    ) {
      throw new Error(
        `Usage migration verification failed: files ${actualFiles}/${expectedFiles}, records ${actual.record_count}/${expectedRecords}, tokens ${actualTotalTokens}/${expectedTotalTokens}`,
      );
    }

    tmpDb.close();
    tmpDb = null;

    fsyncPath(tmpPath);
    for (const sidecar of [`${tmpPath}-wal`, `${tmpPath}-shm`, `${dbPath}-wal`, `${dbPath}-shm`]) {
      try {
        NodeFS.unlinkSync(sidecar);
      } catch {
        // Ignore missing sidecars.
      }
    }
    NodeFS.renameSync(tmpPath, dbPath);
    NodeFS.renameSync(legacyJsonPath, `${legacyJsonPath}.migrated`);
    const removedObsoleteCaches = removeObsoleteUpstreamUsageCaches(input.stateDir);
    fsyncDirBestEffort(input.stateDir);

    return {
      migrated: true,
      fileCount: expectedFiles,
      recordCount: expectedRecords,
      totalTokens: expectedTotalTokens,
      removedObsoleteCaches,
    };
  } catch (error) {
    if (tmpDb !== null) {
      try {
        tmpDb.close();
      } catch {
        // Ignore close failure.
      }
    }
    cleanupTempFiles(tmpPath);
    throw error;
  }
}

// Mirrors initializeV2Database's inline worker so migrating a 300+ MB legacy JSON cache never
// blocks the server event loop.
const MIGRATION_WORKER_SOURCE = `
import * as fs from "node:fs";
import * as path from "node:path";
import { DatabaseSync } from "node:sqlite";
import { parentPort, workerData } from "node:worker_threads";

const SPEEDS = ["standard", "fast", "ultrafast"];
const GUARD_LENGTH = 256;
const CLAUDE_SYNTHETIC_MODEL = "<synthetic>";

function cleanupTempFiles(tmpPath) {
  for (const candidate of [tmpPath, tmpPath + "-wal", tmpPath + "-shm"]) {
    try { fs.unlinkSync(candidate); } catch {}
  }
}

function isValidCodexTokenUsage(u) {
  return (
    u === null ||
    (typeof u === "object" &&
      typeof u.input_tokens === "number" && Number.isFinite(u.input_tokens) && u.input_tokens >= 0 &&
      typeof u.cached_input_tokens === "number" && Number.isFinite(u.cached_input_tokens) && u.cached_input_tokens >= 0 &&
      typeof u.cache_write_input_tokens === "number" && Number.isFinite(u.cache_write_input_tokens) && u.cache_write_input_tokens >= 0 &&
      typeof u.output_tokens === "number" && Number.isFinite(u.output_tokens) && u.output_tokens >= 0 &&
      typeof u.reasoning_output_tokens === "number" && Number.isFinite(u.reasoning_output_tokens) && u.reasoning_output_tokens >= 0)
  );
}

function isValidCodexState(cs) {
  if (typeof cs !== "object" || cs === null) return false;
  return (
    typeof cs.model === "string" &&
    SPEEDS.includes(cs.speed) &&
    typeof cs.sessionId === "string" &&
    (cs.lastUsageSignature === null || typeof cs.lastUsageSignature === "string") &&
    isValidCodexTokenUsage(cs.lastCumulativeUsage) &&
    typeof cs.malformedRecords === "number" && Number.isFinite(cs.malformedRecords) && cs.malformedRecords >= 0 &&
    typeof cs.sawSessionMeta === "boolean" &&
    typeof cs.modelProvider === "string" &&
    typeof cs.turnId === "string" &&
    typeof cs.sawThreadSettings === "boolean" &&
    typeof cs.suppressingForkCopies === "boolean" &&
    typeof cs.forkCopyAnchorMs === "number" && Number.isFinite(cs.forkCopyAnchorMs)
  );
}

function decodeEntries(parsed) {
  const result = new Map();
  const version = parsed.version;
  if (typeof version !== "number" || version < 4 || version > 21) return result;
  if (!Array.isArray(parsed.models) || !Array.isArray(parsed.sessions)) return result;
  if (typeof parsed.files !== "object" || parsed.files === null) return result;
  if (!parsed.models.every((v) => typeof v === "string")) return result;
  if (!parsed.sessions.every((v) => typeof v === "string")) return result;
  const models = parsed.models;
  const sessions = parsed.sessions;

  const decodeRecords = (rows, provider) => {
    const out = [];
    const isClaude = provider === "claude";
    const supportsUnresolvedTier = version >= 7;
    for (let i = 0; i < rows.length; i++) {
      const row = rows[i];
      if (!Array.isArray(row) || row.length < 11) return null;
      const timestampMs = row[0];
      const model = typeof row[1] === "number" ? models[row[1]] : undefined;
      const sessionIndex = row[2];
      const uncached = row[3];
      const cached = row[4];
      const cacheCreation = row[5];
      const output = row[6];
      const reasoning = row[7];
      const dedupeKey = row[8];
      const reportedCostUsd = row[9];
      const speedIndex = row[10];
      const rateModelIndex = row[11];
      const rateModel = typeof rateModelIndex === "number" ? models[rateModelIndex] : undefined;
      const unresolvedTier = row[12];
      const cacheCreation1h = row.length > 13 && row[13] !== undefined ? row[13] : 0;
      const modelCalls = row.length > 14 && row[14] !== undefined ? row[14] : 1;
      const speed = typeof speedIndex === "number" ? SPEEDS[speedIndex] : undefined;
      if (
        typeof timestampMs !== "number" || !Number.isFinite(timestampMs) ||
        model === undefined ||
        (unresolvedTier != null && typeof unresolvedTier !== "string") ||
        typeof cacheCreation1h !== "number" || !Number.isFinite(cacheCreation1h) ||
        typeof modelCalls !== "number" || !Number.isFinite(modelCalls) || modelCalls < 0 ||
        (rateModelIndex != null && rateModel === undefined) ||
        typeof uncached !== "number" || !Number.isFinite(uncached) ||
        typeof cached !== "number" || !Number.isFinite(cached) ||
        typeof cacheCreation !== "number" || !Number.isFinite(cacheCreation) ||
        typeof output !== "number" || !Number.isFinite(output) ||
        typeof reasoning !== "number" || !Number.isFinite(reasoning) ||
        speed === undefined
      ) {
        return null;
      }
      if (isClaude && model === CLAUDE_SYNTHETIC_MODEL) continue;
      out.push({
        provider,
        timestampMs: Math.trunc(timestampMs),
        model,
        rateModel: rateModel ?? null,
        sessionId: (typeof sessionIndex === "number" ? sessions[sessionIndex] : undefined) ?? "",
        uncached: Math.trunc(uncached),
        cached: Math.trunc(cached),
        cacheCreation: Math.trunc(cacheCreation),
        cacheCreation1h: Math.trunc(cacheCreation1h),
        output: Math.trunc(output),
        reasoning: Math.trunc(reasoning),
        dedupeKey: typeof dedupeKey === "string" ? dedupeKey : null,
        reportedCostUsd: typeof reportedCostUsd === "number" ? reportedCostUsd : null,
        speedIndex,
        unresolvedTier: supportsUnresolvedTier && typeof unresolvedTier === "string" ? unresolvedTier : null,
        modelCalls: Math.max(1, Math.trunc(modelCalls)),
      });
    }
    return out;
  };

  for (const [fp, entry] of Object.entries(parsed.files)) {
    if (typeof entry !== "object" || entry === null) continue;
    if (typeof entry.s !== "number" || typeof entry.m !== "number") continue;
    if (entry.p !== "claude" && entry.p !== "codex") continue;
    if (!Array.isArray(entry.r) || !Array.isArray(entry.t)) continue;
    const malformedCount = entry.mr === undefined ? 0 : entry.mr;
    if (!Number.isSafeInteger(malformedCount) || malformedCount < 0) continue;
    const malformedRecords = entry.mt ?? (malformedCount === 0 ? [] : undefined);
    if (
      malformedRecords !== undefined &&
      (!Array.isArray(malformedRecords) ||
        malformedRecords.length !== malformedCount ||
        !malformedRecords.every(Number.isFinite))
    ) continue;
    const undated = malformedRecords === undefined;
    if (
      typeof entry.o !== "number" || !Number.isSafeInteger(entry.o) || entry.o < 0 ||
      typeof entry.gl !== "number" || !Number.isSafeInteger(entry.gl) || entry.gl < 0 ||
      entry.gl > GUARD_LENGTH || entry.gl > entry.o ||
      typeof entry.gh !== "number" || !Number.isFinite(entry.gh)
    ) continue;
    const legacy =
      (entry.p === "claude" && version < 19) ||
      (entry.p === "codex" && (version < 14 || (version < 15 && malformedCount > 0)));
    if (!legacy && entry.p === "codex" && !isValidCodexState(entry.cs)) continue;
    const resumable = !legacy && !undated && !(entry.p === "codex" && version < 16);
    const records = decodeRecords(entry.r, entry.p);
    const tailRecords = decodeRecords(entry.t, entry.p);
    if (records === null || tailRecords === null) continue;
    result.set(fp, {
      size: legacy || undated ? -1 : entry.s,
      mtimeMs: entry.m,
      provider: entry.p,
      records,
      tailRecords,
      malformedRecords: malformedRecords ?? [],
      fileId: resumable && typeof entry.fi === "string" ? entry.fi : null,
      resumeOffset: resumable ? entry.o : 0,
      guardLength: resumable ? entry.gl : 0,
      guardHash: resumable ? entry.gh : 0,
      stateJson: resumable && entry.cs !== null && entry.cs !== undefined ? JSON.stringify(entry.cs) : null,
    });
  }
  return result;
}

const { stateDir, dbPath, legacyJsonPath, nowIso, obsoleteCacheNames, schemaVersion, cacheVersion } = workerData;
const obsoleteSet = new Set(obsoleteCacheNames);
const raw = fs.readFileSync(legacyJsonPath, "utf8");
const parsed = JSON.parse(raw);
if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
  throw new Error("Legacy usage cache is not a JSON object: " + legacyJsonPath);
}
const decoded = decodeEntries(parsed);
const rawCwds = parsed.codexCwds && typeof parsed.codexCwds === "object" ? parsed.codexCwds : {};
const codexCwds = new Map();
for (const [fp, val] of Object.entries(rawCwds)) {
  if (!val || typeof val !== "object") continue;
  if (typeof val.s === "number" && typeof val.m === "number" && (typeof val.cwd === "string" || val.cwd === null)) {
    codexCwds.set(fp, { s: val.s, m: val.m, cwd: val.cwd });
  }
}

const tmpPath = dbPath + ".tmp";
cleanupTempFiles(tmpPath);
let tmpDb = null;
try {
  tmpDb = new DatabaseSync(tmpPath);
  tmpDb.exec("PRAGMA auto_vacuum = INCREMENTAL");
  tmpDb.exec("PRAGMA journal_mode = DELETE");
  tmpDb.exec("PRAGMA synchronous = NORMAL");
  tmpDb.exec("PRAGMA busy_timeout = 5000");
  tmpDb.exec(\`
    CREATE TABLE IF NOT EXISTS usage_meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS usage_files (
      path TEXT PRIMARY KEY, provider TEXT NOT NULL, size INTEGER NOT NULL, mtime_ms REAL NOT NULL,
      byte_offset INTEGER NOT NULL, guard_len INTEGER NOT NULL DEFAULT 0, guard_hash INTEGER NOT NULL DEFAULT 0,
      parser_state_json TEXT, malformed_count INTEGER NOT NULL DEFAULT 0, malformed_timestamps_json TEXT,
      file_id TEXT, codex_cwd TEXT, origin TEXT NOT NULL DEFAULT 'local-scan', updated_at TEXT NOT NULL
    );
    CREATE TABLE IF NOT EXISTS usage_records (
      id INTEGER PRIMARY KEY AUTOINCREMENT, source_path TEXT NOT NULL, is_tail INTEGER NOT NULL DEFAULT 0,
      provider TEXT NOT NULL, session_id TEXT NOT NULL, timestamp_ms INTEGER NOT NULL, model TEXT NOT NULL,
      rate_model TEXT, uncached_input INTEGER NOT NULL, cached_input INTEGER NOT NULL,
      cache_creation INTEGER NOT NULL, cache_creation_1h INTEGER NOT NULL DEFAULT 0,
      output_tokens INTEGER NOT NULL, reasoning_tokens INTEGER NOT NULL, dedupe_key TEXT,
      reported_cost_usd REAL, speed INTEGER NOT NULL DEFAULT 0, unresolved_tier_turn_id TEXT,
      model_calls INTEGER NOT NULL DEFAULT 1, origin TEXT NOT NULL DEFAULT 'local-scan'
    );
    CREATE INDEX IF NOT EXISTS usage_records_source_idx ON usage_records (source_path, is_tail);
    CREATE INDEX IF NOT EXISTS usage_records_ts_provider_idx ON usage_records (timestamp_ms, provider);
    CREATE INDEX IF NOT EXISTS usage_records_session_idx ON usage_records (session_id);
  \`);
  const upsertMeta = tmpDb.prepare(
    "INSERT INTO usage_meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value"
  );
  const insertFile = tmpDb.prepare(\`
    INSERT INTO usage_files (
      path, provider, size, mtime_ms, byte_offset, guard_len, guard_hash,
      parser_state_json, malformed_count, malformed_timestamps_json,
      file_id, codex_cwd, origin, updated_at
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    ON CONFLICT(path) DO UPDATE SET
      provider = excluded.provider, size = excluded.size, mtime_ms = excluded.mtime_ms,
      byte_offset = excluded.byte_offset, guard_len = excluded.guard_len, guard_hash = excluded.guard_hash,
      parser_state_json = excluded.parser_state_json, malformed_count = excluded.malformed_count,
      malformed_timestamps_json = excluded.malformed_timestamps_json, file_id = excluded.file_id,
      codex_cwd = COALESCE(excluded.codex_cwd, usage_files.codex_cwd),
      origin = excluded.origin, updated_at = excluded.updated_at
  \`);
  const insertRecord = tmpDb.prepare(\`
    INSERT INTO usage_records (
      source_path, is_tail, provider, session_id, timestamp_ms,
      model, rate_model, uncached_input, cached_input, cache_creation,
      cache_creation_1h, output_tokens, reasoning_tokens, dedupe_key,
      reported_cost_usd, speed, unresolved_tier_turn_id, model_calls, origin
    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
  \`);

  let expectedFiles = 0;
  let expectedRecords = 0;
  let expectedUncached = 0n;
  let expectedCached = 0n;
  let expectedCacheCreation = 0n;
  let expectedOutput = 0n;
  let expectedReasoning = 0n;

  tmpDb.exec("BEGIN IMMEDIATE");
  try {
    upsertMeta.run("schema_version", schemaVersion);
    upsertMeta.run("cache_version", cacheVersion);
    upsertMeta.run("migrated_from_json_at", nowIso);

    for (const [filePath, entry] of decoded) {
      expectedFiles += 1;
      const cwdEntry = codexCwds.get(filePath);
      insertFile.run(
        filePath, entry.provider, entry.size, entry.mtimeMs,
        entry.resumeOffset, entry.guardLength, entry.guardHash,
        entry.stateJson, entry.malformedRecords.length,
        entry.malformedRecords.length === 0 ? null : JSON.stringify(entry.malformedRecords),
        entry.fileId, cwdEntry ? cwdEntry.cwd : null, "local-scan", nowIso,
      );
      for (const rec of entry.records) {
        insertRecord.run(
          filePath, 0, rec.provider, rec.sessionId, rec.timestampMs,
          rec.model, rec.rateModel, rec.uncached, rec.cached, rec.cacheCreation,
          rec.cacheCreation1h, rec.output, rec.reasoning, rec.dedupeKey,
          rec.reportedCostUsd, rec.speedIndex, rec.unresolvedTier, rec.modelCalls, "local-scan",
        );
        expectedRecords += 1;
        expectedUncached += BigInt(rec.uncached);
        expectedCached += BigInt(rec.cached);
        expectedCacheCreation += BigInt(rec.cacheCreation);
        expectedOutput += BigInt(rec.output);
        expectedReasoning += BigInt(rec.reasoning);
      }
      for (const rec of entry.tailRecords) {
        insertRecord.run(
          filePath, 1, rec.provider, rec.sessionId, rec.timestampMs,
          rec.model, rec.rateModel, rec.uncached, rec.cached, rec.cacheCreation,
          rec.cacheCreation1h, rec.output, rec.reasoning, rec.dedupeKey,
          rec.reportedCostUsd, rec.speedIndex, rec.unresolvedTier, rec.modelCalls, "local-scan",
        );
        expectedRecords += 1;
        expectedUncached += BigInt(rec.uncached);
        expectedCached += BigInt(rec.cached);
        expectedCacheCreation += BigInt(rec.cacheCreation);
        expectedOutput += BigInt(rec.output);
        expectedReasoning += BigInt(rec.reasoning);
      }
    }
    for (const [filePath, cwdEntry] of codexCwds) {
      if (decoded.has(filePath)) continue;
      insertFile.run(
        filePath, "codex", cwdEntry.s, cwdEntry.m, 0, 0, 0, null, 0, null, null,
        cwdEntry.cwd, "cwd-probe", nowIso,
      );
    }
    tmpDb.exec("COMMIT");
  } catch (err) {
    try { tmpDb.exec("ROLLBACK"); } catch {}
    throw err;
  }

  const actualFiles = Number(tmpDb.prepare("SELECT COUNT(*) AS count FROM usage_files WHERE origin = 'local-scan'").get().count);
  const verifyStmt = tmpDb.prepare(\`
    SELECT
      COUNT(*) AS record_count,
      COALESCE(SUM(uncached_input), 0) AS uncached_sum,
      COALESCE(SUM(cached_input), 0) AS cached_sum,
      COALESCE(SUM(cache_creation), 0) AS cache_creation_sum,
      COALESCE(SUM(output_tokens), 0) AS output_sum,
      COALESCE(SUM(reasoning_tokens), 0) AS reasoning_sum
    FROM usage_records
  \`);
  verifyStmt.setReadBigInts(true);
  const actual = verifyStmt.get();
  const expectedTotal = expectedUncached + expectedCached + expectedCacheCreation + expectedOutput + expectedReasoning;
  const actualTotal = actual.uncached_sum + actual.cached_sum + actual.cache_creation_sum + actual.output_sum + actual.reasoning_sum;
  if (
    actualFiles !== expectedFiles ||
    actual.record_count !== BigInt(expectedRecords) ||
    actual.uncached_sum !== expectedUncached ||
    actual.cached_sum !== expectedCached ||
    actual.cache_creation_sum !== expectedCacheCreation ||
    actual.output_sum !== expectedOutput ||
    actual.reasoning_sum !== expectedReasoning ||
    actualTotal !== expectedTotal
  ) {
    throw new Error("Usage migration verification failed");
  }
  tmpDb.close();
  tmpDb = null;

  const fd = fs.openSync(tmpPath, "r+");
  try { fs.fsyncSync(fd); } finally { fs.closeSync(fd); }
  for (const sidecar of [tmpPath + "-wal", tmpPath + "-shm", dbPath + "-wal", dbPath + "-shm"]) {
    try { fs.unlinkSync(sidecar); } catch {}
  }
  fs.renameSync(tmpPath, dbPath);
  fs.renameSync(legacyJsonPath, legacyJsonPath + ".migrated");

  const removedObsoleteCaches = [];
  try {
    for (const name of fs.readdirSync(stateDir)) {
      if (!obsoleteSet.has(name)) continue;
      const full = path.join(stateDir, name);
      try {
        if (fs.lstatSync(full).isFile()) {
          fs.unlinkSync(full);
          removedObsoleteCaches.push(name);
        }
      } catch {}
    }
  } catch {}
  try {
    const dirFd = fs.openSync(stateDir, "r");
    try { fs.fsyncSync(dirFd); } finally { fs.closeSync(dirFd); }
  } catch {}

  parentPort.postMessage({
    migrated: true,
    fileCount: expectedFiles,
    recordCount: expectedRecords,
    totalTokens: expectedTotal.toString(),
    removedObsoleteCaches,
  });
} catch (err) {
  if (tmpDb !== null) {
    try { tmpDb.close(); } catch {}
  }
  cleanupTempFiles(tmpPath);
  throw err;
}
`;

export async function migrateJsonUsageCacheInWorker(input: {
  readonly stateDir: string;
  readonly nowIso: string;
}): Promise<UsageMigrationSummary | null> {
  const dbPath = NodePath.join(input.stateDir, USAGE_DB_FILE_NAME);
  const legacyJsonPath = NodePath.join(input.stateDir, LEGACY_SCOPED_CACHE_FILE_NAME);
  if (!shouldMigrateLegacyJson(dbPath, legacyJsonPath)) {
    return null;
  }
  return await new Promise<UsageMigrationSummary>((resolve, reject) => {
    let settled = false;
    const worker = new NodeWorkerThreads.Worker(MIGRATION_WORKER_SOURCE, {
      eval: true,
      workerData: {
        stateDir: input.stateDir,
        dbPath,
        legacyJsonPath,
        nowIso: input.nowIso,
        obsoleteCacheNames: [...OBSOLETE_UPSTREAM_CACHE_NAMES],
        schemaVersion: USAGE_LEDGER_SCHEMA_VERSION,
        cacheVersion: USAGE_LEDGER_CACHE_VERSION,
      },
    });
    worker.once(
      "message",
      (msg: {
        readonly migrated: boolean;
        readonly fileCount: number;
        readonly recordCount: number;
        readonly totalTokens: string;
        readonly removedObsoleteCaches: readonly string[];
      }) => {
        if (settled) return;
        settled = true;
        resolve({
          migrated: msg.migrated,
          fileCount: msg.fileCount,
          recordCount: msg.recordCount,
          totalTokens: BigInt(msg.totalTokens),
          removedObsoleteCaches: msg.removedObsoleteCaches,
        });
      },
    );
    worker.once("error", (err) => {
      if (settled) return;
      settled = true;
      reject(err);
    });
    worker.once("exit", (code) => {
      if (settled) return;
      settled = true;
      reject(new Error(`Usage migration worker exited with code ${code}`));
    });
  });
}

export class T4UsageStore {
  private readonly db: NodeSqlite.DatabaseSync;
  private readonly stmtGetFile: NodeSqlite.StatementSync;
  private readonly stmtGetFileOffset: NodeSqlite.StatementSync;
  private readonly stmtListFiles: NodeSqlite.StatementSync;
  private readonly stmtListFilesByProvider: NodeSqlite.StatementSync;
  private readonly stmtListFileMetaBatch: NodeSqlite.StatementSync;
  private readonly stmtUpsertFile: NodeSqlite.StatementSync;
  private readonly stmtUpsertCwdProbe: NodeSqlite.StatementSync;
  private readonly stmtDeleteRecordsBySource: NodeSqlite.StatementSync;
  private readonly stmtDeleteTailRecordsBySource: NodeSqlite.StatementSync;
  private readonly stmtInsertRecord: NodeSqlite.StatementSync;
  private readonly stmtReadRecordsBySource: NodeSqlite.StatementSync;
  private readonly stmtWindowRecordsFirst: NodeSqlite.StatementSync;
  private readonly stmtWindowRecordsNext: NodeSqlite.StatementSync;
  private readonly stmtGetMeta: NodeSqlite.StatementSync;
  private closed = false;

  readonly dbPath: string;

  constructor(dbPath: string) {
    this.dbPath = dbPath;
    if (dbPath !== ":memory:") {
      NodeFS.mkdirSync(NodePath.dirname(dbPath), { recursive: true });
    }
    this.db = new NodeSqlite.DatabaseSync(dbPath);
    initSchema(this.db, { walMode: dbPath !== ":memory:" });

    this.stmtGetFile = this.db.prepare("SELECT * FROM usage_files WHERE path = ?");
    this.stmtGetFileOffset = this.db.prepare("SELECT byte_offset FROM usage_files WHERE path = ?");
    this.stmtListFiles = this.db.prepare("SELECT * FROM usage_files");
    this.stmtListFilesByProvider = this.db.prepare("SELECT * FROM usage_files WHERE provider = ?");
    this.stmtListFileMetaBatch = this.db.prepare(`
      SELECT path, provider, codex_cwd, origin, mtime_ms
      FROM usage_files
      WHERE origin IN ('local-scan', 'remote-ingest') AND path > ?
      ORDER BY path ASC
      LIMIT ?
    `);
    this.stmtUpsertFile = this.db.prepare(INSERT_FILE_SQL);
    this.stmtUpsertCwdProbe = this.db.prepare(`
      INSERT INTO usage_files (
        path, provider, size, mtime_ms, byte_offset, guard_len, guard_hash,
        parser_state_json, malformed_count, malformed_timestamps_json,
        file_id, codex_cwd, origin, updated_at
      ) VALUES (?, 'codex', ?, ?, 0, 0, 0, NULL, 0, NULL, NULL, ?, 'cwd-probe', ?)
      ON CONFLICT(path) DO UPDATE SET
        codex_cwd = excluded.codex_cwd,
        size = CASE WHEN usage_files.origin = 'cwd-probe' THEN excluded.size ELSE usage_files.size END,
        mtime_ms = CASE WHEN usage_files.origin = 'cwd-probe' THEN excluded.mtime_ms ELSE usage_files.mtime_ms END,
        updated_at = excluded.updated_at
    `);
    this.stmtDeleteRecordsBySource = this.db.prepare(
      "DELETE FROM usage_records WHERE source_path = ?",
    );
    this.stmtDeleteTailRecordsBySource = this.db.prepare(
      "DELETE FROM usage_records WHERE source_path = ? AND is_tail = 1",
    );
    this.stmtInsertRecord = this.db.prepare(INSERT_RECORD_SQL);
    this.stmtReadRecordsBySource = this.db.prepare(
      "SELECT * FROM usage_records WHERE source_path = ? ORDER BY is_tail ASC, id ASC",
    );
    this.stmtWindowRecordsFirst = this.db.prepare(`
      SELECT
        id, source_path, is_tail, provider, session_id, timestamp_ms,
        model, rate_model, uncached_input, cached_input, cache_creation,
        cache_creation_1h, output_tokens, reasoning_tokens, dedupe_key,
        reported_cost_usd, speed, unresolved_tier_turn_id, model_calls, origin
      FROM usage_records
      WHERE timestamp_ms >= ?
      ORDER BY timestamp_ms ASC, provider ASC, id ASC
      LIMIT ?
    `);
    this.stmtWindowRecordsNext = this.db.prepare(`
      SELECT
        id, source_path, is_tail, provider, session_id, timestamp_ms,
        model, rate_model, uncached_input, cached_input, cache_creation,
        cache_creation_1h, output_tokens, reasoning_tokens, dedupe_key,
        reported_cost_usd, speed, unresolved_tier_turn_id, model_calls, origin
      FROM usage_records
      WHERE (timestamp_ms, provider, id) > (?, ?, ?)
      ORDER BY timestamp_ms ASC, provider ASC, id ASC
      LIMIT ?
    `);
    this.stmtGetMeta = this.db.prepare("SELECT value FROM usage_meta WHERE key = ?");
  }

  private withTransaction<A>(fn: () => A): A {
    this.db.exec("BEGIN IMMEDIATE");
    try {
      const value = fn();
      this.db.exec("COMMIT");
      return value;
    } catch (error) {
      try {
        this.db.exec("ROLLBACK");
      } catch {
        // Ignore rollback failure.
      }
      throw error;
    }
  }

  getMeta(key: string): string | null {
    const row = this.stmtGetMeta.get(key) as { readonly value: string } | undefined;
    return row?.value ?? null;
  }

  getFile(filePath: string): UsageFileMeta | null {
    const row = this.stmtGetFile.get(filePath) as RawFileRow | undefined;
    return row === undefined ? null : decodeFileRow(row);
  }

  listFiles(provider?: UsageProviderKind): UsageFileMeta[] {
    const rows = (provider === undefined
      ? this.stmtListFiles.all()
      : this.stmtListFilesByProvider.all(provider)) as unknown as RawFileRow[];
    return rows.map(decodeFileRow);
  }

  upsertCwdProbe(
    filePath: string,
    size: number,
    mtimeMs: number,
    cwd: string | null,
    nowIso: string,
  ): void {
    this.stmtUpsertCwdProbe.run(filePath, size, mtimeMs, cwd, nowIso);
  }

  replaceFileRecords(input: {
    readonly path: string;
    readonly provider: UsageProviderKind;
    readonly size: number;
    readonly mtimeMs: number;
    readonly position: TranscriptParsePosition;
    readonly records: readonly UsageRecord[];
    readonly tailRecords: readonly UsageRecord[];
    readonly malformedRecords: readonly number[];
    readonly codexCwd?: string | null;
    readonly origin?: UsageFileOrigin;
    readonly nowIso: string;
  }): void {
    const origin = input.origin ?? "local-scan";
    this.withTransaction(() => {
      this.stmtDeleteRecordsBySource.run(input.path);
      for (const rec of input.records) {
        runInsertRecord(this.stmtInsertRecord, input.path, 0, rec, origin);
      }
      for (const rec of input.tailRecords) {
        runInsertRecord(this.stmtInsertRecord, input.path, 1, rec, origin);
      }
      this.stmtUpsertFile.run(
        input.path,
        input.provider,
        input.size,
        input.mtimeMs,
        input.position.resumeOffset,
        input.position.guardLength,
        input.position.guardHash,
        input.position.state === null || input.position.state === undefined
          ? null
          : JSON.stringify(input.position.state),
        input.malformedRecords.length,
        input.malformedRecords.length === 0 ? null : JSON.stringify(input.malformedRecords),
        input.position.fileId ?? null,
        input.codexCwd ?? null,
        origin,
        input.nowIso,
      );
    });
  }

  appendFileRecords(input: {
    readonly path: string;
    readonly provider: UsageProviderKind;
    readonly size: number;
    readonly mtimeMs: number;
    readonly position: TranscriptParsePosition;
    readonly appendedRecords: readonly UsageRecord[];
    readonly tailRecords: readonly UsageRecord[];
    readonly malformedRecords: readonly number[];
    readonly codexCwd?: string | null;
    readonly expectedByteOffset?: number;
    readonly nowIso: string;
  }): boolean {
    return this.withTransaction(() => {
      if (input.expectedByteOffset !== undefined) {
        const current = this.stmtGetFileOffset.get(input.path) as
          | { readonly byte_offset: number }
          | undefined;
        if (current === undefined || current.byte_offset !== input.expectedByteOffset) {
          return false;
        }
      }
      this.stmtDeleteTailRecordsBySource.run(input.path);
      for (const rec of input.appendedRecords) {
        runInsertRecord(this.stmtInsertRecord, input.path, 0, rec, "local-scan");
      }
      for (const rec of input.tailRecords) {
        runInsertRecord(this.stmtInsertRecord, input.path, 1, rec, "local-scan");
      }
      this.stmtUpsertFile.run(
        input.path,
        input.provider,
        input.size,
        input.mtimeMs,
        input.position.resumeOffset,
        input.position.guardLength,
        input.position.guardHash,
        input.position.state === null || input.position.state === undefined
          ? null
          : JSON.stringify(input.position.state),
        input.malformedRecords.length,
        input.malformedRecords.length === 0 ? null : JSON.stringify(input.malformedRecords),
        input.position.fileId ?? null,
        input.codexCwd ?? null,
        "local-scan",
        input.nowIso,
      );
      return true;
    });
  }

  seedFromCachedFiles(
    entries: Iterable<readonly [string, CachedFile]>,
    codexCwds: ReadonlyMap<string, string | null>,
    nowIso: string,
  ): number {
    let added = 0;
    this.withTransaction(() => {
      for (const [filePath, entry] of entries) {
        this.stmtDeleteRecordsBySource.run(filePath);
        for (const rec of entry.records) {
          runInsertRecord(this.stmtInsertRecord, filePath, 0, rec, "local-scan");
        }
        for (const rec of entry.tailRecords) {
          runInsertRecord(this.stmtInsertRecord, filePath, 1, rec, "local-scan");
        }
        this.stmtUpsertFile.run(
          filePath,
          entry.provider,
          entry.size,
          entry.mtimeMs,
          entry.position.resumeOffset,
          entry.position.guardLength,
          entry.position.guardHash,
          entry.position.state === null || entry.position.state === undefined
            ? null
            : JSON.stringify(entry.position.state),
          entry.malformedRecords.length,
          entry.malformedRecords.length === 0 ? null : JSON.stringify(entry.malformedRecords),
          entry.position.fileId ?? null,
          codexCwds.get(filePath) ?? null,
          "local-scan",
          nowIso,
        );
        added += 1;
      }
    });
    return added;
  }

  ingestRemoteRecords(input: {
    readonly sourceKey: string;
    readonly provider: "claude" | "codex" | "antigravity";
    readonly records: readonly UsageRecord[];
    readonly nowIso: string;
    readonly nowMs: number;
  }): IngestRemoteResult {
    const sourcePath = `remote:${input.sourceKey}`;
    let maxTs = input.records.length > 0 ? input.records[0]!.timestampMs : input.nowMs;
    for (const rec of input.records) {
      if (rec.timestampMs > maxTs) maxTs = rec.timestampMs;
    }
    this.withTransaction(() => {
      this.stmtDeleteRecordsBySource.run(sourcePath);
      for (const rec of input.records) {
        runInsertRecord(
          this.stmtInsertRecord,
          sourcePath,
          0,
          { ...rec, provider: input.provider },
          "remote-ingest",
        );
      }
      this.stmtUpsertFile.run(
        sourcePath,
        input.provider,
        input.records.length,
        maxTs,
        0,
        0,
        0,
        null,
        0,
        null,
        null,
        null,
        "remote-ingest",
        input.nowIso,
      );
    });
    return {
      sourcePath,
      provider: input.provider,
      inserted: input.records.length,
    };
  }

  readFileRecords(sourcePath: string): {
    readonly records: readonly UsageRecord[];
    readonly tailRecords: readonly UsageRecord[];
  } {
    const rows = this.stmtReadRecordsBySource.all(sourcePath) as unknown as RawRecordRow[];
    const records: UsageRecord[] = [];
    const tailRecords: UsageRecord[] = [];
    for (const row of rows) {
      const decoded = decodeRecordRow(row);
      if (row.is_tail === 1) tailRecords.push(decoded);
      else records.push(decoded);
    }
    return { records, tailRecords };
  }

  private appendWindowBatch(
    rows: readonly RawRecordRow[],
    fileMetaByPath: ReadonlyMap<string, RawFileLightRow>,
    grouped: Map<
      string,
      {
        readonly path: string;
        readonly provider: UsageProviderKind;
        readonly codexCwd: string | null;
        readonly origin: UsageFileOrigin;
        readonly mtimeMs: number;
        readonly records: UsageRecord[];
      }
    >,
  ): void {
    for (const row of rows) {
      let bucket = grouped.get(row.source_path);
      if (bucket === undefined) {
        const meta = fileMetaByPath.get(row.source_path);
        const origin: UsageFileOrigin =
          meta !== undefined
            ? meta.origin === "remote-ingest"
              ? "remote-ingest"
              : "local-scan"
            : row.origin === "remote-ingest"
              ? "remote-ingest"
              : "local-scan";
        bucket = {
          path: row.source_path,
          provider: (meta?.provider ?? row.provider) as UsageProviderKind,
          codexCwd: meta?.codex_cwd ?? null,
          origin,
          mtimeMs: meta?.mtime_ms ?? row.timestamp_ms,
          records: [],
        };
        grouped.set(row.source_path, bucket);
      }
      bucket.records.push(decodeRecordRow(row));
    }
  }

  readFilesWithRecordsSince(
    windowStartMs: number,
    batchSize = READ_BATCH_SIZE,
  ): StoredUsageFileWithRecords[] {
    const fileMetaByPath = new Map<string, RawFileLightRow>();
    let lastPath = "";
    for (;;) {
      const batch = this.stmtListFileMetaBatch.all(
        lastPath,
        batchSize,
      ) as unknown as RawFileLightRow[];
      for (const row of batch) fileMetaByPath.set(row.path, row);
      if (batch.length < batchSize) break;
      lastPath = batch[batch.length - 1]!.path;
    }

    const grouped = new Map<
      string,
      {
        readonly path: string;
        readonly provider: UsageProviderKind;
        readonly codexCwd: string | null;
        readonly origin: UsageFileOrigin;
        readonly mtimeMs: number;
        readonly records: UsageRecord[];
      }
    >();
    let rows = this.stmtWindowRecordsFirst.all(
      Math.trunc(windowStartMs),
      batchSize,
    ) as unknown as RawRecordRow[];
    while (rows.length > 0) {
      this.appendWindowBatch(rows, fileMetaByPath, grouped);
      if (rows.length < batchSize) break;
      const last = rows[rows.length - 1]!;
      rows = this.stmtWindowRecordsNext.all(
        last.timestamp_ms,
        last.provider,
        last.id ?? 0,
        batchSize,
      ) as unknown as RawRecordRow[];
    }
    return [...grouped.values()];
  }

  /** Keyset-paginated read yielding between batches so large windows never freeze the event loop. */
  async readFilesWithRecordsSinceAsync(
    windowStartMs: number,
    batchSize = READ_BATCH_SIZE,
  ): Promise<StoredUsageFileWithRecords[]> {
    const yieldTick = () => new Promise<void>((resolve) => setImmediate(resolve));
    const fileMetaByPath = new Map<string, RawFileLightRow>();
    let lastPath = "";
    for (;;) {
      if (this.closed) return [];
      const batch = this.stmtListFileMetaBatch.all(
        lastPath,
        batchSize,
      ) as unknown as RawFileLightRow[];
      for (const row of batch) fileMetaByPath.set(row.path, row);
      if (batch.length < batchSize) break;
      lastPath = batch[batch.length - 1]!.path;
      await yieldTick();
    }

    const grouped = new Map<
      string,
      {
        readonly path: string;
        readonly provider: UsageProviderKind;
        readonly codexCwd: string | null;
        readonly origin: UsageFileOrigin;
        readonly mtimeMs: number;
        readonly records: UsageRecord[];
      }
    >();
    if (this.closed) return [];
    let rows = this.stmtWindowRecordsFirst.all(
      Math.trunc(windowStartMs),
      batchSize,
    ) as unknown as RawRecordRow[];
    while (rows.length > 0) {
      this.appendWindowBatch(rows, fileMetaByPath, grouped);
      if (rows.length < batchSize) break;
      const last = rows[rows.length - 1]!;
      await yieldTick();
      if (this.closed) return [];
      rows = this.stmtWindowRecordsNext.all(
        last.timestamp_ms,
        last.provider,
        last.id ?? 0,
        batchSize,
      ) as unknown as RawRecordRow[];
    }
    return [...grouped.values()];
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.db.close();
  }
}
