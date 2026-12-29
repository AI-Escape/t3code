// oxlint-disable effecttsgo/node-builtin-import -- SQLite ledger uses node:fs, node:path, and node:sqlite directly for atomic single-transaction migration and low-overhead scans.
/**
 * t4 fork (AI-767): SQLite usage ledger (`<userdata>/t4-usage.sqlite`), replacing monolithic
 * `t4-usage-scan-cache-v1.json`. Schema is shared with `t4`'s `scripts/t4-archive-transcripts`.
 */
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";

import type { UsageProviderKind } from "@t3tools/contracts";
import type {
  TranscriptUsageFormat,
  UsageRecord,
  UsageSpeed,
} from "@t3tools/provider-core/server/usage";

import { decodeScanCache, type CachedFile, type ScanCache } from "../usage/usageScanCache.ts";
import type { TranscriptParsePosition } from "../usage/usageTranscriptReader.ts";

export const USAGE_DB_FILE_NAME = "t4-usage.sqlite";
export const LEGACY_SCOPED_CACHE_FILE_NAME = "t4-usage-scan-cache-v1.json";
export const USAGE_LEDGER_SCHEMA_VERSION = "1";
export const USAGE_LEDGER_CACHE_VERSION = "21";

const SPEEDS: readonly UsageSpeed[] = ["standard", "fast", "ultrafast"];
const OBSOLETE_UPSTREAM_CACHE_RE = /^usage-scan-cache(?:-v\d+)?\.json(?:\.changes)?$/;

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
  const upsertMeta = db.prepare(
    "INSERT INTO usage_meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
  );
  upsertMeta.run("schema_version", USAGE_LEDGER_SCHEMA_VERSION);
  upsertMeta.run("cache_version", USAGE_LEDGER_CACHE_VERSION);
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
    if (!OBSOLETE_UPSTREAM_CACHE_RE.test(name)) continue;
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
  if (NodeFS.existsSync(dbPath) || !NodeFS.existsSync(legacyJsonPath)) {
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
    for (const sidecar of [`${tmpPath}-wal`, `${tmpPath}-shm`]) {
      try {
        NodeFS.unlinkSync(sidecar);
      } catch {
        // No sidecars expected in DELETE journal mode.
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

export class T4UsageStore {
  private readonly db: NodeSqlite.DatabaseSync;
  private readonly stmtGetFile: NodeSqlite.StatementSync;
  private readonly stmtListFiles: NodeSqlite.StatementSync;
  private readonly stmtListFilesByProvider: NodeSqlite.StatementSync;
  private readonly stmtUpsertFile: NodeSqlite.StatementSync;
  private readonly stmtUpsertCwdProbe: NodeSqlite.StatementSync;
  private readonly stmtDeleteRecordsBySource: NodeSqlite.StatementSync;
  private readonly stmtDeleteTailRecordsBySource: NodeSqlite.StatementSync;
  private readonly stmtInsertRecord: NodeSqlite.StatementSync;
  private readonly stmtReadRecordsBySource: NodeSqlite.StatementSync;
  private readonly stmtWindowSources: NodeSqlite.StatementSync;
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
    this.stmtListFiles = this.db.prepare("SELECT * FROM usage_files");
    this.stmtListFilesByProvider = this.db.prepare("SELECT * FROM usage_files WHERE provider = ?");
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
    this.stmtWindowSources = this.db.prepare(`
      SELECT DISTINCT path FROM (
        SELECT path FROM usage_files
        WHERE origin IN ('local-scan', 'remote-ingest') AND mtime_ms >= ?
        UNION
        SELECT source_path AS path FROM usage_records
        WHERE timestamp_ms >= ?
      )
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
    readonly nowIso: string;
  }): void {
    this.withTransaction(() => {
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

  readFilesWithRecordsSince(windowStartMs: number): StoredUsageFileWithRecords[] {
    const sourceRows = this.stmtWindowSources.all(windowStartMs, windowStartMs) as unknown as {
      readonly path: string;
    }[];
    const results: StoredUsageFileWithRecords[] = [];
    for (const { path: sourcePath } of sourceRows) {
      const rows = this.stmtReadRecordsBySource.all(sourcePath) as unknown as RawRecordRow[];
      if (rows.length === 0) continue;
      const meta = this.getFile(sourcePath);
      const firstRow = rows[0]!;
      const origin: UsageFileOrigin =
        meta?.origin ?? (firstRow.origin === "remote-ingest" ? "remote-ingest" : "local-scan");
      results.push({
        path: sourcePath,
        provider: meta?.provider ?? (firstRow.provider as UsageProviderKind),
        codexCwd: meta?.codexCwd ?? null,
        origin,
        mtimeMs: meta?.mtimeMs ?? firstRow.timestamp_ms,
        records: rows.map(decodeRecordRow),
      });
    }
    return results;
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    this.db.close();
  }
}
