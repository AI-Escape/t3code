// oxlint-disable effecttsgo/node-builtin-import -- tests inspect on-disk SQLite usage ledger and legacy JSON migration files.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";

import { describe, expect, it } from "@effect/vitest";
import type { UsageRecord } from "@t3tools/provider-core/server/usage";

import { initialCodexScanState } from "../provider/Drivers/codexUsage.ts";
import { makeScanCacheWriter, type ScanCache } from "../usage/usageScanCache.ts";
import {
  LEGACY_SCOPED_CACHE_FILE_NAME,
  migrateJsonUsageCacheInWorker,
  T4UsageStore,
  USAGE_DB_FILE_NAME,
  USAGE_LEDGER_CACHE_VERSION,
  USAGE_LEDGER_SCHEMA_VERSION,
} from "./T4UsageStore.ts";

const makeTempDir = () => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-usage-store-"));

const sampleRecord = (
  overrides: {
    [K in keyof UsageRecord]?: UsageRecord[K] | undefined;
  } = {},
): UsageRecord => {
  const base: UsageRecord = {
    provider: "claude",
    timestampMs: Date.parse("2026-12-20T18:00:00Z"),
    model: "claude-opus-5-5",
    sessionId: "11111111-1111-4111-8111-111111111111",
    totals: {
      uncachedInputTokens: 1_200,
      cachedInputTokens: 50_000,
      cacheCreationTokens: 3_400,
      outputTokens: 800,
      reasoningTokens: 200,
    },
    cacheCreation1hTokens: 1_000,
    reportedCostUsd: 0.42,
    speed: "fast",
    modelCalls: 2,
    unresolvedServiceTierTurnId: "turn-tier-1",
    dedupeKey: "req-1:msg-1",
  };
  const merged = { ...base, ...overrides };
  if (overrides.cacheCreation1hTokens === undefined && "cacheCreation1hTokens" in overrides) {
    delete merged.cacheCreation1hTokens;
  }
  if (overrides.modelCalls === undefined && "modelCalls" in overrides) {
    delete merged.modelCalls;
  }
  if (
    overrides.unresolvedServiceTierTurnId === undefined &&
    "unresolvedServiceTierTurnId" in overrides
  ) {
    delete merged.unresolvedServiceTierTurnId;
  }
  return merged as UsageRecord;
};

describe("T4UsageStore", () => {
  it("creates exact shared schema, PRAGMAs, indexes, and usage_meta on fresh DB", () => {
    const dir = makeTempDir();
    try {
      const dbPath = NodePath.join(dir, USAGE_DB_FILE_NAME);
      const store = new T4UsageStore(dbPath);
      expect(store.getMeta("schema_version")).toBe(USAGE_LEDGER_SCHEMA_VERSION);
      expect(store.getMeta("cache_version")).toBe(USAGE_LEDGER_CACHE_VERSION);
      store.close();

      const raw = new NodeSqlite.DatabaseSync(dbPath, { readOnly: true });
      try {
        expect(raw.prepare("PRAGMA journal_mode").get()).toEqual({ journal_mode: "wal" });
        expect(raw.prepare("PRAGMA auto_vacuum").get()).toEqual({ auto_vacuum: 2 });

        const fileCols = (
          raw.prepare("PRAGMA table_info(usage_files)").all() as Array<{ name: string }>
        ).map((c) => c.name);
        expect(fileCols).toEqual([
          "path",
          "provider",
          "size",
          "mtime_ms",
          "byte_offset",
          "guard_len",
          "guard_hash",
          "parser_state_json",
          "malformed_count",
          "malformed_timestamps_json",
          "file_id",
          "codex_cwd",
          "origin",
          "updated_at",
        ]);

        const recordCols = (
          raw.prepare("PRAGMA table_info(usage_records)").all() as Array<{ name: string }>
        ).map((c) => c.name);
        expect(recordCols).toEqual([
          "id",
          "source_path",
          "is_tail",
          "provider",
          "session_id",
          "timestamp_ms",
          "model",
          "rate_model",
          "uncached_input",
          "cached_input",
          "cache_creation",
          "cache_creation_1h",
          "output_tokens",
          "reasoning_tokens",
          "dedupe_key",
          "reported_cost_usd",
          "speed",
          "unresolved_tier_turn_id",
          "model_calls",
          "origin",
        ]);

        const indexes = (
          raw
            .prepare(
              "SELECT name FROM sqlite_master WHERE type = 'index' AND tbl_name = 'usage_records' ORDER BY name",
            )
            .all() as Array<{ name: string }>
        ).map((idx) => idx.name);
        expect(indexes).toEqual([
          "usage_records_session_idx",
          "usage_records_source_idx",
          "usage_records_ts_provider_idx",
        ]);
      } finally {
        raw.close();
      }
    } finally {
      NodeFS.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("atomically migrates legacy t4-usage-scan-cache-v1.json in the worker with full per-file + token parity (including null-state Codex entries) without deleting upstream caches", async () => {
    const dir = makeTempDir();
    try {
      const claudePath = "/home/max/.claude/projects/p/11111111-1111-4111-8111-111111111111.jsonl";
      const codexNullStatePath =
        "/home/max/.codex/sessions/2026/12/rollout-22222222-2222-4222-8222-222222222222.jsonl";
      const codexStatefulPath =
        "/home/max/.codex/sessions/2026/12/rollout-33333333-3333-4333-8333-333333333333.jsonl";
      const foreignCodexPath =
        "/home/max/.codex/sessions/2026/12/rollout-99999999-9999-4999-8999-999999999999.jsonl";

      const claudeMain = sampleRecord();
      const claudeTail = sampleRecord({
        timestampMs: Date.parse("2026-12-20T18:05:00Z"),
        dedupeKey: "req-2:msg-2",
        totals: {
          uncachedInputTokens: 500,
          cachedInputTokens: 10_000,
          cacheCreationTokens: 0,
          outputTokens: 300,
          reasoningTokens: 0,
        },
        cacheCreation1hTokens: undefined,
        modelCalls: undefined,
        unresolvedServiceTierTurnId: undefined,
        speed: "standard",
      });
      const codexNullStateRec = sampleRecord({
        provider: "codex",
        model: "gpt-6.3-astra",
        rateModel: "gpt-6.3-astra",
        sessionId: "22222222-2222-4222-8222-222222222222",
        timestampMs: Date.parse("2026-12-21T10:00:00Z"),
        dedupeKey: null,
        reportedCostUsd: null,
        speed: "ultrafast",
        cacheCreation1hTokens: undefined,
        modelCalls: undefined,
        unresolvedServiceTierTurnId: undefined,
        totals: {
          uncachedInputTokens: 4_000,
          cachedInputTokens: 20_000,
          cacheCreationTokens: 0,
          outputTokens: 1_500,
          reasoningTokens: 700,
        },
      });
      const codexStatefulRec = sampleRecord({
        provider: "codex",
        model: "gpt-6.3-astra",
        rateModel: "gpt-6.3-astra",
        sessionId: "33333333-3333-4333-8333-333333333333",
        timestampMs: Date.parse("2026-12-22T10:00:00Z"),
        dedupeKey: null,
        reportedCostUsd: null,
        speed: "standard",
        cacheCreation1hTokens: undefined,
        modelCalls: undefined,
        unresolvedServiceTierTurnId: undefined,
        totals: {
          uncachedInputTokens: 2_000,
          cachedInputTokens: 1_000,
          cacheCreationTokens: 0,
          outputTokens: 500,
          reasoningTokens: 100,
        },
      });
      const validCodexState = {
        ...initialCodexScanState(),
        model: "gpt-6.3-astra",
        sessionId: "33333333-3333-4333-8333-333333333333",
        sawSessionMeta: true,
        modelProvider: "openai",
      };

      const cache: ScanCache = new Map([
        [
          claudePath,
          {
            size: 12345,
            mtimeMs: 1797789900000,
            provider: "claude",
            records: [claudeMain],
            tailRecords: [claudeTail],
            malformedRecords: [1797789800000],
            position: {
              fileId: "ino-1",
              resumeOffset: 12000,
              guardLength: 64,
              guardHash: 987654,
              state: null,
            },
          },
        ],
        [
          codexNullStatePath,
          {
            size: 6789,
            mtimeMs: 1797847200000,
            provider: "codex",
            records: [codexNullStateRec],
            tailRecords: [],
            malformedRecords: [],
            position: {
              resumeOffset: 6789,
              guardLength: 32,
              guardHash: 112233,
              state: null,
            },
          },
        ],
        [
          codexStatefulPath,
          {
            size: 4321,
            mtimeMs: 1797933600000,
            provider: "codex",
            records: [codexStatefulRec],
            tailRecords: [],
            malformedRecords: [],
            position: {
              fileId: "ino-codex",
              resumeOffset: 4321,
              guardLength: 16,
              guardHash: 445566,
              state: validCodexState,
            },
          },
        ],
      ]);

      const writer = makeScanCacheWriter();
      const jsonContent = [
        ...writer(cache, {
          codexCwds: {
            [codexNullStatePath]: { s: 6789, m: 1797847200000, cwd: "/srv/Code/usa-rs" },
            [codexStatefulPath]: { s: 4321, m: 1797933600000, cwd: "/srv/Code/usa-rs" },
            [foreignCodexPath]: { s: 555, m: 1797847100000, cwd: "/srv/Code/other" },
          },
        }),
      ].join("");

      const legacyPath = NodePath.join(dir, LEGACY_SCOPED_CACHE_FILE_NAME);
      NodeFS.writeFileSync(legacyPath, jsonContent, "utf8");
      // Older upstream caches exist WITHOUT v21 (mirrors live servers where UsageService imports them).
      NodeFS.writeFileSync(NodePath.join(dir, "usage-scan-cache-v9.json"), "{}", "utf8");
      NodeFS.writeFileSync(NodePath.join(dir, "usage-scan-cache-v11.json"), "{}", "utf8");
      NodeFS.writeFileSync(NodePath.join(dir, "usage-scan-cache-v20.json"), "{}", "utf8");
      NodeFS.writeFileSync(NodePath.join(dir, "usage-scan-cache-v20.json.changes"), "{}", "utf8");

      const migratedAt = "2026-12-28T20:00:00.000Z";
      const summary = await migrateJsonUsageCacheInWorker({
        stateDir: dir,
        nowIso: migratedAt,
      });

      expect(summary).not.toBeNull();
      expect(summary!.migrated).toBe(true);
      expect(summary!.fileCount).toBe(3);
      expect(summary!.recordCount).toBe(4);
      expect(summary!.totalTokens).toBe(
        BigInt(
          1200 +
            50000 +
            3400 +
            800 +
            200 +
            500 +
            10000 +
            300 +
            4000 +
            20000 +
            1500 +
            700 +
            2000 +
            1000 +
            500 +
            100,
        ),
      );
      // Upstream UsageService caches must never be deleted by T4 migration.
      expect(NodeFS.existsSync(NodePath.join(dir, "usage-scan-cache-v9.json"))).toBe(true);
      expect(NodeFS.existsSync(NodePath.join(dir, "usage-scan-cache-v11.json"))).toBe(true);
      expect(NodeFS.existsSync(NodePath.join(dir, "usage-scan-cache-v20.json"))).toBe(true);
      expect(NodeFS.existsSync(NodePath.join(dir, "usage-scan-cache-v20.json.changes"))).toBe(true);
      expect(NodeFS.existsSync(legacyPath)).toBe(false);
      expect(NodeFS.existsSync(`${legacyPath}.migrated`)).toBe(true);
      expect(NodeFS.existsSync(NodePath.join(dir, `${USAGE_DB_FILE_NAME}.tmp`))).toBe(false);

      // Re-running migration when t4-usage.sqlite already exists is a no-op.
      expect(await migrateJsonUsageCacheInWorker({ stateDir: dir, nowIso: migratedAt })).toBeNull();

      const store = new T4UsageStore(NodePath.join(dir, USAGE_DB_FILE_NAME));
      try {
        expect(store.getMeta("migrated_from_json_at")).toBe(migratedAt);
        const claudeFile = store.getFile(claudePath);
        expect(claudeFile).toMatchObject({
          provider: "claude",
          size: 12345,
          byteOffset: 12000,
          guardLen: 64,
          guardHash: 987654,
          malformedCount: 1,
          malformedTimestamps: [1797789800000],
          fileId: "ino-1",
          origin: "local-scan",
        });
        expect(store.getFile(codexNullStatePath)).toMatchObject({
          provider: "codex",
          codexCwd: "/srv/Code/usa-rs",
          parserState: null,
        });
        expect(store.getFile(codexStatefulPath)).toMatchObject({
          provider: "codex",
          codexCwd: "/srv/Code/usa-rs",
          fileId: "ino-codex",
          parserState: validCodexState,
        });
        expect(store.getFile(foreignCodexPath)).toMatchObject({
          origin: "cwd-probe",
          codexCwd: "/srv/Code/other",
        });

        const claudeRows = store.readFileRecords(claudePath);
        expect(claudeRows.records).toEqual([claudeMain]);
        expect(claudeRows.tailRecords).toEqual([claudeTail]);

        const codexNullRows = store.readFileRecords(codexNullStatePath);
        expect(codexNullRows.records).toEqual([codexNullStateRec]);
        expect(codexNullRows.tailRecords).toEqual([]);

        const codexStatefulRows = store.readFileRecords(codexStatefulPath);
        expect(codexStatefulRows.records).toEqual([codexStatefulRec]);
        expect(codexStatefulRows.tailRecords).toEqual([]);
      } finally {
        store.close();
      }
    } finally {
      NodeFS.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("leaves legacy JSON untouched and cleans .tmp if migration fails on corrupt JSON", async () => {
    const dir = makeTempDir();
    try {
      const legacyPath = NodePath.join(dir, LEGACY_SCOPED_CACHE_FILE_NAME);
      NodeFS.writeFileSync(legacyPath, "{not-valid-json", "utf8");
      await expect(
        migrateJsonUsageCacheInWorker({
          stateDir: dir,
          nowIso: "2026-12-28T20:00:00.000Z",
        }),
      ).rejects.toThrow();
      expect(NodeFS.existsSync(legacyPath)).toBe(true);
      expect(NodeFS.existsSync(NodePath.join(dir, USAGE_DB_FILE_NAME))).toBe(false);
      expect(NodeFS.existsSync(NodePath.join(dir, `${USAGE_DB_FILE_NAME}.tmp`))).toBe(false);
    } finally {
      NodeFS.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("supports incremental appendFileRecords and idempotent remote-ingest replacement", () => {
    const dir = makeTempDir();
    try {
      const store = new T4UsageStore(NodePath.join(dir, USAGE_DB_FILE_NAME));
      try {
        const localPath = "/claude/session-a.jsonl";
        const r1 = sampleRecord({
          dedupeKey: "r1",
          timestampMs: Date.parse("2026-12-25T10:00:00Z"),
        });
        const tail1 = sampleRecord({
          dedupeKey: "t1",
          timestampMs: Date.parse("2026-12-25T10:01:00Z"),
        });
        store.replaceFileRecords({
          path: localPath,
          provider: "claude",
          size: 500,
          mtimeMs: Date.parse("2026-12-25T10:01:00Z"),
          position: { resumeOffset: 400, guardLength: 16, guardHash: 42, state: null },
          records: [r1],
          tailRecords: [tail1],
          malformedRecords: [],
          nowIso: "2026-12-25T10:01:00.000Z",
        });

        const r2 = sampleRecord({
          dedupeKey: "r2",
          timestampMs: Date.parse("2026-12-25T10:02:00Z"),
        });
        const tail2 = sampleRecord({
          dedupeKey: "t2",
          timestampMs: Date.parse("2026-12-25T10:03:00Z"),
        });
        const appended = store.appendFileRecords({
          path: localPath,
          provider: "claude",
          size: 900,
          mtimeMs: Date.parse("2026-12-25T10:03:00Z"),
          position: { resumeOffset: 800, guardLength: 16, guardHash: 99, state: null },
          appendedRecords: [r2],
          tailRecords: [tail2],
          malformedRecords: [],
          expectedByteOffset: 400,
          nowIso: "2026-12-25T10:03:00.000Z",
        });
        expect(appended).toBe(true);
        // Stale expectedByteOffset is rejected so concurrent readers cannot duplicate rows.
        const staleAppend = store.appendFileRecords({
          path: localPath,
          provider: "claude",
          size: 900,
          mtimeMs: Date.parse("2026-12-25T10:03:00Z"),
          position: { resumeOffset: 800, guardLength: 16, guardHash: 99, state: null },
          appendedRecords: [r2],
          tailRecords: [tail2],
          malformedRecords: [],
          expectedByteOffset: 400,
          nowIso: "2026-12-25T10:03:00.000Z",
        });
        expect(staleAppend).toBe(false);
        const afterAppend = store.readFileRecords(localPath);
        expect(afterAppend.records.map((r) => r.dedupeKey)).toEqual(["r1", "r2"]);
        expect(afterAppend.tailRecords.map((r) => r.dedupeKey)).toEqual(["t2"]);

        // Idempotent remote ingest replaces prior rows for remote:<sourceKey>.
        const remoteTs = Date.parse("2026-12-26T12:00:00Z");
        const first = store.ingestRemoteRecords({
          sourceKey: "box-1/sess-1",
          provider: "codex",
          records: [
            sampleRecord({ provider: "codex", timestampMs: remoteTs, dedupeKey: "rem-1" }),
            sampleRecord({ provider: "codex", timestampMs: remoteTs + 1000, dedupeKey: "rem-2" }),
          ],
          nowIso: "2026-12-26T12:01:00.000Z",
          nowMs: remoteTs + 60_000,
        });
        expect(first).toEqual({
          sourcePath: "remote:box-1/sess-1",
          provider: "codex",
          inserted: 2,
        });

        const second = store.ingestRemoteRecords({
          sourceKey: "box-1/sess-1",
          provider: "codex",
          records: [
            sampleRecord({ provider: "codex", timestampMs: remoteTs + 2000, dedupeKey: "rem-3" }),
          ],
          nowIso: "2026-12-26T12:02:00.000Z",
          nowMs: remoteTs + 120_000,
        });
        expect(second.inserted).toBe(1);
        expect(store.getFile("remote:box-1/sess-1")?.origin).toBe("remote-ingest");
        expect(
          store.readFileRecords("remote:box-1/sess-1").records.map((r) => r.dedupeKey),
        ).toEqual(["rem-3"]);

        const inWindow = store.readFilesWithRecordsSince(Date.parse("2026-12-26T00:00:00Z"), 2);
        expect(inWindow.map((f) => [f.path, f.origin, f.records.length])).toEqual([
          ["remote:box-1/sess-1", "remote-ingest", 1],
        ]);
      } finally {
        store.close();
      }
    } finally {
      NodeFS.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("migrates off-main-thread via migrateJsonUsageCacheInWorker and paginates async reads identically", async () => {
    const dir = makeTempDir();
    try {
      const claudePath = "/home/max/.claude/projects/p/11111111-1111-4111-8111-111111111111.jsonl";
      const rec1 = sampleRecord({
        dedupeKey: "w1",
        timestampMs: Date.parse("2026-12-20T18:00:00Z"),
      });
      const rec2 = sampleRecord({
        dedupeKey: "w2",
        timestampMs: Date.parse("2026-12-21T18:00:00Z"),
      });
      const rec3 = sampleRecord({
        dedupeKey: "w3",
        timestampMs: Date.parse("2026-12-22T18:00:00Z"),
      });
      const cache: ScanCache = new Map([
        [
          claudePath,
          {
            size: 1234,
            mtimeMs: Date.parse("2026-12-22T18:00:00Z"),
            provider: "claude",
            records: [rec1, rec2],
            tailRecords: [rec3],
            malformedRecords: [],
            position: { resumeOffset: 1000, guardLength: 32, guardHash: 7, state: null },
          },
        ],
      ]);
      const jsonContent = [...makeScanCacheWriter()(cache, { codexCwds: {} })].join("");
      NodeFS.writeFileSync(NodePath.join(dir, LEGACY_SCOPED_CACHE_FILE_NAME), jsonContent, "utf8");
      NodeFS.writeFileSync(NodePath.join(dir, "usage-scan-cache-v21.json"), "{}", "utf8");
      NodeFS.writeFileSync(NodePath.join(dir, "usage-scan-cache-v20.json"), "{}", "utf8");

      const migrated = await migrateJsonUsageCacheInWorker({
        stateDir: dir,
        nowIso: "2026-12-28T20:00:00.000Z",
      });
      expect(migrated).not.toBeNull();
      expect(migrated!.fileCount).toBe(1);
      expect(migrated!.recordCount).toBe(3);
      expect(NodeFS.existsSync(NodePath.join(dir, "usage-scan-cache-v21.json"))).toBe(true);
      expect(NodeFS.existsSync(NodePath.join(dir, "usage-scan-cache-v20.json"))).toBe(true);

      const store = new T4UsageStore(NodePath.join(dir, USAGE_DB_FILE_NAME));
      try {
        // Use batchSize=1 to force multiple keyset iterations and yields.
        const syncRows = store.readFilesWithRecordsSince(Date.parse("2026-12-21T00:00:00Z"), 1);
        const asyncRows = await store.readFilesWithRecordsSinceAsync(
          Date.parse("2026-12-21T00:00:00Z"),
          1,
        );
        expect(asyncRows).toEqual(syncRows);
        expect(asyncRows).toHaveLength(1);
        expect(asyncRows[0]!.records.map((r) => r.dedupeKey)).toEqual(["w2", "w3"]);
      } finally {
        store.close();
      }
    } finally {
      NodeFS.rmSync(dir, { recursive: true, force: true });
    }
  });
});
