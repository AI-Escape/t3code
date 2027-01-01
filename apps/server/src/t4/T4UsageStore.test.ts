// oxlint-disable effecttsgo/node-builtin-import -- tests inspect on-disk SQLite usage ledger and legacy JSON migration files.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeSqlite from "node:sqlite";
import type * as NodeWorkerThreads from "node:worker_threads";

import { describe, expect, it } from "@effect/vitest";
import type { UsageRecord } from "@t3tools/provider-core/server/usage";

import { initialCodexScanState } from "../provider/Drivers/codexUsage.ts";
import { makeScanCacheWriter, type ScanCache } from "../usage/usageScanCache.ts";
import {
  DEDUPE_COMPACTED_META_KEY,
  LEGACY_SCOPED_CACHE_FILE_NAME,
  migrateJsonUsageCacheInWorker,
  T4UsageStore,
  USAGE_DB_FILE_NAME,
  USAGE_LEDGER_CACHE_VERSION,
  USAGE_LEDGER_SCHEMA_VERSION,
} from "./T4UsageStore.ts";
import { T4UsageStoreThread } from "./T4UsageStoreThread.ts";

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
      const thread = new T4UsageStoreThread(NodePath.join(dir, USAGE_DB_FILE_NAME));
      try {
        // Use batchSize=1 to force multiple keyset iterations and yields.
        const syncRows = store.readFilesWithRecordsSince(Date.parse("2026-12-21T00:00:00Z"), 1);
        const asyncRows = await thread.readFilesWithRecordsSince(
          Date.parse("2026-12-21T00:00:00Z"),
          1,
        );
        expect(asyncRows).toEqual(syncRows);
        expect(asyncRows).toHaveLength(1);
        expect(asyncRows[0]!.records.map((r) => r.dedupeKey)).toEqual(["w2", "w3"]);
        expect(await thread.listFiles()).toEqual(store.listFiles());
      } finally {
        await thread.close();
        store.close();
      }
    } finally {
      NodeFS.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("starts a new thread after one stops, and closing keeps every call already made", async () => {
    const dir = makeTempDir();
    const write = (thread: T4UsageStoreThread, path: string) =>
      thread.call("replaceFileRecords", {
        path,
        provider: "claude",
        size: 1,
        mtimeMs: 1,
        position: { resumeOffset: 1, guardLength: 0, guardHash: 0, state: null },
        records: [sampleRecord()],
        tailRecords: [],
        malformedRecords: [],
        nowIso: "2026-12-28T20:00:00.000Z",
      });
    try {
      const dbPath = NodePath.join(dir, USAGE_DB_FILE_NAME);
      const thread = new T4UsageStoreThread(dbPath);
      let worker: NodeWorkerThreads.Worker | undefined;
      process.once("worker", (started) => {
        worker = started;
      });
      await write(thread, "/before.jsonl");
      void worker!.terminate();
      await expect(write(thread, "/lost.jsonl")).rejects.toThrow(
        "The usage database thread stopped",
      );

      const writes = ["/a.jsonl", "/b.jsonl", "/c.jsonl"].map((path) => write(thread, path));
      await thread.close();
      await Promise.all(writes);
      await expect(write(thread, "/late.jsonl")).rejects.toThrow("The usage database is closed");

      const store = new T4UsageStore(dbPath);
      try {
        expect(store.readFilesWithRecordsSince(0).map((file) => file.path)).toEqual([
          "/before.jsonl",
          "/a.jsonl",
          "/b.jsonl",
          "/c.jsonl",
        ]);
      } finally {
        store.close();
      }
    } finally {
      NodeFS.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("collapses duplicate dedupeKey copies on replaceFileRecords and updates in place on appendFileRecords", () => {
    const dir = makeTempDir();
    try {
      const dbPath = NodePath.join(dir, USAGE_DB_FILE_NAME);
      const store = new T4UsageStore(dbPath);
      try {
        const localPath = "/claude/streaming.jsonl";
        const ts = Date.parse("2026-12-25T10:00:00Z");
        store.replaceFileRecords({
          path: localPath,
          provider: "claude",
          size: 400,
          mtimeMs: ts,
          position: { resumeOffset: 400, guardLength: 16, guardHash: 11, state: null },
          records: [
            sampleRecord({
              dedupeKey: "msg-1:req-1",
              timestampMs: ts,
              totals: {
                uncachedInputTokens: 1_000,
                cachedInputTokens: 2_000,
                cacheCreationTokens: 0,
                outputTokens: 50,
                reasoningTokens: 0,
              },
            }),
            sampleRecord({
              dedupeKey: "msg-1:req-1",
              timestampMs: ts + 500,
              totals: {
                uncachedInputTokens: 1_000,
                cachedInputTokens: 2_000,
                cacheCreationTokens: 0,
                outputTokens: 250,
                reasoningTokens: 0,
              },
            }),
          ],
          tailRecords: [],
          malformedRecords: [],
          nowIso: "2026-12-25T10:00:01.000Z",
        });

        const afterReplace = store.readFileRecords(localPath);
        expect(afterReplace.records).toHaveLength(1);
        expect(afterReplace.records[0]!.totals.outputTokens).toBe(250);
        // Preserves first copy's timestampMs while taking max outputTokens.
        expect(afterReplace.records[0]!.timestampMs).toBe(ts);

        const raw = new NodeSqlite.DatabaseSync(dbPath, { readOnly: true });
        let initialRowId: number;
        try {
          initialRowId = (
            raw.prepare("SELECT id FROM usage_records WHERE source_path = ?").get(localPath) as {
              id: number;
            }
          ).id;
        } finally {
          raw.close();
        }

        // Incremental append with the same dedupeKey and larger outputTokens updates in place.
        const appended = store.appendFileRecords({
          path: localPath,
          provider: "claude",
          size: 800,
          mtimeMs: ts + 2_000,
          position: { resumeOffset: 800, guardLength: 16, guardHash: 22, state: null },
          appendedRecords: [
            sampleRecord({
              dedupeKey: "msg-1:req-1",
              timestampMs: ts + 1_000,
              totals: {
                uncachedInputTokens: 1_000,
                cachedInputTokens: 2_000,
                cacheCreationTokens: 0,
                outputTokens: 600,
                reasoningTokens: 0,
              },
            }),
            sampleRecord({
              dedupeKey: "msg-2:req-2",
              timestampMs: ts + 2_000,
              totals: {
                uncachedInputTokens: 500,
                cachedInputTokens: 0,
                cacheCreationTokens: 0,
                outputTokens: 100,
                reasoningTokens: 0,
              },
            }),
          ],
          tailRecords: [],
          malformedRecords: [],
          expectedByteOffset: 400,
          nowIso: "2026-12-25T10:00:02.000Z",
        });
        expect(appended).toBe(true);
        const afterAppend = store.readFileRecords(localPath);
        expect(afterAppend.records).toHaveLength(2);
        expect(afterAppend.records[0]!.dedupeKey).toBe("msg-1:req-1");
        expect(afterAppend.records[0]!.totals.outputTokens).toBe(600);
        expect(afterAppend.records[1]!.dedupeKey).toBe("msg-2:req-2");

        const verify = new NodeSqlite.DatabaseSync(dbPath, { readOnly: true });
        try {
          const updatedRowId = (
            verify
              .prepare(
                "SELECT id FROM usage_records WHERE source_path = ? AND dedupe_key = 'msg-1:req-1'",
              )
              .get(localPath) as { id: number }
          ).id;
          expect(updatedRowId).toBe(initialRowId);
        } finally {
          verify.close();
        }
      } finally {
        store.close();
      }
    } finally {
      NodeFS.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("smart-diffs remote replace ingests without deleting unchanged rows and supports append delta mode", () => {
    const dir = makeTempDir();
    try {
      const dbPath = NodePath.join(dir, USAGE_DB_FILE_NAME);
      const store = new T4UsageStore(dbPath);
      try {
        const ts = Date.parse("2026-12-26T12:00:00Z");
        const k1 = sampleRecord({
          provider: "claude",
          timestampMs: ts,
          dedupeKey: "rem-k1",
          totals: {
            uncachedInputTokens: 1_000,
            cachedInputTokens: 0,
            cacheCreationTokens: 0,
            outputTokens: 100,
            reasoningTokens: 0,
          },
        });
        const k2 = sampleRecord({
          provider: "claude",
          timestampMs: ts + 1_000,
          dedupeKey: "rem-k2",
          totals: {
            uncachedInputTokens: 2_000,
            cachedInputTokens: 0,
            cacheCreationTokens: 0,
            outputTokens: 200,
            reasoningTokens: 0,
          },
        });

        const first = store.ingestRemoteRecords({
          sourceKey: "session-box:box-1:.claude/projects/p/s.jsonl",
          provider: "claude",
          records: [k1, k1, k2],
          nowIso: "2026-12-26T12:01:00.000Z",
          nowMs: ts + 60_000,
        });
        expect(first.inserted).toBe(2);

        const inspectIds = (sourcePath: string) => {
          const raw = new NodeSqlite.DatabaseSync(dbPath, { readOnly: true });
          try {
            const rows = raw
              .prepare(
                "SELECT id, dedupe_key, output_tokens FROM usage_records WHERE source_path = ? ORDER BY id ASC",
              )
              .all(sourcePath) as Array<{
              id: number;
              dedupe_key: string | null;
              output_tokens: number;
            }>;
            const seq = (
              raw.prepare("SELECT seq FROM sqlite_sequence WHERE name = 'usage_records'").get() as {
                seq: number;
              }
            ).seq;
            return { rows, seq };
          } finally {
            raw.close();
          }
        };

        const sp = first.sourcePath;
        const beforeNoop = inspectIds(sp);
        expect(beforeNoop.rows).toHaveLength(2);

        // Identical re-POST skips SQLite writes completely (updated_at, row IDs, and sqlite_sequence unchanged).
        const noop = store.ingestRemoteRecords({
          sourceKey: "session-box:box-1:.claude/projects/p/s.jsonl",
          provider: "claude",
          records: [k1, k2],
          nowIso: "2026-12-26T12:02:00.000Z",
          nowMs: ts + 120_000,
        });
        expect(noop.inserted).toBe(0);
        expect(store.getFile(sp)?.updatedAt).toBe("2026-12-26T12:01:00.000Z");
        expect(inspectIds(sp)).toEqual(beforeNoop);

        // Changing k2 and adding k3 updates k2 in place, leaves k1 untouched, inserts only k3.
        const k2Updated = sampleRecord({
          ...k2,
          totals: { ...k2.totals, outputTokens: 450 },
        });
        const k3 = sampleRecord({
          provider: "claude",
          timestampMs: ts + 2_000,
          dedupeKey: "rem-k3",
          totals: {
            uncachedInputTokens: 500,
            cachedInputTokens: 0,
            cacheCreationTokens: 0,
            outputTokens: 50,
            reasoningTokens: 0,
          },
        });
        const diffed = store.ingestRemoteRecords({
          sourceKey: "session-box:box-1:.claude/projects/p/s.jsonl",
          provider: "claude",
          records: [k1, k2Updated, k3],
          nowIso: "2026-12-26T12:03:00.000Z",
          nowMs: ts + 180_000,
        });
        expect(diffed.inserted).toBe(1);
        const afterDiff = inspectIds(sp);
        expect(afterDiff.seq).toBe(beforeNoop.seq + 1);
        expect(afterDiff.rows.map((r) => [r.id, r.dedupe_key, r.output_tokens])).toEqual([
          [beforeNoop.rows[0]!.id, "rem-k1", 100],
          [beforeNoop.rows[1]!.id, "rem-k2", 450],
          [beforeNoop.seq + 1, "rem-k3", 50],
        ]);

        // Delta append mode merges overlapping keys in place and appends new rows without deleting older ones.
        const k3Delta = sampleRecord({
          ...k3,
          totals: { ...k3.totals, outputTokens: 90 },
        });
        const k4 = sampleRecord({
          provider: "claude",
          timestampMs: ts + 3_000,
          dedupeKey: "rem-k4",
          totals: {
            uncachedInputTokens: 300,
            cachedInputTokens: 0,
            cacheCreationTokens: 0,
            outputTokens: 30,
            reasoningTokens: 0,
          },
        });
        const delta = store.ingestRemoteRecords({
          sourceKey: "session-box:box-1:.claude/projects/p/s.jsonl",
          provider: "claude",
          records: [k3Delta, k4],
          mode: "append",
          nowIso: "2026-12-26T12:04:00.000Z",
          nowMs: ts + 240_000,
        });
        expect(delta.inserted).toBe(1);
        const afterDelta = inspectIds(sp);
        expect(afterDelta.rows.map((r) => [r.dedupe_key, r.output_tokens])).toEqual([
          ["rem-k1", 100],
          ["rem-k2", 450],
          ["rem-k3", 90],
          ["rem-k4", 30],
        ]);

        // Unkeyed Codex replace ingest preserves identical prefix without churning row IDs.
        const c1 = sampleRecord({
          provider: "codex",
          model: "gpt-6.3-astra",
          dedupeKey: null,
          timestampMs: ts,
        });
        const c2 = sampleRecord({
          provider: "codex",
          model: "gpt-6.3-astra",
          dedupeKey: null,
          timestampMs: ts + 5_000,
        });
        const codexFirst = store.ingestRemoteRecords({
          sourceKey: "session-box:box-1:.codex/sessions/2026/12/26/rollout.jsonl",
          provider: "codex",
          records: [c1],
          nowIso: "2026-12-26T12:05:00.000Z",
          nowMs: ts + 300_000,
        });
        const codexBefore = inspectIds(codexFirst.sourcePath);
        const codexNoop = store.ingestRemoteRecords({
          sourceKey: "session-box:box-1:.codex/sessions/2026/12/26/rollout.jsonl",
          provider: "codex",
          records: [c1],
          nowIso: "2026-12-26T12:06:00.000Z",
          nowMs: ts + 360_000,
        });
        expect(codexNoop.inserted).toBe(0);
        expect(inspectIds(codexFirst.sourcePath)).toEqual(codexBefore);

        const codexGrow = store.ingestRemoteRecords({
          sourceKey: "session-box:box-1:.codex/sessions/2026/12/26/rollout.jsonl",
          provider: "codex",
          records: [c1, c2],
          nowIso: "2026-12-26T12:07:00.000Z",
          nowMs: ts + 420_000,
        });
        expect(codexGrow.inserted).toBe(1);
        const codexAfter = inspectIds(codexFirst.sourcePath);
        expect(codexAfter.rows).toHaveLength(2);
        expect(codexAfter.rows[0]!.id).toBe(codexBefore.rows[0]!.id);
      } finally {
        store.close();
      }
    } finally {
      NodeFS.rmSync(dir, { recursive: true, force: true });
    }
  });

  it("compacts historical duplicate dedupeKey rows incrementally and resumingly across restarts", async () => {
    const dir = makeTempDir();
    try {
      const dbPath = NodePath.join(dir, USAGE_DB_FILE_NAME);
      const store1 = new T4UsageStore(dbPath);
      store1.close();

      // Seed historical pre-fix duplicates directly into SQLite across 3 files.
      const raw = new NodeSqlite.DatabaseSync(dbPath);
      try {
        const ts = Date.parse("2026-12-20T12:00:00Z");
        const insertFile = raw.prepare(`
          INSERT INTO usage_files (
            path, provider, size, mtime_ms, byte_offset, guard_len, guard_hash,
            parser_state_json, malformed_count, malformed_timestamps_json,
            file_id, codex_cwd, origin, updated_at
          ) VALUES (?, 'claude', ?, ?, 100, 0, 0, NULL, 0, NULL, NULL, NULL, ?, '2026-12-20T12:00:00.000Z')
        `);
        const insertRow = raw.prepare(`
          INSERT INTO usage_records (
            source_path, is_tail, provider, session_id, timestamp_ms,
            model, rate_model, uncached_input, cached_input, cache_creation,
            cache_creation_1h, output_tokens, reasoning_tokens, dedupe_key,
            reported_cost_usd, speed, unresolved_tier_turn_id, model_calls, origin
          ) VALUES (?, 0, 'claude', 'sess-1', ?, 'claude-opus-5-5', NULL, 1000, 0, 0, 0, ?, 0, ?, NULL, 0, NULL, 1, ?)
        `);

        insertFile.run("/a-local.jsonl", 9876, ts, "local-scan");
        insertRow.run("/a-local.jsonl", ts, 10, "k1", "local-scan");
        insertRow.run("/a-local.jsonl", ts + 100, 50, "k1", "local-scan");
        insertRow.run("/a-local.jsonl", ts + 200, 50, "k1", "local-scan");

        insertFile.run("/b-clean.jsonl", 4321, ts, "local-scan");
        insertRow.run("/b-clean.jsonl", ts, 80, "k-only", "local-scan");

        insertFile.run(
          "remote:session-box:box-1:.claude/projects/p/c.jsonl",
          2,
          ts,
          "remote-ingest",
        );
        insertRow.run(
          "remote:session-box:box-1:.claude/projects/p/c.jsonl",
          ts,
          20,
          "rk1",
          "remote-ingest",
        );
        insertRow.run(
          "remote:session-box:box-1:.claude/projects/p/c.jsonl",
          ts + 100,
          95,
          "rk1",
          "remote-ingest",
        );
      } finally {
        raw.close();
      }

      // First process runs one bounded batch of maxFiles=2 and shuts down before finishing.
      const storeA = new T4UsageStore(dbPath);
      try {
        expect(storeA.isDedupeCompactionDone()).toBe(false);
        const batch1 = await storeA.compactDuplicatesBatchAsync({ maxFiles: 2, vacuumPages: 50 });
        expect(batch1.done).toBe(false);
        expect(batch1.filesScanned).toBe(2);
        expect(batch1.filesCompacted).toBe(1);
        expect(batch1.rowsRemoved).toBe(2);
        expect(storeA.getMeta(DEDUPE_COMPACTED_META_KEY)).not.toBeNull();
      } finally {
        storeA.close();
      }

      // Second process resumes from persisted cursor and completes scan + vacuum.
      const storeB = new T4UsageStore(dbPath);
      try {
        let totalRemoved = 0;
        let safety = 0;
        while (!storeB.isDedupeCompactionDone() && safety < 10) {
          const step = await storeB.compactDuplicatesBatchAsync({ maxFiles: 2, vacuumPages: 50 });
          totalRemoved += step.rowsRemoved;
          safety += 1;
        }
        expect(storeB.isDedupeCompactionDone()).toBe(true);
        expect(totalRemoved).toBe(1);

        // Local-scan keeps byte size; remote-ingest updates stored row count; merged max totals preserved.
        expect(storeB.getFile("/a-local.jsonl")?.size).toBe(9876);
        const aRows = storeB.readFileRecords("/a-local.jsonl").records;
        expect(aRows).toHaveLength(1);
        expect(aRows[0]!.totals.outputTokens).toBe(50);

        const remotePath = "remote:session-box:box-1:.claude/projects/p/c.jsonl";
        expect(storeB.getFile(remotePath)?.size).toBe(1);
        const cRows = storeB.readFileRecords(remotePath).records;
        expect(cRows).toHaveLength(1);
        expect(cRows[0]!.totals.outputTokens).toBe(95);
      } finally {
        storeB.close();
      }
    } finally {
      NodeFS.rmSync(dir, { recursive: true, force: true });
    }
  });
});
