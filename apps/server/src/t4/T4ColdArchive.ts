// oxlint-disable effecttsgo/node-builtin-import -- uses node:fs, node:crypto, node:path, and node:zlib (zstd) for atomic fsync + verified cold archive files.
/**
 * t4 fork (AI-767): OFF-by-default cold-payload archival for aged archived threads in
 * `statev2.sqlite`, with single-point transparent hydration hooked into `ProjectionStore`.
 */
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeZlib from "node:zlib";

import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";
import * as SqlClient from "effect/sql/SqlClient";
import type * as SqlError from "effect/sql/SqlError";

import * as ServerConfig from "../config.ts";
import * as T4ReplyWatch from "./T4ReplyWatch.ts";
import * as T4RunWatch from "./T4RunWatch.ts";
import * as T4Store from "./T4Store.ts";
import { shortId } from "./T4Threads.ts";

const DAY_MS = 24 * 3600_000;
const PURGE_BATCH_SIZE = 50;
const DEFAULT_SWEEP_LIMIT = 25;
const SAFE_FILENAME_RE = /^[A-Za-z0-9._:-]+$/;

export class T4ColdArchiveError extends Schema.TaggedError<T4ColdArchiveError>()(
  "T4ColdArchiveError",
  {
    operation: Schema.String,
    threadId: Schema.optional(Schema.String),
    reason: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return this.threadId === undefined
      ? `Cold archive ${this.operation} failed: ${this.reason}`
      : `Cold archive ${this.operation} failed for ${this.threadId}: ${this.reason}`;
  }
}

const isT4ColdArchiveError = Schema.is(T4ColdArchiveError);

export interface ColdArchiveConfig {
  /** Integer days; 0 = disabled (default). */
  readonly days: number;
  readonly archiveDir: string;
  readonly allowSameFs: boolean;
  readonly dryRun: boolean;
}

export function resolveColdArchiveConfig(
  env: Readonly<Record<string, string | undefined>> = process.env,
): ColdArchiveConfig {
  const rawDays = env["T4_COLD_ARCHIVE_DAYS"]?.trim() ?? "";
  let days = 0;
  if (/^\d+$/.test(rawDays)) {
    const parsed = Number(rawDays);
    if (Number.isSafeInteger(parsed) && parsed > 0) days = parsed;
  }
  const archiveDir = env["T4_COLD_ARCHIVE_DIR"]?.trim() || "/cold-archive";
  const allowSameFs = env["T4_COLD_ARCHIVE_ALLOW_SAME_FS"] === "1";
  const dryRun = env["T4_COLD_ARCHIVE_DRY_RUN"] === "1";
  return { days, archiveDir, allowSameFs, dryRun };
}

export interface ColdArchiveFsCheck {
  readonly ok: boolean;
  readonly dir: string;
  readonly exists: boolean;
  readonly writable: boolean;
  readonly sameFs: boolean | null;
  readonly allowSameFs: boolean;
  readonly reason?: string;
}

export function checkArchiveDestination(
  archiveDir: string,
  dbPath: string,
  allowSameFs: boolean,
): ColdArchiveFsCheck {
  let archiveStat: NodeFS.Stats;
  try {
    archiveStat = NodeFS.statSync(archiveDir);
  } catch {
    return {
      ok: false,
      dir: archiveDir,
      exists: false,
      writable: false,
      sameFs: null,
      allowSameFs,
      reason: "archive directory does not exist",
    };
  }
  if (!archiveStat.isDirectory()) {
    return {
      ok: false,
      dir: archiveDir,
      exists: true,
      writable: false,
      sameFs: null,
      allowSameFs,
      reason: "archive path is not a directory",
    };
  }
  try {
    NodeFS.accessSync(archiveDir, NodeFS.constants.R_OK | NodeFS.constants.W_OK);
  } catch {
    return {
      ok: false,
      dir: archiveDir,
      exists: true,
      writable: false,
      sameFs: null,
      allowSameFs,
      reason: "archive directory is not readable and writable",
    };
  }
  if (dbPath === ":memory:") {
    if (!allowSameFs) {
      return {
        ok: false,
        dir: archiveDir,
        exists: true,
        writable: true,
        sameFs: true,
        allowSameFs,
        reason:
          "same-filesystem check cannot verify in-memory database without T4_COLD_ARCHIVE_ALLOW_SAME_FS=1",
      };
    }
    return {
      ok: true,
      dir: archiveDir,
      exists: true,
      writable: true,
      sameFs: null,
      allowSameFs,
    };
  }
  let dbStat: NodeFS.Stats;
  try {
    dbStat = NodeFS.statSync(NodePath.dirname(dbPath));
  } catch {
    return {
      ok: false,
      dir: archiveDir,
      exists: true,
      writable: true,
      sameFs: null,
      allowSameFs,
      reason: "database directory cannot be statted for device check",
    };
  }
  const sameFs = archiveStat.dev === dbStat.dev;
  if (sameFs && !allowSameFs) {
    return {
      ok: false,
      dir: archiveDir,
      exists: true,
      writable: true,
      sameFs: true,
      allowSameFs,
      reason: "archive directory is on the same filesystem as statev2.sqlite",
    };
  }
  return {
    ok: true,
    dir: archiveDir,
    exists: true,
    writable: true,
    sameFs,
    allowSameFs,
  };
}

interface ExportedTurnItemRow {
  readonly turn_item_id: string;
  readonly thread_id: string;
  readonly run_id: string | null;
  readonly node_id: string | null;
  readonly provider_thread_id: string | null;
  readonly provider_turn_id: string | null;
  readonly parent_item_id: string | null;
  readonly ordinal: number;
  readonly type: string;
  readonly status: string;
  readonly updated_at: string;
  readonly payload_json: string;
  readonly inline_work_output: number;
}

interface ExportedNodeRow {
  readonly node_id: string;
  readonly thread_id: string;
  readonly run_id: string | null;
  readonly parent_node_id: string | null;
  readonly root_node_id: string;
  readonly kind: string;
  readonly status: string;
  readonly provider_thread_id: string | null;
  readonly provider_turn_id: string | null;
  readonly runtime_request_id: string | null;
  readonly checkpoint_scope_id: string | null;
  readonly started_at: string | null;
  readonly completed_at: string | null;
  readonly payload_json: string;
}

interface ExportedPositionRow {
  readonly thread_id: string;
  readonly turn_item_id: string;
  readonly ordinal: number;
}

interface ExportedBundle {
  readonly threadId: string;
  readonly archivedAt: string;
  readonly exportedAt: string;
  readonly turnItems: ReadonlyArray<ExportedTurnItemRow>;
  readonly nodes: ReadonlyArray<ExportedNodeRow>;
  readonly positions: ReadonlyArray<ExportedPositionRow>;
}

interface SerializedArchive {
  readonly compressed: Buffer;
  readonly uncompressedBytes: number;
  readonly sha256: string;
}

function archiveFileNameForThread(threadId: string): string {
  return SAFE_FILENAME_RE.test(threadId) && !threadId.includes("..")
    ? `${threadId}.jsonl.zst`
    : `${encodeURIComponent(threadId)}.jsonl.zst`;
}

function archiveMonthFor(archivedAt: string, fallbackIso: string): string {
  const prefix = archivedAt.slice(0, 7);
  return /^\d{4}-\d{2}$/.test(prefix) ? prefix : fallbackIso.slice(0, 7);
}

function serializeColdArchive(bundle: ExportedBundle): SerializedArchive {
  const lines: string[] = [
    JSON.stringify({
      v: 1,
      kind: "meta",
      threadId: bundle.threadId,
      archivedAt: bundle.archivedAt,
      exportedAt: bundle.exportedAt,
      turnItemCount: bundle.turnItems.length,
      nodeCount: bundle.nodes.length,
      positionCount: bundle.positions.length,
    }),
  ];
  for (const row of bundle.turnItems) {
    lines.push(JSON.stringify({ kind: "turn_item", row }));
  }
  for (const row of bundle.nodes) {
    lines.push(JSON.stringify({ kind: "node", row }));
  }
  for (const row of bundle.positions) {
    lines.push(JSON.stringify({ kind: "position", row }));
  }
  const raw = Buffer.from(`${lines.join("\n")}\n`, "utf8");
  const compressed = NodeZlib.zstdCompressSync(raw);
  const sha256 = NodeCrypto.createHash("sha256").update(compressed).digest("hex");
  return {
    compressed,
    uncompressedBytes: raw.byteLength,
    sha256,
  };
}

function parseAndVerifyArchiveBytes(
  compressed: Buffer,
  expected: {
    readonly threadId: string;
    readonly sha256: string;
    readonly turnItemCount: number;
    readonly nodeCount: number;
    readonly positionCount: number;
  },
): {
  readonly turnItems: ExportedTurnItemRow[];
  readonly nodes: ExportedNodeRow[];
  readonly positions: ExportedPositionRow[];
  readonly uncompressedBytes: number;
  readonly compressedBytes: number;
} {
  const actualSha256 = NodeCrypto.createHash("sha256").update(compressed).digest("hex");
  if (actualSha256 !== expected.sha256) {
    throw new T4ColdArchiveError({
      operation: "verify",
      threadId: expected.threadId,
      reason: `sha256 mismatch (expected ${expected.sha256}, got ${actualSha256})`,
    });
  }
  let raw: Buffer;
  try {
    raw = NodeZlib.zstdDecompressSync(compressed);
  } catch (cause) {
    throw new T4ColdArchiveError({
      operation: "decompress",
      threadId: expected.threadId,
      reason: "zstd decompression failed",
      cause,
    });
  }
  const text = raw.toString("utf8");
  const lines = text.split("\n").filter((line) => line.length > 0);
  if (lines.length === 0) {
    throw new T4ColdArchiveError({
      operation: "verify",
      threadId: expected.threadId,
      reason: "archive is empty",
    });
  }
  let header: {
    readonly v?: unknown;
    readonly kind?: unknown;
    readonly threadId?: unknown;
    readonly turnItemCount?: unknown;
    readonly nodeCount?: unknown;
    readonly positionCount?: unknown;
  };
  try {
    header = JSON.parse(lines[0]!) as typeof header;
  } catch (cause) {
    throw new T4ColdArchiveError({
      operation: "verify",
      threadId: expected.threadId,
      reason: "invalid archive header JSON",
      cause,
    });
  }
  if (
    header.v !== 1 ||
    header.kind !== "meta" ||
    header.threadId !== expected.threadId ||
    header.turnItemCount !== expected.turnItemCount ||
    header.nodeCount !== expected.nodeCount ||
    header.positionCount !== expected.positionCount
  ) {
    throw new T4ColdArchiveError({
      operation: "verify",
      threadId: expected.threadId,
      reason: "archive header metadata does not match manifest",
    });
  }
  const turnItems: ExportedTurnItemRow[] = [];
  const nodes: ExportedNodeRow[] = [];
  const positions: ExportedPositionRow[] = [];
  for (let i = 1; i < lines.length; i += 1) {
    let entry: { readonly kind?: unknown; readonly row?: unknown };
    try {
      entry = JSON.parse(lines[i]!) as typeof entry;
    } catch (cause) {
      throw new T4ColdArchiveError({
        operation: "verify",
        threadId: expected.threadId,
        reason: `invalid JSONL record at line ${i + 1}`,
        cause,
      });
    }
    const row = entry.row as { readonly thread_id?: unknown } | undefined;
    if (!row || typeof row !== "object" || row.thread_id !== expected.threadId) {
      throw new T4ColdArchiveError({
        operation: "verify",
        threadId: expected.threadId,
        reason: `row at line ${i + 1} has mismatched thread_id`,
      });
    }
    if (entry.kind === "turn_item") {
      turnItems.push(row as ExportedTurnItemRow);
    } else if (entry.kind === "node") {
      nodes.push(row as ExportedNodeRow);
    } else if (entry.kind === "position") {
      positions.push(row as ExportedPositionRow);
    } else {
      throw new T4ColdArchiveError({
        operation: "verify",
        threadId: expected.threadId,
        reason: `unknown record kind at line ${i + 1}`,
      });
    }
  }
  if (
    turnItems.length !== expected.turnItemCount ||
    nodes.length !== expected.nodeCount ||
    positions.length !== expected.positionCount
  ) {
    throw new T4ColdArchiveError({
      operation: "verify",
      threadId: expected.threadId,
      reason: `row count mismatch (turnItems ${turnItems.length}/${expected.turnItemCount}, nodes ${nodes.length}/${expected.nodeCount}, positions ${positions.length}/${expected.positionCount})`,
    });
  }
  return {
    turnItems,
    nodes,
    positions,
    uncompressedBytes: raw.byteLength,
    compressedBytes: compressed.byteLength,
  };
}

function writeAndVerifyArchiveAtomically(input: {
  readonly archiveDir: string;
  readonly bundle: ExportedBundle;
}): {
  readonly archivePath: string;
  readonly sha256: string;
  readonly compressedBytes: number;
  readonly uncompressedBytes: number;
} {
  const serialized = serializeColdArchive(input.bundle);
  const month = archiveMonthFor(input.bundle.archivedAt, input.bundle.exportedAt);
  const monthDir = NodePath.join(input.archiveDir, month);
  NodeFS.mkdirSync(monthDir, { recursive: true });
  const finalPath = NodePath.join(monthDir, archiveFileNameForThread(input.bundle.threadId));
  const nonce = NodeCrypto.randomBytes(6).toString("hex");
  const tmpPath = `${finalPath}.tmp.${process.pid}.${nonce}`;
  try {
    const fd = NodeFS.openSync(tmpPath, "wx", 0o600);
    try {
      let written = 0;
      while (written < serialized.compressed.byteLength) {
        written += NodeFS.writeSync(
          fd,
          serialized.compressed,
          written,
          serialized.compressed.byteLength - written,
        );
      }
      NodeFS.fsyncSync(fd);
    } finally {
      NodeFS.closeSync(fd);
    }
    // Read back from disk and verify sha256 + decompression + exact row counts before publishing.
    const onDisk = NodeFS.readFileSync(tmpPath);
    parseAndVerifyArchiveBytes(onDisk, {
      threadId: input.bundle.threadId,
      sha256: serialized.sha256,
      turnItemCount: input.bundle.turnItems.length,
      nodeCount: input.bundle.nodes.length,
      positionCount: input.bundle.positions.length,
    });
    NodeFS.renameSync(tmpPath, finalPath);
    try {
      const dirFd = NodeFS.openSync(monthDir, "r");
      try {
        NodeFS.fsyncSync(dirFd);
      } finally {
        NodeFS.closeSync(dirFd);
      }
    } catch {
      // Directory fsync is best-effort on filesystems that reject read-only dir handles.
    }
    return {
      archivePath: finalPath,
      sha256: serialized.sha256,
      compressedBytes: serialized.compressed.byteLength,
      uncompressedBytes: serialized.uncompressedBytes,
    };
  } catch (error) {
    try {
      NodeFS.unlinkSync(tmpPath);
    } catch {
      // Ignore cleanup errors.
    }
    throw error;
  }
}

export interface ColdArchiveSweepResult {
  readonly enabled: boolean;
  readonly dryRun: boolean;
  readonly skippedReason?: string;
  readonly archivedThreads: number;
  readonly deletedTurnItems: number;
  readonly deletedNodes: number;
  readonly deletedPositions: number;
  readonly vacuumedPages: number;
}

export interface ColdArchiveRehearseInput {
  readonly days?: number | undefined;
  readonly limit?: number | undefined;
  readonly roundTripSample?: number | undefined;
  readonly archiveDir?: string | undefined;
  readonly allowSameFs?: boolean | undefined;
  readonly extraBlockedThreadIds?: ReadonlySet<string> | undefined;
}

export interface ColdArchiveRehearseResult {
  readonly days: number;
  readonly cutoffIso: string;
  readonly fsCheck: ColdArchiveFsCheck;
  readonly eligibleThreads: number;
  readonly sampledThreads: number;
  readonly turnItemCount: number;
  readonly nodeCount: number;
  readonly positionCount: number;
  readonly userInputRequestsKeptHot: number;
  readonly estimatedPayloadBytes: number;
  readonly roundTripSamples: ReadonlyArray<{
    readonly threadId: string;
    readonly turnItemCount: number;
    readonly nodeCount: number;
    readonly positionCount: number;
    readonly uncompressedBytes: number;
    readonly compressedBytes: number;
    readonly sha256: string;
    readonly verified: boolean;
  }>;
}

export interface T4ColdArchiveShape {
  /** Ensures a thread (and any cold-archived run-fork ancestors) is hydrated in `statev2.sqlite`. */
  readonly ensureHydrated: (threadId: string) => Effect.Effect<void, T4ColdArchiveError>;
  /** Runs one bounded sweep when `T4_COLD_ARCHIVE_DAYS > 0`. */
  readonly sweep: (options?: {
    readonly limit?: number;
    readonly config?: ColdArchiveConfig;
    readonly extraBlockedThreadIds?: ReadonlySet<string>;
  }) => Effect.Effect<ColdArchiveSweepResult, T4ColdArchiveError>;
  /** Dry-run rehearsal: measures candidates, reclaimable bytes, and round-trip zstd verification without mutating DBs. */
  readonly rehearse: (
    input?: ColdArchiveRehearseInput,
  ) => Effect.Effect<ColdArchiveRehearseResult, T4ColdArchiveError>;
}

export class T4ColdArchive extends Context.Service<T4ColdArchive, T4ColdArchiveShape>()(
  "t3/t4/T4ColdArchive",
) {}

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const store = yield* T4Store.T4Store;
  const configOpt = yield* Effect.serviceOption(ServerConfig.ServerConfig);
  const runWatchOpt = yield* Effect.serviceOption(T4RunWatch.T4RunWatch);
  const replyWatchOpt = yield* Effect.serviceOption(T4ReplyWatch.T4ReplyWatch);

  const dbPath = Option.isSome(configOpt) ? configOpt.value.dbPath : ":memory:";

  // O(1) hot-path guard: empty on fresh/disabled servers so normal reads incur zero SQL queries.
  let activeLoaded = false;
  const activeArchivedIds = new Set<string>();
  /** Archived fork threadId -> list of cold-archived run-fork ancestor threadIds. */
  const archivedForkAncestors = new Map<string, ReadonlyArray<string>>();
  const initLock = yield* Semaphore.make(1);
  const threadLocks = new Map<string, Semaphore.Semaphore>();

  const lockForThread = (threadId: string): Semaphore.Semaphore => {
    let lock = threadLocks.get(threadId);
    if (lock === undefined) {
      lock = Semaphore.makeUnsafe(1);
      threadLocks.set(threadId, lock);
    }
    return lock;
  };

  const buildForkAncestorIndex = Effect.fn("T4ColdArchive.buildForkAncestorIndex")(function* (
    archivedIds: ReadonlySet<string>,
  ) {
    const next = new Map<string, ReadonlyArray<string>>();
    if (archivedIds.size === 0) return next;
    const rows = yield* sql<{
      readonly thread_id: string;
      readonly source_thread_id: string | null;
    }>`
      SELECT
        thread_id,
        CASE WHEN json_valid(payload_json)
          AND json_extract(payload_json, '$.forkedFrom.type') = 'run'
          THEN json_extract(payload_json, '$.forkedFrom.threadId')
          ELSE NULL END AS source_thread_id
      FROM orchestration_v2_projection_threads
      WHERE deleted_at IS NULL
        AND json_valid(payload_json)
        AND json_extract(payload_json, '$.forkedFrom.type') = 'run'
    `.pipe(
      NodeSqliteClient.readOnly,
      Effect.mapError(
        (cause) =>
          new T4ColdArchiveError({
            operation: "hydrate",
            reason: "failed to load cold-archive fork ancestor index",
            cause,
          }),
      ),
    );
    const sourceByThread = new Map<string, string>();
    for (const row of rows) {
      if (row.source_thread_id) sourceByThread.set(row.thread_id, row.source_thread_id);
    }
    for (const threadId of sourceByThread.keys()) {
      const ancestors: string[] = [];
      const seen = new Set<string>([threadId]);
      let cur = sourceByThread.get(threadId);
      while (cur !== undefined && !seen.has(cur)) {
        seen.add(cur);
        if (archivedIds.has(cur)) ancestors.push(cur);
        cur = sourceByThread.get(cur);
      }
      if (ancestors.length > 0) next.set(threadId, ancestors);
    }
    return next;
  });

  const swapForkAncestorIndex = (next: ReadonlyMap<string, ReadonlyArray<string>>) => {
    archivedForkAncestors.clear();
    for (const [k, v] of next) archivedForkAncestors.set(k, v);
  };

  const refreshForkAncestorIndex = Effect.fn("T4ColdArchive.refreshForkAncestorIndex")(
    function* () {
      const next = yield* buildForkAncestorIndex(activeArchivedIds);
      swapForkAncestorIndex(next);
    },
  );

  const ensureInitialized = Effect.fnUntraced(function* () {
    if (activeLoaded) return;
    yield* initLock.withPermit(
      Effect.gen(function* () {
        if (activeLoaded) return;
        // Fail closed on transient SQLite errors; leave activeLoaded false so later reads retry.
        const active = yield* store.activeColdArchiveThreadIds().pipe(
          Effect.mapError(
            (cause) =>
              new T4ColdArchiveError({
                operation: "hydrate",
                reason: "failed to load cold-archive manifest index",
                cause,
              }),
          ),
        );
        const nextAncestors = yield* buildForkAncestorIndex(active);
        activeArchivedIds.clear();
        for (const id of active) activeArchivedIds.add(id);
        swapForkAncestorIndex(nextAncestors);
        activeLoaded = true;
      }),
    );
  });

  const hydrateOneThread = Effect.fn("T4ColdArchive.hydrateOneThread")(function* (
    threadId: string,
  ) {
    yield* lockForThread(threadId).withPermit(
      Effect.gen(function* () {
        const manifest = yield* store.coldArchive(threadId).pipe(
          Effect.mapError(
            (cause) =>
              new T4ColdArchiveError({
                operation: "hydrate",
                threadId,
                reason: "failed to read cold archive manifest",
                cause,
              }),
          ),
        );
        if (manifest === null || manifest.restoredAt !== null) {
          activeArchivedIds.delete(threadId);
          return;
        }
        const parsed = yield* Effect.try({
          try: () => {
            const compressed = NodeFS.readFileSync(manifest.archivePath);
            return parseAndVerifyArchiveBytes(compressed, {
              threadId,
              sha256: manifest.sha256,
              turnItemCount: manifest.turnItemCount,
              nodeCount: manifest.nodeCount,
              positionCount: manifest.positionCount,
            });
          },
          catch: (cause) =>
            isT4ColdArchiveError(cause)
              ? cause
              : new T4ColdArchiveError({
                  operation: "hydrate",
                  threadId,
                  reason: "failed to read archive file",
                  cause,
                }),
        });

        // Re-insert transactionally with INSERT OR IGNORE so turn-item count/bucket triggers
        // restore exact counts without ever double-counting surviving rows.
        yield* sql
          .withTransaction(
            Effect.gen(function* () {
              for (const row of parsed.nodes) {
                yield* sql`
                  INSERT OR IGNORE INTO orchestration_v2_projection_nodes (
                    node_id, thread_id, run_id, parent_node_id, root_node_id,
                    kind, status, provider_thread_id, provider_turn_id,
                    runtime_request_id, checkpoint_scope_id, started_at, completed_at, payload_json
                  ) VALUES (
                    ${row.node_id}, ${row.thread_id}, ${row.run_id}, ${row.parent_node_id},
                    ${row.root_node_id}, ${row.kind}, ${row.status}, ${row.provider_thread_id},
                    ${row.provider_turn_id}, ${row.runtime_request_id}, ${row.checkpoint_scope_id},
                    ${row.started_at}, ${row.completed_at}, ${row.payload_json}
                  )
                `;
              }
              for (const row of parsed.turnItems) {
                yield* sql`
                  INSERT OR IGNORE INTO orchestration_v2_projection_turn_items (
                    turn_item_id, thread_id, run_id, node_id, provider_thread_id,
                    provider_turn_id, parent_item_id, ordinal, type, status,
                    updated_at, payload_json, inline_work_output
                  ) VALUES (
                    ${row.turn_item_id}, ${row.thread_id}, ${row.run_id}, ${row.node_id},
                    ${row.provider_thread_id}, ${row.provider_turn_id}, ${row.parent_item_id},
                    ${row.ordinal}, ${row.type}, ${row.status},
                    ${row.updated_at}, ${row.payload_json}, ${row.inline_work_output ?? 0}
                  )
                `;
              }
              for (const row of parsed.positions) {
                yield* sql`
                  INSERT OR IGNORE INTO orchestration_v2_turn_item_positions (
                    thread_id, turn_item_id, ordinal
                  ) VALUES (
                    ${row.thread_id}, ${row.turn_item_id}, ${row.ordinal}
                  )
                `;
              }
            }),
          )
          .pipe(
            Effect.mapError(
              (cause) =>
                new T4ColdArchiveError({
                  operation: "hydrate",
                  threadId,
                  reason: "failed to re-insert rows into statev2.sqlite",
                  cause,
                }),
            ),
          );

        const nowIso = DateTime.formatIso(DateTime.makeUnsafe(yield* Clock.currentTimeMillis));
        yield* store.markColdArchiveRestored(threadId, nowIso).pipe(
          Effect.mapError(
            (cause) =>
              new T4ColdArchiveError({
                operation: "hydrate",
                threadId,
                reason: "failed to mark cold archive restored in t4.sqlite",
                cause,
              }),
          ),
        );
        activeArchivedIds.delete(threadId);
        yield* refreshForkAncestorIndex();
        yield* Effect.logInfo("t4: hydrated cold-archived thread", {
          threadId: shortId(threadId),
          turnItems: parsed.turnItems.length,
          nodes: parsed.nodes.length,
          positions: parsed.positions.length,
        });
      }),
    );
  });

  const ensureHydrated: T4ColdArchiveShape["ensureHydrated"] = Effect.fn(
    "T4ColdArchive.ensureHydrated",
  )(function* (threadId: string) {
    yield* ensureInitialized();
    const ancestors = archivedForkAncestors.get(threadId);
    const needsSelf = activeArchivedIds.has(threadId);
    if (!needsSelf && ancestors === undefined) return;
    if (ancestors !== undefined) {
      for (const ancestorId of ancestors) {
        if (activeArchivedIds.has(ancestorId)) {
          yield* hydrateOneThread(ancestorId);
        }
      }
    }
    if (activeArchivedIds.has(threadId)) {
      yield* hydrateOneThread(threadId);
    }
  });

  const findEligibleCandidates = Effect.fn("T4ColdArchive.findEligibleCandidates")(function* (
    cutoffIso: string,
    extraBlockedThreadIds?: ReadonlySet<string>,
  ) {
    // Fail-closed SQL eligibility against statev2.sqlite, reusing ProjectionMaintenance's
    // recursive run-fork + pending merge_back reachability CTE for all unarchived threads.
    const sqlCandidates = yield* sql<{
      readonly thread_id: string;
      readonly archived_at: string;
    }>`
      WITH RECURSIVE shown(thread_id) AS (
        SELECT CASE WHEN json_valid(payload_json)
          THEN json_extract(payload_json, '$.forkedFrom.threadId') END
        FROM orchestration_v2_projection_threads
        WHERE deleted_at IS NULL
          AND archived_at IS NULL
          AND (CASE WHEN json_valid(payload_json)
            THEN json_extract(payload_json, '$.forkedFrom.type') END) = 'run'
        UNION
        SELECT transfer.source_thread_id
        FROM orchestration_v2_projection_context_transfers AS transfer
        JOIN orchestration_v2_projection_threads AS target
          ON target.thread_id = transfer.target_thread_id
        WHERE transfer.type = 'merge_back'
          AND transfer.status = 'pending'
          AND target.deleted_at IS NULL
          AND target.archived_at IS NULL
        UNION
        SELECT json_extract(fork.payload_json, '$.forkedFrom.threadId')
        FROM shown
        JOIN orchestration_v2_projection_threads AS fork ON fork.thread_id = shown.thread_id
        WHERE json_valid(fork.payload_json)
          AND json_extract(fork.payload_json, '$.forkedFrom.type') = 'run'
      )
      SELECT t.thread_id, t.archived_at
      FROM orchestration_v2_projection_threads AS t
      WHERE t.archived_at IS NOT NULL
        AND t.deleted_at IS NULL
        AND json_valid(t.payload_json)
        AND json_extract(t.payload_json, '$.settledAt') IS NOT NULL
        AND COALESCE(json_extract(t.payload_json, '$.settledOverride'), 'settled') = 'settled'
        AND julianday(t.archived_at) <= julianday(${cutoffIso})
        AND julianday(t.updated_at) <= julianday(${cutoffIso})
        AND julianday(json_extract(t.payload_json, '$.settledAt')) <= julianday(${cutoffIso})
        AND t.thread_id NOT IN (SELECT thread_id FROM shown WHERE thread_id IS NOT NULL)
        AND NOT EXISTS (
          SELECT 1 FROM orchestration_v2_projection_runs AS r
          WHERE r.thread_id = t.thread_id
            AND r.status NOT IN ('completed', 'failed', 'cancelled', 'interrupted', 'rolled_back')
        )
        AND NOT EXISTS (
          SELECT 1 FROM orchestration_v2_projection_runtime_requests AS req
          WHERE req.thread_id = t.thread_id
            AND (req.status = 'pending' OR req.resolved_at IS NULL)
        )
        AND NOT EXISTS (
          SELECT 1 FROM orchestration_v2_projection_provider_threads AS pt
          WHERE pt.thread_id = t.thread_id
            AND (
              pt.status NOT IN ('idle', 'closed', 'stopped')
              OR COALESCE(json_array_length(pt.payload_json, '$.pendingBackgroundTasks'), 0) > 0
            )
        )
        AND NOT EXISTS (
          SELECT 1 FROM orchestration_v2_effect_outbox AS effect
          WHERE effect.thread_id = t.thread_id
            AND effect.status IN ('pending', 'running')
        )
        AND NOT EXISTS (
          SELECT 1 FROM scheduled_tasks AS st
          WHERE (
            st.thread_id = t.thread_id
            AND st.enabled = 1
            AND (
              st.next_run_at IS NOT NULL
              OR st.last_run_status = 'running'
              OR COALESCE(st.last_run_queued, 0) != 0
            )
          )
          OR st.pending_outcome_thread_id = t.thread_id
        )
        AND (
          EXISTS (
            SELECT 1 FROM orchestration_v2_projection_turn_items AS ti
            WHERE ti.thread_id = t.thread_id AND ti.type <> 'user_input_request'
          )
          OR EXISTS (
            SELECT 1 FROM orchestration_v2_projection_nodes AS n
            WHERE n.thread_id = t.thread_id
          )
          OR EXISTS (
            SELECT 1 FROM orchestration_v2_turn_item_positions AS pos
            WHERE pos.thread_id = t.thread_id
              AND NOT EXISTS (
                SELECT 1 FROM orchestration_v2_projection_turn_items AS hot
                WHERE hot.thread_id = pos.thread_id
                  AND hot.turn_item_id = pos.turn_item_id
                  AND hot.type = 'user_input_request'
              )
          )
        )
      ORDER BY t.archived_at ASC, t.thread_id ASC
    `.pipe(
      NodeSqliteClient.readOnly,
      Effect.mapError(
        (cause) =>
          new T4ColdArchiveError({
            operation: "select",
            reason: "failed to query eligible cold-archive threads",
            cause,
          }),
      ),
    );
    if (sqlCandidates.length === 0) return [];

    // Filter out anything held by t4.sqlite (active/recently-restored cold archive, keep_open,
    // roles, release managers, open handoffs, release waiters, unfired wakes, or live watches).
    const [
      alreadyArchived,
      recentlyRestored,
      keepOpen,
      releaseManagers,
      roles,
      openHandoffs,
      releaseWaiters,
      wakes,
      runWatches,
      replyWatches,
    ] = yield* Effect.all([
      store.activeColdArchiveThreadIds(),
      store.recentlyRestoredColdArchiveThreadIds(cutoffIso),
      store.keepOpen(),
      store.releaseManagers(),
      store.roles(),
      store.openHandoffs(),
      store.releaseWaiters({}),
      store.wakes(),
      Option.isSome(runWatchOpt)
        ? runWatchOpt.value.watches.pipe(Effect.orElseSucceed(() => []))
        : Effect.succeed([] as ReadonlyArray<{ readonly threadId: string }>),
      Option.isSome(replyWatchOpt)
        ? replyWatchOpt.value.watches.pipe(Effect.orElseSucceed(() => []))
        : Effect.succeed([] as ReadonlyArray<{ readonly threadId: string }>),
    ]).pipe(
      Effect.mapError(
        (cause) =>
          new T4ColdArchiveError({
            operation: "select",
            reason: "failed to read t4.sqlite holds",
            cause,
          }),
      ),
    );

    const blocked = new Set<string>(alreadyArchived);
    for (const id of recentlyRestored) blocked.add(id);
    if (extraBlockedThreadIds !== undefined) {
      for (const id of extraBlockedThreadIds) blocked.add(id);
    }
    for (const id of keepOpen.keys()) blocked.add(id);
    for (const id of releaseManagers.values()) blocked.add(id);
    for (const role of roles) {
      if (role.enabled && role.threadId !== null) blocked.add(role.threadId);
    }
    for (const h of openHandoffs) {
      blocked.add(h.fromThreadId);
      blocked.add(h.toThreadId);
    }
    for (const waiter of releaseWaiters) blocked.add(waiter.threadId);
    for (const wake of wakes) {
      if (wake.fired === 0) blocked.add(wake.threadId);
    }
    for (const rw of runWatches) blocked.add(rw.threadId);
    for (const rw of replyWatches) blocked.add(rw.threadId);

    return sqlCandidates.filter((row) => !blocked.has(row.thread_id));
  });

  const readExportBundle = Effect.fn("T4ColdArchive.readExportBundle")(function* (
    threadId: string,
    archivedAt: string,
    exportedAt: string,
  ) {
    return yield* sql
      .withTransaction(
        Effect.gen(function* () {
          const threadRows = yield* sql<{
            readonly archived_at: string | null;
            readonly deleted_at: string | null;
            readonly updated_at: string;
          }>`
            SELECT archived_at, deleted_at, updated_at
            FROM orchestration_v2_projection_threads
            WHERE thread_id = ${threadId}
            LIMIT 1
          `;
          const threadState = threadRows[0];
          if (
            threadState === undefined ||
            threadState.archived_at === null ||
            threadState.deleted_at !== null
          ) {
            return null;
          }
          const turnItems = yield* sql<ExportedTurnItemRow>`
            SELECT
              turn_item_id, thread_id, run_id, node_id, provider_thread_id,
              provider_turn_id, parent_item_id, ordinal, type, status,
              updated_at, payload_json, inline_work_output
            FROM orchestration_v2_projection_turn_items
            WHERE thread_id = ${threadId}
              AND type <> 'user_input_request'
            ORDER BY ordinal ASC, turn_item_id ASC
          `;
          const nodes = yield* sql<ExportedNodeRow>`
            SELECT
              node_id, thread_id, run_id, parent_node_id, root_node_id,
              kind, status, provider_thread_id, provider_turn_id,
              runtime_request_id, checkpoint_scope_id, started_at, completed_at, payload_json
            FROM orchestration_v2_projection_nodes
            WHERE thread_id = ${threadId}
            ORDER BY node_id ASC
          `;
          const positions = yield* sql<ExportedPositionRow>`
            SELECT pos.thread_id, pos.turn_item_id, pos.ordinal
            FROM orchestration_v2_turn_item_positions AS pos
            WHERE pos.thread_id = ${threadId}
              AND NOT EXISTS (
                SELECT 1 FROM orchestration_v2_projection_turn_items AS hot
                WHERE hot.thread_id = pos.thread_id
                  AND hot.turn_item_id = pos.turn_item_id
                  AND hot.type = 'user_input_request'
              )
            ORDER BY pos.ordinal ASC, pos.turn_item_id ASC
          `;
          return {
            expectedUpdatedAt: threadState.updated_at,
            bundle: {
              threadId,
              archivedAt,
              exportedAt,
              turnItems,
              nodes,
              positions,
            } satisfies ExportedBundle,
          };
        }),
      )
      .pipe(
        NodeSqliteClient.readOnly,
        Effect.mapError(
          (cause) =>
            new T4ColdArchiveError({
              operation: "export",
              threadId,
              reason: "failed to read thread rows from statev2.sqlite",
              cause,
            }),
        ),
      );
  });

  const archiveOneThread = Effect.fn("T4ColdArchive.archiveOneThread")(function* (
    threadId: string,
    archivedAt: string,
    archiveDir: string,
    nowIso: string,
  ) {
    return yield* lockForThread(threadId).withPermit(
      Effect.gen(function* () {
        yield* ensureInitialized();
        if (activeArchivedIds.has(threadId)) {
          return { deletedTurnItems: 0, deletedNodes: 0, deletedPositions: 0, archived: false };
        }
        // Snapshot thread state and exported rows together in one readOnly transaction.
        const exported = yield* readExportBundle(threadId, archivedAt, nowIso);
        if (exported === null) {
          return { deletedTurnItems: 0, deletedNodes: 0, deletedPositions: 0, archived: false };
        }
        const { bundle, expectedUpdatedAt } = exported;
        if (
          bundle.turnItems.length === 0 &&
          bundle.nodes.length === 0 &&
          bundle.positions.length === 0
        ) {
          return { deletedTurnItems: 0, deletedNodes: 0, deletedPositions: 0, archived: false };
        }

        // 1. Atomic temp write -> fsync -> read back & verify sha256 + row counts -> rename.
        const written = yield* Effect.try({
          try: () => writeAndVerifyArchiveAtomically({ archiveDir, bundle }),
          catch: (cause) =>
            isT4ColdArchiveError(cause)
              ? cause
              : new T4ColdArchiveError({
                  operation: "write",
                  threadId,
                  reason: "failed to write and verify archive file",
                  cause,
                }),
        });

        // 2. Record manifest in t4.sqlite and arm in-memory hydrator BEFORE deleting any rows.
        yield* store
          .recordColdArchive({
            threadId,
            archivePath: written.archivePath,
            sha256: written.sha256,
            turnItemCount: bundle.turnItems.length,
            nodeCount: bundle.nodes.length,
            positionCount: bundle.positions.length,
            archivedAt: nowIso,
          })
          .pipe(
            Effect.mapError(
              (cause) =>
                new T4ColdArchiveError({
                  operation: "manifest",
                  threadId,
                  reason: "failed to record manifest in t4.sqlite",
                  cause,
                }),
            ),
          );
        activeArchivedIds.add(threadId);
        yield* refreshForkAncestorIndex();

        // 3. Delete ONLY exact exported rows (matching PK + content) in 50-row yielding batches
        // while verifying the thread stayed archived and untouched, so concurrent writes survive.
        const stillUnchanged = sql`EXISTS (
          SELECT 1 FROM orchestration_v2_projection_threads
          WHERE thread_id = ${threadId}
            AND archived_at IS NOT NULL
            AND deleted_at IS NULL
            AND updated_at = ${expectedUpdatedAt}
        )`;
        const deleteChunks = Effect.fnUntraced(function* <Row>(
          rows: readonly Row[],
          deleteOne: (row: Row) => Effect.Effect<ReadonlyArray<unknown>, SqlError.SqlError>,
        ) {
          let total = 0;
          for (let i = 0; i < rows.length; i += PURGE_BATCH_SIZE) {
            const slice = rows.slice(i, i + PURGE_BATCH_SIZE);
            const batchDeleted = yield* sql
              .withTransaction(
                Effect.gen(function* () {
                  let count = 0;
                  for (const row of slice) {
                    const res = yield* deleteOne(row);
                    count += res.length;
                  }
                  return count;
                }),
              )
              .pipe(
                Effect.mapError(
                  (cause) =>
                    new T4ColdArchiveError({
                      operation: "delete",
                      threadId,
                      reason: "failed deleting cold-archived rows",
                      cause,
                    }),
                ),
              );
            total += batchDeleted;
            yield* Effect.yieldNow;
          }
          return total;
        });

        const deletedPositions = yield* deleteChunks(
          bundle.positions,
          (pos) => sql`
            DELETE FROM orchestration_v2_turn_item_positions
            WHERE thread_id = ${pos.thread_id}
              AND turn_item_id = ${pos.turn_item_id}
              AND ordinal = ${pos.ordinal}
              AND ${stillUnchanged}
            RETURNING 1 AS deleted
          `,
        );
        const deletedTurnItems = yield* deleteChunks(
          bundle.turnItems,
          (item) => sql`
            DELETE FROM orchestration_v2_projection_turn_items
            WHERE thread_id = ${item.thread_id}
              AND turn_item_id = ${item.turn_item_id}
              AND type <> 'user_input_request'
              AND updated_at = ${item.updated_at}
              AND payload_json = ${item.payload_json}
              AND ${stillUnchanged}
            RETURNING 1 AS deleted
          `,
        );
        const deletedNodes = yield* deleteChunks(
          bundle.nodes,
          (node) => sql`
            DELETE FROM orchestration_v2_projection_nodes
            WHERE thread_id = ${node.thread_id}
              AND node_id = ${node.node_id}
              AND payload_json = ${node.payload_json}
              AND ${stillUnchanged}
            RETURNING 1 AS deleted
          `,
        );

        return {
          deletedTurnItems,
          deletedNodes,
          deletedPositions,
          archived: true,
        };
      }),
    );
  });

  const rehearse: T4ColdArchiveShape["rehearse"] = Effect.fn("T4ColdArchive.rehearse")(function* (
    input?: ColdArchiveRehearseInput,
  ) {
    const cfg = resolveColdArchiveConfig();
    const days = input?.days ?? (cfg.days > 0 ? cfg.days : 30);
    const limit = input?.limit ?? 100;
    const roundTripSample = input?.roundTripSample ?? 1;
    const archiveDir = input?.archiveDir ?? cfg.archiveDir;
    const allowSameFs = input?.allowSameFs ?? cfg.allowSameFs;
    const nowMs = yield* Clock.currentTimeMillis;
    const nowIso = DateTime.formatIso(DateTime.makeUnsafe(nowMs));
    const cutoffIso = DateTime.formatIso(DateTime.makeUnsafe(nowMs - days * DAY_MS));
    const fsCheck = checkArchiveDestination(archiveDir, dbPath, allowSameFs);

    const eligible = yield* findEligibleCandidates(cutoffIso, input?.extraBlockedThreadIds);
    const sample = eligible.slice(0, limit);
    let turnItemCount = 0;
    let nodeCount = 0;
    let positionCount = 0;
    let userInputRequestsKeptHot = 0;
    let estimatedPayloadBytes = 0;

    for (const candidate of sample) {
      const stats = yield* sql<{
        readonly turn_items: number;
        readonly hot_user_inputs: number;
        readonly turn_item_bytes: number;
        readonly nodes: number;
        readonly node_bytes: number;
        readonly positions: number;
      }>`
        SELECT
          (SELECT COUNT(*) FROM orchestration_v2_projection_turn_items
            WHERE thread_id = ${candidate.thread_id} AND type <> 'user_input_request') AS turn_items,
          (SELECT COUNT(*) FROM orchestration_v2_projection_turn_items
            WHERE thread_id = ${candidate.thread_id} AND type = 'user_input_request') AS hot_user_inputs,
          COALESCE((SELECT SUM(LENGTH(CAST(payload_json AS BLOB))) FROM orchestration_v2_projection_turn_items
            WHERE thread_id = ${candidate.thread_id} AND type <> 'user_input_request'), 0) AS turn_item_bytes,
          (SELECT COUNT(*) FROM orchestration_v2_projection_nodes
            WHERE thread_id = ${candidate.thread_id}) AS nodes,
          COALESCE((SELECT SUM(LENGTH(CAST(payload_json AS BLOB))) FROM orchestration_v2_projection_nodes
            WHERE thread_id = ${candidate.thread_id}), 0) AS node_bytes,
          (SELECT COUNT(*) FROM orchestration_v2_turn_item_positions AS pos
            WHERE pos.thread_id = ${candidate.thread_id}
              AND NOT EXISTS (
                SELECT 1 FROM orchestration_v2_projection_turn_items AS hot
                WHERE hot.thread_id = pos.thread_id
                  AND hot.turn_item_id = pos.turn_item_id
                  AND hot.type = 'user_input_request'
              )) AS positions
      `.pipe(
        NodeSqliteClient.readOnly,
        Effect.mapError(
          (cause) =>
            new T4ColdArchiveError({
              operation: "rehearse",
              threadId: candidate.thread_id,
              reason: "failed to measure candidate rows",
              cause,
            }),
        ),
      );
      const row = stats[0];
      if (row !== undefined) {
        turnItemCount += row.turn_items;
        userInputRequestsKeptHot += row.hot_user_inputs;
        nodeCount += row.nodes;
        positionCount += row.positions;
        estimatedPayloadBytes += row.turn_item_bytes + row.node_bytes;
      }
    }

    const roundTripSamples: Array<ColdArchiveRehearseResult["roundTripSamples"][number]> = [];
    for (const candidate of sample.slice(0, roundTripSample)) {
      const exported = yield* readExportBundle(candidate.thread_id, candidate.archived_at, nowIso);
      if (exported === null) continue;
      const { bundle } = exported;
      const verified = yield* Effect.try({
        try: () => {
          const serialized = serializeColdArchive(bundle);
          const restored = parseAndVerifyArchiveBytes(serialized.compressed, {
            threadId: bundle.threadId,
            sha256: serialized.sha256,
            turnItemCount: bundle.turnItems.length,
            nodeCount: bundle.nodes.length,
            positionCount: bundle.positions.length,
          });
          return {
            threadId: bundle.threadId,
            turnItemCount: restored.turnItems.length,
            nodeCount: restored.nodes.length,
            positionCount: restored.positions.length,
            uncompressedBytes: restored.uncompressedBytes,
            compressedBytes: restored.compressedBytes,
            sha256: serialized.sha256,
            verified: true,
          };
        },
        catch: (cause) =>
          isT4ColdArchiveError(cause)
            ? cause
            : new T4ColdArchiveError({
                operation: "rehearse",
                threadId: candidate.thread_id,
                reason: "round-trip verification failed",
                cause,
              }),
      });
      roundTripSamples.push(verified);
    }

    return {
      days,
      cutoffIso,
      fsCheck,
      eligibleThreads: eligible.length,
      sampledThreads: sample.length,
      turnItemCount,
      nodeCount,
      positionCount,
      userInputRequestsKeptHot,
      estimatedPayloadBytes,
      roundTripSamples,
    };
  });

  const sweep: T4ColdArchiveShape["sweep"] = Effect.fn("T4ColdArchive.sweep")(function* (options) {
    const cfg = options?.config ?? resolveColdArchiveConfig();
    if (cfg.days <= 0) {
      return {
        enabled: false,
        dryRun: cfg.dryRun,
        skippedReason: "disabled (T4_COLD_ARCHIVE_DAYS=0)",
        archivedThreads: 0,
        deletedTurnItems: 0,
        deletedNodes: 0,
        deletedPositions: 0,
        vacuumedPages: 0,
      };
    }

    if (cfg.dryRun) {
      const report = yield* rehearse({
        days: cfg.days,
        limit: options?.limit ?? DEFAULT_SWEEP_LIMIT,
        archiveDir: cfg.archiveDir,
        allowSameFs: cfg.allowSameFs,
        ...(options?.extraBlockedThreadIds === undefined
          ? {}
          : { extraBlockedThreadIds: options.extraBlockedThreadIds }),
      });
      yield* Effect.logInfo("t4: cold-archive dry-run rehearsal", {
        days: report.days,
        eligibleThreads: report.eligibleThreads,
        sampledThreads: report.sampledThreads,
        turnItemCount: report.turnItemCount,
        nodeCount: report.nodeCount,
        positionCount: report.positionCount,
        estimatedPayloadBytes: report.estimatedPayloadBytes,
        fsOk: report.fsCheck.ok,
      });
      return {
        enabled: true,
        dryRun: true,
        archivedThreads: 0,
        deletedTurnItems: 0,
        deletedNodes: 0,
        deletedPositions: 0,
        vacuumedPages: 0,
      };
    }

    const fsCheck = checkArchiveDestination(cfg.archiveDir, dbPath, cfg.allowSameFs);
    if (!fsCheck.ok) {
      yield* Effect.logWarning("t4: cold-archive skipped (fail-closed)", {
        dir: cfg.archiveDir,
        reason: fsCheck.reason,
      });
      return {
        enabled: true,
        dryRun: false,
        skippedReason: fsCheck.reason ?? "archive destination check failed",
        archivedThreads: 0,
        deletedTurnItems: 0,
        deletedNodes: 0,
        deletedPositions: 0,
        vacuumedPages: 0,
      };
    }

    const nowMs = yield* Clock.currentTimeMillis;
    const nowIso = DateTime.formatIso(DateTime.makeUnsafe(nowMs));
    const cutoffIso = DateTime.formatIso(DateTime.makeUnsafe(nowMs - cfg.days * DAY_MS));
    const candidates = (yield* findEligibleCandidates(
      cutoffIso,
      options?.extraBlockedThreadIds,
    )).slice(0, options?.limit ?? DEFAULT_SWEEP_LIMIT);
    if (candidates.length === 0) {
      return {
        enabled: true,
        dryRun: false,
        archivedThreads: 0,
        deletedTurnItems: 0,
        deletedNodes: 0,
        deletedPositions: 0,
        vacuumedPages: 0,
      };
    }

    let archivedThreads = 0;
    let deletedTurnItems = 0;
    let deletedNodes = 0;
    let deletedPositions = 0;
    for (const candidate of candidates) {
      const outcome = yield* archiveOneThread(
        candidate.thread_id,
        candidate.archived_at,
        cfg.archiveDir,
        nowIso,
      ).pipe(
        Effect.catch((error) =>
          Effect.logWarning("t4: cold-archive failed for thread", {
            threadId: shortId(candidate.thread_id),
            error: error.message,
          }).pipe(
            Effect.as({
              archived: false,
              deletedTurnItems: 0,
              deletedNodes: 0,
              deletedPositions: 0,
            }),
          ),
        ),
      );
      if (outcome.archived) archivedThreads += 1;
      deletedTurnItems += outcome.deletedTurnItems;
      deletedNodes += outcome.deletedNodes;
      deletedPositions += outcome.deletedPositions;
    }

    let vacuumedPages = 0;
    if (deletedTurnItems + deletedNodes + deletedPositions > 0) {
      const mode = yield* sql<{ readonly auto_vacuum: number }>`PRAGMA auto_vacuum`.pipe(
        Effect.orElseSucceed(() => []),
      );
      if (mode[0]?.auto_vacuum === 2) {
        // Literal page count: SQLite PRAGMA rejects bound parameters and NodeSqliteClient
        // detects `PRAGMA incremental_vacuum(N)` literally to drain all returned rows.
        const freed = yield* sql`PRAGMA incremental_vacuum(4096)`.pipe(
          Effect.orElseSucceed(() => []),
        );
        vacuumedPages = freed.length;
      }
      yield* Effect.logInfo("t4: cold-archived threads", {
        archivedThreads,
        deletedTurnItems,
        deletedNodes,
        deletedPositions,
        vacuumedPages,
      });
    }

    return {
      enabled: true,
      dryRun: false,
      archivedThreads,
      deletedTurnItems,
      deletedNodes,
      deletedPositions,
      vacuumedPages,
    };
  });

  return T4ColdArchive.of({ ensureHydrated, sweep, rehearse });
});

export const layer = Layer.effect(T4ColdArchive, make);
