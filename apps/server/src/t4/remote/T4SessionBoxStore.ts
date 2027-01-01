// oxlint-disable effecttsgo/node-builtin-import -- path rules for box worktrees.
/**
 * t4 fork (AI-770): Persistence for `t4_session_boxes` and `t4_preview_ports` in `t4.sqlite`
 * (Migration0013), plus atomic mirroring of active boxes into
 * `~/.cache/t4-devbox/session-boxes.active` (NEVER touching `active`).
 */
import * as NodePath from "node:path";

import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Semaphore from "effect/Semaphore";
import * as SqlClient from "effect/sql/SqlClient";
import type * as SqlError from "effect/sql/SqlError";

import { loadSessionBoxConfig, type SessionBoxPricingMode } from "./sessionBoxConfig.ts";
import { writeFileAtomically } from "./sessionBoxFileWrites.ts";

export type SessionBoxState =
  | "provisioning"
  | "running"
  | "stopped"
  | "hibernated"
  | "terminated"
  | "error";

export interface T4SessionBoxRow {
  readonly boxId: string;
  readonly threadId: string;
  readonly projectId: string;
  readonly worktreePath: string;
  readonly branch: string | null;
  readonly instanceId: string | null;
  readonly privateIp: string | null;
  readonly directEndpoint: string | null;
  readonly az: string | null;
  readonly instanceType: string | null;
  readonly pricingMode: SessionBoxPricingMode;
  readonly state: SessionBoxState;
  readonly lastActiveAt: string;
  readonly stoppedAt: string | null;
  readonly hibernatedAt: string | null;
  readonly terminatedAt: string | null;
  readonly snapshotPath: string | null;
  readonly snapshotSha256: string | null;
  readonly snapshotCreatedAt: string | null;
  readonly cachedGitStatusJson: string | null;
  readonly preferredPortLo: number | null;
  readonly sessionMetadataJson?: string | null;
  readonly attachedThreadsJson?: string | null;
  readonly error: string | null;
  readonly createdAt: string;
  readonly updatedAt: string;
}

export interface T4SessionBoxPatch {
  readonly threadId?: string;
  readonly projectId?: string;
  readonly worktreePath?: string;
  readonly branch?: string | null;
  readonly instanceId?: string | null;
  readonly privateIp?: string | null;
  readonly directEndpoint?: string | null;
  readonly az?: string | null;
  readonly instanceType?: string | null;
  readonly pricingMode?: SessionBoxPricingMode;
  readonly state?: SessionBoxState;
  readonly lastActiveAt?: string;
  readonly stoppedAt?: string | null;
  readonly hibernatedAt?: string | null;
  readonly terminatedAt?: string | null;
  readonly snapshotPath?: string | null;
  readonly snapshotSha256?: string | null;
  readonly snapshotCreatedAt?: string | null;
  readonly cachedGitStatusJson?: string | null;
  readonly preferredPortLo?: number | null;
  readonly sessionMetadataJson?: string | null;
  readonly attachedThreadsJson?: string | null;
  readonly error?: string | null;
  readonly updatedAt: string;
}

export interface T4PreviewPortRow {
  readonly portLo: number;
  readonly portHi: number;
  readonly boxId: string;
  readonly threadId: string;
  readonly privateIp: string;
  readonly leasedAt: string;
}

interface RawSessionBoxRow {
  readonly box_id: string;
  readonly thread_id: string;
  readonly project_id: string;
  readonly worktree_path: string;
  readonly branch: string | null;
  readonly instance_id: string | null;
  readonly private_ip: string | null;
  readonly direct_endpoint: string | null;
  readonly az: string | null;
  readonly instance_type: string | null;
  readonly pricing_mode: string;
  readonly state: string;
  readonly last_active_at: string;
  readonly stopped_at: string | null;
  readonly hibernated_at: string | null;
  readonly terminated_at: string | null;
  readonly snapshot_path: string | null;
  readonly snapshot_sha256: string | null;
  readonly snapshot_created_at: string | null;
  readonly cached_git_status_json: string | null;
  readonly preferred_port_lo: number | null;
  readonly session_metadata_json: string | null;
  readonly attached_threads_json: string | null;
  readonly error: string | null;
  readonly created_at: string;
  readonly updated_at: string;
}

interface RawPreviewPortRow {
  readonly port_lo: number;
  readonly port_hi: number;
  readonly box_id: string;
  readonly thread_id: string;
  readonly private_ip: string;
  readonly leased_at: string;
}

const VALID_STATES: ReadonlySet<string> = new Set([
  "provisioning",
  "running",
  "stopped",
  "hibernated",
  "terminated",
  "error",
]);

function normalizePath(p: string): string {
  const resolved = NodePath.resolve(p);
  return resolved.length > 1 && resolved.endsWith(NodePath.sep) ? resolved.slice(0, -1) : resolved;
}

function mapBoxRow(row: RawSessionBoxRow): T4SessionBoxRow {
  return {
    boxId: row.box_id,
    threadId: row.thread_id,
    projectId: row.project_id,
    worktreePath: row.worktree_path,
    branch: row.branch,
    instanceId: row.instance_id,
    privateIp: row.private_ip,
    directEndpoint: row.direct_endpoint,
    az: row.az,
    instanceType: row.instance_type,
    pricingMode: row.pricing_mode === "on-demand" ? "on-demand" : "spot-first",
    state: VALID_STATES.has(row.state) ? (row.state as SessionBoxState) : "error",
    lastActiveAt: row.last_active_at,
    stoppedAt: row.stopped_at,
    hibernatedAt: row.hibernated_at,
    terminatedAt: row.terminated_at,
    snapshotPath: row.snapshot_path,
    snapshotSha256: row.snapshot_sha256,
    snapshotCreatedAt: row.snapshot_created_at,
    cachedGitStatusJson: row.cached_git_status_json,
    preferredPortLo: row.preferred_port_lo,
    sessionMetadataJson: row.session_metadata_json ?? null,
    attachedThreadsJson: row.attached_threads_json ?? null,
    error: row.error,
    createdAt: row.created_at,
    updatedAt: row.updated_at,
  };
}

function mapPreviewPortRow(row: RawPreviewPortRow): T4PreviewPortRow {
  return {
    portLo: row.port_lo,
    portHi: row.port_hi,
    boxId: row.box_id,
    threadId: row.thread_id,
    privateIp: row.private_ip,
    leasedAt: row.leased_at,
  };
}

function attachedThreadsContains(raw: string | null, threadId: string): boolean {
  if (!raw) return false;
  try {
    const parsed = JSON.parse(raw) as unknown;
    return Array.isArray(parsed) && parsed.some((entry) => entry === threadId);
  } catch {
    return false;
  }
}

/**
 * Formats active Session Box index rows (`<worktreePath>\t<boxId>\t<state>\n`).
 * Only non-terminated boxes appear in `session-boxes.active`.
 */
function formatSessionBoxesActiveIndex(boxes: ReadonlyArray<T4SessionBoxRow>): string {
  const active = boxes
    .filter((box) => box.state !== "terminated")
    .toSorted(
      (a, b) => a.worktreePath.localeCompare(b.worktreePath) || a.boxId.localeCompare(b.boxId),
    );
  if (active.length === 0) return "";
  return `${active.map((box) => `${box.worktreePath}\t${box.boxId}\t${box.state}`).join("\n")}\n`;
}

export class T4SessionBoxStore extends Context.Service<
  T4SessionBoxStore,
  {
    readonly getByBoxId: (
      boxId: string,
    ) => Effect.Effect<T4SessionBoxRow | null, SqlError.SqlError>;
    readonly getByThreadId: (
      threadId: string,
    ) => Effect.Effect<T4SessionBoxRow | null, SqlError.SqlError>;
    readonly findByAttachedThread: (
      threadId: string,
    ) => Effect.Effect<T4SessionBoxRow | null, SqlError.SqlError>;
    readonly getByWorktreePath: (
      worktreePath: string,
    ) => Effect.Effect<T4SessionBoxRow | null, SqlError.SqlError>;
    /** Finds the non-terminated box whose `worktreePath` equals or is an ancestor of `targetPath`. */
    readonly findOwningBoxByPath: (
      targetPath: string,
    ) => Effect.Effect<T4SessionBoxRow | null, SqlError.SqlError>;
    readonly listAll: (options?: {
      readonly includeTerminated?: boolean;
    }) => Effect.Effect<ReadonlyArray<T4SessionBoxRow>, SqlError.SqlError>;
    readonly listByState: (
      states: ReadonlyArray<SessionBoxState>,
    ) => Effect.Effect<ReadonlyArray<T4SessionBoxRow>, SqlError.SqlError>;
    readonly upsertBox: (row: T4SessionBoxRow) => Effect.Effect<void, SqlError.SqlError>;
    readonly updateBox: (
      boxId: string,
      patch: T4SessionBoxPatch,
    ) => Effect.Effect<T4SessionBoxRow | null, SqlError.SqlError>;
    readonly deleteBox: (boxId: string) => Effect.Effect<boolean, SqlError.SqlError>;
    readonly syncActiveIndex: () => Effect.Effect<void, SqlError.SqlError>;
    readonly listPreviewPorts: () => Effect.Effect<
      ReadonlyArray<T4PreviewPortRow>,
      SqlError.SqlError
    >;
    readonly getPreviewPortByBoxId: (
      boxId: string,
    ) => Effect.Effect<T4PreviewPortRow | null, SqlError.SqlError>;
    readonly insertPreviewPort: (row: T4PreviewPortRow) => Effect.Effect<void, SqlError.SqlError>;
    readonly updatePreviewPortPrivateIp: (
      boxId: string,
      privateIp: string,
      leasedAt: string,
    ) => Effect.Effect<void, SqlError.SqlError>;
    readonly deletePreviewPortsByBoxId: (boxId: string) => Effect.Effect<number, SqlError.SqlError>;
    readonly listLinkedIssuesForThreads: (
      threadIds: ReadonlyArray<string>,
    ) => Effect.Effect<ReadonlyArray<string>, SqlError.SqlError>;
  }
>()("t3/t4/remote/T4SessionBoxStore") {}

export interface T4SessionBoxStoreOptions {
  readonly activeIndexPath?: string;
}

const make = Effect.fn("T4SessionBoxStore.make")(function* (
  options: T4SessionBoxStoreOptions = {},
) {
  const sql = yield* SqlClient.SqlClient;
  const resolveIndexPath = () => options.activeIndexPath ?? loadSessionBoxConfig().activeIndexPath;

  const listAll: T4SessionBoxStore["Service"]["listAll"] = Effect.fn("T4SessionBoxStore.listAll")(
    function* (opts) {
      const rows =
        opts?.includeTerminated === true
          ? yield* sql<RawSessionBoxRow>`
              SELECT * FROM t4_session_boxes ORDER BY created_at DESC, box_id ASC
            `
          : yield* sql<RawSessionBoxRow>`
              SELECT * FROM t4_session_boxes
              WHERE state != 'terminated'
              ORDER BY created_at DESC, box_id ASC
            `;
      return rows.map(mapBoxRow);
    },
  );

  // List and write in one turn, or an older list could land last and stay. Call it after the commit:
  // from inside a transaction the two would wait for each other.
  const indexLock = yield* Semaphore.make(1);
  // True from the start, so the first write repairs what a killed server left behind.
  let indexStale = true;
  const writeActiveIndex = Effect.gen(function* () {
    // The write before this one listed our row too: a queue of callers costs one write, not one each.
    if (!indexStale) return;
    indexStale = false;
    const active = yield* listAll({ includeTerminated: false });
    const content = formatSessionBoxesActiveIndex(active);
    // Best-effort mirror; SQLite remains authoritative. The next box write tries again.
    indexStale = yield* Effect.promise(() =>
      writeFileAtomically(resolveIndexPath(), content).then(
        () => indexStale,
        () => true,
      ),
    );
  }).pipe(
    Effect.onError(() =>
      Effect.sync(() => {
        indexStale = true;
      }),
    ),
    indexLock.withPermits(1),
  );
  const syncActiveIndex: T4SessionBoxStore["Service"]["syncActiveIndex"] = Effect.fn(
    "T4SessionBoxStore.syncActiveIndex",
  )(function* () {
    indexStale = true;
    yield* writeActiveIndex;
  }, Effect.uninterruptible);

  const getByBoxId: T4SessionBoxStore["Service"]["getByBoxId"] = Effect.fn(
    "T4SessionBoxStore.getByBoxId",
  )(function* (boxId) {
    const rows = yield* sql<RawSessionBoxRow>`
        SELECT * FROM t4_session_boxes WHERE box_id = ${boxId} LIMIT 1
      `;
    return rows[0] ? mapBoxRow(rows[0]) : null;
  });

  const findByAttachedThread: T4SessionBoxStore["Service"]["findByAttachedThread"] = Effect.fn(
    "T4SessionBoxStore.findByAttachedThread",
  )(function* (threadId) {
    const rows = yield* sql<RawSessionBoxRow>`
        SELECT * FROM t4_session_boxes
        WHERE state != 'terminated' AND attached_threads_json IS NOT NULL
        ORDER BY updated_at DESC, box_id ASC
      `;
    for (const row of rows) {
      if (attachedThreadsContains(row.attached_threads_json, threadId)) {
        return mapBoxRow(row);
      }
    }
    return null;
  });

  const getByThreadId: T4SessionBoxStore["Service"]["getByThreadId"] = Effect.fn(
    "T4SessionBoxStore.getByThreadId",
  )(function* (threadId) {
    const rows = yield* sql<RawSessionBoxRow>`
        SELECT * FROM t4_session_boxes
        WHERE thread_id = ${threadId}
        ORDER BY CASE WHEN state != 'terminated' THEN 0 ELSE 1 END ASC, updated_at DESC
        LIMIT 1
      `;
    const primary = rows[0] ? mapBoxRow(rows[0]) : null;
    if (primary !== null && primary.state !== "terminated") return primary;
    const attached = yield* findByAttachedThread(threadId);
    return attached ?? primary;
  });

  const getByWorktreePath: T4SessionBoxStore["Service"]["getByWorktreePath"] = Effect.fn(
    "T4SessionBoxStore.getByWorktreePath",
  )(function* (worktreePath) {
    const normalized = normalizePath(worktreePath);
    const rows = yield* sql<RawSessionBoxRow>`
        SELECT * FROM t4_session_boxes
        WHERE worktree_path = ${normalized} AND state != 'terminated'
        ORDER BY updated_at DESC
        LIMIT 1
      `;
    return rows[0] ? mapBoxRow(rows[0]) : null;
  });

  const findOwningBoxByPath: T4SessionBoxStore["Service"]["findOwningBoxByPath"] = Effect.fn(
    "T4SessionBoxStore.findOwningBoxByPath",
  )(function* (targetPath) {
    if (!targetPath || !NodePath.isAbsolute(targetPath)) return null;
    const normalized = normalizePath(targetPath);
    const exact = yield* getByWorktreePath(normalized);
    if (exact !== null) return exact;
    const active = yield* listAll({ includeTerminated: false });
    let best: T4SessionBoxRow | null = null;
    for (const box of active) {
      const root = normalizePath(box.worktreePath);
      if (normalized === root || normalized.startsWith(`${root}${NodePath.sep}`)) {
        if (best === null || root.length > normalizePath(best.worktreePath).length) {
          best = box;
        }
      }
    }
    return best;
  });

  const listByState: T4SessionBoxStore["Service"]["listByState"] = Effect.fn(
    "T4SessionBoxStore.listByState",
  )(function* (states) {
    if (states.length === 0) return [];
    const rows = yield* sql<RawSessionBoxRow>`
        SELECT * FROM t4_session_boxes
        WHERE state IN ${sql.in(states)}
        ORDER BY updated_at DESC, box_id ASC
      `;
    return rows.map(mapBoxRow);
  });

  const writeBoxRow = Effect.fnUntraced(function* (row: T4SessionBoxRow) {
    const normalizedWorktree = normalizePath(row.worktreePath);
    const sessionMetadataJson = row.sessionMetadataJson ?? null;
    const attachedThreadsJson = row.attachedThreadsJson ?? null;
    yield* sql`
        INSERT INTO t4_session_boxes (
          box_id, thread_id, project_id, worktree_path, branch,
          instance_id, private_ip, direct_endpoint, az, instance_type,
          pricing_mode, state, last_active_at, stopped_at, hibernated_at,
          terminated_at, snapshot_path, snapshot_sha256, snapshot_created_at,
          cached_git_status_json, preferred_port_lo, session_metadata_json,
          attached_threads_json, error, created_at, updated_at
        )
        VALUES (
          ${row.boxId}, ${row.threadId}, ${row.projectId}, ${normalizedWorktree}, ${row.branch},
          ${row.instanceId}, ${row.privateIp}, ${row.directEndpoint}, ${row.az}, ${row.instanceType},
          ${row.pricingMode}, ${row.state}, ${row.lastActiveAt}, ${row.stoppedAt}, ${row.hibernatedAt},
          ${row.terminatedAt}, ${row.snapshotPath}, ${row.snapshotSha256}, ${row.snapshotCreatedAt},
          ${row.cachedGitStatusJson}, ${row.preferredPortLo}, ${sessionMetadataJson},
          ${attachedThreadsJson}, ${row.error}, ${row.createdAt}, ${row.updatedAt}
        )
        ON CONFLICT (box_id) DO UPDATE SET
          thread_id = excluded.thread_id,
          project_id = excluded.project_id,
          worktree_path = excluded.worktree_path,
          branch = excluded.branch,
          instance_id = excluded.instance_id,
          private_ip = excluded.private_ip,
          direct_endpoint = excluded.direct_endpoint,
          az = excluded.az,
          instance_type = excluded.instance_type,
          pricing_mode = excluded.pricing_mode,
          state = excluded.state,
          last_active_at = excluded.last_active_at,
          stopped_at = excluded.stopped_at,
          hibernated_at = excluded.hibernated_at,
          terminated_at = excluded.terminated_at,
          snapshot_path = excluded.snapshot_path,
          snapshot_sha256 = excluded.snapshot_sha256,
          snapshot_created_at = excluded.snapshot_created_at,
          cached_git_status_json = excluded.cached_git_status_json,
          preferred_port_lo = excluded.preferred_port_lo,
          session_metadata_json = excluded.session_metadata_json,
          attached_threads_json = excluded.attached_threads_json,
          error = excluded.error,
          updated_at = excluded.updated_at
      `;
  });

  // Uninterruptible like the other two writers below: a saved row whose index write is skipped would
  // leave the old state in the file until the next write.
  const upsertBox: T4SessionBoxStore["Service"]["upsertBox"] = Effect.fn(
    "T4SessionBoxStore.upsertBox",
  )(function* (row) {
    yield* writeBoxRow(row);
    yield* syncActiveIndex();
  }, Effect.uninterruptible);

  const mergeBoxRow = Effect.fnUntraced(function* (boxId: string, patch: T4SessionBoxPatch) {
    const existing = yield* getByBoxId(boxId);
    if (existing === null) return null;
    const merged: T4SessionBoxRow = {
      ...existing,
      threadId: patch.threadId ?? existing.threadId,
      projectId: patch.projectId ?? existing.projectId,
      worktreePath:
        patch.worktreePath !== undefined
          ? normalizePath(patch.worktreePath)
          : existing.worktreePath,
      branch: patch.branch !== undefined ? patch.branch : existing.branch,
      instanceId: patch.instanceId !== undefined ? patch.instanceId : existing.instanceId,
      privateIp: patch.privateIp !== undefined ? patch.privateIp : existing.privateIp,
      directEndpoint:
        patch.directEndpoint !== undefined ? patch.directEndpoint : existing.directEndpoint,
      az: patch.az !== undefined ? patch.az : existing.az,
      instanceType: patch.instanceType !== undefined ? patch.instanceType : existing.instanceType,
      pricingMode: patch.pricingMode ?? existing.pricingMode,
      state: patch.state ?? existing.state,
      lastActiveAt: patch.lastActiveAt ?? existing.lastActiveAt,
      stoppedAt: patch.stoppedAt !== undefined ? patch.stoppedAt : existing.stoppedAt,
      hibernatedAt: patch.hibernatedAt !== undefined ? patch.hibernatedAt : existing.hibernatedAt,
      terminatedAt: patch.terminatedAt !== undefined ? patch.terminatedAt : existing.terminatedAt,
      snapshotPath: patch.snapshotPath !== undefined ? patch.snapshotPath : existing.snapshotPath,
      snapshotSha256:
        patch.snapshotSha256 !== undefined ? patch.snapshotSha256 : existing.snapshotSha256,
      snapshotCreatedAt:
        patch.snapshotCreatedAt !== undefined
          ? patch.snapshotCreatedAt
          : existing.snapshotCreatedAt,
      cachedGitStatusJson:
        patch.cachedGitStatusJson !== undefined
          ? patch.cachedGitStatusJson
          : existing.cachedGitStatusJson,
      preferredPortLo:
        patch.preferredPortLo !== undefined ? patch.preferredPortLo : existing.preferredPortLo,
      sessionMetadataJson:
        patch.sessionMetadataJson !== undefined
          ? patch.sessionMetadataJson
          : (existing.sessionMetadataJson ?? null),
      attachedThreadsJson:
        patch.attachedThreadsJson !== undefined
          ? patch.attachedThreadsJson
          : (existing.attachedThreadsJson ?? null),
      error: patch.error !== undefined ? patch.error : existing.error,
      updatedAt: patch.updatedAt,
    };
    yield* writeBoxRow(merged);
    return {
      merged,
      inIndexChanged:
        merged.state !== existing.state || merged.worktreePath !== existing.worktreePath,
    };
  });

  const updateBox: T4SessionBoxStore["Service"]["updateBox"] = Effect.fn(
    "T4SessionBoxStore.updateBox",
  )(function* (boxId, patch) {
    const updated = yield* sql.withTransaction(mergeBoxRow(boxId, patch));
    if (updated === null) return null;
    // Every use of a box saves its time here. Waiting for the file each time queued 25 callers
    // behind a slow disk, and a server that stops waits for them all (AI-834).
    if (updated.inIndexChanged || indexStale) yield* syncActiveIndex();
    return updated.merged;
  }, Effect.uninterruptible);

  const deleteBox: T4SessionBoxStore["Service"]["deleteBox"] = Effect.fn(
    "T4SessionBoxStore.deleteBox",
  )(function* (boxId) {
    const deleted = yield* sql.withTransaction(
      Effect.gen(function* () {
        const existing = yield* getByBoxId(boxId);
        if (existing === null) return false;
        yield* sql`DELETE FROM t4_preview_ports WHERE box_id = ${boxId}`;
        yield* sql`DELETE FROM t4_session_boxes WHERE box_id = ${boxId}`;
        return true;
      }),
    );
    if (!deleted) return false;
    yield* syncActiveIndex();
    return true;
  }, Effect.uninterruptible);

  const listPreviewPorts: T4SessionBoxStore["Service"]["listPreviewPorts"] = Effect.fn(
    "T4SessionBoxStore.listPreviewPorts",
  )(function* () {
    const rows = yield* sql<RawPreviewPortRow>`
        SELECT * FROM t4_preview_ports ORDER BY port_lo ASC
      `;
    return rows.map(mapPreviewPortRow);
  });

  const getPreviewPortByBoxId: T4SessionBoxStore["Service"]["getPreviewPortByBoxId"] = Effect.fn(
    "T4SessionBoxStore.getPreviewPortByBoxId",
  )(function* (boxId) {
    const rows = yield* sql<RawPreviewPortRow>`
        SELECT * FROM t4_preview_ports WHERE box_id = ${boxId} ORDER BY port_lo ASC LIMIT 1
      `;
    return rows[0] ? mapPreviewPortRow(rows[0]) : null;
  });

  const insertPreviewPort: T4SessionBoxStore["Service"]["insertPreviewPort"] = Effect.fn(
    "T4SessionBoxStore.insertPreviewPort",
  )(function* (row) {
    yield* sql`
        INSERT INTO t4_preview_ports (port_lo, port_hi, box_id, thread_id, private_ip, leased_at)
        VALUES (${row.portLo}, ${row.portHi}, ${row.boxId}, ${row.threadId}, ${row.privateIp}, ${row.leasedAt})
      `;
  });

  const updatePreviewPortPrivateIp: T4SessionBoxStore["Service"]["updatePreviewPortPrivateIp"] =
    Effect.fn("T4SessionBoxStore.updatePreviewPortPrivateIp")(
      function* (boxId, privateIp, leasedAt) {
        yield* sql`
          UPDATE t4_preview_ports
          SET private_ip = ${privateIp}, leased_at = ${leasedAt}
          WHERE box_id = ${boxId}
        `;
      },
    );

  const deletePreviewPortsByBoxId: T4SessionBoxStore["Service"]["deletePreviewPortsByBoxId"] =
    Effect.fn("T4SessionBoxStore.deletePreviewPortsByBoxId")(function* (boxId) {
      const existing = yield* sql<{ readonly count: number }>`
          SELECT COUNT(*) AS count FROM t4_preview_ports WHERE box_id = ${boxId}
        `;
      const count = Number(existing[0]?.count ?? 0);
      if (count > 0) {
        yield* sql`DELETE FROM t4_preview_ports WHERE box_id = ${boxId}`;
      }
      return count;
    });

  const isMissingTableError = (error: SqlError.SqlError): boolean => {
    const reason = error.reason as
      | { readonly cause?: unknown; readonly message?: unknown }
      | undefined;
    const candidates = [
      error.message,
      reason?.message,
      reason?.cause instanceof Error ? reason.cause.message : reason?.cause,
      error.cause instanceof Error ? error.cause.message : error.cause,
    ];
    return candidates.some((part) => typeof part === "string" && /no such table/i.test(part));
  };

  const listLinkedIssuesForThreads: T4SessionBoxStore["Service"]["listLinkedIssuesForThreads"] =
    Effect.fn("T4SessionBoxStore.listLinkedIssuesForThreads")(function* (threadIds) {
      const uniqueThreadIds = [
        ...new Set(threadIds.map((id) => id.trim()).filter((id) => id.length > 0)),
      ];
      if (uniqueThreadIds.length === 0) return [];
      const rows = yield* sql<{ readonly identifier: string }>`
        SELECT identifier FROM t4_issue_links
        WHERE thread_id IN ${sql.in(uniqueThreadIds)}
        ORDER BY linked_at ASC
      `.pipe(
        // Tolerate minimal test DBs that only create t4_session_boxes without t4_issue_links.
        Effect.catchIf(isMissingTableError, () =>
          Effect.succeed([] as ReadonlyArray<{ readonly identifier: string }>),
        ),
      );
      const seen = new Set<string>();
      const ordered: Array<string> = [];
      for (const row of rows) {
        const trimmed = row.identifier.trim();
        if (!trimmed) continue;
        const upper = trimmed.toUpperCase();
        if (!seen.has(upper)) {
          seen.add(upper);
          ordered.push(trimmed);
        }
      }
      return ordered;
    });

  return T4SessionBoxStore.of({
    getByBoxId,
    getByThreadId,
    findByAttachedThread,
    getByWorktreePath,
    findOwningBoxByPath,
    listAll,
    listByState,
    upsertBox,
    updateBox,
    deleteBox,
    syncActiveIndex,
    listPreviewPorts,
    getPreviewPortByBoxId,
    insertPreviewPort,
    updatePreviewPortPrivateIp,
    deletePreviewPortsByBoxId,
    listLinkedIssuesForThreads,
  });
});

export const layer = Layer.effect(T4SessionBoxStore, make());
export const layerWithOptions = (options: T4SessionBoxStoreOptions) =>
  Layer.effect(T4SessionBoxStore, make(options));
