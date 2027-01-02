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
import * as Schema from "effect/Schema";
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

/** A crash makes a box look at most this much less recently used. */
const USE_SAVE_EVERY = "1 minute";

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

function attachedThreadIds(raw: string | null | undefined): ReadonlyArray<string> {
  if (!raw) return [];
  try {
    const parsed = JSON.parse(raw) as unknown;
    return Array.isArray(parsed) ? parsed.filter((id) => typeof id === "string") : [];
  } catch {
    return [];
  }
}

const isLater = (time: string, than: string) => {
  const timeMs = Date.parse(time);
  const thanMs = Date.parse(than);
  return Number.isFinite(timeMs) && Number.isFinite(thanMs) ? timeMs > thanMs : time > than;
};
const later = (a: string, b: string) => (isLater(a, b) ? a : b);

interface KnownBox {
  /** The order of the rows in the table, which decides between equal times. */
  readonly place: number;
  /** What the database has. */
  saved: T4SessionBoxRow;
  /** What everyone reads: `saved`, or a copy of it with a later use that is not saved yet. */
  row: T4SessionBoxRow;
}

const encodeUses = Schema.encodeSync(
  Schema.fromJsonString(Schema.Array(Schema.Tuple([Schema.String, Schema.String, Schema.String]))),
);

const withUse = (row: T4SessionBoxRow, usedAt: string, updatedAt: string): T4SessionBoxRow =>
  isLater(usedAt, row.lastActiveAt)
    ? Object.freeze({ ...row, lastActiveAt: usedAt, updatedAt: later(updatedAt, row.updatedAt) })
    : row;

/** After a crash the saved row would call the snapshot newer than this box's last use. */
const savedSnapshotHidesUse = ({ row, saved }: KnownBox) =>
  row !== saved &&
  saved.snapshotCreatedAt !== null &&
  !isLater(saved.lastActiveAt, saved.snapshotCreatedAt);

type BoxOrder = (a: KnownBox, b: KnownBox) => number;
const compare = (a: string | number, b: string | number) => (a < b ? -1 : a > b ? 1 : 0);
const byLatestUpdate: BoxOrder = (a, b) =>
  compare(b.row.updatedAt, a.row.updatedAt) || compare(a.place, b.place);
const byLatestUpdateThenId: BoxOrder = (a, b) =>
  compare(b.row.updatedAt, a.row.updatedAt) || compare(a.row.boxId, b.row.boxId);
const byNewest: BoxOrder = (a, b) =>
  compare(b.row.createdAt, a.row.createdAt) || compare(a.row.boxId, b.row.boxId);

const firstRow = (boxes: Iterable<KnownBox>, order: BoxOrder): T4SessionBoxRow | null => {
  let first: KnownBox | null = null;
  for (const box of boxes) if (first === null || order(box, first) < 0) first = box;
  return first?.row ?? null;
};

type BoxIndex = Map<string, Set<KnownBox>>;
const activeIn = (index: BoxIndex, key: string) =>
  [...(index.get(key) ?? [])].filter((box) => box.row.state !== "terminated");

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
    /** Every box this thread had itself, the terminated ones too. */
    readonly listByThreadId: (
      threadId: string,
    ) => Effect.Effect<ReadonlyArray<T4SessionBoxRow>, SqlError.SqlError>;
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
    /**
     * Notes that a box was in use at `usedAt`. Everyone sees it at once; it is saved within a
     * minute, and before this returns when the saved row would otherwise call a snapshot newer than
     * this use (the box's disk may be deleted on that).
     */
    readonly touchBox: (boxId: string, usedAt: string) => Effect.Effect<void, SqlError.SqlError>;
    readonly deleteBox: (boxId: string) => Effect.Effect<boolean, SqlError.SqlError>;
    readonly syncActiveIndex: (overridePath?: string) => Effect.Effect<void, SqlError.SqlError>;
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
  const scope = yield* Effect.scope;
  const resolveIndexPath = () => options.activeIndexPath ?? loadSessionBoxConfig().activeIndexPath;

  // AI-827: this is the only writer of `t4_session_boxes`, so every read of a box is answered from
  // here. It changes only after the database has the new row.
  const boxes = new Map<string, KnownBox>();
  const byWorktreePath: BoxIndex = new Map();
  const byThread: BoxIndex = new Map();
  const byAttachedThread: BoxIndex = new Map();
  let nextPlace = 0;

  const indexKeys = ({ row }: KnownBox): ReadonlyArray<readonly [BoxIndex, string]> => [
    [byWorktreePath, row.worktreePath],
    [byThread, row.threadId],
    ...attachedThreadIds(row.attachedThreadsJson).map((id) => [byAttachedThread, id] as const),
  ];
  const forget = (box: KnownBox) => {
    boxes.delete(box.saved.boxId);
    for (const [index, key] of indexKeys(box)) {
      const members = index.get(key);
      members?.delete(box);
      if (members?.size === 0) index.delete(key);
    }
  };
  /** Takes over a row the database has now. A use noted while it was being saved stays. */
  const remember = (saved: T4SessionBoxRow, usedMeanwhile?: T4SessionBoxRow): KnownBox => {
    const before = boxes.get(saved.boxId);
    if (before !== undefined) forget(before);
    Object.freeze(saved);
    const box: KnownBox = {
      place: before?.place ?? nextPlace++,
      saved,
      row:
        usedMeanwhile === undefined
          ? saved
          : withUse(saved, usedMeanwhile.lastActiveAt, usedMeanwhile.updatedAt),
    };
    boxes.set(saved.boxId, box);
    for (const [index, key] of indexKeys(box)) {
      const members = index.get(key);
      if (members === undefined) index.set(key, new Set([box]));
      else members.add(box);
    }
    return box;
  };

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

  const savedRows = yield* sql<RawSessionBoxRow>`
    SELECT * FROM t4_session_boxes ORDER BY rowid
  `.pipe(
    // Tolerate minimal test DBs, as listLinkedIssuesForThreads does.
    Effect.catchIf(isMissingTableError, () =>
      Effect.succeed([] as ReadonlyArray<RawSessionBoxRow>),
    ),
  );
  for (const row of savedRows) remember(mapBoxRow(row));

  const listAll: T4SessionBoxStore["Service"]["listAll"] = (opts) =>
    Effect.sync(() =>
      [...boxes.values()]
        .filter((box) => opts?.includeTerminated === true || box.row.state !== "terminated")
        .toSorted(byNewest)
        .map((box) => box.row),
    );

  // What the file holds, or null when that is not known. Without a box on record it is left alone.
  let writtenIndex = boxes.size === 0 ? "" : null;
  // List and write in one turn, or an older list could land last and stay. Call it after the commit:
  // from inside a transaction the two would wait for each other.
  const indexLock = yield* Semaphore.make(1);
  const syncActiveIndex: T4SessionBoxStore["Service"]["syncActiveIndex"] = Effect.fn(
    "T4SessionBoxStore.syncActiveIndex",
  )(
    function* (overridePath) {
      const content = formatSessionBoxesActiveIndex([...boxes.values()].map((box) => box.row));
      if (overridePath === undefined && content === writtenIndex) return;
      // Best-effort mirror; SQLite remains authoritative.
      const written = yield* Effect.promise(() =>
        writeFileAtomically(overridePath ?? resolveIndexPath(), content).then(
          () => true,
          () => false,
        ),
      );
      if (overridePath !== undefined) return;
      writtenIndex = written ? content : null;
      if (!written) yield* catchUpSoon;
    },
    indexLock.withPermits(1),
    Effect.uninterruptible,
  );

  const getByBoxId: T4SessionBoxStore["Service"]["getByBoxId"] = (boxId) =>
    Effect.sync(() => boxes.get(boxId)?.row ?? null);

  const attachedTo = (threadId: string) =>
    firstRow(activeIn(byAttachedThread, threadId), byLatestUpdateThenId);

  const findByAttachedThread: T4SessionBoxStore["Service"]["findByAttachedThread"] = (threadId) =>
    Effect.sync(() => attachedTo(threadId));

  const getByThreadId: T4SessionBoxStore["Service"]["getByThreadId"] = (threadId) =>
    Effect.sync(
      () =>
        firstRow(activeIn(byThread, threadId), byLatestUpdate) ??
        attachedTo(threadId) ??
        firstRow(byThread.get(threadId) ?? [], byLatestUpdate),
    );

  const listByThreadId: T4SessionBoxStore["Service"]["listByThreadId"] = (threadId) =>
    Effect.sync(() => Array.from(byThread.get(threadId) ?? [], (box) => box.row));

  const activeAtPath = (path: string, order: BoxOrder) =>
    firstRow(activeIn(byWorktreePath, path), order);

  const getByWorktreePath: T4SessionBoxStore["Service"]["getByWorktreePath"] = (worktreePath) =>
    Effect.sync(() => activeAtPath(normalizePath(worktreePath), byLatestUpdate));

  const findOwningBoxByPath: T4SessionBoxStore["Service"]["findOwningBoxByPath"] = (targetPath) =>
    Effect.sync(() => {
      if (!targetPath || !NodePath.isAbsolute(targetPath)) return null;
      const normalized = normalizePath(targetPath);
      let owner = activeAtPath(normalized, byLatestUpdate);
      let folder = NodePath.dirname(normalized);
      while (owner === null && folder !== NodePath.dirname(folder)) {
        owner = activeAtPath(folder, byNewest);
        folder = NodePath.dirname(folder);
      }
      return owner;
    });

  const listByState: T4SessionBoxStore["Service"]["listByState"] = (states) =>
    Effect.sync(() =>
      [...boxes.values()]
        .filter((box) => states.includes(box.row.state))
        .toSorted(byLatestUpdateThenId)
        .map((box) => box.row),
    );

  // Reading a row, changing it and saving it is one turn, until memory has the new row. Take it
  // before a transaction: the database has one writer, so the two would wait for each other.
  const writeLock = yield* Semaphore.make(1);

  /** Saves uses that are only in memory, of one box or of all, in one statement. */
  const saveUses = Effect.fn("T4SessionBoxStore.saveUses")(function* (boxId?: string) {
    const unsaved = [...boxes.values()].filter(
      ({ row, saved }) => row !== saved && (boxId === undefined || row.boxId === boxId),
    );
    if (unsaved.length === 0) return;
    const uses = unsaved.map(({ row }) => [row.boxId, row.lastActiveAt, row.updatedAt] as const);
    yield* sql`
      UPDATE t4_session_boxes
      SET last_active_at = used.value ->> 1, updated_at = used.value ->> 2
      FROM json_each(${encodeUses(uses)}) AS used
      WHERE box_id = used.value ->> 0
    `;
    unsaved.forEach((box, index) => {
      const [, lastActiveAt, updatedAt] = uses[index]!;
      box.saved = Object.freeze({ ...box.saved, lastActiveAt, updatedAt });
      box.row = withUse(box.saved, box.row.lastActiveAt, box.row.updatedAt);
    });
  });

  const saveAllUses = writeLock
    .withPermit(saveUses())
    .pipe(Effect.ignoreCause({ log: true }), Effect.uninterruptible);

  const isBehind = () =>
    writtenIndex === null || [...boxes.values()].some(({ row, saved }) => row !== saved);
  let catchingUp = false;
  /** In a minute, saves what only memory has. Repeats while something is left or a write fails. */
  const catchUpSoon = Effect.suspend(() => {
    if (catchingUp) return Effect.void;
    catchingUp = true;
    return Effect.sleep(USE_SAVE_EVERY).pipe(
      Effect.andThen(saveAllUses),
      Effect.andThen(syncActiveIndex()),
      // Decided in one step: a use after this starts a new minute.
      Effect.repeat({ while: () => (catchingUp = isBehind()) }),
      Effect.forkIn(scope),
      Effect.asVoid,
    );
  });

  const saveRow = Effect.fnUntraced(function* (row: T4SessionBoxRow) {
    const rowBefore = boxes.get(row.boxId)?.row;
    const normalizedWorktree = normalizePath(row.worktreePath);
    const sessionMetadataJson = row.sessionMetadataJson ?? null;
    const attachedThreadsJson = row.attachedThreadsJson ?? null;
    const [saved] = yield* sql<RawSessionBoxRow>`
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
        RETURNING *
      `;
    const rowNow = boxes.get(row.boxId)?.row;
    const box = remember(mapBoxRow(saved!), rowNow === rowBefore ? undefined : rowNow);
    // A use that came during this save saw the row before the snapshot.
    if (savedSnapshotHidesUse(box)) yield* saveUses(box.saved.boxId).pipe(Effect.ignore);
    return box.row;
  });

  // Uninterruptible like the other writers below: a saved row whose index write is skipped would
  // leave the old state in the file until the next write.
  const upsertBox: T4SessionBoxStore["Service"]["upsertBox"] = Effect.fn(
    "T4SessionBoxStore.upsertBox",
  )(function* (row) {
    yield* writeLock.withPermit(saveRow(row));
    yield* syncActiveIndex();
  }, Effect.uninterruptible);

  const mergeBoxRow = (existing: T4SessionBoxRow, patch: T4SessionBoxPatch): T4SessionBoxRow => ({
    ...existing,
    threadId: patch.threadId ?? existing.threadId,
    projectId: patch.projectId ?? existing.projectId,
    worktreePath:
      patch.worktreePath !== undefined ? normalizePath(patch.worktreePath) : existing.worktreePath,
    branch: patch.branch !== undefined ? patch.branch : existing.branch,
    instanceId: patch.instanceId !== undefined ? patch.instanceId : existing.instanceId,
    privateIp: patch.privateIp !== undefined ? patch.privateIp : existing.privateIp,
    directEndpoint:
      patch.directEndpoint !== undefined ? patch.directEndpoint : existing.directEndpoint,
    az: patch.az !== undefined ? patch.az : existing.az,
    instanceType: patch.instanceType !== undefined ? patch.instanceType : existing.instanceType,
    pricingMode: patch.pricingMode ?? existing.pricingMode,
    state: patch.state ?? existing.state,
    lastActiveAt: later(patch.lastActiveAt ?? existing.lastActiveAt, existing.lastActiveAt),
    stoppedAt: patch.stoppedAt !== undefined ? patch.stoppedAt : existing.stoppedAt,
    hibernatedAt: patch.hibernatedAt !== undefined ? patch.hibernatedAt : existing.hibernatedAt,
    terminatedAt: patch.terminatedAt !== undefined ? patch.terminatedAt : existing.terminatedAt,
    snapshotPath: patch.snapshotPath !== undefined ? patch.snapshotPath : existing.snapshotPath,
    snapshotSha256:
      patch.snapshotSha256 !== undefined ? patch.snapshotSha256 : existing.snapshotSha256,
    snapshotCreatedAt:
      patch.snapshotCreatedAt !== undefined ? patch.snapshotCreatedAt : existing.snapshotCreatedAt,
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
  });

  const updateBox: T4SessionBoxStore["Service"]["updateBox"] = Effect.fn(
    "T4SessionBoxStore.updateBox",
  )(function* (boxId, patch) {
    const change = yield* writeLock.withPermit(
      Effect.gen(function* () {
        const existing = boxes.get(boxId)?.row;
        if (existing === undefined) return null;
        return { existing, updated: yield* saveRow(mergeBoxRow(existing, patch)) };
      }),
    );
    if (change === null) return null;
    if (
      formatSessionBoxesActiveIndex([change.existing]) !==
      formatSessionBoxesActiveIndex([change.updated])
    ) {
      yield* syncActiveIndex();
    }
    return change.updated;
  }, Effect.uninterruptible);

  const touchBox: T4SessionBoxStore["Service"]["touchBox"] = Effect.fnUntraced(function* (
    boxId,
    usedAt,
  ) {
    const box = boxes.get(boxId);
    if (box === undefined) return;
    box.row = withUse(box.row, usedAt, usedAt);
    if (box.row !== box.saved) yield* catchUpSoon;
    if (savedSnapshotHidesUse(box)) yield* writeLock.withPermit(saveUses(boxId));
  }, Effect.uninterruptible);

  const deleteBox: T4SessionBoxStore["Service"]["deleteBox"] = Effect.fn(
    "T4SessionBoxStore.deleteBox",
  )(function* (boxId) {
    const deleted = yield* writeLock.withPermit(
      Effect.gen(function* () {
        const existing = boxes.get(boxId);
        if (existing === undefined) return false;
        yield* sql.withTransaction(
          Effect.gen(function* () {
            yield* sql`DELETE FROM t4_preview_ports WHERE box_id = ${boxId}`;
            yield* sql`DELETE FROM t4_session_boxes WHERE box_id = ${boxId}`;
          }),
        );
        forget(existing);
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

  // At a stop: after the last box work, and before the database closes.
  yield* Effect.addFinalizer(() => saveAllUses);
  if (boxes.size > 0) yield* Effect.forkScoped(syncActiveIndex());

  return T4SessionBoxStore.of({
    getByBoxId,
    getByThreadId,
    listByThreadId,
    findByAttachedThread,
    getByWorktreePath,
    findOwningBoxByPath,
    listAll,
    listByState,
    upsertBox,
    updateBox,
    touchBox,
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
