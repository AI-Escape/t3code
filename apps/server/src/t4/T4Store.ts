/**
 * t4 fork: storage for t4's session tooling (tables in T4Migrations.ts).
 *
 * The rules that decide what is written live in T4Ledger; this module only
 * reads and writes rows, so every caller (MCP tools, HTTP routes, jobs, the
 * legacy import) shares one copy of the persistence code.
 */
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import type * as SqlError from "effect/sql/SqlError";

export type T4HandoffKind = "handoff" | "spawn";

export interface T4Handoff {
  readonly id: string;
  readonly kind: T4HandoffKind;
  readonly fromThreadId: string;
  readonly fromTitle: string;
  readonly toThreadId: string;
  readonly projectId: string;
  readonly summary: string;
  readonly createdAt: string;
  readonly updatedAt: string | null;
  readonly settledAt: string | null;
}

/** Who kept a thread open: the user from the dashboard, or its agent on the user's word in chat. */
export interface T4KeepOpen {
  readonly at: string;
  readonly by: "user" | "agent";
}

export interface T4ColdArchiveRow {
  readonly threadId: string;
  readonly archivePath: string;
  readonly sha256: string;
  readonly turnItemCount: number;
  readonly nodeCount: number;
  readonly positionCount: number;
  readonly archivedAt: string;
  readonly restoredAt: string | null;
}

export interface T4IssueLink {
  readonly threadId: string;
  readonly provider: string;
  readonly identifier: string;
  readonly url: string | null;
  readonly title: string | null;
  readonly linkedAt: string;
}

export type T4WakeSchedule =
  | { readonly kind: "at"; readonly spec: string }
  | { readonly kind: "in"; readonly spec: string }
  | { readonly kind: "every"; readonly spec: string; readonly seconds: number }
  | { readonly kind: "cron"; readonly spec: string };

export interface T4Wake {
  readonly id: number;
  readonly threadId: string;
  readonly threadTitle: string;
  readonly byThreadId: string;
  readonly note: string;
  readonly schedule: T4WakeSchedule;
  readonly due: string;
  readonly createdAt: string;
  readonly fired: number;
}

/**
 * A PR in a release manager's queue (AI-71). held: waiting on the user (a
 * production promotion they gate); failed: the owner owes a fix; dropped: it will not ship from
 * here (withdrawn, cancelled, transferred) - written only to remove the row.
 */
export const RELEASE_STATES = [
  "queued",
  "merged",
  "staging",
  "held",
  "shipped",
  "failed",
  "dropped",
] as const;
export type T4ReleaseState = (typeof RELEASE_STATES)[number];
const isReleaseState = (state: unknown): state is T4ReleaseState =>
  RELEASE_STATES.includes(state as T4ReleaseState);

const Blocker = Schema.Union([
  Schema.Struct({ project: Schema.String, pr: Schema.Number }),
  Schema.Struct({ event: Schema.String, notBefore: Schema.optional(Schema.String) }),
]);
const Dependency = Schema.Struct({
  id: Schema.String,
  blockedBy: Blocker,
  nextAction: Schema.String,
  managerThreadId: Schema.String,
  since: Schema.String,
  resolvedAt: Schema.optional(Schema.String),
  outcome: Schema.optional(Schema.Literals(["shipped", "dropped", "cleared"])),
});
const decodeDependency = Schema.decodeSync(Schema.fromJsonString(Dependency));
const encodeDependency = Schema.encodeSync(Schema.fromJsonString(Dependency));
const encodeBlocker = Schema.encodeSync(Schema.fromJsonString(Blocker));
const encodeIds = Schema.encodeSync(Schema.fromJsonString(Schema.Array(Schema.String)));
type Dependency = typeof Dependency.Type;
type ReleaseKey = { readonly projectId: string; readonly pr: number };
/**
 * What the release watch (T4ReleaseWatch.ts) knows of a PR in `t4_meta`, until its release is
 * resolved. `;` ends the key, so PR #1's is never a prefix of PR #12's.
 */
export const releaseWatchKey = ({ projectId, pr }: ReleaseKey) =>
  `release-watch:${projectId}:${pr};`;
type Notice = { readonly batch: string; readonly sender?: string; readonly body?: string };
export interface ReleaseNotice extends ReleaseKey {
  readonly threadId: string;
  readonly batch: string;
  readonly owner: number;
  readonly state: "shipped" | "dropped";
  readonly title: string | null;
  readonly note: string | null;
  readonly sender: string | null;
  readonly body: string | null;
  readonly at: string;
}

export interface T4ReleaseRow {
  readonly dependency?: Dependency | undefined;
  readonly userPause?: boolean | undefined;
  readonly projectId: string;
  readonly pr: number;
  readonly title: string | null;
  readonly ownerThreadId: string | null;
  readonly ownerTitle: string | null;
  readonly issue: string | null;
  readonly state: T4ReleaseState;
  readonly commitSha: string | null;
  readonly releaseId?: string | null;
  readonly deployedSha?: string | null;
  readonly note: string | null;
  readonly queuedAt: string;
  readonly mergedAt: string | null;
  readonly stagedAt: string | null;
  readonly shippedAt: string | null;
  readonly updatedAt: string;
}

export interface T4ReleaseUpdate {
  readonly dependency?:
    | Pick<Dependency, "blockedBy" | "nextAction" | "managerThreadId">
    | undefined;
  readonly userPause?: boolean | undefined;
  readonly notice?: Notice | undefined;
  /** Compare again inside the transaction after the watch's GitHub requests. */
  readonly observed?: T4ReleaseRow | null;
  readonly projectId: string;
  readonly pr: number;
  readonly state?: T4ReleaseState | undefined;
  readonly title?: string | undefined;
  readonly ownerThreadId?: string | undefined;
  readonly ownerTitle?: string | undefined;
  readonly issue?: string | undefined;
  readonly commitSha?: string | undefined;
  readonly note?: string | undefined;
  readonly at?: string | undefined;
  readonly releaseId?: string | undefined;
  readonly deployedSha?: string | undefined;
  readonly deployedAt?: string | undefined;
}

interface Release {
  readonly id: string;
  readonly projectId: string;
  readonly at: string;
  readonly confirmed: boolean;
  readonly items: Array<Pick<T4ReleaseRow, "pr" | "issue" | "ownerThreadId">>;
}

/**
 * The row after an update. A state change stamps its time (merged, staging,
 * shipped) once; a PR queued again after it shipped or failed starts over.
 */
export const applyReleaseUpdate = (
  existing: T4ReleaseRow | undefined,
  update: T4ReleaseUpdate,
  at: string,
): T4ReleaseRow => {
  const state = update.state ?? existing?.state ?? "queued";
  const restart =
    existing !== undefined &&
    state === "queued" &&
    (existing.state === "shipped" || existing.state === "failed");
  const base: T4ReleaseRow =
    existing === undefined || restart
      ? {
          projectId: update.projectId,
          pr: update.pr,
          title: existing?.title ?? null,
          ownerThreadId: existing?.ownerThreadId ?? null,
          ownerTitle: existing?.ownerTitle ?? null,
          issue: existing?.issue ?? null,
          state,
          commitSha: null,
          note: null,
          queuedAt: at,
          mergedAt: null,
          stagedAt: null,
          shippedAt: null,
          updatedAt: at,
        }
      : existing;
  const shipment =
    state !== "shipped" ? undefined : existing?.state === "shipped" ? existing : update;
  // held and failed stamp nothing: a hold can come before or after the merge.
  const reached = (target: "merged" | "staging") =>
    target === "merged"
      ? state === "merged" || state === "staging" || state === "shipped"
      : state === "staging" || state === "shipped";
  const keepHold = state === "held" && update.dependency === undefined && update.userPause !== true;
  return {
    ...base,
    dependency: keepHold ? base.dependency : undefined,
    userPause:
      state !== "held"
        ? undefined
        : update.userPause === true
          ? true
          : update.dependency !== undefined
            ? undefined
            : base.userPause,
    state,
    title: update.title ?? base.title,
    ownerThreadId: update.ownerThreadId ?? base.ownerThreadId,
    ownerTitle: update.ownerTitle ?? base.ownerTitle,
    issue: update.issue ?? base.issue,
    commitSha: update.commitSha ?? base.commitSha,
    releaseId: shipment?.releaseId ?? null,
    deployedSha:
      shipment?.deployedSha && /^[a-f0-9]{40}$/.test(shipment.deployedSha)
        ? shipment.deployedSha
        : null,
    note:
      update.note ?? (update.state !== undefined && update.state !== base.state ? null : base.note),
    mergedAt: base.mergedAt ?? (reached("merged") ? at : null),
    stagedAt: base.stagedAt ?? (reached("staging") ? at : null),
    shippedAt: base.shippedAt ?? (state === "shipped" ? at : null),
    updatedAt: at,
  };
};

export interface T4ReleaseWaiter {
  readonly projectId: string;
  readonly pr: number;
  readonly threadId: string;
}

export interface T4ToolCall {
  readonly id: string;
  readonly threadId: string;
  readonly tool: string;
  readonly summary: string;
  readonly startedAt: string;
  readonly finishedAt: string | null;
  readonly result: string | null;
  /** Started by this server process (not one a restart ended). */
  readonly current: boolean;
}

/** This server process: a call left unfinished by an earlier one was cut by a restart. */
const BOOT_ID = `${process.pid}-${process.hrtime.bigint().toString(36)}`;
let callSeq = 0;
/** A unique id for a logged tool call. */
export const newToolCallId = () => `call:${BOOT_ID}:${(callSeq += 1)}`;
/** A standing role (AI-140); `configJson` is T4Roles' RoleConfig. */
export interface T4RoleRow {
  readonly id: string;
  readonly kind: string;
  readonly title: string;
  readonly projectId: string;
  readonly threadId: string | null;
  readonly enabled: boolean;
  readonly configJson: string;
  readonly createdAt: string;
  readonly updatedAt: string;
}

/** The result a call cut by a restart is left with. */
export const CUT_RESULT = "cut by a restart";

const MAX_NOTICES = 500;

type StoreError = SqlError.SqlError;

/** A role a thread can be given; a release manager is one by t4_release_managers. */
export type T4SetRole = "owner" | "pm";
const isSetRole = (role: unknown): role is T4SetRole => role === "owner" || role === "pm";

/** Minimal ownership info for attributing remote Session Box usage rows (AI-804). */
export interface T4SessionBoxOwner {
  readonly threadId: string;
  readonly projectId: string;
}

export interface T4StoreShape {
  readonly openHandoffs: (
    threadIds?: ReadonlyArray<string>,
  ) => Effect.Effect<ReadonlyArray<T4Handoff>, StoreError>;
  readonly allHandoffs: () => Effect.Effect<ReadonlyArray<T4Handoff>, StoreError>;
  /** Opens a (from, to) entry, or updates the summary of the one already open. */
  readonly recordHandoff: (input: {
    readonly kind: T4HandoffKind;
    readonly fromThreadId: string;
    readonly fromTitle: string;
    readonly toThreadId: string;
    readonly projectId: string;
    readonly summary: string;
    readonly at?: string;
  }) => Effect.Effect<{ readonly id: string; readonly updated: boolean }, StoreError>;
  /** Settles every open entry from `fromThreadId` to `toThreadId`; returns how many. */
  readonly settleHandoffs: (input: {
    readonly fromThreadId: string;
    readonly toThreadId: string;
    readonly exceptReleases?: { readonly projectId: string; readonly prs: ReadonlyArray<number> };
    /** Leaves what was asked after this (ISO time): the answer being settled can't cover it. */
    readonly askedBy?: string;
  }) => Effect.Effect<number, StoreError>;
  readonly insertHandoffRow: (row: T4Handoff) => Effect.Effect<void, StoreError>;

  readonly addNotice: (messageId: string) => Effect.Effect<void, StoreError>;
  readonly noticeIds: (
    messageIds: ReadonlyArray<string>,
  ) => Effect.Effect<ReadonlySet<string>, StoreError>;

  readonly releaseManagers: (
    threadIds?: ReadonlyArray<string>,
  ) => Effect.Effect<ReadonlyMap<string, string>, StoreError>;
  /** Roles threads were given (AI-58): thread id -> "pm" | "owner". */
  readonly threadRoles: (
    threadIds?: ReadonlyArray<string>,
  ) => Effect.Effect<ReadonlyMap<string, T4SetRole>, StoreError>;
  readonly setThreadRole: (threadId: string, role: T4SetRole) => Effect.Effect<void, StoreError>;
  /** Who launched whom: child thread id -> the thread that launched it (spawn entries). */
  readonly spawnParents: (
    threadIds?: ReadonlyArray<string>,
  ) => Effect.Effect<ReadonlyMap<string, string>, StoreError>;
  readonly setReleaseManager: (
    projectId: string,
    threadId: string,
  ) => Effect.Effect<void, StoreError>;

  readonly issueLinks: (
    threadIds?: string | ReadonlyArray<string>,
  ) => Effect.Effect<ReadonlyArray<T4IssueLink>, StoreError>;
  readonly issueLinksFor: (
    provider: string,
    identifier: string,
  ) => Effect.Effect<ReadonlyArray<T4IssueLink>, StoreError>;
  readonly linkIssue: (link: T4IssueLink) => Effect.Effect<boolean, StoreError>;
  readonly transferLinearIssues: (input: {
    readonly sourceThreadId: string;
    readonly targetThreadId: string;
    readonly forkedAt: string;
  }) => Effect.Effect<void, StoreError>;
  readonly unlinkIssue: (input: {
    readonly threadId: string;
    readonly provider: string;
    readonly identifier: string;
  }) => Effect.Effect<boolean, StoreError>;

  readonly settleRequests: () => Effect.Effect<ReadonlyMap<string, string>, StoreError>;
  readonly setSettleRequest: (threadId: string, at: string) => Effect.Effect<void, StoreError>;
  readonly clearSettleRequest: (threadId: string) => Effect.Effect<void, StoreError>;

  /** AI-167: threads the user asked to keep open - never settled by an agent, never auto-archived. */
  readonly keepOpen: () => Effect.Effect<ReadonlyMap<string, T4KeepOpen>, StoreError>;
  readonly setKeepOpen: (
    threadId: string,
    value: T4KeepOpen | null,
  ) => Effect.Effect<void, StoreError>;

  readonly wakes: (threadId?: string) => Effect.Effect<ReadonlyArray<T4Wake>, StoreError>;
  readonly wake: (id: number) => Effect.Effect<T4Wake | undefined, StoreError>;
  readonly insertWake: (
    wake: Omit<T4Wake, "id"> & { readonly id?: number },
  ) => Effect.Effect<number, StoreError>;
  readonly updateWake: (wake: T4Wake) => Effect.Effect<void, StoreError>;
  readonly deleteWake: (id: number) => Effect.Effect<void, StoreError>;

  readonly recentStalls: (
    threadId: string,
    sinceIso: string,
  ) => Effect.Effect<ReadonlyArray<string>, StoreError>;
  readonly addStall: (threadId: string, at: string) => Effect.Effect<void, StoreError>;

  /** A release manager's queue: rows not shipped, plus those shipped since `shippedSince`. */
  readonly releaseQueue: (input?: {
    readonly wakeThreadId?: string;
    readonly projectId?: string | undefined;
    readonly ownerThreadId?: string | undefined;
    readonly shippedSince?: string | undefined;
  }) => Effect.Effect<ReadonlyArray<T4ReleaseRow>, StoreError>;
  /**
   * What the overview counts per owner: every row that has not shipped, and the newest of those
   * shipped since `shippedSince`, in `releaseQueue`'s order. Rows without an owner are left out.
   */
  readonly ownerReleases: (
    shippedSince: string,
  ) => Effect.Effect<ReadonlyArray<T4ReleaseRow>, StoreError>;
  readonly releaseStates: (
    projectId: string,
    prs: ReadonlyArray<number>,
  ) => Effect.Effect<ReadonlyMap<number, string>, StoreError>;
  readonly releaseHistory: (input: {
    readonly projectId?: string | undefined;
    readonly before?: string | undefined;
    readonly limit: number;
  }) => Effect.Effect<{ releases: ReadonlyArray<Release>; hasMore: boolean }, StoreError>;
  readonly updateRelease: (update: T4ReleaseUpdate) => Effect.Effect<T4ReleaseRow, StoreError>;
  /**
   * An owner's handoff names its PR: queue it, unless the release manager
   * already has it in flight (then only a missing owner is filled in).
   */
  readonly queueRelease: (update: T4ReleaseUpdate) => Effect.Effect<T4ReleaseRow, StoreError>;
  readonly releaseOutcome: (
    key: ReleaseKey,
  ) => Effect.Effect<"shipped" | "dropped" | undefined, StoreError>;
  readonly clearReleaseEvent: (projectId: string, event: string) => Effect.Effect<void, StoreError>;
  readonly reconcileReleaseWaiters: Effect.Effect<void, StoreError>;
  readonly pendingReleaseNotices: (
    batch?: string,
  ) => Effect.Effect<ReadonlyArray<ReleaseNotice>, StoreError>;
  readonly finishReleaseNotices: (
    rows: ReadonlyArray<ReleaseNotice>,
    manager?: string,
  ) => Effect.Effect<void, StoreError>;
  readonly waitForRelease: (
    waiter: T4ReleaseWaiter,
  ) => Effect.Effect<"shipped" | "dropped" | undefined, StoreError>;
  /** Removes a PR from the queue and retains the notices until accepted. */
  readonly dropRelease: (key: {
    readonly notice?: Notice | undefined;
    readonly note?: string | undefined;
    readonly observedAbsent?: boolean;
    readonly projectId: string;
    readonly pr: number;
  }) => Effect.Effect<T4ReleaseRow | undefined, StoreError>;

  /** Threads waiting on a PR they don't own (AI-93). */
  readonly addReleaseWaiter: (waiter: T4ReleaseWaiter) => Effect.Effect<boolean, StoreError>;
  readonly removeReleaseWaiter: (waiter: T4ReleaseWaiter) => Effect.Effect<boolean, StoreError>;
  /** Waiters on one PR (`threadId` unset), or the PRs one thread waits on. */
  readonly releaseWaiters: (filter: {
    readonly projectId?: string;
    readonly pr?: number;
    readonly threadId?: string;
  }) => Effect.Effect<ReadonlyArray<T4ReleaseWaiter>, StoreError>;

  /** A write tool call starting (AI-93): its row stays unfinished if a restart cuts it. */
  readonly startToolCall: (call: {
    readonly id: string;
    readonly threadId: string;
    readonly tool: string;
    readonly summary: string;
  }) => Effect.Effect<void, StoreError>;
  readonly finishToolCall: (id: string, result: string) => Effect.Effect<void, StoreError>;
  readonly toolCall: (id: string) => Effect.Effect<T4ToolCall | undefined, StoreError>;
  /**
   * A thread's calls from before the last restart (30 min), oldest first: unfinished ones were
   * cut. Each is returned once.
   */
  readonly takeRestartToolCalls: (
    threadId: string,
  ) => Effect.Effect<ReadonlyArray<T4ToolCall>, StoreError>;

  readonly meta: (key: string) => Effect.Effect<string | undefined, StoreError>;
  readonly metaValues: (
    keys: ReadonlyArray<string>,
  ) => Effect.Effect<ReadonlyMap<string, string>, StoreError>;
  readonly metaByPrefix: (prefix: string) => Effect.Effect<ReadonlyMap<string, string>, StoreError>;
  readonly setMeta: (key: string, value: string) => Effect.Effect<void, StoreError>;
  readonly deleteMeta: (keyPrefix: string) => Effect.Effect<void, StoreError>;
  readonly roles: (
    threadIds?: ReadonlyArray<string>,
  ) => Effect.Effect<ReadonlyArray<T4RoleRow>, StoreError>;
  readonly upsertRole: (row: T4RoleRow) => Effect.Effect<void, StoreError>;
  readonly deleteRole: (id: string) => Effect.Effect<void, StoreError>;

  /** Cold-payload archive manifests for aged archived threads (AI-767). */
  readonly coldArchive: (threadId: string) => Effect.Effect<T4ColdArchiveRow | null, StoreError>;
  readonly activeColdArchiveThreadIds: () => Effect.Effect<ReadonlySet<string>, StoreError>;
  readonly recentlyRestoredColdArchiveThreadIds: (
    cutoffIso: string,
  ) => Effect.Effect<ReadonlySet<string>, StoreError>;
  readonly recordColdArchive: (
    row: Omit<T4ColdArchiveRow, "restoredAt">,
  ) => Effect.Effect<void, StoreError>;
  readonly markColdArchiveRestored: (
    threadId: string,
    restoredAt: string,
  ) => Effect.Effect<void, StoreError>;

  /** Box ownership map (`boxId -> { threadId, projectId }`) for remote usage attribution. */
  readonly sessionBoxOwners: () => Effect.Effect<
    ReadonlyMap<string, T4SessionBoxOwner>,
    StoreError
  >;
}

export class T4Store extends Context.Service<T4Store, T4StoreShape>()("t3/t4/T4Store") {}

interface HandoffRow {
  readonly id: string;
  readonly kind: string;
  readonly from_thread_id: string;
  readonly from_title: string;
  readonly to_thread_id: string;
  readonly project_id: string;
  readonly summary: string;
  readonly created_at: string;
  readonly updated_at: string | null;
  readonly settled_at: string | null;
}

const handoffOf = (row: HandoffRow): T4Handoff => ({
  id: row.id,
  kind: row.kind === "spawn" ? "spawn" : "handoff",
  fromThreadId: row.from_thread_id,
  fromTitle: row.from_title,
  toThreadId: row.to_thread_id,
  projectId: row.project_id,
  summary: row.summary,
  createdAt: row.created_at,
  updatedAt: row.updated_at,
  settledAt: row.settled_at,
});

interface IssueRow {
  readonly thread_id: string;
  readonly provider: string;
  readonly identifier: string;
  readonly url: string | null;
  readonly title: string | null;
  readonly linked_at: string;
}

const issueOf = (row: IssueRow): T4IssueLink => ({
  threadId: row.thread_id,
  provider: row.provider,
  identifier: row.identifier,
  url: row.url,
  title: row.title,
  linkedAt: row.linked_at,
});

interface WakeRow {
  readonly id: number;
  readonly thread_id: string;
  readonly thread_title: string;
  readonly by_thread_id: string;
  readonly note: string;
  readonly schedule_json: string;
  readonly due: string;
  readonly created_at: string;
  readonly fired: number;
}

const wakeOf = (row: WakeRow): T4Wake => ({
  id: row.id,
  threadId: row.thread_id,
  threadTitle: row.thread_title,
  byThreadId: row.by_thread_id,
  note: row.note,
  schedule: JSON.parse(row.schedule_json) as T4WakeSchedule,
  due: row.due,
  createdAt: row.created_at,
  fired: row.fired,
});

interface ReleaseDbRow {
  readonly project_id: string;
  readonly pr: number;
  readonly title: string | null;
  readonly owner_thread_id: string | null;
  readonly owner_title: string | null;
  readonly issue: string | null;
  readonly state: string;
  readonly commit_sha: string | null;
  readonly note: string | null;
  readonly queued_at: string;
  readonly merged_at: string | null;
  readonly staged_at: string | null;
  readonly shipped_at: string | null;
  readonly dependency: string | null;
  readonly user_pause?: number | null | undefined;
  readonly deployed_sha: string | null;
  readonly release_id: string | null;
  readonly deployed_at: string | null;
  readonly updated_at: string;
}

const releaseOf = (row: ReleaseDbRow): T4ReleaseRow => ({
  projectId: row.project_id,
  pr: Number(row.pr),
  ...(row.dependency ? { dependency: decodeDependency(row.dependency) } : {}),
  ...(row.user_pause ? { userPause: true } : {}),
  title: row.title,
  ownerThreadId: row.owner_thread_id,
  ownerTitle: row.owner_title,
  issue: row.issue,
  state: isReleaseState(row.state) ? row.state : "queued",
  commitSha: row.commit_sha,
  deployedSha: row.deployed_sha,
  releaseId: row.release_id,
  note: row.note,
  queuedAt: row.queued_at,
  mergedAt: row.merged_at,
  stagedAt: row.staged_at,
  shippedAt: row.shipped_at,
  updatedAt: row.updated_at,
});

const nowIso = DateTime.now.pipe(Effect.map(DateTime.formatIso));

const make = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const crypto = yield* SecureRandom.SecureRandom;
  const newId = crypto.uuidV4().pipe(
    Effect.orDie,
    Effect.map((uuid) => uuid.replaceAll("-", "").slice(0, 10)),
  );

  const whereThreads = (ids?: ReadonlyArray<string>) =>
    ids === undefined ? sql`` : sql`WHERE ${sql.in("thread_id", ids)}`;

  const openHandoffs: T4StoreShape["openHandoffs"] = (ids) => {
    // SQLite can seek both partial indexes when each branch includes settled_at.
    const filter =
      ids === undefined
        ? sql`settled_at IS NULL`
        : sql`(settled_at IS NULL AND ${sql.in("from_thread_id", ids)})
          OR (settled_at IS NULL AND ${sql.in("to_thread_id", ids)})`;
    return sql<HandoffRow>`SELECT * FROM t4_handoffs WHERE ${filter} ORDER BY created_at`.pipe(
      Effect.map((rows) => rows.map(handoffOf)),
    );
  };

  const allHandoffs: T4StoreShape["allHandoffs"] = () =>
    sql<HandoffRow>`SELECT * FROM t4_handoffs ORDER BY created_at`.pipe(
      Effect.map((rows) => rows.map(handoffOf)),
    );

  const recordHandoff: T4StoreShape["recordHandoff"] = (input) =>
    sql.withTransaction(
      Effect.gen(function* () {
        const at = input.at ?? (yield* nowIso);
        const open = yield* sql<{ readonly id: string }>`
          SELECT id FROM t4_handoffs
          WHERE from_thread_id = ${input.fromThreadId} AND to_thread_id = ${input.toThreadId}
            AND settled_at IS NULL
          LIMIT 1
        `;
        if (open[0] !== undefined) {
          yield* sql`
            UPDATE t4_handoffs SET summary = ${input.summary}, updated_at = ${at}
            WHERE id = ${open[0].id}
          `;
          return { id: open[0].id, updated: true };
        }
        const id = yield* newId;
        yield* sql`
          INSERT INTO t4_handoffs
            (id, kind, from_thread_id, from_title, to_thread_id, project_id, summary, created_at)
          VALUES (${id}, ${input.kind}, ${input.fromThreadId}, ${input.fromTitle},
                  ${input.toThreadId}, ${input.projectId}, ${input.summary}, ${at})
        `;
        return { id, updated: false };
      }),
    );

  const settleHandoffs: T4StoreShape["settleHandoffs"] = Effect.fn("t4.T4Store.settleHandoffs")(
    function* (input: Parameters<T4StoreShape["settleHandoffs"]>[0]) {
      const at = yield* nowIso;
      const rows = yield* sql<{ readonly id: string }>`
      UPDATE t4_handoffs SET settled_at = ${at}
      WHERE from_thread_id = ${input.fromThreadId} AND to_thread_id = ${input.toThreadId}
        AND settled_at IS NULL
        ${input.askedBy === undefined ? sql`` : sql`AND COALESCE(updated_at, created_at) <= ${input.askedBy}`}
        ${
          input.exceptReleases
            ? sql`AND NOT EXISTS (
          SELECT 1 FROM t4_release_queue WHERE project_id = ${input.exceptReleases.projectId}
            AND owner_thread_id = ${input.fromThreadId} AND state != 'shipped'
            AND (updated_at >= t4_handoffs.created_at OR state IN ('queued', 'staging', 'held', 'failed'))
            AND pr NOT IN ${sql.in(input.exceptReleases.prs)}
        )`
            : sql``
        }
      RETURNING id
    `;
      return rows.length;
    },
  );

  const insertHandoffRow: T4StoreShape["insertHandoffRow"] = (row) =>
    sql`
      INSERT OR IGNORE INTO t4_handoffs
        (id, kind, from_thread_id, from_title, to_thread_id, project_id, summary,
         created_at, updated_at, settled_at)
      VALUES (${row.id}, ${row.kind}, ${row.fromThreadId}, ${row.fromTitle}, ${row.toThreadId},
              ${row.projectId}, ${row.summary}, ${row.createdAt}, ${row.updatedAt},
              ${row.settledAt})
    `.pipe(Effect.asVoid);

  const addNotice: T4StoreShape["addNotice"] = Effect.fn("t4.T4Store.addNotice")(function* (
    messageId: Parameters<T4StoreShape["addNotice"]>[0],
  ) {
    const at = yield* nowIso;
    yield* sql`INSERT OR IGNORE INTO t4_notices (message_id, created_at) VALUES (${messageId}, ${at})`;
    yield* sql`
      DELETE FROM t4_notices WHERE message_id NOT IN (
        SELECT message_id FROM t4_notices ORDER BY created_at DESC LIMIT ${MAX_NOTICES}
      )
    `;
  });

  const noticeIds: T4StoreShape["noticeIds"] = (messageIds) =>
    messageIds.length === 0
      ? Effect.succeed(new Set<string>())
      : sql<{ readonly message_id: string }>`
          SELECT message_id FROM t4_notices WHERE ${sql.in("message_id", messageIds)}
        `.pipe(Effect.map((rows) => new Set(rows.map((row) => row.message_id))));

  const releaseManagers: T4StoreShape["releaseManagers"] = (ids) =>
    sql<{ readonly project_id: string; readonly thread_id: string }>`
      SELECT project_id, thread_id FROM t4_release_managers ${whereThreads(ids)}
    `.pipe(Effect.map((rows) => new Map(rows.map((row) => [row.project_id, row.thread_id]))));

  const threadRoles: T4StoreShape["threadRoles"] = (ids) =>
    sql<{ readonly thread_id: string; readonly role: string }>`
      SELECT thread_id, role FROM t4_thread_roles ${whereThreads(ids)}
    `.pipe(
      Effect.map(
        (rows) =>
          new Map(
            rows.flatMap((row) =>
              isSetRole(row.role) ? [[row.thread_id, row.role] as const] : [],
            ),
          ),
      ),
    );

  const setThreadRole: T4StoreShape["setThreadRole"] = Effect.fn("T4Store.setThreadRole")(
    function* (threadId: string, role: T4SetRole) {
      const at = DateTime.formatIso(DateTime.makeUnsafe(yield* Clock.currentTimeMillis));
      yield* sql`
        INSERT INTO t4_thread_roles (thread_id, role, updated_at) VALUES (${threadId}, ${role}, ${at})
        ON CONFLICT (thread_id) DO UPDATE SET role = excluded.role, updated_at = excluded.updated_at
      `;
    },
  );

  // The first launch of a thread names its parent; settled entries count too.
  const spawnParents: T4StoreShape["spawnParents"] = (ids) =>
    sql<{ readonly from_thread_id: string; readonly to_thread_id: string }>`
      SELECT from_thread_id, to_thread_id FROM t4_handoffs
      WHERE kind = 'spawn' ${ids === undefined ? sql`` : sql`AND ${sql.in("to_thread_id", ids)}`}
      ORDER BY created_at DESC
    `.pipe(
      Effect.map((rows) => new Map(rows.map((row) => [row.to_thread_id, row.from_thread_id]))),
    );

  const setReleaseManager: T4StoreShape["setReleaseManager"] = (projectId, threadId) =>
    sql.withTransaction(
      Effect.gen(function* () {
        yield* sql`
      INSERT INTO t4_release_managers (project_id, thread_id) VALUES (${projectId}, ${threadId})
      ON CONFLICT (project_id) DO UPDATE SET thread_id = excluded.thread_id
    `;
        yield* sql`UPDATE t4_release_queue SET dependency = json_set(dependency, '$.managerThreadId', ${threadId}, '$.id', lower(hex(randomblob(16))))
        WHERE project_id = ${projectId} AND state = 'held' AND dependency IS NOT NULL
        AND json_extract(dependency, '$.managerThreadId') != ${threadId}`;
      }),
    );

  const issueLinks: T4StoreShape["issueLinks"] = (ids) =>
    sql<IssueRow>`
      SELECT * FROM t4_issue_links ${whereThreads(typeof ids === "string" ? [ids] : ids)}
      ORDER BY linked_at
    `.pipe(Effect.map((rows) => rows.map(issueOf)));

  const issueLinksFor: T4StoreShape["issueLinksFor"] = (provider, identifier) =>
    sql<IssueRow>`
      SELECT * FROM t4_issue_links WHERE provider = ${provider} AND identifier = ${identifier}
      ORDER BY linked_at
    `.pipe(Effect.map((rows) => rows.map(issueOf)));

  const linkIssue: T4StoreShape["linkIssue"] = (link) =>
    sql<{ readonly identifier: string }>`
      INSERT INTO t4_issue_links (thread_id, provider, identifier, url, title, linked_at)
      VALUES (${link.threadId}, ${link.provider}, ${link.identifier}, ${link.url}, ${link.title},
              ${link.linkedAt})
      ON CONFLICT (thread_id, provider, identifier) DO NOTHING
      RETURNING identifier
    `.pipe(Effect.map((rows) => rows.length > 0));

  const transferLinearIssues: T4StoreShape["transferLinearIssues"] = Effect.fn(
    "T4Store.transferLinearIssues",
  )(function* ({ sourceThreadId, targetThreadId, forkedAt }) {
    if (sourceThreadId === targetThreadId) return;
    yield* sql.withTransaction(
      Effect.gen(function* () {
        yield* sql`
          INSERT INTO t4_issue_links (thread_id, provider, identifier, url, title, linked_at)
          SELECT ${targetThreadId}, provider, identifier, url, title, linked_at
          FROM t4_issue_links
          WHERE thread_id = ${sourceThreadId} AND provider = 'linear' AND linked_at <= ${forkedAt}
          ON CONFLICT (thread_id, provider, identifier) DO NOTHING
        `;
        yield* sql`
          DELETE FROM t4_issue_links
          WHERE thread_id = ${sourceThreadId} AND provider = 'linear' AND linked_at <= ${forkedAt}
        `;
      }),
    );
  });

  const unlinkIssue: T4StoreShape["unlinkIssue"] = (input) =>
    sql<{ readonly identifier: string }>`
      DELETE FROM t4_issue_links
      WHERE thread_id = ${input.threadId} AND provider = ${input.provider}
        AND identifier = ${input.identifier}
      RETURNING identifier
    `.pipe(Effect.map((rows) => rows.length > 0));

  const settleRequests: T4StoreShape["settleRequests"] = () =>
    sql<{ readonly thread_id: string; readonly requested_at: string }>`
      SELECT thread_id, requested_at FROM t4_settle_requests
    `.pipe(Effect.map((rows) => new Map(rows.map((row) => [row.thread_id, row.requested_at]))));

  const setSettleRequest: T4StoreShape["setSettleRequest"] = (threadId, at) =>
    sql`
      INSERT INTO t4_settle_requests (thread_id, requested_at) VALUES (${threadId}, ${at})
      ON CONFLICT (thread_id) DO UPDATE SET requested_at = excluded.requested_at
    `.pipe(Effect.asVoid);

  const clearSettleRequest: T4StoreShape["clearSettleRequest"] = (threadId) =>
    sql`DELETE FROM t4_settle_requests WHERE thread_id = ${threadId}`.pipe(Effect.asVoid);

  const keepOpen: T4StoreShape["keepOpen"] = () =>
    sql<{ readonly thread_id: string; readonly set_at: string; readonly set_by: string }>`
      SELECT thread_id, set_at, set_by FROM t4_keep_open
    `.pipe(
      Effect.map(
        (rows) =>
          new Map(
            rows.map((row) => [
              row.thread_id,
              { at: row.set_at, by: row.set_by === "agent" ? "agent" : "user" } as const,
            ]),
          ),
      ),
    );

  const setKeepOpen: T4StoreShape["setKeepOpen"] = (threadId, value) =>
    (value === null
      ? sql`DELETE FROM t4_keep_open WHERE thread_id = ${threadId}`
      : sql`
          INSERT INTO t4_keep_open (thread_id, set_at, set_by) VALUES (${threadId}, ${value.at}, ${value.by})
          ON CONFLICT (thread_id) DO UPDATE SET set_at = excluded.set_at, set_by = excluded.set_by
        `
    ).pipe(Effect.asVoid);

  const wakes: T4StoreShape["wakes"] = (threadId) =>
    (threadId === undefined
      ? sql<WakeRow>`SELECT * FROM t4_wakes ORDER BY due`
      : sql<WakeRow>`SELECT * FROM t4_wakes WHERE thread_id = ${threadId} ORDER BY due`
    ).pipe(Effect.map((rows) => rows.map(wakeOf)));

  const wake: T4StoreShape["wake"] = (id) =>
    sql<WakeRow>`SELECT * FROM t4_wakes WHERE id = ${id}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? undefined : wakeOf(rows[0]))),
    );

  const insertWake: T4StoreShape["insertWake"] = (w) =>
    (w.id === undefined
      ? sql<{ readonly id: number }>`
          INSERT INTO t4_wakes
            (thread_id, thread_title, by_thread_id, note, schedule_json, due, created_at, fired)
          VALUES (${w.threadId}, ${w.threadTitle}, ${w.byThreadId}, ${w.note},
                  ${JSON.stringify(w.schedule)}, ${w.due}, ${w.createdAt}, ${w.fired})
          RETURNING id
        `
      : sql<{ readonly id: number }>`
          INSERT OR IGNORE INTO t4_wakes
            (id, thread_id, thread_title, by_thread_id, note, schedule_json, due, created_at, fired)
          VALUES (${w.id}, ${w.threadId}, ${w.threadTitle}, ${w.byThreadId}, ${w.note},
                  ${JSON.stringify(w.schedule)}, ${w.due}, ${w.createdAt}, ${w.fired})
          RETURNING id
        `
    ).pipe(Effect.map((rows) => rows[0]?.id ?? w.id ?? 0));

  const updateWake: T4StoreShape["updateWake"] = (w) =>
    sql`
      UPDATE t4_wakes SET note = ${w.note}, schedule_json = ${JSON.stringify(w.schedule)},
        due = ${w.due}, fired = ${w.fired}, thread_title = ${w.threadTitle}
      WHERE id = ${w.id}
    `.pipe(Effect.asVoid);

  const deleteWake: T4StoreShape["deleteWake"] = (id) =>
    sql`DELETE FROM t4_wakes WHERE id = ${id}`.pipe(Effect.asVoid);

  const recentStalls: T4StoreShape["recentStalls"] = (threadId, sinceIso) =>
    sql<{ readonly at: string }>`
      SELECT at FROM t4_stalls WHERE thread_id = ${threadId} AND at >= ${sinceIso} ORDER BY at
    `.pipe(Effect.map((rows) => rows.map((row) => row.at)));

  const addStall: T4StoreShape["addStall"] = Effect.fn("t4.T4Store.addStall")(function* (
    threadId: Parameters<T4StoreShape["addStall"]>[0],
    at: Parameters<T4StoreShape["addStall"]>[1],
  ) {
    yield* sql`INSERT INTO t4_stalls (thread_id, at) VALUES (${threadId}, ${at})`;
    // Only the last day matters to the repeat window.
    yield* sql`DELETE FROM t4_stalls WHERE at < datetime(${at}, '-1 day')`;
  });

  const meta: T4StoreShape["meta"] = (key) =>
    sql<{ readonly value: string }>`SELECT value FROM t4_meta WHERE key = ${key}`.pipe(
      Effect.map((rows) => rows[0]?.value),
    );

  const releaseQueue: T4StoreShape["releaseQueue"] = (input) => {
    const project =
      input?.projectId === undefined ? sql`` : sql`AND project_id = ${input.projectId}`;
    const owner =
      input?.wakeThreadId !== undefined
        ? sql`AND (owner_thread_id = ${input.wakeThreadId} OR json_extract(dependency,'$.managerThreadId') = ${input.wakeThreadId})`
        : input?.ownerThreadId === undefined
          ? sql``
          : sql`AND owner_thread_id = ${input.ownerThreadId}`;
    const index = input?.ownerThreadId === undefined ? sql`INDEXED BY t4_release_recent` : sql``;
    const recent =
      input?.shippedSince === undefined
        ? sql``
        : sql`
      UNION ALL
      SELECT * FROM t4_release_queue ${index}
      WHERE state = 'shipped' AND shipped_at >= ${input.shippedSince} ${project} ${owner}
    `;
    return sql<ReleaseDbRow>`
      SELECT * FROM t4_release_queue WHERE state != 'shipped' ${project} ${owner}
      ${recent}
      ORDER BY queued_at, project_id, pr
    `.pipe(Effect.map((rows) => rows.map(releaseOf)));
  };

  const ownerReleases: T4StoreShape["ownerReleases"] = (shippedSince) =>
    sql<ReleaseDbRow>`
      SELECT * FROM t4_release_queue WHERE state != 'shipped' AND owner_thread_id IS NOT NULL
      UNION ALL
      SELECT queue.* FROM (
        SELECT project_id, pr, row_number() OVER (
          PARTITION BY owner_thread_id
          ORDER BY julianday(updated_at) DESC, queued_at, project_id, pr
        ) AS place
        FROM t4_release_queue INDEXED BY t4_release_recent
        WHERE state = 'shipped' AND shipped_at >= ${shippedSince} AND owner_thread_id IS NOT NULL
      ) AS newest
      JOIN t4_release_queue AS queue USING (project_id, pr)
      WHERE newest.place = 1
      ORDER BY queued_at, project_id, pr
    `.pipe(Effect.map((rows) => rows.map(releaseOf)));

  const releaseStates: T4StoreShape["releaseStates"] = (projectId, prs) =>
    sql<Pick<ReleaseDbRow, "pr" | "state">>`
      SELECT pr, state FROM t4_release_queue WHERE project_id = ${projectId} AND ${sql.in("pr", prs)}
    `.pipe(Effect.map((rows) => new Map(rows.map((row) => [Number(row.pr), row.state]))));

  const releaseHistory: T4StoreShape["releaseHistory"] = Effect.fn("T4Store.releaseHistory")(
    function* ({ projectId, before = "9999", limit }) {
      const project = projectId === undefined ? sql`` : sql`AND project_id = ${projectId}`;
      const shipped = sql`state = 'shipped' AND release_id IS NOT NULL ${project}`;
      // Only pre-upgrade rows need inference. A shared revision can span seconds;
      // a single old batch can contain different merge commits within one second.
      // Group before applying the cursor so the rest of a batch cannot reappear.
      const rows = yield* sql<{
        project_id: string;
        release_id: string;
        at: string;
        deployed_at: string | null;
        pr: number;
        issue: string | null;
        owner_thread_id: string | null;
      }>`
        WITH revisions AS (
          SELECT project_id, pr, issue, owner_thread_id,
            max(strftime('%Y-%m-%dT%H:%M:%fZ', shipped_at)) OVER (
              PARTITION BY project_id, CASE
                WHEN length(commit_sha) BETWEEN 7 AND 40 AND commit_sha NOT GLOB '*[^0-9a-fA-F]*'
                THEN lower(commit_sha) ELSE pr END
            ) AS stamp
          FROM t4_release_queue INDEXED BY t4_release_legacy
          WHERE state = 'shipped' AND release_id IS NULL AND shipped_at IS NOT NULL ${project}
        ), legacy AS (
          SELECT project_id, pr, issue, owner_thread_id, 'legacy:' || substr(stamp, 1, 19) AS release_id,
            max(stamp) OVER (PARTITION BY project_id, substr(stamp, 1, 19)) AS at
          FROM revisions
        ), times AS (
          SELECT coalesce(deployed_at, shipped_at) AS at FROM t4_release_queue
          WHERE ${shipped} AND coalesce(deployed_at, shipped_at) < ${before}
          UNION
          SELECT at FROM legacy WHERE at < ${before}
          ORDER BY at DESC LIMIT ${limit + 1}
        )
        SELECT project_id, release_id, coalesce(deployed_at, shipped_at) AS at, deployed_at,
          pr, issue, owner_thread_id
        FROM t4_release_queue
        WHERE ${shipped} AND coalesce(deployed_at, shipped_at) IN times
        UNION ALL
        SELECT project_id, release_id, at, NULL, pr, issue, owner_thread_id
        FROM legacy WHERE at IN times
        ORDER BY at DESC, project_id, release_id, pr
      `;
      const releases: Array<Release> = [];
      for (const row of rows) {
        const last = releases.at(-1);
        if (releases.length >= limit && last?.at !== row.at) return { releases, hasMore: true };
        // GitHub keeps the run id on a re-run. A second deployment at a
        // different time must remain distinct even when both fit on one page.
        const id = `${row.project_id}:${row.release_id}:${row.at}`;
        const item = { pr: Number(row.pr), issue: row.issue, ownerThreadId: row.owner_thread_id };
        if (last?.id === id) last.items.push(item);
        else
          releases.push({
            id,
            projectId: row.project_id,
            at: row.at,
            confirmed: row.deployed_at === null,
            items: [item],
          });
      }
      return { releases, hasMore: false };
    },
  );

  const resultKey = ({ projectId, pr }: ReleaseKey) => `release-result:${projectId}:${pr};`;
  const eventKey = (projectId: string, event: string) =>
    `release-event:${encodeIds([projectId, event])}`;
  const releaseOutcome: T4StoreShape["releaseOutcome"] = Effect.fn("T4Store.releaseOutcome")(
    function* (key) {
      const state = (yield* releaseStates(key.projectId, [key.pr])).get(key.pr);
      if (state !== undefined) return state === "shipped" ? state : undefined;
      const result = yield* meta(resultKey(key));
      return result === "shipped" || result === "dropped" ? result : undefined;
    },
  );

  const clearReleaseEvent: T4StoreShape["clearReleaseEvent"] = (projectId, event) =>
    sql.withTransaction(
      Effect.gen(function* () {
        const at = yield* nowIso;
        yield* sql`INSERT OR IGNORE INTO t4_meta(key,value) VALUES (${eventKey(projectId, event)},${at})`;
        yield* sql`UPDATE t4_release_queue SET updated_at = ${at},
        dependency = json_set(dependency, '$.resolvedAt', ${at}, '$.outcome', 'cleared')
        WHERE project_id = ${projectId} AND state = 'held'
        AND json_extract(dependency,'$.blockedBy.event') = ${event}
        AND json_extract(dependency,'$.outcome') IS NULL`;
      }),
    );

  const waitForRelease: T4StoreShape["waitForRelease"] = (waiter) =>
    sql.withTransaction(
      Effect.gen(function* () {
        const result = yield* releaseOutcome(waiter);
        if (!result) yield* addReleaseWaiter(waiter);
        else yield* removeReleaseWaiter(waiter);
        return result;
      }),
    );

  const resolveRelease = Effect.fn("T4Store.resolveRelease")(function* (
    key: ReleaseKey,
    state: "shipped" | "dropped",
    at: string,
    row: T4ReleaseRow | undefined,
    notice: Notice | undefined,
  ) {
    // A watched PR may never have had a queue row. A drop removes its row.
    if (!row || state === "dropped") yield* setMeta(resultKey(key), state);
    yield* sql`DELETE FROM t4_meta WHERE key = ${releaseWatchKey(key)}`;
    yield* sql`UPDATE t4_release_queue SET updated_at = ${at},
      dependency = json_set(dependency, '$.resolvedAt', ${at}, '$.outcome', ${state})
      WHERE state = 'held' AND state != 'shipped'
        AND json_extract(dependency,'$.blockedBy.project') = ${key.projectId}
        AND json_extract(dependency,'$.blockedBy.pr') = ${key.pr}
        AND json_extract(dependency,'$.outcome') IS NULL`;
    // A silent manual record skips the owner broadcast. Explicit subscriptions still resolve.
    const owner = notice ? (row?.ownerThreadId ?? null) : null;
    yield* sql`INSERT OR REPLACE INTO t4_release_notices
      (project_id, pr, thread_id, batch, state, owner, at, title, note, sender, body)
      SELECT ${key.projectId}, ${key.pr}, recipient, ${notice?.batch ?? (yield* newId)}, ${state},
        recipient IS ${owner}, ${at}, ${row?.title ?? null},
        ${row?.note ?? null}, ${notice?.sender ?? null}, ${notice?.body ?? null}
        FROM (SELECT ${owner} AS recipient
          UNION SELECT thread_id FROM t4_release_waiters
            WHERE project_id = ${key.projectId} AND pr = ${key.pr})
        WHERE recipient IS NOT NULL`;
  });

  // A waiter registered after a prior version recorded the shipment still needs a wake.
  const reconcileReleaseWaiters = sql`INSERT OR IGNORE INTO t4_release_notices
    (project_id,pr,thread_id,batch,state,owner,at,title,note)
    SELECT w.project_id,w.pr,w.thread_id,lower(hex(randomblob(16))),'shipped',0,
           q.updated_at,q.title,q.note
      FROM t4_release_waiters w CROSS JOIN t4_release_queue q
      WHERE q.project_id=w.project_id AND q.pr=w.pr AND q.state='shipped'`.pipe(Effect.asVoid);

  const pendingReleaseNotices: T4StoreShape["pendingReleaseNotices"] = (batch) =>
    sql<ReleaseNotice>`SELECT project_id AS projectId, pr, thread_id AS threadId, batch,
      state, owner, at, title, note, sender, body FROM t4_release_notices
      ${batch === undefined ? sql`` : sql`WHERE batch = ${batch}`}
      ORDER BY owner DESC, at, project_id, pr`;

  const finishReleaseNotices: T4StoreShape["finishReleaseNotices"] = (rows, manager) =>
    sql.withTransaction(
      Effect.gen(function* () {
        for (const row of rows) {
          const done = yield* sql`DELETE FROM t4_release_notices WHERE batch = ${row.batch}
          AND project_id = ${row.projectId} AND pr = ${row.pr} AND thread_id = ${row.threadId}
          RETURNING pr`;
          if (!done.length) continue;
          yield* sql`DELETE FROM t4_release_waiters WHERE project_id = ${row.projectId}
          AND pr = ${row.pr} AND thread_id = ${row.threadId}`;
          if (row.owner && manager) {
            yield* sql`UPDATE t4_handoffs SET settled_at = ${yield* nowIso}
            WHERE from_thread_id = ${row.threadId} AND to_thread_id = ${manager}
              AND settled_at IS NULL AND coalesce(updated_at, created_at) <= ${row.at}
              AND NOT EXISTS (SELECT 1 FROM t4_release_queue WHERE project_id = ${row.projectId}
                AND owner_thread_id = ${row.threadId} AND state != 'shipped'
                AND (updated_at >= t4_handoffs.created_at OR state IN ('queued', 'staging', 'held', 'failed')))
              AND NOT EXISTS (SELECT 1 FROM t4_release_notices WHERE project_id = ${row.projectId}
                AND thread_id = ${row.threadId} AND owner = 1)`;
          }
        }
      }),
    );

  const writeRelease = (
    update: T4ReleaseUpdate,
    decide: (existing: T4ReleaseRow | undefined, at: string) => T4ReleaseRow,
  ) =>
    sql.withTransaction(
      Effect.gen(function* () {
        const at = update.at ?? (yield* nowIso);
        const found = yield* sql<ReleaseDbRow>`
          SELECT * FROM t4_release_queue WHERE project_id = ${update.projectId} AND pr = ${update.pr}
        `;
        const existing = found[0] === undefined ? undefined : releaseOf(found[0]);
        let row = decide(existing, at);
        if (update.observed !== undefined) {
          if (update.observed === null && !existing) {
            if (!(yield* releaseOutcome(update)))
              yield* resolveRelease(update, "shipped", at, undefined, update.notice);
            return row;
          }
          if (
            !existing ||
            !update.observed ||
            existing.state === "held" ||
            existing.state !== update.observed.state ||
            existing.updatedAt !== update.observed.updatedAt ||
            existing.ownerThreadId !== update.observed.ownerThreadId
          )
            return existing ?? row;
        }
        const request = update.dependency;
        if (request && row.state === "held") {
          const prev = existing?.dependency;
          const blocker = request.blockedBy;
          if (
            prev &&
            prev.managerThreadId === request.managerThreadId &&
            existing?.ownerThreadId === row.ownerThreadId &&
            encodeBlocker(prev.blockedBy) === encodeBlocker(blocker)
          ) {
            // Rewording nextAction or refreshing a note on the same blocker keeps the
            // original dependency id, clock, and resolved outcome so the 2h guard cannot loop (AI-500).
            row = {
              ...row,
              dependency:
                prev.nextAction === request.nextAction
                  ? prev
                  : { ...prev, nextAction: request.nextAction },
            };
          } else {
            const outcome =
              "pr" in blocker
                ? yield* releaseOutcome({ projectId: blocker.project, pr: blocker.pr })
                : (yield* meta(eventKey(row.projectId, blocker.event)))
                  ? ("cleared" as const)
                  : undefined;
            row = {
              ...row,
              dependency: {
                ...request,
                id: yield* newId,
                since: at,
                ...(outcome ? { outcome, resolvedAt: at } : {}),
              },
            };
          }
        }
        if (existing?.state !== row.state || existing.ownerThreadId !== row.ownerThreadId) {
          yield* sql`DELETE FROM t4_release_notices WHERE project_id = ${row.projectId} AND pr = ${row.pr}
            ${existing?.state === row.state ? sql`AND owner = 1` : sql``}`;
          yield* sql`DELETE FROM t4_meta WHERE key = ${resultKey(row)}`;
        }
        // A repeated release report can correct the issue or owner, but cannot
        // move a shipped PR into another batch or replace a run with a confirmation.
        const shipment =
          row.state !== "shipped"
            ? undefined
            : found[0]?.state === "shipped"
              ? { releaseId: found[0].release_id, deployedAt: found[0].deployed_at }
              : update;
        yield* sql`
          INSERT OR REPLACE INTO t4_release_queue
            (project_id, pr, title, owner_thread_id, owner_title, issue, state, commit_sha, note,
             queued_at, merged_at, staged_at, shipped_at, updated_at, release_id, deployed_at, deployed_sha, dependency, user_pause)
          VALUES (${row.projectId}, ${row.pr}, ${row.title}, ${row.ownerThreadId}, ${row.ownerTitle},
                  ${row.issue}, ${row.state}, ${row.commitSha}, ${row.note}, ${row.queuedAt},
                  ${row.mergedAt}, ${row.stagedAt}, ${row.shippedAt}, ${row.updatedAt},
                  ${row.releaseId ?? null}, ${shipment?.deployedAt ?? null}, ${row.deployedSha ?? null},
                  ${row.dependency ? encodeDependency(row.dependency) : null},
                  ${row.userPause ? 1 : 0})
        `;
        if (
          row.state === "shipped" &&
          (existing?.state !== "shipped" || existing.ownerThreadId !== row.ownerThreadId)
        ) {
          yield* resolveRelease(row, "shipped", at, row, update.notice);
        }
        return row;
      }),
    );

  const updateRelease: T4StoreShape["updateRelease"] = (update) =>
    writeRelease(update, (existing, at) => applyReleaseUpdate(existing, update, at));

  const dropRelease: T4StoreShape["dropRelease"] = (key) =>
    sql.withTransaction(
      Effect.gen(function* () {
        const rows = yield* sql<ReleaseDbRow>`DELETE FROM t4_release_queue
        WHERE project_id = ${key.projectId} AND pr = ${key.pr} AND ${key.observedAbsent ? 0 : 1}
        RETURNING *`;
        if (!rows[0]) {
          if (
            (yield* releaseOutcome(key)) ||
            (yield* releaseStates(key.projectId, [key.pr])).has(key.pr)
          )
            return undefined;
          if (!key.observedAbsent) {
            const waiting = yield* sql`SELECT 1 FROM t4_release_waiters
              WHERE project_id = ${key.projectId} AND pr = ${key.pr}
              UNION ALL SELECT 1 FROM t4_release_queue WHERE state = 'held' AND state != 'shipped'
              AND json_extract(dependency, '$.blockedBy.project') = ${key.projectId}
              AND json_extract(dependency, '$.blockedBy.pr') = ${key.pr}
              AND json_extract(dependency, '$.outcome') IS NULL LIMIT 1`;
            if (!waiting.length) return undefined;
          }
        }
        const at = yield* nowIso;
        const removed = rows[0] ? releaseOf(rows[0]) : undefined;
        yield* sql`DELETE FROM t4_release_notices WHERE project_id = ${key.projectId} AND pr = ${key.pr}`;
        yield* resolveRelease(
          key,
          "dropped",
          at,
          removed ? { ...removed, note: key.note ?? removed.note } : undefined,
          key.notice,
        );
        return (
          removed ??
          applyReleaseUpdate(
            undefined,
            { projectId: key.projectId, pr: key.pr, note: key.note },
            at,
          )
        );
      }),
    );

  const queueRelease: T4StoreShape["queueRelease"] = (update) =>
    writeRelease(update, (existing, at) =>
      existing === undefined || existing.state === "shipped" || existing.state === "failed"
        ? applyReleaseUpdate(existing, { ...update, state: "queued" }, at)
        : applyReleaseUpdate(
            existing,
            {
              projectId: update.projectId,
              pr: update.pr,
              ...(existing.ownerThreadId === null
                ? { ownerThreadId: update.ownerThreadId, ownerTitle: update.ownerTitle }
                : {}),
              ...(existing.issue === null ? { issue: update.issue } : {}),
              ...(existing.title === null ? { title: update.title } : {}),
            },
            at,
          ),
    );

  const addReleaseWaiter: T4StoreShape["addReleaseWaiter"] = Effect.fn("T4Store.addReleaseWaiter")(
    function* (waiter) {
      const at = yield* nowIso;
      const rows = yield* sql<{ readonly pr: number }>`
        INSERT OR IGNORE INTO t4_release_waiters (project_id, pr, thread_id, created_at)
        VALUES (${waiter.projectId}, ${waiter.pr}, ${waiter.threadId}, ${at})
        RETURNING pr
      `;
      return rows.length > 0;
    },
  );

  const removeReleaseWaiter: T4StoreShape["removeReleaseWaiter"] = (waiter) =>
    sql.withTransaction(
      Effect.gen(function* () {
        yield* sql`DELETE FROM t4_release_notices WHERE owner = 0
        AND project_id = ${waiter.projectId} AND pr = ${waiter.pr} AND thread_id = ${waiter.threadId}`;
        return yield* sql<{ readonly pr: number }>`
      DELETE FROM t4_release_waiters
      WHERE project_id = ${waiter.projectId} AND pr = ${waiter.pr} AND thread_id = ${waiter.threadId}
      RETURNING pr
    `.pipe(Effect.map((rows) => rows.length > 0));
      }),
    );

  const releaseWaiters: T4StoreShape["releaseWaiters"] = (filter) =>
    sql<{ readonly project_id: string; readonly pr: number; readonly thread_id: string }>`
      SELECT project_id, pr, thread_id FROM t4_release_waiters
      WHERE (${filter.projectId ?? null} IS NULL OR project_id = ${filter.projectId ?? null})
        AND (${filter.pr ?? null} IS NULL OR pr = ${filter.pr ?? null})
        AND (${filter.threadId ?? null} IS NULL OR thread_id = ${filter.threadId ?? null})
      ORDER BY created_at
    `.pipe(
      Effect.map((rows) =>
        rows.map((row) => ({
          projectId: row.project_id,
          pr: Number(row.pr),
          threadId: row.thread_id,
        })),
      ),
    );

  interface ToolCallRow {
    readonly id: string;
    readonly thread_id: string;
    readonly tool: string;
    readonly summary: string;
    readonly started_at: string;
    readonly finished_at: string | null;
    readonly result: string | null;
    readonly boot: string;
  }
  const toolCallOf = (row: ToolCallRow): T4ToolCall => ({
    id: row.id,
    threadId: row.thread_id,
    tool: row.tool,
    summary: row.summary,
    startedAt: row.started_at,
    finishedAt: row.finished_at,
    result: row.result,
    current: row.boot === BOOT_ID,
  });

  const startToolCall: T4StoreShape["startToolCall"] = Effect.fn("T4Store.startToolCall")(
    function* (call) {
      const now = yield* DateTime.now;
      const at = DateTime.formatIso(now);
      yield* sql`
        INSERT OR REPLACE INTO t4_tool_calls (id, thread_id, tool, summary, boot, started_at)
        VALUES (${call.id}, ${call.threadId}, ${call.tool}, ${call.summary}, ${BOOT_ID}, ${at})
      `;
      // Kept a day: long enough for a retry with the same clientRequestId.
      const dayAgo = DateTime.formatIso(DateTime.subtract(now, { days: 1 }));
      yield* sql`DELETE FROM t4_tool_calls WHERE started_at < ${dayAgo}`;
    },
  );

  const finishToolCall: T4StoreShape["finishToolCall"] = Effect.fn("T4Store.finishToolCall")(
    function* (id, result) {
      const at = yield* nowIso;
      yield* sql`UPDATE t4_tool_calls SET finished_at = ${at}, result = ${result} WHERE id = ${id}`;
    },
  );

  const toolCall: T4StoreShape["toolCall"] = (id) =>
    sql<ToolCallRow>`SELECT * FROM t4_tool_calls WHERE id = ${id}`.pipe(
      Effect.map((rows) => (rows[0] === undefined ? undefined : toolCallOf(rows[0]))),
    );

  const takeRestartToolCalls: T4StoreShape["takeRestartToolCalls"] = (threadId) =>
    sql.withTransaction(
      Effect.gen(function* () {
        const now = yield* DateTime.now;
        const at = DateTime.formatIso(now);
        const since = DateTime.formatIso(DateTime.subtract(now, { minutes: 30 }));
        const rows = yield* sql<ToolCallRow>`
          SELECT * FROM t4_tool_calls
          WHERE thread_id = ${threadId} AND boot != ${BOOT_ID}
            AND started_at >= ${since}
          ORDER BY started_at
        `;
        // Re-owned by this process: told once, still found by a retry's key.
        yield* sql`
          UPDATE t4_tool_calls
          SET finished_at = COALESCE(finished_at, ${at}),
              result = COALESCE(result, ${CUT_RESULT}),
              boot = ${BOOT_ID}
          WHERE thread_id = ${threadId} AND boot != ${BOOT_ID}
        `;
        return rows.map(toolCallOf);
      }),
    );

  const setMeta: T4StoreShape["setMeta"] = (key, value) =>
    sql`
      INSERT INTO t4_meta (key, value) VALUES (${key}, ${value})
      ON CONFLICT (key) DO UPDATE SET value = excluded.value
    `.pipe(Effect.asVoid);

  const metaValues: T4StoreShape["metaValues"] = (keys) =>
    sql<{
      key: string;
      value: string;
    }>`SELECT key, value FROM t4_meta WHERE ${sql.in("key", keys)}`.pipe(
      Effect.map((rows) => new Map(rows.map(({ key, value }) => [key, value]))),
    );

  const metaByPrefix: T4StoreShape["metaByPrefix"] = (prefix) => {
    if (prefix.length === 0) {
      return sql<{ readonly key: string; readonly value: string }>`
        SELECT key, value FROM t4_meta
      `.pipe(Effect.map((rows) => new Map(rows.map(({ key, value }) => [key, value]))));
    }
    const lastCode = prefix.charCodeAt(prefix.length - 1);
    const query =
      lastCode < 0x7f
        ? sql<{ readonly key: string; readonly value: string }>`
            SELECT key, value FROM t4_meta
            WHERE key >= ${prefix}
              AND key < ${prefix.slice(0, -1) + String.fromCharCode(lastCode + 1)}
          `
        : sql<{ readonly key: string; readonly value: string }>`
            SELECT key, value FROM t4_meta
            WHERE substr(key, 1, length(${prefix})) = ${prefix}
          `;
    return query.pipe(Effect.map((rows) => new Map(rows.map(({ key, value }) => [key, value]))));
  };

  const deleteMeta: T4StoreShape["deleteMeta"] = (keyPrefix) =>
    sql`DELETE FROM t4_meta WHERE substr(key, 1, ${keyPrefix.length}) = ${keyPrefix}`.pipe(
      Effect.asVoid,
    );

  const roles: T4StoreShape["roles"] = (ids) =>
    sql<{
      readonly id: string;
      readonly kind: string;
      readonly title: string;
      readonly project_id: string;
      readonly thread_id: string | null;
      readonly enabled: number;
      readonly config_json: string;
      readonly created_at: string;
      readonly updated_at: string;
    }>`SELECT * FROM t4_roles ${whereThreads(ids)} ORDER BY created_at`.pipe(
      Effect.map((rows) =>
        rows.map((row): T4RoleRow => ({
          id: row.id,
          kind: row.kind,
          title: row.title,
          projectId: row.project_id,
          threadId: row.thread_id,
          enabled: row.enabled === 1,
          configJson: row.config_json,
          createdAt: row.created_at,
          updatedAt: row.updated_at,
        })),
      ),
    );

  const upsertRole: T4StoreShape["upsertRole"] = (row) =>
    sql`
      INSERT INTO t4_roles (id, kind, title, project_id, thread_id, enabled, config_json, created_at, updated_at)
      VALUES (${row.id}, ${row.kind}, ${row.title}, ${row.projectId}, ${row.threadId},
        ${row.enabled ? 1 : 0}, ${row.configJson}, ${row.createdAt}, ${row.updatedAt})
      ON CONFLICT (id) DO UPDATE SET kind = excluded.kind, title = excluded.title,
        project_id = excluded.project_id, thread_id = excluded.thread_id, enabled = excluded.enabled,
        config_json = excluded.config_json, updated_at = excluded.updated_at
    `.pipe(Effect.asVoid);

  const deleteRole: T4StoreShape["deleteRole"] = (id) =>
    sql`DELETE FROM t4_roles WHERE id = ${id}`.pipe(Effect.asVoid);

  const coldArchive: T4StoreShape["coldArchive"] = (threadId) =>
    sql<{
      readonly thread_id: string;
      readonly archive_path: string;
      readonly sha256: string;
      readonly turn_item_count: number;
      readonly node_count: number;
      readonly position_count: number;
      readonly archived_at: string;
      readonly restored_at: string | null;
    }>`SELECT * FROM t4_cold_archives WHERE thread_id = ${threadId} LIMIT 1`.pipe(
      Effect.map((rows) => {
        const row = rows[0];
        if (row === undefined) return null;
        return {
          threadId: row.thread_id,
          archivePath: row.archive_path,
          sha256: row.sha256,
          turnItemCount: row.turn_item_count,
          nodeCount: row.node_count,
          positionCount: row.position_count,
          archivedAt: row.archived_at,
          restoredAt: row.restored_at,
        } satisfies T4ColdArchiveRow;
      }),
    );

  const activeColdArchiveThreadIds: T4StoreShape["activeColdArchiveThreadIds"] = () =>
    sql<{ readonly thread_id: string }>`
      SELECT thread_id FROM t4_cold_archives WHERE restored_at IS NULL
    `.pipe(Effect.map((rows) => new Set(rows.map((row) => row.thread_id))));

  const recentlyRestoredColdArchiveThreadIds: T4StoreShape["recentlyRestoredColdArchiveThreadIds"] =
    (cutoffIso) =>
      sql<{ readonly thread_id: string }>`
      SELECT thread_id
      FROM t4_cold_archives
      WHERE restored_at IS NOT NULL
        AND julianday(restored_at) > julianday(${cutoffIso})
    `.pipe(Effect.map((rows) => new Set(rows.map((row) => row.thread_id))));

  const recordColdArchive: T4StoreShape["recordColdArchive"] = (row) =>
    sql`
      INSERT INTO t4_cold_archives (
        thread_id, archive_path, sha256, turn_item_count,
        node_count, position_count, archived_at, restored_at
      )
      VALUES (
        ${row.threadId}, ${row.archivePath}, ${row.sha256}, ${row.turnItemCount},
        ${row.nodeCount}, ${row.positionCount}, ${row.archivedAt}, NULL
      )
      ON CONFLICT (thread_id) DO UPDATE SET
        archive_path = excluded.archive_path,
        sha256 = excluded.sha256,
        turn_item_count = excluded.turn_item_count,
        node_count = excluded.node_count,
        position_count = excluded.position_count,
        archived_at = excluded.archived_at,
        restored_at = NULL
    `.pipe(Effect.asVoid);

  const markColdArchiveRestored: T4StoreShape["markColdArchiveRestored"] = (threadId, restoredAt) =>
    sql`
      UPDATE t4_cold_archives
      SET restored_at = ${restoredAt}
      WHERE thread_id = ${threadId} AND restored_at IS NULL
    `.pipe(Effect.asVoid);

  const isMissingTableError = (error: StoreError): boolean => {
    const reason = error.reason as
      | { readonly cause?: unknown; readonly message?: unknown }
      | undefined;
    const candidates = [
      error.message,
      reason?.message,
      reason?.cause instanceof Error ? reason.cause.message : reason?.cause,
      error.cause instanceof Error ? error.cause.message : error.cause,
    ];
    return candidates.some((part) => typeof part === "string" && part.includes("no such table"));
  };

  const sessionBoxOwners: T4StoreShape["sessionBoxOwners"] = () =>
    sql<{
      readonly box_id: string;
      readonly thread_id: string;
      readonly project_id: string;
    }>`SELECT box_id, thread_id, project_id FROM t4_session_boxes`.pipe(
      Effect.map(
        (rows) =>
          new Map<string, T4SessionBoxOwner>(
            rows.map((row) => [row.box_id, { threadId: row.thread_id, projectId: row.project_id }]),
          ),
      ),
      // Tolerate older test DBs that predate Migration0013 (t4_session_boxes).
      Effect.catchIf(isMissingTableError, () =>
        Effect.succeed(new Map<string, T4SessionBoxOwner>()),
      ),
    );

  return T4Store.of({
    openHandoffs,
    allHandoffs,
    recordHandoff,
    settleHandoffs,
    insertHandoffRow,
    addNotice,
    noticeIds,
    releaseManagers,
    threadRoles,
    setThreadRole,
    spawnParents,
    setReleaseManager,
    issueLinks,
    issueLinksFor,
    linkIssue,
    transferLinearIssues,
    unlinkIssue,
    settleRequests,
    setSettleRequest,
    clearSettleRequest,
    keepOpen,
    setKeepOpen,
    wakes,
    wake,
    insertWake,
    updateWake,
    deleteWake,
    recentStalls,
    addStall,
    releaseQueue,
    ownerReleases,
    releaseStates,
    releaseHistory,
    releaseOutcome,
    clearReleaseEvent,
    waitForRelease,
    reconcileReleaseWaiters,
    pendingReleaseNotices,
    finishReleaseNotices,
    updateRelease,
    dropRelease,
    queueRelease,
    addReleaseWaiter,
    removeReleaseWaiter,
    releaseWaiters,
    startToolCall,
    finishToolCall,
    toolCall,
    takeRestartToolCalls,
    meta,
    metaValues,
    metaByPrefix,
    setMeta,
    deleteMeta,
    roles,
    upsertRole,
    deleteRole,
    coldArchive,
    activeColdArchiveThreadIds,
    recentlyRestoredColdArchiveThreadIds,
    recordColdArchive,
    markColdArchiveRestored,
    sessionBoxOwners,
  });
});

export const layer = Layer.effect(T4Store, make);
