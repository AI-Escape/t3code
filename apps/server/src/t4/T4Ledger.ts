/**
 * t4 fork: the handoff ledger and release-manager registry - who owes whom an
 * answer, and which thread is each project's release manager.
 *
 * Behaviour contract: `record_handoff`, `settle_owed`, `requester_closed`,
 * `rm_threads`, `find_rm` and `cmd_owed` in t4's `t3agents.py`.
 */
import { type OrchestrationV2ThreadShell, type ProjectId, ThreadId } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";

import type { ShellSnapshotOptions } from "../orchestration-v2/ProjectionStore.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as T4Config from "./T4Config.ts";
import * as T4Store from "./T4Store.ts";
import { activeThreadRoleFor, registerActiveThreadRole } from "./roleInstructions.ts";
import { isRetired, isSettled, lastActivityMs } from "./T4Threads.ts";

type Shell = OrchestrationV2ThreadShell;

export type T4WorldSnapshotOptions = Pick<
  ShellSnapshotOptions,
  | "location"
  | "projectId"
  | "unsettledOnly"
  | "activityCandidatesOnly"
  | "excludeSubagents"
  | "pendingRuntimeRequestOnly"
  | "titlePrefix"
  | "worktreePath"
  | "threadIds"
>;

export interface T4WorldOptions extends T4WorldSnapshotOptions {
  /** Include archived threads (only when explicitly needed; omitted defaults to active). */
  readonly includeArchived?: boolean;
}

export interface T4WorldOpenHandoffsOptions {
  /** Include archived threads referenced by open handoffs (e.g. archived-handoff reconciliation). */
  readonly includeArchived?: boolean;
  /** Additional threads to load alongside open-handoff participants. */
  readonly extraThreadIds?: ReadonlyArray<ThreadId>;
  /** Narrow open handoffs to this project (plus any entry touching `extraThreadIds`). */
  readonly projectId?: ProjectId;
}

/**
 * `requester_closed()`: a debt is void once the thread that asked is settled,
 * archived or gone - nothing can act on the answer, and it must not block the
 * owner's settle.
 */
function requesterClosed(
  entry: Pick<T4Store.T4Handoff, "fromThreadId">,
  byId: ReadonlyMap<string, Shell>,
): boolean {
  const from = byId.get(entry.fromThreadId);
  return (
    from === undefined || from.deletedAt !== null || from.archivedAt !== null || isSettled(from)
  );
}

/** A target that is archived or deleted cannot receive or answer a handoff (AI-232). */
function targetClosed(
  entry: Pick<T4Store.T4Handoff, "toThreadId">,
  byId: ReadonlyMap<string, Shell>,
): boolean {
  const to = byId.get(entry.toThreadId);
  return to === undefined || to.deletedAt !== null || to.archivedAt !== null;
}

/** Open entries that still bind someone. */
function liveEntries(
  entries: ReadonlyArray<T4Store.T4Handoff>,
  byId: ReadonlyMap<string, Shell>,
): ReadonlyArray<T4Store.T4Handoff> {
  return entries.filter(
    (entry) =>
      entry.settledAt === null && !requesterClosed(entry, byId) && !targetClosed(entry, byId),
  );
}

/** The standing role a thread holds (AI-140), if any. */
export const standingRoleOf = (world: T4World, threadId: string): T4StandingRole | undefined =>
  world.standingRoles?.get(threadId);

export interface T4ThreadLedgerFacts {
  readonly isReleaseManager: boolean;
  /** Live entries this thread owes (open handoffs to it). */
  readonly owes: number;
  /** Live entries owed to this thread (open handoffs from it). */
  readonly owedBy: number;
}

/** A thread that is an enabled standing role's (AI-140). */
export interface T4StandingRole {
  readonly roleId: string;
  readonly kind: string;
  readonly title: string;
}

export interface T4World {
  readonly threads: ReadonlyArray<Shell>;
  /** Also includes off-page counterparts for checking whether handoffs still count. */
  readonly byId: ReadonlyMap<string, Shell>;
  readonly releaseManagers: ReadonlySet<string>;
  /** Thread id -> its standing role (AI-140); absent in older fixtures. */
  readonly standingRoles?: ReadonlyMap<string, T4StandingRole>;
  readonly open: ReadonlyArray<T4Store.T4Handoff>;
  readonly live: ReadonlyArray<T4Store.T4Handoff>;
}

export interface T4LedgerShape {
  /**
   * Active threads by default (never archived unless `includeArchived: true` or `location: "archive"`
   * is passed). With an explicit shell list or filter options, missing active counterparts of open
   * handoffs are hydrated so `live` and `facts()` stay accurate for every loaded thread.
   */
  readonly world: (
    selectedOrOptions?: ReadonlyArray<Shell> | T4WorldOptions,
  ) => Effect.Effect<T4World, T4LedgerError>;
  /**
   * Loads only threads referenced by open handoffs (plus optional `extraThreadIds`).
   * Makes zero `getShellSnapshot` calls when no threads need loading.
   */
  readonly worldForOpenHandoffs: (
    options?: T4WorldOpenHandoffsOptions,
  ) => Effect.Effect<T4World, T4LedgerError>;
  readonly isReleaseManager: (world: T4World, thread: Pick<Shell, "id" | "title">) => boolean;
  /** `find_rm()`: the project's release manager, recording a title-matched one. */
  readonly findReleaseManager: (
    world: T4World,
    projectId: string,
    includeRetired: boolean,
  ) => Effect.Effect<Shell | undefined, T4LedgerError>;
  readonly facts: (world: T4World, threadId: string) => T4ThreadLedgerFacts;
}

export class T4LedgerError extends Schema.TaggedError<T4LedgerError>()("T4LedgerError", {
  cause: Schema.Defect(),
}) {
  override get message(): string {
    return "t4 ledger unavailable";
  }
}

export class T4Ledger extends Context.Service<T4Ledger, T4LedgerShape>()("t3/t4/T4Ledger") {}

const standingRolesMap = (roles: ReadonlyArray<T4Store.T4RoleRow>) =>
  new Map(
    roles.flatMap((role) =>
      role.enabled && role.threadId !== null
        ? [[role.threadId, { roleId: role.id, kind: role.kind, title: role.title }] as const]
        : [],
    ),
  );

const make = Effect.gen(function* () {
  const store = yield* T4Store.T4Store;
  const config = yield* T4Config.T4ServerConfig;
  const threadManagement = yield* ThreadManagementService.ThreadManagementService;
  const fail = (cause: unknown) => new T4LedgerError({ cause });

  // Only direct counterparts affect open-handoff liveness. An absent or archived peer
  // voids the entry, while a settled recipient can still owe an answer.
  /* Shares the enclosing world span. */
  const hydrateMissingPeers = Effect.fnUntraced(function* (
    open: ReadonlyArray<T4Store.T4Handoff>,
    byId: Map<string, Shell>,
  ) {
    const missing = new Set<ThreadId>();
    for (const entry of open) {
      if (!byId.has(entry.fromThreadId) && !targetClosed(entry, byId)) {
        missing.add(ThreadId.make(entry.fromThreadId));
      }
      if (!byId.has(entry.toThreadId) && !requesterClosed(entry, byId)) {
        missing.add(ThreadId.make(entry.toThreadId));
      }
    }
    if (missing.size === 0) return;
    const peers = yield* threadManagement.getShellSnapshot({
      location: "active",
      threadIds: [...missing],
    });
    for (const peer of peers.threads) {
      if (peer.deletedAt === null) byId.set(peer.id, peer);
    }
  });

  const isShellSelection = (
    value: ReadonlyArray<Shell> | T4WorldOptions | undefined,
  ): value is ReadonlyArray<Shell> => Array.isArray(value);

  const world: T4LedgerShape["world"] = Effect.fn("t4.T4Ledger.world")(function* (
    selectedOrOptions?: ReadonlyArray<Shell> | T4WorldOptions,
  ) {
    let threads: ReadonlyArray<Shell>;
    let scopedIds: ReadonlyArray<string> | undefined;
    let needsPeerHydration = false;

    if (isShellSelection(selectedOrOptions)) {
      threads = selectedOrOptions.filter((thread) => thread.deletedAt === null);
      scopedIds = selectedOrOptions.map((thread) => thread.id);
      needsPeerHydration = true;
    } else {
      const { includeArchived, ...filter } = selectedOrOptions ?? {};
      const effectiveLocation =
        filter.location !== undefined
          ? filter.location
          : includeArchived === true
            ? undefined
            : ("active" as const);
      const isSubset =
        filter.projectId !== undefined ||
        filter.unsettledOnly === true ||
        filter.activityCandidatesOnly === true ||
        filter.excludeSubagents === true ||
        filter.pendingRuntimeRequestOnly === true ||
        (filter.titlePrefix !== undefined && filter.titlePrefix.length > 0) ||
        filter.worktreePath !== undefined ||
        filter.threadIds !== undefined ||
        effectiveLocation === "archive";

      if (filter.threadIds !== undefined && filter.threadIds.length === 0) {
        threads = [];
      } else {
        const snapshotOptions: T4WorldSnapshotOptions = {
          ...filter,
          ...(effectiveLocation === undefined ? {} : { location: effectiveLocation }),
        };
        const snapshot = yield* threadManagement.getShellSnapshot(snapshotOptions);
        const rawShells =
          effectiveLocation === "active"
            ? snapshot.threads
            : effectiveLocation === "archive"
              ? snapshot.archivedThreads
              : [...snapshot.threads, ...snapshot.archivedThreads];
        const wantedIds =
          filter.threadIds === undefined ? undefined : new Set<string>(filter.threadIds);
        threads = rawShells.filter(
          (thread) =>
            thread.deletedAt === null &&
            (effectiveLocation !== "active" || thread.archivedAt === null) &&
            (effectiveLocation !== "archive" || thread.archivedAt !== null) &&
            (wantedIds === undefined || wantedIds.has(thread.id)),
        );
      }
      if (isSubset) {
        scopedIds = threads.map((thread) => thread.id);
        needsPeerHydration = true;
      }
    }

    const byId = new Map(threads.map((thread) => [thread.id as string, thread]));
    const open =
      scopedIds === undefined
        ? yield* store.openHandoffs()
        : scopedIds.length === 0
          ? []
          : yield* store.openHandoffs(scopedIds);
    if (needsPeerHydration && open.length > 0) {
      yield* hydrateMissingPeers(open, byId);
    }
    const rms = yield* store.releaseManagers();
    const roles = yield* store.roles();
    return {
      threads,
      byId,
      releaseManagers: new Set(rms.values()),
      standingRoles: standingRolesMap(roles),
      open,
      live: liveEntries(open, byId),
    };
  }, Effect.mapError(fail));

  const worldForOpenHandoffs: T4LedgerShape["worldForOpenHandoffs"] = Effect.fn(
    "t4.T4Ledger.worldForOpenHandoffs",
  )(function* (options?: T4WorldOpenHandoffsOptions) {
    const allOpen = yield* store.openHandoffs();
    const rms = yield* store.releaseManagers();
    const roles = yield* store.roles();
    const standingRoles = standingRolesMap(roles);
    const extraIds = options?.extraThreadIds ?? [];
    const extraSet = new Set<string>(extraIds);
    const open =
      options?.projectId === undefined
        ? allOpen
        : allOpen.filter(
            (entry) =>
              entry.projectId === options.projectId ||
              extraSet.has(entry.fromThreadId) ||
              extraSet.has(entry.toThreadId),
          );

    const idSet = new Set<ThreadId>();
    for (const entry of open) {
      idSet.add(ThreadId.make(entry.fromThreadId));
      idSet.add(ThreadId.make(entry.toThreadId));
    }
    for (const id of extraIds) {
      idSet.add(id);
    }

    if (idSet.size === 0) {
      return {
        threads: [],
        byId: new Map(),
        releaseManagers: new Set(rms.values()),
        standingRoles,
        open,
        live: [],
      };
    }

    const includeArchived = options?.includeArchived === true;
    const threadIds = [...idSet];
    const snapshot = yield* threadManagement.getShellSnapshot(
      includeArchived ? { threadIds } : { location: "active", threadIds },
    );
    const rawShells = includeArchived
      ? [...snapshot.threads, ...snapshot.archivedThreads]
      : snapshot.threads;
    const wantedIds = new Set<string>(threadIds);
    const threads = rawShells.filter(
      (thread) =>
        thread.deletedAt === null &&
        (includeArchived || thread.archivedAt === null) &&
        wantedIds.has(thread.id),
    );
    const byId = new Map(threads.map((thread) => [thread.id as string, thread]));
    return {
      threads,
      byId,
      releaseManagers: new Set(rms.values()),
      standingRoles,
      open,
      live: liveEntries(open, byId),
    };
  }, Effect.mapError(fail));

  // A fork of a release manager copies its title (" fork" added) and its pin,
  // but it is a copy: only the recorded thread, or a titled thread that is not
  // a fork, is one (usa-rs's "Release manager — usa-rs fork", made from the web
  // app's fork action, was badged and pinned as one, 2026-10-29).
  const titledReleaseManager = (thread: Pick<Shell, "title"> & Partial<Pick<Shell, "lineage">>) =>
    thread.title.startsWith(config.releaseManagerTitlePrefix) &&
    thread.lineage?.relationshipToParent !== "fork";

  const isReleaseManager: T4LedgerShape["isReleaseManager"] = (w, thread) =>
    w.releaseManagers.has(thread.id) ||
    titledReleaseManager({ ...thread, ...w.byId.get(thread.id) });

  const findReleaseManager: T4LedgerShape["findReleaseManager"] = Effect.fn(
    "t4.T4Ledger.findReleaseManager",
  )(function* (
    w: Parameters<T4LedgerShape["findReleaseManager"]>[0],
    projectId: Parameters<T4LedgerShape["findReleaseManager"]>[1],
    includeRetired: Parameters<T4LedgerShape["findReleaseManager"]>[2],
  ) {
    const recorded = (yield* store.releaseManagers()).get(projectId);
    const known = recorded === undefined ? undefined : w.byId.get(recorded);
    if (known !== undefined && (includeRetired || !isRetired(known))) return known;
    const titled = w.threads
      .filter(
        (thread) =>
          thread.projectId === projectId &&
          titledReleaseManager(thread) &&
          (includeRetired || !isRetired(thread)),
      )
      .toSorted((left, right) => lastActivityMs(right) - lastActivityMs(left));
    const found = titled[0];
    if (found !== undefined) {
      yield* store.setReleaseManager(projectId, found.id);
      if (activeThreadRoleFor(found.id) === undefined) {
        registerActiveThreadRole(found.id, {
          id: `role-rm-${projectId}`,
          kind: "release-manager",
          title: found.title,
          brief: "",
        });
      }
    }
    return found;
  }, Effect.mapError(fail));

  const facts: T4LedgerShape["facts"] = (w, threadId) => {
    const thread = w.byId.get(threadId);
    return {
      isReleaseManager: thread !== undefined && isReleaseManager(w, thread),
      owes: w.live.filter((entry) => entry.toThreadId === threadId).length,
      owedBy: w.live.filter((entry) => entry.fromThreadId === threadId).length,
    };
  };

  return T4Ledger.of({ world, worldForOpenHandoffs, isReleaseManager, findReleaseManager, facts });
});

export const layer = Layer.effect(T4Ledger, make);
