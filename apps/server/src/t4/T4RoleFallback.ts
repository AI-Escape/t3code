/**
 * t4 fork (AI-930): the model a standing role runs on. A role has its own model and a list of
 * fallbacks, as reviews do. Every minute its thread goes on the first of them that has room.
 */
import {
  ModelSelection,
  type OrchestrationV2ThreadShell,
  ProjectId,
  ThreadId,
} from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ScheduledTasks from "../scheduledTasks/ScheduledTaskService.ts";
import { stoppedAtMs } from "./limitResumeOrder.ts";
import { isAccountHandOff } from "./limitResumePace.ts";
import { rmAlertKey } from "./rmHeldNotes.ts";
import {
  effortOf,
  loadRmModels,
  modelName,
  type RmCapacity,
  type RmModels,
  withEffort,
} from "./rmModels.ts";
import * as T4Config from "./T4Config.ts";
import { clientDefaultModelSelection } from "./T4DefaultModel.ts";
import * as T4Delivery from "./T4Delivery.ts";
import {
  blockedStateLock,
  carryOn,
  isLeftToUser,
  isShortRunningBlip,
  labelOf,
  parseBlockedState,
  RM_ALERT_MIN_REMAINING_MS,
  switchModel,
} from "./T4ReleaseAlert.ts";
import * as T4Store from "./T4Store.ts";
import { isRetired, isRunning, isSessionBoxThreadActive, isSnoozed } from "./T4Threads.ts";
import { describeUsedUp, isSwitchedByWake, timedWakeDueAt } from "./timedWakes.ts";

type Shell = OrchestrationV2ThreadShell;
type Fallbacks = ReadonlyArray<T4Config.RoleFallback>;

/** A project's release manager is a standing role of this kind. */
export const RELEASE_MANAGER_KIND = "release-manager";

const ALL_ROLES_KEY = "role-fallbacks";
const placementKey = (roleId: string) => `role-model:${roleId}`;
const MAX_FALLBACKS = 3;
/** T3 resumes a stopped thread on another account of its provider well within this. */
const OTHER_ACCOUNT_MS = 5 * 60_000;
/** How long a model is left alone when nobody knows when it has room again. */
const UNKNOWN_RESET_MS = 60 * 60_000;

/** Stands for the run in `usedUp` of a model to which T3 refused to switch. */
const REFUSED = "";

/** A model that is left alone until `until`, or for an hour from `at` when that is not known. */
const UsedUp = Schema.Struct({
  until: Schema.NullOr(Schema.Number),
  at: Schema.Number,
  /** Set while only this shows it and not the model's own quota: the run that stopped there. */
  runId: Schema.NullOr(Schema.String),
});

const Placement = Schema.Struct({
  threadId: Schema.String,
  own: ModelSelection,
  /** What this job put the thread on, or was about to: on any other it was put by hand. */
  placed: Schema.Array(ModelSelection),
  /** Since when every turn on `model` stops at once: one that is tried each minute stopped once. */
  stop: Schema.NullOr(Schema.Struct({ model: Schema.String, since: Schema.Number })),
  usedUp: Schema.Record(Schema.String, UsedUp),
  /** Why the role is not on its own model. */
  away: Schema.NullOr(
    Schema.Struct({
      reason: Schema.Literals(["used-up", "off"]),
      until: Schema.NullOr(Schema.Number),
    }),
  ),
  /** The stopped run that was moved and is still to be told to go on, and why it was moved. */
  resume: Schema.NullOr(Schema.Struct({ runId: Schema.String, why: Schema.String })),
});
type Placement = typeof Placement.Type;

const PlacementJson = Schema.fromJsonString(Placement);
const encodePlacement = Schema.encodeEffect(PlacementJson);
const decodePlacement = Schema.decodeEffect(PlacementJson);
const FallbacksJson = Schema.fromJsonString(Schema.Array(T4Config.RoleFallback));
const encodeFallbacks = Schema.encodeEffect(FallbacksJson);
const decodeFallbacks = Schema.decodeEffect(FallbacksJson);

export const SaveFallbacksBody = Schema.Struct({
  fallbacks: Schema.Array(T4Config.RoleFallback),
});

/** The All roles list: what a role without fallbacks of its own uses. */
export const allRolesFallbacks = Effect.gen(function* () {
  const store = yield* T4Store.T4Store;
  const { roleFallbacks } = yield* T4Config.T4ServerConfig;
  const text = yield* store.meta(ALL_ROLES_KEY);
  return text === undefined
    ? roleFallbacks
    : yield* decodeFallbacks(text).pipe(Effect.orElseSucceed(() => roleFallbacks));
});

/** Why `fallbacks` can't be saved, or null. Entries of `saved` can stay, whatever T3 knows now. */
export const refusedFallbacks = Effect.fn("t4.T4RoleFallback.refused")(function* (
  fallbacks: Fallbacks,
  saved: Fallbacks,
) {
  if (fallbacks.length > MAX_FALLBACKS) return `choose at most ${MAX_FALLBACKS} fallbacks`;
  if (new Set(fallbacks.map(({ model }) => model)).size < fallbacks.length) {
    return "each model can be in the list only once";
  }
  const { all } = yield* loadRmModels({ projectId: null, current: "" });
  for (const { model, effort } of fallbacks) {
    // A provider that is turned off lists no models.
    if (saved.some((entry) => entry.model === model && entry.effort === effort)) continue;
    const known = all.find((entry) => entry.selection.model === model);
    if (known === undefined) return `T3 does not know the model "${model}"`;
    if (withEffort(known, effort) === null) return `${known.name} has no effort "${effort}"`;
  }
  return null;
});

export const saveAllRolesFallbacks = Effect.fn("t4.T4RoleFallback.saveAllRoles")(function* (
  fallbacks: Fallbacks,
) {
  const store = yield* T4Store.T4Store;
  const refused = yield* refusedFallbacks(fallbacks, yield* allRolesFallbacks);
  if (refused !== null) return { error: refused } as const;
  yield* store.setMeta(ALL_ROLES_KEY, yield* encodeFallbacks(fallbacks).pipe(Effect.orDie));
  return { ok: true, fallbacks } as const;
});

export interface RoleWithModel {
  readonly id: string;
  readonly kind: string;
  readonly projectId: string;
  readonly threadId: string | null;
  readonly enabled: boolean;
  /** Null: the release managers' model, or this client's default. */
  readonly model: ModelSelection | null;
  /** Null or absent: the All roles list. Empty: none. */
  readonly fallbacks?: Fallbacks | null | undefined;
}

/** What a role runs on when that has room; undefined when this client has no default either. */
export const ownModelOf = Effect.fn("t4.T4RoleFallback.ownModel")(function* (
  role: Pick<RoleWithModel, "kind" | "model" | "projectId">,
) {
  const { releaseManagerModel } = yield* T4Config.T4ServerConfig;
  return (
    role.model ??
    (role.kind === RELEASE_MANAGER_KIND ? releaseManagerModel : null) ??
    (yield* clientDefaultModelSelection(ProjectId.make(role.projectId)))
  );
});

/** Null without one, also when it can't be read. */
const readPlacement = Effect.fnUntraced(function* (roleId: string) {
  const store = yield* T4Store.T4Store;
  const text = yield* store.meta(placementKey(roleId));
  return text === undefined
    ? null
    : yield* decodePlacement(text).pipe(Effect.orElseSucceed(() => null));
});

/** Once the role itself is gone, so that no look that is under way writes it again. */
export const forgetPlacement = Effect.fnUntraced(function* (roleId: string) {
  yield* (yield* T4Store.T4Store).deleteMeta(placementKey(roleId));
}, blockedStateLock.withPermit);

/** Clients send more options than somebody picked, so only these count. */
const isSame = (left: ModelSelection, right: ModelSelection): boolean =>
  left.instanceId === right.instanceId &&
  left.model === right.model &&
  effortOf(left) === effortOf(right);

const isOneOf = (selections: ReadonlyArray<ModelSelection>, selection: ModelSelection) =>
  selections.some((other) => isSame(other, selection));

/** Before another model is saved for a role: what its thread runs on until then is no pick. */
export const noteModelIsReplaced = Effect.fn("t4.T4RoleFallback.noteModelIsReplaced")(function* (
  role: Pick<RoleWithModel, "id" | "threadId">,
) {
  if (role.threadId === null) return;
  const store = yield* T4Store.T4Store;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const thread = yield* threads.getThreadShell(ThreadId.make(role.threadId));
  if (thread === null) return;
  const current = thread.modelSelection;
  const saved: Placement = (yield* readPlacement(role.id)) ?? {
    threadId: thread.id,
    own: current,
    placed: [],
    stop: null,
    usedUp: {},
    away: null,
    resume: null,
  };
  if (isOneOf(saved.placed, current)) return;
  const text = yield* encodePlacement({ ...saved, placed: [...saved.placed, current] });
  yield* store.setMeta(placementKey(role.id), text);
}, blockedStateLock.withPermit);

/** For Settings: what a role runs on while that is not its own model, and why. */
export const fallbackStatus = Effect.fn("t4.T4RoleFallback.status")(function* (
  role: RoleWithModel,
  thread: Shell | null,
) {
  const placement = yield* readPlacement(role.id);
  const own = yield* ownModelOf(role);
  if (
    thread === null ||
    own === undefined ||
    placement?.away == null ||
    placement.threadId !== thread.id ||
    !isSame(placement.own, own) ||
    !isOneOf(placement.placed, thread.modelSelection) ||
    thread.modelSelection.model === own.model
  ) {
    return null;
  }
  const { reason, until } = placement.away;
  return {
    model: thread.modelSelection,
    own,
    reason,
    until: until === null ? null : DateTime.formatIso(DateTime.makeUnsafe(until)),
  };
});

/** Threads in which T3 still carries out a wake that is right only now; it picks their model. */
const threadsWithTimedWake = Effect.gen(function* () {
  const scheduled = yield* ScheduledTasks.ScheduledTaskService;
  const now = yield* Clock.currentTimeMillis;
  const wakes = yield* scheduled.pendingWakes();
  return new Set(
    wakes.flatMap(({ schedule, threadId }) => {
      const dueAt = timedWakeDueAt(schedule);
      return dueAt !== null && dueAt <= now ? [threadId] : [];
    }),
  );
});

/** Whether the thread is on its model because of such a wake (AI-889), and not by hand. */
const isOnWakeModel = Effect.fnUntraced(function* (thread: Shell) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const ref = { projectId: thread.projectId, threadId: thread.id };
  const { runs } = yield* threads.getProjectThreadRecords(ref, ["runs"], { latestRunLimit: 10 });
  const newestFirst = runs.toSorted((left, right) => right.ordinal - left.ordinal);
  const other = newestFirst.findIndex(
    (run) => run.modelSelection.model !== thread.modelSelection.model,
  );
  const messageIds = newestFirst
    .slice(0, other === -1 ? undefined : other)
    .map((run) => run.userMessageId);
  const { messages } = yield* threads.getProjectThreadRecords(ref, ["messages"], { messageIds });
  return messages.some(isSwitchedByWake);
});

const entryOf = (models: RmModels, model: string) =>
  models.all.find(({ selection }) => selection.model === model);

const isOver = ({ until, at }: typeof UsedUp.Type, now: number): boolean =>
  (until ?? at + UNKNOWN_RESET_MS) <= now;

/**
 * Which models are used up. A reading that fails says nothing, so what was known stays; and one
 * that calls a model free is not believed when the model stopped the role all the same.
 */
const usedUpNow = (
  known: Placement["usedUp"],
  models: RmModels,
  now: number,
): Placement["usedUp"] => {
  const next = Object.fromEntries(
    Object.entries(known).filter(
      ([model, entry]) =>
        !isOver(entry, now) &&
        (entry.runId !== null || entryOf(models, model)?.capacity.state !== "free"),
    ),
  );
  for (const { selection, capacity } of models.all) {
    if (capacity.state !== "used-up") continue;
    const before = next[selection.model];
    const until = capacity.until ?? before?.until ?? null;
    if (before === undefined || before.runId !== null || before.until !== until) {
      next[selection.model] = { until, at: now, runId: null };
    }
  }
  return next;
};

/** Why nothing can run on `selection` now, or null. Not being able to tell is no reason. */
const blockOf = (
  models: RmModels,
  usedUp: Placement["usedUp"],
  { instanceId, model }: ModelSelection,
): Extract<RmCapacity, { state: "used-up" | "off" }> | null => {
  const why = models.offProviders.get(instanceId);
  if (why !== undefined) return { state: "off", why };
  const entry = usedUp[model];
  if (entry === undefined) return null;
  return entry.runId === REFUSED
    ? { state: "off", why: "T3 refused it" }
    : { state: "used-up", until: entry.until };
};

/** Whether T3 has yet to check a provider of `model`. */
const isUnchecked = (
  models: RmModels,
  { instanceId, model }: { readonly instanceId?: string; readonly model: string },
): boolean =>
  [...models.unchecked].some(([id, prefix]) => id === instanceId || model.startsWith(prefix));

/** The roles as `T4Roles` saves them. */
interface SavedRoles<E, R> {
  readonly read: (roleId: string) => Effect.Effect<RoleWithModel | undefined, E, R>;
  /** Makes what somebody picked on the role's thread its own model. */
  readonly keepModel: (
    role: RoleWithModel,
    picked: ModelSelection,
  ) => Effect.Effect<void, never, R>;
}

const placeRole = Effect.fn("t4.T4RoleFallback.placeRole")(function* <E, R>(
  roleId: string,
  models: RmModels,
  savedRoles: SavedRoles<E, R>,
) {
  // Two jobs and a save can look at once: an older copy would undo what the one before kept.
  const role = yield* savedRoles.read(roleId);
  if (role === undefined || role.threadId === null) return;
  const store = yield* T4Store.T4Store;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const now = yield* Clock.currentTimeMillis;
  const thread = yield* threads.getThreadShell(ThreadId.make(role.threadId));
  const configured = yield* ownModelOf(role);
  if (thread === null || thread.deletedAt !== null || configured === undefined) return;
  const current = thread.modelSelection;
  const saved = yield* readPlacement(role.id);

  // A model saved in Settings since is newer than the thread's, and a new thread starts on any.
  const isMoved =
    saved === null
      ? !isSame(current, configured)
      : saved.threadId === thread.id &&
        isSame(saved.own, configured) &&
        !isOneOf(saved.placed, current);
  const isPicked = isMoved && !(yield* isOnWakeModel(thread));
  const own = isPicked ? current : configured;
  if (!isSame(own, configured)) yield* savedRoles.keepModel(role, own);

  const isLimitStop = thread.status === "failed" && thread.lastErrorClass === "usage_limit";
  const stoppedRunId = thread.status === "failed" ? thread.latestRunId : null;
  const [stoppedRun] =
    stoppedRunId === null
      ? []
      : (yield* threads.getProjectThreadRecords(
          { projectId: thread.projectId, threadId: thread.id },
          ["runs"],
          { runIds: [stoppedRunId] },
        )).runs;
  const stoppedOn = stoppedRun?.modelSelection.model;
  const isStoppedHere = isLimitStop && stoppedOn === current.model;
  const stop =
    isStoppedHere && saved?.stop?.model !== current.model
      ? { model: current.model, since: stoppedAtMs(thread) }
      : isStoppedHere || isShortRunningBlip(thread, now)
        ? (saved?.stop ?? null)
        : null;

  const { [current.model]: here, ...others } = saved?.usedUp ?? {};
  const hasWorkedSince =
    here !== undefined &&
    here.runId !== null &&
    here.runId !== thread.latestRunId &&
    thread.status !== "failed" &&
    !isRunning(thread);
  const read = usedUpNow(
    here === undefined || isPicked || hasWorkedSince
      ? others
      : { ...others, [current.model]: here },
    models,
    now,
  );
  const resetAt = Date.parse(thread.usageLimitResetAt ?? "");
  const until =
    Number.isNaN(resetAt) || isAccountHandOff(stoppedAtMs(thread), resetAt) ? null : resetAt;
  // Not once its reset has passed: T3 then starts it again where it is.
  const isUsedUpHere =
    isStoppedHere &&
    stop !== null &&
    now - stop.since >= OTHER_ACCOUNT_MS &&
    (until === null || until > now);
  const usedUp =
    isUsedUpHere && read[current.model] === undefined
      ? { ...read, [current.model]: { until, at: now, runId: stoppedRunId } }
      : read;

  const fallbacks = role.fallbacks ?? (yield* allRolesFallbacks);
  const order = [
    own,
    ...fallbacks.flatMap(({ model, effort }) => {
      const entry = model === own.model ? undefined : entryOf(models, model);
      const selection = entry === undefined ? null : withEffort(entry, effort);
      return selection === null ? [] : [selection];
    }),
  ];
  const ownBlock = blockOf(models, usedUp, own);
  const away =
    ownBlock === null
      ? (saved?.away ?? null)
      : ownBlock.state === "off"
        ? { reason: ownBlock.state, until: null }
        : { reason: ownBlock.state, until: ownBlock.until };
  const resume =
    thread.status === "failed" && saved?.resume?.runId === thread.latestRunId ? saved.resume : null;
  const before = saved === null ? null : yield* encodePlacement(saved).pipe(Effect.orDie);
  const save = Effect.fnUntraced(function* (on: ModelSelection, change: Partial<Placement> = {}) {
    const text = yield* encodePlacement({
      threadId: thread.id,
      own,
      placed: [on],
      stop,
      usedUp,
      away: on.model === own.model ? null : away,
      resume,
      ...change,
    }).pipe(Effect.orDie);
    if (text !== before) yield* store.setMeta(placementKey(role.id), text);
  });

  const target = order.find((selection) => blockOf(models, usedUp, selection) === null);
  const isThere = target !== undefined && isSame(target, current);
  // For about a minute after T3 starts, nothing tells which of them can run.
  const isTooEarly = [own, current, ...fallbacks].some((entry) => isUnchecked(models, entry));
  if (isTooEarly || target === undefined || (isThere && resume === null)) {
    return yield* save(current);
  }
  const isHeld =
    !role.enabled ||
    isRetired(thread) ||
    isSnoozed(thread, now) ||
    isSessionBoxThreadActive(thread) ||
    (yield* threads.hasUnsettledCheckpointCapture(thread.id)) ||
    (yield* threadsWithTimedWake).has(thread.id);
  if (isHeld) return yield* save(current);
  const block = blockOf(models, usedUp, current);
  const isSoonBack =
    block?.state === "used-up" &&
    block.until !== null &&
    block.until - now <= RM_ALERT_MIN_REMAINING_MS;
  const isNextBest = order
    .slice(0, order.indexOf(target))
    .some(({ model }) => model === current.model);
  if (isSoonBack && isNextBest) return yield* save(current);
  if (thread.status === "failed") {
    const card = yield* store.meta(rmAlertKey(thread.id));
    if (isLeftToUser(parseBlockedState(card), now)) return yield* save(current);
  }

  const describe = (model: string, capacity: RmCapacity) =>
    describeUsedUp({ name: entryOf(models, model)?.name ?? modelName(model), capacity }, now);
  const whyItLeaves = block === null ? null : describe(current.model, block);
  // Since it stopped, somebody can have picked another model, and that one has room.
  const whyItStopped =
    resume?.why ?? whyItLeaves ?? describe(stoppedOn ?? current.model, { state: "unknown" });
  const isStopped = isLimitStop || (thread.status === "failed" && block?.state === "off");
  const pending =
    isStopped && thread.latestRunId !== null
      ? { runId: thread.latestRunId, why: whyItStopped }
      : resume;
  const label = labelOf(models, target);
  if (!isThere) {
    // After a crash in between, the thread is on one of the two and its run is not told yet.
    yield* save(target, { placed: [current, target], resume: pending });
    const refused = yield* switchModel({
      threads,
      threadId: thread.id,
      selection: target,
      label,
      now,
    });
    if (refused !== null) {
      return yield* save(
        current,
        refused.reason === null
          ? {}
          : { usedUp: { ...usedUp, [target.model]: { until: null, at: now, runId: REFUSED } } },
      );
    }
    yield* Effect.logInfo("t4: role moved to another model", {
      roleId: role.id,
      kind: role.kind,
      threadId: thread.id,
      from: labelOf(models, current),
      to: label,
      why: isSame(target, own)
        ? "its own model has room"
        : (whyItLeaves ?? "the first in its list that has room"),
      wasStopped: pending !== null,
    });
  }
  if (pending === null) return yield* save(target);
  const isReleaseManager = role.kind === RELEASE_MANAGER_KIND;
  const reason = stoppedOn === target.model ? "it can run again" : pending.why;
  const isTold = yield* carryOn({
    store,
    threads,
    delivery: yield* T4Delivery.T4Delivery,
    thread: { ...thread, modelSelection: target, providerInstanceId: target.instanceId },
    // Opens like T3's own resume, so that it counts as one and not as a new request.
    lead: [
      `Continue where you left off. You were switched to ${label} because ${reason}.`,
      ...(isReleaseManager
        ? ["Check release_queue and t3_owed and carry on with the releases."]
        : []),
    ].join(" "),
    key: `${pending.runId}:${target.model}`,
    now,
  });
  // Only a release manager's card needs to know of it later.
  if (isTold && !isReleaseManager) yield* store.deleteMeta(rmAlertKey(thread.id));
  yield* save(target, { resume: isTold ? null : pending });
}, blockedStateLock.withPermit);

/**
 * Puts each role's thread on the first of its models that has room: one that stopped goes on there
 * with everything that waits for it, an idle one runs its next turn there.
 */
export const placeRoles = Effect.fn("t4.T4RoleFallback.placeRoles")(function* <E, R>(
  roles: ReadonlyArray<Pick<RoleWithModel, "id" | "projectId">>,
  savedRoles: SavedRoles<E, R>,
) {
  for (const { id, projectId } of roles) {
    const models = yield* loadRmModels({ projectId: ProjectId.make(projectId), current: "" });
    // Before the providers are known, nothing tells where to go.
    if (models.all.length === 0) continue;
    yield* placeRole(id, models, savedRoles).pipe(Effect.ignoreCause({ log: true }));
  }
});
