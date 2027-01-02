/**
 * t4 fork (AI-556): server-managed Question card when a release manager stays unable to run with
 * actionable PRs waiting. Stored in `t4_meta` (not `pendingRuntimeRequest`) so T3's limit recovery
 * still auto-resumes the release manager at reset even if the card goes unanswered. Its answer can
 * move the release manager to another model (AI-871).
 */
import {
  CommandId,
  ModelSelection,
  type OrchestrationV2ThreadShell,
  type ProjectId,
  ProviderInstanceId,
  ThreadId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";

import type * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import type * as Project from "../project/ProjectService.ts";
import { accountPoolBlockedUntil, isThreadProviderBlocked, limitStillOn } from "./limitCapacity.ts";
import { formatPacificTime } from "./pacificTime.ts";
import {
  type KeyedMessage,
  parseNotes,
  parseOutgoing,
  RM_ALERT_META_PREFIX,
  rmAlertKey,
  withNotes,
} from "./rmHeldNotes.ts";
import { readRmModelAnswer } from "./rmModelAnswer.ts";
import {
  describeModel,
  effortOf,
  loadRmModels,
  modelName,
  type RmCapacity,
  type RmModels,
  switchLabel,
  timedSwitchLabel,
} from "./rmModels.ts";
import * as T4Delivery from "./T4Delivery.ts";
import type * as T4Ledger from "./T4Ledger.ts";
import { prOfHandoff } from "./T4Releases.ts";
import type * as T4Store from "./T4Store.ts";
import { ago, hasBlockingRuntimeRequest, isRetired, isRunning, isSnoozed } from "./T4Threads.ts";

type Shell = OrchestrationV2ThreadShell;
type Row = T4Store.T4ReleaseRow;

export { RM_ALERT_META_PREFIX, rmAlertKey };
const RM_BLOCKED_REQUEST_PREFIX = "t4:rm-blocked:";
/** The dashboard leaves the model change of such a card to this server (AI-871). */
const RM_BLOCKED_V2_PREFIX = `${RM_BLOCKED_REQUEST_PREFIX}v2:`;

/** Continuous stoppage before alerting the user (avoids transient blips and 1-min hand-offs). */
const RM_ALERT_AFTER_MS = 15 * 60_000;
/** Skip opening a new usage-limit card when the known reset is already imminent. */
export const RM_ALERT_MIN_REMAINING_MS = 15 * 60_000;
/** A turn running past this duration proves the RM recovered (2-second limit failures never clear). */
const RM_RUNNING_HEALTHY_MS = 30_000;
/** Fallback acknowledgement expiry when no reset timestamp is known. */
const ACK_FALLBACK_MS = 24 * 3600_000;
/** A stop that lasts longer is worth another model (AI-928). */
const LONG_WAIT_MS = 60 * 60_000;
const MINUTE_MS = 60_000;
const MAX_WAITING_LIST = 15;
const KEPT_SUBMISSIONS = 20;
const QUESTION_ID = "question-1";

/** A switch the user picked for the time that model has quota again. */
interface TimedSwitch {
  readonly at: number;
  readonly selection: ModelSelection;
}

export interface BlockedReleaseManagerState {
  readonly blockedSince: number;
  readonly requestId: string | null;
  /** How often this stop's card was asked again; part of its request id. */
  readonly revision: number;
  readonly openedAt: number | null;
  /** The run that stopped, and what it ran on: a model picked since is a change. */
  readonly runId: string | null;
  readonly providerInstanceId: string;
  readonly model: string;
  readonly reason: "usage_limit" | "error";
  readonly resetAt: string | null;
  readonly errorSnippet: string | null;
  readonly acknowledgedAt: number | null;
  readonly ackUntil: number | null;
  /** Set while the card is closed until then; the sweep then does what the user picked. */
  readonly timed: TimedSwitch | null;
  /** Why the last answer left the card open. */
  readonly refusal: string | null;
  /** What the user wrote for the release manager while it could not run. */
  readonly notes: ReadonlyArray<string>;
  /** Saved before it is sent: after a crash in between, the sweep sends it under the same key. */
  readonly outgoing: KeyedMessage | null;
  /** Answers already dealt with, newest last. They and the notes outlive the card. */
  readonly submissionIds: ReadonlyArray<string>;
}

export interface WaitingReleaseItem {
  readonly pr: number | null;
  readonly state: string;
  readonly label: string;
  readonly since: number;
}

export const isRmBlockedRequestId = (requestId: string | null | undefined): requestId is string =>
  typeof requestId === "string" && requestId.startsWith(RM_BLOCKED_REQUEST_PREFIX);

const requestIdOf = (threadId: string, blockedSince: number, revision: number): string =>
  `${RM_BLOCKED_V2_PREFIX}${threadId}:${blockedSince}${revision === 0 ? "" : `:${revision}`}`;

/** A card opened before AI-871 got a v2 id later; its answer can still come with the old one. */
const isRequestOf = (
  threadId: string,
  state: BlockedReleaseManagerState,
  requestId: string,
): boolean =>
  state.requestId === requestId ||
  (state.requestId !== null &&
    state.revision === 0 &&
    requestId === `${RM_BLOCKED_REQUEST_PREFIX}${threadId}:${state.blockedSince}`);

const rmHasNonSecretCard = (t: {
  readonly pendingRuntimeRequest?: Shell["pendingRuntimeRequest"];
}): boolean => t.pendingRuntimeRequest != null && t.pendingRuntimeRequest.userOnly !== true;

const isModelSelection = Schema.is(ModelSelection);

const parseTimed = (value: unknown): TimedSwitch | null => {
  const { at, selection } = (value ?? {}) as {
    readonly at?: unknown;
    readonly selection?: unknown;
  };
  return typeof at === "number" && isModelSelection(selection) ? { at, selection } : null;
};

export const parseBlockedState = (raw: string | undefined): BlockedReleaseManagerState | null => {
  if (!raw) return null;
  try {
    const parsed = JSON.parse(raw) as Record<string, unknown>;
    if (typeof parsed.blockedSince !== "number" || !Number.isFinite(parsed.blockedSince)) {
      return null;
    }
    if (typeof parsed.providerInstanceId !== "string" || typeof parsed.model !== "string") {
      return null;
    }
    const reason = parsed.reason === "usage_limit" ? "usage_limit" : "error";
    return {
      blockedSince: parsed.blockedSince,
      requestId: typeof parsed.requestId === "string" ? parsed.requestId : null,
      revision: typeof parsed.revision === "number" ? parsed.revision : 0,
      openedAt: typeof parsed.openedAt === "number" ? parsed.openedAt : null,
      runId: typeof parsed.runId === "string" ? parsed.runId : null,
      providerInstanceId: parsed.providerInstanceId,
      model: parsed.model,
      reason,
      resetAt: typeof parsed.resetAt === "string" ? parsed.resetAt : null,
      errorSnippet: typeof parsed.errorSnippet === "string" ? parsed.errorSnippet : null,
      acknowledgedAt: typeof parsed.acknowledgedAt === "number" ? parsed.acknowledgedAt : null,
      ackUntil: typeof parsed.ackUntil === "number" ? parsed.ackUntil : null,
      timed: parseTimed(parsed.timed),
      refusal: typeof parsed.refusal === "string" ? parsed.refusal : null,
      notes: parseNotes(parsed.notes),
      outgoing: parseOutgoing(parsed.outgoing),
      submissionIds: Array.isArray(parsed.submissionIds)
        ? parsed.submissionIds.filter((id): id is string => typeof id === "string")
        : typeof parsed.lastSubmissionId === "string"
          ? [parsed.lastSubmissionId]
          : [],
    };
  } catch {
    return null;
  }
};

const clip = (text: string | null | undefined, max: number): string | null => {
  if (!text) return null;
  const clean = text.replace(/\s+/g, " ").trim();
  if (!clean) return null;
  return clean.length <= max ? clean : `${clean.slice(0, max - 1)}…`;
};

const runRequestedMs = (rm: Pick<Shell, "latestRunRequestedAt" | "updatedAt">): number => {
  const value = rm.latestRunRequestedAt ?? rm.updatedAt;
  return value == null ? 0 : DateTime.toEpochMillis(value);
};

/** True while a newly dispatched turn is still inside its first 30 s (may fail in 2 s on a limit). */
export const isShortRunningBlip = (
  rm: Pick<Shell, "activeRunId" | "status" | "latestRunRequestedAt" | "updatedAt">,
  nowMs: number,
): boolean => isRunning(rm) && nowMs - runRequestedMs(rm) < RM_RUNNING_HEALTHY_MS;

/** True when the release manager is clearly running cleanly or finished a non-failed turn. */
const isReleaseManagerHealthy = (
  rm: Pick<Shell, "activeRunId" | "status" | "latestRunRequestedAt" | "updatedAt">,
  nowMs: number,
): boolean => {
  if (isRunning(rm)) return nowMs - runRequestedMs(rm) >= RM_RUNNING_HEALTHY_MS;
  return rm.status !== "failed";
};

const ACTIONABLE_QUEUE_STATES = new Set(["queued", "merged", "staging", "failed"]);

/**
 * Actionable PRs / release handoffs waiting on `manager` (excluding `held` PRs and items waiting
 * on an owner's answer to an outgoing release assignment).
 */
const collectActionableWork = (
  managerId: string,
  queue: ReadonlyArray<Row>,
  world: T4Ledger.T4World,
  nowMs: number,
): ReadonlyArray<WaitingReleaseItem> => {
  const paused = (id: string | null) => {
    const owner = id ? world.byId.get(id) : undefined;
    return (
      owner && (isRetired(owner) || hasBlockingRuntimeRequest(owner) || isSnoozed(owner, nowMs))
    );
  };
  const onlyUserPaused = (ownerThreadId: string) => {
    const mine = queue.filter(
      (row) => row.ownerThreadId === ownerThreadId && row.state !== "shipped",
    );
    return mine.length > 0 && mine.every((row) => row.state === "held" && row.userPause === true);
  };
  const assignments = new Set<number>();
  for (const entry of world.live) {
    if (entry.kind !== "handoff" || entry.fromThreadId !== managerId) continue;
    const pr = prOfHandoff(entry.summary);
    if (pr) assignments.add(pr);
  }

  const items: WaitingReleaseItem[] = [];
  const seenPrs = new Set<number>();
  for (const row of queue) {
    if (!ACTIONABLE_QUEUE_STATES.has(row.state)) continue;
    if (assignments.has(row.pr) || paused(row.ownerThreadId)) continue;
    seenPrs.add(row.pr);
    const since = Date.parse(row.queuedAt || row.updatedAt) || nowMs;
    const title = clip(row.title ?? row.ownerTitle, 80);
    items.push({
      pr: row.pr,
      state: row.state,
      label: title ? `#${row.pr} (${row.state}): ${title}` : `#${row.pr} (${row.state})`,
      since,
    });
  }

  for (const entry of world.live) {
    if (entry.toThreadId !== managerId) continue;
    if (onlyUserPaused(entry.fromThreadId) || paused(entry.fromThreadId)) continue;
    const mine = queue.filter((row) => row.ownerThreadId === entry.fromThreadId);
    if (mine.some((row) => seenPrs.has(row.pr))) continue;
    if (mine.length > 0 && mine.every((row) => row.state === "shipped" || row.state === "held")) {
      continue;
    }
    const prMatch = /#(\d+)\b/.exec(entry.summary);
    const pr = prMatch ? Number(prMatch[1]) : null;
    if (pr !== null && seenPrs.has(pr)) continue;
    if (pr !== null) seenPrs.add(pr);
    const since = Date.parse(entry.updatedAt ?? entry.createdAt) || nowMs;
    const title = clip(entry.fromTitle, 80) ?? entry.fromThreadId;
    items.push({
      pr,
      state: "queued",
      label: pr !== null ? `#${pr} (queued): ${title}` : `Handoff: ${title}`,
      since,
    });
  }

  return items.toSorted((a, b) => a.since - b.since);
};

const serializeBlockedState = (state: BlockedReleaseManagerState): string => JSON.stringify(state);

const stoppedOn = (rm: Shell) => ({
  runId: rm.latestRunId,
  providerInstanceId: rm.providerInstanceId,
  model: rm.modelSelection.model,
});

/**
 * When T3 starts the release manager again by itself: both its own limit and its account pool must
 * be over. Null when nobody knows, as T3 does not resume a stop without a known reset.
 */
const limitOverAt = (
  state: Pick<BlockedReleaseManagerState, "resetAt" | "providerInstanceId" | "model">,
  env?: NodeJS.ProcessEnv,
): number | null => {
  const until = Math.max(Date.parse(state.resetAt ?? ""), poolBlockedUntil(state, env) ?? 0);
  return Number.isFinite(until) ? until : null;
};

const poolBlockedUntil = (
  state: Pick<BlockedReleaseManagerState, "providerInstanceId" | "model">,
  env?: NodeJS.ProcessEnv,
) => accountPoolBlockedUntil(ProviderInstanceId.make(state.providerInstanceId), state.model, env);

/**
 * The stop that goes on, or a new one: none was known, or "Wait until <reset>" is over and the
 * release manager is still down, so the user is asked again. A switch picked for later is done
 * before its stop is over.
 */
const stoppageOf = (
  rm: Shell,
  existing: BlockedReleaseManagerState | null,
  now: number,
): BlockedReleaseManagerState =>
  existing !== null &&
  (existing.acknowledgedAt === null ||
    existing.ackUntil === null ||
    existing.timed !== null ||
    now < existing.ackUntil)
    ? existing
    : {
        blockedSince: now,
        requestId: null,
        revision: 0,
        openedAt: null,
        ...stoppedOn(rm),
        ...stopReasonOf(rm),
        acknowledgedAt: null,
        ackUntil: null,
        timed: null,
        refusal: null,
        notes: existing?.notes ?? [],
        outgoing: existing?.outgoing ?? null,
        submissionIds: existing?.submissionIds ?? [],
      };

const stopReasonOf = (rm: Shell) => {
  const isLimit = rm.lastErrorClass === "usage_limit";
  return {
    reason: isLimit ? ("usage_limit" as const) : ("error" as const),
    resetAt: isLimit ? (rm.usageLimitResetAt ?? rm.limitRecovery?.resetAt ?? null) : null,
    errorSnippet: clip(rm.lastError, 240),
  };
};

/** Answered or over: the next stop opens a card of its own. */
const closed = (state: BlockedReleaseManagerState, now: number): BlockedReleaseManagerState => ({
  ...state,
  requestId: null,
  openedAt: null,
  acknowledgedAt: now,
  ackUntil: now,
  timed: null,
  refusal: null,
});

const clearAlertMeta = (
  store: T4Store.T4StoreShape,
  key: string,
  existing: BlockedReleaseManagerState | null,
  hadExisting: boolean,
  now: number,
) => {
  if (!hadExisting) return Effect.void;
  if (
    existing !== null &&
    (existing.notes.length + existing.submissionIds.length > 0 || existing.outgoing !== null)
  ) {
    return existing.requestId === null && existing.acknowledgedAt !== null
      ? Effect.void
      : store.setMeta(key, serializeBlockedState(closed(existing, now)));
  }
  return (
    typeof store.deleteMeta === "function" ? store.deleteMeta(key) : store.setMeta(key, "")
  ).pipe(Effect.catchCause(() => store.setMeta(key, "").pipe(Effect.ignore)));
};

// The sweep must not write back a card the user answered meanwhile, nor one answer sent twice count
// as two, nor an answer and the fallback of a role (AI-930) both move one thread. Held through the
// delivery: only the sweep, that fallback and other answers wait for it.
export const blockedStateLock = Semaphore.makeUnsafe(1);

/**
 * Reconcile blocked-RM state during `T4ReleaseGuard.sweep`: open one card after
 * `RM_ALERT_AFTER_MS`, preserve `blockedSince` across short (<30 s) running blips, and tell
 * `T4ReleaseGuard` whether to suppress `No progress for 2 hours` follow-ups.
 */
export const reconcileReleaseManager = Effect.fn("t4.T4ReleaseAlert.reconcile")(function* (input: {
  readonly rm: Shell;
  readonly queue: ReadonlyArray<Row>;
  readonly world: T4Ledger.T4World;
  readonly store: T4Store.T4StoreShape;
  readonly delivery: T4Delivery.T4DeliveryShape;
  readonly threads: ThreadManagementService.ThreadManagementService["Service"];
  readonly now: number;
  readonly env?: NodeJS.ProcessEnv;
}) {
  const { queue, world, store, delivery, threads, now } = input;
  const env = input.env ?? process.env;
  const key = rmAlertKey(input.rm.id);
  const existingMap = yield* store
    .metaValues([key])
    .pipe(Effect.orElseSucceed(() => new Map<string, string>()));
  const rawExisting = existingMap.get(key);
  const hadExisting = rawExisting !== undefined && rawExisting !== "";
  const saved = parseBlockedState(rawExisting);
  // The sweep's list can be older than an answer or a model picked on the thread.
  const fresh =
    saved === null || saved.timed === null
      ? null
      : yield* threads.getThreadShell(input.rm.id).pipe(Effect.orElseSucceed(() => null));
  const rm = fresh ?? input.rm;
  // The user's newer choice counts. The release manager is still stopped, so the card comes back.
  const existing =
    saved !== null && saved.timed !== null && wasSwitched(rm, saved) && !runsOn(rm, saved.timed)
      ? closed(saved, now)
      : saved;

  const work = collectActionableWork(rm.id, queue, world, now);
  if (work.length === 0 || isReleaseManagerHealthy(rm, now)) {
    yield* clearAlertMeta(store, key, saved, hadExisting, now);
    return { suppressFollowUp: false, alertOpen: false };
  }

  // Incoming handoffs can briefly flip status to "running" for ~2 s before failing on the same
  // limit. Keep the existing stoppage timer/alert intact until the turn either succeeds (>30 s)
  // or fails again.
  if (isShortRunningBlip(rm, now)) {
    const suppress =
      existing !== null && (existing.reason === "usage_limit" || existing.requestId !== null);
    return {
      suppressFollowUp: suppress,
      alertOpen:
        existing !== null && existing.requestId !== null && existing.acknowledgedAt === null,
    };
  }

  // Here `rm.status === "failed"` and actionable PRs are waiting.
  if (existing !== null && existing.timed !== null && now >= existing.timed.at) {
    const models = yield* loadRmModels({
      projectId: rm.projectId,
      current: existing.model,
      env,
    });
    const { at, selection } = existing.timed;
    const { start, askAgain } = followThrough({
      store,
      delivery,
      threads,
      thread: rm,
      stored: existing,
      // Asked again hours later, it is a new question. What a failed resume left unsent are the
      // same notes, which go along here.
      state: { ...existing, openedAt: null, outgoing: null },
      answerKey: `${existing.requestId}:timed`,
      now,
    });
    const { status } = yield* start({
      models,
      selection: runsOn(rm, existing.timed) ? rm.modelSelection : selection,
      isSwitch: true,
      note: "",
    });
    // The next sweep tries again, but not for hours without a word.
    if (status !== 200 && now - at >= RM_ALERT_AFTER_MS) {
      yield* askAgain(`The switch to ${labelOf(models, selection)} did not go through.`, "");
    }
    return { suppressFollowUp: true, alertOpen: false };
  }

  const isLimit = rm.lastErrorClass === "usage_limit";
  const providerBlocked = isLimit && isThreadProviderBlocked(rm, now, env);
  const stopReason = stopReasonOf(rm);
  const overAt = isLimit
    ? limitOverAt({ ...stoppedOn(rm), resetAt: stopReason.resetAt }, env)
    : null;
  const resetImminent =
    overAt !== null && overAt > now && overAt - now <= RM_ALERT_MIN_REMAINING_MS;

  const stoppage = stoppageOf(rm, existing, now);
  let next: BlockedReleaseManagerState = {
    ...stoppage,
    // Until a switch picked for later, what stopped stays what it was picked for.
    ...(stoppage.timed !== null || (stoppage.runId !== null && stoppage.runId === rm.latestRunId)
      ? {}
      : stoppedOn(rm)),
    ...stopReason,
    errorSnippet: stopReason.errorSnippet ?? stoppage.errorSnippet,
  };
  if (
    next.requestId === null &&
    next.acknowledgedAt === null &&
    now - next.blockedSince >= RM_ALERT_AFTER_MS &&
    !resetImminent
  ) {
    next = {
      ...next,
      requestId: requestIdOf(rm.id, next.blockedSince, next.revision),
      openedAt: now,
    };
  } else if (next.requestId !== null && !next.requestId.startsWith(RM_BLOCKED_V2_PREFIX)) {
    next = { ...next, requestId: requestIdOf(rm.id, next.blockedSince, next.revision) };
  }

  const serialized = serializeBlockedState(next);
  if (serialized !== rawExisting) {
    yield* store.setMeta(key, serialized);
  }

  const alertOpen = next.requestId !== null && next.acknowledgedAt === null;
  const suppressFollowUp = providerBlocked || alertOpen || next.acknowledgedAt !== null;
  return { suppressFollowUp, alertOpen };
}, blockedStateLock.withPermit);

const projectLabelOf = (rm: Shell, projectTitle: string | null | undefined): string => {
  if (projectTitle && projectTitle.trim()) return projectTitle.trim();
  const fromTitle = rm.title.replace(/^Release manager\s*[—–-]\s*/i, "").trim();
  return fromTitle || rm.title;
};

interface AlertCardContent {
  readonly question: string;
  readonly options: ReadonlyArray<{ readonly label: string; readonly description: string }>;
  readonly brief: string;
}

const entryOf = (models: RmModels, selection: ModelSelection) =>
  models.all.find(
    (entry) =>
      entry.selection.model === selection.model &&
      entry.selection.instanceId === selection.instanceId,
  );

export const labelOf = (models: RmModels, selection: ModelSelection): string =>
  describeModel(
    entryOf(models, selection)?.name ?? modelName(selection.model),
    effortOf(selection),
  );

/** Without the effort: a quota counts for the whole model. */
const stoppedModelOf = (models: RmModels, state: BlockedReleaseManagerState): string =>
  models.all.find((entry) => entry.selection.model === state.model)?.name ?? modelName(state.model);

/** What the release manager ran on when it stopped, also once the thread is set to another model. */
const stoppedLabelOf = (models: RmModels, rm: Shell, state: BlockedReleaseManagerState): string =>
  rm.modelSelection.model === state.model
    ? labelOf(models, rm.modelSelection)
    : stoppedModelOf(models, state);

const wasSwitched = (rm: Shell, state: BlockedReleaseManagerState): boolean =>
  rm.providerInstanceId !== state.providerInstanceId || rm.modelSelection.model !== state.model;

/** After a failed send the thread is on the picked model already. */
const runsOn = (rm: Shell, { selection }: TimedSwitch): boolean =>
  rm.providerInstanceId === selection.instanceId && rm.modelSelection.model === selection.model;

/** The usual model that has quota again well before the release manager goes on by itself. */
const returningSooner = ({ returning }: RmModels, overAt: number | null, now: number) => {
  if (returning === null || (overAt !== null && overAt - returning.at < LONG_WAIT_MS)) return null;
  const time = formatPacificTime(returning.at, now);
  return time === null ? null : { ...returning, time };
};

const buildAlertCardContent = (input: {
  readonly rm: Shell;
  readonly state: BlockedReleaseManagerState;
  readonly projectTitle: string | null;
  readonly work: ReadonlyArray<WaitingReleaseItem>;
  readonly models: RmModels;
  readonly now: number;
}): AlertCardContent => {
  const { rm, state, work, models, now } = input;
  const project = projectLabelOf(rm, input.projectTitle);
  const isLimit = state.reason === "usage_limit";
  const overAt = isLimit ? limitOverAt(state) : null;
  const resetText = formatPacificTime(overAt, now);
  const isLongWait = isLimit && (overAt === null || overAt - now > LONG_WAIT_MS);
  // For example after a login was added. T3 itself still waits for the old reset.
  const hasRoomAgain = isLongWait && (poolBlockedUntil(state) ?? Infinity) <= now;
  const stoppedFor = ago(state.blockedSince, now);
  const stoppedModel = stoppedModelOf(models, state);
  const usedUp = hasRoomAgain
    ? `${stoppedModel} hit its usage limit but has room again`
    : `${stoppedModel} is used up${resetText === null ? "" : ` until ${resetText}`}`;

  const question =
    state.refusal !== null
      ? `${state.refusal} Releases on ${project} are still paused. What should I do?`
      : `Releases paused on ${project}: ${isLimit ? usedUp : "the release manager stopped on an error"}. What should I do?`;

  // The brief says once what each of them does.
  const switches = models.offered.map((model) => ({ label: switchLabel(model), description: "" }));
  // Not on a thread set to another model since: there any answer starts it.
  const returning =
    isLongWait && !hasRoomAgain && switches.length === 0 && !wasSwitched(rm, state)
      ? returningSooner(models, overAt, now)
      : null;
  const wait = {
    label: resetText === null ? "Wait for reset" : `Wait until ${resetText}`,
    description: resetText === null ? "I ask again tomorrow." : "Releases carry on by themselves.",
  };
  const retry = {
    label: "Retry now",
    description: hasRoomAgain
      ? `${stoppedModel} has room again.`
      : `Try ${stoppedModel} again, for example after adding credits.`,
  };
  const ordered = () => {
    if (!isLimit) {
      return [
        { label: "Retry now", description: `Start ${stoppedModel} again.` },
        ...switches,
        { label: "Got it", description: "Close this question without starting anything." },
      ];
    }
    if (hasRoomAgain) return [retry, wait, ...switches];
    if (returning !== null) {
      const label = timedSwitchLabel(returning.model, returning.time);
      return [{ label, description: "If it has no room then, I ask again." }, wait, retry];
    }
    return isLongWait
      ? [...switches.slice(0, 1), wait, ...switches.slice(1), retry]
      : [wait, ...switches, retry];
  };
  const options = ordered().map(({ label, description }, index) => ({
    label: index === 0 ? `${label} (Recommended)` : label,
    description,
  }));

  const countLabel = work.length === 1 ? "1 PR is waiting" : `${work.length} PRs are waiting`;
  const listed = work.slice(0, MAX_WAITING_LIST).map((item) => `  - ${item.label}`);
  if (work.length > MAX_WAITING_LIST) {
    listed.push(`  - +${work.length - MAX_WAITING_LIST} more`);
  }

  // The question already says why they are paused, and why the last answer changed nothing.
  const brief = [
    `Releases on **${project}** have been paused for ${stoppedFor}. ${countLabel} to merge or deploy.`,
    "",
    ...(wasSwitched(rm, state)
      ? [
          `The release manager is set to ${labelOf(models, rm.modelSelection)} now. Any answer starts it.`,
          "",
        ]
      : []),
    switches.length > 0
      ? "Pick a model or type its name to carry on now with everything that waits."
      : returning !== null
        ? `No usual model has known quota left. ${returning.model.name} is back first. You can also type another model's name.`
        : "No usual model has known quota left. You can still type another model's name.",
    "",
    ":::details Waiting PRs & status",
    `- **Release manager:** ${rm.title} (${stoppedLabelOf(models, rm, state)})`,
    `- **Stopped since:** ${formatPacificTime(state.blockedSince, now) ?? "earlier"}`,
    ...state.notes.map((note) => `- **Your saved note:** ${clip(note, 240)}`),
    `- **Waiting work (${work.length}):**`,
    ...(listed.length > 0 ? listed : ["  - Pending release handoff"]),
    ...(state.errorSnippet ? [`- **Last error:** ${state.errorSnippet}`] : []),
    ":::",
  ].join("\n");

  return { question, options, brief };
};

const lookupProjectTitle = (
  projects: Option.Option<Project.ProjectService["Service"]>,
  projectId: ProjectId,
) =>
  Option.isNone(projects)
    ? Effect.succeed(null as string | null)
    : projects.value.getById(projectId).pipe(
        Effect.map((p) => (Option.isSome(p) ? p.value.title : null)),
        Effect.orElseSucceed(() => null as string | null),
      );

const isAlertActiveForThread = (
  rm: Shell,
  state: BlockedReleaseManagerState | null,
  now: number,
): state is BlockedReleaseManagerState & {
  readonly requestId: string;
  readonly openedAt: number;
} =>
  state !== null &&
  state.requestId !== null &&
  state.openedAt !== null &&
  state.acknowledgedAt === null &&
  rm.deletedAt === null &&
  !isRetired(rm) &&
  !rmHasNonSecretCard(rm) &&
  !isReleaseManagerHealthy(rm, now);

/** Return pending blocked-RM cards to merge into `GET /api/t4/pending`. */
export const pendingBlockedAlerts = Effect.fn("t4.T4ReleaseAlert.pending")(function* (input: {
  readonly threads: ReadonlyArray<Shell>;
  readonly store: T4Store.T4StoreShape;
  readonly ledger: T4Ledger.T4LedgerShape;
  readonly projects: Option.Option<Project.ProjectService["Service"]>;
  readonly now: number;
}) {
  const { threads, store, ledger, projects, now } = input;
  const assigned = yield* store
    .releaseManagers()
    .pipe(Effect.orElseSucceed(() => new Map<string, string>()));
  const assignedIds = new Set(assigned.values());
  const candidates = threads.filter(
    (t) =>
      t.deletedAt === null &&
      !isRetired(t) &&
      !rmHasNonSecretCard(t) &&
      !isReleaseManagerHealthy(t, now) &&
      (assignedIds.has(t.id) || /^Release manager\b/i.test(t.title)),
  );
  if (candidates.length === 0) return [] as ReadonlyArray<Record<string, unknown>>;

  const keys = candidates.map((t) => rmAlertKey(t.id));
  const meta = yield* store
    .metaValues(keys)
    .pipe(Effect.orElseSucceed(() => new Map<string, string>()));
  const active = candidates.flatMap((rm) => {
    const state = parseBlockedState(meta.get(rmAlertKey(rm.id)));
    return isAlertActiveForThread(rm, state, now) ? [{ rm, state }] : [];
  });
  if (active.length === 0) return [] as ReadonlyArray<Record<string, unknown>>;

  const queues = new Map<string, ReadonlyArray<Row>>();
  const extraThreadIds = new Set<ThreadId>();
  for (const { rm } of active) {
    extraThreadIds.add(rm.id);
    const queue = yield* store
      .releaseQueue({ projectId: rm.projectId })
      .pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<Row>));
    queues.set(rm.id, queue);
    for (const row of queue) {
      if (row.ownerThreadId != null) extraThreadIds.add(ThreadId.make(row.ownerThreadId));
    }
  }

  const world = yield* ledger
    .worldForOpenHandoffs({ includeArchived: true, extraThreadIds: [...extraThreadIds] })
    .pipe(Effect.orElseSucceed(() => null));
  if (world === null) return [] as ReadonlyArray<Record<string, unknown>>;

  const rows: Array<Record<string, unknown>> = [];
  for (const { rm, state } of active) {
    const queue = queues.get(rm.id) ?? [];
    const work = collectActionableWork(rm.id, queue, world, now);
    if (work.length === 0) continue;
    const projectTitle = yield* lookupProjectTitle(projects, rm.projectId);
    const models = yield* loadRmModels({ projectId: rm.projectId, current: state.model });
    const content = buildAlertCardContent({ rm, state, projectTitle, work, models, now });
    rows.push({
      threadId: rm.id,
      threadTitle: rm.title,
      projectId: rm.projectId,
      requestId: state.requestId,
      createdAt: DateTime.formatIso(DateTime.makeUnsafe(state.openedAt)),
      kind: "question",
      title: content.question,
      more: 0,
      options: content.options.map((o) => o.label),
      questionId: QUESTION_ID,
      multiSelect: false,
      briefStatus: "ready" as const,
    });
  }
  return rows;
});

/** Build the `GET /api/t4/threads/:threadId/question` response for an open blocked-RM card. */
export const readBlockedAlertQuestion = Effect.fn("t4.T4ReleaseAlert.readQuestion")(
  function* (input: {
    readonly thread: Shell;
    readonly requestId: string | null;
    readonly store: T4Store.T4StoreShape;
    readonly ledger: T4Ledger.T4LedgerShape;
    readonly projects: Option.Option<Project.ProjectService["Service"]>;
    readonly now: number;
  }) {
    const { thread, requestId, store, ledger, projects, now } = input;
    const meta = yield* store
      .metaValues([rmAlertKey(thread.id)])
      .pipe(Effect.orElseSucceed(() => new Map<string, string>()));
    const state = parseBlockedState(meta.get(rmAlertKey(thread.id)));
    if (!isAlertActiveForThread(thread, state, now)) return null;
    if (requestId !== null && !isRequestOf(thread.id, state, requestId)) return null;

    const queue = yield* store
      .releaseQueue({ projectId: thread.projectId })
      .pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<Row>));
    const extraThreadIds = [
      thread.id,
      ...queue.flatMap((row) =>
        row.ownerThreadId == null ? [] : [ThreadId.make(row.ownerThreadId)],
      ),
    ];
    const world = yield* ledger
      .worldForOpenHandoffs({ includeArchived: true, projectId: thread.projectId, extraThreadIds })
      .pipe(Effect.orElseSucceed(() => null));
    if (world === null) return null;
    const work = collectActionableWork(thread.id, queue, world, now);
    if (work.length === 0) return null;

    const projectTitle = yield* lookupProjectTitle(projects, thread.projectId);
    const models = yield* loadRmModels({ projectId: thread.projectId, current: state.model });
    const content = buildAlertCardContent({ rm: thread, state, projectTitle, work, models, now });
    const askedAt = DateTime.formatIso(DateTime.makeUnsafe(state.openedAt));
    return {
      requestId: state.requestId,
      threadId: thread.id,
      title: thread.title,
      responseMode: "message" as const,
      askedAt,
      askedRunId: null,
      questions: [
        {
          id: QUESTION_ID,
          header: "Question",
          question: content.question,
          multiSelect: false,
          options: content.options.map(({ label, description }) => ({ label, description })),
        },
      ],
      briefStatus: "ready" as const,
      brief: {
        role: "assistant" as const,
        text: content.brief,
        createdAt: askedAt,
        runId: null,
      },
      messages: [],
    };
  },
);

const extractAnswerText = (
  answer: string | ReadonlyArray<string> | undefined,
  answers: Readonly<Record<string, string | ReadonlyArray<string>>> | undefined,
): string => {
  const raw = answers?.[QUESTION_ID] ?? answer ?? Object.values(answers ?? {})[0];
  if (raw === undefined) return "";
  return (typeof raw === "string" ? raw : raw.join("\n")).trim();
};

/** The card's own option on the first line; anything else there is the user's own words. */
const optionOf = (text: string): "wait" | "retry" | null => {
  const first = (text.split(/\r?\n/, 1)[0] ?? "").trim();
  if (
    /^(?:Wait(?: until .{1,40} PT| for (?:the )?reset)?|Got it)(?: \(Recommended\))?[.!]?$/i.test(
      first,
    )
  )
    return "wait";
  return /^Retry(?: now)?(?: \(Recommended\))?[.!]?$/i.test(first) ? "retry" : null;
};

const capacityOf = (models: RmModels, selection: ModelSelection): RmCapacity =>
  entryOf(models, selection)?.capacity ?? { state: "unknown" };

/** A message sent now would only fail. */
const cannotRun = (models: RmModels, rm: Shell, now: number): boolean => {
  const { state } = capacityOf(models, rm.modelSelection);
  return (
    state === "used-up" ||
    state === "off" ||
    (state === "unknown" && rm.lastErrorClass === "usage_limit" && limitStillOn(rm, now))
  );
};

/** Whether the card showed `until` as `text`: maybe a day ago, or a minute apart by another reading. */
const isShownAs = (text: string | null, until: number, now: number): boolean =>
  [-MINUTE_MS, 0, MINUTE_MS].some((off) =>
    [now, 0].some((readAt) => formatPacificTime(until + off, readAt) === text),
  );

const unavailableReason = (model: string, capacity: RmCapacity, now: number): string | null => {
  if (capacity.state === "off") return `${capacity.why}, so ${model} can't run.`;
  if (capacity.state !== "used-up") return null;
  const until = formatPacificTime(capacity.until, now);
  return `${model} is used up${until === null ? "" : ` until ${until}`}.`;
};

/** Starts the key of a message the fallback of a role sends: nobody but t4 wrote that one. */
const FALLBACK_KEY_PREFIX = "role-fallback:";

/** False when it did not reach the thread; `outgoing` is saved then. */
const sendOutgoing = Effect.fnUntraced(function* (input: {
  readonly store: T4Store.T4StoreShape;
  readonly delivery: T4Delivery.T4DeliveryShape;
  readonly rm: Shell;
  readonly state: BlockedReleaseManagerState;
  readonly outgoing: KeyedMessage;
}) {
  const { store, delivery, rm, state, outgoing } = input;
  return yield* store
    .setMeta(rmAlertKey(rm.id), serializeBlockedState({ ...state, outgoing }))
    .pipe(
      Effect.andThen(
        T4Delivery.deliverOnce(delivery, {
          target: rm,
          text: outgoing.text,
          force: true,
          ...(outgoing.key.startsWith(FALLBACK_KEY_PREFIX)
            ? { createdBy: "system", creationSource: "server" }
            : { createdBy: "user", creationSource: "web" }),
          idempotencyKey: `rm-blocked-answer:${outgoing.key}`,
          restartsReleaseManager: true,
        }),
      ),
      Effect.as(true),
      Effect.catch((cause) =>
        Effect.logWarning("t4.rm-blocked-answer-not-delivered", { threadId: rm.id, cause }).pipe(
          Effect.as(false),
        ),
      ),
    );
});

/** Sends what is saved for `rm`. False when it did not reach the thread; it stays saved then. */
const sendHeldNotes = Effect.fnUntraced(function* (input: {
  readonly store: T4Store.T4StoreShape;
  readonly delivery: T4Delivery.T4DeliveryShape;
  readonly rm: Shell;
  readonly state: BlockedReleaseManagerState;
  readonly now: number;
}) {
  const { store, delivery, rm, state, now } = input;
  // One message: a restart that came first could ship what the note holds back.
  const lead =
    rm.status === "failed"
      ? "You can run again. Check release_queue and t3_owed and carry on with the releases."
      : null;
  const outgoing = state.outgoing ?? {
    key: `notes:${rm.id}:${now}`,
    text: withNotes(lead, state.notes),
  };
  if (!(yield* sendOutgoing({ store, delivery, rm, state, outgoing }))) return false;
  yield* store.setMeta(
    rmAlertKey(rm.id),
    serializeBlockedState({ ...state, notes: [], outgoing: null }),
  );
  return true;
});

const hasHeldNotes = (
  state: BlockedReleaseManagerState | null,
): state is BlockedReleaseManagerState =>
  state !== null && (state.notes.length > 0 || state.outgoing !== null);

/** Notes written for a stopped release manager reach it as soon as it runs, or can run, again. */
export const deliverHeldNotes = Effect.fn("t4.T4ReleaseAlert.deliverHeldNotes")(function* (input: {
  readonly store: T4Store.T4StoreShape;
  readonly delivery: T4Delivery.T4DeliveryShape;
  readonly threads: ThreadManagementService.ThreadManagementService["Service"];
  readonly now: number;
}) {
  const { store, delivery, threads, now } = input;
  for (const [key, raw] of yield* store.metaByPrefix(RM_ALERT_META_PREFIX)) {
    const state = parseBlockedState(raw);
    if (!hasHeldNotes(state)) continue;
    const rm = yield* threads.getThreadShell(ThreadId.make(key.slice(RM_ALERT_META_PREFIX.length)));
    if (rm === null || rm.deletedAt !== null || isRetired(rm) || isShortRunningBlip(rm, now))
      continue;
    if (!isReleaseManagerHealthy(rm, now)) {
      // The switch the user picked brings them.
      if (state.timed !== null) continue;
      // After an error only an answer starts it again, and that answer brings the notes along.
      if (state.outgoing === null && rm.lastErrorClass !== "usage_limit") continue;
      const models = yield* loadRmModels({ projectId: rm.projectId, current: state.model });
      if (cannotRun(models, rm, now)) continue;
    }
    yield* sendHeldNotes({ store, delivery, rm, state, now });
  }
}, blockedStateLock.withPermit);

/**
 * Called before a thread is resumed after its usage limit. True when saved notes went out: they are
 * the resume then. Fails when they could not be sent, so that it does not run without them.
 */
export const resumeWithHeldNotes = Effect.fn("t4.T4ReleaseAlert.resumeWithHeldNotes")(
  function* (input: {
    readonly store: T4Store.T4StoreShape;
    readonly delivery: T4Delivery.T4DeliveryShape;
    readonly threads: ThreadManagementService.ThreadManagementService["Service"];
    readonly threadId: ThreadId;
    readonly now: number;
  }) {
    const { store, delivery, threads, threadId, now } = input;
    const key = rmAlertKey(threadId);
    const state = parseBlockedState((yield* store.metaValues([key])).get(key));
    if (!hasHeldNotes(state)) return false;
    const rm = yield* threads.getThreadShell(threadId);
    if (rm === null || rm.status !== "failed") return false;
    if (!(yield* sendHeldNotes({ store, delivery, rm, state, now }))) {
      return yield* new T4Delivery.T4DeliveryError({
        message: "could not send the user's saved notes",
      });
    }
    return true;
  },
  blockedStateLock.withPermit,
);

const TRY_AGAIN = {
  status: 503,
  body: { error: "couldn't reach the thread; nothing was sent - try again" },
};

/** Why the thread refused the model for good, or null for a failure that may pass. */
const refusedSwitch = (error: unknown, label: string): string | null => {
  const { _tag, cause } = error as { readonly _tag?: string; readonly cause?: unknown };
  switch (_tag) {
    case "ThreadManagementProviderInstanceDisabledError":
      return `${label} is turned off for this project.`;
    case "OrchestratorProviderAdapterError":
      return `${label} can't be started on this server.`;
    case "OrchestratorDispatchError":
      return typeof cause === "string" ? cause : null;
    default:
      return null;
  }
};

/** Puts a thread and all that waits for it on `selection`. Null, or why it was refused. */
export const switchModel = Effect.fn("t4.T4ReleaseAlert.switchModel")(function* (input: {
  readonly threads: ThreadManagementService.ThreadManagementService["Service"];
  readonly threadId: ThreadId;
  readonly selection: ModelSelection;
  readonly label: string;
  readonly now: number;
}) {
  const { threads, threadId, selection, label, now } = input;
  return yield* threads
    .dispatch({
      type: "thread.model-selection.set",
      commandId: CommandId.make(`t4:rm-switch:${threadId}:${now}`),
      threadId,
      modelSelection: selection,
      moveQueued: true,
    })
    .pipe(
      Effect.as(null),
      Effect.catch((error) =>
        Effect.logWarning("t4.rm-switch-failed", { threadId, error }).pipe(
          Effect.as({ reason: refusedSwitch(error, label) }),
        ),
      ),
    );
});

/** What an answer leads to. A switch picked for a later time takes the same steps then. */
const followThrough = (input: {
  readonly store: T4Store.T4StoreShape;
  readonly delivery: T4Delivery.T4DeliveryShape;
  readonly threads: ThreadManagementService.ThreadManagementService["Service"];
  readonly thread: Shell;
  /** As it was saved: what a failed send goes back to. */
  readonly stored: BlockedReleaseManagerState;
  readonly state: BlockedReleaseManagerState;
  readonly answerKey: string;
  readonly now: number;
}) => {
  const { store, delivery, threads, thread, stored, state, answerKey, now } = input;
  const key = rmAlertKey(thread.id);
  const save = (next: BlockedReleaseManagerState, body: Record<string, unknown> = { ok: true }) =>
    store.setMeta(key, serializeBlockedState(next)).pipe(
      Effect.as({ status: 200, body }),
      Effect.catch((cause) =>
        Effect.logWarning("t4.rm-blocked-answer-not-saved", { threadId: thread.id, cause }).pipe(
          Effect.as(TRY_AGAIN),
        ),
      ),
    );
  const askAgain = (refusal: string, note: string) =>
    save({
      ...state,
      requestId: requestIdOf(thread.id, state.blockedSince, state.revision + 1),
      revision: state.revision + 1,
      openedAt: state.openedAt ?? now,
      acknowledgedAt: null,
      ackUntil: null,
      timed: null,
      refusal,
      notes: note.length === 0 ? state.notes : [...state.notes, note],
    });
  /** Sends `lead` and every saved note in one message, so none is read after work began. */
  const tell = Effect.fnUntraced(function* (
    lead: string,
    target: ModelSelection,
    body?: Record<string, unknown>,
  ) {
    const outgoing = { key: answerKey, text: withNotes(lead, state.notes) };
    // From here the saved message stands for the switch: after a crash only that is sent.
    const sending = { ...stored, timed: null };
    if (!(yield* sendOutgoing({ store, delivery, rm: thread, state: sending, outgoing }))) {
      yield* store.setMeta(key, serializeBlockedState(stored)).pipe(Effect.ignore);
      return TRY_AGAIN;
    }
    return yield* save(
      {
        ...closed(state, now),
        providerInstanceId: target.instanceId,
        model: target.model,
        notes: [],
      },
      body,
    );
  });
  /** Starts the release manager on `selection`, or asks again when that model can't run. */
  const start = Effect.fnUntraced(function* (request: {
    readonly models: RmModels;
    readonly selection: ModelSelection;
    readonly isSwitch: boolean;
    readonly note: string;
  }) {
    const { models, selection, isSwitch, note } = request;
    // A turn that just began decides by itself whether the model works.
    if (isRunning(thread)) return TRY_AGAIN;
    const label = labelOf(models, selection);
    const nothingDone = isSwitch ? "Nothing was switched." : "Nothing was sent.";
    const unavailable = unavailableReason(
      entryOf(models, selection)?.name ?? modelName(selection.model),
      capacityOf(models, selection),
      now,
    );
    if (unavailable !== null) return yield* askAgain(`${unavailable} ${nothingDone}`, note);

    if (isSwitch) {
      const refused = yield* switchModel({ threads, threadId: thread.id, selection, label, now });
      if (refused !== null) {
        return refused.reason === null
          ? TRY_AGAIN
          : yield* askAgain(`${refused.reason} Nothing was switched.`, note);
      }
    }

    const resume = isSwitch
      ? `You were switched to ${label} because ${stoppedLabelOf(models, thread, state)} ${state.reason === "usage_limit" ? "hit its usage limit" : "stopped on an error"}. Check release_queue and t3_owed and carry on with the releases.`
      : "The user asked to retry now while releases were paused. Check release_queue and t3_owed and resume releasing.";
    // AI-837: the card counts as answered only once its answer is in the thread.
    return yield* tell(note.length === 0 ? resume : `${resume}\n\n${note}`, selection);
  });
  return { save, askAgain, tell, start };
};

/** What a crash kept from being sent goes along with the next message. */
const notesWithUnsent = (stored: BlockedReleaseManagerState, nextKey: string) =>
  stored.outgoing !== null && stored.outgoing.key !== nextKey
    ? [stored.outgoing.text]
    : stored.notes;

/**
 * Whether the user decided what a stopped release manager does next: a switch for a later time, or
 * "Wait" until then.
 */
export const isLeftToUser = (state: BlockedReleaseManagerState | null, now: number): boolean =>
  state !== null &&
  (state.timed !== null ||
    (state.acknowledgedAt !== null && state.ackUntil !== null && now < state.ackUntil));

/**
 * Starts a stopped role again on the model it was just moved to (AI-930), the way an answer does:
 * before all that waits, with the notes the user saved, and its card closes. False when the message
 * did not reach the thread. The caller holds `blockedStateLock`.
 */
export const carryOn = Effect.fn("t4.T4ReleaseAlert.carryOn")(function* (input: {
  readonly store: T4Store.T4StoreShape;
  readonly delivery: T4Delivery.T4DeliveryShape;
  readonly threads: ThreadManagementService.ThreadManagementService["Service"];
  readonly thread: Shell;
  readonly lead: string;
  readonly key: string;
  readonly now: number;
}) {
  const { store, delivery, threads, thread, lead, now } = input;
  const key = rmAlertKey(thread.id);
  const answerKey = `${FALLBACK_KEY_PREFIX}${input.key}`;
  const saved = parseBlockedState((yield* store.metaValues([key])).get(key));
  const stored = stoppageOf(thread, saved, now);
  const state = { ...stored, notes: notesWithUnsent(stored, answerKey), outgoing: null };
  const { tell } = followThrough({
    store,
    delivery,
    threads,
    thread,
    stored,
    state,
    answerKey,
    now,
  });
  const { status } = yield* tell(lead, thread.modelSelection);
  return status === 200;
});

/**
 * Handle `POST /api/t4/threads/:threadId/answer` for a `t4:rm-blocked:*` card. An answer that can't
 * be followed asks again under a new request id, with the reason, and keeps what the user wrote.
 */
export const answerBlockedAlert = Effect.fn("t4.T4ReleaseAlert.answer")(function* (input: {
  readonly thread: Shell;
  readonly requestId: string;
  readonly answer?: string | ReadonlyArray<string>;
  readonly answers?: Readonly<Record<string, string | ReadonlyArray<string>>>;
  /** The dashboard's Model list. */
  readonly rmModel?: { readonly model: string; readonly effort: string };
  readonly submissionId?: string;
  readonly store: T4Store.T4StoreShape;
  readonly delivery: T4Delivery.T4DeliveryShape;
  readonly threads: ThreadManagementService.ThreadManagementService["Service"];
  readonly now: number;
}) {
  const { requestId, submissionId, store, delivery, threads, now } = input;
  const text = extractAnswerText(input.answer, input.answers);
  if (text.length === 0 && input.rmModel === undefined) {
    return { status: 400, body: { error: "answer every question (missing: Question)" } };
  }

  // Read again under the lock: another answer may have moved the thread since the request came in.
  const key = rmAlertKey(input.thread.id);
  const thread = yield* threads
    .getThreadShell(input.thread.id)
    .pipe(Effect.orElseSucceed(() => null));
  const meta = yield* store.metaValues([key]).pipe(Effect.orElseSucceed(() => null));
  if (thread === null || meta === null) return TRY_AGAIN;

  const stored = stoppageOf(thread, parseBlockedState(meta.get(key)), now);
  if (submissionId !== undefined && stored.submissionIds.includes(submissionId)) {
    return { status: 200, body: { ok: true, replayed: true } };
  }
  const answerKey = `${requestId}:${submissionId ?? text}`;
  const state: BlockedReleaseManagerState = {
    ...stored,
    notes: notesWithUnsent(stored, answerKey),
    outgoing: null,
    submissionIds:
      submissionId === undefined
        ? stored.submissionIds
        : [...stored.submissionIds, submissionId].slice(-KEPT_SUBMISSIONS),
  };
  const isCurrent = state.acknowledgedAt === null && isRequestOf(thread.id, state, requestId);
  const { save, askAgain, tell, start } = followThrough({
    store,
    delivery,
    threads,
    thread,
    stored,
    state,
    answerKey,
    now,
  });

  const option = optionOf(text);
  const models = yield* loadRmModels({ projectId: thread.projectId, current: state.model });
  const answer = readRmModelAnswer({
    text: option === null ? text : text.split(/\r?\n/).slice(1).join("\n").trim(),
    picked: input.rmModel,
    models,
  });

  // It works again: it keeps its model, and only the user's words are left to pass on.
  if (isReleaseManagerHealthy(thread, now) || (!isCurrent && isRunning(thread))) {
    if (answer.note.length === 0) return yield* save(closed(state, now));
    return yield* tell(answer.note, thread.modelSelection, { ok: true, deliveredAsMessage: true });
  }

  if (answer.kind === "refused") {
    return yield* askAgain(`${answer.reason} Nothing was switched.`, answer.note);
  }
  const later = answer.kind === "pick" && answer.pick.at !== null ? answer.pick : null;
  const isRepeated =
    later !== null &&
    state.timed?.selection.model === later.selection.model &&
    isRequestOf(thread.id, state, requestId);
  if (answer.kind === "pick" && !isCurrent && !isRepeated) {
    return yield* askAgain(
      "Your answer came after this question had changed, so nothing was switched.",
      answer.note,
    );
  }

  const wasSwitchedBefore = wasSwitched(thread, state);
  // Whatever the quota: on an error stop the old model would take it for an instruction.
  if (answer.kind === "unclear" && !wasSwitchedBefore) {
    return yield* askAgain(
      "Nothing was switched, because your answer was not clearly a switch to one model. It is saved as a note for the release manager.",
      answer.note,
    );
  }
  if (later !== null) {
    const { capacity, name } = later.model;
    if (capacity.state === "unknown") {
      return yield* askAgain(
        `I can't see now when ${name} has room again. Nothing was switched.`,
        answer.note,
      );
    }
    const until = capacity.state === "used-up" ? capacity.until : null;
    if (until !== null && !wasSwitchedBefore && isShownAs(later.at, until, now)) {
      // A minute later, so that the switch does not come before the reset itself.
      const at = until + MINUTE_MS;
      return yield* save({
        ...state,
        acknowledgedAt: now,
        ackUntil: at,
        timed: { at, selection: later.selection },
        refusal: null,
        notes: answer.note.length === 0 ? state.notes : [...state.notes, answer.note],
      });
    }
  }
  const selection =
    answer.kind === "pick"
      ? answer.pick.selection
      : wasSwitchedBefore || option === "retry"
        ? thread.modelSelection
        : null;

  if (selection === null) {
    if (answer.note.length === 0) {
      if (!isCurrent) return yield* save(state);
      // Quiet acknowledgement: a message would only fail on the exhausted provider.
      const overAt = limitOverAt(state);
      return yield* save({
        ...state,
        acknowledgedAt: now,
        ackUntil: overAt !== null && overAt > now ? overAt : now + ACK_FALLBACK_MS,
      });
    }
    // It goes along with the switch the user picked.
    if (state.timed !== null)
      return yield* save({ ...state, notes: [...state.notes, answer.note] });
    if (cannotRun(models, thread, now)) {
      return yield* askAgain(
        "Your note is saved. The release manager gets it as soon as it can run.",
        answer.note,
      );
    }
    return yield* tell(
      `${answer.note}\n\n(Releases were paused; check release_queue and t3_owed and carry on.)`,
      thread.modelSelection,
    );
  }
  return yield* start({
    models,
    selection,
    isSwitch: answer.kind === "pick" || wasSwitchedBefore,
    note: answer.note,
  });
}, blockedStateLock.withPermit);

export const shouldSuppressReleaseGuardFollowUp = (
  rm: Shell,
  nowMs: number,
  env: NodeJS.ProcessEnv = process.env,
): boolean =>
  rm.status === "failed" &&
  rm.lastErrorClass === "usage_limit" &&
  isThreadProviderBlocked(rm, nowMs, env);
