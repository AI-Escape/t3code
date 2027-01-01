/**
 * t4 fork (AI-556): server-managed Question card when a release manager stays unable to run with
 * actionable PRs waiting. Stored in `t4_meta` (not `pendingRuntimeRequest`) so T3's limit recovery
 * still auto-resumes the release manager at reset even if the card goes unanswered.
 */
import { type OrchestrationV2ThreadShell, type ProjectId, ThreadId } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Semaphore from "effect/Semaphore";

import type * as Project from "../project/ProjectService.ts";
import { RUNTIME_REQUEST_ALREADY_ANSWERED_MESSAGE } from "./answerReceipts.ts";
import { CLAUDE_INSTANCE_ID } from "./claudeAccounts.ts";
import { CODEX_INSTANCE_ID } from "./codexAccounts.ts";
import { isThreadProviderBlocked } from "./limitCapacity.ts";
import * as T4Delivery from "./T4Delivery.ts";
import type * as T4Ledger from "./T4Ledger.ts";
import { prOfHandoff } from "./T4Releases.ts";
import type * as T4Store from "./T4Store.ts";
import { ago, hasBlockingRuntimeRequest, isRetired, isRunning, isSnoozed } from "./T4Threads.ts";

type Shell = OrchestrationV2ThreadShell;
type Row = T4Store.T4ReleaseRow;

export const RM_ALERT_META_PREFIX = "rm-alert:";
const RM_BLOCKED_REQUEST_PREFIX = "t4:rm-blocked:";

/** Continuous stoppage before alerting the user (avoids transient blips and 1-min hand-offs). */
const RM_ALERT_AFTER_MS = 15 * 60_000;
/** Skip opening a new usage-limit card when the known reset is already imminent. */
const RM_ALERT_MIN_REMAINING_MS = 15 * 60_000;
/** A turn running past this duration proves the RM recovered (2-second limit failures never clear). */
const RM_RUNNING_HEALTHY_MS = 30_000;
/** Fallback acknowledgement expiry when no reset timestamp is known. */
const ACK_FALLBACK_MS = 24 * 3600_000;
const MAX_WAITING_LIST = 15;
const QUESTION_ID = "question-1";

export interface BlockedReleaseManagerState {
  readonly blockedSince: number;
  readonly requestId: string | null;
  readonly openedAt: number | null;
  readonly providerInstanceId: string;
  readonly model: string;
  readonly reason: "usage_limit" | "error";
  readonly resetAt: string | null;
  readonly errorSnippet: string | null;
  readonly acknowledgedAt: number | null;
  readonly ackUntil: number | null;
  readonly lastSubmissionId: string | null;
}

export interface WaitingReleaseItem {
  readonly pr: number | null;
  readonly state: string;
  readonly label: string;
  readonly since: number;
}

export const isRmBlockedRequestId = (requestId: string | null | undefined): requestId is string =>
  typeof requestId === "string" && requestId.startsWith(RM_BLOCKED_REQUEST_PREFIX);

export const rmAlertKey = (threadId: string): string => `${RM_ALERT_META_PREFIX}${threadId}`;

const rmHasNonSecretCard = (t: {
  readonly pendingRuntimeRequest?: Shell["pendingRuntimeRequest"];
}): boolean => t.pendingRuntimeRequest != null && t.pendingRuntimeRequest.userOnly !== true;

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
      openedAt: typeof parsed.openedAt === "number" ? parsed.openedAt : null,
      providerInstanceId: parsed.providerInstanceId,
      model: parsed.model,
      reason,
      resetAt: typeof parsed.resetAt === "string" ? parsed.resetAt : null,
      errorSnippet: typeof parsed.errorSnippet === "string" ? parsed.errorSnippet : null,
      acknowledgedAt: typeof parsed.acknowledgedAt === "number" ? parsed.acknowledgedAt : null,
      ackUntil: typeof parsed.ackUntil === "number" ? parsed.ackUntil : null,
      lastSubmissionId:
        typeof parsed.lastSubmissionId === "string" ? parsed.lastSubmissionId : null,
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
const isShortRunningBlip = (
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

const providerDisplayName = (providerInstanceId: string): string => {
  if (providerInstanceId === CODEX_INSTANCE_ID) return "Codex";
  if (providerInstanceId === CLAUDE_INSTANCE_ID) return "Claude";
  if (providerInstanceId === "antigravity") return "Antigravity";
  return providerInstanceId || "provider";
};

const serializeBlockedState = (state: BlockedReleaseManagerState): string => JSON.stringify(state);

const pacificDateKey = (ms: number): string =>
  new Intl.DateTimeFormat("en-CA", {
    timeZone: "America/Los_Angeles",
    year: "numeric",
    month: "2-digit",
    day: "2-digit",
  }).format(ms);

/** Format an ISO timestamp in Pacific time with `PT` (omitting date when same PT calendar day). */
const formatPacificTime = (isoOrMs: string | number | null, nowMs: number): string | null => {
  const ms = typeof isoOrMs === "number" ? isoOrMs : isoOrMs ? Date.parse(isoOrMs) : NaN;
  if (!Number.isFinite(ms)) return null;
  const sameDay = pacificDateKey(ms) === pacificDateKey(nowMs);
  const formatted = new Intl.DateTimeFormat("en-US", {
    timeZone: "America/Los_Angeles",
    ...(sameDay ? {} : { month: "short", day: "numeric" }),
    hour: "numeric",
    minute: "2-digit",
    hour12: true,
  }).format(ms);
  return `${formatted} PT`;
};

const clearAlertMeta = (store: T4Store.T4StoreShape, key: string, hadExisting: boolean) =>
  !hadExisting
    ? Effect.void
    : (typeof store.deleteMeta === "function"
        ? store.deleteMeta(key)
        : store.setMeta(key, "")
      ).pipe(Effect.catchCause(() => store.setMeta(key, "").pipe(Effect.ignore)));

// The sweep must not write back a card the user answered meanwhile, nor one answer sent twice count
// as two. Held through the answer's delivery: only the sweep and other answers wait for it.
const blockedStateLock = Semaphore.makeUnsafe(1);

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
  readonly now: number;
  readonly env?: NodeJS.ProcessEnv;
}) {
  const { rm, queue, world, store, now } = input;
  const env = input.env ?? process.env;
  const key = rmAlertKey(rm.id);
  const existingMap = yield* store
    .metaValues([key])
    .pipe(Effect.orElseSucceed(() => new Map<string, string>()));
  const rawExisting = existingMap.get(key);
  const hadExisting = rawExisting !== undefined && rawExisting !== "";
  const existing = parseBlockedState(rawExisting);

  const work = collectActionableWork(rm.id, queue, world, now);
  if (work.length === 0 || isReleaseManagerHealthy(rm, now)) {
    yield* clearAlertMeta(store, key, hadExisting);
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
  const isLimit = rm.lastErrorClass === "usage_limit";
  const providerBlocked = isLimit && isThreadProviderBlocked(rm, now, env);
  const resetAt = isLimit ? (rm.usageLimitResetAt ?? rm.limitRecovery?.resetAt ?? null) : null;
  const resetMs = resetAt ? Date.parse(resetAt) : NaN;
  const resetImminent =
    isLimit &&
    Number.isFinite(resetMs) &&
    resetMs > now &&
    resetMs - now <= RM_ALERT_MIN_REMAINING_MS;

  // If the user previously chose "Wait until <reset>" and that time has now passed while the RM
  // is still stuck, start a fresh stoppage window so they are alerted again if it stays down.
  const ackExpired =
    existing !== null &&
    existing.acknowledgedAt !== null &&
    existing.ackUntil !== null &&
    now >= existing.ackUntil;

  const base: BlockedReleaseManagerState =
    existing === null || ackExpired
      ? {
          blockedSince: now,
          requestId: null,
          openedAt: null,
          providerInstanceId: rm.providerInstanceId,
          model: rm.modelSelection.model,
          reason: isLimit ? "usage_limit" : "error",
          resetAt,
          errorSnippet: clip(rm.lastError, 240),
          acknowledgedAt: null,
          ackUntil: null,
          lastSubmissionId: existing?.lastSubmissionId ?? null,
        }
      : {
          ...existing,
          providerInstanceId: rm.providerInstanceId,
          model: rm.modelSelection.model,
          reason: isLimit ? "usage_limit" : "error",
          resetAt,
          errorSnippet: clip(rm.lastError, 240) ?? existing.errorSnippet,
        };

  let next = base;
  if (
    next.requestId === null &&
    next.acknowledgedAt === null &&
    now - next.blockedSince >= RM_ALERT_AFTER_MS &&
    !resetImminent
  ) {
    next = {
      ...next,
      requestId: `${RM_BLOCKED_REQUEST_PREFIX}${rm.id}:${next.blockedSince}`,
      openedAt: now,
    };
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
  readonly waitLabels: ReadonlyArray<string>;
  readonly retryLabels: ReadonlyArray<string>;
  readonly brief: string;
}

const buildAlertCardContent = (input: {
  readonly rm: Shell;
  readonly state: BlockedReleaseManagerState;
  readonly projectTitle: string | null;
  readonly work: ReadonlyArray<WaitingReleaseItem>;
  readonly now: number;
}): AlertCardContent => {
  const { rm, state, work, now } = input;
  const project = projectLabelOf(rm, input.projectTitle);
  const provider = providerDisplayName(state.providerInstanceId);
  const resetText = state.reason === "usage_limit" ? formatPacificTime(state.resetAt, now) : null;
  const stoppedFor = ago(state.blockedSince, now);
  const stoppedAtText = formatPacificTime(state.blockedSince, now) ?? "earlier";

  const question =
    state.reason === "usage_limit"
      ? resetText
        ? `Releases paused on ${project}: release manager hit the ${provider} usage limit (resets ${resetText}). What should I do?`
        : `Releases paused on ${project}: release manager hit the ${provider} usage limit. What should I do?`
      : `Releases paused on ${project}: release manager stopped on an error. What should I do?`;

  const waitLabel =
    state.reason === "usage_limit"
      ? resetText
        ? `Wait until ${resetText} (Recommended)`
        : "Wait for reset (Recommended)"
      : "Got it";
  const retryLabel = state.reason === "usage_limit" ? "Retry now" : "Retry now (Recommended)";

  const options =
    state.reason === "usage_limit"
      ? [
          {
            label: waitLabel,
            description: resetText
              ? `Clear this alert without retrying; T3 auto-resumes at ${resetText}.`
              : "Clear this alert without retrying until the limit resets.",
          },
          {
            label: retryLabel,
            description:
              "Resume the release manager right away (after adding credits, or pick another model in Model below).",
          },
        ]
      : [
          {
            label: retryLabel,
            description: "Send a fresh resume right away (or pick another model in Model below).",
          },
          {
            label: waitLabel,
            description: "Clear this alert without retrying right now.",
          },
        ];

  const reasonSentence =
    state.reason === "usage_limit"
      ? resetText
        ? `hit the ${provider} usage limit (resets ${resetText})`
        : `hit the ${provider} usage limit`
      : "stopped on an error";

  const countLabel = work.length === 1 ? "1 PR is waiting" : `${work.length} PRs are waiting`;
  const listed = work.slice(0, MAX_WAITING_LIST).map((item) => `  - ${item.label}`);
  if (work.length > MAX_WAITING_LIST) {
    listed.push(`  - +${work.length - MAX_WAITING_LIST} more`);
  }

  const detailLines = [
    `- **Release manager:** ${rm.title} (\`${state.model}\`)`,
    `- **Stopped since:** ${stoppedAtText} (${stoppedFor} ago)`,
    ...(state.reason === "usage_limit" ? [`- **Reset:** ${resetText ?? "Unknown"}`] : []),
    `- **Waiting work (${work.length}):**`,
    ...(listed.length > 0 ? listed : ["  - Pending release handoff"]),
    ...(state.errorSnippet ? [`- **Last error:** ${state.errorSnippet}`] : []),
  ];

  const brief = [
    `Releases on **${project}** have been paused for ${stoppedFor} because **${rm.title}** (\`${state.model}\`) ${reasonSentence}. ${countLabel} to merge or deploy.`,
    "",
    "To keep releasing right away on another model, open **Model** below, pick a model, and tap **Send**.",
    "",
    ":::details Waiting PRs & status",
    ...detailLines,
    ":::",
  ].join("\n");

  return {
    question,
    options,
    waitLabels: [waitLabel],
    retryLabels: [retryLabel],
    brief,
  };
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
    const content = buildAlertCardContent({ rm, state, projectTitle, work, now });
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
    if (requestId !== null && state.requestId !== requestId) return null;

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
    const content = buildAlertCardContent({ rm: thread, state, projectTitle, work, now });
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

const isWaitChoice = (text: string): boolean =>
  /^(?:Wait (?:until|for reset)\b|Got it\b)/i.test(text.trim());

const isRetryChoice = (text: string): boolean => /^Retry now\b/i.test(text.trim());

/** Extract any user note appended below the first selected option line (e.g. "Option\n\nNote"). */
const trailingUserNote = (text: string): string => {
  const lines = text.replace(/\r\n?/g, "\n").split("\n");
  return lines.slice(1).join("\n").trim();
};

/** Handle `POST /api/t4/threads/:threadId/answer` for a `t4:rm-blocked:*` card. */
export const answerBlockedAlert = Effect.fn("t4.T4ReleaseAlert.answer")(function* (input: {
  readonly thread: Shell;
  readonly requestId: string;
  readonly answer?: string | ReadonlyArray<string>;
  readonly answers?: Readonly<Record<string, string | ReadonlyArray<string>>>;
  readonly submissionId?: string;
  readonly store: T4Store.T4StoreShape;
  readonly delivery: T4Delivery.T4DeliveryShape;
  readonly now: number;
}) {
  const { thread, requestId, submissionId, store, delivery, now } = input;
  const answerText = extractAnswerText(input.answer, input.answers);
  if (answerText.length === 0) {
    return { status: 400, body: { error: "answer every question (missing: Question)" } };
  }

  const key = rmAlertKey(thread.id);
  const meta = yield* store
    .metaValues([key])
    .pipe(Effect.orElseSucceed(() => new Map<string, string>()));
  const state = parseBlockedState(meta.get(key));

  if (submissionId && state?.lastSubmissionId === submissionId) {
    return { status: 200, body: { ok: true, replayed: true } };
  }

  // AI-837: the card counts as answered only once its answer is in the thread.
  const tell = (text: string) =>
    T4Delivery.deliverOnce(delivery, {
      target: thread,
      text,
      force: true,
      createdBy: "user",
      creationSource: "web",
      idempotencyKey: `rm-blocked-answer:${requestId}:${submissionId ?? answerText}`,
    }).pipe(
      Effect.as(null),
      Effect.catch((cause) =>
        Effect.logWarning("t4.rm-blocked-answer-not-delivered", {
          threadId: thread.id,
          cause,
        }).pipe(
          Effect.as({
            status: 503,
            body: { error: "couldn't reach the thread; nothing was sent - try again" },
          }),
        ),
      ),
    );

  const modelChanged =
    state !== null &&
    (thread.providerInstanceId !== state.providerInstanceId ||
      thread.modelSelection.model !== state.model);

  // Alert already cleared/acknowledged or superseded.
  if (state === null || state.requestId !== requestId || state.acknowledgedAt !== null) {
    const customNote =
      !isWaitChoice(answerText) && !isRetryChoice(answerText)
        ? answerText
        : trailingUserNote(answerText);
    if (customNote.length > 0 || modelChanged) {
      const note =
        customNote.length > 0
          ? customNote
          : `You were switched to ${thread.modelSelection.model}. Check release_queue and t3_owed and resume releasing.`;
      return (yield* tell(note)) ?? { status: 200, body: { ok: true, deliveredAsMessage: true } };
    }
    return { status: 409, body: { error: RUNTIME_REQUEST_ALREADY_ANSWERED_MESSAGE } };
  }

  const waitPicked = isWaitChoice(answerText);
  const retryPicked = isRetryChoice(answerText);
  const extraNote = waitPicked || retryPicked ? trailingUserNote(answerText) : answerText;
  const shouldResume = modelChanged || retryPicked || (!waitPicked && extraNote.length > 0);

  if (shouldResume) {
    const parts: string[] = [];
    if (modelChanged) {
      parts.push(
        `You were switched to ${thread.modelSelection.model} while releases were paused. Check release_queue and t3_owed and resume releasing.`,
      );
    } else if (retryPicked) {
      parts.push(
        "The user asked to retry now while releases were paused. Check release_queue and t3_owed and resume releasing.",
      );
    }
    if (extraNote.length > 0) {
      parts.push(extraNote);
    }
    if (!modelChanged && !retryPicked) {
      parts.push("(Releases were paused; check release_queue and t3_owed and carry on.)");
    }

    const failed = yield* tell(parts.join("\n\n"));
    if (failed !== null) return failed;
    const nextState: BlockedReleaseManagerState = {
      ...state,
      requestId: null,
      openedAt: null,
      acknowledgedAt: now,
      ackUntil: now,
      lastSubmissionId: submissionId ?? null,
    };
    yield* store.setMeta(key, serializeBlockedState(nextState));
    return { status: 200, body: { ok: true } };
  }

  // Quiet acknowledgement ("Wait until ..." / "Got it") with no model switch: do NOT send a
  // failing message into the exhausted provider.
  const resetMs = state.resetAt ? Date.parse(state.resetAt) : NaN;
  const ackUntil = Number.isFinite(resetMs) && resetMs > now ? resetMs : now + ACK_FALLBACK_MS;
  const acknowledged: BlockedReleaseManagerState = {
    ...state,
    acknowledgedAt: now,
    ackUntil,
    lastSubmissionId: submissionId ?? null,
  };
  yield* store.setMeta(key, serializeBlockedState(acknowledged));
  return { status: 200, body: { ok: true } };
}, blockedStateLock.withPermit);

export const shouldSuppressReleaseGuardFollowUp = (
  rm: Shell,
  nowMs: number,
  env: NodeJS.ProcessEnv = process.env,
): boolean =>
  rm.status === "failed" &&
  rm.lastErrorClass === "usage_limit" &&
  isThreadProviderBlocked(rm, nowMs, env);
