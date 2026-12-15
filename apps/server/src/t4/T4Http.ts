/**
 * t4 fork: the operator API for the t4 dashboard and scripts, under
 * `/api/t4/`. V2's HTTP API is read-only and its commands go over WebSocket
 * RPC; these routes give the dashboard plain HTTP for what it does, with the
 * environment's bearer tokens (orchestration:read for GET, :operate for POST).
 */
import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  CardReconciliationBinding,
  CommandId,
  MessageId,
  ModelSelection,
  type OrchestrationV2ThreadShell,
  ProjectId,
  ScheduledTaskId,
  ThreadId,
  TrimmedNonEmptyString,
  TurnItemId,
} from "@t3tools/contracts";
import { sentMessageFromToolItem } from "@t3tools/shared/toolOutput";
import * as Clock from "effect/Clock";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import { T4CardReconciliationCheck } from "../orchestration-v2/Orchestrator.ts";
import * as ThreadLaunch from "../orchestration-v2/ThreadLaunchService.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as AgentSessionImporter from "../project/AgentSessionImporter.ts";
import * as Project from "../project/ProjectService.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import * as ScheduledTasks from "../scheduledTasks/ScheduledTaskService.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import { CLAUDE_INSTANCE_ID, everyClaudeAccountUsedUp } from "./claudeAccounts.ts";
import { CODEX_INSTANCE_ID, everyCodexAccountUsedUp } from "./codexAccounts.ts";
import { readIssues } from "./T4Completion.ts";
import * as T4Config from "./T4Config.ts";
import * as T4Delivery from "./T4Delivery.ts";
import { factsFor } from "./T4Facts.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4ReplyWatch from "./T4ReplyWatch.ts";
import * as T4RunWatch from "./T4RunWatch.ts";
import * as T4Roles from "./T4Roles.ts";
import * as T4Schedules from "./T4Schedules.ts";
import { captureLinked } from "./T4Settle.ts";
import * as T4Spawn from "./T4Spawn.ts";
import { clientDefaultModelSelection } from "./T4DefaultModel.ts";
import * as T4Store from "./T4Store.ts";
import { threadOfCodexTurn, wakeSourcesFor } from "./T4WakeSources.ts";
import {
  claimResumeRun,
  nextResumeSlotAt,
  releaseResumeRun,
  resumePace,
  takeResumeSlot,
} from "./limitResumePace.ts";
import {
  closedCardAnswerText,
  dashboardAnswerCommandId,
  hasOwnWords,
  RUNTIME_REQUEST_ALREADY_ANSWERED_MESSAGE,
  RUNTIME_REQUEST_REPLACED_MESSAGE,
} from "./answerReceipts.ts";
import { previousAskAt, questionBrief, type QuestionMessage } from "./questionBrief.ts";
import {
  decodeStoredOwnerEvidence,
  isPositiveOptionLabel,
  issueDeferred,
  issueOwnerMetaKey,
  readCompletionIntents,
  readPendingCardFeedback,
  readSecretBrief,
  readThreadContext,
  relatedThreads,
  releaseOwnerMetaKey,
  sha256Hex,
  verifyCardFeedbackTargets,
  type ReconcilingCardHeader,
} from "./T4ThreadContext.ts";
import { isRetired, isSettled, shortId } from "./T4Threads.ts";
import * as T4Usage from "./T4Usage.ts";

type Shell = OrchestrationV2ThreadShell;

const json = (body: unknown, status = 200) => HttpServerResponse.jsonUnsafe(body, { status });

const PENDING_CACHE_MS = 15_000;
/** Each waiting thread's rows, while that thread is unchanged (AI-176). */
const pendingByThread = new Map<
  string,
  {
    readonly key: string;
    readonly at: number;
    readonly rows: ReadonlyArray<Record<string, unknown>>;
  }
>();

/** The request's session, or a 401/403 response to return instead. */
const authorize = Effect.fn("t4.T4Http.authorize")(function* (
  scope: typeof AuthOrchestrationReadScope | typeof AuthOrchestrationOperateScope,
) {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const auth = yield* EnvironmentAuth.EnvironmentAuth;
  const session = yield* auth.authenticateHttpRequest(request).pipe(Effect.option);
  if (Option.isNone(session)) return json({ error: "unauthorized" }, 401);
  if (!session.value.scopes.includes(scope)) return json({ error: `needs ${scope}` }, 403);
  return undefined;
});

const route = <E, R>(
  method: "GET" | "POST",
  path: HttpRouter.PathInput,
  scope: typeof AuthOrchestrationReadScope | typeof AuthOrchestrationOperateScope,
  handle: (
    params: Readonly<Record<string, string | undefined>>,
  ) => Effect.Effect<HttpServerResponse.HttpServerResponse, E, R>,
) =>
  HttpRouter.add(
    method,
    path,
    Effect.gen(function* () {
      const denied = yield* authorize(scope);
      if (denied !== undefined) return denied;
      const params = yield* HttpRouter.params;
      return yield* handle(params);
    }).pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning("t4 api request failed", { path, cause }).pipe(
          Effect.as(json({ error: "t4 api request failed" }, 500)),
        ),
      ),
    ),
  );

const decodeReleaseQuery = Schema.decodeUnknownOption(
  Schema.Struct({
    projectId: Schema.optional(ProjectId),
    limit: Schema.optional(
      Schema.NumberFromString.check(Schema.isInt(), Schema.isBetween({ minimum: 1, maximum: 100 })),
    ),
    before: Schema.optional(
      Schema.String.check(Schema.isPattern(/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,3})?Z$/)).pipe(
        Schema.decodeTo(Schema.DateTimeUtcFromString),
      ),
    ),
  }),
);

const LaunchBody = Schema.Struct({
  projectId: ProjectId,
  title: Schema.String,
  message: Schema.String,
  branch: Schema.optional(Schema.String),
  baseRef: Schema.optional(Schema.String),
  issues: Schema.optional(Schema.Array(Schema.String)),
  modelPreset: Schema.optional(Schema.String),
  modelSelection: Schema.optional(ModelSelection),
  force: Schema.optional(Schema.Boolean),
});
const AnswerValue = Schema.Union([Schema.String, Schema.Array(Schema.String)]);
const AnswerBody = Schema.Struct({
  requestId: Schema.String,
  /** The answer to the request's only question: an option label (or several), or free text. */
  answer: Schema.optional(AnswerValue),
  /** t4 fork: every question's answer, by question id (the dashboard's own question window). */
  answers: Schema.optional(Schema.Record(Schema.String, AnswerValue)),
  /** t4 fork (AI-167): one per answer the user gives; a retry sends the same id. */
  submissionId: Schema.optional(Schema.String),
  /** t4 fork (AI-436): immutable per-snapshot offer id opted into by the user's explicit resolve control. */
  reconciliationOfferId: Schema.optional(Schema.String),
});
// Reject mixed answers instead of dropping the extra keys when decoding the union.
const saveSecret = { requestId: TurnItemId, decline: Schema.optional(Schema.Literal(false)) };
const decodeSecretBody = Schema.decodeUnknownOption(
  Schema.Union([
    Schema.Struct({ ...saveSecret, secret: TrimmedNonEmptyString }),
    Schema.Struct({ ...saveSecret, values: Schema.Record(Schema.String, TrimmedNonEmptyString) }),
    Schema.Struct({ requestId: TurnItemId, decline: Schema.Literal(true) }),
  ]),
  { onExcessProperty: "error" },
);
const MessageBody = Schema.Struct({
  text: Schema.String,
  interrupt: Schema.optional(Schema.Boolean),
  createdBy: Schema.optional(Schema.Literals(["user", "system"])),
});
const RoleBody = Schema.Struct({ role: Schema.Literals(["owner", "pm"]) });
const KeepOpenBody = Schema.Struct({ keepOpen: Schema.Boolean });
const ResumeBody = Schema.Struct({
  dryRun: Schema.optional(Schema.Boolean),
});

const OFFER_ID_PATTERN = /^[0-9a-f]{64}$/;
const RECONCILIATION_OFFER_TTL_MS = 24 * 60 * 60 * 1000;
const RECONCILIATION_OFFER_BUCKET_MS = 60 * 1000;
const MAX_RECONCILIATION_ITEMS = 32;
const MAX_RECONCILIATION_OUTCOMES = 128;
const MAX_OFFER_NOTE_CHARS = 8_000;
const MAX_OFFER_TOTAL_CHARS = 24_000;

const STALE_RECONCILIATION_OFFER_MESSAGE =
  "Earlier feedback or checklist items changed since you opened this card. Reopen the card to review the latest details before resolving.";
const EXPIRED_RECONCILIATION_OFFER_MESSAGE =
  "This resolve confirmation expired. Reopen the card to review the latest details before resolving.";
const UNMODIFIED_RECONCILIATION_MESSAGE =
  "Earlier feedback can only be resolved with an unmodified approval choice.";
const CLOSED_RECONCILIATION_MESSAGE =
  "This card is no longer open, so earlier feedback was not resolved.";

const DisplayedIssueSnapshot = Schema.Struct({
  identifier: Schema.String,
  checked: Schema.Int.check(Schema.isGreaterThanOrEqualTo(0)),
  total: Schema.Int.check(Schema.isGreaterThan(0)),
});

const ReleaseOwnerSnapshot = Schema.Struct({
  projectId: Schema.String,
  pr: Schema.Number,
  state: Schema.String,
  deployedSha: Schema.NullOr(Schema.String),
  assignmentId: Schema.NullOr(Schema.NonEmptyString),
});
type ReleaseOwnerSnapshot = typeof ReleaseOwnerSnapshot.Type;

const OfferFingerprint = Schema.fromJsonString(
  Schema.Struct({
    threadId: Schema.String,
    requestId: Schema.String,
    questionId: Schema.String,
    targetOptionLabels: Schema.NonEmptyArray(Schema.String),
    displayedIssues: Schema.NonEmptyArray(DisplayedIssueSnapshot),
    releaseOwners: Schema.Array(ReleaseOwnerSnapshot),
    binding: CardReconciliationBinding,
    issuedBucket: Schema.Number,
  }),
);
const encodeOfferFingerprint = Schema.encodeOption(OfferFingerprint);

const StoredReconciliationOffer = Schema.fromJsonString(
  Schema.Struct({
    version: Schema.Literal(4),
    offerId: Schema.String.check(Schema.isPattern(OFFER_ID_PATTERN)),
    requestId: Schema.String,
    questionId: Schema.String,
    targetOptionLabels: Schema.NonEmptyArray(Schema.String),
    createdAtMs: Schema.Number,
    expiresAtMs: Schema.Number,
    displayedIssues: Schema.NonEmptyArray(DisplayedIssueSnapshot),
    releaseOwners: Schema.Array(ReleaseOwnerSnapshot),
    binding: CardReconciliationBinding,
  }),
);
const encodeReconciliationOffer = Schema.encodeOption(StoredReconciliationOffer);
const decodeReconciliationOffer = Schema.decodeUnknownOption(StoredReconciliationOffer);
const decodeReconciliationBinding = Schema.decodeUnknownOption(CardReconciliationBinding);
const reconciliationOfferPrefix = (threadId: string, requestId: string) =>
  `card-reconcile-offer:${threadId}:${requestId}:`;
const reconciliationOfferKey = (threadId: string, requestId: string, offerId: string) =>
  `${reconciliationOfferPrefix(threadId, requestId)}${offerId}`;

const nonEmpty = <T>(items: ReadonlyArray<T>): readonly [T, ...T[]] | undefined => {
  const [first, ...rest] = items;
  return first === undefined ? undefined : [first, ...rest];
};

const sameStringList = (left: ReadonlyArray<string>, right: ReadonlyArray<string>): boolean =>
  left.length === right.length && left.every((value, idx) => value === right[idx]);

const sameReleaseSnapshots = (
  left: ReadonlyArray<ReleaseOwnerSnapshot>,
  right: ReadonlyArray<ReleaseOwnerSnapshot>,
): boolean =>
  left.length === right.length &&
  left.every(
    (item, idx) =>
      item.projectId === right[idx]!.projectId &&
      item.pr === right[idx]!.pr &&
      item.state === right[idx]!.state &&
      item.deployedSha === right[idx]!.deployedSha &&
      item.assignmentId === right[idx]!.assignmentId,
  );

const readExclusiveIssueOwnership = Effect.fnUntraced(function* (
  store: T4Store.T4StoreShape,
  threadId: string,
  identifiers: ReadonlyArray<string>,
) {
  const sorted = [...new Set(identifiers)].toSorted();
  if (!sorted.length || sorted.length > MAX_RECONCILIATION_ITEMS) return undefined;
  for (const identifier of sorted) {
    const holders = yield* store.issueLinksFor("linear", identifier);
    if (holders.length !== 1 || holders[0]!.threadId !== threadId) return undefined;
  }
  const metaMap = yield* store.metaValues(sorted.map(issueOwnerMetaKey));
  const assignments = new Map<string, string | null>();
  for (const identifier of sorted) {
    const raw = metaMap.get(issueOwnerMetaKey(identifier));
    if (!raw) return undefined;
    const parsed = Option.getOrUndefined(decodeStoredOwnerEvidence(raw));
    if (!parsed || parsed.owner !== threadId) return undefined;
    assignments.set(identifier, parsed.assignment?.id ?? null);
  }
  return assignments as ReadonlyMap<string, string | null>;
});

const readReleaseOwnership = Effect.fnUntraced(function* (
  store: T4Store.T4StoreShape,
  threadId: string,
  releases: ReadonlyArray<T4Store.T4ReleaseRow>,
) {
  const sorted = releases.toSorted(
    (left, right) => left.projectId.localeCompare(right.projectId) || left.pr - right.pr,
  );
  if (!sorted.length) return [] as ReadonlyArray<ReleaseOwnerSnapshot>;
  const metaMap = yield* store.metaValues(sorted.map(releaseOwnerMetaKey));
  const snapshots: Array<ReleaseOwnerSnapshot> = [];
  for (const row of sorted) {
    if (row.ownerThreadId !== threadId) return undefined;
    const raw = metaMap.get(releaseOwnerMetaKey(row));
    let assignmentId: string | null = null;
    if (raw !== undefined) {
      const parsed = Option.getOrUndefined(decodeStoredOwnerEvidence(raw));
      if (!parsed || parsed.owner !== threadId) return undefined;
      assignmentId = parsed.assignment?.id ?? null;
    }
    snapshots.push({
      projectId: row.projectId,
      pr: row.pr,
      state: row.state,
      deployedSha: row.deployedSha ?? null,
      assignmentId,
    });
  }
  return snapshots as ReadonlyArray<ReleaseOwnerSnapshot>;
});

const reconcilingHeaderOf = (header: string | undefined): ReconcilingCardHeader | undefined => {
  const normalized = (header ?? "").trim().toLowerCase();
  if (
    normalized === "plan" ||
    normalized === "ui" ||
    normalized === "production" ||
    normalized === "spend" ||
    normalized === "update"
  ) {
    return normalized;
  }
  return undefined;
};

const hasShippedReleaseOnly = (rows: ReadonlyArray<T4Store.T4ReleaseRow>): boolean =>
  rows.some((row) => row.state === "shipped" && Boolean(row.shippedAt)) &&
  !rows.some((row) => row.state !== "shipped" && row.state !== "dropped");

const earliestReleaseStart = (rows: ReadonlyArray<T4Store.T4ReleaseRow>): string | undefined => {
  let earliest: string | undefined;
  for (const row of rows) {
    for (const candidate of [row.queuedAt, row.mergedAt, row.stagedAt, row.shippedAt]) {
      if (candidate && (!earliest || candidate < earliest)) earliest = candidate;
    }
  }
  return earliest;
};

const body = <S extends Schema.Top>(schema: S) =>
  HttpServerRequest.HttpServerRequest.pipe(
    Effect.flatMap((request) => request.json),
    Effect.flatMap(Schema.decodeUnknownEffect(schema)),
  );

/** `limited_threads()`: open threads stopped on a usage limit, release managers first, oldest stop first. */
/**
 * Skip threads whose provider/model has every account used up while another provider or model can
 * still run (e.g. Fable's own weekly limit, AI-78, or Claude blocked while a Codex account freed
 * up): otherwise they would only fail again and stop the resumes behind them.
 */
const blockedForItsModel = (thread: Shell, nowMs: number, anyProviderFree: boolean) => {
  if (thread.providerInstanceId === CLAUDE_INSTANCE_ID) {
    return (
      everyClaudeAccountUsedUp(nowMs, process.env, thread.modelSelection.model) &&
      (!everyClaudeAccountUsedUp(nowMs, process.env, null) || anyProviderFree)
    );
  }
  if (thread.providerInstanceId === CODEX_INSTANCE_ID) {
    return everyCodexAccountUsedUp(nowMs, process.env) && anyProviderFree;
  }
  return false;
};

const limitedThreads = (world: T4Ledger.T4World, ledger: T4Ledger.T4LedgerShape, nowMs: number) => {
  const candidates = world.threads.filter(
    (thread) =>
      thread.archivedAt === null &&
      !isSettled(thread) &&
      thread.status === "failed" &&
      thread.lastErrorClass === "usage_limit",
  );
  const anyProviderFree = candidates.some((thread) =>
    thread.providerInstanceId === CLAUDE_INSTANCE_ID
      ? !everyClaudeAccountUsedUp(nowMs, process.env, thread.modelSelection.model)
      : thread.providerInstanceId === CODEX_INSTANCE_ID
        ? !everyCodexAccountUsedUp(nowMs, process.env)
        : true,
  );
  return candidates
    .filter((thread) => !blockedForItsModel(thread, nowMs, anyProviderFree))
    .toSorted((left, right) => {
      const rm =
        Number(!ledger.isReleaseManager(world, left)) -
        Number(!ledger.isReleaseManager(world, right));
      if (rm !== 0) return rm;
      const at = (t: Shell) =>
        t.latestRunCompletedAt == null ? 0 : DateTime.toEpochMillis(t.latestRunCompletedAt);
      return at(left) - at(right);
    });
};

const RESUME_NOTE =
  "(Thread tools: your last turn stopped on the provider's usage limit, and it has reset. Re-read " +
  "real state (git, PRs, `t3_owed`, Linear) and carry on from where you were. Your local stack may " +
  "have been stopped while you were idle - bring it back only if you need it.)";

export const layer = Layer.mergeAll(
  route("GET", "/api/t4/tool-descriptions", AuthOrchestrationReadScope, () =>
    Effect.map(McpHttpServer.registeredAgentTools, (tools) => json({ tools })),
  ),
  route("GET", "/api/t4/usage", AuthOrchestrationReadScope, () =>
    Effect.gen(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;
      const params = new URL(request.url, "http://t4.local").searchParams;
      const daysRaw = Number(params.get("days") ?? "30");
      const days =
        daysRaw === 1 || daysRaw === 7 || daysRaw === 30 || daysRaw === 90 ? daysRaw : 30;
      const timeZone = params.get("tz") ?? undefined;
      const projectId = params.get("project") || null;
      const sinceDay = params.get("sinceDay") ?? undefined;
      const untilDay = params.get("untilDay") ?? undefined;
      const sinceTime = params.get("sinceTime") ?? undefined;
      const untilTime = params.get("untilTime") ?? undefined;
      const fresh = params.get("fresh") === "1";
      const usage = yield* T4Usage.T4Usage;
      const report = yield* usage.readUsage({
        days,
        ...(timeZone ? { timeZone } : {}),
        projectId,
        ...(sinceDay ? { sinceDay } : {}),
        ...(untilDay ? { untilDay } : {}),
        ...(sinceTime ? { sinceTime } : {}),
        ...(untilTime ? { untilTime } : {}),
        fresh,
      });
      return json(report);
    }),
  ),

  route("GET", "/api/t4/releases", AuthOrchestrationReadScope, () =>
    Effect.gen(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;
      const params = new URL(request.url, "http://t4.local").searchParams;
      const query = decodeReleaseQuery(Object.fromEntries(params));
      if (Option.isNone(query)) return json({ error: "Invalid release history query" }, 400);
      const { projectId, limit = 15, before } = query.value;
      const store = yield* T4Store.T4Store;
      return json(
        yield* store.releaseHistory({
          projectId,
          limit,
          before: before === undefined ? undefined : DateTime.formatIso(before),
        }),
      );
    }),
  ),

  route("GET", "/api/t4/state", AuthOrchestrationReadScope, () =>
    Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      // `?threads=0` leaves out each thread's facts, which need every thread's
      // shell (active and archived): the dashboard polls this and never reads
      // them, and building them twice a call took ~1 s of T3's one database
      // reader, 12% of it (usa-rs, 2026-11-02).
      const request = yield* HttpServerRequest.HttpServerRequest;
      const withThreads =
        new URL(request.url, "http://t4.local").searchParams.get("threads") !== "0";
      const facts = withThreads ? yield* factsFor() : new Map<string, never>();
      const open = yield* store.openHandoffs();
      // Wakes: scheduled tasks posted into a thread (V2 lists them only over WebSocket).
      const scheduledTasks = yield* Effect.serviceOption(ScheduledTasks.ScheduledTaskService);
      const tasks =
        scheduledTasks._tag === "Some"
          ? (yield* scheduledTasks.value.list().pipe(Effect.orElseSucceed(() => ({ tasks: [] }))))
              .tasks
          : [];
      return json({
        wakes: tasks
          .filter((task) => task.threadId !== null && task.enabled && task.nextRunAt !== null)
          .map((task) => ({
            id: task.id,
            threadId: task.threadId,
            title: task.title,
            prompt: task.prompt,
            schedule: task.schedule,
            nextRunAt: task.nextRunAt,
          })),
        handoffs: open,
        releaseManagers: Object.fromEntries(yield* store.releaseManagers()),
        // Roles threads were given (AI-58) and who launched whom, for the
        // dashboard's roles and By PM view.
        roles: Object.fromEntries(yield* store.threadRoles()),
        parents: Object.fromEntries(yield* store.spawnParents()),
        // Standing roles' threads (AI-140): badge and Roles group on the dashboard.
        standingRoles: yield* T4Roles.standingRolesForState,
        issueLinks: yield* store.issueLinks(),
        settleRequests: Object.fromEntries(yield* store.settleRequests()),
        // Threads the user kept open (AI-167): no agent settles or archives them.
        keepOpen: Object.fromEntries(yield* store.keepOpen()),
        // Release managers' queues (AI-71): the dashboard's "on staging" list,
        // with what shipped in the last three days.
        releaseQueue: yield* store.releaseQueue({
          shippedSince: DateTime.formatIso(
            DateTime.makeUnsafe((yield* Clock.currentTimeMillis) - 3 * 86_400_000),
          ),
        }),
        threads: Object.fromEntries(facts.entries()),
        // Runs a thread waits on (watch_workflow_run): it is working, not idle.
        runWatches: yield* Effect.serviceOption(T4RunWatch.T4RunWatch).pipe(
          Effect.flatMap((service) =>
            service._tag === "Some" ? service.value.watches : Effect.succeed([]),
          ),
        ),
        // Who a thread waits on outside t4 (wait_for_reply, AI-143): "Waiting on Dolma".
        replyWatches: yield* Effect.serviceOption(T4ReplyWatch.T4ReplyWatch).pipe(
          Effect.flatMap((service) =>
            service._tag === "Some" ? service.value.watches : Effect.succeed([]),
          ),
          Effect.flatMap((list) =>
            Clock.currentTimeMillis.pipe(Effect.map((nowMs) => ({ list, nowMs }))),
          ),
          Effect.map(({ list, nowMs }) =>
            list.map((w) => ({
              // AI-177: the daily card's id, and whether it is past due there.
              id: w.id,
              overdue: T4ReplyWatch.isOverdue(w, nowMs),
              bumps: w.bumps ?? 0,
              threadId: w.threadId,
              who: w.who,
              about: w.about,
              via: w.via,
              since: DateTime.formatIso(DateTime.makeUnsafe(w.since)),
              deadline: DateTime.formatIso(DateTime.makeUnsafe(w.deadline)),
              lastCheck:
                w.lastCheck > 0 ? DateTime.formatIso(DateTime.makeUnsafe(w.lastCheck)) : null,
              failing: w.failures > 0 ? w.lastError : null,
              // AI-166: following a conversation, not waiting for one answer.
              follow: w.follow === true,
              // AI-429: parsed email thread id / sender addresses for inbox attribution.
              email: T4ReplyWatch.parseEmailWatchTarget(w),
            })),
          ),
        ),
      });
    }),
  ),

  // Every pending question and approval across threads, for the dashboard's
  // approvals list and phone pushes (one call instead of a projection per thread).
  route("GET", "/api/t4/pending", AuthOrchestrationReadScope, () =>
    Effect.gen(function* () {
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const snapshot = yield* threads.getShellSnapshot({ location: "active" });
      const waiting = snapshot.threads.filter(
        (thread) =>
          thread.pendingRuntimeRequest !== null &&
          thread.deletedAt === null &&
          thread.archivedAt === null,
      );
      // The dashboard and its push loop poll this every few seconds and every
      // waiting thread costs two reads: a thread's rows are reused while it is
      // unchanged, for at most PENDING_CACHE_MS. Per thread, so one thread that
      // changes no longer re-reads all of them (usa-rs: 31 waiting, AI-176).
      const now = yield* Clock.currentTimeMillis;
      const waitingIds = new Set<string>(waiting.map((thread) => thread.id));
      for (const id of pendingByThread.keys()) {
        if (!waitingIds.has(id)) pendingByThread.delete(id);
      }
      const all: Array<Record<string, unknown>> = [];
      for (const thread of waiting) {
        const key = `${DateTime.formatIso(thread.updatedAt)}|${thread.activeRunId ?? ""}|${thread.pendingRuntimeRequest?.id ?? ""}`;
        const cached = pendingByThread.get(thread.id);
        if (cached !== undefined && cached.key === key && now - cached.at < PENDING_CACHE_MS) {
          all.push(...cached.rows);
          continue;
        }
        const pending: Array<Record<string, unknown>> = [];
        // Only the item types read below, and tool calls of the running turn
        // alone: a release manager's whole history is 200+ MB, and the
        // dashboard polls this every few seconds.
        const records = yield* threads
          .getProjectThreadRecords(
            { projectId: thread.projectId, threadId: thread.id },
            ["runtimeRequests", "turnItems"],
            { turnItemTypes: ["user_input_request", "approval_request", "secret_request"] },
          )
          .pipe(Effect.orElseSucceed(() => null));
        if (records === null) continue;
        const toolItems =
          thread.activeRunId === null ||
          !records.runtimeRequests.some(
            (r) => r.status === "pending" && r.responseCapability.type === "live",
          )
            ? []
            : yield* threads
                .getProjectThreadRecords(
                  { projectId: thread.projectId, threadId: thread.id },
                  ["turnItems"],
                  { turnItemTypes: ["dynamic_tool"], turnItemRunId: thread.activeRunId },
                )
                .pipe(
                  Effect.map((tools) => tools.turnItems),
                  Effect.orElseSucceed(() => []),
                );
        // A request whose own tool call already ended was abandoned (a steered
        // message aborted the call, and the agent asks again): answering it
        // reaches no one. Builds before the adapter's cancelAbortedRequest left
        // these pending until the turn ended, next to the question asked again.
        const ended = new Set(
          toolItems
            .filter(
              (item) =>
                item.type === "dynamic_tool" &&
                item.nativeItemRef !== null &&
                (item.status === "failed" ||
                  item.status === "completed" ||
                  item.status === "cancelled"),
            )
            .map((item) => item.nativeItemRef?.nativeId),
        );
        const live = records.runtimeRequests.filter(
          (r) =>
            r.status === "pending" &&
            !(r.responseCapability.type === "live" && ended.has(r.nativeRequestRef?.nativeId)),
        );
        // t4 fork: a pending secret request (`request_secret`) waits on the user too;
        // it is entered privately - in T3's card or the dashboard's - never typed into chat.
        for (const item of records.turnItems) {
          if (item.type !== "secret_request" || item.secretStatus !== "pending") continue;
          pending.push({
            threadId: thread.id,
            threadTitle: thread.title,
            projectId: thread.projectId,
            requestId: item.id,
            createdAt: DateTime.formatIso(item.startedAt ?? item.updatedAt),
            kind: "secret",
            title: `Enter a secret: ${item.label}`,
            detail: item.setup?.purpose ?? (item.reason || null),
            fields: item.fields,
            setupUrl: item.url,
            steps: item.setup?.steps,
            options: [],
            label: item.label,
            placeholder: item.placeholder ?? null,
            // `file`: the agent's shell commands can read the value; else no one sees it.
            delivery: item.delivery ?? null,
          });
        }
        for (const request of live) {
          const item = records.turnItems.find(
            (candidate) =>
              (candidate.type === "user_input_request" || candidate.type === "approval_request") &&
              candidate.requestId === request.id,
          );
          const base = {
            threadId: thread.id,
            threadTitle: thread.title,
            projectId: thread.projectId,
            requestId: request.id,
            createdAt: DateTime.formatIso(request.createdAt),
          };
          if (request.kind === "user_input" || item?.type === "user_input_request") {
            const questions = item?.type === "user_input_request" ? item.questions : [];
            const first = questions[0];
            pending.push({
              ...base,
              kind: "question",
              title: first?.question ?? first?.header ?? "Question",
              more: Math.max(0, questions.length - 1),
              options: (first?.options ?? []).map((option) => option.label),
              // t4 fork: what the dashboard needs to answer it (POST .../answer).
              questionId: first?.id ?? null,
              multiSelect: first?.multiSelect === true,
            });
          } else {
            pending.push({
              ...base,
              kind: "permission",
              title:
                item?.title ??
                (item?.type === "approval_request" ? item.requestKind : request.kind),
              detail: item?.type === "approval_request" ? (item.prompt ?? null) : null,
              options: [],
            });
          }
        }
        pendingByThread.set(thread.id, { key, at: now, rows: pending });
        all.push(...pending);
      }

      return json({ pending: all });
    }),
  ),

  // V2's HTTP shell lists active threads only; the dashboard's Archived tab needs these too.
  route("GET", "/api/t4/archived", AuthOrchestrationReadScope, () =>
    Effect.gen(function* () {
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const snapshot = yield* threads.getShellSnapshot({ location: "archive" });
      const archived = [...snapshot.archivedThreads, ...snapshot.threads]
        .filter((thread) => thread.archivedAt !== null && thread.deletedAt === null)
        .toSorted(
          (left, right) =>
            DateTime.toEpochMillis(right.archivedAt ?? right.updatedAt) -
            DateTime.toEpochMillis(left.archivedAt ?? left.updatedAt),
        )
        .slice(0, 500);
      return json({ threads: archived });
    }),
  ),

  route("POST", "/api/t4/launch", AuthOrchestrationOperateScope, () =>
    Effect.gen(function* () {
      const input = yield* body(LaunchBody);
      const launches = yield* ThreadLaunch.ThreadLaunchService;
      const config = yield* T4Config.T4ServerConfig;
      const crypto = yield* SecureRandom.SecureRandom;
      const spawn = yield* T4Spawn.T4Spawn;
      const issues = input.issues ?? [];
      let linked: Effect.Success<ReturnType<typeof T4Spawn.afterLaunch>> | undefined;
      const response = yield* spawn.withLaunchLock(
        { projectId: input.projectId, issues, branch: input.branch },
        Effect.gen(function* () {
          const before = yield* T4Spawn.beforeLaunch({
            caller: undefined,
            projectId: input.projectId,
            issues,
            anyway: input.force === true,
            title: input.title,
            message: input.message,
          });
          if ("refused" in before) {
            return json(
              before.owner === undefined
                ? { error: before.refused }
                : { error: before.refused, owner: before.owner },
              409,
            );
          }
          const modelSelection =
            (input.modelPreset === undefined
              ? undefined
              : config.launchPresets[input.modelPreset]) ??
            input.modelSelection ??
            (yield* clientDefaultModelSelection(input.projectId));
          if (modelSelection === undefined)
            return json(
              { error: "pass modelPreset or modelSelection (the client has no default model)" },
              400,
            );
          const id = yield* crypto.uuidV4().pipe(Effect.orDie);
          // V2 creates the worktree after accepting the launch, so a branch that
          // already exists or is pending checkout would fail later; take a fresh one now.
          let branch = input.branch;
          if (branch !== undefined) {
            const projects = yield* Project.ProjectService;
            const project = Option.getOrUndefined(yield* projects.getById(input.projectId));
            if (project === undefined) return json({ error: "project not found" }, 404);
            const refused = yield* T4Spawn.worktreeRefusal(project);
            if (refused !== undefined) return json({ error: refused }, 400);
            const taken = new Set<string>([
              ...(yield* T4Spawn.localBranchNames(project.workspaceRoot)),
              ...(yield* launches.pendingWorktreeBranches(input.projectId)),
              ...before.preparingBranches,
            ]);
            branch = yield* T4Spawn.pickAvailableBranch(branch, taken, id.slice(0, 4));
          }
          const result = yield* launches.launch({
            commandId: CommandId.make(`t4:launch:${id}`),
            threadId: ThreadId.make(`t4-${id}`),
            projectId: input.projectId,
            title: input.title,
            modelSelection,
            runtimeMode: "full-access",
            interactionMode: "default",
            workspaceStrategy:
              input.branch === undefined
                ? { type: "root" }
                : {
                    type: "worktree",
                    baseRef: input.baseRef ?? "main",
                    branch: branch ?? input.branch,
                    startFromOrigin: true,
                  },
            initialMessage: {
              messageId: MessageId.make(`t4:launch:${id}`),
              text: input.message,
              attachments: [],
            },
            createdBy: "user",
            creationSource: "web",
          });
          const thread = result.projection.thread;
          linked = yield* T4Spawn.afterLaunch({
            caller: undefined,
            threadId: thread.id,
            projectId: thread.projectId,
            issues,
            message: input.message,
          });
          return json({
            threadId: thread.id,
            title: thread.title,
            worktreePath: thread.worktreePath,
            branch: thread.branch,
          });
        }),
      );
      yield* captureLinked(linked);
      return response;
    }),
  ),

  route("POST", "/api/t4/threads/:threadId/restore", AuthOrchestrationOperateScope, (params) =>
    Effect.gen(function* () {
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const crypto = yield* SecureRandom.SecureRandom;
      const threadId = ThreadId.make(params.threadId ?? "");
      const thread = yield* threads.getThreadShell(threadId);
      if (thread === null) return json({ error: "thread not found" }, 404);
      const done: Array<string> = [];
      const command = (type: string) =>
        crypto.uuidV4().pipe(
          Effect.orDie,
          Effect.map((uuid) => CommandId.make(`t4:restore:${type}:${uuid}`)),
        );
      if (thread.archivedAt !== null) {
        yield* threads.dispatch({
          type: "thread.unarchive",
          commandId: yield* command("unarchive"),
          threadId,
        });
        done.push("unarchived");
      }
      if (isSettled(thread)) {
        yield* threads.dispatch({
          type: "thread.unsettle",
          commandId: yield* command("unsettle"),
          threadId,
          reason: "user",
        });
        done.push("unsettled");
      }
      const now = yield* Clock.currentTimeMillis;
      if (thread.snoozedUntil != null && DateTime.toEpochMillis(thread.snoozedUntil) > now) {
        yield* threads.dispatch({
          type: "thread.unsnooze",
          commandId: yield* command("unsnooze"),
          threadId,
          reason: "user",
        });
        done.push("unsnoozed");
      }
      return json({ threadId, restored: done });
    }),
  ),

  // Import the project's recent Claude Code / Codex CLI sessions (the last 30
  // days, run in its folder) as T3 threads, as the welcome wizard's import step
  // does (the only place T3's web app offers it), to move a session started
  // outside T3 into a client.
  route(
    "POST",
    "/api/t4/projects/:projectId/import-sessions",
    AuthOrchestrationOperateScope,
    (params) =>
      Effect.gen(function* () {
        const importer = yield* Effect.serviceOption(AgentSessionImporter.AgentSessionImporter);
        if (Option.isNone(importer))
          return json({ error: "session import is not available here" }, 501);
        const result = yield* importer.value
          .importRecentAgentThreads({ projectId: ProjectId.make(params.projectId ?? "") })
          .pipe(
            Effect.catch((error) =>
              Effect.succeed({ error: String((error as { message?: string }).message ?? error) }),
            ),
          );
        return "error" in result ? json(result, 400) : json(result);
      }),
  ),

  // `t4 run`'s throwaway threads.
  // AI-167: the dashboard row menu's Keep open / Allow settling.
  route("POST", "/api/t4/threads/:threadId/keep-open", AuthOrchestrationOperateScope, (params) =>
    Effect.gen(function* () {
      const input = yield* body(KeepOpenBody);
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const store = yield* T4Store.T4Store;
      const threadId = ThreadId.make(params.threadId ?? "");
      const thread = yield* threads.getThreadShell(threadId);
      if (thread === null) return json({ error: "thread not found" }, 404);
      const at = DateTime.formatIso(DateTime.makeUnsafe(yield* Clock.currentTimeMillis));
      yield* store.setKeepOpen(threadId, input.keepOpen ? { at, by: "user" } : null);
      if (input.keepOpen) yield* store.clearSettleRequest(threadId);
      return json({ threadId, keepOpen: input.keepOpen });
    }),
  ),

  route("POST", "/api/t4/threads/:threadId/delete", AuthOrchestrationOperateScope, (params) =>
    Effect.gen(function* () {
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const crypto = yield* SecureRandom.SecureRandom;
      const threadId = ThreadId.make(params.threadId ?? "");
      if ((yield* threads.getThreadShell(threadId)) === null)
        return json({ error: "thread not found" }, 404);
      const uuid = yield* crypto.uuidV4().pipe(Effect.orDie);
      yield* threads.dispatch({
        type: "thread.delete",
        commandId: CommandId.make(`t4:delete:${uuid}`),
        threadId,
      });
      return json({ threadId, deleted: true });
    }),
  ),

  // The user gives a thread its role from the dashboard (AI-58).
  route("POST", "/api/t4/threads/:threadId/role", AuthOrchestrationOperateScope, (params) =>
    Effect.gen(function* () {
      const input = yield* body(RoleBody);
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const store = yield* T4Store.T4Store;
      const thread = yield* threads.getThreadShell(ThreadId.make(params.threadId ?? ""));
      if (thread === null) return json({ error: "thread not found" }, 404);
      yield* store.setThreadRole(thread.id, input.role);
      return json({ threadId: thread.id, role: input.role });
    }),
  ),

  route("POST", "/api/t4/threads/:threadId/message", AuthOrchestrationOperateScope, (params) =>
    Effect.gen(function* () {
      const input = yield* body(MessageBody);
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const delivery = yield* T4Delivery.T4Delivery;
      const thread = yield* threads.getThreadShell(ThreadId.make(params.threadId ?? ""));
      if (thread === null) return json({ error: "thread not found" }, 404);
      const isSystem = input.createdBy === "system";
      const result = yield* delivery.deliver({
        target: thread,
        text: input.text,
        interrupt: input.interrupt === true,
        createdBy: isSystem ? "system" : "user",
        creationSource: isSystem ? "server" : "web",
      });
      return json({ threadId: thread.id, messageId: result.messageId, delivery: result.delivery });
    }),
  ),

  // Scheduled sessions (t4/T4Schedules.ts): a prompt that starts a fresh thread
  // on a cron schedule, managed from the dashboard's client settings.
  route("GET", "/api/t4/schedules", AuthOrchestrationReadScope, () =>
    T4Schedules.listSchedules().pipe(Effect.map((schedules) => json({ schedules }))),
  ),
  route("POST", "/api/t4/schedules", AuthOrchestrationOperateScope, () =>
    Effect.gen(function* () {
      const input = yield* body(T4Schedules.SaveScheduleBody);
      if (input.title.trim().length === 0 || input.prompt.trim().length === 0) {
        return json({ error: "a schedule needs a title and a prompt" }, 400);
      }
      const saved = yield* T4Schedules.saveSchedule(input).pipe(
        Effect.catch((error) =>
          Effect.succeed({ error: String((error as { message?: unknown }).message ?? error) }),
        ),
      );
      return "error" in saved ? json({ error: saved.error }, 400) : json({ task: saved.task });
    }),
  ),
  route("POST", "/api/t4/schedules/:id/delete", AuthOrchestrationOperateScope, (params) =>
    T4Schedules.deleteSchedule(params.id ?? "").pipe(Effect.map(() => json({ deleted: true }))),
  ),
  route("POST", "/api/t4/schedules/:id/run", AuthOrchestrationOperateScope, (params) =>
    Effect.gen(function* () {
      const scheduled = yield* ScheduledTasks.ScheduledTaskService;
      const result = yield* scheduled.runNow({ id: ScheduledTaskId.make(params.id ?? "") });
      return json({ threadId: result.threadId });
    }),
  ),

  // Standing roles (t4/T4Roles.ts, AI-140), managed from the dashboard's Roles tab.
  route("GET", "/api/t4/roles", AuthOrchestrationReadScope, () =>
    T4Roles.listRoles().pipe(Effect.map((result) => json(result))),
  ),
  route("POST", "/api/t4/roles", AuthOrchestrationOperateScope, () =>
    Effect.gen(function* () {
      const input = yield* body(T4Roles.SaveRoleBody);
      const saved = yield* T4Roles.saveRole(input).pipe(
        Effect.catch((error) =>
          Effect.succeed({ error: String((error as { message?: unknown }).message ?? error) }),
        ),
      );
      return "error" in saved ? json({ error: saved.error }, 400) : json({ role: saved.role });
    }),
  ),
  route("POST", "/api/t4/roles/release-manager", AuthOrchestrationOperateScope, () =>
    Effect.gen(function* () {
      const input = yield* body(T4Roles.RmCompactionBody);
      return json({
        releaseManager: yield* T4Roles.setReleaseManagerCompaction(input.compactAtTokens),
      });
    }),
  ),
  route("POST", "/api/t4/roles/:id/delete", AuthOrchestrationOperateScope, (params) =>
    T4Roles.deleteRole(params.id ?? "").pipe(
      Effect.map((result) => ("error" in result ? json(result, 404) : json(result))),
    ),
  ),
  route("POST", "/api/t4/roles/:id/run", AuthOrchestrationOperateScope, (params) =>
    Effect.gen(function* () {
      const input = yield* body(T4Roles.RunRoleBody);
      const result = yield* T4Roles.runRole(params.id ?? "", input.triggerId);
      return "error" in result ? json(result, 404) : json(result);
    }),
  ),

  // t4 fork (AI-168): what will bring a thread back after its turn - for the
  // turn-end guard hook, which asks at every turn end that says it waits.
  // A Codex hook names its turn instead (`-` with `?codexTurn=`).
  route("GET", "/api/t4/threads/:threadId/wake-sources", AuthOrchestrationReadScope, (params) =>
    Effect.gen(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;
      const codexTurn = new URL(request.url, "http://t4.local").searchParams.get("codexTurn");
      const threadId = codexTurn ? yield* threadOfCodexTurn(codexTurn) : (params.threadId ?? "");
      const sources = threadId ? yield* wakeSourcesFor(threadId) : null;
      return sources === null ? json({ error: "thread not found" }, 404) : json(sources);
    }),
  ),

  // t4 fork (AI-172): what the user typed in a thread, their answers on cards and what is
  // open, for t4's hooks (after a compaction; before a card is posted). Read on demand.
  route("GET", "/api/t4/threads/:threadId/context", AuthOrchestrationReadScope, (params) =>
    Effect.gen(function* () {
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const threadId = ThreadId.make(params.threadId ?? "");
      const thread = yield* threads.getThreadShell(threadId);
      if (thread === null) return json({ error: "thread not found" }, 404);
      const context = yield* readThreadContext(threadId);
      // Open threads outside this one's launch family whose titles look like the same work: the
      // hook names them before a plan card goes up ("another session is working on same thing").
      const ledger = yield* T4Ledger.T4Ledger;
      const store = yield* T4Store.T4Store;
      const world = yield* ledger.world();
      const parents = yield* store.spawnParents();
      const related = relatedThreads({
        me: thread,
        threads: world.threads.filter(
          (candidate) =>
            candidate.projectId === thread.projectId &&
            !isRetired(candidate) &&
            candidate.lineage.relationshipToParent !== "subagent" &&
            !ledger.isReleaseManager(world, candidate) &&
            world.standingRoles?.has(candidate.id) !== true,
        ),
        parents,
      }).map((candidate) => ({
        threadId: candidate.thread.id,
        shortId: shortId(candidate.thread.id),
        title: candidate.thread.title,
        shared: candidate.shared,
      }));
      return json({
        threadId,
        title: thread.title,
        ...context,
        related,
      });
    }),
  ),

  // The dashboard answers a one-question card the way T3's own card does.
  // t4 fork: an open question in full, with what the agent wrote around it
  // (the messages of the turn that asked), for the dashboard's own question
  // window. Read on demand, never polled.
  route("GET", "/api/t4/threads/:threadId/question", AuthOrchestrationReadScope, (params) =>
    Effect.gen(function* () {
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const request = yield* HttpServerRequest.HttpServerRequest;
      const requestId = new URL(request.url, "http://t4.local").searchParams.get("requestId");
      const threadId = ThreadId.make(params.threadId ?? "");
      const thread = yield* threads.getThreadShell(threadId);
      if (thread === null) return json({ error: "thread not found" }, 404);
      const records = yield* threads.getProjectThreadRecords(
        { projectId: thread.projectId, threadId },
        ["turnItems", "runtimeRequests"],
        { turnItemTypes: ["user_input_request"] },
      );
      const open = records.runtimeRequests.find(
        (candidate) =>
          candidate.status === "pending" && (requestId === null || candidate.id === requestId),
      );
      if (open === undefined) return json({ error: "that question is no longer open" }, 409);
      const item = records.turnItems.find(
        (candidate) => candidate.type === "user_input_request" && candidate.requestId === open.id,
      );
      if (item?.type !== "user_input_request") return json({ error: "not a question" }, 400);
      // The turn that asked and any since (a follow-up and its reply), at most six.
      const runs =
        item.runId === null
          ? []
          : yield* threads
              .getProjectThreadRecords({ projectId: thread.projectId, threadId }, ["runs"])
              .pipe(
                Effect.map((r) => r.runs),
                Effect.orElseSucceed(() => []),
              );
      const asked = runs.find((run) => run.id === item.runId);
      const runIds =
        asked === undefined
          ? item.runId === null
            ? []
            : [item.runId]
          : runs
              .filter((run) => run.ordinal >= asked.ordinal)
              .sort((a, b) => a.ordinal - b.ordinal)
              .slice(0, 6)
              .map((run) => run.id);
      const messages =
        runIds.length === 0
          ? []
          : yield* threads
              .getProjectThreadRecords({ projectId: thread.projectId, threadId }, ["messages"], {
                messageRunIds: runIds,
              })
              .pipe(
                Effect.map((r) => r.messages),
                Effect.orElseSucceed(() => []),
              );
      // AI-154: what the agent posted with `send_to_user` is a tool call, not a
      // message; the user saw it in the thread, so the window shows it too.
      const sentItems =
        runIds.length === 0
          ? []
          : yield* threads
              .getProjectThreadRecords({ projectId: thread.projectId, threadId }, ["turnItems"], {
                turnItemTypes: ["dynamic_tool"],
                turnItemRunIds: runIds,
              })
              .pipe(
                Effect.map((r) => r.turnItems),
                Effect.orElseSucceed(() => []),
              );
      const sent = sentItems.flatMap((candidate) => {
        if (candidate.type !== "dynamic_tool" || candidate.status !== "completed") return [];
        const text = sentMessageFromToolItem(candidate);
        if (text === undefined || text.trim().length === 0) return [];
        const at = candidate.completedAt ?? candidate.startedAt ?? candidate.updatedAt;
        return [
          {
            role: "assistant",
            text,
            createdAt: DateTime.toEpochMillis(at),
            runId: candidate.runId,
            sent: true,
          },
        ];
      });
      const said = [
        ...messages
          .filter((m) => m.role !== "system" && m.text.trim().length > 0)
          .map((m) => ({
            role: m.role as string,
            text: m.text,
            createdAt: DateTime.toEpochMillis(m.createdAt),
            runId: m.runId,
          })),
        ...sent,
      ].toSorted((a, b) => a.createdAt - b.createdAt);
      const askedAt = DateTime.toEpochMillis(open.createdAt);
      const prevAskAt = previousAskAt({
        askedAt,
        askedRunId: item.runId,
        openRequestId: open.id,
        requestItems: records.turnItems.flatMap((candidate) =>
          candidate.type === "user_input_request"
            ? [
                {
                  requestId: candidate.requestId,
                  runId: candidate.runId,
                  at: DateTime.toEpochMillis(
                    candidate.startedAt ?? candidate.completedAt ?? candidate.updatedAt,
                  ),
                },
              ]
            : [],
        ),
        runtimeRequests: records.runtimeRequests.map((candidate) => ({
          id: candidate.id,
          createdAt: DateTime.toEpochMillis(candidate.createdAt),
        })),
        toolItems: sentItems.flatMap((candidate) =>
          candidate.type === "dynamic_tool"
            ? [
                {
                  runId: candidate.runId,
                  status: candidate.status,
                  toolName: candidate.toolName,
                  output: candidate.output,
                  at: DateTime.toEpochMillis(
                    candidate.completedAt ?? candidate.startedAt ?? candidate.updatedAt,
                  ),
                },
              ]
            : [],
        ),
      });
      // AI-116: the brief is kept apart, so later messages (handoffs, the agent's
      // replies) never push it out of the window.
      const brief = questionBrief({
        said,
        askedAt,
        askedRunId: item.runId,
        ...(prevAskAt === undefined ? {} : { prevAskAt }),
      });
      const shown = (m: QuestionMessage<(typeof said)[number]["runId"]>) => ({
        role: m.role,
        text: m.text,
        createdAt: DateTime.formatIso(DateTime.makeUnsafe(m.createdAt)),
        runId: m.runId,
      });
      const renderedQuestions = item.questions.map((q) => ({
        id: q.id,
        header: q.header,
        question: q.question,
        multiSelect: q.multiSelect === true,
        options: q.options.map(({ label, description, preview }) => ({
          label,
          description,
          preview,
        })),
      }));
      // AI-436: when unresolved earlier card feedback exists, build an optional typed
      // reconciliationOffer with an immutable per-snapshot offerId while leaving options untouched.
      // Any limit or read failure omits the offer cleanly so GET /question never returns 500.
      const single = renderedQuestions.length === 1 ? renderedQuestions[0] : undefined;
      const cardHeader =
        single && !single.multiSelect ? reconcilingHeaderOf(single.header) : undefined;
      const targetOptionLabels =
        single && cardHeader
          ? nonEmpty(
              single.options
                .filter((opt) => isPositiveOptionLabel(cardHeader, opt.label, single))
                .map((opt) => opt.label),
            )
          : undefined;
      const reconciliationOffer =
        single && cardHeader && targetOptionLabels
          ? yield* Effect.gen(function* () {
              const sqlOpt = yield* Effect.serviceOption(SqlClient.SqlClient);
              const storeOpt = yield* Effect.serviceOption(T4Store.T4Store);
              const procOpt = yield* Effect.serviceOption(ProcessRunner.ProcessRunner);
              if (Option.isNone(sqlOpt) || Option.isNone(storeOpt) || Option.isNone(procOpt)) {
                return undefined;
              }
              const store = storeOpt.value;
              const links = (yield* store.issueLinks(threadId)).filter(
                (link) => link.provider === "linear",
              );
              if (!links.length || links.length > MAX_RECONCILIATION_ITEMS) return undefined;
              const releases = yield* store.releaseQueue({
                ownerThreadId: threadId,
                shippedSince: "",
              });
              // Post-ship Update cards can resolve earlier Plan/Question redirects only after
              // shipping with no active unshipped releases still queued.
              if (cardHeader === "update" && !hasShippedReleaseOnly(releases)) return undefined;
              const earliest = earliestReleaseStart(releases);
              const { pending, activeLinks, truncated } = yield* readPendingCardFeedback(threadId, {
                store,
                links,
                cardHeader,
                beforeOrdinal: item.ordinal,
                ...(earliest ? { earliestDeliveryAt: earliest } : {}),
              }).pipe(Effect.provideService(SqlClient.SqlClient, sqlOpt.value));
              if (
                truncated ||
                !pending.length ||
                pending.length > MAX_RECONCILIATION_ITEMS ||
                !activeLinks.length ||
                activeLinks.length > MAX_RECONCILIATION_ITEMS
              ) {
                return undefined;
              }
              let totalChars = 0;
              for (const entry of pending) {
                if (!entry.text || entry.text.length > MAX_OFFER_NOTE_CHARS) return undefined;
                totalChars += entry.text.length;
                if (totalChars > MAX_OFFER_TOTAL_CHARS) return undefined;
              }
              const activeIds = activeLinks.map((link) => link.identifier).toSorted();
              const issueOwnersBefore = yield* readExclusiveIssueOwnership(
                store,
                threadId,
                activeIds,
              );
              const releaseOwnersBefore = yield* readReleaseOwnership(store, threadId, releases);
              if (!issueOwnersBefore || !releaseOwnersBefore) return undefined;
              const issues = yield* readIssues(procOpt.value, activeIds);
              if (
                !issues ||
                issues.length !== activeIds.length ||
                !issues.every(
                  (issue) =>
                    issue.total > 0 &&
                    issue.outcomes.length <= MAX_RECONCILIATION_OUTCOMES &&
                    (cardHeader !== "update" ||
                      (issue.completed &&
                        issue.openChildren === 0 &&
                        issue.checked === issue.total)),
                )
              ) {
                return undefined;
              }
              // Re-check ownership and delivery after external readIssues I/O so GET never
              // mints an offer from a torn snapshot.
              const linksAfter = (yield* store.issueLinks(threadId)).filter(
                (link) => link.provider === "linear",
              );
              const releasesAfter = yield* store.releaseQueue({
                ownerThreadId: threadId,
                shippedSince: "",
              });
              if (cardHeader === "update" && !hasShippedReleaseOnly(releasesAfter)) {
                return undefined;
              }
              const earliestAfter = earliestReleaseStart(releasesAfter);
              const pendingAfter = yield* readPendingCardFeedback(threadId, {
                store,
                links: linksAfter,
                cardHeader,
                beforeOrdinal: item.ordinal,
                ...(earliestAfter ? { earliestDeliveryAt: earliestAfter } : {}),
              }).pipe(Effect.provideService(SqlClient.SqlClient, sqlOpt.value));
              const activeIdsAfter = pendingAfter.activeLinks
                .map((link) => link.identifier)
                .toSorted();
              if (
                pendingAfter.truncated ||
                !sameStringList(activeIdsAfter, activeIds) ||
                pendingAfter.pending.length !== pending.length ||
                !pendingAfter.pending.every(
                  (entry, idx) =>
                    entry.requestId === pending[idx]!.requestId &&
                    entry.questionId === pending[idx]!.questionId &&
                    entry.at === pending[idx]!.at &&
                    entry.answerDigest === pending[idx]!.answerDigest,
                )
              ) {
                return undefined;
              }
              const issueOwnersAfter = yield* readExclusiveIssueOwnership(
                store,
                threadId,
                activeIdsAfter,
              );
              const releaseOwnersAfter = yield* readReleaseOwnership(
                store,
                threadId,
                releasesAfter,
              );
              if (
                !issueOwnersAfter ||
                !releaseOwnersAfter ||
                !sameReleaseSnapshots(releaseOwnersAfter, releaseOwnersBefore) ||
                !activeIdsAfter.every(
                  (identifier) =>
                    issueOwnersAfter.get(identifier) === issueOwnersBefore.get(identifier),
                )
              ) {
                return undefined;
              }
              const sortedIssues = issues.toSorted((left, right) =>
                left.identifier.localeCompare(right.identifier),
              );
              const displayedIssues = nonEmpty(
                sortedIssues.map((issue) => ({
                  identifier: issue.identifier,
                  checked: issue.checked,
                  total: issue.total,
                })),
              );
              if (!displayedIssues) return undefined;
              const decodedBinding = decodeReconciliationBinding({
                feedback: pending.map((entry) => ({
                  requestId: entry.requestId,
                  questionId: entry.questionId,
                  at: entry.at,
                  answerDigest: entry.answerDigest,
                })),
                issues: sortedIssues.map((issue) => ({
                  identifier: issue.identifier,
                  revision: issue.revision,
                  ...(issue.outcomes.length > 0 ? { outcomes: issue.outcomes } : {}),
                  assignmentId: issueOwnersAfter.get(issue.identifier) ?? null,
                })),
              });
              if (Option.isNone(decodedBinding)) return undefined;
              const binding = decodedBinding.value;
              const nowMs = yield* Clock.currentTimeMillis;
              const issuedBucket = Math.floor(nowMs / RECONCILIATION_OFFER_BUCKET_MS);
              const fingerprint = encodeOfferFingerprint({
                threadId,
                requestId: open.id,
                questionId: single.id,
                targetOptionLabels,
                displayedIssues,
                releaseOwners: releaseOwnersAfter,
                binding,
                issuedBucket,
              });
              if (Option.isNone(fingerprint)) return undefined;
              const offerId = sha256Hex(fingerprint.value);
              const key = reconciliationOfferKey(threadId, open.id, offerId);
              const existingRaw = yield* store.meta(key);
              const existing = existingRaw
                ? Option.getOrUndefined(decodeReconciliationOffer(existingRaw))
                : undefined;
              let expiresAtMs: number;
              if (existing && existing.offerId === offerId && existing.requestId === open.id) {
                // Strictly immutable: never extend or revive an existing offerId's original expiry.
                if (nowMs > existing.expiresAtMs) return undefined;
                expiresAtMs = existing.expiresAtMs;
              } else {
                expiresAtMs = nowMs + RECONCILIATION_OFFER_TTL_MS;
                const encoded = encodeReconciliationOffer({
                  version: 4,
                  offerId,
                  requestId: open.id,
                  questionId: single.id,
                  targetOptionLabels,
                  createdAtMs: nowMs,
                  expiresAtMs,
                  displayedIssues,
                  releaseOwners: releaseOwnersAfter,
                  binding,
                });
                if (Option.isNone(encoded)) return undefined;
                const inserted = yield* store.compareSetMeta(key, undefined, encoded.value);
                if (!inserted) {
                  const racedRaw = yield* store.meta(key);
                  const raced = racedRaw
                    ? Option.getOrUndefined(decodeReconciliationOffer(racedRaw))
                    : undefined;
                  if (
                    !raced ||
                    raced.offerId !== offerId ||
                    raced.requestId !== open.id ||
                    nowMs > raced.expiresAtMs
                  ) {
                    return undefined;
                  }
                  expiresAtMs = raced.expiresAtMs;
                }
              }
              return {
                offerId,
                expiresAt: DateTime.formatIso(DateTime.makeUnsafe(expiresAtMs)),
                questionId: single.id,
                targetOptionLabels,
                feedback: pending.map((entry) => ({
                  requestId: entry.requestId,
                  questionId: entry.questionId,
                  at: entry.at,
                  header: entry.rawHeader || entry.header,
                  question: entry.question,
                  ...(entry.option ? { option: entry.option } : {}),
                  text: entry.text,
                })),
                issues: displayedIssues,
              };
            }).pipe(Effect.catchCause(() => Effect.undefined))
          : undefined;
      return json({
        requestId: open.id,
        threadId,
        title: thread.title,
        responseMode: open.responseCapability.type,
        askedAt: DateTime.formatIso(open.createdAt),
        askedRunId: item.runId,
        questions: renderedQuestions,
        ...(reconciliationOffer === undefined ? {} : { reconciliationOffer }),
        brief:
          brief === undefined
            ? null
            : {
                ...shown(brief),
                ...(brief.parts === undefined ? {} : { parts: brief.parts.map(shown) }),
              },
        messages: said.slice(-12).map(shown),
      });
    }),
  ),

  route("POST", "/api/t4/threads/:threadId/answer", AuthOrchestrationOperateScope, (params) =>
    Effect.gen(function* () {
      const input = yield* body(AnswerBody);
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const crypto = yield* SecureRandom.SecureRandom;
      const threadId = ThreadId.make(params.threadId ?? "");
      const thread = yield* threads.getThreadShell(threadId);
      if (thread === null) return json({ error: "thread not found" }, 404);
      const readRequests = threads.getProjectThreadRecords(
        { projectId: thread.projectId, threadId },
        ["turnItems", "runtimeRequests"],
        { turnItemTypes: ["user_input_request"] },
      );
      const records = yield* readRequests;
      const request = records.runtimeRequests.find((candidate) => candidate.id === input.requestId);
      if (request === undefined) return json({ error: "that question is no longer open" }, 409);
      const item = records.turnItems.find(
        (candidate) =>
          candidate.type === "user_input_request" && candidate.requestId === request.id,
      );
      const questions = item?.type === "user_input_request" ? item.questions : [];
      if (questions.length === 0) return json({ error: "that request asks no question" }, 400);
      const clean = (raw: typeof AnswerValue.Type) =>
        typeof raw === "string"
          ? raw.trim()
          : raw.map((pick) => pick.trim()).filter((pick) => pick.length > 0);
      const given: Record<string, typeof AnswerValue.Type> =
        input.answers ??
        (input.answer !== undefined && questions.length === 1
          ? { [questions[0]!.id]: input.answer }
          : {});
      const answers: Record<string, string | ReadonlyArray<string>> = {};
      for (const question of questions) {
        const raw = given[question.id];
        const answer = raw === undefined ? "" : clean(raw);
        if (answer.length === 0)
          return json(
            { error: `answer every question (missing: ${question.header || question.question})` },
            400,
          );
        answers[question.id] = answer;
      }
      const storeOpt = yield* Effect.serviceOption(T4Store.T4Store);
      const sqlOpt = yield* Effect.serviceOption(SqlClient.SqlClient);
      const procOpt = yield* Effect.serviceOption(ProcessRunner.ProcessRunner);
      const offerPrefix = reconciliationOfferPrefix(threadId, request.id);
      const requestedOfferId = input.reconciliationOfferId;
      const commandId = dashboardAnswerCommandId(
        request.id,
        input.submissionId,
        yield* crypto.uuidV4(),
      );
      const accepted = (extra: Record<string, unknown> = {}) => {
        pendingByThread.clear();
        return json({ ok: true, ...extra });
      };
      // A retry of a submission that already landed replays its first result before offer checks.
      if (request.status !== "pending" && input.submissionId !== undefined) {
        const replay = yield* threads
          .dispatch({
            type: "runtime-request.respond",
            commandId,
            threadId,
            requestId: request.id,
            answers,
            answeredBy: "user",
          })
          .pipe(Effect.result);
        if (
          replay._tag === "Success" &&
          replay.success.replayed === true &&
          (requestedOfferId === undefined ||
            (item?.type === "user_input_request" &&
              item.questionAnswer?.reconciliation !== undefined))
        ) {
          return accepted({ replayed: true });
        }
      }
      let reconciliation: CardReconciliationBinding | undefined;
      let recheckOfferBeforeDispatch: (() => Effect.Effect<string | undefined>) | undefined;
      let recheckOfferUnderLock: Effect.Effect<string | undefined> | undefined;
      if (requestedOfferId !== undefined) {
        if (request.status !== "pending") {
          return json({ error: CLOSED_RECONCILIATION_MESSAGE }, 409);
        }
        if (
          !OFFER_ID_PATTERN.test(requestedOfferId) ||
          Option.isNone(storeOpt) ||
          Option.isNone(sqlOpt) ||
          Option.isNone(procOpt)
        ) {
          return json({ error: STALE_RECONCILIATION_OFFER_MESSAGE }, 409);
        }
        const store = storeOpt.value;
        const sql = sqlOpt.value;
        const proc = procOpt.value;
        const offerKey = reconciliationOfferKey(threadId, request.id, requestedOfferId);
        const rawOfferResult = yield* store.meta(offerKey).pipe(Effect.result);
        if (rawOfferResult._tag === "Failure" || !rawOfferResult.success) {
          return json({ error: STALE_RECONCILIATION_OFFER_MESSAGE }, 409);
        }
        const offer = Option.getOrUndefined(decodeReconciliationOffer(rawOfferResult.success));
        if (
          !offer ||
          offer.offerId !== requestedOfferId ||
          offer.requestId !== request.id ||
          questions.length !== 1 ||
          questions[0]!.id !== offer.questionId ||
          item?.type !== "user_input_request"
        ) {
          return json({ error: STALE_RECONCILIATION_OFFER_MESSAGE }, 409);
        }
        const pickedRaw = answers[offer.questionId];
        const picked =
          typeof pickedRaw === "string"
            ? pickedRaw
            : Array.isArray(pickedRaw) && pickedRaw.length === 1
              ? pickedRaw[0]
              : undefined;
        if (!picked || !offer.targetOptionLabels.includes(picked)) {
          return json({ error: UNMODIFIED_RECONCILIATION_MESSAGE }, 409);
        }
        const cardHeader = reconcilingHeaderOf(questions[0]!.header);
        if (!cardHeader) {
          return json({ error: STALE_RECONCILIATION_OFFER_MESSAGE }, 409);
        }
        const boundIds = offer.binding.issues.map((issue) => issue.identifier).toSorted();
        const boundFeedbackKeys = new Set(
          offer.binding.feedback.map(
            (target) =>
              `${target.requestId}:${target.questionId}:${target.at}:${target.answerDigest}`,
          ),
        );
        // Pure local SQLite + T4Store verification gate (zero subprocess I/O): runs before
        // readIssues, before dispatch, and again under the Orchestrator thread lock right
        // before commit so late or mid-flight changes fail closed with HTTP 409.
        const verifyLocalOfferState = Effect.fn("t4.T4Http.verifyReconciliationOffer")(function* (
          skipRequestStatusCheck = false,
        ) {
          const nowMs = yield* Clock.currentTimeMillis;
          if (nowMs > offer.expiresAtMs) {
            return EXPIRED_RECONCILIATION_OFFER_MESSAGE;
          }
          const storedRawResult = yield* store.meta(offerKey).pipe(Effect.result);
          if (storedRawResult._tag === "Failure" || !storedRawResult.success) {
            return STALE_RECONCILIATION_OFFER_MESSAGE;
          }
          const storedNow = Option.getOrUndefined(
            decodeReconciliationOffer(storedRawResult.success),
          );
          if (!storedNow || storedNow.offerId !== offer.offerId) {
            return STALE_RECONCILIATION_OFFER_MESSAGE;
          }
          if (!skipRequestStatusCheck) {
            const reqNowResult = yield* readRequests.pipe(Effect.result);
            if (
              reqNowResult._tag === "Failure" ||
              reqNowResult.success.runtimeRequests.find((r) => r.id === request.id)?.status !==
                "pending"
            ) {
              return CLOSED_RECONCILIATION_MESSAGE;
            }
          }
          const verifiedResult = yield* verifyCardFeedbackTargets(
            threadId,
            offer.binding.feedback,
          ).pipe(Effect.provideService(SqlClient.SqlClient, sql), Effect.result);
          if (verifiedResult._tag === "Failure" || !verifiedResult.success) {
            return STALE_RECONCILIATION_OFFER_MESSAGE;
          }
          const linksResult = yield* store.issueLinks(threadId).pipe(Effect.result);
          if (linksResult._tag === "Failure") {
            return STALE_RECONCILIATION_OFFER_MESSAGE;
          }
          const links = linksResult.success.filter((link) => link.provider === "linear");
          const releasesResult = yield* store
            .releaseQueue({ ownerThreadId: threadId, shippedSince: "" })
            .pipe(Effect.result);
          if (releasesResult._tag === "Failure") {
            return STALE_RECONCILIATION_OFFER_MESSAGE;
          }
          if (cardHeader === "update" && !hasShippedReleaseOnly(releasesResult.success)) {
            return STALE_RECONCILIATION_OFFER_MESSAGE;
          }
          const liveReleasesResult = yield* readReleaseOwnership(
            store,
            threadId,
            releasesResult.success,
          ).pipe(Effect.result);
          if (
            liveReleasesResult._tag === "Failure" ||
            !liveReleasesResult.success ||
            !sameReleaseSnapshots(liveReleasesResult.success, offer.releaseOwners)
          ) {
            return STALE_RECONCILIATION_OFFER_MESSAGE;
          }
          const earliest = earliestReleaseStart(releasesResult.success);
          const intentsResult = yield* readCompletionIntents([threadId], {
            store,
            links,
            ...(earliest ? { earliestDeliveryAt: new Map([[threadId, earliest]]) } : {}),
          }).pipe(Effect.provideService(SqlClient.SqlClient, sql), Effect.result);
          if (intentsResult._tag === "Failure") {
            return STALE_RECONCILIATION_OFFER_MESSAGE;
          }
          const currentIntent = intentsResult.success.get(threadId);
          if (
            currentIntent?.intent === "pause" ||
            currentIntent?.intent === "stop" ||
            currentIntent?.unavailable
          ) {
            return STALE_RECONCILIATION_OFFER_MESSAGE;
          }
          const activeIds = links
            .filter((link) => !issueDeferred(currentIntent, link))
            .map((link) => link.identifier)
            .toSorted();
          if (!activeIds.length || !sameStringList(activeIds, boundIds)) {
            return STALE_RECONCILIATION_OFFER_MESSAGE;
          }
          const liveOwnersResult = yield* readExclusiveIssueOwnership(
            store,
            threadId,
            activeIds,
          ).pipe(Effect.result);
          if (liveOwnersResult._tag === "Failure" || !liveOwnersResult.success) {
            return STALE_RECONCILIATION_OFFER_MESSAGE;
          }
          for (const boundIssue of offer.binding.issues) {
            if (
              boundIssue.assignmentId === undefined ||
              liveOwnersResult.success.get(boundIssue.identifier) !== boundIssue.assignmentId
            ) {
              return STALE_RECONCILIATION_OFFER_MESSAGE;
            }
          }
          const pendingResult = yield* readPendingCardFeedback(threadId, {
            store,
            links,
            cardHeader,
            beforeOrdinal: item.ordinal,
            ...(earliest ? { earliestDeliveryAt: earliest } : {}),
            ...(currentIntent ? { intent: currentIntent } : {}),
          }).pipe(Effect.provideService(SqlClient.SqlClient, sql), Effect.result);
          if (pendingResult._tag === "Failure" || pendingResult.success.truncated) {
            return STALE_RECONCILIATION_OFFER_MESSAGE;
          }
          const liveFeedbackKeys = new Set(
            pendingResult.success.pending.map(
              (entry) => `${entry.requestId}:${entry.questionId}:${entry.at}:${entry.answerDigest}`,
            ),
          );
          if (
            liveFeedbackKeys.size !== boundFeedbackKeys.size ||
            ![...liveFeedbackKeys].every((key) => boundFeedbackKeys.has(key))
          ) {
            return STALE_RECONCILIATION_OFFER_MESSAGE;
          }
          return undefined;
        });
        const preError = yield* verifyLocalOfferState();
        if (preError !== undefined) {
          return json({ error: preError }, 409);
        }
        const liveIssuesResult = yield* readIssues(proc, boundIds).pipe(Effect.result);
        if (
          liveIssuesResult._tag === "Failure" ||
          !liveIssuesResult.success ||
          liveIssuesResult.success.length !== offer.binding.issues.length
        ) {
          return json({ error: STALE_RECONCILIATION_OFFER_MESSAGE }, 409);
        }
        const liveById = new Map(
          liveIssuesResult.success.map((issue) => [issue.identifier, issue]),
        );
        const displayedById = new Map(
          offer.displayedIssues.map((issue) => [issue.identifier, issue]),
        );
        if (displayedById.size !== offer.binding.issues.length) {
          return json({ error: STALE_RECONCILIATION_OFFER_MESSAGE }, 409);
        }
        for (const boundIssue of offer.binding.issues) {
          const live = liveById.get(boundIssue.identifier);
          const displayed = displayedById.get(boundIssue.identifier);
          if (
            !live ||
            !displayed ||
            live.total <= 0 ||
            live.checked !== displayed.checked ||
            live.total !== displayed.total ||
            live.revision !== boundIssue.revision ||
            !sameStringList(live.outcomes, boundIssue.outcomes ?? []) ||
            (cardHeader === "update" &&
              (!live.completed || live.openChildren !== 0 || live.checked !== live.total))
          ) {
            return json({ error: STALE_RECONCILIATION_OFFER_MESSAGE }, 409);
          }
        }
        recheckOfferBeforeDispatch = () => verifyLocalOfferState(false);
        recheckOfferUnderLock = verifyLocalOfferState(true).pipe(
          Effect.catchCause(() => Effect.succeed(STALE_RECONCILIATION_OFFER_MESSAGE)),
        );
        reconciliation = offer.binding;
      }
      // AI-167: an answer that reaches a closed card is never lost. A card the
      // agent replaced gets it as a message (the user may have typed at length);
      // one already answered gets it only when it holds words beyond its options.
      const closed = Effect.fn("t4.T4Http.answerClosedCard")(function* () {
        const now = yield* readRequests;
        const status = now.runtimeRequests.find((r) => r.id === request.id)?.status;
        if (status === "pending") return undefined;
        const open = now.runtimeRequests.find(
          (r) => r.status === "pending" && r.kind === "user_input",
        );
        const openRequestId = open === undefined ? {} : { openRequestId: open.id };
        const replaced = status !== "resolved";
        if (!replaced && !hasOwnWords(questions, answers)) {
          return json({ error: RUNTIME_REQUEST_ALREADY_ANSWERED_MESSAGE, ...openRequestId }, 409);
        }
        const sent = yield* threads
          .sendToThread({
            projectId: thread.projectId,
            commandId: CommandId.make(`${commandId}:as-message`),
            threadId,
            messageId: MessageId.make(`message:${commandId}:as-message`),
            text: closedCardAnswerText(questions, answers, replaced),
            attachments: [],
            mode: "auto",
            createdBy: "user",
            creationSource: "web",
          })
          .pipe(Effect.result);
        if (sent._tag === "Failure") {
          yield* Effect.logWarning("t4: answer to a closed card could not be sent as a message", {
            threadId: shortId(threadId),
            requestId: request.id,
            cause: sent.failure,
          });
          return json(
            {
              error: replaced
                ? RUNTIME_REQUEST_REPLACED_MESSAGE
                : RUNTIME_REQUEST_ALREADY_ANSWERED_MESSAGE,
              ...openRequestId,
            },
            409,
          );
        }
        return accepted({ deliveredAsMessage: true, ...openRequestId });
      });
      const respond = (id: CommandId) => {
        const dispatchEffect = threads.dispatch({
          type: "runtime-request.respond",
          commandId: id,
          threadId,
          requestId: request.id,
          answers,
          answeredBy: "user",
          ...(reconciliation === undefined ? {} : { reconciliation }),
        });
        return (
          recheckOfferUnderLock === undefined
            ? dispatchEffect
            : dispatchEffect.pipe(
                Effect.provideService(T4CardReconciliationCheck, {
                  commandId: id,
                  current: recheckOfferUnderLock,
                }),
              )
        ).pipe(Effect.result);
      };
      if (request.status !== "pending") {
        return (yield* closed()) ?? json({ error: "that question is no longer open" }, 409);
      }
      if (recheckOfferBeforeDispatch !== undefined) {
        const postError = yield* recheckOfferBeforeDispatch();
        if (postError !== undefined) {
          return json({ error: postError }, 409);
        }
      }
      let result = yield* respond(commandId);
      // A failure recorded under this submission (a lock timeout, say) while the
      // card is still open would replay forever: send it once more under a new id.
      if (
        result._tag === "Failure" &&
        result.failure._tag === "OrchestratorCommandPreviouslyRejectedError" &&
        (yield* readRequests).runtimeRequests.find((r) => r.id === request.id)?.status === "pending"
      ) {
        if (recheckOfferBeforeDispatch !== undefined) {
          const retryError = yield* recheckOfferBeforeDispatch();
          if (retryError !== undefined) {
            return json({ error: retryError }, 409);
          }
        }
        result = yield* respond(CommandId.make(`${commandId}:${yield* crypto.uuidV4()}`));
      }
      if (result._tag === "Success") {
        if (result.success.replayed === true && requestedOfferId !== undefined) {
          const currentRecords = yield* readRequests.pipe(Effect.result);
          const currentItem =
            currentRecords._tag === "Success"
              ? currentRecords.success.turnItems.find(
                  (candidate) =>
                    candidate.type === "user_input_request" && candidate.requestId === request.id,
                )
              : undefined;
          if (
            currentItem?.type !== "user_input_request" ||
            currentItem.questionAnswer?.reconciliation === undefined
          ) {
            return json({ error: CLOSED_RECONCILIATION_MESSAGE }, 409);
          }
        }
        if (Option.isSome(storeOpt)) {
          yield* storeOpt.value.deleteMeta(offerPrefix).pipe(Effect.ignore);
        }
        return accepted(result.success.replayed === true ? { replayed: true } : {});
      }
      if (requestedOfferId !== undefined) {
        const cause =
          result.failure._tag === "OrchestratorDispatchError" &&
          typeof result.failure.cause === "string" &&
          (result.failure.cause === STALE_RECONCILIATION_OFFER_MESSAGE ||
            result.failure.cause === EXPIRED_RECONCILIATION_OFFER_MESSAGE ||
            result.failure.cause === CLOSED_RECONCILIATION_MESSAGE)
            ? result.failure.cause
            : CLOSED_RECONCILIATION_MESSAGE;
        return json({ error: cause }, 409);
      }
      const handled = yield* closed();
      if (handled !== undefined) return handled;
      const failure = result.failure;
      const reason =
        "detail" in failure && typeof failure.detail === "string"
          ? failure.detail
          : "cause" in failure && typeof failure.cause === "string"
            ? failure.cause
            : failure.message;
      yield* Effect.logWarning("t4: dashboard answer refused", {
        threadId: shortId(threadId),
        requestId: request.id,
        reason,
      });
      return json({ error: reason }, 409);
    }),
  ),

  route("GET", "/api/t4/threads/:threadId/secret", AuthOrchestrationReadScope, (params) =>
    Effect.gen(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;
      const requestId = new URL(request.url, "http://t4.local").searchParams.get("requestId");
      if (!requestId?.trim()) return json({ error: "missing requestId" }, 400);
      const card = yield* readSecretBrief(ThreadId.make(params.threadId ?? ""), requestId);
      return card === undefined
        ? json({ error: "that secret request is no longer open" }, 409)
        : json(card);
    }),
  ),

  route("POST", "/api/t4/threads/:threadId/secret", AuthOrchestrationOperateScope, (params) =>
    Effect.gen(function* () {
      // JSON and schema errors can quote private input. Never pass them to the route logger.
      const request = yield* HttpServerRequest.HttpServerRequest;
      const decoded = Option.flatMap(yield* Effect.option(request.json), decodeSecretBody);
      if (Option.isNone(decoded))
        return json({ error: "enter all requested values, or decline" }, 400);
      const input = decoded.value;
      const secrets = yield* SecretRequests.SecretRequests;
      const answered = yield* secrets
        .answer({
          threadId: ThreadId.make(params.threadId ?? ""),
          turnItemId: input.requestId,
          answer:
            input.decline === true
              ? { type: "decline" }
              : "values" in input
                ? { type: "save", values: input.values }
                : { type: "save", secret: input.secret },
        })
        .pipe(
          Effect.as(undefined),
          Effect.catchTags({ SecretRequestError: (error) => Effect.succeed(error) }),
        );
      if (answered !== undefined) {
        if (answered.reason === "fields_mismatch") return json({ error: answered.message }, 400);
        const gone =
          answered.reason === "not_found" ||
          answered.reason === "already_answered" ||
          answered.reason === "agent_stopped";
        return json({ error: answered.message }, gone ? 409 : 500);
      }
      pendingByThread.clear();
      return json({ ok: true });
    }).pipe(
      Effect.catchCause(() =>
        Effect.succeed(json({ error: "could not answer the secret request" }, 500)),
      ),
    ),
  ),

  route("POST", "/api/t4/resume-limited", AuthOrchestrationOperateScope, () =>
    Effect.gen(function* () {
      const input = yield* body(ResumeBody).pipe(
        Effect.orElseSucceed(() => ({}) as typeof ResumeBody.Type),
      );
      const ledger = yield* T4Ledger.T4Ledger;
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const delivery = yield* T4Delivery.T4Delivery;
      const world = yield* ledger.world();
      const todo = limitedThreads(world, ledger, yield* Clock.currentTimeMillis);
      const listed = todo.map((thread) => ({
        threadId: thread.id,
        shortId: shortId(thread.id),
        title: thread.title,
      }));
      if (todo.length === 0 || input.dryRun === true)
        return json({ started: false, threads: listed });
      if (!claimResumeRun()) return json({ started: false, running: true, threads: listed });
      const pace = resumePace();
      const resume = (thread: Shell) =>
        delivery.deliver({
          target: thread,
          text: RESUME_NOTE,
          force: true,
          createdBy: "system",
          creationSource: "server",
        });
      const stillLimited = (threadId: Shell["id"]) =>
        threads.getThreadShell(threadId).pipe(
          Effect.map(
            (t) => t !== null && t.status === "failed" && t.lastErrorClass === "usage_limit",
          ),
          Effect.orElseSucceed(() => true),
        );
      const resumeOnPace: (thread: Shell) => Effect.Effect<boolean> = Effect.fn(
        "T4Http.resumeOnPace",
      )(function* (thread: Shell) {
        const nowMs = yield* Clock.currentTimeMillis;
        const at = nextResumeSlotAt(nowMs, pace);
        if (at > nowMs) {
          yield* Effect.sleep(Duration.millis(at - nowMs));
          return yield* resumeOnPace(thread);
        }
        const fresh = yield* threads
          .getThreadShell(thread.id)
          .pipe(Effect.orElseSucceed(() => null));
        if (fresh === null || fresh.status !== "failed") return false; // already moving
        if (!takeResumeSlot(nowMs, pace)) return yield* resumeOnPace(thread);
        yield* resume(fresh).pipe(Effect.ignore);
        return true;
      });
      // `cmd_resume`: probe one per provider; if a provider's probe is refused again within 20 s
      // its limit has not reset - skip the rest for that provider while still resuming others.
      const run = Effect.gen(function* () {
        const probedProviders = new Set<string>();
        const blockedProviders = new Set<string>();
        for (const thread of todo) {
          const provider = thread.providerInstanceId;
          if (blockedProviders.has(provider)) continue;
          if (!(yield* resumeOnPace(thread)) || probedProviders.has(provider)) continue;
          probedProviders.add(provider);
          yield* Effect.sleep(Duration.seconds(20));
          if (yield* stillLimited(thread.id)) {
            blockedProviders.add(provider);
            yield* Effect.logInfo("t4 resume: the limit has not reset yet", {
              probe: thread.id,
              provider,
            });
          }
        }
      }).pipe(Effect.ignoreCause({ log: true }), Effect.ensuring(Effect.sync(releaseResumeRun)));
      yield* Effect.forkDetach(run);
      // When the last resume should go out, for the dashboard's "resuming".
      const startedMs = yield* Clock.currentTimeMillis;
      const finishesAt = DateTime.formatIso(
        DateTime.makeUnsafe(
          startedMs + Math.max(0, Math.ceil(todo.length / pace.batch) - 1) * pace.gapMs + 20_000,
        ),
      );
      return json({ started: true, threads: listed, finishesAt });
    }),
  ),
);
