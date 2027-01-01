/**
 * t4 fork: the operator API for the t4 dashboard and scripts, under
 * `/api/t4/`. V2's HTTP API is read-only and its commands go over WebSocket
 * RPC; these routes give the dashboard plain HTTP for what it does, with the
 * environment's bearer tokens (orchestration:read for GET, :operate for POST).
 */
import {
  AuthOrchestrationOperateScope,
  AuthOrchestrationReadScope,
  CommandId,
  MessageId,
  ModelSelection,
  type OrchestrationV2RuntimeRequest,
  type OrchestrationV2ThreadShell,
  type OrchestrationV2TurnItem,
  ProjectId,
  ScheduledTaskId,
  ThreadId,
  TrimmedNonEmptyString,
  TurnItemId,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import type { UsageRecord, UsageSpeed } from "@t3tools/provider-core/server/usage";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as ByteSize from "effect/ByteSize";
import * as Clock from "effect/Clock";
import * as Digest from "effect/crypto/Digest";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as SqlClient from "effect/sql/SqlClient";
import * as HttpRouter from "effect/http/HttpRouter";
import * as HttpServerError from "effect/http/HttpServerError";
import * as HttpServerRequest from "effect/http/HttpServerRequest";
import * as HttpServerResponse from "effect/http/HttpServerResponse";

import * as EnvironmentAuth from "../auth/EnvironmentAuth.ts";
import * as ServerConfig from "../config.ts";
import * as McpHttpServer from "../mcp/McpHttpServer.ts";
import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProviderSessionManager from "../orchestration-v2/ProviderSessionManager.ts";
import * as ThreadLaunch from "../orchestration-v2/ThreadLaunchService.ts";
import * as AgentSessionImporter from "../project/AgentSessionImporter.ts";
import * as Project from "../project/ProjectService.ts";
import * as ProjectSetupScriptRunner from "../project/ProjectSetupScriptRunner.ts";
import { resolveAntigravityInstanceDirectories } from "../provider/antigravityAuthSupport.ts";
import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import {
  LIMIT_RESUME_MESSAGE_PREFIX,
  limitRecoveryCommand,
} from "../orchestration-v2/usageLimitRecovery.ts";
import * as ScheduledTasks from "../scheduledTasks/ScheduledTaskService.ts";
import * as SecretRequests from "../secrets/SecretRequests.ts";
import { CLAUDE_INSTANCE_ID } from "./claudeAccounts.ts";
import { CODEX_INSTANCE_ID, codexAccountFromSessionId, hasCodexAccounts } from "./codexAccounts.ts";
import { isThreadProviderBlocked } from "./limitCapacity.ts";
import * as T4Config from "./T4Config.ts";
import * as T4ColdArchive from "./T4ColdArchive.ts";
import * as T4Delivery from "./T4Delivery.ts";
import { factsFor } from "./T4Facts.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4ReleaseAlert from "./T4ReleaseAlert.ts";
import * as T4TimedWakeCards from "./T4TimedWakeCards.ts";
import { LIMIT_RESET_OPENING } from "./t4Notes.ts";
import * as T4ReplyStreams from "./T4ReplyStreams.ts";
import * as T4ReplyWatch from "./T4ReplyWatch.ts";
import * as T4RunWatch from "./T4RunWatch.ts";
import * as T4Roles from "./T4Roles.ts";
import * as T4Schedules from "./T4Schedules.ts";
import * as T4Spawn from "./T4Spawn.ts";
import { clientDefaultModelSelection } from "./T4DefaultModel.ts";
import * as T4Store from "./T4Store.ts";
import { threadOfCodexTurn, wakeSourcesFor } from "./T4WakeSources.ts";
import { limitResumeOrder } from "./limitResumeOrder.ts";
import {
  cancelStart,
  claimResumeRun,
  findStart,
  loginReader,
  loginRefused,
  releaseResumeRun,
  resumePace,
  setWeeklyUse,
  singleLoginStarts,
  type StartRequest,
  startsPerGap,
  takeStart,
} from "./limitResumePace.ts";
import {
  closedCardAnswerText,
  dashboardAnswerCommandId,
  hasOwnWords,
  RUNTIME_REQUEST_ALREADY_ANSWERED_MESSAGE,
  RUNTIME_REQUEST_REPLACED_MESSAGE,
  SUBMISSION_ID,
} from "./answerReceipts.ts";
import {
  ACTIVE_RUN_STATUSES,
  answerRequiresReadyBrief,
  assembleQuestionBrief,
  briefContinuationRuns,
  briefResumeMessagePrefix,
  type BriefStatus,
  hasUiMedia,
  isUiCard,
  postedQuestionCall,
  type QuestionMessage,
} from "./questionBrief.ts";
import { readSecretBrief, readThreadContext, relatedThreads } from "./T4ThreadContext.ts";
import {
  hasBlockingRuntimeRequest,
  isRetired,
  isRunning,
  isSessionBoxThreadActive,
  isSettled,
  isSnoozed,
  shortId,
} from "./T4Threads.ts";
import * as T4Usage from "./T4Usage.ts";
// t4 fork (AI-770): Session Box control-plane manager.
import * as T4SessionBoxManager from "./remote/T4SessionBoxManager.ts";
import { previewPortCapacity } from "./remote/sessionBoxPreviewPorts.ts";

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
  /** t4 fork (AI-871): the model chosen on a stopped release manager's card. */
  rmModel: Schema.optional(Schema.Struct({ model: Schema.String, effort: Schema.String })),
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
  submissionId: Schema.optional(Schema.String),
});
const isThreadArchivedError = Schema.is(
  ThreadManagementService.ThreadManagementThreadArchivedError,
);
const isThreadNotFoundError = Schema.is(
  ThreadManagementService.ThreadManagementThreadNotFoundError,
);
const isCommandPreviouslyRejectedError = Schema.is(
  Orchestrator.OrchestratorCommandPreviouslyRejectedError,
);
const RoleBody = Schema.Struct({ role: Schema.Literals(["owner", "pm"]) });
const KeepOpenBody = Schema.Struct({ keepOpen: Schema.Boolean });
const ResumeBody = Schema.Struct({
  dryRun: Schema.optional(Schema.Boolean),
});
const decodeResumePaceBody = Schema.decodeUnknownOption(
  Schema.Union([
    Schema.Struct({
      provider: Schema.Literals([CLAUDE_INSTANCE_ID, CODEX_INSTANCE_ID]),
      weekly: Schema.Array(
        Schema.Struct({
          key: Schema.String,
          window: Schema.Literals(["seven_day", "fable"]),
          usedPercent: Schema.Number,
          resetsAt: Schema.NullOr(Schema.String),
        }),
      ),
    }),
    Schema.Struct({
      items: Schema.Array(
        Schema.Struct({
          threadId: ThreadId,
          provider: TrimmedNonEmptyString,
          model: Schema.String,
          resetAt: Schema.NullOr(Schema.String),
        }),
      ),
      probe: Schema.Boolean,
    }),
  ]),
);

const ACTIVE_STATE_RECENT_CLOSED_MS = 48 * 3600_000;

/**
 * t4 fork (AI-767): filters `parents` to `activeIds` plus their full ancestor chain so open
 * threads whose direct parent was archived >48h ago still resolve up to their PM.
 */
function scopeParentsWithAncestors(
  allParents: ReadonlyMap<string, string>,
  activeIds: ReadonlySet<string>,
): Record<string, string> {
  const scoped: Record<string, string> = {};
  const walked = new Set<string>();
  for (const seed of activeIds) {
    let cur: string | undefined = seed;
    while (cur !== undefined && !walked.has(cur)) {
      walked.add(cur);
      const parent = allParents.get(cur);
      if (parent === undefined) break;
      scoped[cur] = parent;
      cur = parent;
    }
  }
  return scoped;
}

const NonNegativeFiniteInt = Schema.Number.check(
  Schema.isFinite(),
  Schema.isInt(),
  Schema.isGreaterThanOrEqualTo(0),
);
const IngestUsageTotalsBody = Schema.Struct({
  uncachedInputTokens: NonNegativeFiniteInt,
  cachedInputTokens: NonNegativeFiniteInt,
  cacheCreationTokens: NonNegativeFiniteInt,
  outputTokens: NonNegativeFiniteInt,
  reasoningTokens: NonNegativeFiniteInt,
});
const IngestUsageRecordBody = Schema.Struct({
  sessionId: Schema.String,
  timestampMs: Schema.Number.check(Schema.isFinite(), Schema.isInt()),
  model: TrimmedNonEmptyString,
  rateModel: Schema.optional(Schema.NullOr(Schema.String)),
  totals: Schema.optional(IngestUsageTotalsBody),
  uncachedInput: Schema.optional(NonNegativeFiniteInt),
  cachedInput: Schema.optional(NonNegativeFiniteInt),
  cacheCreation: Schema.optional(NonNegativeFiniteInt),
  cacheCreation1hTokens: Schema.optional(NonNegativeFiniteInt),
  cacheCreation1h: Schema.optional(NonNegativeFiniteInt),
  outputTokens: Schema.optional(NonNegativeFiniteInt),
  reasoningTokens: Schema.optional(NonNegativeFiniteInt),
  dedupeKey: Schema.optional(Schema.NullOr(Schema.String)),
  reportedCostUsd: Schema.optional(Schema.NullOr(Schema.Number.check(Schema.isFinite()))),
  speed: Schema.optional(
    Schema.Union([Schema.Literals(["standard", "fast", "ultrafast"]), Schema.Literals([0, 1, 2])]),
  ),
  unresolvedServiceTierTurnId: Schema.optional(Schema.NullOr(Schema.String)),
  unresolvedTierTurnId: Schema.optional(Schema.NullOr(Schema.String)),
  modelCalls: Schema.optional(NonNegativeFiniteInt),
});
const IngestUsageBody = Schema.Struct({
  sourceKey: TrimmedNonEmptyString,
  provider: Schema.Literals(["claude", "codex", "antigravity"]),
  records: Schema.Array(IngestUsageRecordBody),
});
const decodeIngestUsageBody = Schema.decodeUnknownOption(IngestUsageBody);

// t4 fork (AI-770): Session Box internal & operator route schemas (session-box-contract.md §4).
const decodeCodexAuthSyncBody = Schema.decodeUnknownOption(
  Schema.Struct({
    accountKey: TrimmedNonEmptyString,
    authJson: Schema.String,
    lastRefresh: Schema.optional(Schema.NullOr(Schema.String)),
    boxId: Schema.optional(Schema.NullOr(Schema.String)),
  }),
);
const decodeSharedHomeSyncBody = Schema.decodeUnknownOption(
  Schema.Struct({
    boxId: TrimmedNonEmptyString,
    relPath: TrimmedNonEmptyString,
    baseSha256: Schema.optional(Schema.NullOr(Schema.String)),
    contentB64: Schema.optional(Schema.NullOr(Schema.String)),
    deleted: Schema.optional(Schema.Boolean),
  }),
);
const decodeArtifactSyncBody = Schema.decodeUnknownOption(
  Schema.Struct({
    boxId: TrimmedNonEmptyString,
    relPath: TrimmedNonEmptyString,
    sha256: TrimmedNonEmptyString,
    contentB64: Schema.String,
  }),
);
// 32 MiB raw file base64-encodes to ~42.67 MiB; allow 48 MiB JSON body headroom on private-sync.
const PRIVATE_SYNC_MAX_BODY_BYTES = 48 * 1024 * 1024;
const decodePrivateSyncBody = Schema.decodeUnknownOption(
  Schema.Struct({
    boxId: TrimmedNonEmptyString,
    relPath: TrimmedNonEmptyString,
    sha256: TrimmedNonEmptyString,
    contentB64: Schema.String,
    mode: Schema.optional(Schema.NullOr(NonNegativeFiniteInt)),
    mtimeMs: Schema.optional(Schema.NullOr(Schema.Number)),
  }),
);
const decodePreviewPortLeaseBody = Schema.decodeUnknownOption(
  Schema.Struct({
    boxId: TrimmedNonEmptyString,
    threadId: TrimmedNonEmptyString,
    preferredLo: Schema.optional(Schema.NullOr(NonNegativeFiniteInt)),
  }),
);
const decodePreviewPortReleaseBody = Schema.decodeUnknownOption(
  Schema.Struct({
    boxId: TrimmedNonEmptyString,
  }),
);
const decodeBoxEventBody = Schema.decodeUnknownOption(
  Schema.Struct({
    boxId: TrimmedNonEmptyString,
    event: Schema.Literals(["spot_reclaim", "heartbeat", "idle_poweroff"]),
    detail: Schema.optional(Schema.Unknown),
  }),
);
const decodeDevboxJobBody = Schema.decodeUnknownOption(
  Schema.Struct({
    boxId: TrimmedNonEmptyString,
    action: Schema.Literals([
      "start",
      "status",
      "heartbeat",
      "started",
      "list",
      "log",
      "finish",
      "cancel",
    ]),
    jobId: Schema.optional(Schema.NullOr(Schema.String)),
    sshPublicKey: Schema.optional(Schema.NullOr(Schema.String)),
    cpus: Schema.optional(Schema.NullOr(Schema.Number)),
    diskGb: Schema.optional(Schema.NullOr(Schema.Number)),
    maxHours: Schema.optional(Schema.NullOr(Schema.Number)),
    cmd: Schema.optional(Schema.NullOr(Schema.Array(Schema.String))),
    cwd: Schema.optional(Schema.NullOr(Schema.String)),
    exitCode: Schema.optional(Schema.NullOr(Schema.Number)),
    fetched: Schema.optional(Schema.NullOr(Schema.String)),
    offset: Schema.optional(Schema.NullOr(Schema.Number)),
    maxBytes: Schema.optional(Schema.NullOr(Schema.Number)),
  }),
);

function normalizeBoxEventDetail(detail: unknown): string | null {
  if (detail === null || detail === undefined) return null;
  if (typeof detail === "string") return detail;
  try {
    return JSON.stringify(detail) ?? String(detail);
  } catch {
    return String(detail);
  }
}
const decodeBoxActionBody = Schema.decodeUnknownOption(
  Schema.Struct({
    action: Schema.Literals(["stop", "hibernate", "terminate"]),
    force: Schema.optional(Schema.Boolean),
  }),
);
const decodeMigrateBoxBody = Schema.decodeUnknownOption(
  Schema.Struct({
    threadId: ThreadId,
    wake: Schema.optional(Schema.Boolean),
    retireLocalWorktree: Schema.optional(Schema.Boolean),
    maxBytes: Schema.optional(
      Schema.Number.check(Schema.isFinite(), Schema.isInt(), Schema.isGreaterThanOrEqualTo(1)),
    ),
  }),
);

function normalizeMigrateWorktreeKey(rawPath: string): string {
  const normalized = rawPath.trim().replaceAll("\\", "/").replace(/\/+$/, "");
  return normalized.length > 0 ? normalized : "/";
}

function normalizeMigrateProvider(
  raw: string | null | undefined,
): "claude" | "codex" | "antigravity" | null {
  if (!raw) return null;
  const lower = raw.trim().toLowerCase();
  if (lower === "claude" || lower === "claudeagent" || lower === "claude-code") return "claude";
  if (lower === "codex") return "codex";
  if (lower === "antigravity" || lower === "agy") return "antigravity";
  return null;
}

function isThreadActiveForMigrate(thread: OrchestrationV2ThreadShell): boolean {
  return (
    isRunning(thread) ||
    thread.status === "waiting" ||
    thread.status === "queued" ||
    thread.handoffBlocked === true ||
    (thread.activityRunStatus !== null && thread.activityRunStatus !== undefined) ||
    hasBlockingRuntimeRequest(thread) ||
    (thread.pendingBackgroundTasks?.length ?? 0) > 0 ||
    (thread.runningSubagentCount ?? 0) > 0
  );
}

const INGEST_SPEEDS: readonly UsageSpeed[] = ["standard", "fast", "ultrafast"];

function normalizeIngestRecord(
  provider: "claude" | "codex" | "antigravity",
  raw: typeof IngestUsageRecordBody.Type,
): UsageRecord {
  const speed: UsageSpeed =
    typeof raw.speed === "number"
      ? (INGEST_SPEEDS[raw.speed] ?? "standard")
      : (raw.speed ?? "standard");
  const cacheCreation1hTokens = raw.cacheCreation1hTokens ?? raw.cacheCreation1h;
  const unresolvedServiceTierTurnId =
    raw.unresolvedServiceTierTurnId ?? raw.unresolvedTierTurnId ?? undefined;
  return {
    provider,
    sessionId: raw.sessionId,
    timestampMs: raw.timestampMs,
    model: raw.model,
    ...(raw.rateModel ? { rateModel: raw.rateModel } : {}),
    totals: raw.totals ?? {
      uncachedInputTokens: raw.uncachedInput ?? 0,
      cachedInputTokens: raw.cachedInput ?? 0,
      cacheCreationTokens: raw.cacheCreation ?? 0,
      outputTokens: raw.outputTokens ?? 0,
      reasoningTokens: raw.reasoningTokens ?? 0,
    },
    ...(cacheCreation1hTokens !== undefined && cacheCreation1hTokens > 0
      ? { cacheCreation1hTokens }
      : {}),
    reportedCostUsd: raw.reportedCostUsd ?? null,
    speed,
    ...(raw.modelCalls !== undefined && raw.modelCalls > 1 ? { modelCalls: raw.modelCalls } : {}),
    ...(unresolvedServiceTierTurnId ? { unresolvedServiceTierTurnId } : {}),
    dedupeKey: raw.dedupeKey ?? null,
  };
}

const ColdArchiveRehearseBody = Schema.Struct({
  days: Schema.optional(
    Schema.Number.check(Schema.isFinite(), Schema.isInt(), Schema.isGreaterThanOrEqualTo(1)),
  ),
  limit: Schema.optional(
    Schema.Number.check(
      Schema.isFinite(),
      Schema.isInt(),
      Schema.isBetween({ minimum: 1, maximum: 500 }),
    ),
  ),
  roundTripSample: Schema.optional(
    Schema.Number.check(
      Schema.isFinite(),
      Schema.isInt(),
      Schema.isBetween({ minimum: 0, maximum: 20 }),
    ),
  ),
  archiveDir: Schema.optional(TrimmedNonEmptyString),
  allowSameFs: Schema.optional(Schema.Boolean),
});
const decodeColdArchiveRehearseBody = Schema.decodeUnknownOption(ColdArchiveRehearseBody);

const body = <S extends Schema.Top>(schema: S) =>
  HttpServerRequest.HttpServerRequest.pipe(
    Effect.flatMap((request) => request.json),
    Effect.flatMap(Schema.decodeUnknownEffect(schema)),
  );

/** Open threads whose last turn failed, on a usage limit or otherwise, in the order they resume. */
const stoppedThreads = (world: T4Ledger.T4World, ledger: T4Ledger.T4LedgerShape) =>
  world.threads
    .filter(
      (thread) => thread.archivedAt === null && !isSettled(thread) && thread.status === "failed",
    )
    .toSorted(limitResumeOrder(world, ledger.isReleaseManager));

/** `limited_threads()`: those a usage limit stopped and whose accounts can run again. */
const limitedThreads = (stopped: ReadonlyArray<Shell>, nowMs: number) =>
  stopped.filter(
    (thread) =>
      thread.lastErrorClass === "usage_limit" &&
      !isThreadProviderBlocked(thread, nowMs, process.env),
  );

const RESUME_NOTE =
  `${LIMIT_RESET_OPENING} Re-read ` +
  "real state (git, PRs, `t3_owed`, Linear) and carry on from where you were. Your local stack may " +
  "have been stopped while you were idle - bring it back only if you need it.)";

const RESUME_OPEN_CARD_NOTE =
  "(Thread tools: your open question card is still open on the dashboard, but your previous turn " +
  "stopped before its full brief landed. Finish writing the complete brief (including any " +
  "required UI screenshots/videos for UI cards) as your final reply without reposting a duplicate card.)";

const isNonBlockingMessageQuestion = (req: Shell["pendingRuntimeRequest"]): boolean =>
  req !== null && req.kind === "user_input" && req.blocking === false;

// The list can be hours old by the time this thread gets a slot (AI-553).
const stillWaiting = (queued: Shell, fresh: Shell | null, nowMs: number): fresh is Shell =>
  fresh !== null &&
  fresh.status === "failed" &&
  fresh.lastErrorClass === "usage_limit" &&
  fresh.latestRunId === queued.latestRunId &&
  fresh.providerInstanceId === queued.providerInstanceId &&
  fresh.modelSelection.model === queued.modelSelection.model &&
  fresh.deletedAt === null &&
  !isRetired(fresh) &&
  !isSnoozed(fresh, nowMs) &&
  (fresh.pendingRuntimeRequest === null ||
    isNonBlockingMessageQuestion(fresh.pendingRuntimeRequest)) &&
  !(fresh.limitRecovery?.runId === fresh.latestRunId && !fresh.limitRecovery.autoResume) &&
  !isThreadProviderBlocked(fresh, nowMs, process.env);

const stoppedByLimit = (thread: Shell): boolean =>
  thread.status === "failed" && thread.lastErrorClass === "usage_limit";

const readShell = Effect.fnUntraced(function* (threadId: Shell["id"]) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  return yield* threads.getThreadShell(threadId).pipe(Effect.orElseSucceed(() => null));
});

const readOpenQuestionBrief = Effect.fn("t4.T4Http.readOpenQuestionBrief")(function* (input: {
  readonly threads: ThreadManagementService.ThreadManagementServiceShape;
  readonly thread: Shell;
  readonly open: OrchestrationV2RuntimeRequest;
  readonly item: Extract<OrchestrationV2TurnItem, { readonly type: "user_input_request" }>;
  readonly requestItems: ReadonlyArray<OrchestrationV2TurnItem>;
  readonly runtimeRequests: ReadonlyArray<OrchestrationV2RuntimeRequest>;
}) {
  const { threads, thread, open, item, requestItems, runtimeRequests } = input;
  const askedAt = DateTime.toEpochMillis(open.createdAt);
  const runs =
    item.runId === null
      ? []
      : yield* threads
          .getProjectThreadRecords({ projectId: thread.projectId, threadId: thread.id }, ["runs"])
          .pipe(
            Effect.map((r) => r.runs),
            Effect.orElseSucceed(() => []),
          );
  const asked = runs.find((run) => run.id === item.runId);
  // AI-850: the question call itself, in whichever turn recorded it.
  const callRef = open.nativeRequestRef;
  const callId = callRef?.nativeId ?? null;
  const callItems =
    callRef === null || callId === null
      ? []
      : yield* threads
          .getProjectThreadRecords(
            { projectId: thread.projectId, threadId: thread.id },
            ["turnItems"],
            {
              turnItemTypes: ["dynamic_tool"],
              turnItemNodeIds: [
                IdAllocator.derive.nodeFromProviderItem({
                  driver: callRef.driver,
                  nativeItemId: callId,
                }),
              ],
            },
          )
          .pipe(
            Effect.map((r) => r.turnItems),
            Effect.orElseSucceed(() => []),
          );
  const continuationRuns = briefContinuationRuns({
    runs,
    askedRunId: item.runId,
    openRequestId: open.id,
    askedAt,
    requestItems,
    runtimeRequests,
    dynamicTools: callItems,
  });
  const recentRunIds =
    asked === undefined
      ? item.runId === null
        ? []
        : [item.runId]
      : runs
          .filter((run) => run.ordinal >= asked.ordinal)
          .sort((a, b) => a.ordinal - b.ordinal)
          .slice(0, 6)
          .map((run) => run.id);
  const briefRunIds = [
    ...new Set([...continuationRuns.map((run) => run.id), ...recentRunIds]),
  ].slice(0, 8);
  // Until the call's result is recorded, a waiting wake can still bring it, however far back it queues.
  const waitingRunIds =
    callId === null || postedQuestionCall(callItems, callId) !== undefined
      ? []
      : runs.filter((run) => ACTIVE_RUN_STATUSES.has(run.status)).map((run) => run.id);
  const runIds = [...new Set([...briefRunIds, ...waitingRunIds])];
  const messages =
    runIds.length === 0
      ? []
      : yield* threads
          .getProjectThreadRecords(
            { projectId: thread.projectId, threadId: thread.id },
            ["messages"],
            {
              messageRunIds: runIds,
            },
          )
          .pipe(
            Effect.map((r) => r.messages),
            Effect.orElseSucceed(() => []),
          );
  // AI-154 / AI-561: read send_to_user tool calls and provider error items for the asking + continuation runs.
  // AI-850: and the reply items, for their order.
  const runItems =
    runIds.length === 0
      ? []
      : yield* threads
          .getProjectThreadRecords(
            { projectId: thread.projectId, threadId: thread.id },
            ["turnItems"],
            {
              turnItemTypes: ["dynamic_tool", "error", "assistant_message"],
              turnItemRunIds: runIds,
            },
          )
          .pipe(
            Effect.map((r) => r.turnItems),
            Effect.orElseSucceed(() => []),
          );
  return assembleQuestionBrief({
    messages,
    dynamicTools: runItems,
    errorItems: runItems,
    requestItems,
    runtimeRequests,
    askedAt,
    askedRunId: item.runId,
    openRequestId: open.id,
    runs,
    responseMode: open.responseCapability.type,
    questions: item.questions,
  });
});

/** Sends a stopped thread on. `fresh` is the thread as just read, `queued` as it was listed. */
const sendResume = Effect.fn("t4.T4Http.sendResume")(function* (queued: Shell, fresh: Shell) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const delivery = yield* T4Delivery.T4Delivery;
  const nowMs = yield* Clock.currentTimeMillis;
  const withNotes = yield* T4ReleaseAlert.resumeWithHeldNotes({
    store: yield* T4Store.T4Store,
    delivery,
    threads,
    threadId: fresh.id,
    now: nowMs,
  }).pipe(Effect.orElseSucceed(() => null));
  if (withNotes !== false) return withNotes === true;
  // A due Claude or Codex retry can race the scheduled worker. Use its guarded command and identity.
  if (
    fresh.providerInstanceId === CLAUDE_INSTANCE_ID ||
    fresh.providerInstanceId === CODEX_INSTANCE_ID
  ) {
    const due = limitRecoveryCommand(fresh, true, nowMs);
    if (due?.type === "message.dispatch")
      return yield* threads.dispatch(due).pipe(Effect.isSuccess);
  }
  const pendingQuestion = fresh.pendingRuntimeRequest;
  let interruptedQuestionId: OrchestrationV2RuntimeRequest["id"] | undefined;
  if (pendingQuestion !== null && isNonBlockingMessageQuestion(pendingQuestion)) {
    const records = yield* threads
      .getProjectThreadRecords(
        { projectId: fresh.projectId, threadId: fresh.id },
        ["turnItems", "runtimeRequests"],
        { turnItemTypes: ["user_input_request"] },
      )
      .pipe(Effect.orElseSucceed(() => null));
    const open = records?.runtimeRequests.find(
      (candidate) => candidate.status === "pending" && candidate.id === pendingQuestion.id,
    );
    const item =
      open === undefined
        ? undefined
        : records?.turnItems.find(
            (candidate) =>
              candidate.type === "user_input_request" && candidate.requestId === open.id,
          );
    if (
      records !== null &&
      open !== undefined &&
      open.responseCapability.type === "message" &&
      item?.type === "user_input_request"
    ) {
      const { briefStatus } = yield* readOpenQuestionBrief({
        threads,
        thread: fresh,
        open,
        item,
        requestItems: records.turnItems,
        runtimeRequests: records.runtimeRequests,
      });
      if (briefStatus === "interrupted") interruptedQuestionId = open.id;
    }
  }
  const briefResumeQuestionId = interruptedQuestionId;
  // t4 fork (AI-856): either prefix tells the orchestrator that a helper goes on with its task.
  const resumeMessagePrefix =
    briefResumeQuestionId !== undefined
      ? briefResumeMessagePrefix(briefResumeQuestionId)
      : fresh.lineage.relationshipToParent === "subagent"
        ? LIMIT_RESUME_MESSAGE_PREFIX
        : undefined;
  const resumeMessageId =
    resumeMessagePrefix === undefined
      ? undefined
      : yield* Effect.serviceOption(SecureRandom.SecureRandom).pipe(
          Effect.flatMap((cryptoOpt) =>
            Option.isSome(cryptoOpt)
              ? cryptoOpt.value.uuidV4().pipe(Effect.orDie)
              : Effect.succeed(String(nowMs)),
          ),
          Effect.map((suffix) => MessageId.make(`${resumeMessagePrefix}${suffix}`)),
        );
  return yield* delivery
    .deliver({
      target: fresh,
      text:
        briefResumeQuestionId === undefined
          ? RESUME_NOTE
          : `${RESUME_NOTE}\n\n${RESUME_OPEN_CARD_NOTE}`,
      ...(resumeMessageId === undefined ? {} : { messageId: resumeMessageId }),
      force: true,
      createdBy: "system",
      creationSource: "server",
      stillCurrent: Effect.gen(function* () {
        return stillWaiting(queued, yield* readShell(fresh.id), yield* Clock.currentTimeMillis);
      }).pipe(Effect.provideService(ThreadManagementService.ThreadManagementService, threads)),
    })
    .pipe(Effect.isSuccess);
});

const startRequest = (thread: Shell): StartRequest => ({
  threadId: thread.id,
  instanceId: thread.providerInstanceId,
  model: thread.modelSelection.model,
  resetAt: thread.usageLimitResetAt,
});

/** With the Codex login the thread last ran on, which its next start keeps while that has a slot. */
const withLastLogin = Effect.fn("t4.T4Http.withLastLogin")(function* (
  request: StartRequest,
  thread: Shell | null,
) {
  if (
    request.instanceId !== CODEX_INSTANCE_ID ||
    thread?.providerInstanceId !== CODEX_INSTANCE_ID ||
    !hasCodexAccounts()
  )
    return request;
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const records = yield* threads
    .getProjectThreadRecords({ projectId: thread.projectId, threadId: thread.id }, [
      "providerThreads",
    ])
    .pipe(Effect.orElseSucceed(() => null));
  const active = records?.providerThreads.find(({ id }) => id === thread.activeProviderThreadId);
  return { ...request, lastLogin: codexAccountFromSessionId(active?.providerSessionId) };
});

const PROBE_MS = 20_000;
// A login added or signed in, or a new weekly reading, can end a wait early.
const LOGIN_CHECK_MS = 60_000;

/**
 * Resumes `queue` in its order, each thread as soon as a login it can use has a slot, and returns
 * those it sent on. The first start on each login probes it: the next one there waits 20 s, and goes
 * out only if the limit has reset. A thread whose logins are all used up leaves the queue.
 */
export const resumeOnPace = Effect.fn("T4Http.resumeOnPace")(function* (
  queue: ReadonlyArray<Shell>,
  pace: ReturnType<typeof resumePace> = resumePace(),
) {
  const threads = yield* ThreadManagementService.ThreadManagementService;
  const resumed: Array<Shell["id"]> = [];
  const probes = new Map<string, { readonly thread: Shell; readonly until: number }>();
  const probed = new Set<string>();
  let waiting = queue;
  while (waiting.length > 0) {
    const now = yield* Clock.currentTimeMillis;
    for (const [login, { thread, until }] of probes) {
      if (until > now) continue;
      probes.delete(login);
      const refused = yield* threads.getThreadShell(thread.id).pipe(
        Effect.map((fresh) => fresh !== null && stoppedByLimit(fresh)),
        // Unread counts as refused: a limit that is still on would stop all those behind it too.
        Effect.orElseSucceed(() => true),
      );
      if (!refused) continue;
      loginRefused(thread.providerInstanceId, now, pace);
      yield* Effect.logInfo("t4 resume: the limit has not reset yet", { probe: thread.id, login });
    }
    const holds = new Map([...probes].map(([login, { until }]) => [login, until] as const));
    const logins = loginReader();
    const next: Array<Shell> = [];
    let wakeAt = now + LOGIN_CHECK_MS;
    const wait = (thread: Shell, retryAt: number) => {
      next.push(thread);
      wakeAt = Math.min(wakeAt, retryAt);
    };
    for (const thread of waiting) {
      const found = findStart(startRequest(thread), now, { pace, logins, holds });
      if (found.login === undefined) {
        if (!found.blocked) wait(thread, found.retryAt);
        continue;
      }
      const fresh = yield* readShell(thread.id);
      if (!stillWaiting(thread, fresh, yield* Clock.currentTimeMillis)) continue;
      const request = yield* withLastLogin(startRequest(fresh), fresh);
      const nowMs = yield* Clock.currentTimeMillis;
      const start = takeStart(request, nowMs, { pace, holds });
      if (start.login === undefined) {
        if (!start.blocked) wait(thread, start.retryAt);
        continue;
      }
      if (!(yield* sendResume(thread, fresh))) {
        cancelStart(thread.id);
        continue;
      }
      resumed.push(thread.id);
      const login = `${request.instanceId}/${start.login}`;
      if (probed.has(login)) continue;
      probed.add(login);
      probes.set(login, { thread, until: nowMs + PROBE_MS });
      holds.set(login, nowMs + PROBE_MS);
    }
    waiting = next;
    if (waiting.length === 0) break;
    yield* Effect.sleep(Duration.millis(Math.max(0, wakeAt - (yield* Clock.currentTimeMillis))));
  }
  return resumed;
});

/** When the last of `queue` should go out, if the logins stay as they are. */
const resumesDoneAt = (queue: ReadonlyArray<Shell>, nowMs: number) => {
  const pace = resumePace();
  const logins = loginReader();
  const providers = Map.groupBy(queue.map(startRequest), ({ instanceId }) => instanceId);
  const waits = [...providers.values()].map((requests) => {
    const first = Math.min(
      ...requests.map((request) => {
        const found = findStart(request, nowMs, { pace, logins });
        return found.login === undefined ? found.retryAt : nowMs;
      }),
    );
    const gaps = Math.ceil(
      requests.length / Math.max(1, startsPerGap(requests, nowMs, pace, logins)),
    );
    // Infinity: no login is signed in.
    return (Number.isFinite(first) ? first - nowMs : 0) + (gaps - 1) * pace.gapMs;
  });
  return nowMs + Math.max(...waits) + PROBE_MS;
};

const handleUsageIngest = Effect.fn("t4.T4Http.handleUsageIngest")(function* (
  mode: "replace" | "append",
) {
  const request = yield* HttpServerRequest.HttpServerRequest;
  const decoded = Option.flatMap(yield* Effect.option(request.json), decodeIngestUsageBody);
  if (Option.isNone(decoded)) {
    return json({ error: "invalid usage ingest payload" }, 400);
  }
  const input = decoded.value;
  const usage = yield* T4Usage.T4Usage;
  const result = yield* usage.ingestUsage({
    sourceKey: input.sourceKey,
    provider: input.provider,
    records: input.records.map((rec) => normalizeIngestRecord(input.provider, rec)),
    mode,
  });
  return json({ ok: true, ...result });
});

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

  route("POST", "/api/t4/usage/ingest", AuthOrchestrationOperateScope, () =>
    handleUsageIngest("replace"),
  ),
  route("POST", "/api/t4/usage/ingest-delta", AuthOrchestrationOperateScope, () =>
    handleUsageIngest("append"),
  ),

  // t4 fork (AI-770): Session Box internal & operator routes (session-box-contract.md §4).
  route("POST", "/api/t4/internal/codex-auth-sync", AuthOrchestrationOperateScope, () =>
    Effect.gen(function* () {
      const boxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
      if (Option.isNone(boxesOpt)) return json({ error: "session box service unavailable" }, 501);
      const request = yield* HttpServerRequest.HttpServerRequest;
      const decoded = Option.flatMap(yield* Effect.option(request.json), decodeCodexAuthSyncBody);
      if (Option.isNone(decoded)) return json({ error: "invalid codex-auth-sync payload" }, 400);
      const body = decoded.value;
      const result = yield* boxesOpt.value
        .syncCodexAuthFromBox({
          accountKey: body.accountKey,
          authJson: body.authJson,
          ...(body.lastRefresh !== undefined ? { lastRefresh: body.lastRefresh } : {}),
          ...(body.boxId !== undefined ? { boxId: body.boxId } : {}),
        })
        .pipe(
          Effect.catchTags({
            T4SessionBoxError: (err) =>
              Effect.succeed({ error: err.message, status: 400 as const }),
          }),
        );
      if ("error" in result) return json({ error: result.error }, result.status);
      return json(result);
    }),
  ),

  route("POST", "/api/t4/internal/shared-home-sync", AuthOrchestrationOperateScope, () =>
    Effect.gen(function* () {
      const boxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
      if (Option.isNone(boxesOpt)) return json({ error: "session box service unavailable" }, 501);
      const request = yield* HttpServerRequest.HttpServerRequest;
      const decoded = Option.flatMap(yield* Effect.option(request.json), decodeSharedHomeSyncBody);
      if (Option.isNone(decoded)) return json({ error: "invalid shared-home-sync payload" }, 400);
      const body = decoded.value;
      const result = yield* boxesOpt.value
        .syncSharedHomeFromBox({
          boxId: body.boxId,
          relPath: body.relPath,
          ...(body.baseSha256 !== undefined ? { baseSha256: body.baseSha256 } : {}),
          ...(body.contentB64 !== undefined ? { contentB64: body.contentB64 } : {}),
          ...(body.deleted !== undefined ? { deleted: body.deleted } : {}),
        })
        .pipe(
          Effect.catchTags({
            T4SessionBoxError: (err) =>
              Effect.succeed({ error: err.message, status: 400 as const }),
          }),
        );
      if ("error" in result) return json({ error: result.error }, result.status);
      return json(result);
    }),
  ),

  route("POST", "/api/t4/internal/artifact-sync", AuthOrchestrationOperateScope, () =>
    Effect.gen(function* () {
      const boxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
      if (Option.isNone(boxesOpt)) return json({ error: "session box service unavailable" }, 501);
      const request = yield* HttpServerRequest.HttpServerRequest;
      const decoded = Option.flatMap(yield* Effect.option(request.json), decodeArtifactSyncBody);
      if (Option.isNone(decoded)) return json({ error: "invalid artifact-sync payload" }, 400);
      const result = yield* boxesOpt.value.syncArtifactFromBox(decoded.value).pipe(
        Effect.catchTags({
          T4SessionBoxError: (err) =>
            Effect.succeed({
              error: err.message,
              status: err.operation === "artifact-sync" ? (400 as const) : (500 as const),
            }),
        }),
      );
      if ("error" in result) return json({ error: result.error }, result.status);
      return json(result);
    }),
  ),

  route("POST", "/api/t4/internal/private-sync", AuthOrchestrationOperateScope, () =>
    Effect.gen(function* () {
      const boxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
      if (Option.isNone(boxesOpt)) return json({ error: "session box service unavailable" }, 501);
      const request = yield* HttpServerRequest.HttpServerRequest;
      const contentLength = Number(request.headers["content-length"] ?? "0");
      if (Number.isFinite(contentLength) && contentLength > PRIVATE_SYNC_MAX_BODY_BYTES) {
        return json({ error: "private-sync payload too large" }, 413);
      }
      const parsedJson = yield* request.json.pipe(
        Effect.provideService(
          HttpServerRequest.MaxBodySize,
          ByteSize.bytes(PRIVATE_SYNC_MAX_BODY_BYTES),
        ),
        Effect.map((value) => ({ ok: true as const, value })),
        Effect.catch((err) => {
          const tooLarge =
            HttpServerError.isHttpServerError(err) &&
            err.reason._tag === "RequestParseError" &&
            err.reason.reason === "BodyTooLarge";
          return Effect.succeed({ ok: false as const, tooLarge });
        }),
      );
      if (!parsedJson.ok) {
        return parsedJson.tooLarge
          ? json({ error: "private-sync payload too large" }, 413)
          : json({ error: "invalid private-sync payload" }, 400);
      }
      const decoded = decodePrivateSyncBody(parsedJson.value);
      if (Option.isNone(decoded)) return json({ error: "invalid private-sync payload" }, 400);
      const body = decoded.value;
      const result = yield* boxesOpt.value
        .syncPrivateFromBox({
          boxId: body.boxId,
          relPath: body.relPath,
          sha256: body.sha256,
          contentB64: body.contentB64,
          ...(body.mode !== undefined ? { mode: body.mode } : {}),
          ...(body.mtimeMs !== undefined ? { mtimeMs: body.mtimeMs } : {}),
        })
        .pipe(
          Effect.catchTags({
            T4SessionBoxError: (err) =>
              Effect.succeed({
                error: err.message,
                status:
                  err.operation === "private-sync"
                    ? (400 as const)
                    : err.operation === "private-sync-too-large"
                      ? (413 as const)
                      : (500 as const),
              }),
          }),
        );
      if ("error" in result) return json({ error: result.error }, result.status);
      return json(result);
    }),
  ),

  route("POST", "/api/t4/internal/preview-ports/lease", AuthOrchestrationOperateScope, () =>
    Effect.gen(function* () {
      const boxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
      if (Option.isNone(boxesOpt)) return json({ error: "session box service unavailable" }, 501);
      const request = yield* HttpServerRequest.HttpServerRequest;
      const decoded = Option.flatMap(
        yield* Effect.option(request.json),
        decodePreviewPortLeaseBody,
      );
      if (Option.isNone(decoded))
        return json({ error: "invalid preview-ports/lease payload" }, 400);
      const body = decoded.value;
      const result = yield* boxesOpt.value
        .leasePreviewPorts({
          boxId: body.boxId,
          threadId: body.threadId,
          ...(body.preferredLo !== undefined ? { preferredLo: body.preferredLo } : {}),
        })
        .pipe(
          Effect.catchTags({
            T4SessionBoxError: (err) =>
              Effect.succeed({ error: err.message, status: 409 as const }),
          }),
        );
      if ("error" in result) return json({ error: result.error }, result.status);
      return json(result);
    }),
  ),

  route("POST", "/api/t4/internal/preview-ports/release", AuthOrchestrationOperateScope, () =>
    Effect.gen(function* () {
      const boxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
      if (Option.isNone(boxesOpt)) return json({ error: "session box service unavailable" }, 501);
      const request = yield* HttpServerRequest.HttpServerRequest;
      const decoded = Option.flatMap(
        yield* Effect.option(request.json),
        decodePreviewPortReleaseBody,
      );
      if (Option.isNone(decoded))
        return json({ error: "invalid preview-ports/release payload" }, 400);
      const result = yield* boxesOpt.value.releasePreviewPorts(decoded.value.boxId).pipe(
        Effect.catchTags({
          T4SessionBoxError: (err) => Effect.succeed({ error: err.message, status: 500 as const }),
        }),
      );
      if ("error" in result) return json({ error: result.error }, result.status);
      return json(result);
    }),
  ),

  route("POST", "/api/t4/internal/box-event", AuthOrchestrationOperateScope, () =>
    Effect.gen(function* () {
      const boxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
      if (Option.isNone(boxesOpt)) return json({ error: "session box service unavailable" }, 501);
      const request = yield* HttpServerRequest.HttpServerRequest;
      const decoded = Option.flatMap(yield* Effect.option(request.json), decodeBoxEventBody);
      if (Option.isNone(decoded)) return json({ error: "invalid box-event payload" }, 400);
      const body = decoded.value;
      const detail = normalizeBoxEventDetail(body.detail);
      if (body.event === "spot_reclaim" || body.event === "idle_poweroff") {
        const accepted = yield* boxesOpt.value.enqueueBoxEvent({
          boxId: body.boxId,
          event: body.event,
          ...(detail !== null ? { detail } : {}),
        });
        return json(accepted, 202);
      }
      const result = yield* boxesOpt.value
        .recordBoxEvent({
          boxId: body.boxId,
          event: body.event,
          ...(detail !== null ? { detail } : {}),
        })
        .pipe(
          Effect.catchTags({
            T4SessionBoxError: (err) =>
              Effect.succeed({ error: err.message, status: 500 as const }),
          }),
        );
      if ("error" in result) return json({ error: result.error }, result.status);
      return json(result);
    }),
  ),

  route("POST", "/api/t4/internal/devbox-job", AuthOrchestrationOperateScope, () =>
    Effect.gen(function* () {
      const boxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
      if (Option.isNone(boxesOpt)) return json({ error: "session box service unavailable" }, 501);
      const request = yield* HttpServerRequest.HttpServerRequest;
      const decoded = Option.flatMap(yield* Effect.option(request.json), decodeDevboxJobBody);
      if (Option.isNone(decoded)) {
        return json({ ok: false, error: "invalid devbox-job payload" }, 400);
      }
      const body = decoded.value;
      const result = yield* boxesOpt.value.handleDevboxJob({
        boxId: body.boxId,
        action: body.action,
        ...(body.jobId != null ? { jobId: body.jobId } : {}),
        ...(body.sshPublicKey != null ? { sshPublicKey: body.sshPublicKey } : {}),
        ...(body.cpus != null ? { cpus: body.cpus } : {}),
        ...(body.diskGb != null ? { diskGb: body.diskGb } : {}),
        ...(body.maxHours != null ? { maxHours: body.maxHours } : {}),
        ...(body.cmd != null ? { cmd: body.cmd } : {}),
        ...(body.cwd != null ? { cwd: body.cwd } : {}),
        ...(body.exitCode != null ? { exitCode: body.exitCode } : {}),
        ...(body.fetched != null ? { fetched: body.fetched } : {}),
        ...(body.offset != null ? { offset: body.offset } : {}),
        ...(body.maxBytes != null ? { maxBytes: body.maxBytes } : {}),
      });
      return json(result.body, result.status);
    }),
  ),

  route(
    "GET",
    "/api/t4/internal/devbox-job/:jobId/fetch",
    AuthOrchestrationOperateScope,
    (params) =>
      Effect.gen(function* () {
        const boxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
        if (Option.isNone(boxesOpt)) return json({ error: "session box service unavailable" }, 501);
        const request = yield* HttpServerRequest.HttpServerRequest;
        const boxId =
          new URL(request.url, "http://t4.local").searchParams.get("boxId")?.trim() ?? "";
        const jobId = params.jobId?.trim() ?? "";
        const opened = yield* boxesOpt.value.openDevboxJobFetch({ boxId, jobId });
        if (!opened.ok) {
          return json({ ok: false, error: opened.error }, opened.status);
        }
        return HttpServerResponse.stream(opened.stream, {
          status: 200,
          contentType: "application/octet-stream",
          headers: {
            "content-length": String(opened.size),
            "x-job-archive-format": opened.format,
            "cache-control": "no-store",
          },
        });
      }),
  ),

  route("GET", "/api/t4/session-boxes", AuthOrchestrationReadScope, () =>
    Effect.gen(function* () {
      const boxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
      if (Option.isNone(boxesOpt)) return json({ error: "session box service unavailable" }, 501);
      const request = yield* HttpServerRequest.HttpServerRequest;
      const query = new URL(request.url, "http://t4.local").searchParams;
      // `boxes=0`: the settings alone. The list is a megabyte with 500 boxes.
      const [boxes, ports] =
        query.get("boxes") === "0"
          ? [[], []]
          : yield* Effect.all([
              boxesOpt.value.listBoxes({ includeTerminated: query.get("all") === "1" }),
              boxesOpt.value.listPreviewPorts(),
            ]);
      const cfg = boxesOpt.value.getConfig();
      return json({
        boxes,
        ports,
        config: {
          enabled: cfg.enabled,
          client: cfg.client,
          projects: cfg.projects,
          idleMinutes: cfg.idleMinutes,
          deleteStoppedAfterHours: cfg.deleteStoppedAfterHours,
          snapshotRetentionDays: cfg.snapshotRetentionDays,
          maxRunning: cfg.maxRunning,
          pricingMode: cfg.pricingMode,
          previewPorts: previewPortCapacity(cfg),
        },
      });
    }),
  ),

  route("POST", "/api/t4/session-boxes/reap", AuthOrchestrationOperateScope, () =>
    Effect.gen(function* () {
      const boxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
      if (Option.isNone(boxesOpt)) return json({ error: "session box service unavailable" }, 501);
      const threadsOpt = yield* Effect.serviceOption(
        ThreadManagementService.ThreadManagementService,
      );
      const isThreadActive = Option.isSome(threadsOpt)
        ? (threadId: string) =>
            threadsOpt.value
              .getThreadShell(threadId as Parameters<typeof threadsOpt.value.getThreadShell>[0])
              .pipe(
                Effect.map((thread) => isSessionBoxThreadActive(thread)),
                Effect.orElseSucceed(() => true),
              )
        : undefined;
      const result = yield* boxesOpt.value.reap(
        isThreadActive !== undefined ? { isThreadActive } : undefined,
      );
      return json(result);
    }),
  ),

  route("POST", "/api/t4/session-boxes/migrate", AuthOrchestrationOperateScope, () =>
    Effect.gen(function* () {
      const [boxesOpt, threadsOpt, projectsOpt, providerSessionsOpt] = yield* Effect.all([
        Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager),
        Effect.serviceOption(ThreadManagementService.ThreadManagementService),
        Effect.serviceOption(Project.ProjectService),
        Effect.serviceOption(ProviderSessionManager.ProviderSessionManagerV2),
      ]);
      if (Option.isNone(boxesOpt)) return json({ error: "session box service unavailable" }, 501);
      if (
        Option.isNone(threadsOpt) ||
        Option.isNone(projectsOpt) ||
        Option.isNone(providerSessionsOpt)
      ) {
        return json({ error: "thread, project, or session service unavailable" }, 501);
      }
      const threads = threadsOpt.value;
      const projects = projectsOpt.value;
      const providerSessions = providerSessionsOpt.value;

      const request = yield* HttpServerRequest.HttpServerRequest;
      const decoded = Option.flatMap(yield* Effect.option(request.json), decodeMigrateBoxBody);
      if (Option.isNone(decoded)) {
        return json({ ok: false, error: "invalid migrate payload" }, 400);
      }
      const body = decoded.value;

      const thread = yield* threads.getThreadShell(body.threadId);
      if (thread === null || thread.deletedAt !== null) {
        return json({ ok: false, reason: "thread_not_found", error: "thread not found" }, 404);
      }
      const worktreePath = thread.worktreePath?.trim() ?? "";
      if (worktreePath.length === 0) {
        return json(
          { ok: false, reason: "invalid_worktree", error: "thread has no worktreePath" },
          400,
        );
      }

      const projectOpt = yield* projects.getById(thread.projectId);
      if (Option.isNone(projectOpt)) {
        return json({ ok: false, reason: "project_not_found", error: "project not found" }, 404);
      }
      const project = projectOpt.value;

      const targetKey = normalizeMigrateWorktreeKey(worktreePath);
      const siblingSnapshotOpt = yield* threads.getShellSnapshot({ worktreePath }).pipe(
        Effect.asSome,
        Effect.catch((cause) =>
          Effect.logWarning("t4 session box migrate sibling lookup failed", {
            threadId: thread.id,
            worktreePath,
            cause,
          }).pipe(Effect.as(Option.none())),
        ),
      );
      if (Option.isNone(siblingSnapshotOpt)) {
        return json({ ok: false, error: "failed to resolve sibling threads for worktree" }, 500);
      }
      const siblingSnapshot = siblingSnapshotOpt.value;
      const attachedThreadIds = [
        ...new Set(
          [...siblingSnapshot.threads, ...siblingSnapshot.archivedThreads]
            .filter(
              (candidate) =>
                candidate.deletedAt === null &&
                candidate.id !== thread.id &&
                candidate.worktreePath !== null &&
                normalizeMigrateWorktreeKey(candidate.worktreePath) === targetKey,
            )
            .map((candidate) => candidate.id),
        ),
      ];

      const allThreadIds = [thread.id, ...attachedThreadIds];
      const projectionsOpt = yield* Effect.forEach(
        allThreadIds,
        (tid) => threads.getThreadProjection(tid),
        { concurrency: 8 },
      ).pipe(
        Effect.asSome,
        Effect.catch((cause) =>
          Effect.logWarning("t4 session box migrate projection lookup failed", {
            threadId: thread.id,
            worktreePath,
            cause,
          }).pipe(Effect.as(Option.none())),
        ),
      );
      if (Option.isNone(projectionsOpt)) {
        return json(
          { ok: false, error: "failed to resolve thread projections for migration" },
          500,
        );
      }
      const [primaryProjection, ...siblingProjections] = projectionsOpt.value;

      const primaryProviderThreads = primaryProjection?.providerThreads ?? [];
      const activeProviderThread =
        (thread.activeProviderThreadId !== null
          ? primaryProviderThreads.find((pt) => pt.id === thread.activeProviderThreadId)
          : undefined) ?? primaryProviderThreads.at(-1);
      const provider = normalizeMigrateProvider(
        activeProviderThread?.nativeThreadRef?.driver ??
          activeProviderThread?.driver ??
          thread.modelSelection.instanceId ??
          thread.providerInstanceId,
      );

      const nativeSessionIdSet = new Set<string>();
      const collectNativeIds = (
        providerThreads: ReadonlyArray<(typeof primaryProviderThreads)[number]>,
      ) => {
        for (const pt of providerThreads) {
          const nativeId = pt.nativeThreadRef?.nativeId?.trim() ?? "";
          if (!nativeId) continue;
          const ptProvider = normalizeMigrateProvider(pt.nativeThreadRef?.driver ?? pt.driver);
          if (provider === null || ptProvider === null || ptProvider === provider) {
            nativeSessionIdSet.add(nativeId);
          }
        }
      };
      collectNativeIds(primaryProviderThreads);
      for (const siblingProjection of siblingProjections) {
        if (siblingProjection !== null) {
          collectNativeIds(siblingProjection.providerThreads);
        }
      }

      let nativeSessionId = activeProviderThread?.nativeThreadRef?.nativeId?.trim() || null;
      if (nativeSessionId === null) {
        for (let i = primaryProviderThreads.length - 1; i >= 0; i -= 1) {
          const pt = primaryProviderThreads[i];
          if (!pt) continue;
          const candidateId = pt.nativeThreadRef?.nativeId?.trim() ?? "";
          const ptProvider = normalizeMigrateProvider(pt.nativeThreadRef?.driver ?? pt.driver);
          if (
            candidateId &&
            (provider === null || ptProvider === null || ptProvider === provider)
          ) {
            nativeSessionId = candidateId;
            break;
          }
        }
      }
      if (nativeSessionId !== null) {
        nativeSessionIdSet.add(nativeSessionId);
      }

      const claudeProjectSlug = worktreePath.replace(/[^A-Za-z0-9]/g, "-");
      let antigravityProfileDir: string | null = null;
      if (provider === "antigravity") {
        const [serverConfigOpt, digestOpt, pathOpt] = yield* Effect.all([
          Effect.serviceOption(ServerConfig.ServerConfig),
          Effect.serviceOption(Digest.Digest),
          Effect.serviceOption(Path.Path),
        ]);
        if (Option.isSome(serverConfigOpt) && Option.isSome(digestOpt) && Option.isSome(pathOpt)) {
          const instanceId = activeProviderThread?.providerInstanceId ?? thread.providerInstanceId;
          const dirs = yield* resolveAntigravityInstanceDirectories(
            serverConfigOpt.value.stateDir,
            instanceId,
          ).pipe(
            Effect.provideService(Digest.Digest, digestOpt.value),
            Effect.provideService(Path.Path, pathOpt.value),
            Effect.orElseSucceed(() => null),
          );
          antigravityProfileDir = dirs?.profile ?? null;
        }
      }

      const isThreadActive = (tid: string) =>
        threads.getThreadShell(tid as Parameters<typeof threads.getThreadShell>[0]).pipe(
          Effect.map((t) => t !== null && t.deletedAt === null && isThreadActiveForMigrate(t)),
          Effect.orElseSucceed(() => true),
        );

      const detachLocalSessions = () =>
        Effect.forEach(
          allThreadIds,
          (tid) =>
            Effect.gen(function* () {
              const proj = yield* threads.getThreadProjection(tid).pipe(
                Effect.mapError(
                  (cause) =>
                    new T4SessionBoxManager.T4SessionBoxError({
                      operation: "migrate-detach-sessions",
                      threadId: tid,
                      reason: "failed reading thread projection before detaching local sessions",
                      cause,
                    }),
                ),
              );
              const sessionIds = new Set([
                ...proj.providerSessions.map((s) => s.id),
                ...proj.providerThreads
                  .map((pt) => pt.providerSessionId)
                  .filter((id): id is NonNullable<typeof id> => id !== null),
              ]);
              for (const providerSessionId of sessionIds) {
                const live = yield* providerSessions.isLive(providerSessionId);
                if (!live) continue;
                yield* providerSessions
                  .detach({
                    providerSessionId,
                    threadId: tid,
                    detail: "Migrating thread to Session Box.",
                  })
                  .pipe(
                    Effect.mapError(
                      (cause) =>
                        new T4SessionBoxManager.T4SessionBoxError({
                          operation: "migrate-detach-sessions",
                          threadId: tid,
                          reason: `failed detaching warm local session ${providerSessionId}`,
                          cause,
                        }),
                    ),
                  );
              }
            }),
          { concurrency: 1, discard: true },
        );

      const outcome = yield* boxesOpt.value
        .migrateLocalThread({
          threadId: thread.id,
          projectId: project.id,
          project: {
            id: project.id,
            title: project.title,
            workspaceRoot: project.workspaceRoot,
          },
          worktreePath,
          branch: thread.branch,
          attachedThreadIds,
          checkpointRefPrefixes: [
            ...new Set(
              projectionsOpt.value.flatMap(({ checkpoints }) =>
                checkpoints.map(({ ref }) => ref.replace(/\/ordinal\/\d+$/, "")),
              ),
            ),
          ],
          provider,
          nativeSessionId,
          nativeSessionIds: [...nativeSessionIdSet],
          claudeProjectSlug,
          antigravityProfileDir,
          ...(body.wake !== undefined ? { wake: body.wake } : {}),
          ...(body.retireLocalWorktree !== undefined
            ? { retireLocalWorktree: body.retireLocalWorktree }
            : {}),
          ...(body.maxBytes !== undefined ? { maxBytes: body.maxBytes } : {}),
          isThreadActive,
          detachLocalSessions,
        })
        .pipe(
          Effect.map((result) => ({ kind: "result" as const, result })),
          Effect.catchTags({
            T4SessionBoxError: (err) =>
              Effect.succeed({ kind: "error" as const, error: err.message }),
          }),
        );

      if (outcome.kind === "error") {
        return json({ ok: false, error: outcome.error }, 500);
      }

      const { result } = outcome;
      if (!result.ok) {
        const status =
          result.reason === "thread_active"
            ? 409
            : result.reason === "snapshot_too_large"
              ? 413
              : 400;
        return json(result, status);
      }

      if (body.wake === true && !result.alreadyMigrated) {
        const setupRunnerOpt = yield* Effect.serviceOption(
          ProjectSetupScriptRunner.ProjectSetupScriptRunner,
        );
        if (Option.isSome(setupRunnerOpt)) {
          const setupOpt = yield* setupRunnerOpt.value
            .runForThread({
              threadId: thread.id,
              projectId: project.id,
              worktreePath,
              trigger: "setup",
              observeCompletion: {},
            })
            .pipe(
              Effect.asSome,
              Effect.tapError((cause) =>
                Effect.logWarning("t4 session box migrate post-wake setup script failed", {
                  threadId: thread.id,
                  projectId: project.id,
                  worktreePath,
                  cause,
                }),
              ),
              Effect.orElseSucceed(() => Option.none()),
            );
          if (
            Option.isSome(setupOpt) &&
            setupOpt.value.status === "started" &&
            setupOpt.value.completion
          ) {
            yield* setupOpt.value.completion.pipe(Effect.ignore, Effect.forkDetach);
          }
        }
      }

      return json(result, 200);
    }),
  ),

  route("POST", "/api/t4/session-boxes/:boxId/action", AuthOrchestrationOperateScope, (params) =>
    Effect.gen(function* () {
      const boxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
      if (Option.isNone(boxesOpt)) return json({ error: "session box service unavailable" }, 501);
      const boxId = params.boxId?.trim();
      if (!boxId) return json({ error: "missing boxId" }, 400);
      const request = yield* HttpServerRequest.HttpServerRequest;
      const decoded = Option.flatMap(yield* Effect.option(request.json), decodeBoxActionBody);
      if (Option.isNone(decoded)) return json({ error: "invalid action payload" }, 400);
      const { action, force } = decoded.value;
      const existing = yield* boxesOpt.value.getBoxById(boxId);
      if (existing === null) return json({ ok: false, reason: "not_found" }, 404);
      const effect =
        action === "stop"
          ? boxesOpt.value.stopBox(boxId, { force: force ?? true })
          : action === "hibernate"
            ? boxesOpt.value.hibernateBox(boxId)
            : boxesOpt.value.terminateBox(boxId, { force: Boolean(force) });
      const result = yield* effect.pipe(
        Effect.catchTags({
          T4SessionBoxError: (err) => Effect.succeed({ ok: false, error: err.message }),
        }),
      );
      if ("error" in result) return json(result, 409);
      if (!result.ok && "reason" in result && result.reason === "not_found") {
        return json(result, 404);
      }
      return json(result, result.ok ? 200 : 409);
    }),
  ),

  route("POST", "/api/t4/cold-archive/rehearse", AuthOrchestrationOperateScope, () =>
    Effect.gen(function* () {
      const coldArchiveOpt = yield* Effect.serviceOption(T4ColdArchive.T4ColdArchive);
      if (Option.isNone(coldArchiveOpt)) {
        return json({ error: "cold archive service unavailable" }, 501);
      }
      const request = yield* HttpServerRequest.HttpServerRequest;
      const rawBody = yield* Effect.option(request.json);
      let input: typeof ColdArchiveRehearseBody.Type = {};
      if (Option.isSome(rawBody) && rawBody.value !== null && rawBody.value !== undefined) {
        const decoded = decodeColdArchiveRehearseBody(rawBody.value);
        if (Option.isNone(decoded)) {
          return json({ error: "invalid cold-archive rehearse payload" }, 400);
        }
        input = decoded.value;
      }
      const [runWatchOpt, replyWatchOpt] = yield* Effect.all([
        Effect.serviceOption(T4RunWatch.T4RunWatch),
        Effect.serviceOption(T4ReplyWatch.T4ReplyWatch),
      ]);
      const [runWatches, replyWatches] = yield* Effect.all([
        Option.isSome(runWatchOpt) ? runWatchOpt.value.watches : Effect.succeed([]),
        Option.isSome(replyWatchOpt) ? replyWatchOpt.value.watches : Effect.succeed([]),
      ]);
      const extraBlockedThreadIds = new Set<string>([
        ...runWatches.map((w) => w.threadId),
        ...replyWatches.map((w) => w.threadId),
      ]);
      const result = yield* coldArchiveOpt.value.rehearse({
        ...input,
        extraBlockedThreadIds,
      });
      return json(result);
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
      const searchParams = new URL(request.url, "http://t4.local").searchParams;
      const withThreads = searchParams.get("threads") !== "0";
      const scopeActive = searchParams.get("scope") === "active";
      const facts = withThreads ? yield* factsFor() : new Map<string, never>();
      const open = yield* store.openHandoffs();
      const nowMs = yield* Clock.currentTimeMillis;
      let activeScopeIds: ReadonlySet<string> | undefined;
      if (scopeActive) {
        const cutoffMs = nowMs - ACTIVE_STATE_RECENT_CLOSED_MS;
        const cutoffIso = DateTime.formatIso(DateTime.makeUnsafe(cutoffMs));
        const sqlOpt = yield* Effect.serviceOption(SqlClient.SqlClient);
        const fromSql = Option.isSome(sqlOpt)
          ? yield* sqlOpt.value<{ readonly thread_id: string }>`
              SELECT thread_id
              FROM orchestration_v2_projection_threads
              WHERE deleted_at IS NULL
                AND (archived_at IS NULL OR julianday(archived_at) >= julianday(${cutoffIso}))
            `.pipe(NodeSqliteClient.readOnly, Effect.option)
          : Option.none();
        if (Option.isSome(fromSql)) {
          activeScopeIds = new Set(fromSql.value.map((row) => row.thread_id));
        } else {
          const threads = yield* ThreadManagementService.ThreadManagementService;
          const snapshot = yield* threads.getShellSnapshot();
          const ids = new Set<string>();
          for (const thread of [...snapshot.threads, ...snapshot.archivedThreads]) {
            if (thread.deletedAt !== null) continue;
            if (
              thread.archivedAt === null ||
              DateTime.toEpochMillis(thread.archivedAt) >= cutoffMs
            ) {
              ids.add(thread.id);
            }
          }
          activeScopeIds = ids;
        }
      }
      const allParents = yield* store.spawnParents();
      const allIssueLinks = yield* store.issueLinks();
      const parents =
        activeScopeIds === undefined
          ? Object.fromEntries(allParents)
          : scopeParentsWithAncestors(allParents, activeScopeIds);
      const issueLinks =
        activeScopeIds === undefined
          ? allIssueLinks
          : allIssueLinks.filter((link) => activeScopeIds.has(link.threadId));
      // Wakes: scheduled tasks posted into a thread (V2 lists them only over WebSocket).
      const scheduledTasks = yield* Effect.serviceOption(ScheduledTasks.ScheduledTaskService);
      const tasks =
        scheduledTasks._tag === "Some"
          ? (yield* scheduledTasks.value.list().pipe(Effect.orElseSucceed(() => ({ tasks: [] }))))
              .tasks
          : [];
      return json({
        messageSubmissionId: true,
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
        parents,
        // Standing roles' threads (AI-140): badge and Roles group on the dashboard.
        standingRoles: yield* T4Roles.standingRolesForState,
        issueLinks,
        settleRequests: Object.fromEntries(yield* store.settleRequests()),
        // Threads the user kept open (AI-167): no agent settles or archives them.
        keepOpen: Object.fromEntries(yield* store.keepOpen()),
        // Release managers' queues (AI-71): the dashboard's "on staging" list,
        // with what shipped in the last three days.
        releaseQueue: yield* store.releaseQueue({
          shippedSince: DateTime.formatIso(DateTime.makeUnsafe(nowMs - 3 * 86_400_000)),
        }),
        threads: Object.fromEntries(facts.entries()),
        // Runs a thread waits on (watch_workflow_run): it is working, not idle.
        runWatches: yield* Effect.serviceOption(T4RunWatch.T4RunWatch).pipe(
          Effect.flatMap((service) =>
            service._tag === "Some" ? service.value.watches : Effect.succeed([]),
          ),
          Effect.orElseSucceed(() => []),
        ),
        // Who a thread waits on outside t4 (wait_for_reply, AI-143): "Waiting on Dolma".
        replyWatches: yield* Effect.serviceOption(T4ReplyWatch.T4ReplyWatch).pipe(
          Effect.flatMap((service) =>
            service._tag === "Some" ? service.value.watches : Effect.succeed([]),
          ),
          Effect.orElseSucceed(() => []),
          Effect.zipWith(Clock.currentTimeMillis, (list, nowMs) => ({ list, nowMs })),
          Effect.map(({ list, nowMs }) =>
            list.map((w) => ({
              // AI-177: the daily card's id, and whether it is past due there.
              id: w.id,
              overdue: T4ReplyWatch.isOverdue(w, nowMs),
              bumps: w.bumps ?? 0,
              lastBumpAt:
                w.lastBumpAt === undefined
                  ? null
                  : DateTime.formatIso(DateTime.makeUnsafe(w.lastBumpAt)),
              bundled: T4ReplyWatch.isBundled(w, nowMs),
              bundledAt:
                w.bundledAt === undefined
                  ? null
                  : DateTime.formatIso(DateTime.makeUnsafe(w.bundledAt)),
              threadId: w.threadId,
              who: w.who,
              about: w.about,
              via: w.via,
              since: DateTime.formatIso(DateTime.makeUnsafe(w.since)),
              deadline: DateTime.formatIso(DateTime.makeUnsafe(w.deadline)),
              lastCheck:
                w.lastCheck > 0 ? DateTime.formatIso(DateTime.makeUnsafe(w.lastCheck)) : null,
              failing: T4ReplyWatch.problemOf(w),
              // AI-166: following a conversation, not waiting for one answer.
              follow: w.follow === true,
              // AI-429: parsed email thread id / sender addresses for inbox attribution.
              email: T4ReplyWatch.parseEmailWatchTarget(w),
              // AI-655: event-stream subscription mode and key count.
              eventMode:
                (w.events?.length ?? 0) > 0
                  ? w.eventsPoll === true
                    ? "hybrid"
                    : "events"
                  : "poll",
              eventCount: w.events?.length ?? 0,
            })),
          ),
        ),
      });
    }),
  ),

  // AI-655: per-client event stream status and manual restart for operators.
  route("GET", "/api/t4/reply-streams", AuthOrchestrationReadScope, () =>
    Effect.gen(function* () {
      const service = yield* Effect.serviceOption(T4ReplyStreams.T4ReplyStreams);
      if (Option.isNone(service)) return json({ streams: [] });
      return json({ streams: yield* service.value.status });
    }),
  ),

  route("POST", "/api/t4/reply-streams/restart", AuthOrchestrationOperateScope, () =>
    Effect.gen(function* () {
      const service = yield* Effect.serviceOption(T4ReplyStreams.T4ReplyStreams);
      if (Option.isNone(service)) return json({ restarted: false, streams: [] });
      return json(yield* service.value.restart);
    }),
  ),

  // Every pending question and approval across threads, for the dashboard's
  // approvals list and phone pushes (one call instead of a projection per thread).
  route("GET", "/api/t4/pending", AuthOrchestrationReadScope, () =>
    Effect.gen(function* () {
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const snapshot = yield* threads.getShellSnapshot({
        location: "active",
        pendingRuntimeRequestOnly: true,
      });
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
        const key = `${DateTime.formatIso(thread.updatedAt)}|${thread.status}|${thread.latestRunId ?? ""}|${thread.activeRunId ?? ""}|${thread.pendingRuntimeRequest?.id ?? ""}`;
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
            const briefStatus: BriefStatus =
              request.responseCapability.type !== "message" || item?.type !== "user_input_request"
                ? "ready"
                : (yield* readOpenQuestionBrief({
                    threads,
                    thread,
                    open: request,
                    item,
                    requestItems: records.turnItems,
                    runtimeRequests: records.runtimeRequests,
                  })).briefStatus;
            pending.push({
              ...base,
              kind: "question",
              title: first?.question ?? first?.header ?? "Question",
              more: Math.max(0, questions.length - 1),
              options: (first?.options ?? []).map((option) => option.label),
              // t4 fork: what the dashboard needs to answer it (POST .../answer).
              questionId: first?.id ?? null,
              multiSelect: first?.multiSelect === true,
              briefStatus,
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

      // t4 fork (AI-556): append server-managed blocked-release-manager alert cards.
      // Prefilter via indexed t4_meta prefix scan so normal polls never load RM shells.
      const storeOpt = yield* Effect.serviceOption(T4Store.T4Store);
      const ledgerOpt = yield* Effect.serviceOption(T4Ledger.T4Ledger);
      if (Option.isSome(storeOpt) && Option.isSome(ledgerOpt)) {
        const alertMeta = yield* storeOpt.value
          .metaByPrefix(T4ReleaseAlert.RM_ALERT_META_PREFIX)
          .pipe(Effect.orElseSucceed(() => new Map<string, string>()));
        const alertThreadIds: Array<ThreadId> = [];
        for (const [key, raw] of alertMeta) {
          const state = T4ReleaseAlert.parseBlockedState(raw);
          if (
            state === null ||
            state.requestId === null ||
            state.openedAt === null ||
            state.acknowledgedAt !== null
          ) {
            continue;
          }
          const tid = key.slice(T4ReleaseAlert.RM_ALERT_META_PREFIX.length);
          if (tid.length > 0) alertThreadIds.push(ThreadId.make(tid));
        }
        if (alertThreadIds.length > 0) {
          const rmSnapshot = yield* threads
            .getShellSnapshot({ location: "active", threadIds: alertThreadIds })
            .pipe(Effect.orElseSucceed(() => null));
          if (rmSnapshot !== null && rmSnapshot.threads.length > 0) {
            const projectsOpt = yield* Effect.serviceOption(Project.ProjectService);
            const rmAlerts = yield* T4ReleaseAlert.pendingBlockedAlerts({
              threads: rmSnapshot.threads,
              store: storeOpt.value,
              ledger: ledgerOpt.value,
              projects: projectsOpt,
              now,
            });
            all.push(...rmAlerts);
          }
        }
      }

      // t4 fork (AI-889): a wake that was right only at its time and was not done then.
      const sqlOpt = yield* Effect.serviceOption(SqlClient.SqlClient);
      if (Option.isSome(sqlOpt)) {
        all.push(
          ...(yield* T4TimedWakeCards.pendingTimedWakeCards({
            sql: sqlOpt.value,
            threads,
            now,
          }).pipe(
            Effect.catch((cause) =>
              Effect.logWarning("t4.timed-wake-cards-unread", { cause }).pipe(Effect.as([])),
            ),
          )),
        );
      }

      return json({ pending: all });
    }),
  ),

  // V2's HTTP shell lists active threads only; the dashboard's Archived tab needs these too.
  route("GET", "/api/t4/archived", AuthOrchestrationReadScope, () =>
    Effect.gen(function* () {
      const request = yield* HttpServerRequest.HttpServerRequest;
      const includeSubagents =
        new URL(request.url, "http://t4.local").searchParams.get("includeSubagents") === "1";
      const threads = yield* ThreadManagementService.ThreadManagementService;
      const sqlOpt = yield* Effect.serviceOption(SqlClient.SqlClient);
      const preselectedIds = Option.isSome(sqlOpt)
        ? yield* sqlOpt.value<{ readonly thread_id: string }>`
            SELECT t.thread_id
            FROM orchestration_v2_projection_threads t
            WHERE t.deleted_at IS NULL
              AND t.archived_at IS NOT NULL
              ${
                includeSubagents
                  ? sqlOpt.value``
                  : sqlOpt.value`AND CASE WHEN json_valid(t.payload_json)
                      THEN json_extract(t.payload_json, '$.lineage.relationshipToParent') END IS NOT 'subagent'`
              }
            ORDER BY julianday(COALESCE(t.archived_at, t.updated_at)) DESC, t.thread_id DESC
            LIMIT 500
          `.pipe(NodeSqliteClient.readOnly, Effect.option)
        : Option.none();
      if (Option.isSome(preselectedIds) && preselectedIds.value.length === 0) {
        return json({ threads: [] });
      }
      const snapshot = yield* threads.getShellSnapshot(
        Option.isSome(preselectedIds)
          ? {
              location: "archive",
              threadIds: preselectedIds.value.map((row) => ThreadId.make(row.thread_id)),
            }
          : {
              location: "archive",
              ...(includeSubagents ? {} : { excludeSubagents: true }),
            },
      );
      const archived = [...snapshot.archivedThreads, ...snapshot.threads]
        .filter(
          (thread) =>
            thread.archivedAt !== null &&
            thread.deletedAt === null &&
            (includeSubagents || thread.lineage.relationshipToParent !== "subagent"),
        )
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
      return yield* spawn.withLaunchLock(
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
          yield* T4Spawn.afterLaunch({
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

  // AI-539: the dashboard's Settle asks the session to wind itself down, which a session stopped
  // on a usage limit cannot do - three real-time sessions stayed after Settle (2026-12-17). The
  // user's Settle settles such a session here; any other answers `settled: false` and is told.
  route(
    "POST",
    "/api/t4/threads/:threadId/settle-stopped",
    AuthOrchestrationOperateScope,
    (params) =>
      Effect.gen(function* () {
        const threads = yield* ThreadManagementService.ThreadManagementService;
        const ledger = yield* T4Ledger.T4Ledger;
        const crypto = yield* SecureRandom.SecureRandom;
        const thread = yield* threads.getThreadShell(ThreadId.make(params.threadId ?? ""));
        if (thread === null) return json({ error: "thread not found" }, 404);
        const stopped = thread.status === "failed" && thread.lastErrorClass === "usage_limit";
        if (!stopped || ledger.isReleaseManager(yield* ledger.world([thread]), thread))
          return json({ threadId: thread.id, settled: false });
        const uuid = yield* crypto.uuidV4().pipe(Effect.orDie);
        yield* threads.dispatch({
          type: "thread.settle",
          commandId: CommandId.make(`t4:settle-stopped:${uuid}`),
          threadId: thread.id,
        });
        yield* Effect.logInfo("t4 settled a limit-stopped thread for the user", {
          threadId: thread.id,
        });
        return json({ threadId: thread.id, settled: true });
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
      if (thread === null || thread.deletedAt !== null) {
        return json({ error: "thread not found" }, 404);
      }
      if (thread.archivedAt !== null) {
        const parentId =
          thread.lineage.relationshipToParent === "subagent" ? thread.lineage.parentThreadId : null;
        const parent =
          parentId === null
            ? null
            : yield* threads.getThreadShell(parentId).pipe(Effect.orElseSucceed(() => null));
        if (parent === null || parent.deletedAt !== null || parent.archivedAt !== null) {
          return json(
            {
              error: `"${thread.title}" is archived - its work is closed; start a new thread instead`,
            },
            409,
          );
        }
      }
      const isSystem = input.createdBy === "system";
      const idempotencyKey =
        input.submissionId !== undefined && SUBMISSION_ID.test(input.submissionId)
          ? input.submissionId
          : undefined;
      return yield* delivery
        .deliver({
          target: thread,
          text: input.text,
          ...(idempotencyKey === undefined ? {} : { idempotencyKey }),
          interrupt: input.interrupt === true,
          createdBy: isSystem ? "system" : "user",
          creationSource: isSystem ? "server" : "web",
        })
        .pipe(
          Effect.map((result) =>
            json({ threadId: thread.id, messageId: result.messageId, delivery: result.delivery }),
          ),
          Effect.catchTags({
            T4DeliveryError: (failure) => {
              if (isThreadArchivedError(failure.cause)) {
                return Effect.succeed(
                  json(
                    {
                      error: `"${thread.title}" is archived - its work is closed; start a new thread instead`,
                    },
                    409,
                  ),
                );
              }
              if (isThreadNotFoundError(failure.cause)) {
                return Effect.succeed(json({ error: "thread not found" }, 404));
              }
              if (isCommandPreviouslyRejectedError(failure.cause)) {
                return Effect.succeed(
                  json({ error: failure.cause.detail || failure.message }, 409),
                );
              }
              return Effect.fail(failure);
            },
          }),
        );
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
      const linkedIssues = yield* store.issueLinks(threadId);
      const issues = linkedIssues.map((link) => link.identifier);
      const world = yield* ledger.world({
        location: "active",
        projectId: thread.projectId,
        unsettledOnly: true,
        excludeSubagents: true,
      });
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
        issues,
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
      const readRmAlert = Effect.fnUntraced(function* (wantedRequestId: string | null) {
        const storeOpt = yield* Effect.serviceOption(T4Store.T4Store);
        const ledgerOpt = yield* Effect.serviceOption(T4Ledger.T4Ledger);
        if (Option.isNone(storeOpt) || Option.isNone(ledgerOpt)) return null;
        const projectsOpt = yield* Effect.serviceOption(Project.ProjectService);
        return yield* T4ReleaseAlert.readBlockedAlertQuestion({
          thread,
          requestId: wantedRequestId,
          store: storeOpt.value,
          ledger: ledgerOpt.value,
          projects: projectsOpt,
          now: yield* Clock.currentTimeMillis,
        });
      });
      const readTimedWake = Effect.fnUntraced(function* (wantedRequestId: string | null) {
        const sqlOpt = yield* Effect.serviceOption(SqlClient.SqlClient);
        if (Option.isNone(sqlOpt)) return null;
        return yield* T4TimedWakeCards.readTimedWakeQuestion({
          sql: sqlOpt.value,
          thread,
          requestId: wantedRequestId,
          now: yield* Clock.currentTimeMillis,
        });
      });
      if (T4TimedWakeCards.isTimedWakeRequestId(requestId)) {
        const question = yield* readTimedWake(requestId);
        return question === null
          ? json({ error: "that question is no longer open" }, 409)
          : json(question);
      }
      if (T4ReleaseAlert.isRmBlockedRequestId(requestId)) {
        const alertQuestion = yield* readRmAlert(requestId);
        return alertQuestion === null
          ? json({ error: "that question is no longer open" }, 409)
          : json(alertQuestion);
      }
      const records = yield* threads.getProjectThreadRecords(
        { projectId: thread.projectId, threadId },
        ["turnItems", "runtimeRequests"],
        { turnItemTypes: ["user_input_request"] },
      );
      const open = records.runtimeRequests.find(
        (candidate) =>
          candidate.status === "pending" && (requestId === null || candidate.id === requestId),
      );
      if (open === undefined) {
        if (requestId === null) {
          const alertQuestion = (yield* readRmAlert(null)) ?? (yield* readTimedWake(null));
          if (alertQuestion !== null) return json(alertQuestion);
        }
        return json({ error: "that question is no longer open" }, 409);
      }
      const item = records.turnItems.find(
        (candidate) => candidate.type === "user_input_request" && candidate.requestId === open.id,
      );
      if (item?.type !== "user_input_request") return json({ error: "not a question" }, 400);
      // AI-116 / AI-561: keep the brief apart from later unrelated turns and expose readiness.
      const { said, brief, briefStatus } = yield* readOpenQuestionBrief({
        threads,
        thread,
        open,
        item,
        requestItems: records.turnItems,
        runtimeRequests: records.runtimeRequests,
      });
      const shown = (m: QuestionMessage<(typeof said)[number]["runId"]>) => ({
        role: m.role,
        text: m.text,
        createdAt: DateTime.formatIso(DateTime.makeUnsafe(m.createdAt)),
        runId: m.runId,
      });
      return json({
        requestId: open.id,
        threadId,
        title: thread.title,
        responseMode: open.responseCapability.type,
        askedAt: DateTime.formatIso(open.createdAt),
        askedRunId: item.runId,
        briefStatus,
        questions: item.questions.map((q) => ({
          id: q.id,
          header: q.header,
          question: q.question,
          multiSelect: q.multiSelect === true,
          options: q.options.map(({ label, description, preview }) => ({
            label,
            description,
            preview,
          })),
        })),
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
      const threadId = ThreadId.make(params.threadId ?? "");
      const thread = yield* threads.getThreadShell(threadId);
      if (thread === null) return json({ error: "thread not found" }, 404);
      if (T4ReleaseAlert.isRmBlockedRequestId(input.requestId)) {
        const storeOpt = yield* Effect.serviceOption(T4Store.T4Store);
        const deliveryOpt = yield* Effect.serviceOption(T4Delivery.T4Delivery);
        if (Option.isNone(storeOpt) || Option.isNone(deliveryOpt)) {
          return json({ error: "that question is no longer open" }, 409);
        }
        const res = yield* T4ReleaseAlert.answerBlockedAlert({
          thread,
          requestId: input.requestId,
          ...(input.answer === undefined ? {} : { answer: input.answer }),
          ...(input.answers === undefined ? {} : { answers: input.answers }),
          ...(input.submissionId === undefined ? {} : { submissionId: input.submissionId }),
          ...(input.rmModel === undefined ? {} : { rmModel: input.rmModel }),
          store: storeOpt.value,
          delivery: deliveryOpt.value,
          threads,
          now: yield* Clock.currentTimeMillis,
        });
        if (res.status === 200) pendingByThread.clear();
        return json(res.body, res.status);
      }
      if (T4TimedWakeCards.isTimedWakeRequestId(input.requestId)) {
        const given = input.answer ?? Object.values(input.answers ?? {})[0] ?? "";
        const res = yield* T4TimedWakeCards.answerTimedWake({
          sql: yield* SqlClient.SqlClient,
          threads,
          scheduled: yield* ScheduledTasks.ScheduledTaskService,
          thread,
          requestId: input.requestId,
          answer: typeof given === "string" ? given : given.join("\n"),
          now: yield* Clock.currentTimeMillis,
        });
        return json(res.body, res.status);
      }
      const crypto = yield* SecureRandom.SecureRandom;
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
      const commandId = dashboardAnswerCommandId(
        request.id,
        input.submissionId,
        yield* crypto.uuidV4(),
      );
      const accepted = (extra: Record<string, unknown> = {}) => {
        pendingByThread.clear();
        return json({ ok: true, ...extra });
      };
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
      const respond = (id: CommandId) =>
        threads
          .dispatch({
            type: "runtime-request.respond",
            commandId: id,
            threadId,
            requestId: request.id,
            answers,
          })
          .pipe(Effect.result);
      // A retry of a submission that already landed replays its first result.
      if (request.status !== "pending") {
        if (input.submissionId !== undefined) {
          const replay = yield* respond(commandId);
          if (replay._tag === "Success" && replay.success.replayed === true) {
            return accepted({ replayed: true });
          }
        }
        return (yield* closed()) ?? json({ error: "that question is no longer open" }, 409);
      }
      // t4 fork (AI-561): hold affirmative approvals on message-mode cards until the brief (and UI media) is ready.
      if (
        request.status === "pending" &&
        request.responseCapability.type === "message" &&
        item?.type === "user_input_request" &&
        answerRequiresReadyBrief(questions, answers)
      ) {
        const { brief, briefStatus } = yield* readOpenQuestionBrief({
          threads,
          thread,
          open: request,
          item,
          requestItems: records.turnItems,
          runtimeRequests: records.runtimeRequests,
        });
        if (briefStatus !== "ready") {
          const error =
            briefStatus === "pending"
              ? "The agent is still writing this card's brief. Wait for it to finish before approving, or send changes or a note instead."
              : isUiCard(questions) && !hasUiMedia(brief?.text, questions)
                ? "This UI card's screenshots or videos haven't arrived yet. Wait for the agent to attach them before approving, or choose Changes needed."
                : "The agent's turn stopped before this card's brief finished. Wait for it to resume before approving, or choose Changes needed.";
          return json({ error, briefStatus }, 409);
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
        result = yield* respond(CommandId.make(`${commandId}:${yield* crypto.uuidV4()}`));
      }
      if (result._tag === "Success") {
        return accepted(result.success.replayed === true ? { replayed: true } : {});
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
      const world = yield* ledger.world({ location: "active", unsettledOnly: true });
      const stopped = stoppedThreads(world, ledger);
      // Also those that cannot resume yet: the dashboard sorts its own paced queue by it.
      const order = stopped.map((thread) => thread.id);
      const todo = limitedThreads(stopped, yield* Clock.currentTimeMillis);
      const listed = todo.map((thread) => ({
        threadId: thread.id,
        shortId: shortId(thread.id),
        title: thread.title,
      }));
      // AI-877: an upgraded dashboard books its own starts on `resume-pace` when it sees sharedPace.
      if (input.dryRun === true)
        return json({ started: false, threads: listed, order, sharedPace: true });
      if (todo.length === 0) return json({ started: false, threads: listed, order });
      // When the last resume should go out, for the dashboard's "resuming".
      const finishesAt = DateTime.formatIso(
        DateTime.makeUnsafe(resumesDoneAt(todo, yield* Clock.currentTimeMillis)),
      );
      if (!claimResumeRun()) return json({ started: false, running: true, threads: listed, order });
      yield* Effect.forkDetach(
        resumeOnPace(todo).pipe(
          Effect.ignoreCause({ log: true }),
          Effect.ensuring(Effect.sync(releaseResumeRun)),
        ),
      );
      return json({ started: true, threads: listed, order, finishesAt });
    }),
  ),

  // AI-877: the dashboard books its own starts here, and tells how much of each login's week is used.
  route("POST", "/api/t4/resume-pace", AuthOrchestrationOperateScope, () =>
    Effect.gen(function* () {
      const http = yield* HttpServerRequest.HttpServerRequest;
      const decoded = Option.flatMap(yield* Effect.option(http.json), decodeResumePaceBody);
      if (Option.isNone(decoded)) return json({ error: "invalid resume-pace request" }, 400);
      const input = decoded.value;
      if ("weekly" in input) {
        setWeeklyUse(input.provider, input.weekly, yield* Clock.currentTimeMillis);
        return json({ ok: true });
      }
      const pace = resumePace();
      const startedMs = yield* Clock.currentTimeMillis;
      for (const provider of new Set(input.items.map((item) => item.provider))) {
        for (const start of singleLoginStarts(provider, startedMs, pace)) {
          const thread = yield* readShell(ThreadId.make(start.threadId));
          if (thread?.providerInstanceId !== provider || !stoppedByLimit(thread)) continue;
          const stoppedMs =
            thread.latestRunCompletedAt == null
              ? 0
              : DateTime.toEpochMillis(thread.latestRunCompletedAt);
          if (stoppedMs >= start.at) loginRefused(provider, stoppedMs, pace);
        }
      }
      const logins = loginReader();
      const requests = input.items.map(({ threadId, provider, model, resetAt }): StartRequest => ({
        threadId,
        instanceId: provider,
        model,
        resetAt,
      }));
      const granted: string[] = [];
      let retryAt = Infinity;
      for (const asked of requests) {
        const now = yield* Clock.currentTimeMillis;
        const found = findStart(asked, now, { by: "dashboard", pace, logins });
        if (found.login === undefined || (input.probe && granted.length > 0)) {
          retryAt = Math.min(retryAt, found.login === undefined ? found.retryAt : now);
          continue;
        }
        const shell =
          asked.instanceId === CODEX_INSTANCE_ID
            ? yield* readShell(ThreadId.make(asked.threadId))
            : null;
        const start = takeStart(yield* withLastLogin(asked, shell), now, {
          by: "dashboard",
          pace,
          logins,
        });
        if (start.login === undefined) retryAt = Math.min(retryAt, start.retryAt);
        else granted.push(asked.threadId);
      }
      const nowMs = yield* Clock.currentTimeMillis;
      return json({
        granted,
        retryAfterMs:
          granted.length === requests.length
            ? null
            : // No login is signed in, so there is no slot or reset to wait for.
              Number.isFinite(retryAt)
              ? Math.max(1, retryAt - nowMs)
              : pace.gapMs,
        batch: startsPerGap(requests, nowMs, pace, logins),
        gapMs: pace.gapMs,
      });
    }),
  ),
);
