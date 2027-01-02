// oxlint-disable effecttsgo/node-builtin-import -- atomic file/snapshot/secret/merge I/O and devbox CLI driver.
// oxlint-disable effecttsgo/global-timers -- bounded polling backoff during EC2 /health wake.
/**
 * t4 fork (AI-770, AI-771): Ephemeral per-session EC2 Session Box manager (lifecycle,
 * opt-in policy, credential/shared-home sync, preview port leases, and remote I/O).
 */
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodeHttp from "node:http";
import * as NodeHttps from "node:https";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeTimersPromises from "node:timers/promises";

import * as Cause from "effect/Cause";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import {
  CommandId,
  ORCHESTRATION_V2_WORKSPACE_PREPARATION_FAILURE_CODE,
  type OrchestrationV2ThreadShell,
  type RunId,
} from "@t3tools/contracts";
import type * as PtyAdapter from "@t3tools/shared/PtyAdapter";
import * as ServerConfig from "../../config.ts";
import * as LaunchProcess from "../launchProcess.ts";
import { OutsideEffectLane } from "../outsideEffectLane.ts";
import { RESTART_QUESTION_NOTE } from "../questionsAsMessages.ts";
import { hasBlockingRuntimeRequest, isRunning, isSettled, isSnoozed } from "../T4Threads.ts";

import {
  agentAntigravityProbe,
  agentBootstrap,
  agentFsList,
  agentFsRead,
  agentFsRm,
  agentFsStat,
  agentFsWrite,
  agentFsWriteFile,
  agentHealth,
  agentMediaCollect,
  agentSnapshotExport,
  agentSyncSecrets,
  isBoxNotBootstrappedError,
  isTransientRelayConnectError,
  runRemoteCommand,
  spawnRemoteEffectHandle,
  spawnRemoteNodeChildProcess,
  spawnRemotePtyProcess,
  type RemoteAntigravityProbePath,
  type RemoteAntigravityProbeResultItem,
  type RemoteCommandRunResult,
  type RemoteFsListEntry,
  type RemoteFsReadResult,
  type RemoteFsStatResponse,
  type RemoteHealthResponse,
  type RemoteProcSpawnRequest,
  type RemoteSecretsSyncRequest,
  type RemoteStdioRetryOptions,
  type SessionBoxTarget,
  RemoteSessionTransportError,
} from "./RemoteProcessTransport.ts";
import { findArtifactLinks } from "./sessionBoxArtifactLinks.ts";
import {
  isExcludedArtifactDir,
  isUnsafeArtifactSegment,
  normalizeSafeArtifactRelPath,
} from "./sessionBoxArtifactRules.ts";
import { sendChangedFolders, type SessionBoxFolderBundle } from "./sessionBoxDefaultsSync.ts";
import {
  failedAnswer,
  type BoxFileRoute,
  type BoxFilesAnswer,
  type SessionBoxFilesOptions,
} from "./sessionBoxFiles.ts";
import { exportLocalWorktreeSnapshot } from "./LocalSnapshotExportThread.ts";
import { SessionBoxFilesThread, type BoxFilesPort } from "./SessionBoxFilesThread.ts";
import type { SessionBoxConversation } from "./sessionBoxConversations.ts";
import { copyForRequest, inFileTurn, writeFileAtomically } from "./sessionBoxFileWrites.ts";
import {
  ARTIFACTS_FOLDER,
  isExcludedPrivateDirSegment,
  isUnsafePrivateSegment,
  normalizeSafePrivateRelPath,
  PRIVATE_FOLDER,
} from "./sessionBoxHomeFiles.ts";
import {
  packFiles,
  removeHomeFileList,
  sentBytesOf,
  type FindHomeFiles,
  type FoundHomeFiles,
} from "./sessionBoxHomeFileList.ts";
import {
  artifactsToUnpack,
  collectSafeFiles,
  listTree,
  pullHomeFolders,
  pullLinkedArtifacts,
  restoreArtifactFiles,
  restorePrivateFiles,
  type BootstrapDisk,
  type HomeFileEntry,
  type NotedNames,
  type PulledFolder,
} from "./sessionBoxHomeFolders.ts";
import { normalizeSafeRelPath, SECRET_NAME_RE } from "./sessionBoxPaths.ts";
import {
  ensureSessionBoxKeyPair,
  isProjectOptedIn,
  loadSessionBoxConfig,
  parseDevPortRange,
  publicKeyPathFor,
  type DevPortRange,
  type SessionBoxConfig,
  type SessionBoxKeyPair,
  type SessionBoxPricingMode,
} from "./sessionBoxConfig.ts";
import {
  findLostPreviewRoutes,
  previewPortCapacity,
  type PreviewRoute,
} from "./sessionBoxPreviewPorts.ts";
import {
  DEFAULT_LOCAL_SNAPSHOT_MAX_BYTES,
  isT4LocalSnapshotError,
  isT4LocalSnapshotTooLargeError,
  type LocalSnapshotOffender,
  type T4LocalSnapshotError,
  type T4LocalSnapshotTooLargeError,
} from "./T4LocalSnapshotExport.ts";
import * as T4SessionBoxStore from "./T4SessionBoxStore.ts";
import type { SessionBoxState, T4PreviewPortRow, T4SessionBoxRow } from "./T4SessionBoxStore.ts";

export class T4SessionBoxError extends Schema.TaggedError<T4SessionBoxError>()(
  "T4SessionBoxError",
  {
    operation: Schema.String,
    boxId: Schema.optional(Schema.String),
    threadId: Schema.optional(Schema.String),
    reason: Schema.String,
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    const scope = this.boxId ?? this.threadId ?? "session-box";
    return `Session box ${this.operation} failed (${scope}): ${this.reason}`;
  }
}

export interface AwsLaunchInput {
  readonly boxId: string;
  readonly threadId: string;
  readonly repo: string;
  readonly client: string;
  readonly projectId: string;
  readonly worktreePath: string;
  readonly branch: string | null;
  readonly pricingMode: SessionBoxPricingMode;
  readonly instanceType: string | null;
  readonly relayIp: string | null;
  readonly publicKeyB64: string;
  readonly ed25519PubFile?: string;
}

export interface AwsInstanceInfo {
  readonly instanceId: string;
  readonly privateIp: string | null;
  readonly az?: string | null;
  readonly instanceType?: string | null;
  readonly directEndpoint?: string | null;
}

export interface AwsDescribeResult {
  readonly state: string;
  readonly privateIp?: string | null;
  readonly lifecycle?: string | null;
  readonly spotRequestId?: string | null;
  readonly spotInterrupted?: boolean;
}

export function isAwsSpotInstance(
  described:
    | {
        readonly lifecycle?: string | null;
        readonly spotRequestId?: string | null;
        readonly spotInterrupted?: boolean;
      }
    | null
    | undefined,
): boolean {
  if (!described) return false;
  const spotRequestId = described.spotRequestId?.trim();
  return (
    described.lifecycle?.trim().toLowerCase() === "spot" ||
    Boolean(spotRequestId) ||
    described.spotInterrupted === true
  );
}

const EMERGENCY_FLUSH_INCOMPLETE_RE =
  /\bemergencyFlush(?:Incomplete|TimedOut)\b["']?\s*[:=]\s*true\b/;

export function isEmergencyFlushIncompleteDetail(detail: string | null | undefined): boolean {
  if (!detail) return false;
  const trimmed = detail.trim();
  if (trimmed.length === 0) return false;
  try {
    const parsed: unknown = JSON.parse(trimmed);
    if (typeof parsed === "object" && parsed !== null && !Array.isArray(parsed)) {
      const record = parsed as Record<string, unknown>;
      return record.emergencyFlushIncomplete === true || record.emergencyFlushTimedOut === true;
    }
    return false;
  } catch {
    return EMERGENCY_FLUSH_INCOMPLETE_RE.test(trimmed);
  }
}

export interface SessionBoxAwsDriver {
  readonly launch: (input: AwsLaunchInput) => Promise<AwsInstanceInfo>;
  readonly start: (input: {
    readonly boxId: string;
    readonly instanceId: string;
  }) => Promise<AwsInstanceInfo>;
  readonly stop: (input: { readonly boxId: string; readonly instanceId: string }) => Promise<void>;
  /** Restarts a running machine in place: same disk, same address (AI-960). Without it none is. */
  readonly restart?: (input: {
    readonly boxId: string;
    readonly instanceId: string;
  }) => Promise<void>;
  readonly terminate: (input: {
    readonly boxId: string;
    readonly instanceId: string;
  }) => Promise<void>;
  readonly describe: (input: {
    readonly boxId: string;
    readonly instanceId: string;
  }) => Promise<AwsDescribeResult>;
  /** All of the client's boxes in one AWS call, by instance id. Without it they are asked one by one. */
  readonly describeAll?: () => Promise<ReadonlyMap<string, AwsDescribeResult>>;
  readonly gc?: (input: {
    readonly knownInstanceIds: ReadonlyArray<string>;
    readonly ttlHours?: number;
  }) => Promise<{ readonly cleaned: number }>;
}

export interface PreviewProxyDriver {
  readonly register: (input: {
    readonly previewProxyUrl: string;
    readonly boxId: string;
    readonly privateIp: string;
    readonly ports: ReadonlyArray<number>;
  }) => Promise<void>;
  readonly unregister: (input: {
    readonly previewProxyUrl: string;
    readonly boxId: string;
  }) => Promise<void>;
  readonly listRoutes: (input: {
    readonly previewProxyUrl: string;
  }) => Promise<ReadonlyArray<PreviewRoute>>;
}

/**
 * t4 fork (AI-915): a folder that is on a box though it is not the session's own, for one call. Only
 * git on that box knows of it, and the same path on this machine is another folder.
 */
export const FolderOnSessionBox = Context.Reference<{
  readonly folder: string;
  readonly boxId: string;
} | null>("t4/remote/FolderOnSessionBox", { defaultValue: () => null });

/** Whether `targetPath` is in the folder that `FolderOnSessionBox` names. */
export const isInFolderOnSessionBox = (targetPath: string) =>
  Effect.map(
    Effect.service(FolderOnSessionBox),
    (held) =>
      held !== null && (targetPath === held.folder || targetPath.startsWith(`${held.folder}/`)),
  );

export interface ReadySessionBox {
  readonly box: T4SessionBoxRow;
  readonly target: SessionBoxTarget;
}

export interface ReapOptions {
  readonly nowMs?: number;
  readonly isThreadActive?: (threadId: string) => Effect.Effect<boolean>;
}

export interface ReapResult {
  readonly ok: true;
  readonly stopped: ReadonlyArray<string>;
  readonly hibernated: ReadonlyArray<string>;
  readonly terminated: ReadonlyArray<string>;
  readonly prunedSnapshots: number;
  readonly skipped: ReadonlyArray<{ readonly boxId: string; readonly reason: string }>;
}

export interface CodexAuthSyncInput {
  readonly accountKey: string;
  readonly authJson: string;
  readonly lastRefresh?: string | null | undefined;
  readonly boxId?: string | null | undefined;
}

export interface CodexAuthSyncResult {
  readonly ok: true;
  readonly accepted: boolean;
  readonly broadcastCount: number;
}

export interface SharedHomeSyncInput {
  readonly boxId: string;
  readonly relPath: string;
  readonly baseSha256?: string | null | undefined;
  readonly contentB64?: string | null | undefined;
  readonly deleted?: boolean | undefined;
}

export interface SharedHomeSyncResult {
  readonly ok: true;
  readonly merged: boolean;
  readonly sha256: string | null;
  readonly broadcastCount: number;
}

export interface PreviewPortLeaseInput {
  readonly boxId: string;
  readonly threadId: string;
  readonly preferredLo?: number | null | undefined;
}

export interface PreviewPortLeaseResult {
  readonly ok: true;
  readonly lo: number;
  readonly hi: number;
  readonly range: string;
}

export interface BoxEventInput {
  readonly boxId: string;
  readonly event: "spot_reclaim" | "heartbeat" | "idle_poweroff";
  readonly detail?: string | null | undefined;
}

export type DevboxJobAction =
  | "start"
  | "status"
  | "heartbeat"
  | "started"
  | "list"
  | "log"
  | "finish"
  | "cancel";

export interface DevboxJobInput {
  readonly boxId: string;
  readonly action: DevboxJobAction;
  readonly jobId?: string | undefined;
  readonly sshPublicKey?: string | undefined;
  readonly cpus?: number | undefined;
  readonly diskGb?: number | undefined;
  readonly maxHours?: number | undefined;
  readonly cmd?: ReadonlyArray<string> | undefined;
  readonly cwd?: string | undefined;
  readonly exitCode?: number | undefined;
  readonly fetched?: string | undefined;
  readonly offset?: number | undefined;
  readonly maxBytes?: number | undefined;
}

export interface DevboxJobDriverInput {
  readonly action: DevboxJobAction;
  readonly payload: Readonly<Record<string, unknown>>;
  readonly timeoutMs: number;
}

export interface DevboxJobDriverResult {
  readonly ok: boolean;
  readonly status?: number;
  readonly [key: string]: unknown;
}

export type SessionBoxDevboxJobDriver = (
  input: DevboxJobDriverInput,
) => Promise<DevboxJobDriverResult>;

export interface DevboxJobHttpResult {
  readonly status: number;
  readonly body: Readonly<Record<string, unknown>>;
}

export type DevboxJobFetchResult =
  | {
      readonly ok: true;
      readonly format: "zstd" | "gzip";
      readonly size: number;
      readonly stream: Stream.Stream<Uint8Array, T4SessionBoxError>;
    }
  | {
      readonly ok: false;
      readonly status: 400 | 403 | 404 | 500;
      readonly error: string;
    };

export interface PendingSpotReclaimResume {
  readonly at: string;
  readonly threadIds: ReadonlyArray<string>;
}

export interface BoxInfraRecoveryRecord {
  readonly windowStartedAt: string;
  readonly attempts: number;
  readonly lastRunId: string | null;
  readonly lastAttemptAt: string;
}

export type BoxInfraRecoveryMap = Readonly<Record<string, BoxInfraRecoveryRecord>>;

export interface StagedNativeAttachmentRecord {
  readonly localPath: string;
  readonly remotePath: string;
}

export type ControlPlaneArtifactKind = "upload_or_plaud" | "general";

export interface ValidatedControlPlaneArtifact {
  readonly relPath: string;
  readonly localPath: string;
  readonly remotePath: string;
  readonly kind: ControlPlaneArtifactKind;
  readonly size: number;
  readonly mtimeMs: number;
}

export interface StagedArtifactFailure {
  readonly path: string;
  readonly reason: string;
  readonly kind: ControlPlaneArtifactKind;
}

export interface StageReferencedArtifactsResult {
  readonly staged: ReadonlyArray<string>;
  readonly skipped: ReadonlyArray<string>;
  readonly failed: ReadonlyArray<StagedArtifactFailure>;
  readonly diverged: ReadonlyArray<string>;
}

export interface StageSecretFileFailure {
  readonly fileName: string;
  readonly reason: string;
}

export interface StageSecretFilesResult {
  readonly isSessionBox: boolean;
  readonly staged: ReadonlyMap<string, string>;
  readonly missing: ReadonlyArray<string>;
  readonly failed: ReadonlyArray<StageSecretFileFailure>;
}

export interface StageTempToolFileResult {
  readonly isSessionBox: boolean;
  readonly remotePath: string | null;
}

export interface SessionBoxProviderMetadata {
  readonly provider?: string | null;
  readonly nativeSessionId?: string | null;
  readonly claudeProjectSlug?: string | null;
  readonly antigravityProfileDir?: string | null;
  readonly repoName?: string | null;
  readonly pendingSnapshotHydration?: boolean;
  readonly pendingSpotReclaimResume?: PendingSpotReclaimResume | null;
  readonly boxInfraRecovery?: BoxInfraRecoveryMap | null;
  /** When T3 last restarted the machine because the agent on it had stopped answering (AI-960). */
  readonly agentRestartedAt?: string;
  readonly needsOnDemandMigration?: boolean;
  readonly preserveLocalArtifactsOnNextWake?: boolean;
  /**
   * Every ~/private and ~/artifacts file on the box was seen on mserv, so its disk may go. Takes the
   * place of `privateCopyVerified` (AI-818), which said so for ~/private alone and no longer counts.
   */
  readonly homeFoldersCopied?: boolean;
  /**
   * The list of those files is saved too (AI-944). Without it the next disk would not get them all
   * back, so a disk goes only with both marks. `homeFoldersCopied` alone says how a wake treats it.
   */
  readonly homeFilesListed?: boolean;
  /** Large ~/artifacts files were still on their way to this disk; the next wake sends the rest. */
  readonly artifactsRestorePending?: boolean;
  readonly stagedArtifactPaths?: ReadonlyArray<string>;
  readonly stagedNativeAttachments?: ReadonlyArray<StagedNativeAttachmentRecord>;
  readonly stagedRequestSecretFiles?: ReadonlyArray<string>;
}

export type SpotReclaimResumeThreadShell = Pick<
  OrchestrationV2ThreadShell,
  | "id"
  | "status"
  | "activeRunId"
  | "deletedAt"
  | "archivedAt"
  | "latestRunRequestedAt"
  | "latestRunStartedAt"
  | "latestRunCompletedAt"
  | "latestRunStopRequested"
  | "updatedAt"
>;

export interface SweepSpotReclaimResumesOptions<
  TThread extends SpotReclaimResumeThreadShell = OrchestrationV2ThreadShell,
> {
  readonly nowMs?: number;
  readonly getThreadShell: (threadId: string) => Effect.Effect<TThread | null, T4SessionBoxError>;
  readonly deliver: (input: {
    readonly target: TThread;
    readonly text: string;
    readonly force: true;
    readonly createdBy: "system";
    readonly creationSource: "server";
  }) => Effect.Effect<void, T4SessionBoxError>;
}

export interface SweepSpotReclaimResumesResult {
  readonly ok: true;
  readonly resumed: ReadonlyArray<string>;
  readonly cleared: ReadonlyArray<string>;
  readonly pruned: ReadonlyArray<string>;
  readonly pending: ReadonlyArray<string>;
}

export type SessionBoxInfraFailureThreadShell = Pick<
  OrchestrationV2ThreadShell,
  | "id"
  | "projectId"
  | "status"
  | "activeRunId"
  | "latestRunId"
  | "latestRunRequestedAt"
  | "deletedAt"
  | "archivedAt"
  | "settledOverride"
  | "settledAt"
  | "snoozedUntil"
  | "latestRunCompletedAt"
  | "latestRunStopRequested"
  | "lastError"
  | "lastErrorClass"
  | "updatedAt"
> & {
  readonly pendingRuntimeRequest?: OrchestrationV2ThreadShell["pendingRuntimeRequest"];
  readonly worktreePath?: OrchestrationV2ThreadShell["worktreePath"];
};

export interface SessionBoxInfraFailureInfo {
  readonly message: string | null;
  readonly code?: string | null;
}

export interface SweepSessionBoxInfraFailuresOptions<
  TThread extends SessionBoxInfraFailureThreadShell = OrchestrationV2ThreadShell,
> {
  readonly nowMs?: number;
  /** Which of these threads failed, in one read. Only those are read in full. */
  readonly findFailedThreads: (
    threadIds: ReadonlyArray<string>,
  ) => Effect.Effect<ReadonlyArray<string>, T4SessionBoxError>;
  readonly getThreadShell: (threadId: string) => Effect.Effect<TThread | null, T4SessionBoxError>;
  readonly getLatestFailureMessage?: (
    thread: TThread,
  ) => Effect.Effect<string | null, T4SessionBoxError>;
  readonly getLatestFailureInfo?: (
    thread: TThread,
  ) => Effect.Effect<SessionBoxInfraFailureInfo | null, T4SessionBoxError>;
  readonly retryPreparation?: (input: {
    readonly commandId: CommandId;
    readonly threadId: TThread["id"];
    readonly runId: RunId;
  }) => Effect.Effect<void, T4SessionBoxError>;
  readonly deliver: (input: {
    readonly target: TThread;
    readonly text: string;
    readonly deliveryKey: string;
    readonly force: true;
    readonly patient: true;
    readonly createdBy: "system";
    readonly creationSource: "server";
  }) => Effect.Effect<void, T4SessionBoxError>;
}

export interface SweepSessionBoxInfraFailuresResult {
  readonly ok: true;
  readonly recovered: ReadonlyArray<string>;
  readonly skipped: ReadonlyArray<{ readonly threadId: string; readonly reason: string }>;
  readonly failed: ReadonlyArray<{ readonly threadId: string; readonly reason: string }>;
}

export interface MigrateLocalThreadInput {
  readonly threadId: string;
  readonly projectId: string;
  readonly project: {
    readonly id: string;
    readonly title: string;
    readonly workspaceRoot: string;
  };
  readonly worktreePath: string;
  readonly branch: string | null;
  readonly repoName?: string | null;
  readonly attachedThreadIds?: ReadonlyArray<string>;
  /** AI-823: ref prefixes of the checkpoints these threads made, without a trailing slash. */
  readonly checkpointRefPrefixes?: ReadonlyArray<string>;
  readonly provider?: string | null;
  readonly nativeSessionId?: string | null;
  readonly nativeSessionIds?: ReadonlyArray<string>;
  readonly claudeProjectSlug?: string | null;
  readonly antigravityProfileDir?: string | null;
  readonly wake?: boolean;
  readonly retireLocalWorktree?: boolean;
  readonly maxBytes?: number;
  readonly isThreadActive?: (threadId: string) => Effect.Effect<boolean>;
  readonly detachLocalSessions?: () => Effect.Effect<void, T4SessionBoxError>;
}

export type MigrateLocalThreadResult =
  | {
      readonly ok: true;
      readonly alreadyMigrated: boolean;
      readonly box: T4SessionBoxRow;
      readonly snapshotBytes: number;
      readonly snapshotSha256: string | null;
      readonly localWorktreeRemoved: boolean;
    }
  | {
      readonly ok: false;
      readonly reason:
        | "disabled"
        | "not_opted_in"
        | "invalid_worktree"
        | "main_repo_checkout"
        | "thread_active"
        | "snapshot_too_large";
      readonly detail?: string;
      readonly totalBytes?: number;
      readonly maxBytes?: number;
      readonly archiveBytes?: number;
      readonly encodedBytes?: number;
      readonly maxEncodedBytes?: number;
      readonly offenders?: ReadonlyArray<LocalSnapshotOffender>;
    };

export interface T4SessionBoxManagerOptions {
  readonly config?: () => SessionBoxConfig;
  readonly env?: NodeJS.ProcessEnv;
  readonly awsDriver?: SessionBoxAwsDriver;
  readonly devboxJobDriver?: SessionBoxDevboxJobDriver;
  readonly previewProxyDriver?: PreviewProxyDriver;
  readonly homeDir?: string;
  readonly clientDir?: string;
  readonly secretsDir?: string;
  readonly remoteSecretsDir?: string;
  readonly healthPollIntervalMs?: number;
  readonly healthTimeoutMs?: number;
  readonly runningHealthRecheckMs?: number;
  /** How long a running box may take to answer `/health` or a secrets sync. */
  readonly answerTimeoutMs?: number;
  readonly slotWaitTimeoutMs?: number;
  readonly slotPollIntervalMs?: number;
  readonly stopConcurrency?: number;
  readonly maxArtifactsBundleBytes?: number;
  readonly maxPrivateBundleBytes?: number;
  readonly maxArtifactsRestoreBytes?: number;
  readonly maxBootstrapBodyBytes?: number;
  /** How long a copy of ~/private and ~/artifacts to mserv may go without one finished request. */
  readonly homePullTimeoutMs?: number;
  /** First wait after a failed stopped-box pull; doubles up to an hour. */
  readonly homePullBackoffMs?: number;
  /** For the thread that takes files from boxes. */
  readonly boxFiles?: Omit<SessionBoxFilesOptions, "homeDir" | "listDir">;
  readonly isThreadActive?: (threadId: string) => Effect.Effect<boolean>;
}

const BROADCAST_CONCURRENCY = 20;
const DEFAULTS_SYNC_CONCURRENCY = 4;
const DEFAULTS_SYNC_RETRY_MS = 5 * 60_000;
const PREVIEW_PORTS_CONCURRENCY = 8;
const PREVIEW_PORTS_TELL_TIMEOUT_MS = 15_000;
const MERGEABLE_SHARED_HOME_PATHS: ReadonlySet<string> = new Set([
  ".config/t4/design-preferences.md",
  ".config/t4/access-notes.md",
]);
const SAFE_ACCOUNT_KEY_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,79}$/;
const RESERVATION_LOCK_WAIT_MS = 10_000;
export const SPOT_RECLAIM_SNAPSHOT_TIMEOUT_MS = 65_000;
const DEFAULT_RUNNING_HEALTH_RECHECK_MS = 20_000;
const SPOT_RECLAIM_RESUME_TTL_MS = 10 * 60_000;
const SPOT_RECLAIM_COMPLETE_SLACK_MS = 5_000;
const SPOT_RECLAIM_FAILURE_LOOKBACK_MS = 60_000;
const SPOT_RECLAIM_NEWER_TURN_SLACK_MS = 5_000;
const SECRET_SYNC_RECONCILE_THRESHOLD = 2;
const BOX_INFRA_RECOVERY_WINDOW_MS = 30 * 60_000;
const BOX_INFRA_RECOVERY_MAX_ATTEMPTS = 3;
const BOX_INFRA_RECOVERY_BACKOFF_MS = [15_000, 45_000, 120_000] as const;
const BOX_INFRA_RECOVERY_MAX_FAILURE_AGE_MS = 24 * 60 * 60_000;
const MAX_BOX_INFRA_RECOVERY_ENTRIES = 64;
const MAX_SETUP_INFRA_RECOVERY_ENTRIES = 512;
const MAX_LOGGED_INFRA_CAP_RUN_IDS = 512;
// AI-960: a machine is restarted when the agent on it was silent this long, over this many tries.
const SILENT_RESTART_MS = 5 * 60_000;
const SILENT_RESTART_TRIES = 5;
const SILENT_RESTART_AGAIN_MS = 60 * 60_000;
/** The agent on a busy machine can need longer than a usual look waits, so the last one waits longer. */
const LAST_ASK_TIMES_LONGER = 8;
/** How long an answer from another box shows that the link to the boxes works. */
const LINK_PROOF_MS = 60_000;
const DEVBOX_JOB_ACTIONS: ReadonlySet<string> = new Set<DevboxJobAction>([
  "start",
  "status",
  "heartbeat",
  "started",
  "list",
  "log",
  "finish",
  "cancel",
]);
const DEVBOX_JOB_ID_RE = /^[0-9a-f]{12}$/;
const DEVBOX_SSH_ED25519_PUBKEY_RE = /^ssh-ed25519 [A-Za-z0-9+/=]{40,128}(?: [^\r\n\0]{1,120})?$/;
const DEVBOX_JOB_START_TIMEOUT_MS = 180_000;
const DEVBOX_JOB_DEFAULT_TIMEOUT_MS = 30_000;
const DEVBOX_JOB_MAX_OUTPUT_BYTES = 16 * 1024 * 1024;
const DEVBOX_JOB_FETCH_CHUNK_BYTES = 64 * 1024;
const DEVBOX_JOB_MAX_LOG_BYTES = 4_194_304;
const DEVBOX_JOB_MAX_CMD_ARGS = 64;
const SPOT_RECLAIM_RESUME_NOTE =
  "(Thread tools: AWS Spot reclaimed the previous Session Box mid-turn, so your session is resuming " +
  "on an on-demand EC2 Session Box. Check `git status` and `git diff`, rebuild `.venv` or " +
  "`node_modules` if needed, re-run any command that was cut off, and carry on from where you left " +
  `off. ${RESTART_QUESTION_NOTE})`;
const DEVBOX_EXEC_TIMEOUT_MS = 360_000;
const MAX_BUNDLE_BYTES = 50 * 1024 * 1024;
const DEFAULT_MAX_PRIVATE_BUNDLE_BYTES = 25 * 1024 * 1024;
const MAX_BOOTSTRAP_BODY_BYTES = 512 * 1024 * 1024;
const BOOTSTRAP_BODY_RESERVE_BYTES = 16 * 1024 * 1024;
const DEFAULT_HOME_PULL_NO_PROGRESS_MS = 30_000;
// The reasons stored and logged for a failed copy (`private_pull_failed`, `private_sync_unverified`,
// `spot_reclaim_private_unsynced`, ...) date from AI-818 and now stand for ~/private and ~/artifacts.
const HOME_PULL_MAX_MS = 5 * 60_000;
const SPOT_RECLAIM_HOME_PULL_MAX_MS = 60_000;
const FORCED_HOME_PULL_MAX_MS = 10_000;
// A disk that hangs must not hold up a stop or a start.
const HOME_FILE_LIST_MAX_MS = 30_000;
const NOT_CHECKED = { copied: false, listed: false };
const DEFAULT_HOME_PULL_BACKOFF_MS = 10 * 60_000;
const MAX_HOME_PULL_BACKOFF_MS = 60 * 60_000;
const STOPPED_HOME_PULL_CONCURRENCY = 4;
const STOPPED_BOX_LOOKUP_INTERVAL_MS = 15 * 60_000;
// AWS can still say "running" for some seconds after a stop, so a box is no ghost this soon.
const JUST_STOPPED_MS = 2 * 60_000;
// AI-844: each stop copies the box's files to this machine. The sweep and the queue share these.
const STOP_CONCURRENCY = 8;
// While sessions wait for a place, a box may stop after this long without work.
const QUEUE_STOP_IDLE_MS = 3 * 60_000;
const QUEUE_STOP_RETRY_MS = 60_000;
// AWS can refuse another machine below `maxRunning`. Then this many more are tried each minute.
const AWS_FULL_RETRY_MS = 60_000;
const AWS_FULL_RETRY_BOXES = 5;
const AWS_FULL_RE =
  /VcpuLimitExceeded|vCPU limit|MaxSpotInstanceCountExceeded|Max spot instance count|InstanceLimitExceeded/i;
const LINKED_ARTIFACTS_PULL_MAX_MS = 5 * 60_000;
const DEFAULT_MAX_ARTIFACTS_RESTORE_BYTES = 1024 ** 3;
// The box saves its whole list of sent files after each one: about 3 ms at 5,000 files, 14 at 20,000.
const MAX_ARTIFACTS_RESTORE_FILES = 5_000;
// Each try packs and throws away an archive of up to the whole budget while a thread waits.
const ARTIFACTS_BUNDLE_SPLIT_TRIES = 6;
const PRIVATE_RESTORE_WAIT_MS = 45_000;
const MAX_PERSISTED_STAGED_ARTIFACTS = 200;
const MAX_PERSISTED_STAGED_NATIVE_ATTACHMENTS = 200;
const MAX_PERSISTED_STAGED_REQUEST_SECRETS = 200;
const REQUEST_SECRET_FILE_RE = /^[0-9a-f]{32}$/;
const DEFAULT_REMOTE_SECRETS_DIR = "/run/t4-secrets";
const PLAIN_WORKTREE_SETUP =
  "if [ -x /defaults/bin/t4-setup-worktree ]; then /defaults/bin/t4-setup-worktree; fi";
const REQUEST_SECRETS_SUBDIR = "request-secrets";
const MAX_IN_MEMORY_STAGED_UPLOAD_CACHE = 2_000;
const ARTIFACT_DIVERGENCE_MTIME_TOLERANCE_MS = 1_000;
const PTY_ACTIVITY_TOUCH_THROTTLE_MS = 15_000;
const PTY_CLOSE_GRACE_TIMEOUT_MS = 1_500;
const PTY_CLOSE_KILL_TIMEOUT_MS = 1_000;
const VERIFIED_BOOTSTRAP_FAST_PATH_TTL_MS = 15_000;
const HEALTH_REBOOT_UPTIME_REGRESSION_MS = 10_000;
const FAST_PATH_HEALTH_TIMEOUT_MS = 4_000;
// AI-839: the same rule as `working()` in t4's defaults/bin/devbox and `parseJobContainers` in its
// session-agent/host-probes.ts. Docker has its own, shorter limit so that the load still arrives when
// it hangs. Compose puts its project label on the images it builds, so a `docker run` job carries that
// too: only `oneoff=False` marks a stack's own service.
const BOX_WORK_COMMAND = `timeout 5 docker ps --format '{{.Names}}|{{.Label "com.docker.compose.oneoff"}}' 2>/dev/null; echo "--- $?"; cat /proc/loadavg`;
const BOX_WORK_TIMEOUT_MS = 10_000;
const BOX_BUSY_LOAD = 0.6;
const BOX_KEPT_LOG_INTERVAL_MS = 60 * 60_000;

const isRemoteSessionTransportError = Schema.is(RemoteSessionTransportError);

/** AI-839: why an idle box must stay on, from its answer to `BOX_WORK_COMMAND`; null when it may stop. */
function sessionBoxWorkReason(answer: string) {
  const end = /^--- (\d+)\n\S+ (\d+\.\d+) /m.exec(answer);
  if (end === null) return "work_unknown" as const;
  const [, dockerExit, load] = end;
  const jobs = answer
    .slice(0, end.index)
    .split("\n")
    .flatMap((line) => {
      const [name, oneoff] = line.split("|");
      return name && oneoff !== "False" ? [name] : [];
    });
  if (jobs.length > 0) return `job_running:${jobs.slice(0, 3).join(",")}` as const;
  if (Number(load) >= BOX_BUSY_LOAD) return `busy:${load}` as const;
  // 124: Docker did not answer in time, so its jobs are not known.
  return dockerExit === "124" ? ("work_unknown" as const) : null;
}

interface VerifiedBootstrapRecord {
  readonly instanceId: string;
  readonly bootId: string | null;
  readonly codexLoginEqualAt: string | null;
  readonly privateSync: boolean;
  readonly uptimeMs: number;
  readonly verifiedAtMs: number;
  readonly generation: number;
}

type RunningRecoveryHint =
  | { readonly kind: "rebootstrap"; readonly observedGeneration: number }
  | { readonly kind: "health_failed"; readonly observedGeneration: number };

/** One caller of a shared wake. Without `waitUntilFree` it gives up after `slotWaitTimeoutMs` in the queue. */
interface WakeCaller {
  readonly waitUntilFree: boolean;
  readonly sinceMs: number;
  readonly gaveUp: Deferred.Deferred<never, T4SessionBoxError>;
}

interface InFlightWake {
  readonly deferred: Deferred.Deferred<ReadySessionBox, T4SessionBoxError>;
  readonly callers: Set<WakeCaller>;
  readonly statusListeners: Set<(status: string) => Effect.Effect<void>>;
  touchesActivity: boolean;
  touchedActivity: boolean;
  activityGuardHeld: boolean;
  released: boolean;
  runningRecovery: RunningRecoveryHint | null;
  onlyIfRunning: boolean;
}

/** A box in the queue for one of the `maxRunning` places (AI-844). */
interface SlotWaiter {
  readonly boxId: string;
  readonly entry: InFlightWake;
  readonly sinceMs: number;
  readonly place: Deferred.Deferred<void, T4SessionBoxError>;
}

function isHealthUnbootstrapped(
  health: RemoteHealthResponse,
  prev: VerifiedBootstrapRecord | undefined,
  instanceId: string | null,
): boolean {
  const matchingPrev =
    prev !== undefined && instanceId !== null && prev.instanceId === instanceId ? prev : undefined;
  if (health.bootstrapped === false) return true;
  // Pre-upgrade AMIs omit `bootstrapped`; RAM tmpfs wipe resets `codexLoginEqualAt` to `null`.
  // When post-bootstrap `/health` stayed `null` for this instance (no Codex accounts or agent restart),
  // avoid re-bootstrapping every 15s and rely on bootId/uptime regression for subsequent reboots.
  if (
    health.bootstrapped === undefined &&
    health.codexLoginEqualAt === null &&
    (matchingPrev === undefined || matchingPrev.codexLoginEqualAt !== null)
  ) {
    return true;
  }
  if (
    matchingPrev?.bootId != null &&
    health.bootId != null &&
    health.bootId !== matchingPrev.bootId
  ) {
    return true;
  }
  if (
    matchingPrev != null &&
    Number.isFinite(health.uptimeMs) &&
    health.uptimeMs + HEALTH_REBOOT_UPTIME_REGRESSION_MS < matchingPrev.uptimeMs
  ) {
    return true;
  }
  return false;
}

interface TrackedRemotePty {
  readonly pty: PtyAdapter.PtyProcess;
  readonly exited: Promise<void>;
  readonly isExited: () => boolean;
}

function sha256Hex(content: Buffer | Uint8Array | string): string {
  return NodeCrypto.createHash("sha256").update(content).digest("hex");
}

/** Rejects when the command could not start; an end by signal or time limit counts as exit code 1. */
async function runExecFile(
  command: string,
  args: ReadonlyArray<string>,
  options: { readonly timeoutMs?: number; readonly env?: NodeJS.ProcessEnv } = {},
): Promise<{ readonly stdout: string; readonly stderr: string; readonly code: number }> {
  const { stdout, stderr, code } = await LaunchProcess.execFile(command, args, {
    timeoutMs: options.timeoutMs ?? 120_000,
    maxBytes: 16 * 1024 * 1024,
    env: options.env,
  });
  return { stdout: stdout.toString("utf8"), stderr: stderr.toString("utf8"), code: code ?? 1 };
}

export type DevboxAwsCommand =
  | { readonly op: "launch"; readonly input: AwsLaunchInput }
  | {
      readonly op: "start";
      readonly input: { readonly boxId: string; readonly instanceId: string };
    }
  | {
      readonly op: "stop";
      readonly input: { readonly boxId: string; readonly instanceId: string };
    }
  | {
      readonly op: "restart";
      readonly input: { readonly boxId: string; readonly instanceId: string };
    }
  | {
      readonly op: "terminate";
      readonly input: { readonly boxId: string; readonly instanceId: string };
    }
  | {
      readonly op: "describe";
      readonly input: { readonly boxId: string; readonly instanceId: string };
    }
  | { readonly op: "describe-all" }
  | {
      readonly op: "gc";
      readonly input: {
        readonly knownInstanceIds: ReadonlyArray<string>;
        readonly ttlHours?: number;
      };
    };

function buildDevboxAwsArgs(
  command: DevboxAwsCommand,
  cfg: SessionBoxConfig,
): ReadonlyArray<string> {
  switch (command.op) {
    case "launch": {
      const { input } = command;
      const relayIp = input.relayIp?.trim() || cfg.relayIp?.trim() || null;
      if (!relayIp) {
        throw new Error(
          "session-box-aws launch requires relayIp (set T4_SESSION_BOX_RELAY_IP or devbox.json sessionBoxes.relayPrivateIp / relayIp)",
        );
      }
      const sgId = cfg.sgId?.trim() || null;
      if (!sgId) {
        throw new Error(
          "session-box-aws launch requires sgId (set T4_SESSION_BOX_SG_ID or devbox.json sessionBoxes.sgId)",
        );
      }
      const pubKeyPath = input.ed25519PubFile?.trim() || publicKeyPathFor(cfg.ed25519KeyPath);
      return [
        "session-box-aws",
        "launch",
        "--box-id",
        input.boxId,
        "--thread-id",
        input.threadId,
        "--repo",
        input.repo,
        "--relay-ip",
        relayIp,
        "--ed25519-pub-file",
        pubKeyPath,
        "--sg-id",
        sgId,
        "--pricing",
        input.pricingMode,
        ...(input.instanceType ? ["--instance-type", input.instanceType] : []),
        ...(cfg.mopePublicHost ? ["--mope-public-host", cfg.mopePublicHost] : []),
        ...(cfg.relayAz ? ["--relay-az", cfg.relayAz] : []),
        ...(cfg.relayAzId ? ["--relay-az-id", cfg.relayAzId] : []),
      ];
    }
    case "start":
      return ["session-box-aws", "start", "--instance-id", command.input.instanceId];
    case "stop":
      return ["session-box-aws", "stop", "--instance-id", command.input.instanceId];
    case "restart":
      return ["session-box-aws", "restart", "--instance-id", command.input.instanceId];
    case "terminate":
      return ["session-box-aws", "terminate", "--instance-id", command.input.instanceId];
    case "describe":
      return ["session-box-aws", "describe", "--instance-id", command.input.instanceId];
    case "describe-all":
      return ["session-box-aws", "describe-all"];
    case "gc":
      return [
        "session-box-aws",
        "gc",
        "--known-ids",
        JSON.stringify(command.input.knownInstanceIds),
        ...(command.input.ttlHours !== undefined
          ? ["--ttl-hours", String(command.input.ttlHours)]
          : []),
      ];
  }
}

function parseAwsDescribeResult(res: Record<string, unknown>): AwsDescribeResult {
  const rawLifecycle = res.lifecycle ?? res.instanceLifecycle ?? res.instance_lifecycle;
  const lifecycle =
    typeof rawLifecycle === "string" ? rawLifecycle : rawLifecycle === null ? null : undefined;
  const rawSpotRequestId = res.spotRequestId ?? res.spot_request_id ?? res.spotInstanceRequestId;
  const spotRequestId =
    typeof rawSpotRequestId === "string"
      ? rawSpotRequestId
      : rawSpotRequestId === null
        ? null
        : undefined;
  const rawSpotInterrupted = res.spotInterrupted ?? res.spot_interrupted;
  const spotInterrupted = typeof rawSpotInterrupted === "boolean" ? rawSpotInterrupted : undefined;
  return {
    state: String(res.state ?? "unknown"),
    privateIp:
      typeof res.privateIp === "string"
        ? res.privateIp
        : typeof res.private_ip === "string"
          ? res.private_ip
          : null,
    ...(lifecycle !== undefined ? { lifecycle } : {}),
    ...(spotRequestId !== undefined ? { spotRequestId } : {}),
    ...(spotInterrupted !== undefined ? { spotInterrupted } : {}),
  };
}

export function createDefaultAwsDriver(getConfig: () => SessionBoxConfig): SessionBoxAwsDriver {
  const invokeDevbox = async (command: DevboxAwsCommand) => {
    const config = getConfig();
    const args = buildDevboxAwsArgs(command, config);
    const { stdout, stderr, code } = await runExecFile(config.devboxBin, args, {
      timeoutMs: DEVBOX_EXEC_TIMEOUT_MS,
    });
    if (code !== 0) {
      throw new Error(
        `devbox session-box-aws ${command.op} exited ${code}: ${(stderr || stdout).trim().slice(-400)}`,
      );
    }
    const trimmed = stdout.trim();
    return trimmed.length > 0 ? (JSON.parse(trimmed) as Record<string, unknown>) : {};
  };

  return {
    launch: async (input) => {
      const config = getConfig();
      if (config.mockEndpoint !== null) {
        return {
          instanceId: `i-mock-${input.boxId}`,
          privateIp: "127.0.0.1",
          az: "mock-az-1",
          instanceType: input.instanceType ?? config.instanceType ?? "r8i.large",
          directEndpoint: config.mockEndpoint,
        };
      }
      const res = await invokeDevbox({ op: "launch", input });
      return {
        instanceId: String(res.instanceId ?? res.instance_id ?? ""),
        privateIp:
          typeof res.privateIp === "string"
            ? res.privateIp
            : typeof res.private_ip === "string"
              ? res.private_ip
              : null,
        az: typeof res.az === "string" ? res.az : null,
        instanceType:
          typeof res.instanceType === "string"
            ? res.instanceType
            : typeof res.instance_type === "string"
              ? res.instance_type
              : input.instanceType,
        directEndpoint: typeof res.directEndpoint === "string" ? res.directEndpoint : null,
      };
    },
    start: async (input) => {
      const config = getConfig();
      if (config.mockEndpoint !== null) {
        return {
          instanceId: input.instanceId || `i-mock-${input.boxId}`,
          privateIp: "127.0.0.1",
          az: "mock-az-1",
          directEndpoint: config.mockEndpoint,
        };
      }
      const res = await invokeDevbox({ op: "start", input });
      return {
        instanceId: String(res.instanceId ?? res.instance_id ?? input.instanceId),
        privateIp:
          typeof res.privateIp === "string"
            ? res.privateIp
            : typeof res.private_ip === "string"
              ? res.private_ip
              : null,
        az: typeof res.az === "string" ? res.az : null,
        directEndpoint: typeof res.directEndpoint === "string" ? res.directEndpoint : null,
      };
    },
    stop: async (input) => {
      if (getConfig().mockEndpoint !== null) return;
      await invokeDevbox({ op: "stop", input });
    },
    restart: async (input) => {
      if (getConfig().mockEndpoint !== null) return;
      await invokeDevbox({ op: "restart", input });
    },
    terminate: async (input) => {
      if (getConfig().mockEndpoint !== null) return;
      await invokeDevbox({ op: "terminate", input });
    },
    describe: async (input) => {
      if (getConfig().mockEndpoint !== null) {
        return { state: "running", privateIp: "127.0.0.1" };
      }
      return parseAwsDescribeResult(await invokeDevbox({ op: "describe", input }));
    },
    describeAll: async () => {
      if (getConfig().mockEndpoint !== null) return new Map();
      const res = await invokeDevbox({ op: "describe-all" });
      if (!Array.isArray(res.instances)) throw new Error("describe-all gave no list of machines");
      return new Map(
        (res.instances as ReadonlyArray<Record<string, unknown>>).map((machine) => [
          String(machine.instanceId),
          parseAwsDescribeResult(machine),
        ]),
      );
    },
    gc: async (input) => {
      if (getConfig().mockEndpoint !== null) {
        return { cleaned: 0 };
      }
      const res = await invokeDevbox({ op: "gc", input });
      const cleaned =
        typeof res.cleaned === "number"
          ? res.cleaned
          : (Array.isArray(res.terminatedInstances) ? res.terminatedInstances.length : 0) +
            (Array.isArray(res.deletedVolumes) ? res.deletedVolumes.length : 0);
      return { cleaned };
    },
  };
}

function clampBoundedInt(raw: unknown, min: number, max: number): number | null {
  if (raw === undefined || raw === null) return null;
  if (typeof raw === "string" && raw.trim().length === 0) return null;
  const parsed = typeof raw === "number" ? raw : Number(String(raw).trim());
  if (!Number.isFinite(parsed)) return null;
  return Math.min(max, Math.max(min, Math.trunc(parsed)));
}

function matchesProjectListTokens(raw: string, repoName: string): boolean {
  const target = repoName.trim().toLowerCase();
  const tokens = raw
    .split(/[\s,]+/)
    .map((t) => t.trim().toLowerCase())
    .filter((t) => t.length > 0);
  if (tokens.includes("*")) return true;
  if (target.length === 0) return false;
  return tokens.includes(target);
}

function isRepoEnabledInDevboxJsonProjects(
  projects: unknown,
  repoName: string,
): boolean | undefined {
  const target = repoName.trim().toLowerCase();
  if (Array.isArray(projects)) {
    for (const entry of projects) {
      if (typeof entry !== "string") continue;
      const lowered = entry.trim().toLowerCase();
      if (lowered === "*" || (target.length > 0 && lowered === target)) {
        return true;
      }
    }
    return undefined;
  }
  if (typeof projects === "object" && projects !== null) {
    const record = projects as Record<string, unknown>;
    let matched: unknown = undefined;
    if (Object.hasOwn(record, repoName)) {
      matched = record[repoName];
    } else if (target.length > 0) {
      for (const [key, val] of Object.entries(record)) {
        if (key.trim().toLowerCase() === target) {
          matched = val;
          break;
        }
      }
    }
    if (matched === undefined && Object.hasOwn(record, "*")) {
      matched = record["*"];
    }
    if (matched === undefined) return undefined;
    if (typeof matched === "boolean") return matched;
    if (typeof matched === "object" && matched !== null && !Array.isArray(matched)) {
      const obj = matched as Record<string, unknown>;
      if (typeof obj.enabled === "boolean") return obj.enabled;
      return Boolean(obj.setup || obj.prep || obj.bake);
    }
  }
  return undefined;
}

function isRepoEnabledInDevboxModeFile(modePath: string, repoName: string): boolean {
  let content: string;
  try {
    content = NodeFS.readFileSync(modePath, "utf8");
  } catch {
    return false;
  }
  const lines = content.split(/\r?\n/);
  const firstLine = (lines[0] ?? "").trim().toLowerCase();
  if (!firstLine.startsWith("aws")) return false;
  const secondLine = lines[1];
  if (secondLine === undefined || !secondLine.trimStart().startsWith("projects:")) {
    return true;
  }
  const projectsPart = secondLine.slice(secondLine.indexOf("projects:") + "projects:".length);
  return matchesProjectListTokens(projectsPart, repoName);
}

function resolveDevboxJobBootstrapSettings(
  env: NodeJS.ProcessEnv,
  homeDir: string,
  repoName: string,
): { readonly jobsEnabled: boolean; readonly jobCpus: number; readonly maxJobs: number } {
  const devboxConfigPath =
    env.T4_SESSION_BOX_DEVBOX_CONFIG?.trim() ||
    env.T4_DEVBOX_CONFIG?.trim() ||
    NodePath.join(homeDir, ".config", "t4", "devbox.json");
  const devboxModePath = NodePath.join(NodePath.dirname(devboxConfigPath), "devbox.mode");

  let devboxJson: Record<string, unknown> | null = null;
  try {
    const parsed: unknown = JSON.parse(NodeFS.readFileSync(devboxConfigPath, "utf8"));
    if (typeof parsed === "object" && parsed !== null && !Array.isArray(parsed)) {
      devboxJson = parsed as Record<string, unknown>;
    }
  } catch {
    devboxJson = null;
  }

  const jobCpus =
    clampBoundedInt(env.T4_DEVBOX_JOB_CPUS, 2, 96) ??
    clampBoundedInt(devboxJson?.jobCpus, 2, 96) ??
    16;
  const maxJobs =
    clampBoundedInt(env.T4_DEVBOX_MAX_JOBS, 1, 50) ??
    clampBoundedInt(devboxJson?.maxJobs, 1, 50) ??
    6;

  const envMode = env.T4_DEVBOX?.trim().toLowerCase() ?? "";
  let jobsEnabled = false;
  if (envMode.length > 0) {
    if (envMode === "aws" || envMode === "aws-opt-in") {
      const envProjects = env.T4_DEVBOX_PROJECTS?.trim() ?? "";
      jobsEnabled =
        envProjects.length === 0 ? true : matchesProjectListTokens(envProjects, repoName);
    } else {
      jobsEnabled = false;
    }
  } else if (devboxJson?.enabled === false) {
    jobsEnabled = false;
  } else if (devboxJson?.enabled === true) {
    const repoStatus = isRepoEnabledInDevboxJsonProjects(devboxJson.projects, repoName);
    if (repoStatus === true) {
      jobsEnabled = true;
    } else if (repoStatus === false) {
      jobsEnabled = false;
    } else if (
      devboxJson.scope === "all" ||
      (devboxJson.scope === undefined && devboxJson.projects === undefined)
    ) {
      jobsEnabled = true;
    } else {
      jobsEnabled = isRepoEnabledInDevboxModeFile(devboxModePath, repoName);
    }
  } else {
    jobsEnabled = isRepoEnabledInDevboxModeFile(devboxModePath, repoName);
  }

  return { jobsEnabled, jobCpus, maxJobs };
}

function resolveDevboxJobsDir(env: NodeJS.ProcessEnv, homeDir: string): string {
  const rawState = env.T4_DEVBOX_STATE?.trim();
  if (rawState && rawState.length > 0) {
    const expanded =
      rawState === "~"
        ? homeDir
        : rawState.startsWith("~/")
          ? NodePath.join(homeDir, rawState.slice(2))
          : rawState;
    return NodePath.join(NodePath.resolve(expanded), "jobs");
  }
  return NodePath.join(homeDir, ".cache", "t4-devbox", "jobs");
}

function normalizeHttpErrorStatus(rawStatus: unknown, fallback: number): number {
  if (
    typeof rawStatus === "number" &&
    Number.isInteger(rawStatus) &&
    rawStatus >= 400 &&
    rawStatus <= 599
  ) {
    return rawStatus;
  }
  return fallback;
}

function runDevboxJobChildWithStdin(
  command: string,
  args: ReadonlyArray<string>,
  stdinText: string,
  options: { readonly timeoutMs: number; readonly env: NodeJS.ProcessEnv },
): Promise<DevboxJobDriverResult> {
  return new Promise((resolve) => {
    const child = LaunchProcess.spawn(command, [...args], {
      stdio: ["pipe", "pipe", "pipe"],
      env: options.env,
    });
    const stdoutChunks: Array<Buffer> = [];
    const stderrChunks: Array<Buffer> = [];
    let stdoutBytes = 0;
    let stderrBytes = 0;
    let settled = false;
    let timedOut = false;
    let outputOverflow = false;
    let killTimer: NodeJS.Timeout | null = null;

    const finish = (result: DevboxJobDriverResult) => {
      if (settled) return;
      settled = true;
      clearTimeout(timeoutTimer);
      if (killTimer !== null) clearTimeout(killTimer);
      resolve(result);
    };

    const terminateChild = (reason: "timeout" | "overflow") => {
      try {
        child.kill("SIGTERM");
      } catch {
        // Already exited.
      }
      if (killTimer === null) {
        killTimer = setTimeout(() => {
          try {
            child.kill("SIGKILL");
          } catch {
            // Already exited.
          }
          child.stdin.destroy();
          child.stdout.destroy();
          child.stderr.destroy();
          finish(
            reason === "timeout"
              ? {
                  ok: false,
                  status: 504,
                  error: `devbox session-box-job timed out after ${options.timeoutMs}ms`,
                }
              : {
                  ok: false,
                  status: 502,
                  error: "devbox session-box-job output exceeded size limit",
                },
          );
        }, 2_000);
        killTimer.unref();
      }
    };

    const timeoutTimer = setTimeout(() => {
      timedOut = true;
      terminateChild("timeout");
    }, options.timeoutMs);
    timeoutTimer.unref();

    child.stdout.on("data", (chunk: Buffer) => {
      stdoutBytes += chunk.byteLength;
      if (stdoutBytes > DEVBOX_JOB_MAX_OUTPUT_BYTES) {
        outputOverflow = true;
        terminateChild("overflow");
        return;
      }
      stdoutChunks.push(chunk);
    });
    child.stderr.on("data", (chunk: Buffer) => {
      if (stderrBytes < 64 * 1024) {
        stderrChunks.push(chunk);
        stderrBytes += chunk.byteLength;
      }
    });
    child.on("error", (err) => {
      finish({
        ok: false,
        status: 500,
        error: `failed to execute devbox session-box-job: ${err.message}`,
      });
    });
    child.on("close", (code) => {
      if (timedOut) {
        finish({
          ok: false,
          status: 504,
          error: `devbox session-box-job timed out after ${options.timeoutMs}ms`,
        });
        return;
      }
      if (outputOverflow) {
        finish({
          ok: false,
          status: 502,
          error: "devbox session-box-job output exceeded size limit",
        });
        return;
      }
      const stdout = Buffer.concat(stdoutChunks).toString("utf8").trim();
      const stderr = Buffer.concat(stderrChunks).toString("utf8").trim();
      if (stdout.length > 0) {
        try {
          const parsed: unknown = JSON.parse(stdout);
          if (typeof parsed === "object" && parsed !== null && !Array.isArray(parsed)) {
            const record = parsed as Record<string, unknown>;
            if (typeof record.ok === "boolean") {
              finish(record as DevboxJobDriverResult);
              return;
            }
            finish(
              code === 0
                ? ({ ok: true, ...record } as DevboxJobDriverResult)
                : ({
                    ok: false,
                    status: normalizeHttpErrorStatus(record.status, 500),
                    ...record,
                  } as DevboxJobDriverResult),
            );
            return;
          }
        } catch {
          // Fall through to non-JSON error handling below.
        }
      }
      if (code === 0) {
        finish({
          ok: false,
          status: 500,
          error: "devbox session-box-job returned invalid JSON",
        });
        return;
      }
      const detail = (stderr || stdout).slice(0, 400);
      finish({
        ok: false,
        status: 500,
        error: detail
          ? `devbox session-box-job exited ${code ?? 1}: ${detail}`
          : `devbox session-box-job exited ${code ?? 1}`,
      });
    });

    child.stdin.on("error", () => {
      // Child may exit before consuming stdin; close handler reports the outcome.
    });
    child.stdin.end(stdinText, "utf8");
  });
}

function createDefaultDevboxJobDriver(
  getConfig: () => SessionBoxConfig,
  env: NodeJS.ProcessEnv,
): SessionBoxDevboxJobDriver {
  return async ({ action, payload, timeoutMs }) => {
    const config = getConfig();
    return runDevboxJobChildWithStdin(
      config.devboxBin,
      ["session-box-job", action],
      JSON.stringify(payload),
      { timeoutMs, env },
    );
  };
}

function validateDevboxJobActionPayload(
  input: DevboxJobInput,
):
  | { readonly ok: true; readonly fields: Record<string, unknown> }
  | { readonly ok: false; readonly error: string } {
  const action = input.action;
  if (!DEVBOX_JOB_ACTIONS.has(action)) {
    return { ok: false, error: "invalid devbox-job action" };
  }
  const requiresJobId =
    action === "status" ||
    action === "heartbeat" ||
    action === "started" ||
    action === "log" ||
    action === "finish" ||
    action === "cancel";
  const fields: Record<string, unknown> = {};

  if (requiresJobId) {
    const jobId = typeof input.jobId === "string" ? input.jobId : "";
    if (!DEVBOX_JOB_ID_RE.test(jobId)) {
      return { ok: false, error: "invalid or missing jobId" };
    }
    fields.jobId = jobId;
  } else if (input.jobId !== undefined) {
    if (typeof input.jobId !== "string" || !DEVBOX_JOB_ID_RE.test(input.jobId)) {
      return { ok: false, error: "invalid jobId" };
    }
  }

  if (action === "start") {
    const sshPublicKey = typeof input.sshPublicKey === "string" ? input.sshPublicKey : "";
    if (
      sshPublicKey.includes("\n") ||
      sshPublicKey.includes("\r") ||
      sshPublicKey.includes("\0") ||
      !DEVBOX_SSH_ED25519_PUBKEY_RE.test(sshPublicKey)
    ) {
      return { ok: false, error: "invalid or missing sshPublicKey" };
    }
    fields.sshPublicKey = sshPublicKey;

    if (input.cpus !== undefined) {
      if (
        typeof input.cpus !== "number" ||
        !Number.isInteger(input.cpus) ||
        input.cpus < 2 ||
        input.cpus > 96
      ) {
        return { ok: false, error: "cpus must be an integer between 2 and 96" };
      }
      fields.cpus = input.cpus;
    }
    if (input.diskGb !== undefined) {
      if (
        typeof input.diskGb !== "number" ||
        !Number.isInteger(input.diskGb) ||
        input.diskGb < 20 ||
        input.diskGb > 2000
      ) {
        return { ok: false, error: "diskGb must be an integer between 20 and 2000" };
      }
      fields.diskGb = input.diskGb;
    }
    if (input.maxHours !== undefined) {
      if (
        typeof input.maxHours !== "number" ||
        !Number.isFinite(input.maxHours) ||
        input.maxHours < 0.1 ||
        input.maxHours > 24
      ) {
        return { ok: false, error: "maxHours must be a number between 0.1 and 24" };
      }
      fields.maxHours = input.maxHours;
    }
    if (input.cmd !== undefined) {
      if (
        !Array.isArray(input.cmd) ||
        input.cmd.length > DEVBOX_JOB_MAX_CMD_ARGS ||
        input.cmd.some((arg) => typeof arg !== "string" || arg.includes("\0"))
      ) {
        return { ok: false, error: "cmd must be a string array with at most 64 entries" };
      }
      fields.cmd = [...input.cmd];
    }
    if (input.cwd !== undefined) {
      if (
        typeof input.cwd !== "string" ||
        input.cwd.includes("\0") ||
        input.cwd.includes("\r") ||
        input.cwd.includes("\n")
      ) {
        return { ok: false, error: "invalid cwd" };
      }
      fields.cwd = input.cwd;
    }
  } else if (action === "finish") {
    if (input.exitCode !== undefined) {
      if (typeof input.exitCode !== "number" || !Number.isInteger(input.exitCode)) {
        return { ok: false, error: "exitCode must be an integer" };
      }
      fields.exitCode = input.exitCode;
    }
    if (input.fetched !== undefined) {
      if (typeof input.fetched !== "string" || input.fetched.includes("\0")) {
        return { ok: false, error: "invalid fetched" };
      }
      fields.fetched = input.fetched;
    }
  } else if (action === "log") {
    if (input.offset !== undefined) {
      if (typeof input.offset !== "number" || !Number.isInteger(input.offset) || input.offset < 0) {
        return { ok: false, error: "offset must be a non-negative integer" };
      }
      fields.offset = input.offset;
    }
    if (input.maxBytes !== undefined) {
      if (
        typeof input.maxBytes !== "number" ||
        !Number.isInteger(input.maxBytes) ||
        input.maxBytes < 1 ||
        input.maxBytes > DEVBOX_JOB_MAX_LOG_BYTES
      ) {
        return { ok: false, error: "maxBytes must be an integer between 1 and 4194304" };
      }
      fields.maxBytes = input.maxBytes;
    }
  }

  return { ok: true, fields };
}

type OpenDevboxJobArchiveSyncResult =
  | {
      readonly ok: true;
      readonly archivePath: string;
      readonly dev: number;
      readonly ino: number;
      readonly size: number;
      readonly format: "zstd" | "gzip";
      readonly metaPath: string;
    }
  | {
      readonly ok: false;
      readonly status: 403 | 404 | 500;
      readonly error: string;
    };

function openDevboxJobArchiveSync(input: {
  readonly jobsDir: string;
  readonly jobId: string;
  readonly boxId: string;
  readonly threadId: string;
  readonly attachedThreads: ReadonlySet<string>;
}): OpenDevboxJobArchiveSyncResult {
  let realJobsDir: string;
  try {
    const dirStat = NodeFS.lstatSync(input.jobsDir);
    if (dirStat.isSymbolicLink() || !dirStat.isDirectory()) {
      return { ok: false, status: 403, error: "invalid jobs directory" };
    }
    realJobsDir = NodeFS.realpathSync(input.jobsDir);
  } catch (cause) {
    const code = (cause as NodeJS.ErrnoException | null)?.code;
    if (code === "ENOENT" || code === "ENOTDIR") {
      return { ok: false, status: 404, error: "job not found" };
    }
    return { ok: false, status: 500, error: "failed to inspect jobs directory" };
  }

  const openFlags = NodeFS.constants.O_RDONLY | (NodeFS.constants.O_NOFOLLOW ?? 0);
  const metaPath = NodePath.join(realJobsDir, `${input.jobId}.json`);
  let rec: Record<string, unknown>;
  try {
    const metaLstat = NodeFS.lstatSync(metaPath);
    if (metaLstat.isSymbolicLink() || !metaLstat.isFile()) {
      return { ok: false, status: 403, error: "invalid job metadata" };
    }
    const metaFd = NodeFS.openSync(metaPath, openFlags);
    let rawMeta: string;
    try {
      const metaStat = NodeFS.fstatSync(metaFd);
      if (!metaStat.isFile()) {
        return { ok: false, status: 403, error: "invalid job metadata" };
      }
      const realMeta = NodeFS.realpathSync(metaPath);
      if (NodePath.dirname(realMeta) !== realJobsDir) {
        return { ok: false, status: 403, error: "invalid job metadata" };
      }
      rawMeta = NodeFS.readFileSync(metaFd, "utf8");
    } finally {
      NodeFS.closeSync(metaFd);
    }
    const parsed: unknown = JSON.parse(rawMeta);
    if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
      return { ok: false, status: 403, error: "invalid job metadata" };
    }
    rec = parsed as Record<string, unknown>;
  } catch (cause) {
    const code = (cause as NodeJS.ErrnoException | null)?.code;
    if (code === "ENOENT" || code === "ENOTDIR") {
      return { ok: false, status: 404, error: "job not found" };
    }
    return { ok: false, status: 403, error: "invalid job metadata" };
  }

  const recBoxId =
    typeof rec.session_box_id === "string" && rec.session_box_id.trim().length > 0
      ? rec.session_box_id.trim()
      : null;
  const recThread =
    typeof rec.thread === "string" && rec.thread.trim().length > 0 ? rec.thread.trim() : null;
  const authorized =
    recBoxId === input.boxId ||
    (recThread !== null && (recThread === input.threadId || input.attachedThreads.has(recThread)));
  if (!authorized) {
    return {
      ok: false,
      status: 403,
      error: "job does not belong to this session box or thread",
    };
  }

  const candidates = [
    { fileName: `${input.jobId}.fetched.tar.zst`, format: "zstd" as const },
    { fileName: `${input.jobId}.fetched.tar.gz`, format: "gzip" as const },
  ] as const;

  for (const candidate of candidates) {
    const candidatePath = NodePath.join(realJobsDir, candidate.fileName);
    if (NodePath.dirname(NodePath.resolve(candidatePath)) !== realJobsDir) {
      return { ok: false, status: 403, error: "archive path outside jobs directory" };
    }
    try {
      const lstat = NodeFS.lstatSync(candidatePath);
      if (lstat.isSymbolicLink() || !lstat.isFile()) {
        return {
          ok: false,
          status: 403,
          error: "refusing symlink or non-regular archive",
        };
      }
    } catch (cause) {
      const code = (cause as NodeJS.ErrnoException | null)?.code;
      if (code === "ENOENT" || code === "ENOTDIR") {
        continue;
      }
      return { ok: false, status: 500, error: "failed to stat job archive" };
    }

    let fd: number;
    try {
      fd = NodeFS.openSync(candidatePath, openFlags);
    } catch (cause) {
      const code = (cause as NodeJS.ErrnoException | null)?.code;
      if (code === "ENOENT" || code === "ENOTDIR") {
        continue;
      }
      if (code === "ELOOP") {
        return { ok: false, status: 403, error: "refusing symlink archive" };
      }
      return { ok: false, status: 500, error: "failed to open job archive" };
    }

    try {
      const stat = NodeFS.fstatSync(fd);
      const realArchive = NodeFS.realpathSync(candidatePath);
      if (!stat.isFile() || NodePath.dirname(realArchive) !== realJobsDir) {
        return {
          ok: false,
          status: 403,
          error: "refusing non-regular or escaped archive",
        };
      }
      return {
        ok: true,
        archivePath: realArchive,
        dev: stat.dev,
        ino: stat.ino,
        size: stat.size,
        format: candidate.format,
        metaPath,
      };
    } catch {
      return { ok: false, status: 500, error: "failed to inspect job archive" };
    } finally {
      try {
        NodeFS.closeSync(fd);
      } catch {
        // Already closed.
      }
    }
  }

  return { ok: false, status: 404, error: "fetched archive not found" };
}

function openVerifiedDevboxJobArchiveFdSync(input: {
  readonly archivePath: string;
  readonly dev: number;
  readonly ino: number;
  readonly size: number;
}): number {
  const openFlags = NodeFS.constants.O_RDONLY | (NodeFS.constants.O_NOFOLLOW ?? 0);
  const fd = NodeFS.openSync(input.archivePath, openFlags);
  try {
    const stat = NodeFS.fstatSync(fd);
    if (
      !stat.isFile() ||
      stat.dev !== input.dev ||
      stat.ino !== input.ino ||
      stat.size !== input.size
    ) {
      throw new Error("job archive changed before streaming began");
    }
    return fd;
  } catch (err) {
    try {
      NodeFS.closeSync(fd);
    } catch {
      // Already closed.
    }
    throw err;
  }
}

async function markDevboxJobFetched(metaPath: string, nowMs: number): Promise<void> {
  const openFlags = NodeFS.constants.O_RDONLY | (NodeFS.constants.O_NOFOLLOW ?? 0);
  const lstat = NodeFS.lstatSync(metaPath);
  if (lstat.isSymbolicLink() || !lstat.isFile()) return;
  const mfd = NodeFS.openSync(metaPath, openFlags);
  let currentRaw: string;
  try {
    const st = NodeFS.fstatSync(mfd);
    if (!st.isFile()) return;
    currentRaw = NodeFS.readFileSync(mfd, "utf8");
  } finally {
    NodeFS.closeSync(mfd);
  }
  const parsed: unknown = JSON.parse(currentRaw);
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return;
  const updated = {
    ...(parsed as Record<string, unknown>),
    fetched_by_box: true,
    fetched_by_box_at: nowMs / 1000,
  };
  await writeFileAtomically(metaPath, `${JSON.stringify(updated, null, 1)}\n`, 0o600);
}

function postJsonHttp(url: string, body: unknown, timeoutMs = 10_000): Promise<number> {
  const parsed = new URL(url);
  const payload = Buffer.from(JSON.stringify(body), "utf8");
  const transport = parsed.protocol === "https:" ? NodeHttps : NodeHttp;
  return new Promise<number>((resolve, reject) => {
    const req = transport.request(
      parsed,
      {
        method: "POST",
        headers: {
          "Content-Type": "application/json",
          "Content-Length": String(payload.byteLength),
        },
        timeout: timeoutMs,
      },
      (res) => {
        res.on("end", () => resolve(res.statusCode ?? 0));
        res.on("error", reject);
        res.resume();
      },
    );
    req.on("timeout", () => {
      req.destroy(new Error(`POST ${url} timed out after ${timeoutMs}ms`));
    });
    req.on("error", reject);
    req.end(payload);
  });
}

function getJsonHttp(url: string, timeoutMs = 10_000): Promise<unknown> {
  return new Promise<unknown>((resolve, reject) => {
    const req = NodeHttp.get(url, { timeout: timeoutMs }, (res) => {
      const chunks: Array<Buffer> = [];
      res.on("data", (chunk: Buffer) => chunks.push(chunk));
      res.on("error", reject);
      res.on("end", () => {
        try {
          if (res.statusCode !== 200) throw new Error(`GET ${url}: HTTP ${res.statusCode}`);
          resolve(JSON.parse(Buffer.concat(chunks).toString("utf8")));
        } catch (cause) {
          reject(cause);
        }
      });
    });
    req.on("timeout", () => {
      req.destroy(new Error(`GET ${url} timed out after ${timeoutMs}ms`));
    });
    req.on("error", reject);
  });
}

export const defaultPreviewProxyDriver: PreviewProxyDriver = {
  register: async ({ previewProxyUrl, boxId, privateIp, ports }) => {
    const url = `${previewProxyUrl.replace(/\/$/, "")}/routes/register`;
    for (const port of ports) {
      const status = await postJsonHttp(url, {
        port,
        targetHost: privateIp,
        targetPort: port,
        boxId,
      });
      if (status < 200 || status >= 300) {
        throw new Error(`preview-proxy register failed for port ${port}: HTTP ${status}`);
      }
    }
  },
  unregister: async ({ previewProxyUrl, boxId }) => {
    const url = `${previewProxyUrl.replace(/\/$/, "")}/routes/unregister`;
    const status = await postJsonHttp(url, { boxId });
    if (status < 200 || status >= 300) {
      throw new Error(`preview-proxy unregister failed: HTTP ${status}`);
    }
  },
  listRoutes: async ({ previewProxyUrl }) => {
    const body = await getJsonHttp(`${previewProxyUrl.replace(/\/$/, "")}/routes`);
    return (body as { readonly routes: ReadonlyArray<PreviewRoute> }).routes;
  },
};

function sanitizeSlug(raw: string): string {
  const cleaned = raw
    .toLowerCase()
    .replace(/[^a-z0-9._-]+/g, "-")
    .replace(/^-+|-+$/g, "")
    .slice(0, 60);
  return cleaned.length > 0 ? cleaned : `session-${NodeCrypto.randomBytes(4).toString("hex")}`;
}

function isAllowedSharedHomePath(relPath: string): boolean {
  const norm = normalizeSafeRelPath(relPath);
  if (norm === null) return false;
  if (MERGEABLE_SHARED_HOME_PATHS.has(norm)) return true;
  if (norm.startsWith(".config/t4/skills/") && norm.length > ".config/t4/skills/".length) {
    return !SECRET_NAME_RE.test(norm);
  }
  if (/^\.claude\/projects\/[^/]+\/memory\/.+/.test(norm)) {
    return !SECRET_NAME_RE.test(norm);
  }
  return false;
}

function parseLastRefreshMs(authJson: string, explicitLastRefresh?: string | null): number | null {
  const parseValue = (val: unknown): number | null => {
    if (typeof val === "number" && Number.isFinite(val)) return val;
    if (typeof val === "string" && val.trim().length > 0) {
      const ms = Date.parse(val.trim());
      if (Number.isFinite(ms)) return ms;
      const num = Number(val.trim());
      if (Number.isFinite(num)) return num;
    }
    return null;
  };
  const explicit = parseValue(explicitLastRefresh);
  try {
    const parsed = JSON.parse(authJson) as { last_refresh?: unknown };
    const embedded = parseValue(parsed?.last_refresh);
    if (explicit !== null && embedded !== null) return Math.max(explicit, embedded);
    return embedded ?? explicit;
  } catch {
    return explicit;
  }
}

/**
 * 3-way Markdown merge using `git merge-file -p`.
 * On conflict or missing base, falls back to appending non-duplicate additions under a timestamped
 * heading so concurrent agent notes in `design-preferences.md` / `access-notes.md` are never lost.
 */
async function mergeMarkdownThreeWay(input: {
  readonly currentText: string;
  readonly baseText: string | null;
  readonly incomingText: string;
  readonly boxId: string;
  readonly nowIso: string;
}): Promise<{ readonly text: string; readonly cleanMerge: boolean }> {
  if (input.currentText === input.incomingText) {
    return { text: input.currentText, cleanMerge: true };
  }
  if (input.baseText !== null) {
    const tmpDir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-merge-"));
    try {
      const curPath = NodePath.join(tmpDir, "current.md");
      const basePath = NodePath.join(tmpDir, "base.md");
      const incPath = NodePath.join(tmpDir, "incoming.md");
      NodeFS.writeFileSync(curPath, input.currentText, "utf8");
      NodeFS.writeFileSync(basePath, input.baseText, "utf8");
      NodeFS.writeFileSync(incPath, input.incomingText, "utf8");
      const result = await runExecFile("git", ["merge-file", "-p", curPath, basePath, incPath], {
        timeoutMs: 10_000,
      }).catch(() => null);
      if (result !== null && result.code === 0) {
        return { text: result.stdout, cleanMerge: true };
      }
    } finally {
      try {
        NodeFS.rmSync(tmpDir, { recursive: true, force: true });
      } catch {
        // Ignore temp cleanup error.
      }
    }
  }
  // Conflict or unknown base: preserve all current text and append only new content under a heading.
  const currentLines = new Set(
    input.currentText
      .split(/\r?\n/)
      .map((l) => l.trim())
      .filter((l) => l.length > 0),
  );
  const baseLines = new Set(
    (input.baseText ?? "")
      .split(/\r?\n/)
      .map((l) => l.trim())
      .filter((l) => l.length > 0),
  );
  const addedLines = input.incomingText.split(/\r?\n/).filter((line) => {
    const trimmed = line.trim();
    if (trimmed.length === 0) return false;
    return !currentLines.has(trimmed) && !baseLines.has(trimmed);
  });
  if (addedLines.length === 0) {
    return { text: input.currentText, cleanMerge: true };
  }
  const suffix = input.currentText.endsWith("\n") ? "" : "\n";
  const merged =
    `${input.currentText}${suffix}\n<!-- Merged from ${input.boxId} at ${input.nowIso} -->\n` +
    `${addedLines.join("\n")}\n`;
  return { text: merged, cleanMerge: false };
}

function normalizeSnapshotProvider(
  raw: string | null | undefined,
): "claude" | "codex" | "antigravity" | null {
  if (!raw) return null;
  const lower = raw.trim().toLowerCase();
  if (lower === "claude" || lower === "claudeagent" || lower === "claude-code") return "claude";
  if (lower === "codex") return "codex";
  if (lower === "antigravity" || lower === "agy") return "antigravity";
  return null;
}

function parsePendingSpotReclaimResume(raw: unknown): PendingSpotReclaimResume | null {
  if (typeof raw !== "object" || raw === null || Array.isArray(raw)) return null;
  const obj = raw as Record<string, unknown>;
  if (typeof obj.at !== "string" || !Number.isFinite(Date.parse(obj.at))) return null;
  if (!Array.isArray(obj.threadIds)) return null;
  const threadIds = [
    ...new Set(
      obj.threadIds.filter((id): id is string => typeof id === "string" && id.trim().length > 0),
    ),
  ];
  if (threadIds.length === 0) return null;
  return { at: obj.at, threadIds };
}

function parseBoxInfraRecovery(raw: unknown): BoxInfraRecoveryMap | null {
  if (typeof raw !== "object" || raw === null || Array.isArray(raw)) return null;
  const entries: Array<readonly [string, BoxInfraRecoveryRecord]> = [];
  for (const [threadId, value] of Object.entries(raw as Record<string, unknown>)) {
    if (!threadId.trim() || typeof value !== "object" || value === null || Array.isArray(value)) {
      continue;
    }
    const obj = value as Record<string, unknown>;
    if (
      typeof obj.windowStartedAt !== "string" ||
      !Number.isFinite(Date.parse(obj.windowStartedAt)) ||
      typeof obj.lastAttemptAt !== "string" ||
      !Number.isFinite(Date.parse(obj.lastAttemptAt)) ||
      typeof obj.attempts !== "number" ||
      !Number.isInteger(obj.attempts) ||
      obj.attempts < 0
    ) {
      continue;
    }
    const lastRunId =
      typeof obj.lastRunId === "string" && obj.lastRunId.trim().length > 0 ? obj.lastRunId : null;
    entries.push([
      threadId,
      {
        windowStartedAt: obj.windowStartedAt,
        attempts: obj.attempts,
        lastRunId,
        lastAttemptAt: obj.lastAttemptAt,
      },
    ]);
  }
  if (entries.length === 0) return null;
  const bounded =
    entries.length > MAX_BOX_INFRA_RECOVERY_ENTRIES
      ? entries
          .toSorted((a, b) => Date.parse(b[1].lastAttemptAt) - Date.parse(a[1].lastAttemptAt))
          .slice(0, MAX_BOX_INFRA_RECOVERY_ENTRIES)
      : entries;
  return Object.fromEntries(bounded);
}

interface SessionBoxInfraFailureMatch {
  readonly shortReason: string;
  readonly forceRebootstrapIfAlreadyHealthy: boolean;
}

function classifySessionBoxInfraFailure(input: {
  readonly message: string | null;
  readonly boxState: SessionBoxState;
  readonly boxError: string | null;
  readonly secretSyncFailCount: number;
}): SessionBoxInfraFailureMatch | null {
  const text = input.message?.trim() ?? "";
  if (text.length > 0) {
    if (/ERR_PROXY_TUNNEL|proxy refused the tunnel/i.test(text)) {
      return {
        shortReason: "proxy tunnel refused (ERR_PROXY_TUNNEL)",
        forceRebootstrapIfAlreadyHealthy: true,
      };
    }
    if (/box_not_bootstrapped|\bHTTP\s+412\b/i.test(text)) {
      return {
        shortReason: "session box not bootstrapped (HTTP 412)",
        forceRebootstrapIfAlreadyHealthy: true,
      };
    }
    const relayStatusMatch = /HTTP\/\d\.\d\s+(502|504)\b/i.exec(text);
    if (
      relayStatusMatch !== null ||
      /Relay CONNECT rejected|Relay CONNECT timeout|Relay socket closed|Connect timeout to/i.test(
        text,
      )
    ) {
      return {
        shortReason: relayStatusMatch
          ? `relay connection failed (HTTP ${relayStatusMatch[1]})`
          : "relay connection interrupted",
        forceRebootstrapIfAlreadyHealthy: false,
      };
    }
    if (/RemoteSessionTransportError|T4SessionBoxError|session box .* failed/i.test(text)) {
      return {
        shortReason: "session box transport error",
        forceRebootstrapIfAlreadyHealthy: false,
      };
    }
    const netCodeMatch = /\b(ECONNREFUSED|ECONNRESET|ETIMEDOUT)\b/i.exec(text);
    if (netCodeMatch !== null) {
      return {
        shortReason: `session box network error (${netCodeMatch[1]!.toUpperCase()})`,
        forceRebootstrapIfAlreadyHealthy: false,
      };
    }
  }
  if (input.boxState === "error") {
    return {
      shortReason: "session box entered error state",
      forceRebootstrapIfAlreadyHealthy: false,
    };
  }
  if (input.boxError !== null && /^spot_reclaim/i.test(input.boxError.trim())) {
    return {
      shortReason: "AWS Spot reclaim interruption",
      forceRebootstrapIfAlreadyHealthy: false,
    };
  }
  if (
    input.boxState === "running" &&
    input.secretSyncFailCount >= SECRET_SYNC_RECONCILE_THRESHOLD
  ) {
    return {
      shortReason: "session box became unreachable during secret sync",
      forceRebootstrapIfAlreadyHealthy: false,
    };
  }
  return null;
}

function mergeSecretsSyncPayload(
  prev: RemoteSecretsSyncRequest | undefined,
  next: RemoteSecretsSyncRequest,
): RemoteSecretsSyncRequest {
  if (prev === undefined) return next;
  const codexAccounts =
    prev.codexAccounts !== undefined || next.codexAccounts !== undefined
      ? { ...prev.codexAccounts, ...next.codexAccounts }
      : undefined;
  const claudeAccounts =
    prev.claudeAccounts !== undefined || next.claudeAccounts !== undefined
      ? { ...prev.claudeAccounts, ...next.claudeAccounts }
      : undefined;
  const envFiles =
    prev.envFiles !== undefined || next.envFiles !== undefined
      ? { ...prev.envFiles, ...next.envFiles }
      : undefined;
  const sharedHome =
    prev.sharedHome !== undefined || next.sharedHome !== undefined
      ? { ...prev.sharedHome, ...next.sharedHome }
      : undefined;
  const antigravityToken =
    next.antigravityToken !== undefined ? next.antigravityToken : prev.antigravityToken;
  return {
    ...(codexAccounts !== undefined && Object.keys(codexAccounts).length > 0
      ? { codexAccounts }
      : {}),
    ...(claudeAccounts !== undefined && Object.keys(claudeAccounts).length > 0
      ? { claudeAccounts }
      : {}),
    ...(antigravityToken !== undefined ? { antigravityToken } : {}),
    ...(envFiles !== undefined && Object.keys(envFiles).length > 0 ? { envFiles } : {}),
    ...(sharedHome !== undefined && Object.keys(sharedHome).length > 0 ? { sharedHome } : {}),
  };
}

function isEc2GoneState(ec2State: string): boolean {
  return (
    ec2State === "terminated" ||
    ec2State === "shutting-down" ||
    ec2State === "gone" ||
    ec2State === "not-found" ||
    ec2State === "not_found"
  );
}

function isSafeNativeAttachmentRemotePath(remotePath: string): boolean {
  if (!remotePath || /[\0\r\n]/.test(remotePath)) return false;
  const normalized = NodePath.posix.normalize(remotePath);
  return (
    normalized === remotePath &&
    normalized.startsWith("/tmp/t3-attachments/") &&
    normalized.length > "/tmp/t3-attachments/".length
  );
}

function parseStagedArtifactPaths(raw: unknown): ReadonlyArray<string> {
  if (!Array.isArray(raw)) return [];
  const ordered: Array<string> = [];
  const seen = new Set<string>();
  for (const item of raw) {
    if (typeof item !== "string") continue;
    const norm = normalizeSafeRelPath(item);
    if (norm === null || /[\0\r\n]/.test(norm)) continue;
    if (seen.has(norm)) {
      const idx = ordered.indexOf(norm);
      if (idx !== -1) ordered.splice(idx, 1);
    } else {
      seen.add(norm);
    }
    ordered.push(norm);
  }
  return ordered.length > MAX_PERSISTED_STAGED_ARTIFACTS
    ? ordered.slice(-MAX_PERSISTED_STAGED_ARTIFACTS)
    : ordered;
}

function parseStagedNativeAttachments(raw: unknown): ReadonlyArray<StagedNativeAttachmentRecord> {
  if (!Array.isArray(raw)) return [];
  const byRemote = new Map<string, StagedNativeAttachmentRecord>();
  for (const item of raw) {
    if (typeof item !== "object" || item === null || Array.isArray(item)) continue;
    const obj = item as Record<string, unknown>;
    if (typeof obj.localPath !== "string" || typeof obj.remotePath !== "string") continue;
    if (
      !obj.localPath ||
      /[\0\r\n]/.test(obj.localPath) ||
      !NodePath.isAbsolute(obj.localPath) ||
      !isSafeNativeAttachmentRemotePath(obj.remotePath)
    ) {
      continue;
    }
    // Re-insert so newer entries move to the tail.
    byRemote.delete(obj.remotePath);
    byRemote.set(obj.remotePath, {
      localPath: obj.localPath,
      remotePath: obj.remotePath,
    });
  }
  const values = [...byRemote.values()];
  return values.length > MAX_PERSISTED_STAGED_NATIVE_ATTACHMENTS
    ? values.slice(-MAX_PERSISTED_STAGED_NATIVE_ATTACHMENTS)
    : values;
}

function mergeBoundedStagedArtifactPaths(
  existing: ReadonlyArray<string> | undefined,
  added: ReadonlyArray<string>,
): ReadonlyArray<string> {
  const current = existing ?? [];
  if (current.length < MAX_PERSISTED_STAGED_ARTIFACTS) {
    const existingSet = new Set(current);
    const missing = added.filter((item) => {
      const norm = normalizeSafeRelPath(item);
      return norm !== null && !existingSet.has(norm);
    });
    if (missing.length === 0) return current;
    return parseStagedArtifactPaths([...current, ...missing]);
  }
  return parseStagedArtifactPaths([...current, ...added]);
}

function mergeBoundedStagedNativeAttachments(
  existing: ReadonlyArray<StagedNativeAttachmentRecord> | undefined,
  added: ReadonlyArray<StagedNativeAttachmentRecord>,
): ReadonlyArray<StagedNativeAttachmentRecord> {
  const current = existing ?? [];
  if (current.length < MAX_PERSISTED_STAGED_NATIVE_ATTACHMENTS) {
    const existingByRemote = new Map(current.map((entry) => [entry.remotePath, entry.localPath]));
    const changed = added.filter(
      (entry) => existingByRemote.get(entry.remotePath) !== entry.localPath,
    );
    if (changed.length === 0) return current;
    return parseStagedNativeAttachments([...current, ...changed]);
  }
  return parseStagedNativeAttachments([...current, ...added]);
}

function parseStagedRequestSecretFiles(raw: unknown): ReadonlyArray<string> {
  if (!Array.isArray(raw)) return [];
  const ordered: Array<string> = [];
  const seen = new Set<string>();
  for (const item of raw) {
    if (typeof item !== "string" || !REQUEST_SECRET_FILE_RE.test(item)) continue;
    if (seen.has(item)) {
      const idx = ordered.indexOf(item);
      if (idx !== -1) ordered.splice(idx, 1);
    } else {
      seen.add(item);
    }
    ordered.push(item);
  }
  return ordered.length > MAX_PERSISTED_STAGED_REQUEST_SECRETS
    ? ordered.slice(-MAX_PERSISTED_STAGED_REQUEST_SECRETS)
    : ordered;
}

function mergeBoundedStagedRequestSecretFiles(
  existing: ReadonlyArray<string> | undefined,
  added: ReadonlyArray<string>,
): ReadonlyArray<string> {
  const current = existing ?? [];
  if (current.length < MAX_PERSISTED_STAGED_REQUEST_SECRETS) {
    const existingSet = new Set(current);
    const missing = added.filter(
      (item) => REQUEST_SECRET_FILE_RE.test(item) && !existingSet.has(item),
    );
    if (missing.length === 0) return current;
    return parseStagedRequestSecretFiles([...current, ...missing]);
  }
  return parseStagedRequestSecretFiles([...current, ...added]);
}

function isSafeSingleSegmentFileName(fileName: string): boolean {
  return (
    fileName.length > 0 && fileName !== "." && fileName !== ".." && !/[/\\\0\r\n]/.test(fileName)
  );
}

type HostRequestSecretReadResult =
  | { readonly kind: "ok"; readonly content: string }
  | { readonly kind: "missing" }
  | { readonly kind: "invalid"; readonly reason: string }
  | { readonly kind: "error"; readonly reason: string };

function readHostRequestSecretFile(
  secretsDir: string,
  fileName: string,
): HostRequestSecretReadResult {
  if (!REQUEST_SECRET_FILE_RE.test(fileName)) {
    return { kind: "invalid", reason: "invalid secret filename" };
  }
  const filesDir = NodePath.join(secretsDir, "files");
  try {
    const dirStat = NodeFS.lstatSync(filesDir);
    if (dirStat.isSymbolicLink() || !dirStat.isDirectory()) {
      return {
        kind: "invalid",
        reason: "host secrets files directory is not a regular non-symlink directory",
      };
    }
  } catch (cause) {
    const code = (cause as NodeJS.ErrnoException | null)?.code;
    if (code === "ENOENT" || code === "ENOTDIR") {
      return { kind: "missing" };
    }
    return { kind: "error", reason: code ? `stat failed (${code})` : "stat failed" };
  }

  const localPath = NodePath.join(filesDir, fileName);
  try {
    const fileStat = NodeFS.lstatSync(localPath);
    if (fileStat.isSymbolicLink() || !fileStat.isFile()) {
      return { kind: "invalid", reason: "secret file is not a regular non-symlink file" };
    }
  } catch (cause) {
    const code = (cause as NodeJS.ErrnoException | null)?.code;
    if (code === "ENOENT" || code === "ENOTDIR") {
      return { kind: "missing" };
    }
    return { kind: "error", reason: code ? `stat failed (${code})` : "stat failed" };
  }

  try {
    const openFlags = NodeFS.constants.O_RDONLY | (NodeFS.constants.O_NOFOLLOW ?? 0);
    const fd = NodeFS.openSync(localPath, openFlags);
    try {
      const fdStat = NodeFS.fstatSync(fd);
      if (!fdStat.isFile()) {
        return { kind: "invalid", reason: "secret file is not a regular file" };
      }
      return { kind: "ok", content: NodeFS.readFileSync(fd, "utf8") };
    } finally {
      NodeFS.closeSync(fd);
    }
  } catch (cause) {
    const code = (cause as NodeJS.ErrnoException | null)?.code;
    if (code === "ENOENT" || code === "ENOTDIR") {
      return { kind: "missing" };
    }
    if (code === "ELOOP") {
      return { kind: "invalid", reason: "secret file is a symlink" };
    }
    return { kind: "error", reason: code ? `read failed (${code})` : "read failed" };
  }
}

function parseSessionMetadataJson(raw: string | null | undefined): SessionBoxProviderMetadata {
  if (!raw) return {};
  try {
    const parsed = JSON.parse(raw) as unknown;
    if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) return {};
    const obj = parsed as Record<string, unknown>;
    const pendingSpotReclaimResume = parsePendingSpotReclaimResume(obj.pendingSpotReclaimResume);
    const boxInfraRecovery = parseBoxInfraRecovery(obj.boxInfraRecovery);
    const stagedArtifactPaths = parseStagedArtifactPaths(obj.stagedArtifactPaths);
    const stagedNativeAttachments = parseStagedNativeAttachments(obj.stagedNativeAttachments);
    const stagedRequestSecretFiles = parseStagedRequestSecretFiles(obj.stagedRequestSecretFiles);
    return {
      provider: typeof obj.provider === "string" ? obj.provider : null,
      nativeSessionId: typeof obj.nativeSessionId === "string" ? obj.nativeSessionId : null,
      claudeProjectSlug: typeof obj.claudeProjectSlug === "string" ? obj.claudeProjectSlug : null,
      antigravityProfileDir:
        typeof obj.antigravityProfileDir === "string" ? obj.antigravityProfileDir : null,
      repoName: typeof obj.repoName === "string" ? obj.repoName : null,
      ...(typeof obj.pendingSnapshotHydration === "boolean"
        ? { pendingSnapshotHydration: obj.pendingSnapshotHydration }
        : {}),
      ...(pendingSpotReclaimResume !== null ? { pendingSpotReclaimResume } : {}),
      ...(boxInfraRecovery !== null ? { boxInfraRecovery } : {}),
      ...(typeof obj.agentRestartedAt === "string"
        ? { agentRestartedAt: obj.agentRestartedAt }
        : {}),
      ...(obj.needsOnDemandMigration === true ? { needsOnDemandMigration: true } : {}),
      ...(obj.preserveLocalArtifactsOnNextWake === true
        ? { preserveLocalArtifactsOnNextWake: true }
        : {}),
      ...(obj.homeFoldersCopied === true ? { homeFoldersCopied: true } : {}),
      ...(obj.homeFilesListed === true ? { homeFilesListed: true } : {}),
      ...(obj.artifactsRestorePending === true ? { artifactsRestorePending: true } : {}),
      ...(stagedArtifactPaths.length > 0 ? { stagedArtifactPaths } : {}),
      ...(stagedNativeAttachments.length > 0 ? { stagedNativeAttachments } : {}),
      ...(stagedRequestSecretFiles.length > 0 ? { stagedRequestSecretFiles } : {}),
    };
  } catch {
    return {};
  }
}

/** Everything on the box's disk is on mserv, and the next disk can get all of it back. */
function mayDiskGo(raw: string | null | undefined): boolean {
  const meta = parseSessionMetadataJson(raw);
  return meta.homeFoldersCopied === true && meta.homeFilesListed === true;
}

function parseValidBranchFromGitStatusJson(statusJson: string | null | undefined): string | null {
  if (!statusJson) return null;
  const parsed = parseJsonObjectResult(statusJson);
  if (!parsed.ok) return null;
  const raw = parsed.value.branch;
  if (typeof raw !== "string") return null;
  const trimmed = raw.trim();
  if (
    trimmed.length === 0 ||
    trimmed === "HEAD" ||
    trimmed.startsWith("(") ||
    trimmed.toLowerCase() === "detached"
  ) {
    return null;
  }
  return trimmed;
}

function extractDistinctIssueIds(
  sources: ReadonlyArray<string | null | undefined>,
): ReadonlyArray<string> {
  const seen = new Set<string>();
  const ordered: Array<string> = [];
  for (const source of sources) {
    if (!source) continue;
    for (const match of source.matchAll(/[A-Za-z]+-\d+/g)) {
      const upper = match[0].toUpperCase();
      if (!seen.has(upper)) {
        seen.add(upper);
        ordered.push(upper);
      }
    }
  }
  return ordered;
}

function serializeSessionMetadataJson(meta: SessionBoxProviderMetadata): string {
  if (meta.stagedRequestSecretFiles === undefined) {
    return JSON.stringify(meta);
  }
  const cleanSecrets = parseStagedRequestSecretFiles(meta.stagedRequestSecretFiles);
  if (cleanSecrets.length === 0) {
    const { stagedRequestSecretFiles: _omitted, ...rest } = meta;
    return JSON.stringify(rest);
  }
  return JSON.stringify({ ...meta, stagedRequestSecretFiles: cleanSecrets });
}

function parseAttachedThreadsJson(raw: string | null | undefined): ReadonlyArray<string> {
  if (!raw) return [];
  try {
    const parsed = JSON.parse(raw) as unknown;
    if (!Array.isArray(parsed)) return [];
    return parsed.filter((entry): entry is string => typeof entry === "string" && entry.length > 0);
  } catch {
    return [];
  }
}

function serializeAttachedThreadsJson(ids: ReadonlyArray<string>): string | null {
  return ids.length > 0 ? JSON.stringify(ids) : null;
}

function isTimestampNewer(candidate: string, baseline: string): boolean {
  const candMs = Date.parse(candidate);
  const baseMs = Date.parse(baseline);
  if (Number.isFinite(candMs) && Number.isFinite(baseMs)) {
    return candMs > baseMs;
  }
  return candidate > baseline;
}

function rangesOverlap(a: DevPortRange, b: DevPortRange | null): boolean {
  if (b === null) return true;
  return a.lo <= b.hi && b.lo <= a.hi;
}

function discoverLocalPortReservationFiles(env: NodeJS.ProcessEnv): ReadonlyArray<string> {
  const explicitFile = env.T4_PREVIEW_PORTS_RESERVATIONS_FILE?.trim();
  if (explicitFile) {
    return [explicitFile];
  }
  const candidates: Array<string> = [];
  try {
    const reposRoot = "/srv/Code";
    if (NodeFS.existsSync(reposRoot)) {
      for (const entry of NodeFS.readdirSync(reposRoot)) {
        const gitDir = NodePath.join(reposRoot, entry, ".git");
        if (!NodeFS.existsSync(gitDir)) continue;
        for (const sub of NodeFS.readdirSync(gitDir)) {
          if (sub.endsWith("-ports") || sub.includes("development-ports")) {
            candidates.push(NodePath.join(gitDir, sub, "reservations.json"));
          }
        }
      }
    }
  } catch {
    // Optional local reservation discovery.
  }
  return candidates;
}

// Kernel flock on reservations.lock in a+ mode (never unlinked) matches t4-reaper:545-546.
const FLOCK_HOLDER_PY = [
  "import fcntl, os, sys",
  "fds = []",
  "try:",
  "  for p in sys.argv[1:]:",
  "    os.makedirs(os.path.dirname(p) or '.', exist_ok=True)",
  "    f = open(p, 'a+')",
  "    fcntl.flock(f, fcntl.LOCK_EX)",
  "    fds.append(f)",
  "  sys.stdout.write('LOCKED\\n')",
  "  sys.stdout.flush()",
  "  sys.stdin.read()",
  "finally:",
  "  for f in reversed(fds):",
  "    try:",
  "      fcntl.flock(f, fcntl.LOCK_UN)",
  "    except OSError:",
  "      pass",
  "    try:",
  "      f.close()",
  "    except OSError:",
  "      pass",
].join("\n");

export interface FlockLockHandle {
  readonly lockPaths: ReadonlyArray<string>;
  readonly release: () => Promise<void>;
}

async function acquireReservationFlockLocks(
  lockPaths: ReadonlyArray<string>,
  timeoutMs = RESERVATION_LOCK_WAIT_MS,
): Promise<FlockLockHandle> {
  const sorted = [...new Set(lockPaths)].toSorted();
  if (sorted.length === 0) {
    return { lockPaths: [], release: async () => {} };
  }
  return await new Promise<FlockLockHandle>((resolve, reject) => {
    const child = LaunchProcess.spawn("python3", ["-u", "-c", FLOCK_HOLDER_PY, ...sorted], {
      stdio: ["pipe", "pipe", "pipe"],
    });
    let settled = false;
    let stdoutBuf = "";
    let stderrBuf = "";
    let released = false;

    const release = (): Promise<void> => {
      if (released) return Promise.resolve();
      released = true;
      if (child.exitCode !== null || child.signalCode !== null) {
        return Promise.resolve();
      }
      return new Promise<void>((done) => {
        const killTimer = setTimeout(() => {
          try {
            child.kill("SIGKILL");
          } catch {
            // Ignore already-exited flock helper.
          }
        }, 2_000);
        killTimer.unref?.();
        const finish = () => {
          clearTimeout(killTimer);
          done();
        };
        child.once("close", finish);
        child.once("error", finish);
        try {
          child.stdin.end();
        } catch {
          try {
            child.kill("SIGTERM");
          } catch {
            finish();
          }
        }
      });
    };

    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      try {
        child.kill("SIGKILL");
      } catch {
        // Ignore kill error on timed-out flock helper.
      }
      reject(new Error(`Timed out after ${timeoutMs}ms waiting for flock on ${sorted.join(", ")}`));
    }, timeoutMs);
    timer.unref?.();

    child.stdout.on("data", (chunk: Buffer | string) => {
      if (settled) return;
      stdoutBuf += typeof chunk === "string" ? chunk : chunk.toString("utf8");
      if (stdoutBuf.includes("LOCKED\n")) {
        settled = true;
        clearTimeout(timer);
        resolve({ lockPaths: sorted, release });
      }
    });
    child.stderr.on("data", (chunk: Buffer | string) => {
      if (stderrBuf.length < 1024) {
        stderrBuf += typeof chunk === "string" ? chunk : chunk.toString("utf8");
      }
    });
    child.once("error", (err) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      reject(err);
    });
    child.once("close", (code, signal) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      reject(
        new Error(
          `flock helper exited before acquiring lock (code=${code ?? "null"}, signal=${signal ?? "null"}): ${stderrBuf.trim()}`,
        ),
      );
    });
  });
}

function readLocalPortReservationsFromFiles(files: ReadonlyArray<string>): Set<number> {
  const used = new Set<number>();
  for (const file of files) {
    try {
      if (!NodeFS.existsSync(file)) continue;
      const parsed = JSON.parse(NodeFS.readFileSync(file, "utf8")) as unknown;
      const walk = (node: unknown) => {
        if (typeof node === "number" && Number.isInteger(node) && node >= 1024 && node <= 65535) {
          used.add(node);
        } else if (Array.isArray(node)) {
          for (const item of node) walk(item);
        } else if (typeof node === "object" && node !== null) {
          for (const val of Object.values(node)) walk(val);
        }
      };
      walk(parsed);
    } catch {
      // Ignore malformed/unreadable local reservation files.
    }
  }
  return used;
}

// Both rewrite the whole file: call them inside `withReservationLocks`, and let them finish there.
async function writeLocalPortReservationToFiles(
  files: ReadonlyArray<string>,
  explicitFile: string | null,
  entry: {
    readonly boxId: string;
    readonly threadId: string;
    readonly lo: number;
    readonly hi: number;
    readonly leasedAt: string;
  },
): Promise<void> {
  const key = `session-box:${entry.boxId}`;
  for (const file of files) {
    const exists = NodeFS.existsSync(file);
    if (!exists && file !== explicitFile) continue;
    if (!NodeFS.existsSync(NodePath.dirname(file))) continue;
    try {
      const parsed: unknown = exists ? JSON.parse(NodeFS.readFileSync(file, "utf8")) : {};
      if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) continue;
      const doc = parsed as Record<string, unknown>;
      if (
        typeof doc.reservations === "object" &&
        doc.reservations !== null &&
        !Array.isArray(doc.reservations)
      ) {
        (doc.reservations as Record<string, unknown>)[key] = {
          boxId: entry.boxId,
          threadId: entry.threadId,
          ports: { lo: entry.lo, hi: entry.hi },
          leasedAt: entry.leasedAt,
        };
      } else {
        doc[key] = [entry.lo, entry.hi];
      }
      await writeFileAtomically(file, `${JSON.stringify(doc, null, 2)}\n`, 0o644);
    } catch {
      // Ignore unwritable/malformed local reservation files.
    }
  }
}

async function removeLocalPortReservationFromFiles(
  files: ReadonlyArray<string>,
  boxId: string,
): Promise<void> {
  const key = `session-box:${boxId}`;
  for (const file of files) {
    if (!NodeFS.existsSync(file)) continue;
    try {
      const parsed: unknown = JSON.parse(NodeFS.readFileSync(file, "utf8"));
      if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) continue;
      const doc = parsed as Record<string, unknown>;
      let mutated = false;
      if (
        typeof doc.reservations === "object" &&
        doc.reservations !== null &&
        !Array.isArray(doc.reservations)
      ) {
        const map = doc.reservations as Record<string, unknown>;
        if (key in map) {
          delete map[key];
          mutated = true;
        }
      } else if (key in doc) {
        delete doc[key];
        mutated = true;
      }
      if (mutated) {
        await writeFileAtomically(file, `${JSON.stringify(doc, null, 2)}\n`, 0o644);
      }
    } catch {
      // Ignore unwritable/malformed local reservation files.
    }
  }
}

async function runTarArchive(
  tarArgs: ReadonlyArray<string>,
  maxBytes: number,
): Promise<
  | { readonly ok: true; readonly bytes: Buffer }
  | { readonly ok: false; readonly reason: "too_large" | "failed" }
> {
  return await new Promise((resolve) => {
    const child = LaunchProcess.spawn("tar", [...tarArgs], {
      stdio: ["ignore", "pipe", "ignore"],
    });
    const chunks: Array<Buffer> = [];
    let total = 0;
    let exceeded = false;
    child.stdout.on("data", (chunk: Buffer) => {
      total += chunk.byteLength;
      if (total <= maxBytes) {
        chunks.push(chunk);
      } else if (!exceeded) {
        exceeded = true;
        child.kill("SIGKILL");
      }
    });
    child.on("error", () => resolve({ ok: false, reason: "failed" }));
    child.on("close", (code) => {
      if (exceeded || total > maxBytes) resolve({ ok: false, reason: "too_large" });
      else if (code !== 0 || total === 0) resolve({ ok: false, reason: "failed" });
      else resolve({ ok: true, bytes: Buffer.concat(chunks) });
    });
  });
}

async function createTarZstOrGz(
  commonArgs: ReadonlyArray<string>,
  maxBytes: number,
): Promise<Buffer | null> {
  const zst = await runTarArchive(["--zstd", "-cf", "-", ...commonArgs], maxBytes);
  if (zst.ok) return zst.bytes;
  if (zst.reason === "too_large") return null;
  const gz = await runTarArchive(["-czf", "-", ...commonArgs], maxBytes);
  return gz.ok ? gz.bytes : null;
}

function isPlaudPath(relPath: string): boolean {
  const parts = relPath.replaceAll("\\", "/").toLowerCase().split("/").filter(Boolean);
  for (let i = 0; i < parts.length; i++) {
    const part = parts[i]!;
    if (part === "private" && parts[i + 1] === "plaud") return true;
    if (
      part === "plaud" ||
      part.startsWith("plaud.") ||
      part.startsWith("plaud-") ||
      part.startsWith("plaud_")
    ) {
      return true;
    }
  }
  return false;
}

function isBrokerClientTokenPath(relPath: string): boolean {
  const parts = relPath.replaceAll("\\", "/").toLowerCase().split("/").filter(Boolean);
  return parts.at(-1) === "client.token";
}

function readRegularFileText(filePath: string): string | null {
  try {
    if (!NodeFS.lstatSync(filePath).isFile()) return null;
    return NodeFS.readFileSync(filePath, "utf8");
  } catch {
    return null;
  }
}

const RAM_SECRETS_TOP_LEVEL_FILES = ["env.sh", "env.json", "env.dotenv"] as const;

interface ProjectedRamSecretsSnapshot {
  readonly gen: string;
  readonly files: ReadonlyMap<string, string>;
}

/**
 * Reads live Bitwarden RAM secrets from `secretsDir` (default `/run/t4-secrets`) when
 * `${secretsDir}/gen` is present. Follows ONLY the `files -> .rev-N/files` root symlink
 * inside `secretsDir`, skips `client.token` and `private/plaud` paths, and places `"gen"`
 * last so downstream writers bump generation after all secret files land.
 */
function collectProjectedRamSecrets(secretsDir: string): ProjectedRamSecretsSnapshot | null {
  const genPath = NodePath.join(secretsDir, "gen");
  for (let attempt = 0; attempt < 3; attempt++) {
    const genBefore = readRegularFileText(genPath);
    if (genBefore === null) return null;

    const files = new Map<string, string>();
    for (const rel of RAM_SECRETS_TOP_LEVEL_FILES) {
      const text = readRegularFileText(NodePath.join(secretsDir, rel));
      if (text !== null) files.set(rel, text);
    }

    const awsDir = NodePath.join(secretsDir, "aws");
    try {
      if (NodeFS.lstatSync(awsDir).isDirectory()) {
        const awsCreds = readRegularFileText(NodePath.join(awsDir, "credentials"));
        if (awsCreds !== null) files.set("aws/credentials", awsCreds);
      }
    } catch {
      // Optional aws/credentials absent.
    }

    const filesRoot = NodePath.join(secretsDir, "files");
    try {
      if (NodeFS.statSync(filesRoot).isDirectory()) {
        const realSecretsRoot = NodeFS.realpathSync(secretsDir);
        const realFilesRoot = NodeFS.realpathSync(filesRoot);
        if (
          realFilesRoot === realSecretsRoot ||
          realFilesRoot.startsWith(`${realSecretsRoot}${NodePath.sep}`)
        ) {
          const walkFiles = (dir: string, relPrefix: string) => {
            let entries: NodeFS.Dirent[];
            try {
              entries = NodeFS.readdirSync(dir, { withFileTypes: true }).toSorted((a, b) =>
                a.name.localeCompare(b.name),
              );
            } catch {
              return;
            }
            for (const entry of entries) {
              if (entry.isSymbolicLink()) continue;
              const rel = relPrefix ? `${relPrefix}/${entry.name}` : entry.name;
              if (isPlaudPath(rel) || isBrokerClientTokenPath(rel)) continue;
              const full = NodePath.join(dir, entry.name);
              try {
                const st = NodeFS.lstatSync(full);
                if (st.isSymbolicLink()) continue;
                if (st.isDirectory()) {
                  walkFiles(full, rel);
                } else if (st.isFile()) {
                  const text = readOptionalText(full);
                  if (text !== null) files.set(`files/${rel}`, text);
                }
              } catch {
                // Ignore transient/unreadable entry.
              }
            }
          };
          walkFiles(realFilesRoot, "");
        }
      }
    } catch {
      // Optional files/ tree absent or dangling symlink.
    }

    files.set("gen", genBefore);
    const genAfter = readRegularFileText(genPath);
    if (genAfter === genBefore) {
      return { gen: genBefore, files };
    }
    if (attempt === 2) {
      if (genAfter === null) return null;
      files.set("gen", genAfter);
      return { gen: genAfter, files };
    }
  }
  return null;
}

const CLIENT_BUNDLE_ROOT_FILES = [
  "AGENTS.md",
  "skills-allow-shadow",
  "skills-shared",
  "ui-proof.json",
] as const;

interface SafeClientBundleEntries {
  readonly fingerprint: string;
  readonly relPaths: ReadonlyArray<string>;
}

/**
 * Collects the strict non-secret `/client/` allowlist (`CLIENT_BUNDLE_ROOT_FILES`
 * and regular files recursively under `skills/`, excluding symlinks, `.env*`, and
 * `private/plaud`). Never touches `home/`, `backups/`, `session-relay/`, `.env*`, or `secrets`.
 */
function collectSafeClientBundleEntries(clientDir: string): SafeClientBundleEntries | null {
  try {
    if (!NodeFS.existsSync(clientDir) || !NodeFS.statSync(clientDir).isDirectory()) {
      return null;
    }
  } catch {
    return null;
  }

  const relPaths: Array<string> = [];
  const hash = NodeCrypto.createHash("sha256");
  let hashedContentBytes = 0;

  const recordRegularFile = (rel: string, full: string) => {
    let st: NodeFS.Stats;
    try {
      st = NodeFS.lstatSync(full);
    } catch {
      return;
    }
    if (!st.isFile()) return;
    relPaths.push(rel);
    hash.update(`F:${rel}:${st.size}:${Math.trunc(st.mtimeMs)}\0`);
    if (hashedContentBytes + st.size <= MAX_BUNDLE_BYTES) {
      const bytes = readOptionalBytes(full);
      if (bytes !== null) {
        hashedContentBytes += bytes.byteLength;
        hash.update(bytes);
        hash.update("\0");
      }
    }
  };

  for (const name of CLIENT_BUNDLE_ROOT_FILES) {
    recordRegularFile(name, NodePath.join(clientDir, name));
  }

  const skillsDir = NodePath.join(clientDir, "skills");
  try {
    if (NodeFS.lstatSync(skillsDir).isDirectory()) {
      const walkSkills = (dir: string, relPrefix: string) => {
        let entries: NodeFS.Dirent[];
        try {
          entries = NodeFS.readdirSync(dir, { withFileTypes: true }).toSorted((a, b) =>
            a.name.localeCompare(b.name),
          );
        } catch {
          return;
        }
        for (const entry of entries) {
          if (entry.isSymbolicLink()) continue;
          if (entry.name.toLowerCase().startsWith(".env")) continue;
          const rel = `${relPrefix}/${entry.name}`;
          if (isPlaudPath(rel)) continue;
          const full = NodePath.join(dir, entry.name);
          try {
            const st = NodeFS.lstatSync(full);
            if (st.isSymbolicLink()) continue;
            if (st.isDirectory()) {
              hash.update(`D:${rel}\0`);
              walkSkills(full, rel);
            } else if (st.isFile()) {
              recordRegularFile(rel, full);
            }
          } catch {
            // Ignore unreadable entry.
          }
        }
      };
      walkSkills(skillsDir, "skills");
    }
  } catch {
    // Optional skills/ directory absent.
  }

  if (relPaths.length === 0) return null;
  return { fingerprint: hash.digest("hex"), relPaths };
}

// Explicit uploads/plaud still block .env and private key material while allowing names like password-reset-ui.png.
const UPLOAD_FORBIDDEN_BASENAME_RE =
  /(^|\.)env($|\.)|\.(pem|key|p12|pfx|jks|keystore|gpg|asc|ovpn|kdbx)$|^id_(rsa|dsa|ecdsa|ed25519)/i;

function classifyControlPlaneArtifactRelPath(normRel: string): ControlPlaneArtifactKind {
  const first = normRel.split("/")[0];
  return first === "uploads" || first === "plaud" ? "upload_or_plaud" : "general";
}

function isSafeUploadOrPlaudArtifactPath(normRel: string): boolean {
  if (!normRel || /[\0\r\n]/.test(normRel)) return false;
  const segments = normRel.split("/").filter(Boolean);
  if (segments.length < 2) return false;

  for (let i = 0; i < segments.length; i += 1) {
    const seg = segments[i]!;
    if (isUnsafeArtifactSegment(seg)) return false;
    const prev = i > 0 ? segments[i - 1] : undefined;
    if (i < segments.length - 1 && isExcludedArtifactDir(seg, prev)) return false;
    if (
      prev !== undefined &&
      (seg.trim().toLowerCase() === "plaud" || seg.toLowerCase() === "plaud") &&
      (prev.toLowerCase() === "private" || prev.trim().toLowerCase() === "private")
    ) {
      return false;
    }
  }

  const base = segments.at(-1) ?? "";
  const baseTrimmed = base.trim();
  return (
    Boolean(baseTrimmed) &&
    base !== ".env" &&
    baseTrimmed !== ".env" &&
    !UPLOAD_FORBIDDEN_BASENAME_RE.test(base) &&
    !UPLOAD_FORBIDDEN_BASENAME_RE.test(baseTrimmed)
  );
}

async function isRegularNonSymlinkLocalFile(filePath: string): Promise<boolean> {
  try {
    const st = await NodeFS.promises.lstat(filePath);
    return !st.isSymbolicLink() && st.isFile();
  } catch {
    return false;
  }
}

async function validateControlPlaneArtifactPath(
  homeDir: string,
  rawRelPath: string,
): Promise<ValidatedControlPlaneArtifact | null> {
  if (!rawRelPath || /[\0\r\n]/.test(rawRelPath)) return null;
  const normRel = normalizeSafeRelPath(rawRelPath);
  if (normRel === null) return null;

  const kind = classifyControlPlaneArtifactRelPath(normRel);
  if (kind === "upload_or_plaud") {
    if (!isSafeUploadOrPlaudArtifactPath(normRel)) return null;
  } else if (normalizeSafeArtifactRelPath(normRel) === null) {
    return null;
  }

  const resolvedHome = NodePath.resolve(homeDir);
  const artifactsRoot = NodePath.resolve(resolvedHome, "artifacts");
  let realArtifactsRoot: string;
  try {
    if (!(await NodeFS.promises.stat(artifactsRoot)).isDirectory()) return null;
    realArtifactsRoot = await NodeFS.promises.realpath(artifactsRoot);
  } catch {
    return null;
  }

  const segments = normRel.split("/");
  let cur = artifactsRoot;
  let finalStat: NodeFS.Stats | null = null;
  for (let i = 0; i < segments.length; i += 1) {
    const seg = segments[i]!;
    cur = NodePath.join(cur, seg);
    let st: NodeFS.Stats;
    try {
      st = await NodeFS.promises.lstat(cur);
    } catch {
      return null;
    }
    if (st.isSymbolicLink()) return null;
    if (i < segments.length - 1) {
      if (!st.isDirectory()) return null;
    } else {
      if (!st.isFile()) return null;
      finalStat = st;
    }
  }
  if (finalStat === null) return null;

  let realTarget: string;
  try {
    realTarget = await NodeFS.promises.realpath(cur);
  } catch {
    return null;
  }
  if (
    realTarget === realArtifactsRoot ||
    !realTarget.startsWith(`${realArtifactsRoot}${NodePath.sep}`)
  ) {
    return null;
  }

  const remotePath = NodePath.posix.join(resolvedHome.replaceAll("\\", "/"), "artifacts", normRel);
  return {
    relPath: normRel,
    localPath: cur,
    remotePath,
    kind,
    size: finalStat.size,
    mtimeMs: finalStat.mtimeMs,
  };
}

function tryDecodeUriComponentSafe(value: string): string | null {
  try {
    return decodeURIComponent(value);
  } catch {
    return null;
  }
}

function isValidPathBoundaryBefore(line: string, index: number): boolean {
  if (index <= 0) return true;
  const prev = line[index - 1]!;
  return /[\s(<`"'[:=,;{|*>_]/.test(prev);
}

function isValidFileEndBoundary(rest: string, endPos: number): boolean {
  if (endPos >= rest.length) return true;
  const ch = rest[endPos]!;
  if (/[\s)>`"'\],;|}#*_]/.test(ch)) return true;
  if (ch === ":" && /^:\d+(?::\d+)?(?=$|[\s)>`"'\],;|}#*_])/.test(rest.slice(endPos))) {
    return true;
  }
  if (ch === ".") {
    let next = endPos + 1;
    while (next < rest.length && rest[next] === ".") next += 1;
    if (next >= rest.length) return true;
    return /[\s)>`"'\],;|}#*_]/.test(rest[next]!);
  }
  if (ch === ":" || ch === "!" || ch === "?") {
    if (endPos + 1 >= rest.length) return true;
    return /[\s)>`"'\],;|}#*_]/.test(rest[endPos + 1]!);
  }
  return false;
}

/**
 * Matches `entryName` against `rest` starting at `pos`, optionally decoding `%XX` UTF-8
 * percent-encoded sequences (including `%20`, `%28`, `%29`). Returns consumed raw length or null.
 */
function matchSegmentAgainstText(
  rest: string,
  pos: number,
  entryName: string,
  allowPercentDecode: boolean,
): number | null {
  if (rest.startsWith(entryName, pos)) {
    return entryName.length;
  }
  if (!allowPercentDecode || !rest.includes("%", pos)) {
    return null;
  }
  let rawIdx = pos;
  let targetIdx = 0;
  while (targetIdx < entryName.length && rawIdx < rest.length) {
    if (
      rest[rawIdx] === "%" &&
      rawIdx + 2 < rest.length &&
      /^[0-9a-fA-F]{2}$/.test(rest.slice(rawIdx + 1, rawIdx + 3))
    ) {
      const hexBytes: Array<number> = [];
      while (
        rawIdx + 2 < rest.length &&
        rest[rawIdx] === "%" &&
        /^[0-9a-fA-F]{2}$/.test(rest.slice(rawIdx + 1, rawIdx + 3))
      ) {
        hexBytes.push(Number.parseInt(rest.slice(rawIdx + 1, rawIdx + 3), 16));
        rawIdx += 3;
      }
      const decoded = Buffer.from(hexBytes).toString("utf8");
      if (!entryName.startsWith(decoded, targetIdx)) {
        return null;
      }
      targetIdx += decoded.length;
    } else {
      if (rest[rawIdx] !== entryName[targetIdx]) {
        return null;
      }
      rawIdx += 1;
      targetIdx += 1;
    }
  }
  return targetIdx === entryName.length ? rawIdx - pos : null;
}

function extractDelimitedCandidate(
  line: string,
  prefixStart: number,
  relStart: number,
): string | null {
  if (prefixStart <= 0) return null;
  const open = line[prefixStart - 1]!;
  if (open === "<") {
    const closeIdx = line.indexOf(">", relStart);
    return closeIdx === -1 ? null : line.slice(relStart, closeIdx);
  }
  if (open === "`" || open === '"' || open === "'") {
    const closeIdx = line.indexOf(open, relStart);
    return closeIdx === -1 ? null : line.slice(relStart, closeIdx);
  }
  if (open === "(") {
    let depth = 1;
    for (let i = relStart; i < line.length; i += 1) {
      const ch = line[i]!;
      if (ch === "(") depth += 1;
      else if (ch === ")") {
        depth -= 1;
        if (depth === 0) return line.slice(relStart, i);
      }
    }
  }
  return null;
}

/**
 * Extracts and verifies control-plane `~/artifacts/...`, `<homeDir>/artifacts/...`, and
 * `file://<homeDir>/artifacts/...` file references from inbound text(s). Supports Markdown links
 * (balanced parens and `<...>`), backticks, quotes, bullet lists, inline prose, and filenames with
 * spaces/parentheses by longest-prefix matching against real directory entries on disk.
 */
export async function extractControlPlaneArtifactPaths(
  texts: ReadonlyArray<string>,
  homeDir: string,
): Promise<ReadonlyArray<ValidatedControlPlaneArtifact>> {
  if (!texts.some((text) => text.includes("/artifacts/"))) {
    return [];
  }
  const resolvedHome = NodePath.resolve(homeDir);
  const artifactsRoot = NodePath.resolve(resolvedHome, "artifacts");
  try {
    if (!(await NodeFS.promises.stat(artifactsRoot)).isDirectory()) return [];
  } catch {
    return [];
  }

  const artifactsPosix = `${resolvedHome.replaceAll("\\", "/")}/artifacts/`;
  const filePrefix = `file://${artifactsPosix}`;
  const tildePrefix = "~/artifacts/";

  interface CachedEntry {
    readonly name: string;
    readonly isDir: boolean;
    readonly isFile: boolean;
  }
  const dirCache = new Map<string, ReadonlyArray<CachedEntry>>();
  const readEntries = async (dir: string): Promise<ReadonlyArray<CachedEntry>> => {
    const cached = dirCache.get(dir);
    if (cached !== undefined) return cached;
    let out: Array<CachedEntry> = [];
    try {
      // Waits for the folder's lock, which another program holds while it waits for the disk (AI-937).
      const dirents = await NodeFS.promises.readdir(dir, { withFileTypes: true });
      for (const entry of dirents) {
        if (entry.isSymbolicLink() || isUnsafeArtifactSegment(entry.name)) continue;
        if (entry.isDirectory() || entry.isFile()) {
          out.push({ name: entry.name, isDir: entry.isDirectory(), isFile: entry.isFile() });
        }
      }
      out.sort((a, b) => b.name.length - a.name.length || a.name.localeCompare(b.name));
    } catch {
      out = [];
    }
    dirCache.set(dir, out);
    return out;
  };

  const MAX_WALK_DEPTH = 24;
  const walkRealFsPrefix = (
    rest: string,
    allowPercentDecode: boolean,
  ): Promise<ValidatedControlPlaneArtifact | null> => {
    const walk = async (
      curDir: string,
      pos: number,
      segments: ReadonlyArray<string>,
      depth: number,
    ): Promise<ValidatedControlPlaneArtifact | null> => {
      if (depth >= MAX_WALK_DEPTH || pos >= rest.length) return null;
      const entries = await readEntries(curDir);
      for (const entry of entries) {
        const consumed = matchSegmentAgainstText(rest, pos, entry.name, allowPercentDecode);
        if (consumed === null) continue;
        const nextPos = pos + consumed;
        if (entry.isDir) {
          if (rest[nextPos] !== "/") continue;
          const nested = await walk(
            NodePath.join(curDir, entry.name),
            nextPos + 1,
            [...segments, entry.name],
            depth + 1,
          );
          if (nested !== null) return nested;
        } else if (entry.isFile) {
          if (!isValidFileEndBoundary(rest, nextPos)) continue;
          const relPath = [...segments, entry.name].join("/");
          const validated = await validateControlPlaneArtifactPath(homeDir, relPath);
          if (validated !== null) return validated;
        }
      }
      return null;
    };
    return walk(artifactsRoot, 0, [], 0);
  };

  const tryValidateCandidateVariants = async (
    rawCandidate: string,
    isFileUrl: boolean,
  ): Promise<ValidatedControlPlaneArtifact | null> => {
    const candidates = new Set<string>();
    const addVariant = (value: string) => {
      const trimmed = value.trim();
      if (!trimmed) return;
      candidates.add(trimmed);
      // Strip optional Markdown link title (`path "title"` / `path 'title'`).
      const titleStripped = trimmed.replace(/\s+(?:"[^"]*"|'[^']*')$/, "");
      if (titleStripped !== trimmed) candidates.add(titleStripped);
      // Strip optional URL fragment/query (`#L10`, `#page=2`, `?download=1`) if raw doesn't match.
      const hashIdx = trimmed.indexOf("#");
      if (hashIdx > 0) candidates.add(trimmed.slice(0, hashIdx));
      if (isFileUrl) {
        const qIdx = trimmed.indexOf("?");
        if (qIdx > 0) candidates.add(trimmed.slice(0, qIdx));
      }
    };
    addVariant(rawCandidate);
    if (rawCandidate.includes("%")) {
      const decoded = tryDecodeUriComponentSafe(rawCandidate);
      if (decoded !== null) addVariant(decoded);
    }
    for (const candidate of candidates) {
      const validated = await validateControlPlaneArtifactPath(homeDir, candidate);
      if (validated !== null) return validated;
    }
    return null;
  };

  const seenRelPaths = new Set<string>();
  const results: Array<ValidatedControlPlaneArtifact> = [];

  for (const text of texts) {
    if (!text.includes("/artifacts/")) continue;
    const lines = text.split(/\r?\n/);
    for (const line of lines) {
      if (!line.includes("/artifacts/")) continue;

      const matches: Array<{
        readonly prefixStart: number;
        readonly relStart: number;
        readonly isFileUrl: boolean;
      }> = [];

      let idx = 0;
      while ((idx = line.indexOf(filePrefix, idx)) !== -1) {
        if (isValidPathBoundaryBefore(line, idx)) {
          matches.push({
            prefixStart: idx,
            relStart: idx + filePrefix.length,
            isFileUrl: true,
          });
        }
        idx += filePrefix.length;
      }

      idx = 0;
      while ((idx = line.indexOf(artifactsPosix, idx)) !== -1) {
        const precededByFileScheme = idx >= 7 && line.slice(idx - 7, idx) === "file://";
        if (!precededByFileScheme && isValidPathBoundaryBefore(line, idx)) {
          matches.push({
            prefixStart: idx,
            relStart: idx + artifactsPosix.length,
            isFileUrl: false,
          });
        }
        idx += artifactsPosix.length;
      }

      idx = 0;
      while ((idx = line.indexOf(tildePrefix, idx)) !== -1) {
        if (isValidPathBoundaryBefore(line, idx)) {
          matches.push({
            prefixStart: idx,
            relStart: idx + tildePrefix.length,
            isFileUrl: false,
          });
        }
        idx += tildePrefix.length;
      }

      matches.sort((a, b) => a.prefixStart - b.prefixStart);
      for (const match of matches) {
        let validated: ValidatedControlPlaneArtifact | null = null;
        const delimited = extractDelimitedCandidate(line, match.prefixStart, match.relStart);
        if (delimited !== null) {
          validated = await tryValidateCandidateVariants(delimited, match.isFileUrl);
        }
        if (validated === null) {
          const rest = line.slice(match.relStart);
          validated = await walkRealFsPrefix(rest, match.isFileUrl || rest.includes("%"));
        }
        if (validated !== null && !seenRelPaths.has(validated.relPath)) {
          seenRelPaths.add(validated.relPath);
          results.push(validated);
        }
      }
    }
  }

  return results;
}

export function formatArtifactStagingNotes(result: StageReferencedArtifactsResult): string | null {
  const lines: Array<string> = [];
  for (const failure of result.failed) {
    lines.push(`- Failed to stage ${failure.path}: ${failure.reason}`);
  }
  for (const divergedPath of result.diverged) {
    lines.push(
      `- Kept existing Session Box copy of ${divergedPath} (differs from control-plane copy; not overwritten)`,
    );
  }
  if (lines.length === 0) return null;
  return `[Session Box artifact staging notice]\n${lines.join("\n")}`;
}

function isExcludedDefaultsRelPath(rel: string): boolean {
  return (
    // mserv's Python rewrites these at any time; they would look like a changed folder.
    NodePath.basename(rel) === "__pycache__" ||
    rel === ".git" ||
    rel.startsWith(".git/") ||
    rel === ".env" ||
    rel.startsWith(".env.") ||
    rel === "private/plaud" ||
    rel.startsWith("private/plaud/")
  );
}

async function computeDefaultsFingerprint(rootDir: string): Promise<string | null> {
  try {
    if (!(await NodeFS.promises.stat(rootDir)).isDirectory()) {
      return null;
    }
  } catch {
    return null;
  }
  const hash = NodeCrypto.createHash("sha256");
  const entries = await listTree(rootDir, {
    skips: (_entry, rel) => isExcludedDefaultsRelPath(rel),
  });
  for (const entry of entries) {
    if (entry.kind === "link") hash.update(`L:${entry.rel}:${entry.target}\0`);
    else if (entry.kind === "folder") hash.update(`D:${entry.rel}\0`);
    else hash.update(`F:${entry.rel}:${entry.size}:${Math.trunc(entry.mtimeMs)}\0`);
  }
  return hash.digest("hex");
}

function readAntigravityToken(env: NodeJS.ProcessEnv, homeDir: string): string | null {
  const candidates = [
    env.T4_ANTIGRAVITY_OAUTH_TOKEN_FILE?.trim(),
    env.T4_ANTIGRAVITY_SHARED_LOGIN?.trim(),
    NodePath.join(homeDir, ".config", "antigravity", "oauth-token"),
  ].filter((p): p is string => Boolean(p && p.length > 0));
  for (const filePath of candidates) {
    const text = readOptionalText(filePath)?.trim();
    if (text) return text;
  }
  return null;
}

interface CodexAccountFileSpec {
  readonly key: string;
  readonly authPath: string;
}

function discoverCodexAccountFiles(
  env: NodeJS.ProcessEnv,
  homeDir: string,
): {
  readonly fleetJsonPath: string | null;
  readonly extraAccountsPath: string | null;
  readonly accounts: ReadonlyArray<CodexAccountFileSpec>;
} {
  const sharedHome = env.T4_CODEX_SHARED_HOME?.trim() || NodePath.join(homeDir, ".codex");
  const defaultFleet = NodePath.join(sharedHome, "t4-accounts", "fleet.json");
  const envAccountsFile = env.T4_CODEX_ACCOUNTS_FILE?.trim() || null;
  const envCodexAccounts = env.T4_CODEX_ACCOUNTS?.trim() || null;
  const listFile =
    envAccountsFile ?? envCodexAccounts ?? (NodeFS.existsSync(defaultFleet) ? defaultFleet : null);
  const extraAccountsPath =
    envAccountsFile !== null && envCodexAccounts !== null && envCodexAccounts !== envAccountsFile
      ? envCodexAccounts
      : null;
  const accounts: Array<CodexAccountFileSpec> = [];
  const seen = new Set<string>();
  if (listFile && NodeFS.existsSync(listFile)) {
    try {
      const parsed = JSON.parse(NodeFS.readFileSync(listFile, "utf8")) as { accounts?: unknown };
      if (Array.isArray(parsed.accounts)) {
        for (const item of parsed.accounts) {
          const entry = item as { key?: unknown; home?: unknown };
          const key = typeof entry.key === "string" ? entry.key.trim() : "";
          if (!key || seen.has(key)) continue;
          seen.add(key);
          if (key === "main") {
            accounts.push({ key: "main", authPath: NodePath.join(sharedHome, "auth.json") });
          } else if (typeof entry.home === "string" && entry.home.trim().length > 0) {
            accounts.push({ key, authPath: NodePath.join(entry.home.trim(), "auth.json") });
          }
        }
      }
    } catch {
      // Ignore unreadable fleet.json.
    }
  }
  if (!seen.has("main")) {
    const mainAuth = NodePath.join(sharedHome, "auth.json");
    if (NodeFS.existsSync(mainAuth)) {
      accounts.push({ key: "main", authPath: mainAuth });
    }
  }
  return { fleetJsonPath: listFile, extraAccountsPath, accounts };
}

function discoverClaudeAccountFiles(env: NodeJS.ProcessEnv): ReadonlyArray<{
  readonly key: string;
  readonly file: string;
}> {
  const out: Array<{ readonly key: string; readonly file: string }> = [];
  const seen = new Set<string>();
  const listFile = env.T4_CLAUDE_ACCOUNTS_FILE?.trim();
  if (listFile && NodeFS.existsSync(listFile)) {
    try {
      const parsed = JSON.parse(NodeFS.readFileSync(listFile, "utf8")) as { accounts?: unknown };
      if (Array.isArray(parsed.accounts)) {
        for (const item of parsed.accounts) {
          const entry = item as { key?: unknown; file?: unknown };
          const key = typeof entry.key === "string" ? entry.key.trim() : "";
          const file = typeof entry.file === "string" ? entry.file.trim() : "";
          if (key && file && !seen.has(key)) {
            seen.add(key);
            out.push({ key, file });
          }
        }
      }
    } catch {
      // Ignore unreadable list.
    }
  }
  const csv = env.T4_CLAUDE_ACCOUNTS?.trim();
  if (csv) {
    for (const rawFile of csv
      .split(",")
      .map((s) => s.trim())
      .filter(Boolean)) {
      const key = NodePath.basename(rawFile).replace(/\.[^.]*$/, "");
      if (key && !seen.has(key)) {
        seen.add(key);
        out.push({ key, file: rawFile });
      }
    }
  }
  return out;
}

function readOptionalText(filePath: string): string | null {
  try {
    return NodeFS.readFileSync(filePath, "utf8");
  } catch {
    return null;
  }
}

function readOptionalBytes(filePath: string): Buffer | null {
  try {
    if (!NodeFS.existsSync(filePath)) return null;
    return NodeFS.readFileSync(filePath);
  } catch {
    return null;
  }
}

function tryRemoveFileSync(filePath: string): boolean {
  try {
    if (NodeFS.existsSync(filePath)) {
      NodeFS.rmSync(filePath, { force: true });
    }
    return true;
  } catch {
    return false;
  }
}

function parseJsonObjectResult(raw: string):
  | { readonly ok: true; readonly value: Record<string, unknown> }
  | {
      readonly ok: false;
      readonly reason: "invalid_json" | "not_object";
      readonly cause?: unknown;
    } {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch (cause) {
    return { ok: false, reason: "invalid_json", cause };
  }
  if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
    return { ok: false, reason: "not_object" };
  }
  return { ok: true, value: parsed as Record<string, unknown> };
}

/** How many files from the front fit `maxBytes` in a tar even if none of them compresses. */
function countFittingUncompressed(files: ReadonlyArray<HomeFileEntry>, maxBytes: number): number {
  let bytes = 0;
  const end = files.findIndex((file) => (bytes += file.size + 1024) > maxBytes);
  return end === -1 ? files.length : end;
}

const pathExists = (path: string): Promise<boolean> =>
  NodeFS.promises.access(path).then(
    () => true,
    () => false,
  );

async function persistCollectedMediaFile(
  imagesDir: string,
  file: {
    readonly fileName: string;
    readonly contentB64: string;
    readonly sha256: string;
  },
): Promise<string | null> {
  try {
    const bytes = Buffer.from(file.contentB64, "base64");
    const sha = file.sha256 || sha256Hex(bytes);
    const safeName = NodePath.basename(file.fileName);
    const dest = NodePath.join(imagesDir, `${sha.slice(0, 10)}-${safeName}`);
    await inFileTurn(dest, async () => {
      if (!(await pathExists(dest))) await writeFileAtomically(dest, bytes);
    });
    return dest;
  } catch {
    return null;
  }
}

function collectFilesRecursively(rootDir: string, relPrefix: string): Array<string> {
  const results: Array<string> = [];
  if (!NodeFS.existsSync(rootDir)) return results;
  const walk = (dir: string, rel: string) => {
    let entries: NodeFS.Dirent[];
    try {
      entries = NodeFS.readdirSync(dir, { withFileTypes: true });
    } catch {
      return;
    }
    for (const entry of entries) {
      if (entry.isSymbolicLink()) continue;
      const childPath = NodePath.join(dir, entry.name);
      const childRel = rel ? `${rel}/${entry.name}` : entry.name;
      if (entry.isDirectory()) {
        walk(childPath, childRel);
      } else if (entry.isFile() && !SECRET_NAME_RE.test(childRel)) {
        results.push(childRel);
      }
    }
  };
  walk(rootDir, relPrefix);
  return results;
}

function extractImageLinks(text: string, worktreePath: string): ReadonlyArray<string> {
  const found = new Set<string>();
  const re = /!\[[^\]]*\]\(<?(\/[^)\s>]+?\.(?:png|jpe?g|gif|webp|svg))>?\)/gi;
  const normWt = worktreePath.endsWith("/") ? worktreePath : `${worktreePath}/`;
  let match: RegExpExecArray | null;
  while ((match = re.exec(text)) !== null) {
    const candidate = match[1]!;
    if (candidate.startsWith("/tmp/") || candidate.startsWith(normWt)) {
      found.add(candidate);
    }
  }
  return [...found];
}

export class T4SessionBoxManager extends Context.Service<
  T4SessionBoxManager,
  {
    readonly getConfig: () => SessionBoxConfig;
    readonly isProjectOptedIn: (project: {
      readonly id: string;
      readonly title?: string | null;
      readonly workspaceRoot?: string | null;
    }) => boolean;
    readonly getBoxById: (boxId: string) => Effect.Effect<T4SessionBoxRow | null>;
    readonly getBoxForThread: (threadId: string) => Effect.Effect<T4SessionBoxRow | null>;
    readonly getBoxForPath: (targetPath: string) => Effect.Effect<T4SessionBoxRow | null>;
    readonly listBoxes: (options?: {
      readonly includeTerminated?: boolean;
    }) => Effect.Effect<ReadonlyArray<T4SessionBoxRow>>;
    readonly listPreviewPorts: () => Effect.Effect<ReadonlyArray<T4PreviewPortRow>>;
    /** Provisions a new Session Box record for a `worktree` launch on an opted-in project. */
    readonly provisionBoxForThread: (input: {
      readonly threadId: string;
      readonly projectId: string;
      readonly slug: string;
      readonly branch: string | null;
      readonly worktreePath?: string;
      readonly repoName?: string;
    }) => Effect.Effect<ReadySessionBox, T4SessionBoxError>;
    /** Migrates an idle local-worktree thread onto an EC2 Session Box (fail-closed with full rollback). */
    readonly migrateLocalThread: (
      input: MigrateLocalThreadInput,
    ) => Effect.Effect<MigrateLocalThreadResult, T4SessionBoxError>;
    /** Attaches an `existing_worktree` / child thread to an owning Session Box (refcounted). */
    readonly attachThreadToWorktree: (input: {
      readonly threadId: string;
      readonly worktreePath: string;
    }) => Effect.Effect<T4SessionBoxRow | null>;
    readonly detachThread: (threadId: string) => Effect.Effect<void>;
    /** Ensures box is running & bootstrapped (`running` <5ms, `stopped` wake, `hibernated` launch+hydrate). */
    readonly ensureBoxReady: (
      threadOrBoxId: string,
      options?: {
        readonly onStatus?: (status: string) => Effect.Effect<void>;
        readonly touchActivity?: boolean;
        /**
         * With every place taken, a session keeps its place in the queue until it has a box. Anything
         * else that wants the box gives up after a minute.
         */
        readonly waitUntilFree?: boolean;
      },
    ) => Effect.Effect<ReadySessionBox, T4SessionBoxError>;
    /** Builds transport target for an already-running box without waking it. */
    readonly targetForRunningBox: (box: T4SessionBoxRow) => SessionBoxTarget | null;
    readonly touchActivity: (boxId: string) => Effect.Effect<void>;
    /** Marks every running box active now whose own or attached thread is working. */
    readonly markWorkingBoxes: (
      isThreadActive: (threadId: string) => Effect.Effect<boolean>,
    ) => Effect.Effect<void>;
    readonly setSessionMetadata: (
      threadId: string,
      meta: SessionBoxProviderMetadata,
    ) => Effect.Effect<void>;
    readonly setThreadActivityChecker: (
      fn: ((threadId: string) => Effect.Effect<boolean>) | null,
    ) => void;
    /** Closes the idle agents on a box, so it can stop early for a session that waits (AI-844). */
    readonly setIdleAgentCloser: (fn: (boxId: string) => Effect.Effect<void>) => void;
    /** Reads the conversations of a box's open helpers, so the saved copy keeps them (AI-914). */
    readonly setConversationReader: (
      fn: (box: T4SessionBoxRow) => Effect.Effect<ReadonlyArray<SessionBoxConversation>>,
    ) => void;
    /** Reads what a thread's project runs in a new worktree, or null for none (AI-940). */
    readonly setSetupCommandReader: (
      fn: (threadId: string) => Effect.Effect<string | null>,
    ) => void;
    readonly updateCachedGitStatus: (boxId: string, statusJson: string) => Effect.Effect<void>;
    readonly getCachedGitStatus: (worktreePath: string) => Effect.Effect<string | null>;
    /** Acquires an active-process refcount token so reaper never stops the box mid-operation. */
    readonly withActiveRef: <A, E, R>(
      boxId: string,
      effect: Effect.Effect<A, E, R>,
    ) => Effect.Effect<A, E, R>;
    readonly runCommand: (
      boxIdOrThreadId: string,
      input: {
        readonly command: string;
        readonly args: ReadonlyArray<string>;
        readonly cwd: string;
        readonly env?: Record<string, string>;
        readonly cgroup: "ai-cli" | "work";
        readonly stdin?: string | Uint8Array;
        readonly timeoutMs?: number;
        readonly maxOutputBytes?: number;
        readonly onStdoutChunk?: (chunk: Uint8Array) => void;
        readonly onSpawn?: () => void;
        /** When false, refuses to wake a stopped/hibernated box (returns null). */
        readonly wakeIfStopped?: boolean;
        /** Defaults to `true` when waking, or `false` when `wakeIfStopped === false`. */
        readonly touchActivity?: boolean;
        /**
         * AI-823: interruption and the time limit stop the process with SIGTERM and wait for it to
         * end, SIGKILL after this long. Without it an interrupted command runs on unobserved.
         */
        readonly stopGraceMs?: number;
      },
    ) => Effect.Effect<RemoteCommandRunResult | null, T4SessionBoxError>;
    readonly spawnNodeChildProcess: (
      ready: ReadySessionBox,
      request: RemoteProcSpawnRequest,
      signal?: AbortSignal,
    ) => ReturnType<typeof spawnRemoteNodeChildProcess>;
    readonly spawnEffectHandle: (
      ready: ReadySessionBox,
      request: RemoteProcSpawnRequest & { readonly touchActivity?: boolean },
      options?: { readonly touchActivity?: boolean },
    ) => ReturnType<typeof spawnRemoteEffectHandle>;
    readonly spawnPtyProcess: (
      ready: ReadySessionBox,
      input: Parameters<typeof spawnRemotePtyProcess>[1],
    ) => ReturnType<typeof spawnRemotePtyProcess>;
    readonly fsStat: (
      box: T4SessionBoxRow,
      absPath: string,
      options?: { readonly wakeIfStopped?: boolean; readonly touchActivity?: boolean },
    ) => Effect.Effect<RemoteFsStatResponse | null, T4SessionBoxError>;
    readonly fsList: (
      box: T4SessionBoxRow,
      absPath: string,
      options?: { readonly wakeIfStopped?: boolean; readonly touchActivity?: boolean },
    ) => Effect.Effect<ReadonlyArray<RemoteFsListEntry> | null, T4SessionBoxError>;
    readonly fsRead: (
      box: T4SessionBoxRow,
      input: { readonly path: string; readonly offset?: number; readonly maxBytes?: number },
      options?: { readonly wakeIfStopped?: boolean; readonly touchActivity?: boolean },
    ) => Effect.Effect<RemoteFsReadResult | null, T4SessionBoxError>;
    readonly fsWrite: (
      box: T4SessionBoxRow,
      input: {
        readonly path: string;
        readonly content: Buffer | Uint8Array | string;
        readonly mode?: number;
      },
      /** With `wakeIfStopped: false` a box that is not running fails the write. */
      options?: { readonly wakeIfStopped?: boolean },
    ) => Effect.Effect<{ readonly ok: boolean; readonly size: number }, T4SessionBoxError>;
    readonly fsRm: (
      box: T4SessionBoxRow,
      input: { readonly path: string; readonly recursive?: boolean },
    ) => Effect.Effect<{ readonly ok: boolean; readonly existed: boolean }, T4SessionBoxError>;
    readonly antigravityProbe: (
      box: T4SessionBoxRow,
      payload: {
        readonly profileDirectory: string;
        readonly paths: ReadonlyArray<RemoteAntigravityProbePath>;
      },
    ) => Effect.Effect<ReadonlyArray<RemoteAntigravityProbeResultItem> | null, T4SessionBoxError>;
    readonly syncCodexAuthFromBox: (
      input: CodexAuthSyncInput,
    ) => Effect.Effect<CodexAuthSyncResult, T4SessionBoxError>;
    readonly broadcastSecretsToRunningBoxes: (
      payload: RemoteSecretsSyncRequest,
      options?: { readonly excludeBoxId?: string | null },
    ) => Effect.Effect<number>;
    readonly pollCredentialChangesAndBroadcast: () => Effect.Effect<number>;
    /** Sends a changed `/defaults` or `/client` to running boxes; returns how many got something. */
    readonly syncDefaultsToRunningBoxes: () => Effect.Effect<number>;
    /**
     * Puts back preview routes the relay lost, and gives running boxes without preview ports a
     * pair. Returns how many boxes were told their ports.
     */
    readonly syncPreviewPorts: () => Effect.Effect<number>;
    /**
     * Looks again at running boxes that did not answer or are not set up: restarts the machine of an
     * agent that hangs, and sets up a box that restarted.
     */
    readonly checkTroubledBoxes: () => Effect.Effect<void>;
    readonly syncSharedHomeFromBox: (
      input: SharedHomeSyncInput,
    ) => Effect.Effect<SharedHomeSyncResult, T4SessionBoxError>;
    /** Hands files that came in on T3's own port to the thread that writes them (AI-923). */
    readonly takeBoxFiles: (
      route: BoxFileRoute,
      body: Uint8Array<ArrayBuffer>,
    ) => Effect.Effect<BoxFilesAnswer>;
    /**
     * Lets boxes send files to that thread itself. Gives the port, or null when it is not free. The
     * thread stops with the scope.
     */
    readonly openBoxFilesPort: (
      port: BoxFilesPort,
    ) => Effect.Effect<number | null, never, Scope.Scope>;
    readonly leasePreviewPorts: (
      input: PreviewPortLeaseInput,
    ) => Effect.Effect<PreviewPortLeaseResult, T4SessionBoxError>;
    readonly releasePreviewPorts: (
      boxId: string,
    ) => Effect.Effect<{ readonly ok: true; readonly released: number }, T4SessionBoxError>;
    readonly recordBoxEvent: (
      input: BoxEventInput,
    ) => Effect.Effect<
      { readonly ok: true; readonly box: T4SessionBoxRow | null },
      T4SessionBoxError
    >;
    readonly enqueueBoxEvent: (
      input: BoxEventInput,
    ) => Effect.Effect<{ readonly ok: true; readonly accepted: true }>;
    readonly drainBoxEvents: () => Effect.Effect<void>;
    readonly handleDevboxJob: (input: DevboxJobInput) => Effect.Effect<DevboxJobHttpResult>;
    readonly openDevboxJobFetch: (input: {
      readonly boxId: string;
      readonly jobId: string;
    }) => Effect.Effect<DevboxJobFetchResult>;
    readonly stopBox: (
      boxId: string,
      options?: {
        readonly force?: boolean;
        readonly closeIdlePtys?: boolean;
        readonly idleBeforeMs?: number;
        readonly isThreadActive?: (threadId: string) => Effect.Effect<boolean>;
      },
    ) => Effect.Effect<{ readonly ok: boolean; readonly reason?: string }, T4SessionBoxError>;
    readonly hibernateBox: (
      boxId: string,
    ) => Effect.Effect<{ readonly ok: boolean; readonly reason?: string }, T4SessionBoxError>;
    readonly terminateBox: (
      boxId: string,
      options?: { readonly retireCommand?: string | null; readonly force?: boolean },
    ) => Effect.Effect<{ readonly ok: boolean; readonly reason?: string }, T4SessionBoxError>;
    /**
     * Ends the boxes that a cut or failed setup left to a thread without a worktree (AI-959). One with
     * a saved copy or with another thread on it stays. Fails when a box could not be ended.
     */
    readonly endEmptyBoxes: (threadId: string) => Effect.Effect<void, T4SessionBoxError>;
    /**
     * Makes an ended box hibernated again, so that the next start makes a machine from its saved copy
     * (AI-956). Null when that copy cannot be used. Starts nothing itself.
     */
    readonly reopenBox: (boxId: string) => Effect.Effect<T4SessionBoxRow | null, T4SessionBoxError>;
    readonly reap: (options?: ReapOptions) => Effect.Effect<ReapResult>;
    readonly sweepSpotReclaimResumes: <
      TThread extends SpotReclaimResumeThreadShell = OrchestrationV2ThreadShell,
    >(
      options: SweepSpotReclaimResumesOptions<TThread>,
    ) => Effect.Effect<SweepSpotReclaimResumesResult>;
    readonly sweepSessionBoxInfraFailures: <
      TThread extends SessionBoxInfraFailureThreadShell = OrchestrationV2ThreadShell,
    >(
      options: SweepSessionBoxInfraFailuresOptions<TThread>,
    ) => Effect.Effect<SweepSessionBoxInfraFailuresResult>;
    readonly remoteSecretsDir?: string;
    readonly stageInboundAttachments: (
      threadId: string,
      localPaths: ReadonlyArray<string>,
      worktreePath?: string | null,
    ) => Effect.Effect<ReadonlyMap<string, string>>;
    readonly stageReferencedArtifacts: (
      threadId: string,
      texts: ReadonlyArray<string>,
      worktreePath?: string | null,
    ) => Effect.Effect<StageReferencedArtifactsResult>;
    readonly stageSecretFilesForThread: (
      threadId: string,
      fileNames: ReadonlyArray<string>,
      worktreePath?: string | null,
      options?: {
        readonly wakeIfStopped?: boolean;
        readonly secretsDir?: string;
      },
    ) => Effect.Effect<StageSecretFilesResult>;
    readonly removeExpiredSecretFiles: (
      fileNames: ReadonlyArray<string>,
      options?: { readonly reconcileMissingFromDir?: string },
    ) => Effect.Effect<{ readonly boxesUpdated: number; readonly filesRemoved: number }>;
    readonly stageTempToolFile: (
      threadId: string,
      input: {
        readonly subDir: "t3-mcp-tool-output" | "t3-browser-artifacts";
        readonly fileName: string;
        readonly content: Buffer | Uint8Array | string;
        readonly mode: number;
      },
    ) => Effect.Effect<StageTempToolFileResult>;
    /**
     * Copies the ~/artifacts files these texts link to from a running box to mserv, in the
     * background, so a `/dl/` link opens without waiting for the box to stop.
     */
    readonly copyLinkedArtifacts: (
      threadId: string,
      texts: ReadonlyArray<string>,
      worktreePath?: string | null,
    ) => Effect.Effect<void>;
    readonly collectAndPersistRemoteMedia: (
      threadId: string,
      markdown: string,
      worktreePath?: string | null,
    ) => Effect.Effect<string>;
  }
>()("t3/t4/remote/T4SessionBoxManager") {}

const make = Effect.fn("T4SessionBoxManager.make")(function* (
  options: T4SessionBoxManagerOptions = {},
) {
  const store = yield* T4SessionBoxStore.T4SessionBoxStore;
  const capturedServerConfig = yield* Effect.serviceOption(ServerConfig.ServerConfig);
  const managerScope = yield* Effect.scope;
  const managerClock = yield* Clock.Clock;
  const managerContext = yield* Effect.context<never>();
  const runFork = Effect.runForkWith(managerContext);
  const env = options.env ?? process.env;
  const homeDir = options.homeDir ?? (env.HOME?.trim() || NodeOS.homedir());
  const remoteSecretsDir =
    (options.remoteSecretsDir?.trim() || DEFAULT_REMOTE_SECRETS_DIR).replace(/\/+$/, "") ||
    DEFAULT_REMOTE_SECRETS_DIR;
  const getConfig = options.config ?? (() => loadSessionBoxConfig(env));
  const machineDriver = options.awsDriver ?? createDefaultAwsDriver(getConfig);
  // When AWS last said a box's machine is stopped and not Spot. Every call that changes the machine
  // goes through `awsDriver`, which drops the answer.
  const awsSaidStoppedAtMs = new Map<string, number>();
  // Boxes whose machine changed since a pass asked AWS about all of them: that answer is old.
  const changedSinceLookup = new Set<string>();
  const changesMachine =
    <I extends { readonly boxId: string }, A>(call: (input: I) => Promise<A>) =>
    (input: I): Promise<A> => {
      awsSaidStoppedAtMs.delete(input.boxId);
      changedSinceLookup.add(input.boxId);
      return call(input);
    };
  const awsDriver: SessionBoxAwsDriver = {
    launch: changesMachine((input) => machineDriver.launch(input)),
    start: changesMachine((input) => machineDriver.start(input)),
    stop: changesMachine((input) => machineDriver.stop(input)),
    terminate: changesMachine((input) => machineDriver.terminate(input)),
    describe: (input) => machineDriver.describe(input),
  };
  const describeAllMachines = machineDriver.describeAll;
  const restartMachine =
    machineDriver.restart === undefined ? undefined : changesMachine(machineDriver.restart);
  const devboxJobDriver = options.devboxJobDriver ?? createDefaultDevboxJobDriver(getConfig, env);
  const previewProxyDriver = options.previewProxyDriver ?? defaultPreviewProxyDriver;
  const healthPollIntervalMs = options.healthPollIntervalMs ?? 500;
  const healthTimeoutMs = options.healthTimeoutMs ?? 180_000;
  const runningHealthRecheckMs =
    options.runningHealthRecheckMs ?? DEFAULT_RUNNING_HEALTH_RECHECK_MS;
  const fastHealthTimeoutMs = options.answerTimeoutMs ?? FAST_PATH_HEALTH_TIMEOUT_MS;
  const lastAskTimeoutMs = LAST_ASK_TIMES_LONGER * fastHealthTimeoutMs;
  const slotWaitTimeoutMs = options.slotWaitTimeoutMs ?? 60_000;
  const slotPollIntervalMs = options.slotPollIntervalMs ?? 500;
  const maxArtifactsBundleBytes = options.maxArtifactsBundleBytes ?? MAX_BUNDLE_BYTES;
  const maxPrivateBundleBytes = options.maxPrivateBundleBytes ?? DEFAULT_MAX_PRIVATE_BUNDLE_BYTES;
  const maxArtifactsRestoreBytes =
    options.maxArtifactsRestoreBytes ?? DEFAULT_MAX_ARTIFACTS_RESTORE_BYTES;
  const maxBootstrapBodyBytes = options.maxBootstrapBodyBytes ?? MAX_BOOTSTRAP_BODY_BYTES;
  const homePullTimeoutMs = options.homePullTimeoutMs ?? DEFAULT_HOME_PULL_NO_PROGRESS_MS;
  const homePullBackoffMs = options.homePullBackoffMs ?? DEFAULT_HOME_PULL_BACKOFF_MS;

  let cachedKeyPair: SessionBoxKeyPair | null = null;
  const getKeyPair = (): SessionBoxKeyPair => {
    const cfg = getConfig();
    if (cachedKeyPair !== null && cachedKeyPair.privateKeyPath === cfg.ed25519KeyPath) {
      return cachedKeyPair;
    }
    cachedKeyPair = ensureSessionBoxKeyPair(cfg.ed25519KeyPath);
    return cachedKeyPair;
  };

  // Per-box locks prevent concurrent start/stop/hibernate/bootstrap races.
  const boxLocks = new Map<string, Semaphore.Semaphore>();
  const boxLockFor = (boxId: string) => {
    let lock = boxLocks.get(boxId);
    if (lock === undefined) {
      lock = Semaphore.makeUnsafe(1);
      boxLocks.set(boxId, lock);
    }
    return lock;
  };
  const withBoxLock = <A, E, R>(boxId: string, effect: Effect.Effect<A, E, R>) =>
    boxLockFor(boxId).withPermit(effect);
  /** None, without waiting, while a wake or stop holds the box. */
  const withBoxLockIfFree = <A, E, R>(boxId: string, effect: Effect.Effect<A, E, R>) =>
    boxLockFor(boxId).withPermitsIfAvailable(1)(effect);

  // Short-held per-box lock for SQLite sessionMetadataJson read-modify-writes (never held across EC2 I/O).
  const boxMetaLocks = new Map<string, Semaphore.Semaphore>();
  const withBoxMetaLock = <A, E, R>(boxId: string, effect: Effect.Effect<A, E, R>) => {
    let lock = boxMetaLocks.get(boxId);
    if (lock === undefined) {
      lock = Semaphore.makeUnsafe(1);
      boxMetaLocks.set(boxId, lock);
    }
    return lock.withPermit(effect);
  };

  const codexAccountLocks = new Map<string, Semaphore.Semaphore>();
  const withCodexAccountLock = <A, E, R>(key: string, effect: Effect.Effect<A, E, R>) => {
    let lock = codexAccountLocks.get(key);
    if (lock === undefined) {
      lock = Semaphore.makeUnsafe(1);
      codexAccountLocks.set(key, lock);
    }
    return lock.withPermit(effect);
  };

  const sharedHomeLocks = new Map<string, Semaphore.Semaphore>();
  const withSharedHomeLock = <A, E, R>(relPath: string, effect: Effect.Effect<A, E, R>) => {
    let lock = sharedHomeLocks.get(relPath);
    if (lock === undefined) {
      lock = Semaphore.makeUnsafe(1);
      sharedHomeLocks.set(relPath, lock);
    }
    return lock.withPermit(effect);
  };

  const migrationLocks = new Map<string, Semaphore.Semaphore>();
  const withMigrationLock = <A, E, R>(worktreeKey: string, effect: Effect.Effect<A, E, R>) => {
    let lock = migrationLocks.get(worktreeKey);
    if (lock === undefined) {
      lock = Semaphore.makeUnsafe(1);
      migrationLocks.set(worktreeKey, lock);
    }
    return lock.withPermit(effect);
  };

  const devboxJobMetaLocks = new Map<string, Semaphore.Semaphore>();
  const withDevboxJobMetaLock = <A, E, R>(jobId: string, effect: Effect.Effect<A, E, R>) => {
    let lock = devboxJobMetaLocks.get(jobId);
    if (lock === undefined) {
      lock = Semaphore.makeUnsafe(1);
      devboxJobMetaLocks.set(jobId, lock);
    }
    return lock.withPermit(effect);
  };

  const previewPortLock = yield* Semaphore.make(1);
  const slotClaimLock = yield* Semaphore.make(1);

  // Node has four threads for every file call in T3. Copies from the boxes may hold two of them
  // (`COPY_WRITES_AT_ONCE`), and a look at a folder on a busy disk holds one for seconds.
  const localFileLooks = Semaphore.makeUnsafe(1);
  /** Uninterruptible, or the next look starts while the thread of a given-up one still hangs. */
  const lookAtLocalFiles = <A>(look: () => Promise<A>): Effect.Effect<A> =>
    localFileLooks.withPermit(Effect.promise(look).pipe(Effect.uninterruptible));

  // Refcounts, in-flight lifecycle barriers, tracked interactive PTYs, and child-thread attachments.
  const activeRefCounts = new Map<string, number>();
  const activeRefGenerations = new Map<string, number>();
  const activePtysByBox = new Map<string, Set<TrackedRemotePty>>();
  const lastPtyActivityTouchMs = new Map<string, number>();
  const stoppingBoxes = new Set<string>();
  const homePullingBoxes = new Set<string>();
  const stoppedPullSlots = Semaphore.makeUnsafe(STOPPED_HOME_PULL_CONCURRENCY);
  const stopConcurrency = options.stopConcurrency ?? STOP_CONCURRENCY;
  const stopSlots = Semaphore.makeUnsafe(stopConcurrency);
  const queuedStoppedPulls = new Set<string>();
  const homePullRetry = new Map<
    string,
    { readonly failures: number; readonly notBeforeMs: number }
  >();
  const restoringPrivateBoxes = new Set<string>();
  const listDir = NodePath.join(NodePath.dirname(getConfig().snapshotDir), "home-files");
  const boxFiles = yield* Effect.acquireRelease(
    Effect.sync(
      () =>
        new SessionBoxFilesThread(
          { ...options.boxFiles, homeDir, listDir },
          (level, message, fields) => {
            runFork(
              level === "info"
                ? Effect.logInfo(message, fields)
                : Effect.logWarning(message, fields),
            );
          },
        ),
    ),
    (thread) => Effect.promise(() => thread.close()),
  );
  const restoringArtifactBoxes = new Set<string>();
  const linkedPullsInFlight = new Set<string>();
  const inFlightWakes = new Map<string, InFlightWake>();
  const wakingBoxCounts = new Map<string, number>();
  const activityWakingBoxCounts = new Map<string, number>();
  // First come, first served. One keeper loop runs while anyone waits.
  const slotWaiters: Array<SlotWaiter> = [];
  let slotKeeperRunning = false;
  const activeProvisioningSlotCounts = new Map<string, number>();
  const attachedThreadToBox = new Map<string, string>();
  const attachedThreadsByBox = new Map<string, Set<string>>();
  const sessionMetadataByThread = new Map<string, SessionBoxProviderMetadata>();
  const verifiedBootstrapByBox = new Map<string, VerifiedBootstrapRecord>();
  const consecutiveSecretSyncFailures = new Map<string, number>();
  const keptBoxLoggedAtMs = new Map<string, number>();
  // AI-960: running boxes that do not answer (since `sinceMs`) or are not set up, until they are seen
  // to be set up; and what shows that a silence is not the link's fault.
  const boxesToCheck = new Map<
    string,
    {
      readonly sinceMs: number | null;
      readonly failedTries: number;
      readonly isWaitLogged: boolean;
    }
  >();
  const notSilent = { sinceMs: null, failedTries: 0, isWaitLogged: false } as const;
  const answeredAtMs = new Map<string, number>();
  const heldWithoutAnswerAtMs = new Map<string, number>();
  const pendingCredentialRetryByBox = new Map<
    string,
    { readonly payload: RemoteSecretsSyncRequest; readonly version: number }
  >();
  let nextPendingCredentialRetryVersion = 0;
  const reconcilingBoxes = new Set<string>();
  const bootstrapCompletionsByBox = new Map<string, number>();
  const inFlightInfraRecoveries = new Set<string>();
  interface SetupInfraRecoveryRecord extends BoxInfraRecoveryRecord {
    readonly pendingBoxTerminated?: boolean;
    readonly lastBoxId?: string | null;
    readonly lastBoxState?: SessionBoxState;
    readonly lastBoxError?: string | null;
  }
  const setupInfraRecoveryByThread = new Map<string, SetupInfraRecoveryRecord>();
  const loggedInfraRecoveryCapRunIds = new Set<string>();
  const inFlightBoxEvents = new Map<
    string,
    { readonly done: Deferred.Deferred<void>; fiber: Fiber.Fiber<void, never> | null }
  >();
  let nextBootstrapGeneration = 0;

  yield* Scope.addFinalizer(
    managerScope,
    Effect.suspend(() =>
      Effect.forEach(
        [...inFlightBoxEvents.values()],
        (entry) => (entry.fiber !== null ? Fiber.interrupt(entry.fiber) : Effect.void),
        { discard: true },
      ),
    ),
  );

  /** Remembers whether the box answered; an error from the box itself is an answer too. */
  const heardFrom = async <A>(boxId: string, request: Promise<A>): Promise<A> => {
    const answered = () => {
      answeredAtMs.set(boxId, managerClock.currentTimeMillisUnsafe());
      heldWithoutAnswerAtMs.delete(boxId);
      if (boxesToCheck.has(boxId)) boxesToCheck.set(boxId, notSilent);
    };
    try {
      const answer = await request;
      answered();
      return answer;
    } catch (error) {
      if (isRemoteSessionTransportError(error)) {
        if (error.status !== undefined) answered();
        else if ((error.unansweredMs ?? 0) >= fastHealthTimeoutMs) {
          heldWithoutAnswerAtMs.set(boxId, managerClock.currentTimeMillisUnsafe());
        }
      }
      throw error;
    }
  };
  const askHealth = async (target: SessionBoxTarget, timeoutMs?: number) => {
    const health = await heardFrom(target.boxId, agentHealth(target, timeoutMs));
    // It restarted, and refuses everything else until T3 has set it up, a save before a stop too.
    if (health.bootstrapped === false) boxesToCheck.set(target.boxId, notSilent);
    return health;
  };

  const recordVerifiedBootstrap = Effect.fn("T4SessionBoxManager.recordVerifiedBootstrap")(
    function* (boxId: string, instanceId: string | null, health: RemoteHealthResponse | null) {
      if (!instanceId) {
        verifiedBootstrapByBox.delete(boxId);
        return;
      }
      const verifiedAtMs = yield* Clock.currentTimeMillis;
      nextBootstrapGeneration += 1;
      verifiedBootstrapByBox.set(boxId, {
        instanceId,
        bootId: health?.bootId ?? null,
        codexLoginEqualAt: health?.codexLoginEqualAt ?? null,
        privateSync: health?.privateSync === true,
        uptimeMs: health !== null && Number.isFinite(health.uptimeMs) ? health.uptimeMs : 0,
        verifiedAtMs,
        generation: nextBootstrapGeneration,
      });
      if (health !== null && health.ok) {
        consecutiveSecretSyncFailures.delete(boxId);
        boxesToCheck.delete(boxId);
      }
    },
  );

  const runEffectToPromise = <A, E>(effect: Effect.Effect<A, E>): Promise<A> =>
    new Promise<A>((resolve, reject) => {
      runFork(
        Effect.exit(effect).pipe(
          Effect.map((exit) => {
            if (Exit.isSuccess(exit)) {
              resolve(exit.value);
            } else {
              reject(Cause.squash(exit.cause));
            }
          }),
        ),
      );
    });
  // Bounded in-memory dedup cache for immutable uploads/plaud (`boxId\0instanceId\0relPath`).
  const stagedUploadCache = new Map<string, { readonly size: number; readonly mtimeMs: number }>();
  const rememberStagedUpload = (
    boxId: string,
    instanceId: string | null,
    relPath: string,
    size: number,
    mtimeMs: number,
  ) => {
    const key = `${boxId}\0${instanceId ?? ""}\0${relPath}`;
    stagedUploadCache.delete(key);
    stagedUploadCache.set(key, { size, mtimeMs: Math.trunc(mtimeMs) });
    if (stagedUploadCache.size > MAX_IN_MEMORY_STAGED_UPLOAD_CACHE) {
      const oldest = stagedUploadCache.keys().next().value;
      if (oldest !== undefined) stagedUploadCache.delete(oldest);
    }
  };
  const clearStagedUploadCacheForBox = (boxId: string) => {
    const prefix = `${boxId}\0`;
    for (const key of stagedUploadCache.keys()) {
      if (key.startsWith(prefix)) stagedUploadCache.delete(key);
    }
  };
  let defaultThreadActivityChecker: ((threadId: string) => Effect.Effect<boolean>) | null =
    options.isThreadActive ?? null;
  let cachedDefaultsBundle: {
    readonly dir: string;
    readonly fingerprint: string;
    readonly defaultsBundleB64: string;
    readonly defaultsHash: string;
  } | null = null;
  let cachedClientBundle: {
    readonly dir: string;
    readonly fingerprint: string;
    readonly clientBundleB64: string;
  } | null = null;

  let lastSeenDefaultsVersion: string | null = null;
  // `key` is the version together with the box's bootstrap count, so a woken box is looked at again.
  const defaultsSyncByBox = new Map<string, { readonly key: string; readonly retryAtMs: number }>();

  // AI-845: the preview ports each running box knows. Empty after a T3 start: all hear theirs again.
  const previewPortsToldByBox = new Map<string, string>();
  let lastPreviewPortShortage: string | null = null;

  // Bounded base-revision cache for 3-way Markdown merges (`relPath\0sha256` -> text).
  const sharedHomeBaseCache = new Map<string, string>();
  const rememberSharedHomeBase = (relPath: string, sha: string, text: string) => {
    const key = `${relPath}\0${sha}`;
    sharedHomeBaseCache.set(key, text);
    if (sharedHomeBaseCache.size > 128) {
      const firstKey = sharedHomeBaseCache.keys().next().value;
      if (firstKey !== undefined) sharedHomeBaseCache.delete(firstKey);
    }
  };

  // Credential file watcher state (`path` -> last known sha256 or null).
  const lastCredentialDigests = new Map<string, string>();
  let lastRamSecretsGen: string | null = null;
  let lastRamSecretKeys = new Set<string>();

  const nowIso = Effect.map(Clock.currentTimeMillis, (ms) =>
    DateTime.formatIso(DateTime.makeUnsafe(ms)),
  );

  const buildTarget = (box: T4SessionBoxRow): SessionBoxTarget | null => {
    const cfg = getConfig();
    const directEndpoint = box.directEndpoint ?? cfg.mockEndpoint;
    if (!directEndpoint && !box.privateIp) return null;
    const keyPair = getKeyPair();
    return {
      boxId: box.boxId,
      client: cfg.client,
      privateIp: box.privateIp,
      directEndpoint,
      relayProxyUrl: directEndpoint ? null : cfg.relayProxyUrl,
      privateKey: keyPair.privateKey,
    };
  };

  const targetForRunningBox = (box: T4SessionBoxRow): SessionBoxTarget | null =>
    box.state === "running" && !stoppingBoxes.has(box.boxId) ? buildTarget(box) : null;

  const getAttachedThreadsForBox = (box: T4SessionBoxRow): ReadonlySet<string> => {
    const ids = new Set<string>(parseAttachedThreadsJson(box.attachedThreadsJson));
    const mem = attachedThreadsByBox.get(box.boxId);
    if (mem) {
      for (const id of mem) ids.add(id);
    }
    ids.delete(box.threadId);
    return ids;
  };

  const getBoxById: T4SessionBoxManager["Service"]["getBoxById"] = (boxId) =>
    store.getByBoxId(boxId).pipe(Effect.orElseSucceed(() => null));

  const getBoxForThread: T4SessionBoxManager["Service"]["getBoxForThread"] = Effect.fn(
    "T4SessionBoxManager.getBoxForThread",
  )(function* (threadId) {
    const attachedBoxId = attachedThreadToBox.get(threadId);
    if (attachedBoxId !== undefined) {
      const attached = yield* getBoxById(attachedBoxId);
      if (attached !== null && attached.state !== "terminated") return attached;
      attachedThreadToBox.delete(threadId);
      attachedThreadsByBox.get(attachedBoxId)?.delete(threadId);
    }
    const found = yield* store.getByThreadId(threadId).pipe(Effect.orElseSucceed(() => null));
    if (found !== null && found.state !== "terminated" && found.threadId !== threadId) {
      attachedThreadToBox.set(threadId, found.boxId);
      let members = attachedThreadsByBox.get(found.boxId);
      if (members === undefined) {
        members = new Set();
        attachedThreadsByBox.set(found.boxId, members);
      }
      members.add(threadId);
    }
    return found;
  });

  const getBoxForPath: T4SessionBoxManager["Service"]["getBoxForPath"] = Effect.fnUntraced(
    function* (targetPath) {
      const held = yield* FolderOnSessionBox;
      return held !== null && (yield* isInFolderOnSessionBox(targetPath))
        ? yield* getBoxById(held.boxId)
        : yield* store.findOwningBoxByPath(targetPath).pipe(Effect.orElseSucceed(() => null));
    },
  );

  const listBoxes: T4SessionBoxManager["Service"]["listBoxes"] = (opts) =>
    store.listAll(opts).pipe(Effect.orElseSucceed(() => []));

  const listPreviewPorts: T4SessionBoxManager["Service"]["listPreviewPorts"] = () =>
    store.listPreviewPorts().pipe(Effect.orElseSucceed(() => []));

  const touchActivity: T4SessionBoxManager["Service"]["touchActivity"] = Effect.fn(
    "T4SessionBoxManager.touchActivity",
  )(function* (boxId) {
    if (stoppingBoxes.has(boxId)) return;
    const box = yield* getBoxById(boxId);
    if (box === null || box.state !== "running" || stoppingBoxes.has(boxId)) return;
    const now = yield* nowIso;
    yield* store.touchBox(boxId, now).pipe(Effect.ignore);
  });

  const touchActivityFireAndForget = (boxId: string): void => {
    runFork(touchActivity(boxId).pipe(Effect.ignore));
  };

  const touchPtyActivityThrottled = (boxId: string): void => {
    if (stoppingBoxes.has(boxId)) return;
    runFork(
      Effect.gen(function* () {
        if (stoppingBoxes.has(boxId)) return;
        const nowMs = yield* Clock.currentTimeMillis;
        const prevMs = lastPtyActivityTouchMs.get(boxId);
        if (prevMs !== undefined && nowMs - prevMs < PTY_ACTIVITY_TOUCH_THROTTLE_MS) {
          return;
        }
        lastPtyActivityTouchMs.set(boxId, nowMs);
        yield* touchActivity(boxId);
      }).pipe(Effect.ignore),
    );
  };

  const closeTrackedPtysForBox = Effect.fn("T4SessionBoxManager.closeTrackedPtysForBox")(function* (
    entries: ReadonlyArray<TrackedRemotePty>,
    graceTimeoutMs = PTY_CLOSE_GRACE_TIMEOUT_MS,
    killTimeoutMs = PTY_CLOSE_KILL_TIMEOUT_MS,
  ) {
    if (entries.length === 0) return;

    const signalAll = (targets: ReadonlyArray<TrackedRemotePty>, signal: string) => {
      for (const entry of targets) {
        if (entry.isExited()) continue;
        try {
          entry.pty.kill(signal);
        } catch {
          // Best-effort signal; exit waiters still bound total wait time.
        }
      }
    };

    const waitRemaining = (targets: ReadonlyArray<TrackedRemotePty>, timeoutMs: number) =>
      Effect.promise(
        () =>
          new Promise<boolean>((resolve) => {
            const pending = targets.filter((entry) => !entry.isExited());
            if (pending.length === 0) {
              resolve(true);
              return;
            }
            let settled = false;
            const finish = (allExited: boolean) => {
              if (settled) return;
              settled = true;
              clearTimeout(timer);
              resolve(allExited);
            };
            const timer = setTimeout(() => finish(false), timeoutMs);
            void Promise.all(pending.map((entry) => entry.exited)).then(() => finish(true));
          }),
      );

    // Interactive login shells (`/bin/bash -l`) ignore SIGTERM; send SIGHUP + SIGTERM, then escalate to SIGKILL.
    signalAll(entries, "SIGHUP");
    signalAll(entries, "SIGTERM");
    const exitedGracefully = yield* waitRemaining(entries, graceTimeoutMs);
    if (!exitedGracefully) {
      signalAll(entries, "SIGKILL");
      yield* waitRemaining(entries, killTimeoutMs);
    }
  });

  // Untraced: lightweight config lookup inside already-traced secret staging and bootstrap spans.
  const resolveHostSecretsDir = Effect.fnUntraced(function* (override?: string) {
    const explicit = override?.trim();
    if (explicit) return explicit;
    const optDir = options.secretsDir?.trim();
    if (optDir) return optDir;
    const liveConfig = yield* Effect.serviceOption(ServerConfig.ServerConfig);
    const cfgOpt = Option.isSome(liveConfig) ? liveConfig : capturedServerConfig;
    return Option.isSome(cfgOpt) ? cfgOpt.value.secretsDir : null;
  });

  const withPreservedStagedMetadata = (
    persisted: SessionBoxProviderMetadata,
    target: SessionBoxProviderMetadata,
  ): SessionBoxProviderMetadata => {
    const {
      needsOnDemandMigration: targetNeedsMigration,
      preserveLocalArtifactsOnNextWake: targetPreserveArtifacts,
      homeFoldersCopied: targetHomeFoldersCopied,
      homeFilesListed: targetHomeFilesListed,
      artifactsRestorePending: targetArtifactsRestorePending,
      boxInfraRecovery: targetBoxInfraRecovery,
      ...restTarget
    } = target;
    return {
      ...restTarget,
      ...(targetBoxInfraRecovery !== undefined
        ? targetBoxInfraRecovery !== null && Object.keys(targetBoxInfraRecovery).length > 0
          ? { boxInfraRecovery: targetBoxInfraRecovery }
          : {}
        : persisted.boxInfraRecovery != null && Object.keys(persisted.boxInfraRecovery).length > 0
          ? { boxInfraRecovery: persisted.boxInfraRecovery }
          : {}),
      ...(persisted.agentRestartedAt !== undefined
        ? { agentRestartedAt: persisted.agentRestartedAt }
        : {}),
      ...(targetNeedsMigration !== undefined
        ? targetNeedsMigration
          ? { needsOnDemandMigration: true }
          : {}
        : persisted.needsOnDemandMigration === true
          ? { needsOnDemandMigration: true }
          : {}),
      ...(targetPreserveArtifacts !== undefined
        ? targetPreserveArtifacts
          ? { preserveLocalArtifactsOnNextWake: true }
          : {}
        : persisted.preserveLocalArtifactsOnNextWake === true
          ? { preserveLocalArtifactsOnNextWake: true }
          : {}),
      ...(targetHomeFoldersCopied !== undefined
        ? targetHomeFoldersCopied
          ? { homeFoldersCopied: true }
          : {}
        : persisted.homeFoldersCopied === true
          ? { homeFoldersCopied: true }
          : {}),
      ...((targetHomeFilesListed ?? persisted.homeFilesListed) === true
        ? { homeFilesListed: true }
        : {}),
      ...((targetArtifactsRestorePending ?? persisted.artifactsRestorePending) === true
        ? { artifactsRestorePending: true }
        : {}),
      ...(persisted.stagedArtifactPaths !== undefined && persisted.stagedArtifactPaths.length > 0
        ? { stagedArtifactPaths: persisted.stagedArtifactPaths }
        : {}),
      ...(persisted.stagedNativeAttachments !== undefined &&
      persisted.stagedNativeAttachments.length > 0
        ? { stagedNativeAttachments: persisted.stagedNativeAttachments }
        : {}),
      ...(persisted.stagedRequestSecretFiles !== undefined &&
      persisted.stagedRequestSecretFiles.length > 0
        ? { stagedRequestSecretFiles: persisted.stagedRequestSecretFiles }
        : {}),
    };
  };

  const mergeHomeFolderFlags = (
    currentJson: string | null | undefined,
    primaryThreadId: string,
    flags: Pick<
      SessionBoxProviderMetadata,
      "homeFoldersCopied" | "homeFilesListed" | "artifactsRestorePending"
    >,
  ): string => {
    const persisted = parseSessionMetadataJson(currentJson);
    const cached = sessionMetadataByThread.get(primaryThreadId);
    const base = cached ?? persisted;
    const pendingSnapshotHydration =
      persisted.pendingSnapshotHydration ?? cached?.pendingSnapshotHydration;
    const mergedForDb = withPreservedStagedMetadata(persisted, {
      provider: base.provider ?? null,
      nativeSessionId: base.nativeSessionId ?? null,
      claudeProjectSlug: base.claudeProjectSlug ?? null,
      antigravityProfileDir: base.antigravityProfileDir ?? null,
      repoName: base.repoName ?? persisted.repoName ?? null,
      ...(pendingSnapshotHydration !== undefined ? { pendingSnapshotHydration } : {}),
      ...(persisted.pendingSpotReclaimResume != null
        ? { pendingSpotReclaimResume: persisted.pendingSpotReclaimResume }
        : {}),
      ...flags,
    });
    return serializeSessionMetadataJson(mergedForDb);
  };

  const mergeHomeFoldersCopied = (
    currentJson: string | null | undefined,
    primaryThreadId: string,
    { copied, listed }: { readonly copied: boolean; readonly listed: boolean },
  ): string =>
    mergeHomeFolderFlags(currentJson, primaryThreadId, {
      homeFoldersCopied: copied,
      homeFilesListed: listed,
    });

  const mergePreserveLocalArtifactsOnNextWake = (
    currentJson: string | null | undefined,
    primaryThreadId: string,
    preserveLocalArtifactsOnNextWake: boolean,
  ): string => {
    const persisted = parseSessionMetadataJson(currentJson);
    const cached = sessionMetadataByThread.get(primaryThreadId);
    const base = cached ?? persisted;
    const pendingSnapshotHydration =
      persisted.pendingSnapshotHydration ?? cached?.pendingSnapshotHydration;
    const mergedForDb = withPreservedStagedMetadata(persisted, {
      provider: base.provider ?? null,
      nativeSessionId: base.nativeSessionId ?? null,
      claudeProjectSlug: base.claudeProjectSlug ?? null,
      antigravityProfileDir: base.antigravityProfileDir ?? null,
      repoName: base.repoName ?? persisted.repoName ?? null,
      ...(pendingSnapshotHydration !== undefined ? { pendingSnapshotHydration } : {}),
      ...(persisted.pendingSpotReclaimResume != null
        ? { pendingSpotReclaimResume: persisted.pendingSpotReclaimResume }
        : {}),
      preserveLocalArtifactsOnNextWake,
    });
    return serializeSessionMetadataJson(mergedForDb);
  };

  const mergeNeedsOnDemandMigration = (
    currentJson: string | null | undefined,
    threadId: string,
    needsOnDemandMigration: boolean,
  ): string => {
    const persisted = parseSessionMetadataJson(currentJson);
    const cached = sessionMetadataByThread.get(threadId);
    const base = cached ?? persisted;
    const pendingSnapshotHydration =
      persisted.pendingSnapshotHydration ?? cached?.pendingSnapshotHydration;
    const mergedForDb = withPreservedStagedMetadata(persisted, {
      provider: base.provider ?? null,
      nativeSessionId: base.nativeSessionId ?? null,
      claudeProjectSlug: base.claudeProjectSlug ?? null,
      antigravityProfileDir: base.antigravityProfileDir ?? null,
      repoName: base.repoName ?? persisted.repoName ?? null,
      ...(pendingSnapshotHydration !== undefined ? { pendingSnapshotHydration } : {}),
      ...(persisted.pendingSpotReclaimResume != null
        ? { pendingSpotReclaimResume: persisted.pendingSpotReclaimResume }
        : {}),
      needsOnDemandMigration,
    });
    return serializeSessionMetadataJson(mergedForDb);
  };

  const mergeBoxInfraRecovery = (
    currentJson: string | null | undefined,
    primaryThreadId: string,
    boxInfraRecovery: BoxInfraRecoveryMap | null,
  ): string => {
    const persisted = parseSessionMetadataJson(currentJson);
    const cached = sessionMetadataByThread.get(primaryThreadId);
    const base = cached ?? persisted;
    const pendingSnapshotHydration =
      persisted.pendingSnapshotHydration ?? cached?.pendingSnapshotHydration;
    const mergedForDb = withPreservedStagedMetadata(persisted, {
      provider: base.provider ?? null,
      nativeSessionId: base.nativeSessionId ?? null,
      claudeProjectSlug: base.claudeProjectSlug ?? null,
      antigravityProfileDir: base.antigravityProfileDir ?? null,
      repoName: base.repoName ?? persisted.repoName ?? null,
      ...(pendingSnapshotHydration !== undefined ? { pendingSnapshotHydration } : {}),
      ...(persisted.pendingSpotReclaimResume != null
        ? { pendingSpotReclaimResume: persisted.pendingSpotReclaimResume }
        : {}),
      boxInfraRecovery,
    });
    return serializeSessionMetadataJson(mergedForDb);
  };

  const mergePendingSnapshotHydration = (
    currentJson: string | null | undefined,
    threadId: string,
    pending: boolean,
  ): string => {
    const persisted = parseSessionMetadataJson(currentJson);
    const cached = sessionMetadataByThread.get(threadId);
    const base = cached ?? persisted;
    const mergedForCache: SessionBoxProviderMetadata = {
      provider: base.provider ?? null,
      nativeSessionId: base.nativeSessionId ?? null,
      claudeProjectSlug: base.claudeProjectSlug ?? null,
      antigravityProfileDir: base.antigravityProfileDir ?? null,
      repoName: base.repoName ?? persisted.repoName ?? null,
      pendingSnapshotHydration: pending,
    };
    if (cached !== undefined) {
      sessionMetadataByThread.set(threadId, mergedForCache);
    }
    const mergedForDb = withPreservedStagedMetadata(persisted, {
      ...mergedForCache,
      ...(persisted.pendingSpotReclaimResume != null
        ? { pendingSpotReclaimResume: persisted.pendingSpotReclaimResume }
        : {}),
    });
    return serializeSessionMetadataJson(mergedForDb);
  };

  const mergePendingSpotReclaimResume = (
    currentJson: string | null | undefined,
    threadId: string,
    pendingSpotReclaimResume: PendingSpotReclaimResume | null,
  ): string => {
    const persisted = parseSessionMetadataJson(currentJson);
    const cached = sessionMetadataByThread.get(threadId);
    const base = cached ?? persisted;
    const pendingSnapshotHydration =
      persisted.pendingSnapshotHydration ?? cached?.pendingSnapshotHydration;
    const mergedForDb = withPreservedStagedMetadata(persisted, {
      provider: base.provider ?? null,
      nativeSessionId: base.nativeSessionId ?? null,
      claudeProjectSlug: base.claudeProjectSlug ?? null,
      antigravityProfileDir: base.antigravityProfileDir ?? null,
      repoName: base.repoName ?? persisted.repoName ?? null,
      ...(pendingSnapshotHydration !== undefined ? { pendingSnapshotHydration } : {}),
      ...(pendingSpotReclaimResume !== null ? { pendingSpotReclaimResume } : {}),
    });
    return serializeSessionMetadataJson(mergedForDb);
  };

  const recordStagedFilesInMetadata = Effect.fn("T4SessionBoxManager.recordStagedFilesInMetadata")(
    function* (
      boxId: string,
      addition: {
        readonly artifactRelPaths?: ReadonlyArray<string>;
        readonly nativeAttachments?: ReadonlyArray<StagedNativeAttachmentRecord>;
        readonly requestSecretFiles?: ReadonlyArray<string>;
      },
    ) {
      const addArtifacts = addition.artifactRelPaths ?? [];
      const addNative = addition.nativeAttachments ?? [];
      const addRequestSecrets = addition.requestSecretFiles ?? [];
      if (addArtifacts.length === 0 && addNative.length === 0 && addRequestSecrets.length === 0) {
        return;
      }

      yield* withBoxMetaLock(
        boxId,
        Effect.gen(function* () {
          const freshBox = yield* getBoxById(boxId);
          if (freshBox === null || freshBox.state === "terminated") return;
          const persisted = parseSessionMetadataJson(freshBox.sessionMetadataJson);
          const nextArtifacts =
            addArtifacts.length > 0
              ? mergeBoundedStagedArtifactPaths(persisted.stagedArtifactPaths, addArtifacts)
              : (persisted.stagedArtifactPaths ?? []);
          const nextNative =
            addNative.length > 0
              ? mergeBoundedStagedNativeAttachments(persisted.stagedNativeAttachments, addNative)
              : (persisted.stagedNativeAttachments ?? []);
          const nextRequestSecrets =
            addRequestSecrets.length > 0
              ? mergeBoundedStagedRequestSecretFiles(
                  persisted.stagedRequestSecretFiles,
                  addRequestSecrets,
                )
              : (persisted.stagedRequestSecretFiles ?? []);

          const sameArtifacts =
            nextArtifacts.length === (persisted.stagedArtifactPaths?.length ?? 0) &&
            nextArtifacts.every((v, i) => v === persisted.stagedArtifactPaths?.[i]);
          const sameNative =
            nextNative.length === (persisted.stagedNativeAttachments?.length ?? 0) &&
            nextNative.every(
              (v, i) =>
                v.localPath === persisted.stagedNativeAttachments?.[i]?.localPath &&
                v.remotePath === persisted.stagedNativeAttachments?.[i]?.remotePath,
            );
          const sameRequestSecrets =
            nextRequestSecrets.length === (persisted.stagedRequestSecretFiles?.length ?? 0) &&
            nextRequestSecrets.every((v, i) => v === persisted.stagedRequestSecretFiles?.[i]);
          if (sameArtifacts && sameNative && sameRequestSecrets) return;

          const cached = sessionMetadataByThread.get(freshBox.threadId);
          const base = cached ?? persisted;
          const pendingSnapshotHydration =
            persisted.pendingSnapshotHydration ?? cached?.pendingSnapshotHydration;
          const nextMeta: SessionBoxProviderMetadata = {
            provider: base.provider ?? null,
            nativeSessionId: base.nativeSessionId ?? null,
            claudeProjectSlug: base.claudeProjectSlug ?? null,
            antigravityProfileDir: base.antigravityProfileDir ?? null,
            repoName: base.repoName ?? persisted.repoName ?? null,
            ...(pendingSnapshotHydration !== undefined ? { pendingSnapshotHydration } : {}),
            ...(persisted.pendingSpotReclaimResume != null
              ? { pendingSpotReclaimResume: persisted.pendingSpotReclaimResume }
              : {}),
            ...(persisted.boxInfraRecovery != null
              ? { boxInfraRecovery: persisted.boxInfraRecovery }
              : {}),
            ...(persisted.agentRestartedAt !== undefined
              ? { agentRestartedAt: persisted.agentRestartedAt }
              : {}),
            ...(persisted.needsOnDemandMigration === true ? { needsOnDemandMigration: true } : {}),
            ...(persisted.preserveLocalArtifactsOnNextWake === true
              ? { preserveLocalArtifactsOnNextWake: true }
              : {}),
            ...(persisted.homeFoldersCopied === true ? { homeFoldersCopied: true } : {}),
            ...(persisted.homeFilesListed === true ? { homeFilesListed: true } : {}),
            ...(persisted.artifactsRestorePending === true
              ? { artifactsRestorePending: true }
              : {}),
            ...(nextArtifacts.length > 0 ? { stagedArtifactPaths: nextArtifacts } : {}),
            ...(nextNative.length > 0 ? { stagedNativeAttachments: nextNative } : {}),
            ...(nextRequestSecrets.length > 0
              ? { stagedRequestSecretFiles: nextRequestSecrets }
              : {}),
          };
          const now = yield* nowIso;
          yield* store
            .updateBox(boxId, {
              sessionMetadataJson: serializeSessionMetadataJson(nextMeta),
              updatedAt: now,
            })
            .pipe(Effect.ignore);
        }),
      );
    },
  );

  const pruneStagedRequestSecretFilesFromMetadata = Effect.fn(
    "T4SessionBoxManager.pruneStagedRequestSecretFilesFromMetadata",
  )(function* (boxId: string, removedNames: ReadonlyArray<string>) {
    if (removedNames.length === 0) return false;
    const removedSet = new Set(removedNames);
    return yield* withBoxMetaLock(
      boxId,
      Effect.gen(function* () {
        const freshBox = yield* getBoxById(boxId);
        if (freshBox === null || freshBox.state === "terminated") return false;
        const persisted = parseSessionMetadataJson(freshBox.sessionMetadataJson);
        const current = persisted.stagedRequestSecretFiles ?? [];
        if (current.length === 0) return false;
        const remaining = current.filter((name) => !removedSet.has(name));
        if (remaining.length === current.length) return false;

        const cached = sessionMetadataByThread.get(freshBox.threadId);
        const base = cached ?? persisted;
        const pendingSnapshotHydration =
          persisted.pendingSnapshotHydration ?? cached?.pendingSnapshotHydration;
        const nextMeta: SessionBoxProviderMetadata = {
          provider: base.provider ?? null,
          nativeSessionId: base.nativeSessionId ?? null,
          claudeProjectSlug: base.claudeProjectSlug ?? null,
          antigravityProfileDir: base.antigravityProfileDir ?? null,
          repoName: base.repoName ?? persisted.repoName ?? null,
          ...(pendingSnapshotHydration !== undefined ? { pendingSnapshotHydration } : {}),
          ...(persisted.pendingSpotReclaimResume != null
            ? { pendingSpotReclaimResume: persisted.pendingSpotReclaimResume }
            : {}),
          ...(persisted.boxInfraRecovery != null
            ? { boxInfraRecovery: persisted.boxInfraRecovery }
            : {}),
          ...(persisted.agentRestartedAt !== undefined
            ? { agentRestartedAt: persisted.agentRestartedAt }
            : {}),
          ...(persisted.needsOnDemandMigration === true ? { needsOnDemandMigration: true } : {}),
          ...(persisted.preserveLocalArtifactsOnNextWake === true
            ? { preserveLocalArtifactsOnNextWake: true }
            : {}),
          ...(persisted.homeFoldersCopied === true ? { homeFoldersCopied: true } : {}),
          ...(persisted.homeFilesListed === true ? { homeFilesListed: true } : {}),
          ...(persisted.artifactsRestorePending === true ? { artifactsRestorePending: true } : {}),
          ...(persisted.stagedArtifactPaths !== undefined &&
          persisted.stagedArtifactPaths.length > 0
            ? { stagedArtifactPaths: persisted.stagedArtifactPaths }
            : {}),
          ...(persisted.stagedNativeAttachments !== undefined &&
          persisted.stagedNativeAttachments.length > 0
            ? { stagedNativeAttachments: persisted.stagedNativeAttachments }
            : {}),
          ...(remaining.length > 0 ? { stagedRequestSecretFiles: remaining } : {}),
        };
        const now = yield* nowIso;
        yield* store
          .updateBox(boxId, {
            sessionMetadataJson: serializeSessionMetadataJson(nextMeta),
            updatedAt: now,
          })
          .pipe(Effect.ignore);
        return true;
      }),
    );
  });

  const setSessionMetadata: T4SessionBoxManager["Service"]["setSessionMetadata"] = Effect.fn(
    "T4SessionBoxManager.setSessionMetadata",
  )(function* (threadId, meta) {
    const existingBox = yield* store.getByThreadId(threadId).pipe(Effect.orElseSucceed(() => null));
    const ownsPrimaryBox =
      existingBox !== null &&
      existingBox.threadId === threadId &&
      existingBox.state !== "terminated";

    const mergeAndCache = (persisted: SessionBoxProviderMetadata) => {
      const prev = sessionMetadataByThread.get(threadId);
      const rawPrevProvider = prev?.provider ?? persisted.provider ?? null;
      const prevProvider =
        rawPrevProvider !== null
          ? (normalizeSnapshotProvider(rawPrevProvider) ?? rawPrevProvider)
          : null;
      const rawProvider = meta.provider !== undefined ? meta.provider : prevProvider;
      const normalizedProvider =
        rawProvider !== null ? (normalizeSnapshotProvider(rawProvider) ?? rawProvider) : null;
      const providerSwitched = meta.provider !== undefined && normalizedProvider !== prevProvider;
      const baseMeta = prev ?? persisted;
      const pendingSnapshotHydration =
        meta.pendingSnapshotHydration !== undefined
          ? meta.pendingSnapshotHydration
          : (persisted.pendingSnapshotHydration ?? prev?.pendingSnapshotHydration);
      const pendingSpotReclaimResume =
        meta.pendingSpotReclaimResume !== undefined
          ? meta.pendingSpotReclaimResume
          : (persisted.pendingSpotReclaimResume ?? null);
      const boxInfraRecovery =
        meta.boxInfraRecovery !== undefined
          ? meta.boxInfraRecovery
          : (persisted.boxInfraRecovery ?? null);
      const needsOnDemandMigration =
        meta.needsOnDemandMigration !== undefined
          ? meta.needsOnDemandMigration === true
          : persisted.needsOnDemandMigration === true;
      const preserveLocalArtifactsOnNextWake =
        meta.preserveLocalArtifactsOnNextWake !== undefined
          ? meta.preserveLocalArtifactsOnNextWake === true
          : persisted.preserveLocalArtifactsOnNextWake === true;
      const homeFoldersCopied =
        meta.homeFoldersCopied !== undefined
          ? meta.homeFoldersCopied === true
          : persisted.homeFoldersCopied === true;
      const homeFilesListed = (meta.homeFilesListed ?? persisted.homeFilesListed) === true;
      const artifactsRestorePending =
        (meta.artifactsRestorePending ?? persisted.artifactsRestorePending) === true;
      const stagedArtifactPaths =
        meta.stagedArtifactPaths !== undefined
          ? parseStagedArtifactPaths(meta.stagedArtifactPaths)
          : (persisted.stagedArtifactPaths ?? []);
      const stagedNativeAttachments =
        meta.stagedNativeAttachments !== undefined
          ? parseStagedNativeAttachments(meta.stagedNativeAttachments)
          : (persisted.stagedNativeAttachments ?? []);
      const stagedRequestSecretFiles =
        meta.stagedRequestSecretFiles !== undefined
          ? parseStagedRequestSecretFiles(meta.stagedRequestSecretFiles)
          : (persisted.stagedRequestSecretFiles ?? []);
      const mergedForCache: SessionBoxProviderMetadata = {
        provider: normalizedProvider,
        nativeSessionId: providerSwitched
          ? (meta.nativeSessionId ?? null)
          : meta.nativeSessionId !== undefined
            ? meta.nativeSessionId
            : (baseMeta.nativeSessionId ?? null),
        claudeProjectSlug: providerSwitched
          ? (meta.claudeProjectSlug ?? null)
          : meta.claudeProjectSlug !== undefined
            ? meta.claudeProjectSlug
            : (baseMeta.claudeProjectSlug ?? null),
        antigravityProfileDir: providerSwitched
          ? (meta.antigravityProfileDir ?? null)
          : meta.antigravityProfileDir !== undefined
            ? meta.antigravityProfileDir
            : (baseMeta.antigravityProfileDir ?? null),
        repoName:
          meta.repoName !== undefined
            ? meta.repoName
            : (baseMeta.repoName ?? persisted.repoName ?? null),
        ...(pendingSnapshotHydration !== undefined ? { pendingSnapshotHydration } : {}),
      };
      sessionMetadataByThread.set(threadId, mergedForCache);
      const mergedForDb: SessionBoxProviderMetadata = {
        ...mergedForCache,
        ...(pendingSpotReclaimResume !== null ? { pendingSpotReclaimResume } : {}),
        ...(boxInfraRecovery !== null && Object.keys(boxInfraRecovery).length > 0
          ? { boxInfraRecovery }
          : {}),
        ...(persisted.agentRestartedAt !== undefined
          ? { agentRestartedAt: persisted.agentRestartedAt }
          : {}),
        ...(needsOnDemandMigration ? { needsOnDemandMigration: true } : {}),
        ...(preserveLocalArtifactsOnNextWake ? { preserveLocalArtifactsOnNextWake: true } : {}),
        ...(homeFoldersCopied ? { homeFoldersCopied: true } : {}),
        ...(homeFilesListed ? { homeFilesListed: true } : {}),
        ...(artifactsRestorePending ? { artifactsRestorePending: true } : {}),
        ...(stagedArtifactPaths.length > 0 ? { stagedArtifactPaths } : {}),
        ...(stagedNativeAttachments.length > 0 ? { stagedNativeAttachments } : {}),
        ...(stagedRequestSecretFiles.length > 0 ? { stagedRequestSecretFiles } : {}),
      };
      return mergedForDb;
    };

    if (!ownsPrimaryBox) {
      mergeAndCache({});
      return;
    }

    yield* withBoxMetaLock(
      existingBox.boxId,
      Effect.gen(function* () {
        const freshBox = (yield* getBoxById(existingBox.boxId)) ?? existingBox;
        if (freshBox.state === "terminated") {
          mergeAndCache({});
          return;
        }
        const persisted = parseSessionMetadataJson(freshBox.sessionMetadataJson);
        const mergedForDb = mergeAndCache(persisted);
        const now = yield* nowIso;
        yield* store
          .updateBox(freshBox.boxId, {
            sessionMetadataJson: serializeSessionMetadataJson(mergedForDb),
            updatedAt: now,
          })
          .pipe(Effect.ignore);
      }),
    );
  });

  const setThreadActivityChecker: T4SessionBoxManager["Service"]["setThreadActivityChecker"] = (
    fn,
  ) => {
    defaultThreadActivityChecker = fn;
  };

  let closeIdleAgents: (boxId: string) => Effect.Effect<void> = () => Effect.void;
  const setIdleAgentCloser: T4SessionBoxManager["Service"]["setIdleAgentCloser"] = (fn) => {
    closeIdleAgents = fn;
  };

  let readHelpers: (
    box: T4SessionBoxRow,
  ) => Effect.Effect<ReadonlyArray<SessionBoxConversation>> = () => Effect.succeed([]);
  const setConversationReader: T4SessionBoxManager["Service"]["setConversationReader"] = (fn) => {
    readHelpers = fn;
  };
  const helperConversations = Effect.fn("T4SessionBoxManager.helperConversations")(function* (
    box: T4SessionBoxRow,
  ) {
    return (yield* readHelpers(box))
      .toSorted((a, b) => b.usedAtMs - a.usedAtMs)
      .flatMap(({ driver, nativeSessionId, antigravityProfileDir }) => {
        const provider = normalizeSnapshotProvider(driver);
        return provider === null ? [] : [{ provider, nativeSessionId, antigravityProfileDir }];
      });
  });

  let readSetupCommand: (threadId: string) => Effect.Effect<string | null> = () =>
    Effect.succeed(null);
  const setSetupCommandReader: T4SessionBoxManager["Service"]["setSetupCommandReader"] = (fn) => {
    readSetupCommand = fn;
  };

  const acquireActiveRefSync = (boxId: string): (() => void) => {
    activeRefCounts.set(boxId, (activeRefCounts.get(boxId) ?? 0) + 1);
    activeRefGenerations.set(boxId, (activeRefGenerations.get(boxId) ?? 0) + 1);
    let released = false;
    return () => {
      if (released) return;
      released = true;
      const next = (activeRefCounts.get(boxId) ?? 1) - 1;
      if (next <= 0) activeRefCounts.delete(boxId);
      else activeRefCounts.set(boxId, next);
    };
  };

  const withReservationLocks = <A, E, R>(
    files: ReadonlyArray<string>,
    effect: Effect.Effect<A, E, R>,
  ): Effect.Effect<A, E | T4SessionBoxError, R> => {
    const lockPaths = [...new Set(files)]
      .filter((file) => NodeFS.existsSync(NodePath.dirname(file)))
      .toSorted()
      .map((file) => NodePath.join(NodePath.dirname(file), "reservations.lock"));
    if (lockPaths.length === 0) return effect;
    return Effect.acquireUseRelease(
      Effect.tryPromise({
        try: () => acquireReservationFlockLocks(lockPaths),
        catch: (cause) =>
          new T4SessionBoxError({
            operation: "reservation-lock",
            reason: cause instanceof Error ? cause.message : String(cause),
            cause,
          }),
      }),
      () => effect,
      (handle) => Effect.promise(() => handle.release()).pipe(Effect.ignore),
    );
  };

  const updateCachedGitStatus: T4SessionBoxManager["Service"]["updateCachedGitStatus"] = Effect.fn(
    "T4SessionBoxManager.updateCachedGitStatus",
  )(function* (boxId, statusJson) {
    const now = yield* nowIso;
    const parsedBranch = parseValidBranchFromGitStatusJson(statusJson);
    yield* store
      .updateBox(boxId, {
        cachedGitStatusJson: statusJson,
        ...(parsedBranch !== null ? { branch: parsedBranch } : {}),
        updatedAt: now,
      })
      .pipe(Effect.ignore);
  });

  const getCachedGitStatus: T4SessionBoxManager["Service"]["getCachedGitStatus"] = Effect.fn(
    "T4SessionBoxManager.getCachedGitStatus",
  )(function* (worktreePath) {
    const box = yield* getBoxForPath(worktreePath);
    return box?.cachedGitStatusJson ?? null;
  });

  const withActiveRef: T4SessionBoxManager["Service"]["withActiveRef"] = (boxId, effect) =>
    Effect.acquireUseRelease(
      Effect.sync(() => {
        activeRefCounts.set(boxId, (activeRefCounts.get(boxId) ?? 0) + 1);
        activeRefGenerations.set(boxId, (activeRefGenerations.get(boxId) ?? 0) + 1);
      }),
      () => effect,
      () =>
        Effect.sync(() => {
          const next = (activeRefCounts.get(boxId) ?? 1) - 1;
          if (next <= 0) activeRefCounts.delete(boxId);
          else activeRefCounts.set(boxId, next);
        }),
    );

  // One thread attaching while another detaches must not write back the other's old list.
  const changeAttachedThreads = (boxId: string, change: (threadIds: Set<string>) => void) =>
    withBoxMetaLock(
      boxId,
      Effect.gen(function* () {
        const box = yield* getBoxById(boxId);
        if (box === null) return null;
        const threadIds = new Set(parseAttachedThreadsJson(box.attachedThreadsJson));
        change(threadIds);
        const now = yield* nowIso;
        return yield* store
          .updateBox(boxId, {
            attachedThreadsJson: serializeAttachedThreadsJson([...threadIds].toSorted()),
            updatedAt: now,
          })
          .pipe(Effect.orElseSucceed(() => box));
      }),
    );

  const attachThreadToWorktree: T4SessionBoxManager["Service"]["attachThreadToWorktree"] =
    Effect.fn("T4SessionBoxManager.attachThreadToWorktree")(function* (input) {
      const box = yield* getBoxForPath(input.worktreePath);
      if (box === null || box.state === "terminated") return null;
      if (box.threadId !== input.threadId) {
        attachedThreadToBox.set(input.threadId, box.boxId);
        let members = attachedThreadsByBox.get(box.boxId);
        if (members === undefined) {
          members = new Set();
          attachedThreadsByBox.set(box.boxId, members);
        }
        members.add(input.threadId);
        const attached = members;
        const updated = yield* changeAttachedThreads(box.boxId, (persisted) => {
          for (const id of attached) persisted.add(id);
          persisted.delete(box.threadId);
        });
        return updated ?? box;
      }
      return box;
    });

  const detachThread: T4SessionBoxManager["Service"]["detachThread"] = Effect.fn(
    "T4SessionBoxManager.detachThread",
  )(function* (threadId) {
    const cachedBoxId = attachedThreadToBox.get(threadId);
    if (cachedBoxId !== undefined) {
      attachedThreadToBox.delete(threadId);
      const members = attachedThreadsByBox.get(cachedBoxId);
      members?.delete(threadId);
      if (members !== undefined && members.size === 0) {
        attachedThreadsByBox.delete(cachedBoxId);
      }
    }
    const box =
      cachedBoxId !== undefined
        ? yield* getBoxById(cachedBoxId)
        : yield* store.findByAttachedThread(threadId).pipe(Effect.orElseSucceed(() => null));
    if (box !== null && box.threadId !== threadId) {
      yield* changeAttachedThreads(box.boxId, (persisted) => persisted.delete(threadId));
    }
  });

  const readAiProxyToken = (): string | null => {
    const tokenPath = env.T4_AI_PROXY_TOKEN_FILE?.trim() || "/run/t4-ai-proxy/ai-proxy.token";
    const text = readOptionalText(tokenPath)?.trim();
    return text && text.length > 0 ? text : null;
  };

  const collectSecretsForBootstrap = (): Record<string, string | null> => {
    const secrets: Record<string, string | null> = {};
    const secretsDir = env.T4_SECRETS_DIR?.trim() || "/run/t4-secrets";
    const defaultsEnvPath = env.T4_DEFAULTS_ENV_FILE?.trim() || "/defaults/.env";
    const clientEnvPath = env.T4_CLIENT_ENV_FILE?.trim() || "/client/.env";
    const t3TokenPath =
      env.T4_AGENTS_TOKEN_FILE?.trim() || NodePath.join(homeDir, ".config", "t3-agents", "token");

    const defaultsEnv = readOptionalText(defaultsEnvPath);
    if (defaultsEnv !== null) secrets["defaults/.env"] = defaultsEnv;
    const clientEnv = readOptionalText(clientEnvPath);
    if (clientEnv !== null) secrets["client/.env"] = clientEnv;
    const t3Token = readOptionalText(t3TokenPath);
    if (t3Token !== null) secrets["t3-agents/token"] = t3Token;
    const aiProxyToken = readAiProxyToken();
    if (aiProxyToken !== null) secrets["ai-proxy.token"] = aiProxyToken;
    const agyToken = readAntigravityToken(env, homeDir);
    if (agyToken !== null) secrets["antigravity/oauth-token"] = agyToken;

    for (const acct of discoverClaudeAccountFiles(env)) {
      const tok = readOptionalText(acct.file);
      if (tok !== null) secrets[`claude-accounts/${acct.key}.token`] = tok.trim();
    }
    const codex = discoverCodexAccountFiles(env, homeDir);
    if (codex.fleetJsonPath) {
      const fleet = readOptionalText(codex.fleetJsonPath);
      if (fleet !== null) secrets["codex/fleet.json"] = fleet;
    }
    for (const acct of codex.accounts) {
      const authText = readOptionalText(acct.authPath);
      if (authText !== null) {
        const dest =
          acct.key === "main" ? "codex/main/auth.json" : `codex/homes/${acct.key}/auth.json`;
        secrets[dest] = authText;
      }
    }
    const ramSecrets = collectProjectedRamSecrets(secretsDir);
    if (ramSecrets !== null) {
      for (const [key, value] of ramSecrets.files) {
        secrets[key] = value;
      }
    }
    return secrets;
  };

  const collectSharedHomeForBootstrap = (): Record<
    string,
    { readonly contentB64: string; readonly sha256: string }
  > => {
    const bundle: Record<string, { readonly contentB64: string; readonly sha256: string }> = {};
    for (const relPath of MERGEABLE_SHARED_HOME_PATHS) {
      const full = NodePath.join(homeDir, relPath);
      const text = readOptionalText(full);
      if (text !== null) {
        const buf = Buffer.from(text, "utf8");
        const sha = sha256Hex(buf);
        rememberSharedHomeBase(relPath, sha, text);
        bundle[relPath] = { contentB64: buf.toString("base64"), sha256: sha };
      }
    }
    // Non-secret named AWS profiles (credential_process); never includes static .aws/credentials.
    const awsDir = NodePath.join(homeDir, ".aws");
    const awsConfigPath = NodePath.join(awsDir, "config");
    try {
      if (NodeFS.lstatSync(awsDir).isDirectory() && NodeFS.lstatSync(awsConfigPath).isFile()) {
        const buf = NodeFS.readFileSync(awsConfigPath);
        bundle[".aws/config"] = { contentB64: buf.toString("base64"), sha256: sha256Hex(buf) };
      }
    } catch {
      // Optional ~/.aws/config absent or unreadable.
    }
    const skillFiles = collectFilesRecursively(
      NodePath.join(homeDir, ".config", "t4", "skills"),
      ".config/t4/skills",
    );
    for (const relPath of skillFiles) {
      try {
        const buf = NodeFS.readFileSync(NodePath.join(homeDir, relPath));
        bundle[relPath] = { contentB64: buf.toString("base64"), sha256: sha256Hex(buf) };
      } catch {
        // Skip unreadable files.
      }
    }
    const claudeProjectsDir = NodePath.join(homeDir, ".claude", "projects");
    if (NodeFS.existsSync(claudeProjectsDir)) {
      let projectEntries: NodeFS.Dirent[] = [];
      try {
        projectEntries = NodeFS.readdirSync(claudeProjectsDir, { withFileTypes: true });
      } catch {
        projectEntries = [];
      }
      for (const entry of projectEntries) {
        if (!entry.isDirectory() || entry.isSymbolicLink()) continue;
        const memoryDir = NodePath.join(claudeProjectsDir, entry.name, "memory");
        if (!NodeFS.existsSync(memoryDir)) continue;
        const memoryFiles = collectFilesRecursively(
          memoryDir,
          `.claude/projects/${entry.name}/memory`,
        );
        for (const relPath of memoryFiles) {
          if (!isAllowedSharedHomePath(relPath)) continue;
          try {
            const buf = NodeFS.readFileSync(NodePath.join(homeDir, relPath));
            bundle[relPath] = { contentB64: buf.toString("base64"), sha256: sha256Hex(buf) };
          } catch {
            // Skip unreadable files.
          }
        }
      }
    }
    return bundle;
  };

  const waitForAgentHealthy = async (
    target: SessionBoxTarget,
    timeoutMs = healthTimeoutMs,
  ): Promise<void> => {
    const effectiveTimeoutMs = Math.max(1, timeoutMs);
    const deadline = performance.now() + effectiveTimeoutMs;
    let lastError: unknown;
    while (performance.now() < deadline) {
      const remainingMs = Math.max(1, Math.ceil(deadline - performance.now()));
      try {
        const health = await askHealth(target, Math.min(5_000, effectiveTimeoutMs, remainingMs));
        if (health.ok) return;
      } catch (err) {
        lastError = err;
      }
      const sleepMs = Math.min(healthPollIntervalMs, Math.max(0, deadline - performance.now()));
      if (sleepMs <= 0) break;
      await new Promise((r) => setTimeout(r, sleepMs));
    }
    throw new Error(
      `Timed out waiting for t4-session-agent /health (${lastError instanceof Error ? lastError.message : "unreachable"})`,
    );
  };

  /**
   * After a relay outage, or after T3 itself stood still, every box is silent at once. So a silent
   * box counts only while another one answers, or while it is the only silent one and its own port
   * still takes connections.
   */
  const isLinkProven = (boxId: string, nowMs: number): boolean => {
    const isRecent = (atMs: number | undefined) =>
      atMs !== undefined && nowMs - atMs <= LINK_PROOF_MS;
    if ([...answeredAtMs].some(([other, atMs]) => other !== boxId && isRecent(atMs))) return true;
    return (
      isRecent(heldWithoutAnswerAtMs.get(boxId)) &&
      [...boxesToCheck].every(([other, { sinceMs }]) => other === boxId || sinceMs === null)
    );
  };

  /**
   * AI-960: counts a failed try to reach a box that AWS calls running, and restarts its machine on the
   * same disk once the agent on it was silent for long enough. The agent then comes up without its
   * keys, and the next look sets it up again. Call it under the box's lock. Returns whether it did.
   */
  const restartIfSilent = Effect.fn("T4SessionBoxManager.restartIfSilent")(function* (
    { boxId, instanceId }: T4SessionBoxRow,
    described: AwsDescribeResult,
  ) {
    const nowMs = yield* Clock.currentTimeMillis;
    const linkProven = isLinkProven(boxId, nowMs);
    const before = boxesToCheck.get(boxId) ?? notSilent;
    const sinceMs = before.sinceMs ?? nowMs;
    const silence = {
      ...before,
      sinceMs,
      failedTries: before.failedTries + (linkProven ? 1 : 0),
    };
    boxesToCheck.set(boxId, silence);
    const silentMs = nowMs - sinceMs;
    if (
      restartMachine === undefined ||
      instanceId === null ||
      !linkProven ||
      silentMs < SILENT_RESTART_MS ||
      silence.failedTries < SILENT_RESTART_TRIES ||
      described.spotInterrupted === true ||
      inFlightBoxEvents.has(`${boxId}:spot_reclaim`) ||
      stoppingBoxes.has(boxId)
    ) {
      return false;
    }
    const about = { boxId, instanceId, silentMs, failedTries: silence.failedTries };

    const fresh = yield* getBoxById(boxId);
    if (fresh === null || fresh.state !== "running") return false;
    const restartedAt = parseSessionMetadataJson(fresh.sessionMetadataJson).agentRestartedAt;
    if (restartedAt !== undefined && nowMs - Date.parse(restartedAt) < SILENT_RESTART_AGAIN_MS) {
      if (!silence.isWaitLogged) {
        boxesToCheck.set(boxId, { ...silence, isWaitLogged: true });
        yield* Effect.logWarning(
          "t4 session box is silent again within an hour of its restart; its machine is not restarted now",
          { ...about, restartedAt },
        );
      }
      return false;
    }

    const target = buildTarget({ ...fresh, privateIp: described.privateIp ?? fresh.privateIp });
    if (target === null) return false;
    yield* Effect.promise(() => askHealth(target, lastAskTimeoutMs).catch(() => null)).pipe(
      Effect.interruptible,
    );
    if ((boxesToCheck.get(boxId) ?? notSilent).sinceMs === null) return false;

    // Also after a failed command: AWS may have taken it, so the box gets its time to come back.
    boxesToCheck.set(boxId, notSilent);
    const atIso = yield* nowIso;
    const restarted = yield* Effect.tryPromise({
      try: () => restartMachine({ boxId, instanceId }),
      catch: (cause) =>
        new T4SessionBoxError({
          operation: "restart",
          boxId,
          reason: cause instanceof Error ? cause.message : String(cause),
          cause,
        }),
    }).pipe(
      Effect.as(true),
      Effect.catch((cause) =>
        Effect.logWarning("t4 session box silent, and its machine could not be restarted", {
          ...about,
          cause,
        }).pipe(Effect.as(false)),
      ),
    );
    if (!restarted) return false;
    yield* Effect.logWarning(
      "t4 session box restarted its machine, because the agent on it had stopped answering",
      about,
    );
    verifiedBootstrapByBox.delete(boxId);
    heldWithoutAnswerAtMs.delete(boxId);
    yield* withBoxMetaLock(
      boxId,
      Effect.gen(function* () {
        const latest = (yield* getBoxById(boxId)) ?? fresh;
        const meta = parseSessionMetadataJson(latest.sessionMetadataJson);
        // The tries to resume its sessions failed on the silent agent, so they count from zero again.
        const boxInfraRecovery = Object.fromEntries(
          Object.entries(meta.boxInfraRecovery ?? {}).map(([threadId, tries]) => [
            threadId,
            { ...tries, attempts: 0 },
          ]),
        );
        yield* store.updateBox(boxId, {
          sessionMetadataJson: serializeSessionMetadataJson({
            ...meta,
            boxInfraRecovery,
            agentRestartedAt: atIso,
          }),
          updatedAt: atIso,
        });
      }),
    ).pipe(
      Effect.catch((cause) =>
        Effect.logWarning("t4 session box restart could not be noted", { ...about, cause }),
      ),
    );
    return true;
  }, Effect.uninterruptible);

  const reconcileUnreachableRunningBox = Effect.fn(
    "T4SessionBoxManager.reconcileUnreachableRunningBox",
  )(function* (boxId: string) {
    if (inFlightWakes.has(boxId) || stoppingBoxes.has(boxId) || reconcilingBoxes.has(boxId)) {
      return { kind: "skipped" as const };
    }
    reconcilingBoxes.add(boxId);
    return yield* Effect.gen(function* () {
      const outcome = yield* withBoxLock(
        boxId,
        Effect.gen(function* () {
          if (inFlightWakes.has(boxId) || stoppingBoxes.has(boxId)) {
            return { kind: "skipped" as const };
          }
          const fresh = yield* getBoxById(boxId);
          if (fresh === null || fresh.state !== "running" || !fresh.instanceId) {
            return { kind: "skipped" as const };
          }
          const described = yield* Effect.tryPromise({
            try: () => awsDriver.describe({ boxId: fresh.boxId, instanceId: fresh.instanceId! }),
            catch: (cause) =>
              new T4SessionBoxError({
                operation: "reconcile-describe",
                boxId: fresh.boxId,
                reason: cause instanceof Error ? cause.message : String(cause),
                cause,
              }),
          }).pipe(
            Effect.tapError((cause) =>
              Effect.logWarning("t4 session box unreachable-running describe failed", {
                boxId: fresh.boxId,
                instanceId: fresh.instanceId,
                cause,
              }),
            ),
            Effect.orElseSucceed(() => null),
          );
          if (described === null) {
            return { kind: "describe-failed" as const };
          }

          const ec2State = described.state.trim().toLowerCase();
          const now = yield* nowIso;

          if (ec2State === "stopped" || ec2State === "stopping") {
            verifiedBootstrapByBox.delete(fresh.boxId);
            consecutiveSecretSyncFailures.delete(fresh.boxId);
            pendingCredentialRetryByBox.delete(fresh.boxId);
            yield* releasePreviewPorts(fresh.boxId).pipe(Effect.ignore);
            const marked = yield* markPersistentSpotForOnDemandMigration(
              fresh,
              described,
              "reconcile_unreachable_stopped",
            );
            // The box stopped unexpectedly without a clean flush; preserve any newer ~/artifacts on EBS on next wake.
            yield* withBoxMetaLock(
              marked.boxId,
              Effect.gen(function* () {
                const latestForMeta = (yield* getBoxById(marked.boxId)) ?? marked;
                yield* store
                  .updateBox(marked.boxId, {
                    state: "stopped",
                    stoppedAt: now,
                    sessionMetadataJson: mergePreserveLocalArtifactsOnNextWake(
                      latestForMeta.sessionMetadataJson,
                      latestForMeta.threadId,
                      true,
                    ),
                    updatedAt: now,
                  })
                  .pipe(Effect.ignore);
              }),
            );
            yield* Effect.logWarning(
              "t4 session box reconciled unreachable running box to stopped",
              {
                boxId: fresh.boxId,
                instanceId: fresh.instanceId,
                ec2State: described.state,
              },
            );
            return { kind: "stopped" as const };
          }

          if (isEc2GoneState(ec2State)) {
            verifiedBootstrapByBox.delete(fresh.boxId);
            consecutiveSecretSyncFailures.delete(fresh.boxId);
            pendingCredentialRetryByBox.delete(fresh.boxId);
            yield* releasePreviewPorts(fresh.boxId).pipe(Effect.ignore);
            clearStagedUploadCacheForBox(fresh.boxId);
            const safety = yield* verifySnapshotSafeForHibernation(fresh);
            if (safety.safe) {
              const forceOnDemand =
                isAwsSpotInstance(described) || getConfig().pricingMode === "on-demand";
              yield* withBoxMetaLock(
                fresh.boxId,
                Effect.gen(function* () {
                  const latestForMeta = (yield* getBoxById(fresh.boxId)) ?? fresh;
                  const metaBeforeHib = parseSessionMetadataJson(latestForMeta.sessionMetadataJson);
                  const hadMigrationFlag = metaBeforeHib.needsOnDemandMigration === true;
                  const hadPreserveArtifacts =
                    metaBeforeHib.preserveLocalArtifactsOnNextWake === true;
                  let nextMetaJson = latestForMeta.sessionMetadataJson;
                  if (hadMigrationFlag) {
                    nextMetaJson = mergeNeedsOnDemandMigration(
                      nextMetaJson,
                      latestForMeta.threadId,
                      false,
                    );
                  }
                  if (hadPreserveArtifacts) {
                    nextMetaJson = mergePreserveLocalArtifactsOnNextWake(
                      nextMetaJson,
                      latestForMeta.threadId,
                      false,
                    );
                  }
                  yield* store
                    .updateBox(fresh.boxId, {
                      state: "hibernated",
                      hibernatedAt: now,
                      stoppedAt: null,
                      instanceId: null,
                      privateIp: null,
                      directEndpoint: null,
                      ...(forceOnDemand ? { pricingMode: "on-demand" as const } : {}),
                      ...(hadMigrationFlag || hadPreserveArtifacts
                        ? { sessionMetadataJson: nextMetaJson }
                        : {}),
                      updatedAt: now,
                    })
                    .pipe(Effect.ignore);
                }),
              );
              yield* Effect.logWarning(
                "t4 session box reconciled unreachable running box to hibernated from verified snapshot",
                {
                  boxId: fresh.boxId,
                  instanceId: fresh.instanceId,
                  ec2State: described.state,
                },
              );
              return { kind: "hibernated" as const };
            }
            const errMsg = `EC2 instance ${fresh.instanceId} is ${described.state}; no safe snapshot (${safety.reason})`;
            yield* store
              .updateBox(fresh.boxId, {
                state: "error",
                privateIp: null,
                directEndpoint: null,
                error: errMsg,
                updatedAt: now,
              })
              .pipe(Effect.ignore);
            yield* Effect.logWarning(
              "t4 session box reconciled unreachable running box to error (no safe snapshot)",
              {
                boxId: fresh.boxId,
                instanceId: fresh.instanceId,
                ec2State: described.state,
                reason: safety.reason,
              },
            );
            return { kind: "error" as const };
          }

          if (ec2State === "running") {
            let latestBox = fresh;
            if (described.privateIp && described.privateIp !== fresh.privateIp) {
              latestBox =
                (yield* store
                  .updateBox(fresh.boxId, {
                    privateIp: described.privateIp,
                    updatedAt: now,
                  })
                  .pipe(Effect.orElseSucceed(() => null))) ?? fresh;
            }
            const target = buildTarget(latestBox);
            if (target === null) {
              return { kind: "still-unreachable" as const };
            }
            const healthAttempt = yield* Effect.tryPromise({
              try: () => askHealth(target, fastHealthTimeoutMs),
              catch: (cause) =>
                new T4SessionBoxError({
                  operation: "reconcile-health",
                  boxId: latestBox.boxId,
                  reason: cause instanceof Error ? cause.message : String(cause),
                  cause,
                }),
            }).pipe(
              Effect.map((health) => ({ ok: true as const, health })),
              Effect.orElseSucceed(() => ({ ok: false as const })),
            );
            if (healthAttempt.ok && healthAttempt.health.ok) {
              const prev = verifiedBootstrapByBox.get(latestBox.boxId);
              if (isHealthUnbootstrapped(healthAttempt.health, prev, latestBox.instanceId)) {
                verifiedBootstrapByBox.delete(latestBox.boxId);
                return {
                  kind: "needs-rebootstrap" as const,
                  box: latestBox,
                  target,
                  observedGeneration: prev?.generation ?? 0,
                };
              }
              yield* recordVerifiedBootstrap(
                latestBox.boxId,
                latestBox.instanceId,
                healthAttempt.health,
              );
              return { kind: "healthy" as const };
            }
            verifiedBootstrapByBox.delete(latestBox.boxId);
            return (yield* restartIfSilent(latestBox, described))
              ? { kind: "restarted" as const }
              : { kind: "still-unreachable" as const };
          }

          return { kind: "skipped" as const };
        }),
      );

      // Re-bootstrap runs outside withBoxLock because enqueueOrJoinBoxWake acquires withBoxLock.
      if (outcome.kind === "needs-rebootstrap") {
        yield* Effect.logWarning(
          "t4 session box unreachable-running probe found unbootstrapped agent; proactively re-bootstrapping",
          { boxId: outcome.box.boxId, instanceId: outcome.box.instanceId },
        );
        const rebootstrapped = yield* rebootstrapRunningBox(outcome.box, outcome.target, {
          touchActivity: false,
          observedGeneration: outcome.observedGeneration,
          onlyIfRunning: true,
        }).pipe(
          Effect.as(true),
          Effect.tapError((cause) =>
            Effect.logWarning("t4 session box proactive re-bootstrap after reconcile failed", {
              boxId: outcome.box.boxId,
              cause,
            }),
          ),
          Effect.orElseSucceed(() => false),
        );
        if (rebootstrapped) {
          consecutiveSecretSyncFailures.delete(outcome.box.boxId);
          pendingCredentialRetryByBox.delete(outcome.box.boxId);
          return { kind: "rebootstrapped" as const };
        }
        return { kind: "still-unreachable" as const };
      }

      return outcome;
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          reconcilingBoxes.delete(boxId);
        }),
      ),
    );
  });

  const checkTroubledBoxes: T4SessionBoxManager["Service"]["checkTroubledBoxes"] = Effect.fn(
    "T4SessionBoxManager.checkTroubledBoxes",
  )(function* () {
    yield* Effect.forEach(
      [...boxesToCheck.keys()],
      (boxId) =>
        Effect.gen(function* () {
          const box = yield* getBoxById(boxId);
          if (box?.state === "running") yield* reconcileUnreachableRunningBox(boxId);
          else boxesToCheck.delete(boxId);
        }),
      { concurrency: BROADCAST_CONCURRENCY, discard: true },
    );
  });

  const syncSecretsToSingleBox = Effect.fn("T4SessionBoxManager.syncSecretsToSingleBox")(function* (
    box: T4SessionBoxRow,
    payload: RemoteSecretsSyncRequest,
    opts?: { readonly retryVersion?: number },
  ) {
    const target = buildTarget(box);
    if (target === null) return false;
    const existingPending =
      opts?.retryVersion === undefined ? pendingCredentialRetryByBox.get(box.boxId) : undefined;
    const consumedVersion = opts?.retryVersion ?? existingPending?.version;
    const effectivePayload =
      existingPending !== undefined
        ? mergeSecretsSyncPayload(existingPending.payload, payload)
        : payload;
    const observedGeneration = verifiedBootstrapByBox.get(box.boxId)?.generation ?? 0;
    const syncOnce = (t: SessionBoxTarget) =>
      Effect.tryPromise({
        try: async () => {
          await heardFrom(t.boxId, agentSyncSecrets(t, effectivePayload, options.answerTimeoutMs));
          return true;
        },
        catch: (cause) =>
          new T4SessionBoxError({
            operation: "sync-secrets",
            boxId: box.boxId,
            reason: cause instanceof Error ? cause.message : String(cause),
            cause,
          }),
      });
    const outcome = yield* syncOnce(target).pipe(
      Effect.catchIf(
        (err) => isBoxNotBootstrappedError(err),
        (err) =>
          Effect.gen(function* () {
            const recovered = yield* recoverUnbootstrappedRunningBox(box.boxId, {
              observedGeneration,
              touchActivity: false,
            }).pipe(Effect.orElseSucceed(() => null));
            if (recovered === null) return yield* err;
            return yield* syncOnce(recovered.target);
          }),
      ),
      Effect.map(() => ({ ok: true as const })),
      Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
    );

    if (outcome.ok) {
      consecutiveSecretSyncFailures.delete(box.boxId);
      if (
        consumedVersion !== undefined &&
        pendingCredentialRetryByBox.get(box.boxId)?.version === consumedVersion
      ) {
        pendingCredentialRetryByBox.delete(box.boxId);
      }
      return true;
    }

    yield* Effect.logWarning("t4 session box secret sync failed", {
      boxId: box.boxId,
      cause: outcome.err,
    });

    let reconciledKind: string | null = null;
    const isUnanswered =
      isRemoteSessionTransportError(outcome.err.cause) &&
      outcome.err.cause.unansweredMs !== undefined;
    if (isUnanswered || isTransientRelayConnectError(outcome.err)) {
      const nextCount = (consecutiveSecretSyncFailures.get(box.boxId) ?? 0) + 1;
      consecutiveSecretSyncFailures.set(box.boxId, nextCount);
      if (nextCount >= SECRET_SYNC_RECONCILE_THRESHOLD) {
        const reconciled = yield* reconcileUnreachableRunningBox(box.boxId);
        reconciledKind = reconciled.kind;
      }
    }

    if (reconciledKind !== "rebootstrapped") {
      const afterBox = yield* getBoxById(box.boxId);
      if (afterBox !== null && afterBox.state === "running") {
        const currentPending = pendingCredentialRetryByBox.get(box.boxId);
        const merged = mergeSecretsSyncPayload(currentPending?.payload, effectivePayload);
        nextPendingCredentialRetryVersion += 1;
        pendingCredentialRetryByBox.set(box.boxId, {
          payload: merged,
          version: nextPendingCredentialRetryVersion,
        });
      } else {
        pendingCredentialRetryByBox.delete(box.boxId);
      }
    }

    return false;
  });

  const broadcastSecretsDetailed = Effect.fn("T4SessionBoxManager.broadcastSecretsDetailed")(
    function* (
      payload: RemoteSecretsSyncRequest,
      opts?: { readonly excludeBoxId?: string | null },
    ) {
      const running = yield* store
        .listByState(["running"])
        .pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<T4SessionBoxRow>));
      const targets = running.filter((box) => box.boxId !== opts?.excludeBoxId);
      if (targets.length === 0) {
        return { attempted: 0, delivered: 0, allDelivered: true } as const;
      }
      const outcomes = yield* Effect.forEach(
        targets,
        (box) => syncSecretsToSingleBox(box, payload),
        { concurrency: BROADCAST_CONCURRENCY },
      );
      const delivered = outcomes.filter(Boolean).length;
      return {
        attempted: targets.length,
        delivered,
        allDelivered: delivered === targets.length,
      } as const;
    },
  );

  const broadcastSecretsToRunningBoxes: T4SessionBoxManager["Service"]["broadcastSecretsToRunningBoxes"] =
    Effect.fn("T4SessionBoxManager.broadcastSecretsToRunningBoxes")(function* (payload, opts) {
      const result = yield* broadcastSecretsDetailed(payload, opts);
      return result.delivered;
    });

  const syncCodexAuthFromBox: T4SessionBoxManager["Service"]["syncCodexAuthFromBox"] = Effect.fn(
    "T4SessionBoxManager.syncCodexAuthFromBox",
  )(function* (input) {
    const key = input.accountKey.trim();
    if (!SAFE_ACCOUNT_KEY_RE.test(key) || key.includes("..")) {
      return yield* new T4SessionBoxError({
        operation: "codex-auth-sync",
        reason: "invalid accountKey",
      });
    }
    const parsedResult = parseJsonObjectResult(input.authJson);
    if (!parsedResult.ok) {
      return yield* new T4SessionBoxError({
        operation: "codex-auth-sync",
        reason:
          parsedResult.reason === "invalid_json"
            ? "authJson is not valid JSON"
            : "authJson must be a JSON object",
        ...(parsedResult.cause !== undefined ? { cause: parsedResult.cause } : {}),
      });
    }
    const parsed = parsedResult.value;
    const incomingMs = parseLastRefreshMs(input.authJson, input.lastRefresh);

    return yield* withCodexAccountLock(
      key,
      Effect.gen(function* () {
        const { accounts } = discoverCodexAccountFiles(env, homeDir);
        const match = accounts.find((a) => a.key === key);
        const sharedHome = env.T4_CODEX_SHARED_HOME?.trim() || NodePath.join(homeDir, ".codex");
        const accountsFile =
          env.T4_CODEX_ACCOUNTS_FILE?.trim() || env.T4_CODEX_ACCOUNTS?.trim() || null;
        const homesDir = NodePath.resolve(
          accountsFile !== null
            ? NodePath.dirname(accountsFile)
            : NodePath.join(sharedHome, "t4-accounts"),
          "homes",
        );
        let authPath: string;
        if (match !== undefined) {
          authPath = match.authPath;
        } else if (key === "main") {
          authPath = NodePath.join(sharedHome, "auth.json");
        } else {
          const resolvedAccountDir = NodePath.resolve(homesDir, key);
          if (!resolvedAccountDir.startsWith(`${homesDir}${NodePath.sep}`)) {
            return yield* new T4SessionBoxError({
              operation: "codex-auth-sync",
              reason: "invalid accountKey",
            });
          }
          authPath = NodePath.join(resolvedAccountDir, "auth.json");
        }

        const existingText = readOptionalText(authPath);
        const existingMs = existingText !== null ? parseLastRefreshMs(existingText, null) : null;

        // Monotonic compare: accept only when strictly newer (or no prior last_refresh).
        if (existingMs !== null && (incomingMs === null || incomingMs <= existingMs)) {
          return { ok: true, accepted: false, broadcastCount: 0 } as const;
        }
        if (existingText === input.authJson && existingMs !== null) {
          return { ok: true, accepted: false, broadcastCount: 0 } as const;
        }

        yield* Effect.tryPromise({
          try: () => writeFileAtomically(authPath, input.authJson, 0o600),
          catch: (cause) =>
            new T4SessionBoxError({
              operation: "codex-auth-sync",
              reason: "failed writing auth.json",
              cause,
            }),
        }).pipe(Effect.uninterruptible);
        const lastRefreshIso =
          input.lastRefresh ??
          (typeof parsed.last_refresh === "string"
            ? parsed.last_refresh
            : incomingMs !== null
              ? DateTime.formatIso(DateTime.makeUnsafe(incomingMs))
              : null);

        const broadcastResult = yield* broadcastSecretsDetailed(
          {
            codexAccounts: {
              [key]: { authJson: input.authJson, lastRefresh: lastRefreshIso },
            },
          },
          { excludeBoxId: input.boxId ?? null },
        );
        // Always advance digest: failed running boxes are queued per-box in pendingCredentialRetryByBox.
        lastCredentialDigests.set(`codex:${key}`, sha256Hex(input.authJson));
        return { ok: true, accepted: true, broadcastCount: broadcastResult.delivered } as const;
      }),
    );
  });

  /**
   * Watches `mserv` credential files (Codex `auth.json` / `fleet.json`, Claude accounts,
   * Antigravity token, `.env`) and fans out additions, changes, and sign-outs (`null`)
   * to every running Session Box. The first pass after a start sends everything, because
   * anything may have changed while T3 was down (AI-826).
   */
  const pollCredentialChangesAndBroadcast: T4SessionBoxManager["Service"]["pollCredentialChangesAndBroadcast"] =
    Effect.fn("T4SessionBoxManager.pollCredentialChangesAndBroadcast")(function* () {
      const current = new Map<
        string,
        {
          readonly kind: string;
          readonly key: string;
          readonly value: string;
          readonly hash: string;
        }
      >();

      const codex = discoverCodexAccountFiles(env, homeDir);
      if (codex.fleetJsonPath) {
        const fleetText = readOptionalText(codex.fleetJsonPath);
        if (fleetText !== null) {
          current.set("env:codex/fleet.json", {
            kind: "env",
            key: "codex/fleet.json",
            value: fleetText,
            hash: sha256Hex(fleetText),
          });
        }
      }
      if (codex.extraAccountsPath) {
        const extraText = readOptionalText(codex.extraAccountsPath);
        if (extraText !== null) {
          current.set("env:codex/accounts.json", {
            kind: "env",
            key: "codex/accounts.json",
            value: extraText,
            hash: sha256Hex(extraText),
          });
        }
      }
      for (const acct of codex.accounts) {
        const text = readOptionalText(acct.authPath);
        if (text !== null) {
          current.set(`codex:${acct.key}`, {
            kind: "codex",
            key: acct.key,
            value: text,
            hash: sha256Hex(text),
          });
        }
      }
      for (const acct of discoverClaudeAccountFiles(env)) {
        const tok = readOptionalText(acct.file)?.trim();
        if (tok) {
          current.set(`claude:${acct.key}`, {
            kind: "claude",
            key: acct.key,
            value: tok,
            hash: sha256Hex(tok),
          });
        }
      }
      const agyTok = readAntigravityToken(env, homeDir);
      if (agyTok) {
        current.set("antigravity:oauth", {
          kind: "antigravity",
          key: "oauth",
          value: agyTok,
          hash: sha256Hex(agyTok),
        });
      }
      const envSources: ReadonlyArray<readonly [string, string]> = [
        ["defaults/.env", env.T4_DEFAULTS_ENV_FILE?.trim() || "/defaults/.env"],
        ["client/.env", env.T4_CLIENT_ENV_FILE?.trim() || "/client/.env"],
      ];
      for (const [envKey, filePath] of envSources) {
        const text = readOptionalText(filePath);
        if (text !== null) {
          current.set(`env:${envKey}`, {
            kind: "env",
            key: envKey,
            value: text,
            hash: sha256Hex(text),
          });
        }
      }
      const aiProxyTok = readAiProxyToken();
      if (aiProxyTok !== null) {
        current.set("env:ai-proxy.token", {
          kind: "env",
          key: "ai-proxy.token",
          value: aiProxyTok,
          hash: sha256Hex(aiProxyTok),
        });
      }

      const secretsDir = env.T4_SECRETS_DIR?.trim() || "/run/t4-secrets";
      const currentRamGen = readRegularFileText(NodePath.join(secretsDir, "gen"));

      const codexAccounts: Record<
        string,
        { readonly authJson: string | null; readonly lastRefresh?: string | null }
      > = {};
      const claudeAccounts: Record<string, string | null> = {};
      let antigravityToken: string | null | undefined = undefined;
      const envFiles: Record<string, string | null> = {};
      let changed = false;

      const pendingSets: Array<readonly [string, string]> = [];
      const pendingDeletes: Array<string> = [];
      let pendingRamSnapshot: ProjectedRamSecretsSnapshot | null = null;

      for (const [id, entry] of current) {
        if (lastCredentialDigests.get(id) === entry.hash) continue;
        changed = true;
        pendingSets.push([id, entry.hash]);
        if (entry.kind === "codex") {
          const ms = parseLastRefreshMs(entry.value, null);
          codexAccounts[entry.key] = {
            authJson: entry.value,
            lastRefresh: ms !== null ? DateTime.formatIso(DateTime.makeUnsafe(ms)) : null,
          };
        } else if (entry.kind === "claude") {
          claudeAccounts[entry.key] = entry.value;
        } else if (entry.kind === "antigravity") {
          antigravityToken = entry.value;
        } else if (entry.kind === "env") {
          envFiles[entry.key] = entry.value;
        }
      }

      // Detect sign-outs / removed credentials and broadcast `null` to running boxes.
      for (const id of lastCredentialDigests.keys()) {
        if (current.has(id)) continue;
        changed = true;
        pendingDeletes.push(id);
        if (id.startsWith("codex:")) {
          codexAccounts[id.slice("codex:".length)] = { authJson: null };
        } else if (id.startsWith("claude:")) {
          claudeAccounts[id.slice("claude:".length)] = null;
        } else if (id === "antigravity:oauth") {
          antigravityToken = null;
        } else if (id.startsWith("env:")) {
          envFiles[id.slice("env:".length)] = null;
        }
      }

      if (currentRamGen !== null && currentRamGen !== lastRamSecretsGen) {
        const refreshedRam = collectProjectedRamSecrets(secretsDir);
        if (refreshedRam !== null) {
          pendingRamSnapshot = refreshedRam;
          changed = true;
          for (const prevKey of lastRamSecretKeys) {
            if (!refreshedRam.files.has(prevKey)) {
              envFiles[prevKey] = null;
            }
          }
          for (const [key, value] of refreshedRam.files) {
            envFiles[key] = value;
          }
        }
      }

      if (!changed) {
        if (pendingCredentialRetryByBox.size === 0) return 0;
        const retries = [...pendingCredentialRetryByBox.entries()];
        const outcomes = yield* Effect.forEach(
          retries,
          ([boxId, entry]) =>
            Effect.gen(function* () {
              const box = yield* getBoxById(boxId);
              if (box === null || box.state !== "running") {
                pendingCredentialRetryByBox.delete(boxId);
                consecutiveSecretSyncFailures.delete(boxId);
                return false;
              }
              return yield* syncSecretsToSingleBox(box, entry.payload, {
                retryVersion: entry.version,
              });
            }),
          { concurrency: BROADCAST_CONCURRENCY },
        );
        return outcomes.filter(Boolean).length;
      }

      const payload: RemoteSecretsSyncRequest = {
        ...(Object.keys(codexAccounts).length > 0 ? { codexAccounts } : {}),
        ...(Object.keys(claudeAccounts).length > 0 ? { claudeAccounts } : {}),
        ...(antigravityToken !== undefined ? { antigravityToken } : {}),
        ...(Object.keys(envFiles).length > 0 ? { envFiles } : {}),
      };
      const broadcastResult = yield* broadcastSecretsDetailed(payload);
      // Always advance watcher digests so healthy boxes are never re-spammed when one box is dead;
      // failed running boxes stay isolated in pendingCredentialRetryByBox.
      for (const [id, hash] of pendingSets) {
        lastCredentialDigests.set(id, hash);
      }
      for (const id of pendingDeletes) {
        lastCredentialDigests.delete(id);
      }
      if (pendingRamSnapshot !== null) {
        lastRamSecretsGen = pendingRamSnapshot.gen;
        lastRamSecretKeys = new Set(pendingRamSnapshot.files.keys());
      }
      for (const pendingBoxId of pendingCredentialRetryByBox.keys()) {
        const pendingBox = yield* getBoxById(pendingBoxId);
        if (pendingBox === null || pendingBox.state !== "running") {
          pendingCredentialRetryByBox.delete(pendingBoxId);
          consecutiveSecretSyncFailures.delete(pendingBoxId);
        }
      }
      return broadcastResult.delivered;
    });

  const syncSharedHomeFromBox: T4SessionBoxManager["Service"]["syncSharedHomeFromBox"] = Effect.fn(
    "T4SessionBoxManager.syncSharedHomeFromBox",
  )(function* (input) {
    const normRel = normalizeSafeRelPath(input.relPath);
    if (normRel === null || !isAllowedSharedHomePath(normRel)) {
      return yield* new T4SessionBoxError({
        operation: "shared-home-sync",
        boxId: input.boxId,
        reason: `path '${input.relPath}' is not in the shared-home allowlist`,
      });
    }
    const targetPath = NodePath.resolve(homeDir, normRel);
    const resolvedHome = NodePath.resolve(homeDir);
    if (targetPath !== resolvedHome && !targetPath.startsWith(`${resolvedHome}${NodePath.sep}`)) {
      return yield* new T4SessionBoxError({
        operation: "shared-home-sync",
        boxId: input.boxId,
        reason: "path escapes home directory",
      });
    }

    return yield* withSharedHomeLock(
      normRel,
      Effect.gen(function* () {
        const now = yield* nowIso;
        const isMergeable = MERGEABLE_SHARED_HOME_PATHS.has(normRel);
        const currentBuf = NodeFS.existsSync(targetPath) ? NodeFS.readFileSync(targetPath) : null;
        const currentSha = currentBuf !== null ? sha256Hex(currentBuf) : null;
        // Record pre-write baseline so concurrent edits after a restart can still 3-way merge.
        if (isMergeable && currentBuf !== null && currentSha !== null) {
          rememberSharedHomeBase(normRel, currentSha, currentBuf.toString("utf8"));
        }

        if (input.deleted === true) {
          if (isMergeable) {
            return yield* new T4SessionBoxError({
              operation: "shared-home-sync",
              boxId: input.boxId,
              reason: "deleting shared preference/note files is refused",
            });
          }
          // Only delete directory-tree files if baseSha256 matches (never clobber concurrent writes).
          if (currentSha !== null && input.baseSha256 && currentSha === input.baseSha256) {
            NodeFS.rmSync(targetPath, { force: true });
            const senderPending = pendingCredentialRetryByBox.get(input.boxId);
            if (senderPending?.payload.sharedHome?.[normRel] !== undefined) {
              const { [normRel]: _omitted, ...remainingShared } = senderPending.payload.sharedHome;
              const { sharedHome: _oldShared, ...restPayload } = senderPending.payload;
              const nextPayload: RemoteSecretsSyncRequest =
                Object.keys(remainingShared).length > 0
                  ? { ...restPayload, sharedHome: remainingShared }
                  : restPayload;
              if (Object.keys(nextPayload).length === 0) {
                pendingCredentialRetryByBox.delete(input.boxId);
              } else {
                nextPendingCredentialRetryVersion += 1;
                pendingCredentialRetryByBox.set(input.boxId, {
                  payload: nextPayload,
                  version: nextPendingCredentialRetryVersion,
                });
              }
            }
            const broadcastCount = yield* broadcastSecretsToRunningBoxes(
              { sharedHome: { [normRel]: null } },
              { excludeBoxId: input.boxId },
            );
            return { ok: true, merged: false, sha256: null, broadcastCount } as const;
          }
          return { ok: true, merged: false, sha256: currentSha, broadcastCount: 0 } as const;
        }

        if (typeof input.contentB64 !== "string") {
          return yield* new T4SessionBoxError({
            operation: "shared-home-sync",
            boxId: input.boxId,
            reason: "contentB64 is required unless deleted=true",
          });
        }
        const incomingBuf = Buffer.from(input.contentB64, "base64");
        let finalBuf: Buffer = incomingBuf;
        let merged = false;

        if (
          isMergeable &&
          currentBuf !== null &&
          currentSha !== null &&
          currentSha !== (input.baseSha256 ?? null)
        ) {
          const baseText = input.baseSha256
            ? (sharedHomeBaseCache.get(`${normRel}\0${input.baseSha256}`) ?? null)
            : null;
          const mergeOutcome = yield* Effect.promise(() =>
            mergeMarkdownThreeWay({
              currentText: currentBuf.toString("utf8"),
              baseText,
              incomingText: incomingBuf.toString("utf8"),
              boxId: input.boxId,
              nowIso: now,
            }),
          );
          finalBuf = Buffer.from(mergeOutcome.text, "utf8");
          merged = true;
        }

        const finalSha = sha256Hex(finalBuf);
        yield* Effect.tryPromise({
          try: () => writeFileAtomically(targetPath, finalBuf),
          catch: (cause) =>
            new T4SessionBoxError({
              operation: "shared-home-sync",
              boxId: input.boxId,
              reason: "failed writing shared-home file",
              cause,
            }),
        }).pipe(Effect.uninterruptible);
        if (isMergeable) {
          rememberSharedHomeBase(normRel, finalSha, finalBuf.toString("utf8"));
        }

        if (!merged) {
          const senderPending = pendingCredentialRetryByBox.get(input.boxId);
          if (senderPending?.payload.sharedHome?.[normRel] !== undefined) {
            const { [normRel]: _omitted, ...remainingShared } = senderPending.payload.sharedHome;
            const { sharedHome: _oldShared, ...restPayload } = senderPending.payload;
            const nextPayload: RemoteSecretsSyncRequest =
              Object.keys(remainingShared).length > 0
                ? { ...restPayload, sharedHome: remainingShared }
                : restPayload;
            if (Object.keys(nextPayload).length === 0) {
              pendingCredentialRetryByBox.delete(input.boxId);
            } else {
              nextPendingCredentialRetryVersion += 1;
              pendingCredentialRetryByBox.set(input.boxId, {
                payload: nextPayload,
                version: nextPendingCredentialRetryVersion,
              });
            }
          }
        }

        const broadcastCount = yield* broadcastSecretsToRunningBoxes(
          {
            sharedHome: {
              [normRel]: {
                contentB64: finalBuf.toString("base64"),
                sha256: finalSha,
              },
            },
          },
          // If merged, also send merged result back to the sender box!
          { excludeBoxId: merged ? null : input.boxId },
        );

        return { ok: true, merged, sha256: finalSha, broadcastCount } as const;
      }),
    );
  });

  const takeBoxFiles: T4SessionBoxManager["Service"]["takeBoxFiles"] = (route, body) =>
    copyForRequest({
      try: (signal) => boxFiles.take(route, body, signal),
      catch: failedAnswer,
    }).pipe(Effect.catch(Effect.succeed));

  const openBoxFilesPort: T4SessionBoxManager["Service"]["openBoxFilesPort"] = Effect.fn(
    "T4SessionBoxManager.openBoxFilesPort",
  )(function* (port) {
    yield* Effect.addFinalizer(() => Effect.promise(() => boxFiles.close()));
    return yield* Effect.promise(() => boxFiles.openPort(port));
  });

  const leasePreviewPorts: T4SessionBoxManager["Service"]["leasePreviewPorts"] = Effect.fn(
    "T4SessionBoxManager.leasePreviewPorts",
  )(function* (input) {
    return yield* previewPortLock.withPermit(
      Effect.gen(function* () {
        const cfg = getConfig();
        const range = cfg.devPortRange;
        if (range === null) {
          return yield* new T4SessionBoxError({
            operation: "preview-ports-lease",
            boxId: input.boxId,
            reason: "DEV_PORT_RANGE is not configured",
          });
        }
        const existing = yield* store.getPreviewPortByBoxId(input.boxId).pipe(
          Effect.mapError(
            (cause) =>
              new T4SessionBoxError({
                operation: "preview-ports-lease",
                boxId: input.boxId,
                reason: "store read failed",
                cause,
              }),
          ),
        );
        if (existing !== null) {
          const box = yield* getBoxById(input.boxId);
          const currentIp = box?.privateIp ?? null;
          if (currentIp !== null && existing.privateIp !== currentIp) {
            const now = yield* nowIso;
            yield* store.updatePreviewPortPrivateIp(input.boxId, currentIp, now).pipe(
              Effect.tapError((cause) =>
                Effect.logWarning("t4 preview-ports privateIp update failed", {
                  boxId: input.boxId,
                  cause,
                }),
              ),
              Effect.ignore,
            );
            if (cfg.previewProxyUrl !== null) {
              yield* Effect.tryPromise({
                try: () =>
                  previewProxyDriver.register({
                    previewProxyUrl: cfg.previewProxyUrl!,
                    boxId: input.boxId,
                    privateIp: currentIp,
                    ports: [existing.portLo, existing.portHi],
                  }),
                catch: (cause) =>
                  new T4SessionBoxError({
                    operation: "preview-proxy-register",
                    boxId: input.boxId,
                    reason: cause instanceof Error ? cause.message : String(cause),
                    cause,
                  }),
              }).pipe(
                Effect.tapError((cause) =>
                  Effect.logWarning("t4 preview-proxy register failed", {
                    boxId: input.boxId,
                    lo: existing.portLo,
                    hi: existing.portHi,
                    cause,
                  }),
                ),
                Effect.ignore,
              );
            }
          }
          return {
            ok: true,
            lo: existing.portLo,
            hi: existing.portHi,
            range: `${existing.portLo}-${existing.portHi}`,
          } as const;
        }

        const box = yield* getBoxById(input.boxId);
        const envDevPortRange = parseDevPortRange(env.DEV_PORT_RANGE);
        const shouldSyncLocalReservations = rangesOverlap(range, envDevPortRange);
        const explicitReservationFile = env.T4_PREVIEW_PORTS_RESERVATIONS_FILE?.trim() || null;
        const reservationFiles = shouldSyncLocalReservations
          ? discoverLocalPortReservationFiles(env)
          : [];

        const { chosenLo, chosenHi, privateIp } = yield* withReservationLocks(
          reservationFiles,
          Effect.gen(function* () {
            const allLeases = yield* store.listPreviewPorts().pipe(Effect.orElseSucceed(() => []));
            const taken = readLocalPortReservationsFromFiles(reservationFiles);
            for (const lease of allLeases) {
              for (let p = lease.portLo; p <= lease.portHi; p++) {
                taken.add(p);
              }
            }

            const isFreePair = (lo: number) =>
              lo >= range.lo && lo + 1 <= range.hi && !taken.has(lo) && !taken.has(lo + 1);

            let pickedLo: number | null = null;
            const preferred = input.preferredLo ?? box?.preferredPortLo ?? null;
            if (preferred !== null && isFreePair(preferred)) {
              pickedLo = preferred;
            } else {
              for (let lo = range.lo; lo + 1 <= range.hi; lo += 2) {
                if (isFreePair(lo)) {
                  pickedLo = lo;
                  break;
                }
              }
              if (pickedLo === null) {
                for (let lo = range.lo; lo + 1 <= range.hi; lo += 1) {
                  if (isFreePair(lo)) {
                    pickedLo = lo;
                    break;
                  }
                }
              }
            }

            if (pickedLo === null) {
              return yield* new T4SessionBoxError({
                operation: "preview-ports-lease",
                boxId: input.boxId,
                reason: `no free contiguous port pair in ${range.lo}-${range.hi}`,
              });
            }

            const pickedHi = pickedLo + 1;
            const now = yield* nowIso;
            const ip = box?.privateIp ?? "127.0.0.1";
            yield* store
              .insertPreviewPort({
                portLo: pickedLo,
                portHi: pickedHi,
                boxId: input.boxId,
                threadId: input.threadId,
                privateIp: ip,
                leasedAt: now,
              })
              .pipe(
                Effect.mapError(
                  (cause) =>
                    new T4SessionBoxError({
                      operation: "preview-ports-lease",
                      boxId: input.boxId,
                      reason: "failed inserting preview port lease",
                      cause,
                    }),
                ),
              );
            if (box !== null) {
              yield* store
                .updateBox(box.boxId, { preferredPortLo: pickedLo, updatedAt: now })
                .pipe(Effect.ignore);
            }
            if (reservationFiles.length > 0) {
              const lease = {
                boxId: input.boxId,
                threadId: input.threadId,
                lo: pickedLo,
                hi: pickedHi,
                leasedAt: now,
              };
              yield* Effect.promise(() =>
                writeLocalPortReservationToFiles(reservationFiles, explicitReservationFile, lease),
              ).pipe(Effect.uninterruptible);
            }
            return { chosenLo: pickedLo, chosenHi: pickedHi, privateIp: ip };
          }),
        );

        if (cfg.previewProxyUrl !== null) {
          yield* Effect.tryPromise({
            try: () =>
              previewProxyDriver.register({
                previewProxyUrl: cfg.previewProxyUrl!,
                boxId: input.boxId,
                privateIp,
                ports: [chosenLo, chosenHi],
              }),
            catch: (cause) =>
              new T4SessionBoxError({
                operation: "preview-proxy-register",
                boxId: input.boxId,
                reason: cause instanceof Error ? cause.message : String(cause),
                cause,
              }),
          }).pipe(
            Effect.tapError((cause) =>
              Effect.logWarning("t4 preview-proxy register failed", {
                boxId: input.boxId,
                lo: chosenLo,
                hi: chosenHi,
                cause,
              }),
            ),
            Effect.ignore,
          );
        }

        return {
          ok: true,
          lo: chosenLo,
          hi: chosenHi,
          range: `${chosenLo}-${chosenHi}`,
        } as const;
      }),
    );
  });

  const releasePreviewPorts: T4SessionBoxManager["Service"]["releasePreviewPorts"] = Effect.fn(
    "T4SessionBoxManager.releasePreviewPorts",
  )(function* (boxId) {
    return yield* previewPortLock.withPermit(
      Effect.gen(function* () {
        const released = yield* store.deletePreviewPortsByBoxId(boxId).pipe(
          Effect.mapError(
            (cause) =>
              new T4SessionBoxError({
                operation: "preview-ports-release",
                boxId,
                reason: "failed deleting preview port leases",
                cause,
              }),
          ),
        );
        const reservationFiles = discoverLocalPortReservationFiles(env).filter((file) =>
          NodeFS.existsSync(file),
        );
        if (reservationFiles.length > 0) {
          yield* withReservationLocks(
            reservationFiles,
            Effect.promise(() => removeLocalPortReservationFromFiles(reservationFiles, boxId)).pipe(
              Effect.uninterruptible,
            ),
          ).pipe(
            Effect.tapError((cause) =>
              Effect.logWarning("t4 preview-ports local reservation cleanup lock failed", {
                boxId,
                cause,
              }),
            ),
            Effect.ignore,
          );
        }
        const cfg = getConfig();
        if (released > 0 && cfg.previewProxyUrl !== null) {
          yield* Effect.tryPromise({
            try: () =>
              previewProxyDriver.unregister({
                previewProxyUrl: cfg.previewProxyUrl!,
                boxId,
              }),
            catch: (cause) =>
              new T4SessionBoxError({
                operation: "preview-proxy-unregister",
                boxId,
                reason: cause instanceof Error ? cause.message : String(cause),
                cause,
              }),
          }).pipe(
            Effect.tapError((cause) =>
              Effect.logWarning("t4 preview-proxy unregister failed", { boxId, cause }),
            ),
            Effect.ignore,
          );
        }
        return { ok: true, released } as const;
      }),
    );
  });

  const tryPreviewPorts = <A>(run: () => Promise<A>, boxId?: string) =>
    Effect.tryPromise({
      try: run,
      catch: (cause) =>
        new T4SessionBoxError({
          operation: "preview-ports-sync",
          ...(boxId !== undefined ? { boxId } : {}),
          reason: cause instanceof Error ? cause.message : String(cause),
          cause,
        }),
    });

  // Under the lease lock, so a pair released meanwhile is never pointed back at its old box.
  const putBackLostPreviewRoutes = (previewProxyUrl: string) =>
    previewPortLock.withPermit(
      Effect.gen(function* () {
        const routes = yield* tryPreviewPorts(() =>
          previewProxyDriver.listRoutes({ previewProxyUrl }),
        );
        const privateIpByBox = new Map<string, string>();
        for (const { boxId, privateIp } of yield* store.listByState(["running"])) {
          if (privateIp !== null) privateIpByBox.set(boxId, privateIp);
        }
        const lost = findLostPreviewRoutes(yield* store.listPreviewPorts(), privateIpByBox, routes);
        // One refused route does not keep the others away.
        const outcomes = yield* Effect.forEach(
          lost,
          (route) =>
            tryPreviewPorts(
              () => previewProxyDriver.register({ previewProxyUrl, ...route }),
              route.boxId,
            ).pipe(
              Effect.as(true),
              Effect.tapError((cause) =>
                Effect.logWarning("t4 session box did not get its preview routes back", {
                  boxId: route.boxId,
                  cause,
                }),
              ),
              Effect.orElseSucceed(() => false),
            ),
          { concurrency: PREVIEW_PORTS_CONCURRENCY },
        );
        const boxes = outcomes.filter(Boolean).length;
        if (boxes > 0) {
          yield* Effect.logInfo("t4 session boxes got their lost preview routes back", { boxes });
        }
      }),
    );

  /** False when the box is busy waking or stopping, or its own recovery has to come first. */
  const tellPreviewPorts = (boxId: string) => {
    const tell = Effect.gen(function* () {
      const box = yield* getBoxById(boxId);
      const target = box === null ? null : targetForRunningBox(box);
      if (box === null || target === null) return false;
      const health = yield* tryPreviewPorts(() => askHealth(target), boxId);
      // A box that lost its memory needs its whole bootstrap; this part would hide that.
      if (isHealthUnbootstrapped(health, verifiedBootstrapByBox.get(boxId), box.instanceId)) {
        return false;
      }
      // A box that did not answer keeps its pair, so the next try names the same ports.
      const { range } = yield* leasePreviewPorts({ boxId, threadId: box.threadId });
      yield* tryPreviewPorts(
        () => agentBootstrap(target, { devPortRange: range }, PREVIEW_PORTS_TELL_TIMEOUT_MS),
        boxId,
      );
      previewPortsToldByBox.set(boxId, range);
      return true;
    });
    return withBoxLockIfFree(boxId, tell).pipe(Effect.map(Option.getOrElse(() => false)));
  };

  const syncPreviewPorts: T4SessionBoxManager["Service"]["syncPreviewPorts"] = Effect.fn(
    "T4SessionBoxManager.syncPreviewPorts",
  )(function* () {
    const cfg = getConfig();
    const capacity = previewPortCapacity(cfg);
    if (!cfg.enabled || capacity === null || cfg.previewProxyUrl === null) return 0;
    yield* putBackLostPreviewRoutes(cfg.previewProxyUrl).pipe(
      Effect.tapError((cause) =>
        Effect.logWarning("t4 session box preview routes could not be checked", { cause }),
      ),
      Effect.ignore,
    );

    const running = yield* store
      .listByState(["running"])
      .pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<T4SessionBoxRow>));
    const leases = yield* store
      .listPreviewPorts()
      .pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<T4PreviewPortRow>));
    const runningIds = new Set(running.map(({ boxId }) => boxId));
    for (const boxId of previewPortsToldByBox.keys()) {
      if (!runningIds.has(boxId)) previewPortsToldByBox.delete(boxId);
    }
    const leasedByBox = new Map(
      leases.map(({ boxId, portLo, portHi }) => [boxId, `${portLo}-${portHi}`]),
    );
    const withoutPorts = running.filter(({ boxId }) => !leasedByBox.has(boxId));
    const free = Math.max(0, capacity.pairs - leases.length);

    const tooFew = cfg.maxRunning > capacity.pairs || withoutPorts.length > free;
    const shortage = tooFew ? `${cfg.maxRunning}:${capacity.range}` : null;
    if (shortage !== null && shortage !== lastPreviewPortShortage) {
      yield* Effect.logWarning(
        "t4 session boxes can outnumber their preview ports; widen T4_SESSION_PREVIEW_PORT_RANGE",
        { maxRunning: cfg.maxRunning, ...capacity, runningWithoutPorts: withoutPorts.length },
      );
    }
    lastPreviewPortShortage = shortage;

    const untold = running.filter(({ boxId }) => {
      const leased = leasedByBox.get(boxId);
      return leased !== undefined && previewPortsToldByBox.get(boxId) !== leased;
    });
    const outcomes = yield* Effect.forEach(
      [...untold, ...withoutPorts.slice(0, free)],
      ({ boxId }) =>
        tellPreviewPorts(boxId).pipe(
          Effect.tapError((cause) =>
            Effect.logWarning("t4 session box did not get its preview ports; trying again", {
              boxId,
              cause,
            }),
          ),
          Effect.orElseSucceed(() => false),
        ),
      { concurrency: PREVIEW_PORTS_CONCURRENCY },
    );
    const told = outcomes.filter(Boolean).length;
    if (told > 0) {
      yield* Effect.logInfo("t4 session boxes were told their preview ports", {
        told,
        hadNone: Math.min(withoutPorts.length, free),
      });
    }
    return told;
  });

  const isAnyBoxThreadActive = Effect.fn("T4SessionBoxManager.isAnyBoxThreadActive")(function* (
    currentBox: T4SessionBoxRow,
    checkerOverride?: ((threadId: string) => Effect.Effect<boolean>) | null,
  ) {
    const checkThreadActive = checkerOverride ?? defaultThreadActivityChecker;
    if (checkThreadActive === null) return false;
    const mainActive = yield* checkThreadActive(currentBox.threadId).pipe(
      Effect.orElseSucceed(() => true),
    );
    if (mainActive) return true;
    for (const childId of getAttachedThreadsForBox(currentBox)) {
      if (yield* checkThreadActive(childId).pipe(Effect.orElseSucceed(() => true))) {
        return true;
      }
    }
    return false;
  });

  const markWorkingBoxes: T4SessionBoxManager["Service"]["markWorkingBoxes"] = Effect.fn(
    "T4SessionBoxManager.markWorkingBoxes",
  )(function* (isThreadActive) {
    for (const box of yield* listBoxes()) {
      if (box.state !== "running") continue;
      if (yield* isAnyBoxThreadActive(box, isThreadActive)) yield* touchActivity(box.boxId);
    }
  });

  const exportAndVerifySnapshot = Effect.fn("T4SessionBoxManager.exportAndVerifySnapshot")(
    function* (
      box: T4SessionBoxRow,
      target: SessionBoxTarget,
      opts?: {
        readonly timeoutMs?: number;
        readonly isThreadActive?: (threadId: string) => Effect.Effect<boolean>;
        readonly markStaleIfActive?: boolean;
      },
    ) {
      const cfg = getConfig();
      const markStaleIfActive = opts?.markStaleIfActive !== false;
      const freshBox = (yield* getBoxById(box.boxId)) ?? box;
      const persistedMeta = parseSessionMetadataJson(freshBox.sessionMetadataJson);
      const cachedMeta = sessionMetadataByThread.get(freshBox.threadId);
      const effectiveMeta = cachedMeta ?? persistedMeta;
      const provider = normalizeSnapshotProvider(effectiveMeta.provider ?? null);
      const nativeSessionId = effectiveMeta.nativeSessionId ?? null;
      const rawClaudeSlug = effectiveMeta.claudeProjectSlug ?? null;
      const claudeProjectSlug =
        rawClaudeSlug && rawClaudeSlug.trim().length > 0
          ? rawClaudeSlug.trim()
          : freshBox.worktreePath.replace(/[^A-Za-z0-9]/g, "-");
      const antigravityProfileDir = effectiveMeta.antigravityProfileDir ?? null;
      const helpers = yield* helperConversations(freshBox);
      const preExportRefGen = activeRefGenerations.get(box.boxId) ?? 0;
      const activeBefore = markStaleIfActive
        ? yield* isAnyBoxThreadActive(freshBox, opts?.isThreadActive)
        : false;
      const result = yield* Effect.tryPromise({
        try: () =>
          agentSnapshotExport(
            target,
            {
              worktreePath: freshBox.worktreePath,
              threadId: freshBox.threadId,
              provider,
              nativeSessionId,
              claudeProjectSlug,
              antigravityProfileDir,
              ...(helpers.length > 0 ? { helperConversations: helpers } : {}),
              maxBytes: cfg.maxSnapshotBytes,
            },
            opts?.timeoutMs,
          ),
        catch: (cause) =>
          new T4SessionBoxError({
            operation: "snapshot-export",
            boxId: box.boxId,
            reason: cause instanceof Error ? cause.message : String(cause),
            cause,
          }),
      });

      if (!result.ok) {
        const now = yield* nowIso;
        const offenders = result.offenders
          .slice(0, 5)
          .map((o) => `${o.path} (${Math.round(o.sizeBytes / (1024 * 1024))}MB)`)
          .join(", ");
        const errorMsg = `snapshot_too_large: ${result.totalBytes} > ${result.maxBytes}${offenders ? ` (${offenders})` : ""}`;
        yield* store.updateBox(box.boxId, { error: errorMsg, updatedAt: now }).pipe(Effect.ignore);
        return { ok: false, tooLarge: true, reason: errorMsg } as const;
      }

      const archiveBytes = Buffer.from(result.archiveB64, "base64");
      const computedSha = sha256Hex(archiveBytes);
      if (computedSha !== result.sha256) {
        return yield* new T4SessionBoxError({
          operation: "snapshot-export",
          boxId: box.boxId,
          reason: `snapshot checksum mismatch (expected ${result.sha256}, got ${computedSha})`,
        });
      }

      const snapshotPath = NodePath.join(cfg.snapshotDir, `${box.boxId}.tar.zst`);
      yield* Effect.tryPromise({
        try: () =>
          inFileTurn(snapshotPath, async () => {
            await writeFileAtomically(snapshotPath, archiveBytes, 0o600);
            const verifiedSha = sha256Hex(await NodeFS.promises.readFile(snapshotPath));
            if (verifiedSha !== result.sha256) {
              throw new Error(
                `disk readback sha256 mismatch (${verifiedSha} !== ${result.sha256})`,
              );
            }
          }),
        catch: (cause) =>
          new T4SessionBoxError({
            operation: "snapshot-export",
            boxId: box.boxId,
            reason: cause instanceof Error ? cause.message : "failed saving snapshot",
            cause,
          }),
      }).pipe(Effect.uninterruptible);

      const latestAfterExport = (yield* getBoxById(box.boxId)) ?? freshBox;
      const activeAfter = markStaleIfActive
        ? yield* isAnyBoxThreadActive(latestAfterExport, opts?.isThreadActive)
        : false;
      const spawnedDuringExport =
        markStaleIfActive && (activeRefGenerations.get(box.boxId) ?? 0) !== preExportRefGen;
      const activeDuringExport = activeBefore || activeAfter || spawnedDuringExport;

      const completedMs = yield* Clock.currentTimeMillis;
      const completedAt = DateTime.formatIso(DateTime.makeUnsafe(completedMs));
      const existingActiveMs = Date.parse(latestAfterExport.lastActiveAt);
      const staleActiveMs =
        Number.isFinite(existingActiveMs) && existingActiveMs > completedMs
          ? existingActiveMs
          : completedMs;
      // If a thread was active or a new process spawned during export, mark the snapshot stale so
      // hibernation and unforced termination keep the EBS volume rather than dropping concurrent writes.
      const snapshotCreatedAt = activeDuringExport
        ? DateTime.formatIso(DateTime.makeUnsafe(staleActiveMs - 1))
        : completedAt;
      yield* store
        .updateBox(box.boxId, {
          snapshotPath,
          snapshotSha256: result.sha256,
          snapshotCreatedAt,
          ...(activeDuringExport
            ? { lastActiveAt: DateTime.formatIso(DateTime.makeUnsafe(staleActiveMs)) }
            : {}),
          error: null,
          updatedAt: completedAt,
        })
        .pipe(Effect.ignore);
      return { ok: true, snapshotPath, sha256: result.sha256 } as const;
    },
  );

  const FAIL_CLOSED_HIBERNATION_ERROR_PREFIXES = [
    "snapshot_too_large",
    "spot_reclaim_snapshot_failed",
    "spot_reclaim_artifacts_unsynced",
    "snapshot_export_failed",
  ] as const;

  const failClosedHibernationErrorReason = (error: string | null | undefined): string | null => {
    if (!error) return null;
    for (const prefix of FAIL_CLOSED_HIBERNATION_ERROR_PREFIXES) {
      if (error.startsWith(prefix)) return prefix;
    }
    return null;
  };

  /**
   * Whether a snapshot refused for the worktree's size would pass that limit now (AI-835). The error
   * holds the size and the limit of that try. A refusal for the packed size names a size within its
   * limit, and another try cannot change that.
   */
  const fitsSnapshotLimitNow = (error: string | null): boolean => {
    const refusal = /^snapshot_too_large: (\d+) > (\d+)/.exec(error ?? "");
    if (refusal === null) return false;
    const totalBytes = Number(refusal[1]);
    return totalBytes > Number(refusal[2]) && totalBytes <= getConfig().maxSnapshotBytes;
  };

  type SnapshotSafety = { readonly safe: true } | { readonly safe: false; readonly reason: string };

  /** What a box's row alone says about its snapshot. */
  const snapshotRowSafety = (box: T4SessionBoxRow): SnapshotSafety => {
    const failClosedReason = failClosedHibernationErrorReason(box.error);
    if (failClosedReason !== null) {
      return { safe: false, reason: failClosedReason };
    }
    if (!box.snapshotPath || !box.snapshotSha256 || !box.snapshotCreatedAt) {
      return { safe: false, reason: "missing_snapshot" };
    }
    const snapMs = Date.parse(box.snapshotCreatedAt);
    const activeMs = Date.parse(box.lastActiveAt);
    if (!Number.isFinite(snapMs) || !Number.isFinite(activeMs) || snapMs < activeMs) {
      return { safe: false, reason: "stale_snapshot" };
    }
    return { safe: true };
  };

  /**
   * Verifies all fail-closed invariants required before EBS deletion (State 2 -> State 3). Reading
   * the file takes time: a caller that deletes the disk asks `verifySnapshotBeforeDiskDelete`.
   */
  const verifySnapshotSafeForHibernation = Effect.fn(
    "T4SessionBoxManager.verifySnapshotSafeForHibernation",
  )(function* (box: T4SessionBoxRow): Effect.fn.Return<SnapshotSafety> {
    const rowSafety = snapshotRowSafety(box);
    if (!rowSafety.safe) return rowSafety;
    const snapshotPath = box.snapshotPath!;
    const unsafe = (reason: string) => ({ safe: false as const, reason });
    return yield* Effect.promise(() =>
      NodeFS.promises.readFile(snapshotPath).then(
        (bytes) =>
          sha256Hex(bytes) === box.snapshotSha256
            ? { safe: true as const }
            : unsafe("snapshot_sha256_mismatch"),
        () =>
          NodeFS.promises.access(snapshotPath).then(
            () => unsafe("snapshot_unreadable"),
            () => unsafe("snapshot_file_missing"),
          ),
      ),
    );
  });

  /** The same, and the box was not used while its snapshot was read. */
  const verifySnapshotBeforeDiskDelete = Effect.fnUntraced(function* (box: T4SessionBoxRow) {
    const safety = yield* verifySnapshotSafeForHibernation(box);
    return safety.safe ? snapshotRowSafety((yield* getBoxById(box.boxId)) ?? box) : safety;
  });

  const markPersistentSpotForOnDemandMigration = Effect.fn(
    "T4SessionBoxManager.markPersistentSpotForOnDemandMigration",
  )(function* (
    box: T4SessionBoxRow,
    described: AwsDescribeResult | null | undefined,
    reason: string,
  ) {
    if (!isAwsSpotInstance(described)) return box;
    const currentMeta = parseSessionMetadataJson(box.sessionMetadataJson);
    if (box.pricingMode === "on-demand" && currentMeta.needsOnDemandMigration === true) {
      return box;
    }
    const now = yield* nowIso;
    const updatedBox = yield* withBoxMetaLock(
      box.boxId,
      Effect.gen(function* () {
        const latest = (yield* getBoxById(box.boxId)) ?? box;
        const latestMeta = parseSessionMetadataJson(latest.sessionMetadataJson);
        if (latest.pricingMode === "on-demand" && latestMeta.needsOnDemandMigration === true) {
          return latest;
        }
        return (
          (yield* store
            .updateBox(box.boxId, {
              pricingMode: "on-demand",
              sessionMetadataJson: mergeNeedsOnDemandMigration(
                latest.sessionMetadataJson,
                latest.threadId,
                true,
              ),
              updatedAt: now,
            })
            .pipe(Effect.orElseSucceed(() => null))) ?? latest
        );
      }),
    );
    yield* Effect.logWarning(
      "t4 session box detected persistent spot instance; flagging for on-demand migration",
      {
        boxId: box.boxId,
        instanceId: box.instanceId,
        reason,
        lifecycle: described?.lifecycle ?? null,
        spotRequestId: described?.spotRequestId ?? null,
        spotInterrupted: described?.spotInterrupted ?? false,
      },
    );
    return updatedBox;
  });

  const earlierBoxIdsOf = (box: T4SessionBoxRow) =>
    store.listByThreadId(box.threadId).pipe(
      Effect.map((rows) => rows.map(({ boxId }) => boxId).filter((boxId) => boxId !== box.boxId)),
      Effect.orElseSucceed(() => [] as ReadonlyArray<string>),
    );

  /** Saves which files the box has, for its next disk. Returns whether that worked. */
  const saveHomeFileList = Effect.fn("T4SessionBoxManager.saveHomeFileList")(function* (
    box: T4SessionBoxRow,
    sentBytes: number,
    pulled: ReadonlyArray<PulledFolder>,
  ) {
    const comparedOf = (name: PulledFolder["folder"]) => {
      const compared = pulled.find(({ folder }) => folder === name)?.compared ?? null;
      return compared === null
        ? null
        : { held: packFiles(compared.held), notHeld: [...compared.notHeld] };
    };
    const folders = { private: comparedOf("private"), artifacts: comparedOf("artifacts") };
    if (folders.private === null && folders.artifacts === null) return false;
    const earlierBoxIds = yield* earlierBoxIdsOf(box);
    const { boxId, instanceId } = box;
    return yield* Effect.tryPromise({
      try: () => boxFiles.saveList({ boxId, instanceId, earlierBoxIds, sentBytes, folders }),
      catch: (cause) =>
        new T4SessionBoxError({
          operation: "save-file-list",
          boxId,
          reason: cause instanceof Error ? cause.message : String(cause),
          cause,
        }),
    }).pipe(
      Effect.timeout(HOME_FILE_LIST_MAX_MS),
      Effect.as(true),
      Effect.tapError((cause) =>
        Effect.logWarning("t4 session box file list is not saved; its disk stays", {
          boxId,
          cause,
        }),
      ),
      Effect.orElseSucceed(() => false),
    );
  });

  /**
   * Copies what mserv lacks of a box's ~/private and ~/artifacts, and saves the list of its files.
   * `ok` with `isListed` is what lets its disk go.
   */
  const pullHomeFoldersFromBox = Effect.fn("T4SessionBoxManager.pullHomeFoldersFromBox")(function* (
    box: T4SessionBoxRow,
    target: SessionBoxTarget,
    opts?: { readonly maxMs?: number; readonly shouldYield?: (() => boolean) | undefined },
  ) {
    const startedAt = performance.now();
    const sentBytes = yield* Effect.promise(() => sentBytesOf(listDir, box.boxId));
    const result = yield* Effect.promise((signal) =>
      pullHomeFolders({
        target,
        homeDir,
        noProgressMs: homePullTimeoutMs,
        maxMs: opts?.maxMs ?? HOME_PULL_MAX_MS,
        shouldYield: opts?.shouldYield,
        signal,
      }),
    );
    for (const folder of result.folders) {
      if (folder.pulled > 0 || folder.failure !== null) {
        yield* Effect.logInfo(`t4 session box copied ~/${folder.folder} files to mserv`, {
          boxId: box.boxId,
          files: folder.pulled,
          inArchives: folder.inArchives,
          oneByOne: folder.oneByOne.names,
          tookMs: folder.tookMs,
          complete: folder.failure === null,
          durationMs: Math.round(performance.now() - startedAt),
        });
      }
      if (folder.folder !== "artifacts") continue;
      const noted = {
        failed: folder.failed,
        mservKept: folder.mservKept,
        replaced: folder.replaced,
        movedAside: folder.movedAside,
      };
      if (Object.values(noted).some(({ count }) => count > 0)) {
        yield* Effect.logWarning("t4 session box ~/artifacts files that differ from mserv's", {
          boxId: box.boxId,
          ...noted,
        });
      }
      if (folder.leftOut.count > 0) {
        yield* Effect.logInfo("t4 session box ~/artifacts names that are never copied", {
          boxId: box.boxId,
          ...folder.leftOut,
        });
      }
    }
    const isListed = yield* saveHomeFileList(box, sentBytes, result.folders);
    return { ...result, isListed };
  });

  const isHomePullBackedOff = (boxId: string, nowMs: number): boolean =>
    nowMs < (homePullRetry.get(boxId)?.notBeforeMs ?? 0);

  /** Each failed try started and stopped a machine, so wait longer before the next one. */
  const backOffStoppedBox = Effect.fnUntraced(function* (boxId: string) {
    const failures = (homePullRetry.get(boxId)?.failures ?? 0) + 1;
    const waitMs = Math.min(homePullBackoffMs * 2 ** (failures - 1), MAX_HOME_PULL_BACKOFF_MS);
    homePullRetry.set(boxId, {
      failures,
      notBeforeMs: (yield* Clock.currentTimeMillis) + waitMs,
    });
  });

  const wakeStoppedBoxAndPullHomeFolders = Effect.fn(
    "T4SessionBoxManager.wakeStoppedBoxAndPullHomeFolders",
  )(function* (box: T4SessionBoxRow) {
    const boxInstanceId = box.instanceId;
    if (boxInstanceId === null) {
      return { ok: true as const, started: false, instanceId: null as string | null };
    }
    if (isHomePullBackedOff(box.boxId, yield* Clock.currentTimeMillis)) {
      return { ok: false as const, started: false, reason: "private_pull_failed" as const };
    }
    const recordFailure = Effect.gen(function* () {
      yield* backOffStoppedBox(box.boxId);
      if (box.error === null) {
        yield* store
          .updateBox(box.boxId, { error: "private_pull_failed", updatedAt: yield* nowIso })
          .pipe(Effect.ignore);
      }
      return { ok: false as const, started: false, reason: "private_pull_failed" as const };
    });
    const stopBestEffort = (instanceId: string) =>
      Effect.tryPromise({
        try: () => awsDriver.stop({ boxId: box.boxId, instanceId }),
        catch: (cause) =>
          new T4SessionBoxError({
            operation: "private-pull-stop",
            boxId: box.boxId,
            reason: cause instanceof Error ? cause.message : String(cause),
            cause,
          }),
      }).pipe(
        Effect.tapError((cause) =>
          Effect.logWarning(
            "t4 session box best-effort stop after failed home folder copy failed",
            {
              boxId: box.boxId,
              instanceId,
              cause,
            },
          ),
        ),
        Effect.ignore,
      );
    homePullingBoxes.add(box.boxId);
    return yield* Effect.gen(function* () {
      const startInfo = yield* Effect.tryPromise({
        try: () => awsDriver.start({ boxId: box.boxId, instanceId: boxInstanceId }),
        catch: (cause) =>
          new T4SessionBoxError({
            operation: "private-pull-start",
            boxId: box.boxId,
            reason: cause instanceof Error ? cause.message : String(cause),
            cause,
          }),
      }).pipe(
        Effect.tapError((cause) =>
          Effect.logWarning("t4 session box failed to start stopped box to copy its home folders", {
            boxId: box.boxId,
            instanceId: boxInstanceId,
            cause,
          }),
        ),
        Effect.orElseSucceed(() => null),
      );
      if (startInfo === null) {
        // devbox start may have invoked AWS start-instances before exiting on timeout; stop best-effort.
        yield* stopBestEffort(boxInstanceId);
        return yield* recordFailure;
      }
      const startedId = startInfo.instanceId || boxInstanceId;

      const tempBox: T4SessionBoxRow = {
        ...box,
        instanceId: startedId,
        privateIp: startInfo.privateIp ?? box.privateIp,
        directEndpoint: startInfo.directEndpoint ?? box.directEndpoint,
      };
      const tempTarget = buildTarget(tempBox);
      if (tempTarget === null) {
        yield* Effect.logWarning(
          "t4 session box started stopped box to copy its home folders without endpoint or privateIp",
          { boxId: box.boxId, instanceId: startedId },
        );
        yield* stopBestEffort(startedId);
        return yield* recordFailure;
      }

      const healthy = yield* Effect.tryPromise({
        try: () => waitForAgentHealthy(tempTarget, healthTimeoutMs),
        catch: (cause) =>
          new T4SessionBoxError({
            operation: "private-pull-health",
            boxId: box.boxId,
            reason: cause instanceof Error ? cause.message : String(cause),
            cause,
          }),
      }).pipe(
        Effect.as(true),
        Effect.tapError((cause) =>
          Effect.logWarning(
            "t4 session box /health wait failed before copying a stopped box's home folders",
            {
              boxId: box.boxId,
              instanceId: startedId,
              cause,
            },
          ),
        ),
        Effect.orElseSucceed(() => false),
      );
      if (!healthy) {
        yield* stopBestEffort(startedId);
        return yield* recordFailure;
      }

      // Never call /bootstrap here: /fs/* works before bootstrap and avoids clobbering disk edits.
      const pullRes = yield* pullHomeFoldersFromBox(tempBox, tempTarget, {
        shouldYield: () => (wakingBoxCounts.get(box.boxId) ?? 0) > 0,
      });
      if (!pullRes.ok && pullRes.yielded) {
        // A thread is waiting for this box: hand it over running instead of stopping it first.
        yield* Effect.logInfo("t4 session box home folder copy gave way to a waking thread", {
          boxId: box.boxId,
          files: pullRes.folders.reduce((total, folder) => total + folder.pulled, 0),
        });
        return { ok: false as const, started: false, reason: "private_pull_failed" as const };
      }
      if (!pullRes.ok || !pullRes.isListed) {
        yield* Effect.logWarning("t4 session box stopped-box home folder copy failed", {
          boxId: box.boxId,
          instanceId: startedId,
          reason: pullRes.ok ? "file list not saved" : pullRes.reason,
        });
        yield* stopBestEffort(startedId);
        return yield* recordFailure;
      }

      homePullRetry.delete(box.boxId);
      const verifiedAt = yield* nowIso;
      yield* withBoxMetaLock(
        box.boxId,
        Effect.gen(function* () {
          const latest = (yield* getBoxById(box.boxId)) ?? box;
          yield* store
            .updateBox(box.boxId, {
              sessionMetadataJson: mergeHomeFoldersCopied(
                latest.sessionMetadataJson,
                latest.threadId,
                { copied: true, listed: true },
              ),
              ...(latest.error === "private_pull_failed" ? { error: null } : {}),
              updatedAt: verifiedAt,
            })
            .pipe(Effect.ignore);
        }),
      );
      return {
        ok: true as const,
        started: true,
        instanceId: startedId,
      };
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          homePullingBoxes.delete(box.boxId);
        }),
      ),
    );
  });

  /**
   * AI-839: asks an idle box for work T3 did not start itself. Not through `runCommand`: that counts
   * as activity, which would refuse this stop and begin a new idle window.
   */
  const askBoxWork = Effect.fn("T4SessionBoxManager.askBoxWork")(function* (
    box: T4SessionBoxRow,
    target: SessionBoxTarget,
  ) {
    const reason = yield* Effect.tryPromise({
      try: () =>
        runRemoteCommand(target, {
          command: "sh",
          args: ["-c", BOX_WORK_COMMAND],
          cwd: "/",
          cgroup: "work",
          timeoutMs: BOX_WORK_TIMEOUT_MS,
        }),
      catch: (cause) =>
        new T4SessionBoxError({
          operation: "ask-work",
          boxId: box.boxId,
          reason: cause instanceof Error ? cause.message : String(cause),
          cause,
        }),
    }).pipe(
      Effect.map((run) =>
        run.code === 0 ? sessionBoxWorkReason(run.stdout) : ("work_unknown" as const),
      ),
      // A box refuses every command between a reboot and its next use, and the reboot ended its jobs.
      Effect.catch((err) =>
        Effect.succeed(isBoxNotBootstrappedError(err) ? null : ("work_unknown" as const)),
      ),
    );
    if (reason === null) return null;
    const nowMs = yield* Clock.currentTimeMillis;
    const loggedAtMs = keptBoxLoggedAtMs.get(box.boxId);
    if (loggedAtMs === undefined || nowMs - loggedAtMs >= BOX_KEPT_LOG_INTERVAL_MS) {
      keptBoxLoggedAtMs.set(box.boxId, nowMs);
      yield* Effect.logInfo("t4 session box kept on while its thread is idle", {
        boxId: box.boxId,
        threadId: box.threadId,
        reason,
      });
    }
    return reason;
  });

  const stopBoxUnlocked = Effect.fn("T4SessionBoxManager.stopBoxUnlocked")(function* (
    box: T4SessionBoxRow,
    opts?: {
      readonly force?: boolean;
      readonly closeIdlePtys?: boolean;
      readonly idleBeforeMs?: number;
      readonly isThreadActive?: (threadId: string) => Effect.Effect<boolean>;
    },
  ) {
    if (box.state === "stopped" || box.state === "hibernated" || box.state === "terminated") {
      return { ok: true } as const;
    }

    stoppingBoxes.add(box.boxId);
    const preExportLastActiveAt = box.lastActiveAt;
    const preExportRefGen = activeRefGenerations.get(box.boxId) ?? 0;

    return yield* Effect.gen(function* () {
      if (!opts?.force) {
        if (opts?.idleBeforeMs !== undefined) {
          const freshLastMs = Date.parse(box.lastActiveAt);
          const lastPtyTouch = lastPtyActivityTouchMs.get(box.boxId);
          if (
            !Number.isFinite(freshLastMs) ||
            freshLastMs > opts.idleBeforeMs ||
            (lastPtyTouch !== undefined && lastPtyTouch > opts.idleBeforeMs)
          ) {
            return { ok: false, reason: "recent_activity" } as const;
          }
        }
        // Until it is set up again it gives no copy of its work. If that fails, it stops without one.
        const restartedAt = parseSessionMetadataJson(box.sessionMetadataJson).agentRestartedAt;
        if (
          restartedAt !== undefined &&
          boxesToCheck.has(box.boxId) &&
          (yield* Clock.currentTimeMillis) - Date.parse(restartedAt) < SILENT_RESTART_MS
        ) {
          return { ok: false, reason: "machine_restarted" } as const;
        }
        const refs = activeRefCounts.get(box.boxId) ?? 0;
        if (refs > 0) {
          return { ok: false, reason: `active_refs:${refs}` } as const;
        }
        if (yield* isAnyBoxThreadActive(box, opts?.isThreadActive)) {
          return { ok: false, reason: "thread_active" } as const;
        }
      }

      const preStopTrackedPtys = [...(activePtysByBox.get(box.boxId) ?? [])];
      const trackedPtyCount = preStopTrackedPtys.length;
      if (!opts?.force && !opts?.closeIdlePtys && trackedPtyCount > 0) {
        return { ok: false, reason: `active_ptys:${trackedPtyCount}` } as const;
      }

      const target = buildTarget(box);
      let checkedOnStop = { copied: false, listed: false };
      let homePullFailed = false;
      let sentFiles = false;
      if (target !== null) {
        if (!opts?.force) {
          const health = yield* Effect.tryPromise({
            try: () => askHealth(target, 5_000),
            catch: (cause) =>
              new T4SessionBoxError({
                operation: "health",
                boxId: box.boxId,
                reason: cause instanceof Error ? cause.message : String(cause),
                cause,
              }),
          }).pipe(Effect.orElseSucceed(() => null));
          const allowedTrackedPtys = opts?.closeIdlePtys ? trackedPtyCount : 0;
          if (health !== null && health.activeProcs > allowedTrackedPtys) {
            return { ok: false, reason: `active_procs:${health.activeProcs}` } as const;
          }
          const work = health !== null ? yield* askBoxWork(box, target) : null;
          if (work !== null) return { ok: false, reason: work } as const;
          if (
            (activeRefCounts.get(box.boxId) ?? 0) > 0 ||
            (activityWakingBoxCounts.get(box.boxId) ?? 0) > 0 ||
            (activeRefGenerations.get(box.boxId) ?? 0) !== preExportRefGen
          ) {
            return { ok: false, reason: "activity_during_export" } as const;
          }
        }

        if ((opts?.force || opts?.closeIdlePtys) && trackedPtyCount > 0) {
          yield* closeTrackedPtysForBox(
            opts?.force ? [...(activePtysByBox.get(box.boxId) ?? [])] : preStopTrackedPtys,
          );
          if (!opts?.force) {
            const afterPtyCloseHealth = yield* Effect.tryPromise({
              try: () => askHealth(target, 5_000),
              catch: (cause) =>
                new T4SessionBoxError({
                  operation: "health",
                  boxId: box.boxId,
                  reason: cause instanceof Error ? cause.message : String(cause),
                  cause,
                }),
            }).pipe(Effect.orElseSucceed(() => null));
            if (afterPtyCloseHealth !== null && afterPtyCloseHealth.activeProcs > 0) {
              return {
                ok: false,
                reason: `active_procs:${afterPtyCloseHealth.activeProcs}`,
              } as const;
            }
          }
        }

        // Export fail-closed snapshot BEFORE stopping EC2.
        const exported = yield* exportAndVerifySnapshot(
          box,
          target,
          opts?.isThreadActive !== undefined ? { isThreadActive: opts.isThreadActive } : undefined,
        ).pipe(
          Effect.tapError((cause) =>
            Effect.logWarning("t4 session box pre-stop snapshot failed", {
              boxId: box.boxId,
              cause,
            }),
          ),
          Effect.orElseSucceed(() => ({
            ok: false as const,
            tooLarge: false,
            reason: "export_failed",
          })),
        );

        // The box's own word is not enough (it skips large files): compare its files with mserv's.
        const pullRes = yield* pullHomeFoldersFromBox(box, target, {
          shouldYield: opts?.force
            ? undefined
            : () => (activityWakingBoxCounts.get(box.boxId) ?? 0) > 0,
        });
        checkedOnStop = { copied: pullRes.ok, listed: pullRes.ok && pullRes.isListed };
        sentFiles = exported.ok || exported.tooLarge || pullRes.ok;
        if (!pullRes.ok) {
          homePullFailed = true;
          yield* Effect.logWarning("t4 session box pre-stop home folder copy failed", {
            boxId: box.boxId,
            reason: pullRes.reason,
          });
        }
      } else if ((opts?.force || opts?.closeIdlePtys) && trackedPtyCount > 0) {
        yield* closeTrackedPtysForBox(
          opts?.force ? [...(activePtysByBox.get(box.boxId) ?? [])] : preStopTrackedPtys,
        );
      }

      // Post-export re-check (B2): abort cleanly if a turn or activity arrived during snapshot export.
      if (!opts?.force) {
        if (
          (activeRefCounts.get(box.boxId) ?? 0) > 0 ||
          (activePtysByBox.get(box.boxId)?.size ?? 0) > 0 ||
          (activityWakingBoxCounts.get(box.boxId) ?? 0) > 0 ||
          (activeRefGenerations.get(box.boxId) ?? 0) !== preExportRefGen
        ) {
          return { ok: false, reason: "activity_during_export" } as const;
        }
        const fresh = (yield* getBoxById(box.boxId)) ?? box;
        if (isTimestampNewer(fresh.lastActiveAt, preExportLastActiveAt)) {
          return { ok: false, reason: "activity_during_export" } as const;
        }
        if (yield* isAnyBoxThreadActive(fresh, opts?.isThreadActive)) {
          return { ok: false, reason: "activity_during_export" } as const;
        }
        if (target !== null) {
          const postHealth = yield* Effect.tryPromise({
            try: () => askHealth(target, 5_000),
            catch: (cause) =>
              new T4SessionBoxError({
                operation: "health",
                boxId: box.boxId,
                reason: cause instanceof Error ? cause.message : String(cause),
                cause,
              }),
          }).pipe(Effect.orElseSucceed(() => null));
          if (postHealth !== null && postHealth.activeProcs > 0) {
            return { ok: false, reason: "activity_during_export" } as const;
          }
          // A busy T3 can miss the health answer of a box that is there.
          const work = postHealth !== null || sentFiles ? yield* askBoxWork(box, target) : null;
          if (work !== null) return { ok: false, reason: work } as const;
        }
      }

      yield* releasePreviewPorts(box.boxId).pipe(Effect.ignore);
      verifiedBootstrapByBox.delete(box.boxId);
      consecutiveSecretSyncFailures.delete(box.boxId);
      pendingCredentialRetryByBox.delete(box.boxId);
      keptBoxLoggedAtMs.delete(box.boxId);

      const latestAfterExport = (yield* getBoxById(box.boxId)) ?? box;
      let needsOnDemandMigration =
        parseSessionMetadataJson(latestAfterExport.sessionMetadataJson).needsOnDemandMigration ===
        true;
      let discoveredSpotOnStop = false;
      const instanceIdToStop = latestAfterExport.instanceId ?? box.instanceId;
      if (
        !needsOnDemandMigration &&
        (latestAfterExport.pricingMode === "on-demand" ||
          getConfig().pricingMode === "on-demand") &&
        instanceIdToStop !== null
      ) {
        const described = yield* Effect.tryPromise({
          try: () =>
            awsDriver.describe({
              boxId: latestAfterExport.boxId,
              instanceId: instanceIdToStop,
            }),
          catch: (cause) =>
            new T4SessionBoxError({
              operation: "stop-describe",
              boxId: latestAfterExport.boxId,
              reason: cause instanceof Error ? cause.message : String(cause),
              cause,
            }),
        }).pipe(
          Effect.tapError((cause) =>
            Effect.logWarning("t4 session box stop describe failed; continuing regular stop", {
              boxId: latestAfterExport.boxId,
              instanceId: instanceIdToStop,
              cause,
            }),
          ),
          Effect.orElseSucceed(() => null),
        );
        if (isAwsSpotInstance(described)) {
          needsOnDemandMigration = true;
          discoveredSpotOnStop = true;
        }
      }
      if (
        needsOnDemandMigration &&
        checkedOnStop.listed &&
        (yield* verifySnapshotBeforeDiskDelete(latestAfterExport)).safe
      ) {
        const instanceIdToTerminate = instanceIdToStop;
        if (instanceIdToTerminate) {
          yield* Effect.tryPromise({
            try: () =>
              awsDriver.terminate({
                boxId: latestAfterExport.boxId,
                instanceId: instanceIdToTerminate,
              }),
            catch: (cause) =>
              new T4SessionBoxError({
                operation: "stop-migrate-terminate",
                boxId: latestAfterExport.boxId,
                reason: cause instanceof Error ? cause.message : String(cause),
                cause,
              }),
          });
        }
        clearStagedUploadCacheForBox(latestAfterExport.boxId);
        const now = yield* nowIso;
        yield* withBoxMetaLock(
          latestAfterExport.boxId,
          Effect.gen(function* () {
            const latestForMeta = (yield* getBoxById(latestAfterExport.boxId)) ?? latestAfterExport;
            let nextMetaJson = mergeNeedsOnDemandMigration(
              latestForMeta.sessionMetadataJson,
              latestForMeta.threadId,
              false,
            );
            nextMetaJson = mergeHomeFoldersCopied(
              nextMetaJson,
              latestForMeta.threadId,
              checkedOnStop,
            );
            if (parseSessionMetadataJson(nextMetaJson).preserveLocalArtifactsOnNextWake === true) {
              nextMetaJson = mergePreserveLocalArtifactsOnNextWake(
                nextMetaJson,
                latestForMeta.threadId,
                false,
              );
            }
            yield* store
              .updateBox(latestAfterExport.boxId, {
                pricingMode: "on-demand",
                state: "hibernated",
                hibernatedAt: now,
                stoppedAt: null,
                instanceId: null,
                privateIp: null,
                directEndpoint: null,
                sessionMetadataJson: nextMetaJson,
                updatedAt: now,
              })
              .pipe(Effect.ignore);
          }),
        );
        yield* Effect.logInfo(
          "t4 session box migrated persistent spot instance to hibernated on-demand on stop",
          { boxId: latestAfterExport.boxId, previousInstanceId: instanceIdToTerminate },
        );
        return { ok: true } as const;
      }

      if (box.instanceId) {
        yield* Effect.tryPromise({
          try: () => awsDriver.stop({ boxId: box.boxId, instanceId: box.instanceId! }),
          catch: (cause) =>
            new T4SessionBoxError({
              operation: "stop",
              boxId: box.boxId,
              reason: cause instanceof Error ? cause.message : String(cause),
              cause,
            }),
        });
      }

      const now = yield* nowIso;
      yield* withBoxMetaLock(
        box.boxId,
        Effect.gen(function* () {
          const latestForMeta = (yield* getBoxById(box.boxId)) ?? latestAfterExport;
          let nextMetaJson = mergeHomeFoldersCopied(
            latestForMeta.sessionMetadataJson,
            latestForMeta.threadId,
            checkedOnStop,
          );
          if (discoveredSpotOnStop) {
            nextMetaJson = mergeNeedsOnDemandMigration(nextMetaJson, latestForMeta.threadId, true);
          }
          if (homePullFailed) {
            nextMetaJson = mergePreserveLocalArtifactsOnNextWake(
              nextMetaJson,
              latestForMeta.threadId,
              true,
            );
          }
          yield* store
            .updateBox(box.boxId, {
              ...(discoveredSpotOnStop ? { pricingMode: "on-demand" as const } : {}),
              state: "stopped",
              stoppedAt: now,
              sessionMetadataJson: nextMetaJson,
              updatedAt: now,
            })
            .pipe(Effect.ignore);
        }),
      );
      return { ok: true } as const;
    }).pipe(
      Effect.ensuring(
        Effect.sync(() => {
          stoppingBoxes.delete(box.boxId);
        }),
      ),
    );
  });

  const stopBox: T4SessionBoxManager["Service"]["stopBox"] = (boxId, opts) =>
    withBoxLock(
      boxId,
      Effect.gen(function* () {
        const box = yield* getBoxById(boxId);
        if (box === null) return { ok: false, reason: "not_found" } as const;
        return yield* stopBoxUnlocked(box, opts);
      }),
    );

  /** Without the flags that were about a disk which is gone. */
  const metadataWithoutDisk = (
    box: T4SessionBoxRow,
  ): Pick<T4SessionBoxStore.T4SessionBoxPatch, "sessionMetadataJson"> => {
    const metadata = parseSessionMetadataJson(box.sessionMetadataJson);
    const hadMigrationFlag = metadata.needsOnDemandMigration === true;
    const hadPreserveArtifacts = metadata.preserveLocalArtifactsOnNextWake === true;
    if (!hadMigrationFlag && !hadPreserveArtifacts) return {};
    let sessionMetadataJson = box.sessionMetadataJson ?? null;
    if (hadMigrationFlag) {
      sessionMetadataJson = mergeNeedsOnDemandMigration(sessionMetadataJson, box.threadId, false);
    }
    if (hadPreserveArtifacts) {
      sessionMetadataJson = mergePreserveLocalArtifactsOnNextWake(
        sessionMetadataJson,
        box.threadId,
        false,
      );
    }
    return { sessionMetadataJson };
  };

  const hibernateBoxUnlocked = Effect.fn("T4SessionBoxManager.hibernateBoxUnlocked")(function* (
    box: T4SessionBoxRow,
    opts?: { readonly pricingMode?: SessionBoxPricingMode },
  ) {
    if (box.state === "hibernated" || box.state === "terminated") {
      return { ok: true } as const;
    }
    let current = box;
    let cameFromRunning = false;
    if (current.state === "running") {
      cameFromRunning = true;
      const stopped = yield* stopBoxUnlocked(current, { force: true });
      if (!stopped.ok) return stopped;
      current = (yield* getBoxById(box.boxId)) ?? current;
      if (current.state === "hibernated") {
        return { ok: true } as const;
      }
      if (!mayDiskGo(current.sessionMetadataJson)) {
        yield* Effect.logWarning(
          "t4 session box hibernation refused (private_sync_unverified after stop)",
          { boxId: current.boxId, instanceId: current.instanceId },
        );
        return { ok: false, reason: "private_sync_unverified" } as const;
      }
    }
    const safety = yield* verifySnapshotBeforeDiskDelete(current);
    if (!safety.safe) {
      yield* Effect.logWarning("t4 session box hibernation refused (fail-closed)", {
        boxId: current.boxId,
        reason: safety.reason,
      });
      return { ok: false, reason: safety.reason } as const;
    }

    let startedInstanceForPull: string | null = null;
    if (
      !cameFromRunning &&
      current.instanceId !== null &&
      !mayDiskGo(current.sessionMetadataJson)
    ) {
      // Covers stopped, provisioning, and error boxes with a live/intact EBS volume.
      const wakePull = yield* wakeStoppedBoxAndPullHomeFolders(current);
      if (!wakePull.ok) {
        return { ok: false, reason: "private_pull_failed" } as const;
      }
      if (wakePull.started && wakePull.instanceId) {
        startedInstanceForPull = wakePull.instanceId;
      }
      current = (yield* getBoxById(current.boxId)) ?? current;
    }

    if (current.instanceId !== null && !mayDiskGo(current.sessionMetadataJson)) {
      return { ok: false, reason: "private_sync_unverified" } as const;
    }

    if (current.instanceId) {
      yield* Effect.tryPromise({
        try: () => awsDriver.terminate({ boxId: current.boxId, instanceId: current.instanceId! }),
        catch: (cause) =>
          new T4SessionBoxError({
            operation: "hibernate-terminate",
            boxId: current.boxId,
            reason: cause instanceof Error ? cause.message : String(cause),
            cause,
          }),
      }).pipe(
        Effect.tapError(() =>
          startedInstanceForPull !== null
            ? Effect.tryPromise({
                try: () =>
                  awsDriver.stop({ boxId: current.boxId, instanceId: startedInstanceForPull! }),
                catch: () => undefined,
              }).pipe(Effect.ignore)
            : Effect.void,
        ),
      );
    }

    const now = yield* nowIso;
    verifiedBootstrapByBox.delete(current.boxId);
    consecutiveSecretSyncFailures.delete(current.boxId);
    pendingCredentialRetryByBox.delete(current.boxId);
    boxFiles.boxGone(current.boxId);
    clearStagedUploadCacheForBox(current.boxId);
    yield* withBoxMetaLock(
      current.boxId,
      Effect.gen(function* () {
        const latestForMeta = (yield* getBoxById(current.boxId)) ?? current;
        yield* store
          .updateBox(current.boxId, {
            state: "hibernated",
            hibernatedAt: now,
            instanceId: null,
            privateIp: null,
            ...(opts?.pricingMode !== undefined ? { pricingMode: opts.pricingMode } : {}),
            ...metadataWithoutDisk(latestForMeta),
            updatedAt: now,
          })
          .pipe(Effect.ignore);
      }),
    );
    return { ok: true } as const;
  });

  const hibernateBox: T4SessionBoxManager["Service"]["hibernateBox"] = (boxId) =>
    withBoxLock(
      boxId,
      Effect.gen(function* () {
        const box = yield* getBoxById(boxId);
        if (box === null) return { ok: false, reason: "not_found" } as const;
        return yield* hibernateBoxUnlocked(box);
      }),
    );

  const terminateBox: T4SessionBoxManager["Service"]["terminateBox"] = (boxId, opts) =>
    withBoxLock(
      boxId,
      Effect.gen(function* () {
        const box = yield* getBoxById(boxId);
        if (box === null) return { ok: true } as const;

        stoppingBoxes.add(box.boxId);
        return yield* Effect.gen(function* () {
          let startedInstanceForPull: string | null = null;
          // Fail-closed (B4/N2/AI-807): never delete EBS on a stopped or error box without a verified snapshot & private sync unless force=true.
          if (
            (box.state === "stopped" || box.state === "error") &&
            !opts?.force &&
            box.instanceId !== null
          ) {
            const safety = yield* verifySnapshotBeforeDiskDelete(box);
            if (!safety.safe) {
              return { ok: false, reason: safety.reason } as const;
            }
            if (!mayDiskGo(box.sessionMetadataJson)) {
              const wakePull = yield* wakeStoppedBoxAndPullHomeFolders(box);
              if (!wakePull.ok) {
                return { ok: false, reason: "private_pull_failed" } as const;
              }
              if (wakePull.started && wakePull.instanceId) {
                startedInstanceForPull = wakePull.instanceId;
              }
            }
          }

          const target = buildTarget(box);
          if (box.state === "running" && target !== null) {
            if (opts?.retireCommand) {
              yield* Effect.tryPromise({
                try: () =>
                  runRemoteCommand(target, {
                    command: opts.retireCommand!,
                    args: [],
                    cwd: box.worktreePath,
                    cgroup: "work",
                    timeoutMs: 300_000,
                  }),
                catch: (cause) =>
                  new T4SessionBoxError({
                    operation: "retire-command",
                    boxId: box.boxId,
                    reason: cause instanceof Error ? cause.message : String(cause),
                    cause,
                  }),
              }).pipe(Effect.ignore);
            }
            if (!opts?.force) {
              // Export final snapshot before permanent termination (retained 30d); any failure refuses EBS delete.
              const exported = yield* exportAndVerifySnapshot(box, target).pipe(
                Effect.tapError((cause) =>
                  Effect.logWarning("t4 session box pre-terminate snapshot failed", {
                    boxId: box.boxId,
                    cause,
                  }),
                ),
                Effect.orElseSucceed(
                  () => ({ ok: false, tooLarge: false, reason: "snapshot_export_failed" }) as const,
                ),
              );
              const latest = (yield* getBoxById(box.boxId)) ?? box;
              const safety = yield* verifySnapshotBeforeDiskDelete(latest);
              let failure = !exported.ok
                ? {
                    errorText: exported.tooLarge
                      ? (exported.reason ?? "snapshot_too_large")
                      : (exported.reason ?? "snapshot_export_failed"),
                    returnReason: exported.tooLarge
                      ? "snapshot_too_large"
                      : (exported.reason ?? "snapshot_export_failed"),
                  }
                : !safety.safe
                  ? {
                      errorText: safety.reason,
                      returnReason: safety.reason,
                    }
                  : null;

              if (failure === null) {
                const pullRes = yield* pullHomeFoldersFromBox(box, target, {
                  shouldYield: () => (activityWakingBoxCounts.get(box.boxId) ?? 0) > 0,
                });
                if (!pullRes.ok && pullRes.yielded) {
                  // A thread wrote to this box meanwhile: leave it running for that thread.
                  return { ok: false, reason: "waking" } as const;
                }
                if (pullRes.ok && pullRes.isListed) {
                  const verifiedAt = yield* nowIso;
                  yield* withBoxMetaLock(
                    box.boxId,
                    Effect.gen(function* () {
                      const fresh = (yield* getBoxById(box.boxId)) ?? latest;
                      yield* store
                        .updateBox(box.boxId, {
                          sessionMetadataJson: mergeHomeFoldersCopied(
                            fresh.sessionMetadataJson,
                            fresh.threadId,
                            { copied: true, listed: true },
                          ),
                          updatedAt: verifiedAt,
                        })
                        .pipe(Effect.ignore);
                    }),
                  );
                } else {
                  yield* Effect.logWarning(
                    "t4 session box pre-terminate home folder copy failed; preserving EBS",
                    {
                      boxId: box.boxId,
                      reason: pullRes.ok ? "file list not saved" : pullRes.reason,
                    },
                  );
                  failure = {
                    errorText: "private_pull_failed",
                    returnReason: "private_pull_failed",
                  };
                }
              }

              if (failure !== null) {
                if ((activePtysByBox.get(box.boxId)?.size ?? 0) > 0) {
                  yield* closeTrackedPtysForBox([...(activePtysByBox.get(box.boxId) ?? [])]);
                }
                yield* releasePreviewPorts(box.boxId).pipe(Effect.ignore);
                verifiedBootstrapByBox.delete(box.boxId);
                clearStagedUploadCacheForBox(box.boxId);
                if (box.instanceId) {
                  yield* Effect.tryPromise({
                    try: () => awsDriver.stop({ boxId: box.boxId, instanceId: box.instanceId! }),
                    catch: (cause) =>
                      new T4SessionBoxError({
                        operation: "stop",
                        boxId: box.boxId,
                        reason: cause instanceof Error ? cause.message : String(cause),
                        cause,
                      }),
                  }).pipe(
                    Effect.tapError((cause) =>
                      Effect.logWarning(
                        "t4 session box stop after terminate snapshot refusal failed",
                        {
                          boxId: box.boxId,
                          cause,
                        },
                      ),
                    ),
                    Effect.ignore,
                  );
                }
                const now = yield* nowIso;
                yield* withBoxMetaLock(
                  box.boxId,
                  Effect.gen(function* () {
                    const fresh = (yield* getBoxById(box.boxId)) ?? latest;
                    // Nobody compared this disk with mserv, so its own ~/artifacts edits must survive a wake.
                    const nextMetaJson = mergePreserveLocalArtifactsOnNextWake(
                      mergeHomeFoldersCopied(
                        fresh.sessionMetadataJson,
                        fresh.threadId,
                        NOT_CHECKED,
                      ),
                      fresh.threadId,
                      true,
                    );
                    yield* store
                      .updateBox(box.boxId, {
                        state: "stopped",
                        stoppedAt: now,
                        error: failure.errorText,
                        sessionMetadataJson: nextMetaJson,
                        updatedAt: now,
                      })
                      .pipe(Effect.ignore);
                  }),
                );
                return { ok: false, reason: failure.returnReason } as const;
              }
            } else {
              // Forced cleanup: best-effort bounded pull without blocking deletion.
              const forceHealth = yield* Effect.tryPromise({
                try: () => askHealth(target, 2_000),
                catch: () => undefined,
              }).pipe(Effect.orElseSucceed(() => null));
              if (forceHealth !== null && forceHealth.ok) {
                yield* pullHomeFoldersFromBox(box, target, {
                  maxMs: FORCED_HOME_PULL_MAX_MS,
                }).pipe(Effect.ignore);
              }
            }
          } else if (
            (box.state === "running" || box.state === "provisioning") &&
            !opts?.force &&
            box.instanceId !== null
          ) {
            // Fail-closed (N2/P1/AI-807): never delete EBS on a running/provisioning box without a verified snapshot & private sync.
            const safety = yield* verifySnapshotBeforeDiskDelete(box);
            const refusalReason = !safety.safe
              ? safety.reason
              : !mayDiskGo(box.sessionMetadataJson)
                ? "private_sync_unverified"
                : null;
            if (refusalReason !== null) {
              if ((activePtysByBox.get(box.boxId)?.size ?? 0) > 0) {
                yield* closeTrackedPtysForBox([...(activePtysByBox.get(box.boxId) ?? [])]);
              }
              yield* releasePreviewPorts(box.boxId).pipe(Effect.ignore);
              clearStagedUploadCacheForBox(box.boxId);
              yield* Effect.tryPromise({
                try: () => awsDriver.stop({ boxId: box.boxId, instanceId: box.instanceId! }),
                catch: (cause) =>
                  new T4SessionBoxError({
                    operation: "stop",
                    boxId: box.boxId,
                    reason: cause instanceof Error ? cause.message : String(cause),
                    cause,
                  }),
              }).pipe(Effect.ignore);
              const now = yield* nowIso;
              yield* store
                .updateBox(box.boxId, {
                  state: "stopped",
                  stoppedAt: now,
                  error: refusalReason,
                  updatedAt: now,
                })
                .pipe(Effect.ignore);
              return { ok: false, reason: refusalReason } as const;
            }
          }

          if (!opts?.force && box.instanceId !== null) {
            const preTermBox = (yield* getBoxById(box.boxId)) ?? box;
            if (!mayDiskGo(preTermBox.sessionMetadataJson)) {
              return { ok: false, reason: "private_sync_unverified" } as const;
            }
          }

          if ((activePtysByBox.get(box.boxId)?.size ?? 0) > 0) {
            yield* closeTrackedPtysForBox([...(activePtysByBox.get(box.boxId) ?? [])]);
          }

          yield* releasePreviewPorts(box.boxId).pipe(Effect.ignore);
          verifiedBootstrapByBox.delete(box.boxId);

          if (box.instanceId) {
            const termResult = yield* Effect.tryPromise({
              try: () => awsDriver.terminate({ boxId: box.boxId, instanceId: box.instanceId! }),
              catch: (cause) =>
                new T4SessionBoxError({
                  operation: "terminate",
                  boxId: box.boxId,
                  reason: cause instanceof Error ? cause.message : String(cause),
                  cause,
                }),
            }).pipe(
              Effect.as({ ok: true as const }),
              Effect.catch((err) =>
                Effect.gen(function* () {
                  yield* Effect.logWarning("t4 session box terminate aws call failed", {
                    boxId: box.boxId,
                    instanceId: box.instanceId,
                    cause: err,
                  });
                  if (startedInstanceForPull !== null) {
                    yield* Effect.tryPromise({
                      try: () =>
                        awsDriver.stop({ boxId: box.boxId, instanceId: startedInstanceForPull! }),
                      catch: () => undefined,
                    }).pipe(Effect.ignore);
                  }
                  const errNow = yield* nowIso;
                  yield* store
                    .updateBox(box.boxId, {
                      error: err.message,
                      updatedAt: errNow,
                    })
                    .pipe(Effect.ignore);
                  return { ok: false as const, reason: "terminate_failed" as const };
                }),
              ),
            );
            if (!termResult.ok) {
              return termResult;
            }
          }

          const now = yield* nowIso;
          yield* store
            .updateBox(box.boxId, {
              state: "terminated",
              // A second end keeps the time: work done here since the first must still count (AI-956).
              terminatedAt: box.state === "terminated" ? (box.terminatedAt ?? now) : now,
              instanceId: null,
              privateIp: null,
              attachedThreadsJson: null,
              updatedAt: now,
            })
            .pipe(Effect.ignore);

          // Clean up any child thread attachments & cached provider metadata.
          activeRefGenerations.delete(box.boxId);
          activePtysByBox.delete(box.boxId);
          lastPtyActivityTouchMs.delete(box.boxId);
          keptBoxLoggedAtMs.delete(box.boxId);
          consecutiveSecretSyncFailures.delete(box.boxId);
          pendingCredentialRetryByBox.delete(box.boxId);
          bootstrapCompletionsByBox.delete(box.boxId);
          defaultsSyncByBox.delete(box.boxId);
          boxFiles.boxGone(box.boxId);
          sessionMetadataByThread.delete(box.threadId);
          clearStagedUploadCacheForBox(box.boxId);
          const members = attachedThreadsByBox.get(box.boxId);
          if (members) {
            for (const tid of members) attachedThreadToBox.delete(tid);
            attachedThreadsByBox.delete(box.boxId);
          }
          return { ok: true } as const;
        }).pipe(
          Effect.ensuring(
            Effect.sync(() => {
              stoppingBoxes.delete(box.boxId);
            }),
          ),
        );
      }),
    );

  /** True when the box was the thread's own, still empty, and is ended now. */
  const endEmptyBox = Effect.fn("T4SessionBoxManager.endEmptyBox")(function* (
    box: T4SessionBoxRow,
    threadId: string,
  ) {
    if (
      box.state === "terminated" ||
      box.threadId !== threadId ||
      box.snapshotPath !== null ||
      getAttachedThreadsForBox(box).size > 0
    ) {
      return false;
    }
    const ended = yield* terminateBox(box.boxId, { force: true });
    if (ended.ok) return true;
    return yield* new T4SessionBoxError({
      operation: "terminate",
      boxId: box.boxId,
      threadId,
      reason: ended.reason ?? "terminate_failed",
    });
  });

  const endEmptyBoxes: T4SessionBoxManager["Service"]["endEmptyBoxes"] = Effect.fn(
    "T4SessionBoxManager.endEmptyBoxes",
  )(function* (threadId) {
    const boxes = yield* store.listByThreadId(threadId).pipe(
      Effect.mapError(
        (cause) =>
          new T4SessionBoxError({
            operation: "terminate",
            threadId,
            reason: "could not read the thread's boxes",
            cause,
          }),
      ),
    );
    yield* Effect.forEach(boxes, (box) => endEmptyBox(box, threadId), { discard: true });
  });

  const reopenBox: T4SessionBoxManager["Service"]["reopenBox"] = Effect.fn(
    "T4SessionBoxManager.reopenBox",
  )(
    function* (boxId) {
      const box = yield* getBoxById(boxId);
      if (box === null || box.state !== "terminated") return box;
      const safety = yield* verifySnapshotSafeForHibernation(box);
      if (!safety.safe) {
        yield* Effect.logWarning("t4 session box cannot be opened again", {
          boxId,
          threadId: box.threadId,
          reason: safety.reason,
        });
        return null;
      }
      const now = yield* nowIso;
      // `lastActiveAt` stays: a later one would make the saved copy look too old for the next start.
      const reopened = yield* withBoxMetaLock(
        boxId,
        Effect.gen(function* () {
          const latest = (yield* getBoxById(boxId)) ?? box;
          return yield* store.updateBox(boxId, {
            state: "hibernated",
            hibernatedAt: now,
            terminatedAt: null,
            ...metadataWithoutDisk(latest),
            updatedAt: now,
          });
        }),
      ).pipe(
        Effect.mapError(
          (cause) =>
            new T4SessionBoxError({
              operation: "reopen",
              boxId,
              reason: "the box's record could not be saved",
              cause,
            }),
        ),
      );
      yield* Effect.logInfo("t4 session box opened again from its saved copy", {
        boxId,
        threadId: box.threadId,
        endedAt: box.terminatedAt,
      });
      return reopened;
    },
    (reopen, boxId) => withBoxLock(boxId, reopen),
  );

  /** Hibernates a box only if it is still stopped once its lock is held: it may have woken since. */
  const hibernateStoppedBox = (
    boxId: string,
    opts?: { readonly pricingMode?: SessionBoxPricingMode },
  ) =>
    withBoxLock(
      boxId,
      Effect.gen(function* () {
        const fresh = yield* getBoxById(boxId);
        if (fresh?.state !== "stopped" || (wakingBoxCounts.get(boxId) ?? 0) > 0) {
          return { ok: false, reason: "waking" } as const;
        }
        return yield* hibernateBoxUnlocked(fresh, opts);
      }),
    );

  /**
   * Finishes a stopped box in the background, a few boxes at a time: each one starts its machine,
   * which would hold up the sweep and any thread waiting for a slot.
   */
  const finishStoppedBoxInBackground = Effect.fnUntraced(function* (
    boxId: string,
    finish: Effect.Effect<unknown, T4SessionBoxError>,
  ) {
    if (queuedStoppedPulls.has(boxId)) return;
    queuedStoppedPulls.add(boxId);
    yield* stoppedPullSlots.withPermit(finish).pipe(
      Effect.tapError((cause) =>
        Effect.logWarning("t4 session box background hibernation failed", { boxId, cause }),
      ),
      Effect.ignore,
      Effect.ensuring(Effect.sync(() => queuedStoppedPulls.delete(boxId))),
      Effect.forkIn(managerScope, { startImmediately: true }),
    );
  });

  /** Copies a stopped box's home folders and hibernates it. */
  const startStoppedPull = (
    boxId: string,
    opts?: { readonly pricingMode?: SessionBoxPricingMode },
  ) => finishStoppedBoxInBackground(boxId, hibernateStoppedBox(boxId, opts));

  /**
   * t4 fork (AI-835): a stopped box without a good snapshot keeps its disk, and only a running box
   * can make one. So wake it, stop it the normal way, which makes the snapshot and copies its home
   * folders, and hibernate it. A thread that writes meanwhile keeps the running box: that stop is
   * not forced.
   */
  const snapshotAndHibernateStoppedBox = Effect.fn(
    "T4SessionBoxManager.snapshotAndHibernateStoppedBox",
  )(function* (boxId: string, opts?: { readonly pricingMode?: SessionBoxPricingMode }) {
    if ((yield* getBoxById(boxId))?.state !== "stopped") return;
    const held = yield* boxesInRunningSlots;
    // All the retries that can run at once must leave a slot for a thread; a later sweep tries again.
    if (
      held === null ||
      slotWaiters.length > 0 ||
      held.size + STOPPED_HOME_PULL_CONCURRENCY >= runningPlaces()
    ) {
      yield* Effect.logInfo("t4 session box retry waits for a free place", { boxId });
      return;
    }
    yield* ensureBoxReady(boxId, { touchActivity: false }).pipe(
      Effect.tapError(() => backOffStoppedBox(boxId)),
    );
    const stopped = yield* stopBox(boxId);
    const after = yield* getBoxById(boxId);
    // A copy that failed just now would only start the machine again: leave it to a later sweep.
    const canHibernate = after?.state === "stopped" && mayDiskGo(after.sessionMetadataJson);
    // The sweep looks at a stopped spot machine every time, not only after its hours have passed.
    if (after?.state === "stopped" && !canHibernate) yield* backOffStoppedBox(boxId);
    else homePullRetry.delete(boxId);
    const outcome = canHibernate ? yield* hibernateStoppedBox(boxId, opts) : stopped;
    yield* Effect.logInfo("t4 session box retried the snapshot of a stopped box", {
      boxId,
      state: (yield* getBoxById(boxId))?.state,
      reason: outcome.reason ?? null,
    });
  });

  /**
   * AI-844: one AWS call for all the stopped boxes of a pass, by instance id. A box that is not in
   * the answer, and every box when AWS did not answer, is left for the next pass.
   */
  const lookUpStoppedBoxes = Effect.fn("T4SessionBoxManager.lookUpStoppedBoxes")(function* (
    describeAll: () => Promise<ReadonlyMap<string, AwsDescribeResult>>,
  ) {
    changedSinceLookup.clear();
    return yield* Effect.tryPromise({
      try: () => describeAll(),
      catch: (cause) =>
        new T4SessionBoxError({
          operation: "reap-describe",
          reason: cause instanceof Error ? cause.message : String(cause),
          cause,
        }),
    }).pipe(
      Effect.tapError((cause) =>
        Effect.logWarning("t4 session box reap could not ask AWS about the stopped boxes", {
          cause,
        }),
      ),
      Effect.orElseSucceed(() => new Map<string, AwsDescribeResult>()),
    );
  });

  // One pass at a time: the minute job and the operator API can both ask for one.
  const reapLock = Semaphore.makeUnsafe(1);
  const reap: T4SessionBoxManager["Service"]["reap"] = Effect.fn("T4SessionBoxManager.reap")(
    function* (opts) {
      const cfg = getConfig();
      const nowMs = opts?.nowMs ?? (yield* Clock.currentTimeMillis);
      const now = DateTime.formatIso(DateTime.makeUnsafe(nowMs));
      const idleMs = cfg.idleMinutes * 60_000;
      const deleteStoppedMs = cfg.deleteStoppedAfterHours * 3_600_000;
      const retentionMs = cfg.snapshotRetentionDays * 24 * 3_600_000;

      const all = yield* store
        .listAll({ includeTerminated: true })
        .pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<T4SessionBoxRow>));

      const stopped: Array<string> = [];
      const hibernated: Array<string> = [];
      const terminated: Array<string> = [];
      const skipped: Array<{ readonly boxId: string; readonly reason: string }> = [];
      // Started after the pass, when it is known how many places the boxes still hold.
      const fullStarts: Array<{
        readonly boxId: string;
        readonly pricingMode?: SessionBoxPricingMode;
      }> = [];
      /**
       * Copies what mserv lacks of a stopped box. The first try only starts the machine: it then
       * answers file requests but runs no commands, so tens of thousands of files take too long.
       * After a copy that failed, the box is started fully (AI-835).
       */
      const copyStoppedBox = (
        box: T4SessionBoxRow,
        pullOpts?: { readonly pricingMode?: SessionBoxPricingMode },
      ) =>
        box.error === "private_pull_failed" ||
        parseSessionMetadataJson(box.sessionMetadataJson).preserveLocalArtifactsOnNextWake === true
          ? Effect.sync(() => {
              fullStarts.push({ boxId: box.boxId, ...pullOpts });
            })
          : startStoppedPull(box.boxId, pullOpts);
      let prunedSnapshots = 0;

      const checkThreadActive = opts?.isThreadActive ?? defaultThreadActivityChecker;

      const shouldAskAws = (box: T4SessionBoxRow) =>
        box.state === "stopped" &&
        box.instanceId !== null &&
        nowMs - (awsSaidStoppedAtMs.get(box.boxId) ?? -Infinity) >=
          STOPPED_BOX_LOOKUP_INTERVAL_MS &&
        (box.pricingMode === "on-demand" ||
          cfg.pricingMode === "on-demand" ||
          parseSessionMetadataJson(box.sessionMetadataJson).needsOnDemandMigration === true);
      const machines =
        describeAllMachines !== undefined && all.some(shouldAskAws)
          ? yield* lookUpStoppedBoxes(describeAllMachines)
          : null;

      const hasExpiredCopy = (
        box: T4SessionBoxRow,
      ): box is T4SessionBoxRow & { readonly snapshotPath: string } =>
        box.state === "terminated" &&
        box.snapshotPath !== null &&
        box.terminatedAt !== null &&
        nowMs - Date.parse(box.terminatedAt) >= retentionMs;

      const sweepBox = Effect.fnUntraced(function* (box: T4SessionBoxRow) {
        if ((wakingBoxCounts.get(box.boxId) ?? 0) > 0) {
          skipped.push({ boxId: box.boxId, reason: "waking" });
          return;
        }
        if (homePullingBoxes.has(box.boxId) || queuedStoppedPulls.has(box.boxId)) {
          skipped.push({ boxId: box.boxId, reason: "private_pull_in_progress" });
          return;
        }
        if (box.state === "running") {
          const lastMs = Date.parse(box.lastActiveAt);
          if (!Number.isFinite(lastMs) || nowMs - lastMs < idleMs) return;
          if ((activeRefCounts.get(box.boxId) ?? 0) > 0) {
            skipped.push({ boxId: box.boxId, reason: "active_refs" });
            return;
          }
          const threadActive =
            checkThreadActive !== null
              ? yield* checkThreadActive(box.threadId).pipe(Effect.orElseSucceed(() => true))
              : false;
          if (threadActive) {
            skipped.push({ boxId: box.boxId, reason: "thread_active" });
            return;
          }
          // Also check attached child threads (both in-memory and persisted across restarts)!
          const attached = getAttachedThreadsForBox(box);
          if (attached.size > 0 && checkThreadActive !== null) {
            let childActive = false;
            for (const childId of attached) {
              if (yield* checkThreadActive(childId).pipe(Effect.orElseSucceed(() => true))) {
                childActive = true;
                break;
              }
            }
            if (childActive) {
              skipped.push({ boxId: box.boxId, reason: "child_thread_active" });
              return;
            }
          }
          const outcome = yield* stopSlots
            .withPermit(
              stopBox(box.boxId, {
                closeIdlePtys: true,
                idleBeforeMs: nowMs - idleMs,
                ...(checkThreadActive !== null ? { isThreadActive: checkThreadActive } : {}),
              }),
            )
            .pipe(Effect.orElseSucceed(() => ({ ok: false, reason: "stop_error" }) as const));
          if (outcome.ok) {
            const afterStop = yield* getBoxById(box.boxId);
            if (afterStop?.state === "hibernated") hibernated.push(box.boxId);
            else stopped.push(box.boxId);
          } else {
            skipped.push({ boxId: box.boxId, reason: outcome.reason ?? "stop_refused" });
          }
        } else if (box.state === "stopped") {
          const stoppedMeta = parseSessionMetadataJson(box.sessionMetadataJson);
          const needsHomePull = box.instanceId !== null && !mayDiskGo(box.sessionMetadataJson);
          const pullBackedOff = needsHomePull && isHomePullBackedOff(box.boxId, nowMs);
          let ghostHandled = false;
          if (shouldAskAws(box)) {
            const ghostAction = yield* withBoxLock(
              box.boxId,
              Effect.gen(function* () {
                const fresh = yield* getBoxById(box.boxId);
                if (
                  fresh === null ||
                  fresh.state !== "stopped" ||
                  fresh.instanceId === null ||
                  (wakingBoxCounts.get(fresh.boxId) ?? 0) > 0 ||
                  homePullingBoxes.has(fresh.boxId)
                ) {
                  return { kind: "none" as const };
                }
                // The answer for all boxes came before this lock. A machine that t4 changed since is
                // asked about again in the next pass.
                const described =
                  machines !== null
                    ? changedSinceLookup.has(fresh.boxId)
                      ? null
                      : (machines.get(fresh.instanceId) ?? null)
                    : yield* Effect.tryPromise({
                        try: () =>
                          awsDriver.describe({ boxId: fresh.boxId, instanceId: fresh.instanceId! }),
                        catch: (cause) =>
                          new T4SessionBoxError({
                            operation: "reap-describe",
                            boxId: fresh.boxId,
                            reason: cause instanceof Error ? cause.message : String(cause),
                            cause,
                          }),
                      }).pipe(
                        Effect.tapError((cause) =>
                          Effect.logWarning("t4 session box reap describe failed for stopped box", {
                            boxId: fresh.boxId,
                            instanceId: fresh.instanceId,
                            cause,
                          }),
                        ),
                        Effect.orElseSucceed(() => null),
                      );
                const ec2State = described?.state.trim().toLowerCase() ?? "";
                if (ec2State === "stopped" && isAwsSpotInstance(described)) {
                  const safety = yield* verifySnapshotSafeForHibernation(fresh);
                  if (safety.safe && needsHomePull) {
                    return pullBackedOff
                      ? { kind: "skipped" as const, reason: "private_pull_backoff" }
                      : { kind: "pull" as const, pricingMode: "on-demand" as const };
                  }
                  if (safety.safe) {
                    yield* Effect.logInfo(
                      "t4 session box reap retiring stopped persistent spot instance to hibernated on-demand",
                      {
                        boxId: fresh.boxId,
                        instanceId: fresh.instanceId,
                        pricingMode: fresh.pricingMode,
                        configPricingMode: cfg.pricingMode,
                        spotRequestId: described?.spotRequestId ?? null,
                      },
                    );
                    const hibOutcome = yield* hibernateBoxUnlocked(fresh, {
                      pricingMode: "on-demand",
                    }).pipe(
                      Effect.orElseSucceed(
                        () => ({ ok: false, reason: "hibernate_error" }) as const,
                      ),
                    );
                    if (hibOutcome.ok) {
                      return { kind: "hibernated" as const };
                    }
                    return {
                      kind: "skipped" as const,
                      reason: hibOutcome.reason ?? "hibernate_refused",
                    };
                  }
                  yield* markPersistentSpotForOnDemandMigration(
                    fresh,
                    described,
                    `reap_stopped_unsafe_snapshot:${safety.reason}`,
                  );
                  return { kind: "none" as const };
                }
                if (ec2State !== "running" && ec2State !== "pending") {
                  if (ec2State === "stopped") awsSaidStoppedAtMs.set(fresh.boxId, nowMs);
                  return { kind: "none" as const };
                }
                if (nowMs - Date.parse(fresh.stoppedAt ?? fresh.updatedAt) < JUST_STOPPED_MS) {
                  return { kind: "none" as const };
                }
                yield* Effect.logWarning(
                  "t4 session box reap detected ghost-running EC2 instance for stopped box",
                  {
                    boxId: fresh.boxId,
                    instanceId: fresh.instanceId,
                    ec2State,
                    pricingMode: fresh.pricingMode,
                    needsOnDemandMigration: stoppedMeta.needsOnDemandMigration === true,
                  },
                );
                verifiedBootstrapByBox.delete(fresh.boxId);
                const safety = yield* verifySnapshotSafeForHibernation(fresh);
                const pricingMode =
                  isAwsSpotInstance(described) || cfg.pricingMode === "on-demand"
                    ? ("on-demand" as const)
                    : undefined;
                if (safety.safe && needsHomePull && !pullBackedOff) {
                  return { kind: "pull" as const, pricingMode };
                }
                if (safety.safe && !needsHomePull) {
                  const hibOutcome = yield* hibernateBoxUnlocked(
                    fresh,
                    pricingMode !== undefined ? { pricingMode } : undefined,
                  ).pipe(
                    Effect.orElseSucceed(() => ({ ok: false, reason: "hibernate_error" }) as const),
                  );
                  if (hibOutcome.ok) {
                    return { kind: "hibernated" as const };
                  }
                  return {
                    kind: "skipped" as const,
                    reason: hibOutcome.reason ?? "hibernate_refused",
                  };
                }
                const stopOk = yield* Effect.tryPromise({
                  try: () => awsDriver.stop({ boxId: fresh.boxId, instanceId: fresh.instanceId! }),
                  catch: (cause) =>
                    new T4SessionBoxError({
                      operation: "reap-ghost-stop",
                      boxId: fresh.boxId,
                      reason: cause instanceof Error ? cause.message : String(cause),
                      cause,
                    }),
                }).pipe(
                  Effect.as(true),
                  Effect.tapError((cause) =>
                    Effect.logWarning("t4 session box reap stop failed for ghost-running box", {
                      boxId: fresh.boxId,
                      instanceId: fresh.instanceId,
                      cause,
                    }),
                  ),
                  Effect.orElseSucceed(() => false),
                );
                return {
                  kind: "ghost-stopped" as const,
                  stopOk,
                  unsafeReason: safety.safe ? "private_pull_backoff" : safety.reason,
                };
              }),
            );
            if (ghostAction.kind === "pull") {
              yield* copyStoppedBox(
                box,
                ghostAction.pricingMode !== undefined
                  ? { pricingMode: ghostAction.pricingMode }
                  : undefined,
              );
              skipped.push({ boxId: box.boxId, reason: "private_pull_started" });
              ghostHandled = true;
            } else if (ghostAction.kind === "hibernated") {
              hibernated.push(box.boxId);
              ghostHandled = true;
            } else if (ghostAction.kind === "skipped") {
              skipped.push({ boxId: box.boxId, reason: ghostAction.reason });
              ghostHandled = true;
            } else if (ghostAction.kind === "ghost-stopped") {
              if (ghostAction.stopOk) {
                stopped.push(box.boxId);
              } else {
                skipped.push({ boxId: box.boxId, reason: "ghost_stop_failed" });
              }
              const stoppedMs = box.stoppedAt
                ? Date.parse(box.stoppedAt)
                : Date.parse(box.updatedAt);
              if (Number.isFinite(stoppedMs) && nowMs - stoppedMs >= deleteStoppedMs) {
                skipped.push({ boxId: box.boxId, reason: ghostAction.unsafeReason });
              }
              ghostHandled = true;
            }
          }
          if (ghostHandled) return;

          const stoppedMs = box.stoppedAt ? Date.parse(box.stoppedAt) : Date.parse(box.updatedAt);
          if (!Number.isFinite(stoppedMs) || nowMs - stoppedMs < deleteStoppedMs) return;
          const snapshotSafety = yield* verifySnapshotSafeForHibernation(box);
          if (needsHomePull && snapshotSafety.safe) {
            if (!pullBackedOff) yield* copyStoppedBox(box);
            skipped.push({
              boxId: box.boxId,
              reason: pullBackedOff ? "private_pull_backoff" : "private_pull_started",
            });
            return;
          }
          // Another try cannot make an oversized worktree smaller, so that one waits for its thread,
          // unless it was refused under a smaller limit.
          if (
            !snapshotSafety.safe &&
            box.instanceId !== null &&
            (snapshotSafety.reason !== "snapshot_too_large" || fitsSnapshotLimitNow(box.error))
          ) {
            if (!isHomePullBackedOff(box.boxId, nowMs)) {
              fullStarts.push({ boxId: box.boxId });
            }
            skipped.push({ boxId: box.boxId, reason: snapshotSafety.reason });
            return;
          }
          const outcome = yield* hibernateStoppedBox(box.boxId).pipe(
            Effect.orElseSucceed(() => ({ ok: false, reason: "hibernate_error" }) as const),
          );
          if (outcome.ok) hibernated.push(box.boxId);
          else skipped.push({ boxId: box.boxId, reason: outcome.reason ?? "hibernate_refused" });
        } else if (hasExpiredCopy(box)) {
          // The pass read its list before it stopped other boxes, and this one may be open again.
          yield* withBoxLockIfFree(
            box.boxId,
            Effect.gen(function* () {
              const fresh = yield* getBoxById(box.boxId);
              if (fresh === null || !hasExpiredCopy(fresh)) return;
              if (tryRemoveFileSync(fresh.snapshotPath)) {
                prunedSnapshots += 1;
              }
              yield* Effect.promise(() => removeHomeFileList(listDir, box.boxId));
              yield* store
                .updateBox(box.boxId, {
                  snapshotPath: null,
                  snapshotSha256: null,
                  updatedAt: now,
                })
                .pipe(Effect.ignore);
            }),
          );
        }
      });
      yield* Effect.forEach(all, sweepBox, { concurrency: stopConcurrency, discard: true });
      for (const { boxId, ...startOpts } of fullStarts) {
        yield* finishStoppedBoxInBackground(
          boxId,
          snapshotAndHibernateStoppedBox(boxId, startOpts),
        );
      }

      return { ok: true, stopped, hibernated, terminated, prunedSnapshots, skipped } as const;
    },
    (pass) => reapLock.withPermit(pass),
  );

  const leaveSlotQueue = (waiter: SlotWaiter) => {
    const index = slotWaiters.indexOf(waiter);
    if (index >= 0) slotWaiters.splice(index, 1);
  };

  /**
   * The boxes that hold one of the `maxRunning` places: the ones with a machine, and the ones this
   * T3 is starting. A row without a machine holds none, or a session that gave up would keep its
   * place forever. Null when the rows cannot be read: then nobody gets a place.
   */
  const boxesInRunningSlots = store.listByState(["running", "provisioning"]).pipe(
    Effect.map((rows) => {
      const held = new Set(activeProvisioningSlotCounts.keys());
      for (const row of rows) {
        if (row.state === "running" || row.instanceId !== null) held.add(row.boxId);
      }
      return held;
    }),
    Effect.tapError((cause) =>
      Effect.logWarning("t4 session box places could not be counted", { cause }),
    ),
    Effect.orElseSucceed(() => null),
  );

  let awsFull: { readonly places: number; readonly retryAtMs: number } | null = null;
  const runningPlaces = () => {
    const { maxRunning } = getConfig();
    const nowMs = performance.now();
    if (awsFull !== null && nowMs >= awsFull.retryAtMs) {
      awsFull = {
        places: awsFull.places + AWS_FULL_RETRY_BOXES,
        retryAtMs: nowMs + AWS_FULL_RETRY_MS,
      };
    }
    if (awsFull !== null && awsFull.places >= maxRunning) awsFull = null;
    return awsFull?.places ?? maxRunning;
  };

  const holdRunningSlot = (boxId: string) =>
    activeProvisioningSlotCounts.set(boxId, (activeProvisioningSlotCounts.get(boxId) ?? 0) + 1);

  const releaseRunningSlot = (boxId: string) => {
    const left = (activeProvisioningSlotCounts.get(boxId) ?? 1) - 1;
    if (left <= 0) activeProvisioningSlotCounts.delete(boxId);
    else activeProvisioningSlotCounts.set(boxId, left);
  };

  /** For a wake that finds under its box lock that it needs a place. Never ahead of the queue. */
  const tryClaimRunningSlot = (boxId: string) =>
    slotClaimLock.withPermit(
      Effect.gen(function* () {
        const held = yield* boxesInRunningSlots;
        if (held === null) return false;
        if (!held.has(boxId) && (slotWaiters.length > 0 || held.size >= runningPlaces())) {
          return false;
        }
        holdRunningSlot(boxId);
        return true;
      }),
    );

  /** Gives free places to the boxes that waited longest, and returns how many places are held. */
  const handOutRunningSlots = slotClaimLock.withPermit(
    Effect.gen(function* () {
      const held = yield* boxesInRunningSlots;
      if (held === null) return null;
      for (const waiter of slotWaiters.slice()) {
        // A box whose machine is being replaced already has its place.
        if (!held.has(waiter.boxId) && held.size >= runningPlaces()) continue;
        leaveSlotQueue(waiter);
        held.add(waiter.boxId);
        holdRunningSlot(waiter.boxId);
        const waitedMs = Math.round(performance.now() - waiter.sinceMs);
        if (waitedMs >= slotPollIntervalMs) {
          yield* Effect.logInfo("t4 session box got a place", {
            boxId: waiter.boxId,
            waitedMs,
            waiting: slotWaiters.length,
          });
        }
        yield* Deferred.succeed(waiter.place, undefined);
      }
      return held.size;
    }),
  );

  /** AWS refused the box's machine: until it allows more, a place comes free only when a box stops. */
  const giveBackRefusedSlot = (boxId: string) =>
    slotClaimLock.withPermit(
      Effect.gen(function* () {
        releaseRunningSlot(boxId);
        const held = yield* boxesInRunningSlots;
        if (held === null) return;
        held.delete(boxId);
        awsFull = { places: held.size, retryAtMs: performance.now() + AWS_FULL_RETRY_MS };
        yield* Effect.logWarning("t4 session box: AWS allows no more machines now", {
          boxId,
          running: held.size,
          maxRunning: getConfig().maxRunning,
        });
      }),
    );

  const slotGaveUpError = (boxId: string) =>
    new T4SessionBoxError({
      operation: "wait-slot",
      boxId,
      reason: `maxRunning cap (${getConfig().maxRunning}) reached and no idle box freed in time`,
    });

  /** Callers past their minute give up. A box nobody waits for any more leaves the queue. */
  const dropSlotWaiters = Effect.gen(function* () {
    const nowMs = performance.now();
    for (const waiter of slotWaiters.slice()) {
      for (const caller of waiter.entry.callers) {
        if (caller.waitUntilFree) continue;
        if (nowMs - Math.max(caller.sinceMs, waiter.sinceMs) < slotWaitTimeoutMs) continue;
        waiter.entry.callers.delete(caller);
        yield* Deferred.fail(caller.gaveUp, slotGaveUpError(waiter.boxId));
      }
      if (waiter.entry.callers.size > 0 || !slotWaiters.includes(waiter)) continue;
      // In one step, so a caller that comes now starts a wake of its own.
      leaveSlotQueue(waiter);
      if (inFlightWakes.get(waiter.boxId) === waiter.entry) inFlightWakes.delete(waiter.boxId);
      yield* Deferred.fail(waiter.place, slotGaveUpError(waiter.boxId));
    }
  });

  /** In real time: a place has to come as fast when the clock of a test stands still. */
  const slotPollPause = Effect.promise(() => NodeTimersPromises.setTimeout(slotPollIntervalMs));

  const queueStops = new Set<string>();
  const queueStopTriedAtMs = new Map<string, number>();

  /**
   * Stops a box without work before its idle time is over. Every check of a normal stop holds, and
   * an open terminal keeps the box too. The agent of a finished turn stays open for a while and would
   * keep the box, so T3 closes it first, when the box has nothing else to do.
   */
  const stopIdleBoxForSlotQueue = Effect.fn("T4SessionBoxManager.stopIdleBoxForSlotQueue")(
    function* (box: T4SessionBoxRow, idleBeforeMs: number) {
      if ((activeRefCounts.get(box.boxId) ?? 0) > 0) {
        const target = buildTarget(box);
        if (target === null) return { ok: false, reason: "no_address" } as const;
        if (yield* isAnyBoxThreadActive(box)) {
          return { ok: false, reason: "thread_active" } as const;
        }
        const work = yield* askBoxWork(box, target);
        if (work !== null) return { ok: false, reason: work } as const;
        yield* closeIdleAgents(box.boxId);
        // Its process ends a moment after T3 let go of it.
        for (let round = 0; round < 10 && (activeRefCounts.get(box.boxId) ?? 0) > 0; round += 1) {
          yield* slotPollPause;
        }
      }
      return yield* stopBox(box.boxId, { idleBeforeMs });
    },
  );

  /** While sessions wait, stops the boxes that were idle longest: as many as are missing, 8 at once. */
  const stopIdleBoxesForSlotQueue = Effect.gen(function* () {
    const missing = Math.min(slotWaiters.length, stopConcurrency) - stoppingBoxes.size;
    const wanted = missing - [...queueStops].filter((boxId) => !stoppingBoxes.has(boxId)).length;
    if (wanted <= 0) return;
    const nowMs = yield* Clock.currentTimeMillis;
    const idleBeforeMs = nowMs - Math.min(QUEUE_STOP_IDLE_MS, getConfig().idleMinutes * 60_000);
    const triedBeforeMs = performance.now() - QUEUE_STOP_RETRY_MS;
    for (const [boxId, triedAtMs] of queueStopTriedAtMs) {
      if (triedAtMs <= triedBeforeMs) queueStopTriedAtMs.delete(boxId);
    }
    const idle = (yield* store.listByState(["running"]))
      .filter(
        ({ boxId, lastActiveAt }) =>
          Date.parse(lastActiveAt) <= idleBeforeMs &&
          !stoppingBoxes.has(boxId) &&
          !queueStops.has(boxId) &&
          !wakingBoxCounts.has(boxId) &&
          !activePtysByBox.has(boxId) &&
          !queueStopTriedAtMs.has(boxId),
      )
      .toSorted((a, b) => a.lastActiveAt.localeCompare(b.lastActiveAt));
    for (const box of idle.slice(0, wanted)) {
      queueStops.add(box.boxId);
      queueStopTriedAtMs.set(box.boxId, performance.now());
      yield* stopSlots.withPermit(stopIdleBoxForSlotQueue(box, idleBeforeMs)).pipe(
        Effect.tap((outcome) =>
          Effect.logInfo("t4 session box asked to stop for a waiting session", {
            boxId: box.boxId,
            threadId: box.threadId,
            idleMinutes: Math.floor((nowMs - Date.parse(box.lastActiveAt)) / 60_000),
            stopped: outcome.ok,
            ...(outcome.ok ? {} : { reason: outcome.reason }),
          }),
        ),
        Effect.ensuring(Effect.sync(() => queueStops.delete(box.boxId))),
        Effect.ignoreCause({ log: true }),
        Effect.forkIn(managerScope),
      );
    }
  });

  const keepSlotQueue = Effect.gen(function* () {
    while (true) {
      yield* dropSlotWaiters.pipe(
        Effect.andThen(handOutRunningSlots),
        Effect.andThen(stopIdleBoxesForSlotQueue),
        Effect.ignoreCause({ log: true }),
      );
      // Read and cleared in one step: a box that queues after this starts a new keeper.
      if (slotWaiters.length === 0) {
        slotKeeperRunning = false;
        return;
      }
      yield* slotPollPause;
    }
  });

  const waitForRunningSlot = Effect.fn("T4SessionBoxManager.waitForRunningSlot")(function* (
    boxId: string,
    entry: InFlightWake,
    refusedByAws: boolean,
    onStatus: (status: string) => Effect.Effect<void>,
  ) {
    const waiter: SlotWaiter = {
      boxId,
      entry,
      sinceMs: performance.now(),
      place: yield* Deferred.make<void, T4SessionBoxError>(),
    };
    // Refused after its turn came, so it is next again.
    if (refusedByAws) slotWaiters.unshift(waiter);
    else slotWaiters.push(waiter);
    yield* Effect.gen(function* () {
      const held = yield* handOutRunningSlots;
      if (!Deferred.isDoneUnsafe(waiter.place)) {
        const maxRunning = runningPlaces();
        yield* Effect.logInfo("t4 session box at maxRunning cap", {
          boxId,
          running: held,
          maxRunning,
          waiting: slotWaiters.length,
        });
        yield* onStatus(
          `Waiting for a free session box slot (${held ?? "?"}/${maxRunning} running)`,
        );
        if (!slotKeeperRunning) {
          slotKeeperRunning = true;
          yield* keepSlotQueue.pipe(Effect.forkIn(managerScope));
        }
      }
      yield* Deferred.await(waiter.place);
    }).pipe(Effect.ensuring(Effect.sync(() => leaveSlotQueue(waiter))));
  });

  /**
   * Packs groups of files, in order, into one archive of at most `maxBytes`. A group that does not
   * fit is left out whole, or with `split` gives its smallest files that fit.
   */
  const packFileGroups = async (input: {
    readonly root: string;
    readonly groups: ReadonlyArray<ReadonlyArray<HomeFileEntry>>;
    readonly maxBytes: number;
    readonly split: { readonly maxTries: number } | null;
  }): Promise<{
    readonly bytes: Buffer | null;
    readonly keptCount: number;
    readonly overflow: ReadonlyArray<HomeFileEntry>;
  }> => {
    const { root, groups, maxBytes, split } = input;
    const all = groups.flat();
    const pack = async (files: ReadonlyArray<HomeFileEntry>): Promise<Buffer | null> => {
      if (files.length === 0) return null;
      const listPath = NodePath.join(
        NodeOS.tmpdir(),
        `t4-bundle-list-${process.pid}-${NodeCrypto.randomBytes(6).toString("hex")}.lst`,
      );
      try {
        await NodeFSP.writeFile(listPath, `${files.map((file) => file.rel).join("\0")}\0`, {
          mode: 0o600,
        });
        return await createTarZstOrGz(
          ["-C", root, "--no-recursion", "--null", "-T", listPath],
          maxBytes,
        );
      } finally {
        await NodeFSP.rm(listPath, { force: true }).catch(() => undefined);
      }
    };

    try {
      if (maxBytes <= 0) return { bytes: null, keptCount: 0, overflow: all };
      const everything = await pack(all);
      if (everything !== null) return { bytes: everything, keptCount: all.length, overflow: [] };

      const kept: Array<HomeFileEntry> = [];
      const overflow: Array<HomeFileEntry> = [];
      let bytes: Buffer | null = null;
      for (const group of groups) {
        // Everything together was refused just above.
        const isEverything = kept.length + group.length === all.length;
        const whole = isEverything ? null : await pack([...kept, ...group]);
        if (whole !== null) {
          kept.push(...group);
          bytes = whole;
          continue;
        }
        if (split === null) {
          overflow.push(...group);
          continue;
        }
        const smallestFirst = group.toSorted(
          (a, b) => a.size - b.size || a.rel.localeCompare(b.rel),
        );
        let fits = 0;
        let tooMany = smallestFirst.length;
        let next = countFittingUncompressed(smallestFirst, maxBytes);
        for (let tries = 0; tries < split.maxTries && tooMany - fits > 1; tries += 1) {
          if (next <= fits || next >= tooMany) next = Math.floor((fits + tooMany) / 2);
          const candidate = await pack([...kept, ...smallestFirst.slice(0, next)]);
          if (candidate === null) tooMany = next;
          else {
            fits = next;
            bytes = candidate;
          }
          next = 0;
        }
        kept.push(...smallestFirst.slice(0, fits));
        overflow.push(...smallestFirst.slice(fits));
      }
      return { bytes, keptCount: kept.length, overflow };
    } catch {
      return { bytes: null, keptCount: 0, overflow: all };
    }
  };

  interface FileGroups {
    readonly groups: ReadonlyArray<ReadonlyArray<HomeFileEntry>>;
    /** The folders and single files the groups take whole. */
    readonly covered: ReadonlyArray<string>;
  }
  const NO_GROUPS: FileGroups = { groups: [], covered: [] };

  /**
   * AI-944: what the session had on its last disk, or has not got on this one yet, besides the files
   * in `covered`. A box starts without them when the lists cannot be read (`isComplete` is false).
   */
  const findListedFiles = Effect.fn("T4SessionBoxManager.findListedFiles")(function* (
    box: T4SessionBoxRow,
    input: Pick<FindHomeFiles, "disk" | "artifactsUnfinished" | "covered">,
  ) {
    const { boxId, instanceId } = box;
    const earlierBoxIds = yield* earlierBoxIdsOf(box);
    const found = yield* Effect.tryPromise({
      try: () => boxFiles.findListed({ boxId, instanceId, earlierBoxIds, ...input }),
      catch: (cause) =>
        new T4SessionBoxError({
          operation: "find-listed-files",
          boxId,
          reason: cause instanceof Error ? cause.message : String(cause),
          cause,
        }),
    }).pipe(
      Effect.timeout(HOME_FILE_LIST_MAX_MS),
      Effect.tapError((cause) =>
        Effect.logWarning("t4 session box starts without the files of its list", { boxId, cause }),
      ),
      Effect.orElseSucceed(() => null),
    );
    const last = (files: FoundHomeFiles["private"]): ReadonlyArray<HomeFileEntry> =>
      files.map((file) => ({ ...file, isLast: true }));
    return {
      private: last(found?.private ?? []),
      artifacts: last(found?.artifacts ?? []),
      isComplete: found !== null,
    };
  });

  /** The ~/artifacts files a box's threads work with: review records first, then issue folders. */
  const collectArtifactGroups = async (
    box: T4SessionBoxRow,
    threadIds: ReadonlyArray<string>,
    linkedIssueIds: ReadonlyArray<string>,
  ): Promise<FileGroups> => {
    const covered: Array<string> = [];
    const artifactsRoot = NodePath.join(homeDir, "artifacts");
    const cachedGitStatusBranch = parseValidBranchFromGitStatusJson(box.cachedGitStatusJson);
    const issueIds = extractDistinctIssueIds([
      ...linkedIssueIds,
      cachedGitStatusBranch,
      box.branch,
      NodePath.basename(box.worktreePath),
    ]);
    const isRealDir = async (dirPath: string): Promise<boolean> => {
      try {
        return (await NodeFS.promises.lstat(dirPath)).isDirectory();
      } catch {
        return false;
      }
    };

    const orderedIssueFolders: Array<string> = [];
    if (issueIds.length > 0) {
      let rootEntries: Array<NodeFS.Dirent>;
      try {
        rootEntries = await NodeFS.promises.readdir(artifactsRoot, { withFileTypes: true });
      } catch {
        rootEntries = [];
      }
      const issueIdSet = new Set(issueIds);
      const dirsByUpperIssueId = new Map<string, Array<string>>();
      for (const entry of rootEntries) {
        if (entry.isSymbolicLink() || isUnsafeArtifactSegment(entry.name)) continue;
        // The name first: thousands of other issues' folders lie here, and each look at the disk waits
        // for T3's busy thread (AI-893).
        const upperKey = entry.name.toUpperCase();
        if (!issueIdSet.has(upperKey)) continue;
        if (!(await isRealDir(NodePath.join(artifactsRoot, entry.name)))) continue;
        const bucket = dirsByUpperIssueId.get(upperKey);
        if (bucket === undefined) {
          dirsByUpperIssueId.set(upperKey, [entry.name]);
        } else {
          bucket.push(entry.name);
        }
      }
      const seenFolders = new Set<string>();
      for (const issueId of issueIds) {
        const upper = issueId.toUpperCase();
        const lower = issueId.toLowerCase();
        const candidates = dirsByUpperIssueId.get(upper);
        if (candidates === undefined) continue;
        // Order lowercase first so ui-proof screenshots get priority if the bundle cap skips folders.
        const rank = (name: string): number => (name === lower ? 0 : name === upper ? 1 : 2);
        const matchingFolders = candidates.toSorted(
          (a, b) => rank(a) - rank(b) || a.localeCompare(b),
        );
        for (const folderName of matchingFolders) {
          if (seenFolders.has(folderName)) continue;
          seenFolders.add(folderName);
          orderedIssueFolders.push(folderName);
        }
      }
    }

    // Priority #0: tiny review-gate mirrors and bounded 2-level proof verdicts always bundle first
    // so an oversized issue folder (>50 MiB video/logs) can never drop review records.
    const priority0Set = new Set<string>();
    const priority0Files: Array<HomeFileEntry> = [];
    const pushPriority0 = (file: HomeFileEntry) => {
      if (!priority0Set.has(file.rel)) {
        priority0Set.add(file.rel);
        priority0Files.push(file);
      }
    };

    const gatesRoot = NodePath.join(artifactsRoot, "t4-review-gates");
    if (await isRealDir(gatesRoot)) {
      const worktreeCandidates = new Set<string>();
      if (box.worktreePath) {
        worktreeCandidates.add(box.worktreePath);
        const resolvedWorktree = NodePath.resolve(box.worktreePath);
        worktreeCandidates.add(resolvedWorktree);
        try {
          worktreeCandidates.add(await NodeFS.promises.realpath(resolvedWorktree));
        } catch {
          // Worktree may not exist locally (e.g., already migrated/removed or test fixture).
        }
      }
      for (const wt of worktreeCandidates) {
        const wtDir = `t4-review-gates/wt-${sha256Hex(wt).slice(0, 16)}`;
        covered.push(wtDir);
        for (const file of await collectSafeFiles(ARTIFACTS_FOLDER, artifactsRoot, wtDir)) {
          pushPriority0(file);
        }
      }
      for (const tid of threadIds) {
        const thDir = `t4-review-gates/th-${sha256Hex(tid).slice(0, 16)}`;
        covered.push(thDir);
        for (const file of await collectSafeFiles(ARTIFACTS_FOLDER, artifactsRoot, thDir)) {
          pushPriority0(file);
        }
      }
    }

    const proofSubdirs = [
      "code-proof",
      "ai-proof",
      "plan-proof",
      "prod-proof",
      "comms-proof",
      "proof",
    ] as const;
    const issueGroups: Array<ReadonlyArray<HomeFileEntry>> = [];
    for (const folderName of orderedIssueFolders) {
      const files = await collectSafeFiles(ARTIFACTS_FOLDER, artifactsRoot, folderName);
      issueGroups.push(files);
      for (const proofSubdir of proofSubdirs) {
        for (const file of files) {
          const [, subdir, , metaFile, ...deeper] = file.rel.split("/");
          if (
            subdir === proofSubdir &&
            (metaFile === "review.json" || metaFile === "summary.json") &&
            deeper.length === 0
          ) {
            pushPriority0(file);
          }
        }
      }
    }

    const groups = [
      priority0Files,
      ...issueGroups.map((files) => files.filter((file) => !priority0Set.has(file.rel))),
    ];
    return {
      groups: groups.filter((group) => group.length > 0),
      covered: [...covered, ...orderedIssueFolders],
    };
  };

  const collectArtifactGroupsForBox = Effect.fn("T4SessionBoxManager.collectArtifactGroupsForBox")(
    function* (box: T4SessionBoxRow) {
      const threadIds = [
        ...new Set(
          [box.threadId, ...parseAttachedThreadsJson(box.attachedThreadsJson)]
            .map((id) => id.trim())
            .filter((id) => id.length > 0),
        ),
      ];
      const linkedIssueIds = yield* store
        .listLinkedIssuesForThreads(threadIds)
        .pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<string>));
      return yield* Effect.promise(() => collectArtifactGroups(box, threadIds, linkedIssueIds));
    },
  );

  const logTakenPlaces = (box: T4SessionBoxRow, folder: string, taken: NotedNames) =>
    taken.count === 0
      ? Effect.void
      : Effect.logInfo("t4 session box keeps its own links and files where mserv has other files", {
          boxId: box.boxId,
          folder,
          ...taken,
        });

  /**
   * A new disk gets the smallest files of a folder over the budget, and the rest (`overflow`) after
   * bootstrap. An existing disk has most of it, so a folder whose missing files do not fit is left out.
   */
  const collectArtifactsBundle = Effect.fn("T4SessionBoxManager.collectArtifactsBundle")(function* (
    box: T4SessionBoxRow,
    target: SessionBoxTarget,
    disk: BootstrapDisk,
    collected: ReadonlyArray<ReadonlyArray<HomeFileEntry>>,
  ) {
    let groups = collected;
    if (disk !== "new" && groups.length > 0) {
      const files = groups.flat();
      const wanted = yield* Effect.tryPromise({
        try: (signal) => artifactsToUnpack({ target, files, disk, signal }),
        catch: (cause) =>
          new T4SessionBoxError({
            operation: "bootstrap-artifacts-list",
            boxId: box.boxId,
            reason: cause instanceof Error ? cause.message : String(cause),
            cause,
          }),
      }).pipe(
        Effect.tap(({ taken }) => logTakenPlaces(box, "~/artifacts", taken)),
        Effect.map((found) => new Set(found.files.map((file) => file.rel))),
        Effect.tapError((cause) =>
          Effect.logWarning(
            "t4 session box could not list its ~/artifacts before a wake; its own files stay as they are",
            { boxId: box.boxId, cause },
          ),
        ),
        Effect.orElseSucceed(() => new Set<string>()),
      );
      groups = groups
        .map((group) => group.filter((file) => wanted.has(file.rel)))
        .filter((group) => group.length > 0);
    }
    if (groups.length === 0) return { bundleB64: undefined, overflow: [] };
    const packed = yield* Effect.promise(() =>
      packFileGroups({
        root: NodePath.join(homeDir, "artifacts"),
        groups,
        maxBytes: maxArtifactsBundleBytes,
        split: disk === "new" ? { maxTries: ARTIFACTS_BUNDLE_SPLIT_TRIES } : null,
      }),
    );
    return {
      bundleB64: packed.bytes?.toString("base64"),
      overflow: disk === "new" ? packed.overflow : [],
    };
  });

  /** The ~/private files a box's threads work with: a folder and single files for each issue. */
  const collectPrivateGroups = async (
    box: T4SessionBoxRow,
    linkedIssueIds: ReadonlyArray<string>,
  ): Promise<FileGroups> => {
    const privateRoot = NodePath.join(homeDir, "private");
    let rootStat: NodeFS.Stats;
    try {
      rootStat = await NodeFS.promises.lstat(privateRoot);
    } catch {
      return NO_GROUPS;
    }
    if (rootStat.isSymbolicLink() || !rootStat.isDirectory()) {
      return NO_GROUPS;
    }

    const cachedGitStatusBranch = parseValidBranchFromGitStatusJson(box.cachedGitStatusJson);
    const issueIds = extractDistinctIssueIds([
      ...linkedIssueIds,
      cachedGitStatusBranch,
      box.branch,
      NodePath.basename(box.worktreePath),
    ]);
    if (issueIds.length === 0) {
      return NO_GROUPS;
    }
    const issueIdSet = new Set(issueIds);

    let rootEntries: Array<NodeFS.Dirent>;
    try {
      rootEntries = await NodeFS.promises.readdir(privateRoot, { withFileTypes: true });
    } catch {
      return NO_GROUPS;
    }

    const dirsByUpperIssueId = new Map<string, Array<string>>();
    const rootFilesByUpperIssueId = new Map<string, Array<HomeFileEntry>>();
    for (const entry of rootEntries) {
      if (entry.isSymbolicLink() || isUnsafePrivateSegment(entry.name)) continue;
      // The name first, as for ~/artifacts above: `USA-1`, `USA-1-notes.md` or `USA-1.json`.
      const upperKey = /^([A-Za-z]+-\d+)(?:[-.]|$)/.exec(entry.name)?.[1]?.toUpperCase();
      if (upperKey === undefined || !issueIdSet.has(upperKey)) continue;
      const full = NodePath.join(privateRoot, entry.name);
      let st: NodeFS.Stats;
      try {
        st = await NodeFS.promises.lstat(full);
      } catch {
        continue;
      }
      if (st.isSymbolicLink()) continue;
      if (st.isDirectory()) {
        if (isExcludedPrivateDirSegment(entry.name)) continue;
        if (entry.name.toUpperCase() !== upperKey) continue;
        const bucket = dirsByUpperIssueId.get(upperKey);
        if (bucket === undefined) dirsByUpperIssueId.set(upperKey, [entry.name]);
        else bucket.push(entry.name);
      } else if (st.isFile()) {
        if (entry.name.toUpperCase() === upperKey) continue;
        if (normalizeSafePrivateRelPath(entry.name) === null) continue;
        const bucket = rootFilesByUpperIssueId.get(upperKey);
        const item: HomeFileEntry = { rel: entry.name, size: st.size, mtimeMs: st.mtimeMs };
        if (bucket === undefined) rootFilesByUpperIssueId.set(upperKey, [item]);
        else bucket.push(item);
      }
    }

    const groups: Array<ReadonlyArray<HomeFileEntry>> = [];
    const seenFolders = new Set<string>();
    for (const issueId of issueIds) {
      const upper = issueId.toUpperCase();
      const lower = issueId.toLowerCase();
      const folderCandidates = dirsByUpperIssueId.get(upper);
      if (folderCandidates !== undefined) {
        const rank = (name: string): number => (name === lower ? 0 : name === upper ? 1 : 2);
        const sortedFolders = folderCandidates.toSorted(
          (a, b) => rank(a) - rank(b) || a.localeCompare(b),
        );
        for (const folderName of sortedFolders) {
          if (seenFolders.has(folderName)) continue;
          seenFolders.add(folderName);
          const files = await collectSafeFiles(PRIVATE_FOLDER, privateRoot, folderName);
          if (files.length > 0) groups.push(files);
        }
      }
      const rootFiles = rootFilesByUpperIssueId.get(upper);
      if (rootFiles !== undefined && rootFiles.length > 0) {
        groups.push(rootFiles.toSorted((a, b) => a.rel.localeCompare(b.rel)));
      }
    }

    const rootFiles = [...rootFilesByUpperIssueId.values()].flat();
    return { groups, covered: [...seenFolders, ...rootFiles.map(({ rel }) => rel)] };
  };

  const collectPrivateGroupsForBox = Effect.fn("T4SessionBoxManager.collectPrivateGroupsForBox")(
    function* (box: T4SessionBoxRow) {
      const threadIds = [
        ...new Set(
          [box.threadId, ...parseAttachedThreadsJson(box.attachedThreadsJson)]
            .map((id) => id.trim())
            .filter((id) => id.length > 0),
        ),
      ];
      const linkedIssueIds = yield* store
        .listLinkedIssuesForThreads(threadIds)
        .pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<string>));
      return yield* Effect.promise(() => collectPrivateGroups(box, linkedIssueIds));
    },
  );

  /** For a new disk. Files that do not fit (`overflow`) follow as one streamed archive after bootstrap. */
  const collectPrivateBundleB64 = Effect.fn("T4SessionBoxManager.collectPrivateBundleB64")(
    function* (
      box: T4SessionBoxRow,
      maxBytes: number,
      groups: ReadonlyArray<ReadonlyArray<HomeFileEntry>>,
    ) {
      if (groups.length === 0) return { bundleB64: undefined, overflow: [] };
      const packed = yield* Effect.promise(() =>
        packFileGroups({
          root: NodePath.join(homeDir, "private"),
          groups,
          maxBytes,
          split: { maxTries: Number.POSITIVE_INFINITY },
        }),
      );
      if (packed.overflow.length > 0) {
        yield* Effect.logInfo(
          "t4 session box sends ~/private files over the bundle budget after bootstrap",
          {
            boxId: box.boxId,
            maxBytes,
            keptCount: packed.keptCount,
            overflowCount: packed.overflow.length,
            overflow: packed.overflow.slice(0, 20).map((file) => file.rel),
          },
        );
      }
      return { bundleB64: packed.bytes?.toString("base64"), overflow: packed.overflow };
    },
  );

  /** Puts the ~/private files the box lacks or has older on it; logs what could not be sent. */
  const restorePrivate = Effect.fn("T4SessionBoxManager.restorePrivate")(function* (
    box: T4SessionBoxRow,
    target: SessionBoxTarget,
    files: ReadonlyArray<HomeFileEntry>,
    disk: BootstrapDisk,
  ) {
    if (files.length === 0 || restoringPrivateBoxes.has(box.boxId)) return;
    restoringPrivateBoxes.add(box.boxId);
    yield* Effect.tryPromise({
      try: (signal) =>
        restorePrivateFiles({
          target,
          homeDir,
          files,
          disk,
          // The box sends these back in its next round, and that is not a change made on it either.
          onPlacing: (rels, when) => boxFiles.placing(box.boxId, rels, when),
          signal,
        }),
      catch: (cause) =>
        new T4SessionBoxError({
          operation: "private-restore",
          boxId: box.boxId,
          reason: cause instanceof Error ? cause.message : String(cause),
          cause,
        }),
    }).pipe(
      Effect.retry({ times: 1 }),
      Effect.tap(({ taken }) => logTakenPlaces(box, "~/private", taken)),
      Effect.tap(({ sent, noRoom }) =>
        noRoom > 0
          ? Effect.logWarning("t4 session box has no room for some ~/private files", {
              boxId: box.boxId,
              sent,
              noRoom,
            })
          : Effect.logInfo("t4 session box restored the ~/private files it lacked", {
              boxId: box.boxId,
              sent,
            }),
      ),
      Effect.tapError((cause) =>
        Effect.logWarning("t4 session box failed to restore ~/private files", {
          boxId: box.boxId,
          files: files.length,
          cause,
        }),
      ),
      Effect.ignore,
      Effect.ensuring(Effect.sync(() => restoringPrivateBoxes.delete(box.boxId))),
    );
  });

  const setArtifactsRestorePending = (boxId: string, artifactsRestorePending: boolean) =>
    withBoxMetaLock(
      boxId,
      Effect.gen(function* () {
        const latest = yield* getBoxById(boxId);
        if (latest === null || latest.state === "terminated") return;
        const meta = parseSessionMetadataJson(latest.sessionMetadataJson);
        if ((meta.artifactsRestorePending === true) === artifactsRestorePending) return;
        yield* store
          .updateBox(boxId, {
            sessionMetadataJson: mergeHomeFolderFlags(latest.sessionMetadataJson, latest.threadId, {
              artifactsRestorePending,
            }),
            updatedAt: yield* nowIso,
          })
          .pipe(Effect.ignore);
      }),
    );

  /**
   * Sends the ~/artifacts files a new disk's bundle had no room for. The pending mark stays until
   * all of them arrived, so a box that stops first gets the rest when it wakes.
   */
  const restoreArtifactOverflow = Effect.fn("T4SessionBoxManager.restoreArtifactOverflow")(
    function* (
      box: T4SessionBoxRow,
      target: SessionBoxTarget,
      files: ReadonlyArray<HomeFileEntry>,
    ) {
      if (restoringArtifactBoxes.has(box.boxId)) return;
      restoringArtifactBoxes.add(box.boxId);
      const startedAt = performance.now();
      yield* Effect.tryPromise({
        try: (signal) =>
          restoreArtifactFiles({
            target,
            homeDir,
            files,
            maxBytes: maxArtifactsRestoreBytes,
            maxFiles: MAX_ARTIFACTS_RESTORE_FILES,
            shouldStop: () => stoppingBoxes.has(box.boxId),
            signal,
          }),
        catch: (cause) =>
          new T4SessionBoxError({
            operation: "artifacts-restore",
            boxId: box.boxId,
            reason: cause instanceof Error ? cause.message : String(cause),
            cause,
          }),
      }).pipe(
        Effect.tap((result) =>
          Effect.gen(function* () {
            const incomplete = result.failed.count > 0 || result.leftBehind > 0;
            yield* (incomplete ? Effect.logWarning : Effect.logInfo)(
              "t4 session box restored large ~/artifacts files",
              {
                boxId: box.boxId,
                ...result,
                durationMs: Math.round(performance.now() - startedAt),
              },
            );
            if (result.failed.count === 0) yield* setArtifactsRestorePending(box.boxId, false);
          }),
        ),
        Effect.tapError((cause) =>
          Effect.logWarning(
            "t4 session box stopped restoring large ~/artifacts files; the next wake carries on",
            { boxId: box.boxId, files: files.length, cause },
          ),
        ),
        Effect.ignore,
        Effect.ensuring(Effect.sync(() => restoringArtifactBoxes.delete(box.boxId))),
      );
    },
  );

  const collectDefaultsBundle = async (): Promise<{
    readonly defaultsBundleB64: string;
    readonly defaultsHash: string;
  } | null> => {
    const defaultsDir = env.T4_DEFAULTS_DIR?.trim() || "/defaults";
    const fingerprint = await computeDefaultsFingerprint(defaultsDir);
    if (fingerprint === null) return null;
    if (
      cachedDefaultsBundle !== null &&
      cachedDefaultsBundle.dir === defaultsDir &&
      cachedDefaultsBundle.fingerprint === fingerprint
    ) {
      return {
        defaultsBundleB64: cachedDefaultsBundle.defaultsBundleB64,
        defaultsHash: cachedDefaultsBundle.defaultsHash,
      };
    }
    const bytes = await createTarZstOrGz(
      [
        "-C",
        defaultsDir,
        "--exclude=.git",
        "--exclude=./.git",
        "--exclude=__pycache__",
        "--exclude=.env",
        "--exclude=./.env",
        "--exclude=.env.*",
        "--exclude=./.env.*",
        "--exclude=private/plaud",
        "--exclude=./private/plaud",
        "--exclude=private/plaud/*",
        "--exclude=./private/plaud/*",
        ".",
      ],
      MAX_BUNDLE_BYTES,
    );
    if (bytes === null) return null;
    const defaultsHash = sha256Hex(bytes);
    const defaultsBundleB64 = bytes.toString("base64");
    cachedDefaultsBundle = { dir: defaultsDir, fingerprint, defaultsBundleB64, defaultsHash };
    return { defaultsBundleB64, defaultsHash };
  };

  const buildClientBundle = async (): Promise<
    | { readonly kind: "ok"; readonly clientBundleB64: string }
    | { readonly kind: "empty" }
    | {
        readonly kind: "error";
        readonly clientDir: string;
        readonly reason: "too_large" | "failed";
      }
  > => {
    const clientDir = options.clientDir?.trim() || env.T4_CLIENT_DIR?.trim() || "/client";
    const entries = collectSafeClientBundleEntries(clientDir);
    if (entries === null) {
      cachedClientBundle = null;
      return { kind: "empty" };
    }
    if (
      cachedClientBundle !== null &&
      cachedClientBundle.dir === clientDir &&
      cachedClientBundle.fingerprint === entries.fingerprint
    ) {
      return { kind: "ok", clientBundleB64: cachedClientBundle.clientBundleB64 };
    }
    const archived = await runTarArchive(
      ["-czf", "-", "-C", clientDir, "--no-recursion", "--", ...entries.relPaths],
      MAX_BUNDLE_BYTES,
    );
    if (!archived.ok) {
      return { kind: "error", clientDir, reason: archived.reason };
    }
    const clientBundleB64 = archived.bytes.toString("base64");
    cachedClientBundle = {
      dir: clientDir,
      fingerprint: entries.fingerprint,
      clientBundleB64,
    };
    return { kind: "ok", clientBundleB64 };
  };

  const syncDefaultsToRunningBoxes: T4SessionBoxManager["Service"]["syncDefaultsToRunningBoxes"] =
    Effect.fn("T4SessionBoxManager.syncDefaultsToRunningBoxes")(function* () {
      const running = yield* store
        .listByState(["running"])
        .pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<T4SessionBoxRow>));
      if (running.length === 0) return 0;
      const defaultsBundle = yield* Effect.promise(() => collectDefaultsBundle());
      const clientBundle = yield* Effect.promise(() => buildClientBundle());
      const bundles: Array<Omit<SessionBoxFolderBundle, "archive"> & { readonly b64: string }> = [];
      if (defaultsBundle !== null) {
        const { defaultsHash, defaultsBundleB64 } = defaultsBundle;
        bundles.push({ folder: "defaults", version: defaultsHash, b64: defaultsBundleB64 });
      }
      if (clientBundle.kind === "ok") {
        const b64 = clientBundle.clientBundleB64;
        bundles.push({ folder: "client", version: sha256Hex(b64), b64 });
      }
      // Send only what two looks in a row agree on: the first may be in the middle of a `git pull`.
      const version = bundles.map((bundle) => bundle.version).join(":");
      const settled = version === lastSeenDefaultsVersion;
      lastSeenDefaultsVersion = version;
      if (!settled || bundles.length === 0) return 0;

      const nowMs = yield* Clock.currentTimeMillis;
      const due = running.flatMap((box) => {
        const key = `${bootstrapCompletionsByBox.get(box.boxId) ?? 0}:${version}`;
        const last = defaultsSyncByBox.get(box.boxId);
        return last?.key === key && nowMs < last.retryAtMs ? [] : [{ box, key }];
      });
      if (due.length === 0) return 0;
      const decoded = bundles.map(({ b64, ...bundle }) => ({
        ...bundle,
        archive: Buffer.from(b64, "base64"),
      }));
      const outcomes = yield* Effect.forEach(
        due,
        ({ box, key }) =>
          Effect.gen(function* () {
            const target = targetForRunningBox(box);
            if (target === null) return false;
            const sent = yield* Effect.tryPromise({
              try: () => sendChangedFolders(target, decoded),
              catch: (cause) =>
                new T4SessionBoxError({
                  operation: "defaults-sync",
                  boxId: box.boxId,
                  reason: cause instanceof Error ? cause.message : String(cause),
                  cause,
                }),
            }).pipe(
              Effect.tapError((cause) =>
                Effect.logWarning("t4 session box did not get the changed /defaults or /client", {
                  boxId: box.boxId,
                  cause,
                }),
              ),
              Effect.orElseSucceed(() => null),
            );
            defaultsSyncByBox.set(box.boxId, {
              key,
              retryAtMs:
                sent === null
                  ? (yield* Clock.currentTimeMillis) + DEFAULTS_SYNC_RETRY_MS
                  : Number.POSITIVE_INFINITY,
            });
            return sent !== null && sent.length > 0;
          }),
        { concurrency: DEFAULTS_SYNC_CONCURRENCY },
      );
      const updated = outcomes.filter(Boolean).length;
      if (updated > 0) {
        yield* Effect.logInfo("t4 session boxes got the changed /defaults or /client", {
          updated,
          looked: due.length,
        });
      }
      return updated;
    });

  const bootstrapTarget = Effect.fn("T4SessionBoxManager.bootstrapTarget")(function* (
    box: T4SessionBoxRow,
    target: SessionBoxTarget,
    opts: {
      readonly hydrateSnapshot: boolean;
      readonly disk: BootstrapDisk;
      readonly includeArtifactsBundle?: boolean;
    },
  ) {
    const cfg = getConfig();
    let snapshotB64: string | undefined;
    if (opts.hydrateSnapshot && box.snapshotPath && box.snapshotSha256) {
      const bytes = yield* Effect.tryPromise({
        try: async () => {
          const raw = await NodeFS.promises.readFile(box.snapshotPath!);
          const actual = sha256Hex(raw);
          if (actual !== box.snapshotSha256) {
            throw new Error(
              `snapshot sha256 mismatch before hydrate (${actual} !== ${box.snapshotSha256})`,
            );
          }
          return raw;
        },
        catch: (cause) =>
          new T4SessionBoxError({
            operation: "bootstrap-snapshot",
            boxId: box.boxId,
            reason: cause instanceof Error ? cause.message : "snapshot unreadable",
            cause,
          }),
      });
      snapshotB64 = bytes.toString("base64");
    }

    const isNewDisk = opts.disk === "new";
    const includesBundles = opts.includeArtifactsBundle !== false;
    const artifactGroups = includesBundles ? yield* collectArtifactGroupsForBox(box) : NO_GROUPS;
    const privateGroups =
      includesBundles && isNewDisk ? yield* collectPrivateGroupsForBox(box) : NO_GROUPS;
    const listedForNewDisk =
      includesBundles && isNewDisk
        ? yield* findListedFiles(box, {
            disk: "new",
            artifactsUnfinished: true,
            covered: { private: privateGroups.covered, artifacts: artifactGroups.covered },
          })
        : { private: [], artifacts: [], isComplete: true };
    const withListed = (
      { groups }: FileGroups,
      listed: ReadonlyArray<HomeFileEntry>,
    ): FileGroups["groups"] => (listed.length === 0 ? groups : [...groups, listed]);
    const artifactsBundle = includesBundles
      ? yield* collectArtifactsBundle(
          box,
          target,
          opts.disk,
          withListed(artifactGroups, listedForNewDisk.artifacts),
        )
      : { bundleB64: undefined, overflow: [] };
    const artifactsBundleB64 = artifactsBundle.bundleB64;
    const defaultsBundle = yield* Effect.promise(() => collectDefaultsBundle());
    const clientBundleOutcome = yield* Effect.promise(() => buildClientBundle());
    let clientBundleB64: string | null = null;
    if (clientBundleOutcome.kind === "ok") {
      clientBundleB64 = clientBundleOutcome.clientBundleB64;
    } else if (clientBundleOutcome.kind === "error") {
      yield* Effect.logWarning("t4 session box failed to build /client overlay bundle", {
        boxId: box.boxId,
        clientDir: clientBundleOutcome.clientDir,
        reason: clientBundleOutcome.reason,
      });
    }
    let privateBundleB64: string | undefined;
    let privateOverflow: ReadonlyArray<HomeFileEntry> = [];
    if (includesBundles && isNewDisk) {
      const otherBundlesB64Bytes =
        (snapshotB64 !== undefined ? Buffer.byteLength(snapshotB64, "utf8") : 0) +
        (artifactsBundleB64 !== undefined ? Buffer.byteLength(artifactsBundleB64, "utf8") : 0) +
        (defaultsBundle !== null
          ? Buffer.byteLength(defaultsBundle.defaultsBundleB64, "utf8")
          : 0) +
        (clientBundleB64 !== null ? Buffer.byteLength(clientBundleB64, "utf8") : 0);
      const remainingB64Budget =
        maxBootstrapBodyBytes - BOOTSTRAP_BODY_RESERVE_BYTES - otherBundlesB64Bytes;
      // Base64 expands compressed archive bytes by ceil(n / 3) * 4; keep strictly below cap.
      const dynamicRawBudget =
        remainingB64Budget > 4 ? Math.floor((remainingB64Budget - 1) / 4) * 3 : 0;
      const effectiveMaxPrivateBytes = Math.min(maxPrivateBundleBytes, dynamicRawBudget);
      const privateBundle = yield* collectPrivateBundleB64(
        box,
        effectiveMaxPrivateBytes,
        withListed(privateGroups, listedForNewDisk.private),
      );
      privateBundleB64 = privateBundle.bundleB64;
      privateOverflow = privateBundle.overflow;
    }
    const preBootstrapRetryVersion = pendingCredentialRetryByBox.get(box.boxId)?.version ?? null;
    const secrets = collectSecretsForBootstrap();
    const boxBeforeBootstrap = (yield* getBoxById(box.boxId)) ?? box;
    const preBootstrapMeta = parseSessionMetadataJson(boxBeforeBootstrap.sessionMetadataJson);
    const persistedRequestSecrets = preBootstrapMeta.stagedRequestSecretFiles ?? [];
    const expiredRequestSecretsToPrune: Array<string> = [];
    if (persistedRequestSecrets.length > 0) {
      const hostSecretsDir = yield* resolveHostSecretsDir();
      if (hostSecretsDir !== null) {
        for (const fileName of persistedRequestSecrets) {
          const read = readHostRequestSecretFile(hostSecretsDir, fileName);
          if (read.kind === "ok") {
            secrets[`${REQUEST_SECRETS_SUBDIR}/${fileName}`] = read.content;
          } else if (read.kind === "missing" || read.kind === "invalid") {
            expiredRequestSecretsToPrune.push(fileName);
          } else {
            yield* Effect.logWarning(
              "t4 session box bootstrap could not read persisted request secret file",
              { boxId: box.boxId, fileName, reason: read.reason },
            );
          }
        }
      }
    }
    const sharedHome = collectSharedHomeForBootstrap();
    const jobSettings = resolveDevboxJobBootstrapSettings(
      env,
      homeDir,
      resolveRepoNameForLaunch(boxBeforeBootstrap, cfg),
    );
    const bootstrapEnv: Record<string, string> = {
      T4_CLIENT: cfg.client,
      T4_SESSION_BOX: "1",
      T4_BOX_ID: box.boxId,
      T4_UI_URL: "http://127.0.0.1:7040",
      T4_TOKEN_FILE: "/run/t4-secrets/t3-agents/token",
      DEV_HOST: "127.0.0.1",
      T4_SESSION_BOX_JOBS_ENABLED: jobSettings.jobsEnabled ? "1" : "0",
      T4_SESSION_BOX_JOB_CPUS: String(jobSettings.jobCpus),
      T4_SESSION_BOX_JOB_MAX_JOBS: String(jobSettings.maxJobs),
      ...(cfg.mopePublicHost ? { MOPE_PUBLIC_HOST: cfg.mopePublicHost } : {}),
    };
    const existingLease = yield* store
      .getPreviewPortByBoxId(box.boxId)
      .pipe(Effect.orElseSucceed(() => null));

    // The box can send as soon as it has its token.
    yield* Effect.promise(() =>
      boxFiles.boxStarts(box.boxId, opts.disk === "new" ? "new" : "its own"),
    );
    yield* Effect.tryPromise({
      try: () =>
        agentBootstrap(target, {
          secrets,
          sharedHome,
          ...(defaultsBundle !== null
            ? {
                defaultsBundleB64: defaultsBundle.defaultsBundleB64,
                defaultsHash: defaultsBundle.defaultsHash,
              }
            : {}),
          ...(clientBundleB64 !== null && clientBundleB64.length > 0 ? { clientBundleB64 } : {}),
          ...(snapshotB64 !== undefined ? { snapshotB64 } : {}),
          ...(artifactsBundleB64 !== undefined ? { artifactsBundleB64 } : {}),
          ...(privateBundleB64 !== undefined ? { privateBundleB64 } : {}),
          ...(existingLease !== null
            ? { devPortRange: `${existingLease.portLo}-${existingLease.portHi}` }
            : {}),
          env: bootstrapEnv,
        }),
      catch: (cause) =>
        new T4SessionBoxError({
          operation: "bootstrap",
          boxId: box.boxId,
          reason: cause instanceof Error ? cause.message : String(cause),
          cause,
        }),
    }).pipe(
      Effect.tapError(() =>
        Effect.sync(() => {
          verifiedBootstrapByBox.delete(box.boxId);
        }),
      ),
    );

    // Uniform post-bootstrap/wake restore: copy any persisted staged artifacts or native attachments
    // ONLY when `GET /fs/stat` reports `exists: false` (restores replacement boxes and ephemeral
    // `/tmp/t3-attachments`, while leaving intact EBS files and unsent local edits untouched).
    bootstrapCompletionsByBox.set(box.boxId, (bootstrapCompletionsByBox.get(box.boxId) ?? 0) + 1);
    if (existingLease === null) previewPortsToldByBox.delete(box.boxId);
    else {
      previewPortsToldByBox.set(box.boxId, `${existingLease.portLo}-${existingLease.portHi}`);
    }
    consecutiveSecretSyncFailures.delete(box.boxId);
    if (
      preBootstrapRetryVersion !== null &&
      pendingCredentialRetryByBox.get(box.boxId)?.version === preBootstrapRetryVersion
    ) {
      pendingCredentialRetryByBox.delete(box.boxId);
    }
    clearStagedUploadCacheForBox(box.boxId);
    if (expiredRequestSecretsToPrune.length > 0) {
      yield* pruneStagedRequestSecretFilesFromMetadata(box.boxId, expiredRequestSecretsToPrune);
    }
    const latestBox = (yield* getBoxById(box.boxId)) ?? box;
    const persistedMeta = parseSessionMetadataJson(latestBox.sessionMetadataJson);
    const persistedArtifacts = persistedMeta.stagedArtifactPaths ?? [];
    const persistedNative = persistedMeta.stagedNativeAttachments ?? [];

    if (persistedArtifacts.length > 0) {
      yield* Effect.forEach(
        persistedArtifacts,
        (relPath) =>
          Effect.gen(function* () {
            const validated = yield* lookAtLocalFiles(() =>
              validateControlPlaneArtifactPath(homeDir, relPath),
            );
            if (validated === null) return;
            const remoteStat = yield* Effect.tryPromise({
              try: () => agentFsStat(target, validated.remotePath),
              catch: (cause) =>
                new T4SessionBoxError({
                  operation: "bootstrap-restore-stat",
                  boxId: box.boxId,
                  reason: cause instanceof Error ? cause.message : String(cause),
                  cause,
                }),
            }).pipe(
              Effect.tapError((cause) =>
                Effect.logWarning(
                  "t4 session box bootstrap restore skipped artifact because remote stat failed",
                  { boxId: box.boxId, remotePath: validated.remotePath, cause },
                ),
              ),
              Effect.orElseSucceed(() => null),
            );
            if (remoteStat === null) return;
            if (remoteStat.exists) {
              if (
                validated.kind === "upload_or_plaud" &&
                remoteStat.type === "file" &&
                remoteStat.size === validated.size
              ) {
                rememberStagedUpload(
                  box.boxId,
                  latestBox.instanceId,
                  validated.relPath,
                  validated.size,
                  validated.mtimeMs,
                );
              }
              return;
            }
            yield* Effect.tryPromise({
              try: (signal) =>
                agentFsWriteFile(
                  target,
                  {
                    path: validated.remotePath,
                    localPath: validated.localPath,
                    mode: 0o644,
                  },
                  { signal },
                ),
              catch: (cause) =>
                new T4SessionBoxError({
                  operation: "bootstrap-restore-artifact",
                  boxId: box.boxId,
                  reason: cause instanceof Error ? cause.message : String(cause),
                  cause,
                }),
            }).pipe(
              Effect.tap(() =>
                Effect.sync(() => {
                  if (validated.kind === "upload_or_plaud") {
                    rememberStagedUpload(
                      box.boxId,
                      latestBox.instanceId,
                      validated.relPath,
                      validated.size,
                      validated.mtimeMs,
                    );
                  }
                }),
              ),
              Effect.tapError((cause) =>
                Effect.logWarning("t4 session box bootstrap failed to restore staged artifact", {
                  boxId: box.boxId,
                  remotePath: validated.remotePath,
                  cause,
                }),
              ),
              Effect.ignore,
            );
          }),
        { concurrency: 4, discard: true },
      );
    }

    if (persistedNative.length > 0) {
      yield* Effect.forEach(
        persistedNative,
        (entry) =>
          Effect.gen(function* () {
            if (
              !isSafeNativeAttachmentRemotePath(entry.remotePath) ||
              !(yield* lookAtLocalFiles(() => isRegularNonSymlinkLocalFile(entry.localPath)))
            ) {
              return;
            }
            const remoteStat = yield* Effect.tryPromise({
              try: () => agentFsStat(target, entry.remotePath),
              catch: (cause) =>
                new T4SessionBoxError({
                  operation: "bootstrap-restore-stat",
                  boxId: box.boxId,
                  reason: cause instanceof Error ? cause.message : String(cause),
                  cause,
                }),
            }).pipe(
              Effect.tapError((cause) =>
                Effect.logWarning(
                  "t4 session box bootstrap restore skipped native attachment because remote stat failed",
                  { boxId: box.boxId, remotePath: entry.remotePath, cause },
                ),
              ),
              Effect.orElseSucceed(() => null),
            );
            if (remoteStat === null || remoteStat.exists) return;
            yield* Effect.tryPromise({
              try: (signal) =>
                agentFsWriteFile(
                  target,
                  {
                    path: entry.remotePath,
                    localPath: entry.localPath,
                    mode: 0o600,
                  },
                  { signal },
                ),
              catch: (cause) =>
                new T4SessionBoxError({
                  operation: "bootstrap-restore-attachment",
                  boxId: box.boxId,
                  reason: cause instanceof Error ? cause.message : String(cause),
                  cause,
                }),
            }).pipe(
              Effect.tapError((cause) =>
                Effect.logWarning(
                  "t4 session box bootstrap failed to restore staged native attachment",
                  { boxId: box.boxId, remotePath: entry.remotePath, cause },
                ),
              ),
              Effect.ignore,
            );
          }),
        { concurrency: 4, discard: true },
      );
    }

    const postHealth = yield* Effect.tryPromise({
      try: () => askHealth(target, fastHealthTimeoutMs),
      catch: (cause) =>
        new T4SessionBoxError({
          operation: "health-verify",
          boxId: box.boxId,
          reason: cause instanceof Error ? cause.message : String(cause),
          cause,
        }),
    }).pipe(Effect.orElseSucceed(() => null));
    if (postHealth !== null && postHealth.ok) {
      yield* recordVerifiedBootstrap(box.boxId, latestBox.instanceId, postHealth);
    } else {
      verifiedBootstrapByBox.delete(box.boxId);
    }

    const isRestoreUnfinished = !isNewDisk && preBootstrapMeta.artifactsRestorePending === true;
    if (isNewDisk && includesBundles) {
      yield* setArtifactsRestorePending(
        box.boxId,
        artifactsBundle.overflow.length > 0 || !listedForNewDisk.isComplete,
      );
    }
    const findForOwnDisk = (covered: FindHomeFiles["covered"]) =>
      findListedFiles(box, {
        disk: "its own",
        artifactsUnfinished: isRestoreUnfinished,
        covered,
      });
    const privateForOwnDisk = Effect.gen(function* () {
      // A checked disk has nearly all of ~/private, and lists it with one command now that it takes
      // commands. Before, it answers folder by folder, and a repo's copy has thousands (AI-895).
      const inPrivate =
        opts.disk === "checked" && includesBundles
          ? yield* collectPrivateGroupsForBox(box)
          : NO_GROUPS;
      const listed = yield* findForOwnDisk({ private: inPrivate.covered, artifacts: null });
      return withListed(inPrivate, listed.private).flat();
    });
    const artifactsForOwnDisk = Effect.gen(function* () {
      const inArtifacts = isRestoreUnfinished ? yield* collectArtifactGroupsForBox(box) : NO_GROUPS;
      const listed = yield* findForOwnDisk({ private: null, artifacts: inArtifacts.covered });
      const files = withListed(inArtifacts, listed.artifacts).flat();
      return { files, isComplete: listed.isComplete };
    });
    const artifactsForNewDisk = {
      files: artifactsBundle.overflow,
      isComplete: listedForNewDisk.isComplete,
    };
    if (isNewDisk && privateOverflow.length + artifactsForNewDisk.files.length === 0) return;
    const isPrivateThere = yield* Deferred.make<void>();
    yield* (isNewDisk ? Effect.succeed(privateOverflow) : privateForOwnDisk).pipe(
      Effect.flatMap((files) => restorePrivate(box, target, files, opts.disk)),
      Effect.ensuring(Deferred.succeed(isPrivateThere, undefined)),
      // After ~/private, which the thread waits for.
      Effect.andThen(isNewDisk ? Effect.succeed(artifactsForNewDisk) : artifactsForOwnDisk),
      Effect.tap(({ files }) =>
        files.length > 0 || isRestoreUnfinished
          ? restoreArtifactOverflow(box, target, files)
          : Effect.void,
      ),
      // The files of a list that could not be read wait for the next start.
      Effect.flatMap(({ isComplete }) =>
        isComplete ? Effect.void : setArtifactsRestorePending(box.boxId, true),
      ),
      Effect.forkIn(managerScope),
    );
    // Usually done before the thread starts; a very large folder keeps arriving while it works.
    yield* Deferred.await(isPrivateThere).pipe(Effect.timeoutOption(PRIVATE_RESTORE_WAIT_MS));
  });

  const resolveRepoNameForLaunch = (box: T4SessionBoxRow, cfg: SessionBoxConfig): string => {
    const persisted = parseSessionMetadataJson(box.sessionMetadataJson);
    const cached = sessionMetadataByThread.get(box.threadId);
    const explicit = cached?.repoName?.trim() || persisted.repoName?.trim() || null;
    if (explicit !== null) return explicit;
    if (cfg.projects.length === 1 && cfg.projects[0] !== "*") {
      const single = cfg.projects[0]!.trim();
      if (single.length > 0) return single.includes("/") ? NodePath.basename(single) : single;
    }
    if (box.projectId.includes("/")) return NodePath.basename(box.projectId);
    return box.projectId.trim() || cfg.client;
  };

  const clearHomeFoldersCopiedIfSet = Effect.fnUntraced(function* (box: T4SessionBoxRow) {
    if (parseSessionMetadataJson(box.sessionMetadataJson).homeFoldersCopied !== true) {
      return box;
    }
    return yield* withBoxMetaLock(
      box.boxId,
      Effect.gen(function* () {
        const latest = (yield* getBoxById(box.boxId)) ?? box;
        if (parseSessionMetadataJson(latest.sessionMetadataJson).homeFoldersCopied !== true) {
          return latest;
        }
        const now = yield* nowIso;
        return (
          (yield* store
            .updateBox(box.boxId, {
              sessionMetadataJson: mergeHomeFoldersCopied(
                latest.sessionMetadataJson,
                latest.threadId,
                NOT_CHECKED,
              ),
              updatedAt: now,
            })
            .pipe(Effect.orElseSucceed(() => null))) ?? latest
        );
      }),
    );
  });

  const runDeduplicatedBoxWake = (
    initial: T4SessionBoxRow,
    entry: InFlightWake,
  ): Effect.Effect<ReadySessionBox, T4SessionBoxError> => {
    const boxId = initial.boxId;
    let claimedSlot = false;
    let refusedByAws = false;
    let guardsAcquired = false;

    const acquireWakeGuards = Effect.sync(() => {
      guardsAcquired = true;
      wakingBoxCounts.set(boxId, (wakingBoxCounts.get(boxId) ?? 0) + 1);
      if (entry.touchesActivity && !entry.activityGuardHeld) {
        entry.activityGuardHeld = true;
        activityWakingBoxCounts.set(boxId, (activityWakingBoxCounts.get(boxId) ?? 0) + 1);
      }
    });

    const releaseWakeGuards = Effect.sync(() => {
      entry.released = true;
      if (guardsAcquired) {
        guardsAcquired = false;
        const nextWake = (wakingBoxCounts.get(boxId) ?? 1) - 1;
        if (nextWake <= 0) wakingBoxCounts.delete(boxId);
        else wakingBoxCounts.set(boxId, nextWake);
      }
      if (entry.activityGuardHeld) {
        entry.activityGuardHeld = false;
        const nextAct = (activityWakingBoxCounts.get(boxId) ?? 1) - 1;
        if (nextAct <= 0) activityWakingBoxCounts.delete(boxId);
        else activityWakingBoxCounts.set(boxId, nextAct);
      }
      if (claimedSlot) {
        claimedSlot = false;
        releaseRunningSlot(boxId);
      }
    });

    const emitStatus = (status: string): Effect.Effect<void> =>
      Effect.forEach(
        [...entry.statusListeners],
        (listener) => listener(status).pipe(Effect.ignore),
        { discard: true },
      );

    return Effect.gen(function* () {
      yield* acquireWakeGuards;
      while (true) {
        const preBox = yield* getBoxById(boxId);
        if (preBox === null) {
          return yield* new T4SessionBoxError({
            operation: "ensure-ready",
            boxId,
            reason: "session box no longer exists",
          });
        }
        if (preBox.state === "terminated") {
          return yield* new T4SessionBoxError({
            operation: "ensure-ready",
            boxId: preBox.boxId,
            reason: "session box is terminated",
          });
        }
        if (entry.onlyIfRunning && preBox.state !== "running") {
          return yield* new T4SessionBoxError({
            operation: "rebootstrap",
            boxId: preBox.boxId,
            reason: `box is no longer running (state=${preBox.state})`,
          });
        }
        // Acquire a running slot BEFORE holding withBoxLock so reap() never deadlocks (B1).
        if (preBox.state !== "running" && !claimedSlot) {
          yield* waitForRunningSlot(preBox.boxId, entry, refusedByAws, emitStatus);
          claimedSlot = true;
        }

        const attempt = yield* withBoxLock(
          boxId,
          Effect.gen(function* () {
            const box = yield* getBoxById(boxId);
            if (box === null) {
              return yield* new T4SessionBoxError({
                operation: "ensure-ready",
                boxId,
                reason: "session box no longer exists",
              });
            }
            if (box.state === "terminated") {
              return yield* new T4SessionBoxError({
                operation: "ensure-ready",
                boxId: box.boxId,
                reason: "session box is terminated",
              });
            }
            if (entry.onlyIfRunning && box.state !== "running") {
              return yield* new T4SessionBoxError({
                operation: "rebootstrap",
                boxId: box.boxId,
                reason: `box is no longer running (state=${box.state})`,
              });
            }

            let runningNeedsStart = false;
            let runningNeedsHealthWaitAndRebootstrap = false;
            let runningNeedsFreshLaunch = false;

            if (box.state === "running") {
              const target = buildTarget(box);
              const currentVerified = verifiedBootstrapByBox.get(box.boxId);
              const nowMs = yield* Clock.currentTimeMillis;

              if (
                target !== null &&
                currentVerified !== undefined &&
                box.instanceId !== null &&
                currentVerified.instanceId === box.instanceId &&
                nowMs - currentVerified.verifiedAtMs < VERIFIED_BOOTSTRAP_FAST_PATH_TTL_MS &&
                (entry.runningRecovery === null ||
                  currentVerified.generation > entry.runningRecovery.observedGeneration)
              ) {
                if (entry.touchesActivity) {
                  yield* touchActivity(box.boxId);
                  entry.touchedActivity = true;
                }
                const fresh = yield* clearHomeFoldersCopiedIfSet(
                  (yield* getBoxById(box.boxId)) ?? box,
                );
                return { kind: "ready" as const, value: { box: fresh, target } };
              }

              const skipProbe =
                entry.runningRecovery?.kind === "health_failed" &&
                (currentVerified === undefined ||
                  currentVerified.generation <= entry.runningRecovery.observedGeneration);

              let healthReachable = false;
              if (target !== null && !skipProbe) {
                const healthAttempt = yield* Effect.tryPromise({
                  try: () => askHealth(target, fastHealthTimeoutMs),
                  catch: (cause) =>
                    new T4SessionBoxError({
                      operation: "health-check",
                      boxId: box.boxId,
                      reason: cause instanceof Error ? cause.message : String(cause),
                      cause,
                    }),
                }).pipe(
                  Effect.map((health) => ({ ok: true as const, health })),
                  Effect.orElseSucceed(() => ({ ok: false as const })),
                );

                if (healthAttempt.ok && healthAttempt.health.ok) {
                  healthReachable = true;
                  const forcedRebootstrap =
                    entry.runningRecovery?.kind === "rebootstrap" &&
                    (currentVerified === undefined ||
                      currentVerified.generation <= entry.runningRecovery.observedGeneration);
                  if (
                    !forcedRebootstrap &&
                    !isHealthUnbootstrapped(healthAttempt.health, currentVerified, box.instanceId)
                  ) {
                    yield* recordVerifiedBootstrap(box.boxId, box.instanceId, healthAttempt.health);
                    if (entry.touchesActivity) {
                      yield* touchActivity(box.boxId);
                      entry.touchedActivity = true;
                    }
                    const fresh = yield* clearHomeFoldersCopiedIfSet(
                      (yield* getBoxById(box.boxId)) ?? box,
                    );
                    return { kind: "ready" as const, value: { box: fresh, target } };
                  }

                  yield* Effect.logWarning(
                    "t4 session box re-bootstrapping running box without snapshot overwrite",
                    {
                      boxId: box.boxId,
                      instanceId: box.instanceId,
                      bootstrapped: healthAttempt.health.bootstrapped,
                      bootId: healthAttempt.health.bootId ?? null,
                      prevBootId: currentVerified?.bootId ?? null,
                      uptimeMs: healthAttempt.health.uptimeMs,
                      prevUptimeMs: currentVerified?.uptimeMs ?? null,
                    },
                  );
                  const existingMeta = parseSessionMetadataJson(box.sessionMetadataJson);
                  if (
                    box.instanceId !== null &&
                    (box.pricingMode !== "on-demand" ||
                      existingMeta.needsOnDemandMigration !== true)
                  ) {
                    const rebootDescribed = yield* Effect.tryPromise({
                      try: () =>
                        awsDriver.describe({ boxId: box.boxId, instanceId: box.instanceId! }),
                      catch: (cause) =>
                        new T4SessionBoxError({
                          operation: "rebootstrap-describe",
                          boxId: box.boxId,
                          reason: cause instanceof Error ? cause.message : String(cause),
                          cause,
                        }),
                    }).pipe(
                      Effect.tapError((cause) =>
                        Effect.logWarning(
                          "t4 session box re-bootstrap describe failed; skipping spot lifecycle check",
                          { boxId: box.boxId, instanceId: box.instanceId, cause },
                        ),
                      ),
                      Effect.orElseSucceed(() => null),
                    );
                    yield* markPersistentSpotForOnDemandMigration(
                      box,
                      rebootDescribed,
                      forcedRebootstrap ? "412_rebootstrap" : "unbootstrapped_health",
                    );
                  }
                  yield* bootstrapTarget(box, target, {
                    hydrateSnapshot: false,
                    disk: "unchecked",
                    includeArtifactsBundle: false,
                  });
                  if (entry.touchesActivity) {
                    yield* touchActivity(box.boxId);
                    entry.touchedActivity = true;
                  }
                  const fresh = yield* clearHomeFoldersCopiedIfSet(
                    (yield* getBoxById(box.boxId)) ?? box,
                  );
                  return { kind: "ready" as const, value: { box: fresh, target } };
                }
              }

              if (!healthReachable) {
                verifiedBootstrapByBox.delete(box.boxId);
                if (!box.instanceId) {
                  return yield* new T4SessionBoxError({
                    operation: "ensure-ready",
                    boxId: box.boxId,
                    reason: "running box is unreachable and has no instanceId",
                  });
                }
                const described = yield* Effect.tryPromise({
                  try: () => awsDriver.describe({ boxId: box.boxId, instanceId: box.instanceId! }),
                  catch: (cause) =>
                    new T4SessionBoxError({
                      operation: "describe",
                      boxId: box.boxId,
                      reason: cause instanceof Error ? cause.message : String(cause),
                      cause,
                    }),
                }).pipe(
                  Effect.tapError((err) =>
                    Effect.gen(function* () {
                      const errNow = yield* nowIso;
                      yield* store
                        .updateBox(box.boxId, { error: err.message, updatedAt: errNow })
                        .pipe(Effect.ignore);
                    }),
                  ),
                );
                const describedState = described.state.trim().toLowerCase();
                if (describedState === "stopped" || describedState === "stopping") {
                  if (entry.onlyIfRunning) {
                    return yield* new T4SessionBoxError({
                      operation: "rebootstrap",
                      boxId: box.boxId,
                      reason: `EC2 instance ${box.instanceId} is ${described.state}`,
                    });
                  }
                  yield* markPersistentSpotForOnDemandMigration(
                    box,
                    described,
                    "health_failed_stopped",
                  );
                  runningNeedsStart = true;
                } else if (describedState === "running" || describedState === "pending") {
                  yield* markPersistentSpotForOnDemandMigration(
                    box,
                    described,
                    "health_failed_running",
                  );
                  runningNeedsHealthWaitAndRebootstrap = true;
                  if (describedState === "running") yield* restartIfSilent(box, described);
                  if (described.privateIp && described.privateIp !== box.privateIp) {
                    const now = yield* nowIso;
                    yield* store
                      .updateBox(box.boxId, {
                        privateIp: described.privateIp,
                        updatedAt: now,
                      })
                      .pipe(Effect.ignore);
                  }
                } else if (isEc2GoneState(describedState)) {
                  if (entry.onlyIfRunning) {
                    return yield* new T4SessionBoxError({
                      operation: "rebootstrap",
                      boxId: box.boxId,
                      reason: `EC2 instance ${box.instanceId} is ${described.state}`,
                    });
                  }
                  const safety = yield* verifySnapshotSafeForHibernation(box);
                  if (!safety.safe) {
                    const err = new T4SessionBoxError({
                      operation: "describe",
                      boxId: box.boxId,
                      reason: `EC2 instance ${box.instanceId} is ${described.state} and no safe snapshot is available (${safety.reason}); refusing to launch empty replacement`,
                    });
                    const errNow = yield* nowIso;
                    yield* store
                      .updateBox(box.boxId, { error: err.message, updatedAt: errNow })
                      .pipe(Effect.ignore);
                    return yield* err;
                  }
                  if (isAwsSpotInstance(described) && box.pricingMode !== "on-demand") {
                    const now = yield* nowIso;
                    yield* store
                      .updateBox(box.boxId, { pricingMode: "on-demand", updatedAt: now })
                      .pipe(Effect.ignore);
                  }
                  yield* Effect.logWarning(
                    "t4 session box EC2 instance terminated/gone while DB said running; launching replacement from verified snapshot",
                    { boxId: box.boxId, instanceId: box.instanceId, ec2State: described.state },
                  );
                  runningNeedsFreshLaunch = true;
                } else {
                  const err = new T4SessionBoxError({
                    operation: "describe",
                    boxId: box.boxId,
                    reason: `instance ${box.instanceId} is in unknown/unrecognized state '${described.state}'; refusing to terminate or replace`,
                  });
                  const errNow = yield* nowIso;
                  yield* store
                    .updateBox(box.boxId, { error: err.message, updatedAt: errNow })
                    .pipe(Effect.ignore);
                  return yield* err;
                }
              }
            }

            if (!claimedSlot && (runningNeedsStart || runningNeedsFreshLaunch)) {
              // It had a place as a running box, and keeps it while its machine is replaced.
              holdRunningSlot(boxId);
              claimedSlot = true;
            }
            if (!claimedSlot && box.state !== "running") {
              claimedSlot = yield* tryClaimRunningSlot(box.boxId);
              if (!claimedSlot) return { kind: "retry-slot" as const };
            }

            const cfg = getConfig();
            const keyPair = getKeyPair();
            const previousState = box.state;
            const previousInstanceId = box.instanceId;
            const previousFailClosedError = failClosedHibernationErrorReason(box.error);
            const preserveLocalArtifactsOnWake =
              previousFailClosedError === "spot_reclaim_artifacts_unsynced" ||
              previousFailClosedError === "spot_reclaim_snapshot_failed" ||
              previousFailClosedError === "snapshot_export_failed" ||
              box.error === "spot_reclaim_private_unsynced" ||
              parseSessionMetadataJson(box.sessionMetadataJson).preserveLocalArtifactsOnNextWake ===
                true;
            const initialHomeFoldersCopied =
              parseSessionMetadataJson(box.sessionMetadataJson).homeFoldersCopied === true;
            const withPreservedFailClosedError = (message: string): string =>
              previousFailClosedError !== null ? `${previousFailClosedError}: ${message}` : message;
            let updated: T4SessionBoxRow = (yield* getBoxById(box.boxId)) ?? box;
            let hydrateSnapshot = false;
            let includeArtifactsBundle = true;
            let newlyLaunchedInstanceId: string | null = null;
            let startedExistingInstanceId: string | null = null;
            let recoveredExistingInstance = false;
            let recoveredExistingInstanceId: string | null = null;
            let recoveredRunningInstance = false;
            let recoveredStoppedRunningInstance = false;
            let migratedStoppedSpotToFreshLaunch = false;
            let errorNeedsFreshLaunch = false;
            let leasedPreviewPortsDuringWake = false;
            let rolledBack = false;
            let finalizedReady = false;
            let wakeInterrupted = false;

            const rollbackProvision = Effect.fn("T4SessionBoxManager.rollbackProvision")(function* (
              err: T4SessionBoxError,
            ) {
              if (rolledBack) return;
              rolledBack = true;
              verifiedBootstrapByBox.delete(box.boxId);
              if (leasedPreviewPortsDuringWake) {
                leasedPreviewPortsDuringWake = false;
                yield* releasePreviewPorts(box.boxId).pipe(Effect.ignore);
                clearStagedUploadCacheForBox(box.boxId);
              }
              if (newlyLaunchedInstanceId !== null) {
                const orphanId = newlyLaunchedInstanceId;
                yield* Effect.tryPromise({
                  try: () => awsDriver.terminate({ boxId: box.boxId, instanceId: orphanId }),
                  catch: (cause) =>
                    new T4SessionBoxError({
                      operation: "rollback-terminate",
                      boxId: box.boxId,
                      reason: cause instanceof Error ? cause.message : String(cause),
                      cause,
                    }),
                }).pipe(
                  Effect.tapError((cause) =>
                    Effect.logWarning("t4 session box rollback terminate failed", {
                      boxId: box.boxId,
                      instanceId: orphanId,
                      cause,
                    }),
                  ),
                  Effect.ignore,
                );
              } else if (startedExistingInstanceId !== null) {
                // Nit #4: failed wake after awsDriver.start succeeded — best-effort stop EC2.
                const startedId = startedExistingInstanceId;
                yield* Effect.tryPromise({
                  try: () => awsDriver.stop({ boxId: box.boxId, instanceId: startedId }),
                  catch: (cause) =>
                    new T4SessionBoxError({
                      operation: "rollback-stop",
                      boxId: box.boxId,
                      reason: cause instanceof Error ? cause.message : String(cause),
                      cause,
                    }),
                }).pipe(
                  Effect.tapError((cause) =>
                    Effect.logWarning("t4 session box rollback stop failed", {
                      boxId: box.boxId,
                      instanceId: startedId,
                      cause,
                    }),
                  ),
                  Effect.ignore,
                );
              }
              const rollbackNow = yield* nowIso;
              if (recoveredRunningInstance && previousState !== "error") {
                yield* store
                  .updateBox(box.boxId, {
                    state: "running",
                    instanceId: previousInstanceId,
                    privateIp: updated.privateIp,
                    directEndpoint: updated.directEndpoint,
                    error: err.message,
                    updatedAt: rollbackNow,
                  })
                  .pipe(Effect.ignore);
                return;
              }
              const restoreState: SessionBoxState = migratedStoppedSpotToFreshLaunch
                ? "hibernated"
                : previousState === "error"
                  ? "error"
                  : previousState === "stopped" ||
                      recoveredStoppedRunningInstance ||
                      startedExistingInstanceId !== null
                    ? "stopped"
                    : recoveredExistingInstance
                      ? "provisioning"
                      : "hibernated";
              const restoreInstanceId =
                startedExistingInstanceId ??
                (migratedStoppedSpotToFreshLaunch
                  ? null
                  : previousState === "error" ||
                      previousState === "stopped" ||
                      recoveredStoppedRunningInstance
                    ? previousInstanceId
                    : recoveredExistingInstance
                      ? recoveredExistingInstanceId
                      : null);
              const rollbackError =
                restoreState === "stopped" || restoreState === "provisioning"
                  ? withPreservedFailClosedError(err.message)
                  : err.message;
              const shouldPersistPreserveArtifacts =
                !includeArtifactsBundle &&
                restoreState !== "hibernated" &&
                !migratedStoppedSpotToFreshLaunch;
              if (shouldPersistPreserveArtifacts) {
                yield* withBoxMetaLock(
                  box.boxId,
                  Effect.gen(function* () {
                    const latestForRollback = (yield* getBoxById(box.boxId)) ?? box;
                    yield* store
                      .updateBox(box.boxId, {
                        state: restoreState,
                        instanceId: restoreInstanceId,
                        privateIp: null,
                        directEndpoint: null,
                        error: rollbackError,
                        sessionMetadataJson: mergePreserveLocalArtifactsOnNextWake(
                          latestForRollback.sessionMetadataJson,
                          latestForRollback.threadId,
                          true,
                        ),
                        updatedAt: rollbackNow,
                      })
                      .pipe(Effect.ignore);
                  }),
                );
              } else {
                yield* store
                  .updateBox(box.boxId, {
                    state: restoreState,
                    instanceId: restoreInstanceId,
                    privateIp: null,
                    directEndpoint: null,
                    error: rollbackError,
                    updatedAt: rollbackNow,
                  })
                  .pipe(Effect.ignore);
              }
            });

            return yield* Effect.gen(function* () {
              let needFreshLaunch = false;
              const hasPendingHydration =
                parseSessionMetadataJson(box.sessionMetadataJson).pendingSnapshotHydration === true;
              if (runningNeedsHealthWaitAndRebootstrap) {
                recoveredRunningInstance = true;
                hydrateSnapshot = false;
                includeArtifactsBundle = false;
                yield* emitStatus("Re-bootstrapping rebooted session box...");
              } else if (runningNeedsFreshLaunch) {
                needFreshLaunch = true;
              } else if ((box.state === "stopped" || runningNeedsStart) && box.instanceId) {
                let startExisting = true;
                if (
                  box.state === "stopped" &&
                  !runningNeedsStart &&
                  (box.pricingMode === "on-demand" ||
                    cfg.pricingMode === "on-demand" ||
                    parseSessionMetadataJson(box.sessionMetadataJson).needsOnDemandMigration ===
                      true)
                ) {
                  const wakeDescribed = yield* Effect.tryPromise({
                    try: () =>
                      awsDriver.describe({ boxId: box.boxId, instanceId: box.instanceId! }),
                    catch: (cause) =>
                      new T4SessionBoxError({
                        operation: "wake-describe",
                        boxId: box.boxId,
                        reason: cause instanceof Error ? cause.message : String(cause),
                        cause,
                      }),
                  }).pipe(
                    Effect.tapError((cause) =>
                      Effect.logWarning(
                        "t4 session box wake describe failed for stopped on-demand box; starting existing instance",
                        { boxId: box.boxId, instanceId: box.instanceId, cause },
                      ),
                    ),
                    Effect.orElseSucceed(() => null),
                  );
                  const wakeEc2State = wakeDescribed?.state.trim().toLowerCase() ?? "";
                  const instanceAlreadyGone = isEc2GoneState(wakeEc2State);
                  if (isAwsSpotInstance(wakeDescribed) || instanceAlreadyGone) {
                    const safety = yield* instanceAlreadyGone
                      ? verifySnapshotSafeForHibernation(box)
                      : verifySnapshotBeforeDiskDelete(box);
                    const canRecoverGoneArtifactsOnly =
                      instanceAlreadyGone &&
                      !safety.safe &&
                      safety.reason === "spot_reclaim_artifacts_unsynced" &&
                      (yield* verifySnapshotSafeForHibernation({ ...box, error: null })).safe;
                    const canRetireStoppedInstance = instanceAlreadyGone
                      ? safety.safe || canRecoverGoneArtifactsOnly
                      : safety.safe && mayDiskGo(box.sessionMetadataJson);
                    if (canRetireStoppedInstance) {
                      if (!instanceAlreadyGone) {
                        yield* Effect.tryPromise({
                          try: () =>
                            awsDriver.terminate({
                              boxId: box.boxId,
                              instanceId: box.instanceId!,
                            }),
                          catch: (cause) =>
                            new T4SessionBoxError({
                              operation: "wake-migrate-terminate",
                              boxId: box.boxId,
                              reason: cause instanceof Error ? cause.message : String(cause),
                              cause,
                            }),
                        }).pipe(
                          Effect.tapError((err) =>
                            Effect.gen(function* () {
                              const errNow = yield* nowIso;
                              yield* store
                                .updateBox(box.boxId, { error: err.message, updatedAt: errNow })
                                .pipe(Effect.ignore);
                            }),
                          ),
                        );
                      }
                      verifiedBootstrapByBox.delete(box.boxId);
                      clearStagedUploadCacheForBox(box.boxId);
                      const migrateNow = yield* nowIso;
                      updated = yield* withBoxMetaLock(
                        box.boxId,
                        Effect.gen(function* () {
                          const latestForMeta = (yield* getBoxById(box.boxId)) ?? box;
                          let nextMetaJson = mergeNeedsOnDemandMigration(
                            latestForMeta.sessionMetadataJson,
                            latestForMeta.threadId,
                            false,
                          );
                          if (
                            parseSessionMetadataJson(nextMetaJson)
                              .preserveLocalArtifactsOnNextWake === true
                          ) {
                            nextMetaJson = mergePreserveLocalArtifactsOnNextWake(
                              nextMetaJson,
                              latestForMeta.threadId,
                              false,
                            );
                          }
                          return (
                            (yield* store
                              .updateBox(box.boxId, {
                                pricingMode: "on-demand",
                                state: "hibernated",
                                hibernatedAt: migrateNow,
                                stoppedAt: null,
                                instanceId: null,
                                privateIp: null,
                                directEndpoint: null,
                                sessionMetadataJson: nextMetaJson,
                                updatedAt: migrateNow,
                              })
                              .pipe(Effect.orElseSucceed(() => null))) ?? latestForMeta
                          );
                        }),
                      );
                      yield* Effect.logInfo(
                        canRecoverGoneArtifactsOnly
                          ? "t4 session box preserved EBS instance was already terminated/gone; launching fresh on-demand instance from verified snapshot"
                          : "t4 session box retired stopped persistent spot instance during wake; launching fresh on-demand instance from verified snapshot",
                        {
                          boxId: box.boxId,
                          previousInstanceId: box.instanceId,
                          spotRequestId: wakeDescribed?.spotRequestId ?? null,
                          ec2State: wakeDescribed?.state ?? null,
                        },
                      );
                      migratedStoppedSpotToFreshLaunch = true;
                      needFreshLaunch = true;
                      startExisting = false;
                    } else if (isAwsSpotInstance(wakeDescribed)) {
                      updated = yield* markPersistentSpotForOnDemandMigration(
                        updated,
                        wakeDescribed,
                        `wake_stopped_unsafe_snapshot:${!safety.safe ? safety.reason : "private_sync_unverified"}`,
                      );
                    }
                  }
                }
                if (startExisting) {
                  if (runningNeedsStart) {
                    recoveredStoppedRunningInstance = true;
                    hydrateSnapshot = false;
                    includeArtifactsBundle = false;
                  } else if (
                    hasPendingHydration &&
                    box.snapshotPath !== null &&
                    NodeFS.existsSync(box.snapshotPath)
                  ) {
                    hydrateSnapshot = true;
                  } else if (preserveLocalArtifactsOnWake) {
                    // Preserved EBS after an incomplete spot_reclaim flush or unexpected stop may hold newer
                    // local ~/artifacts edits; omit the server bundle so tar -xf does not clobber them.
                    includeArtifactsBundle = false;
                  }
                  yield* emitStatus(
                    hydrateSnapshot
                      ? "Restoring hibernated session box from snapshot..."
                      : "Waking stopped session box...",
                  );
                  const info = yield* Effect.tryPromise({
                    try: () =>
                      awsDriver
                        .start({ boxId: box.boxId, instanceId: box.instanceId! })
                        .then((startInfo) => {
                          const startedId = startInfo.instanceId || box.instanceId!;
                          if (wakeInterrupted && startedId) {
                            void awsDriver
                              .stop({ boxId: box.boxId, instanceId: startedId })
                              .catch(() => {});
                          }
                          return startInfo;
                        }),
                    catch: (cause) =>
                      new T4SessionBoxError({
                        operation: "start",
                        boxId: box.boxId,
                        reason: cause instanceof Error ? cause.message : String(cause),
                        cause,
                      }),
                  }).pipe(Effect.tapError((err) => rollbackProvision(err)));
                  startedExistingInstanceId = info.instanceId || box.instanceId;
                  updated = yield* clearHomeFoldersCopiedIfSet(updated);
                  const now = yield* nowIso;
                  updated = !includeArtifactsBundle
                    ? yield* withBoxMetaLock(
                        box.boxId,
                        Effect.gen(function* () {
                          const latestForMeta = (yield* getBoxById(box.boxId)) ?? updated;
                          return (
                            (yield* store
                              .updateBox(box.boxId, {
                                instanceId: startedExistingInstanceId,
                                privateIp: info.privateIp ?? box.privateIp,
                                directEndpoint: info.directEndpoint ?? box.directEndpoint,
                                az: info.az ?? box.az,
                                state: "provisioning",
                                stoppedAt: null,
                                ...(previousFailClosedError !== null ? {} : { error: null }),
                                sessionMetadataJson: mergePreserveLocalArtifactsOnNextWake(
                                  latestForMeta.sessionMetadataJson,
                                  latestForMeta.threadId,
                                  true,
                                ),
                                updatedAt: now,
                              })
                              .pipe(Effect.orElseSucceed(() => null))) ?? latestForMeta
                          );
                        }),
                      )
                    : ((yield* store
                        .updateBox(box.boxId, {
                          instanceId: startedExistingInstanceId,
                          privateIp: info.privateIp ?? box.privateIp,
                          directEndpoint: info.directEndpoint ?? box.directEndpoint,
                          az: info.az ?? box.az,
                          state: "provisioning",
                          stoppedAt: null,
                          ...(previousFailClosedError !== null ? {} : { error: null }),
                          updatedAt: now,
                        })
                        .pipe(Effect.orElseSucceed(() => null))) ?? updated);
                }
              } else if (box.state === "provisioning" && box.instanceId) {
                // Fail-closed mid-provision recovery (B3/N1): never terminate live/ambiguous instances,
                // and re-hydrate snapshot if a hibernated wake was interrupted before bootstrap completed.
                const described = yield* Effect.tryPromise({
                  try: () => awsDriver.describe({ boxId: box.boxId, instanceId: box.instanceId! }),
                  catch: (cause) =>
                    new T4SessionBoxError({
                      operation: "describe",
                      boxId: box.boxId,
                      reason: cause instanceof Error ? cause.message : String(cause),
                      cause,
                    }),
                }).pipe(
                  Effect.tapError((err) =>
                    Effect.gen(function* () {
                      const errNow = yield* nowIso;
                      yield* store
                        .updateBox(box.boxId, {
                          error: withPreservedFailClosedError(err.message),
                          updatedAt: errNow,
                        })
                        .pipe(Effect.ignore);
                    }),
                  ),
                );
                const describedState = described.state.trim().toLowerCase();
                if (describedState === "running") {
                  recoveredExistingInstance = true;
                  recoveredExistingInstanceId = box.instanceId;
                  if (
                    hasPendingHydration &&
                    box.snapshotPath !== null &&
                    NodeFS.existsSync(box.snapshotPath)
                  ) {
                    hydrateSnapshot = true;
                  } else if (preserveLocalArtifactsOnWake) {
                    includeArtifactsBundle = false;
                  }
                  const now = yield* nowIso;
                  updated =
                    (yield* store
                      .updateBox(box.boxId, {
                        privateIp: described.privateIp ?? box.privateIp,
                        state: "provisioning",
                        ...(previousFailClosedError !== null ? {} : { error: null }),
                        updatedAt: now,
                      })
                      .pipe(Effect.orElseSucceed(() => null))) ?? box;
                } else if (
                  describedState === "stopped" ||
                  describedState === "stopping" ||
                  describedState === "pending"
                ) {
                  recoveredExistingInstance = true;
                  recoveredExistingInstanceId = box.instanceId;
                  if (
                    hasPendingHydration &&
                    box.snapshotPath !== null &&
                    NodeFS.existsSync(box.snapshotPath)
                  ) {
                    hydrateSnapshot = true;
                  } else if (preserveLocalArtifactsOnWake) {
                    includeArtifactsBundle = false;
                  }
                  yield* emitStatus(
                    hydrateSnapshot
                      ? "Restoring hibernated session box from snapshot..."
                      : "Waking stopped session box...",
                  );
                  const info = yield* Effect.tryPromise({
                    try: () =>
                      awsDriver
                        .start({ boxId: box.boxId, instanceId: box.instanceId! })
                        .then((startInfo) => {
                          const startedId = startInfo.instanceId || box.instanceId!;
                          if (wakeInterrupted && startedId) {
                            void awsDriver
                              .stop({ boxId: box.boxId, instanceId: startedId })
                              .catch(() => {});
                          }
                          return startInfo;
                        }),
                    catch: (cause) =>
                      new T4SessionBoxError({
                        operation: "start",
                        boxId: box.boxId,
                        reason: cause instanceof Error ? cause.message : String(cause),
                        cause,
                      }),
                  }).pipe(Effect.tapError((err) => rollbackProvision(err)));
                  startedExistingInstanceId = info.instanceId || box.instanceId;
                  updated = yield* clearHomeFoldersCopiedIfSet(updated);
                  const now = yield* nowIso;
                  updated =
                    (yield* store
                      .updateBox(box.boxId, {
                        instanceId: startedExistingInstanceId,
                        privateIp: info.privateIp ?? box.privateIp,
                        directEndpoint: info.directEndpoint ?? box.directEndpoint,
                        az: info.az ?? box.az,
                        state: "provisioning",
                        stoppedAt: null,
                        ...(previousFailClosedError !== null ? {} : { error: null }),
                        updatedAt: now,
                      })
                      .pipe(Effect.orElseSucceed(() => null))) ?? box;
                } else if (isEc2GoneState(describedState)) {
                  needFreshLaunch = true;
                } else {
                  const err = new T4SessionBoxError({
                    operation: "describe",
                    boxId: box.boxId,
                    reason: `instance ${box.instanceId} is in unknown/unrecognized state '${described.state}'; refusing to terminate or replace`,
                  });
                  const errNow = yield* nowIso;
                  yield* store
                    .updateBox(box.boxId, {
                      error: withPreservedFailClosedError(err.message),
                      updatedAt: errNow,
                    })
                    .pipe(Effect.ignore);
                  return yield* err;
                }
              } else if (box.state === "error") {
                if (box.instanceId) {
                  const described = yield* Effect.tryPromise({
                    try: () =>
                      awsDriver.describe({ boxId: box.boxId, instanceId: box.instanceId! }),
                    catch: (cause) =>
                      new T4SessionBoxError({
                        operation: "describe",
                        boxId: box.boxId,
                        reason: cause instanceof Error ? cause.message : String(cause),
                        cause,
                      }),
                  }).pipe(
                    Effect.tapError((err) =>
                      Effect.gen(function* () {
                        const errNow = yield* nowIso;
                        yield* store
                          .updateBox(box.boxId, {
                            error: withPreservedFailClosedError(err.message),
                            updatedAt: errNow,
                          })
                          .pipe(Effect.ignore);
                      }),
                    ),
                  );
                  const describedState = described.state.trim().toLowerCase();
                  if (describedState === "running" || describedState === "pending") {
                    updated = yield* markPersistentSpotForOnDemandMigration(
                      updated,
                      described,
                      "error_recover_running",
                    );
                    if (described.privateIp && described.privateIp !== updated.privateIp) {
                      const now = yield* nowIso;
                      updated =
                        (yield* store
                          .updateBox(box.boxId, {
                            privateIp: described.privateIp,
                            updatedAt: now,
                          })
                          .pipe(Effect.orElseSucceed(() => null))) ?? updated;
                    }
                    runningNeedsHealthWaitAndRebootstrap = true;
                    recoveredRunningInstance = true;
                    hydrateSnapshot = false;
                    includeArtifactsBundle = false;
                    yield* emitStatus("Recovering session box...");
                  } else if (describedState === "stopped" || describedState === "stopping") {
                    updated = yield* markPersistentSpotForOnDemandMigration(
                      updated,
                      described,
                      "error_recover_stopped",
                    );
                    if (
                      hasPendingHydration &&
                      box.snapshotPath !== null &&
                      NodeFS.existsSync(box.snapshotPath)
                    ) {
                      hydrateSnapshot = true;
                    } else {
                      // An error-state box whose EC2 stopped never flushed cleanly; omit the server artifacts bundle.
                      includeArtifactsBundle = false;
                    }
                    yield* emitStatus(
                      hydrateSnapshot
                        ? "Restoring session box from snapshot..."
                        : "Starting stopped session box from error state...",
                    );
                    const info = yield* Effect.tryPromise({
                      try: () =>
                        awsDriver
                          .start({ boxId: box.boxId, instanceId: box.instanceId! })
                          .then((startInfo) => {
                            const startedId = startInfo.instanceId || box.instanceId!;
                            if (wakeInterrupted && startedId) {
                              void awsDriver
                                .stop({ boxId: box.boxId, instanceId: startedId })
                                .catch(() => {});
                            }
                            return startInfo;
                          }),
                      catch: (cause) =>
                        new T4SessionBoxError({
                          operation: "start",
                          boxId: box.boxId,
                          reason: cause instanceof Error ? cause.message : String(cause),
                          cause,
                        }),
                    }).pipe(Effect.tapError((err) => rollbackProvision(err)));
                    startedExistingInstanceId = info.instanceId || box.instanceId;
                    updated = yield* clearHomeFoldersCopiedIfSet(updated);
                    const now = yield* nowIso;
                    updated = !includeArtifactsBundle
                      ? yield* withBoxMetaLock(
                          box.boxId,
                          Effect.gen(function* () {
                            const latestForMeta = (yield* getBoxById(box.boxId)) ?? updated;
                            return (
                              (yield* store
                                .updateBox(box.boxId, {
                                  instanceId: startedExistingInstanceId,
                                  privateIp: info.privateIp ?? updated.privateIp,
                                  directEndpoint: info.directEndpoint ?? updated.directEndpoint,
                                  az: info.az ?? updated.az,
                                  state: "provisioning",
                                  stoppedAt: null,
                                  ...(previousFailClosedError !== null ? {} : { error: null }),
                                  sessionMetadataJson: mergePreserveLocalArtifactsOnNextWake(
                                    latestForMeta.sessionMetadataJson,
                                    latestForMeta.threadId,
                                    true,
                                  ),
                                  updatedAt: now,
                                })
                                .pipe(Effect.orElseSucceed(() => null))) ?? latestForMeta
                            );
                          }),
                        )
                      : ((yield* store
                          .updateBox(box.boxId, {
                            instanceId: startedExistingInstanceId,
                            privateIp: info.privateIp ?? updated.privateIp,
                            directEndpoint: info.directEndpoint ?? updated.directEndpoint,
                            az: info.az ?? updated.az,
                            state: "provisioning",
                            stoppedAt: null,
                            ...(previousFailClosedError !== null ? {} : { error: null }),
                            updatedAt: now,
                          })
                          .pipe(Effect.orElseSucceed(() => null))) ?? updated);
                  } else if (isEc2GoneState(describedState)) {
                    const safety = yield* verifySnapshotSafeForHibernation(box);
                    const canRecoverGoneArtifactsOnly =
                      !safety.safe &&
                      safety.reason === "spot_reclaim_artifacts_unsynced" &&
                      (yield* verifySnapshotSafeForHibernation({ ...box, error: null })).safe;
                    if (!safety.safe && !canRecoverGoneArtifactsOnly) {
                      const err = new T4SessionBoxError({
                        operation: "describe",
                        boxId: box.boxId,
                        reason: `EC2 instance ${box.instanceId} is ${described.state} and no safe snapshot is available (${safety.reason}); refusing to launch empty replacement`,
                      });
                      const errNow = yield* nowIso;
                      yield* store
                        .updateBox(box.boxId, { error: err.message, updatedAt: errNow })
                        .pipe(Effect.ignore);
                      return yield* err;
                    }
                    if (isAwsSpotInstance(described) && updated.pricingMode !== "on-demand") {
                      const now = yield* nowIso;
                      updated =
                        (yield* store
                          .updateBox(box.boxId, { pricingMode: "on-demand", updatedAt: now })
                          .pipe(Effect.orElseSucceed(() => null))) ?? updated;
                    }
                    errorNeedsFreshLaunch = true;
                    needFreshLaunch = true;
                  } else {
                    const err = new T4SessionBoxError({
                      operation: "describe",
                      boxId: box.boxId,
                      reason: `instance ${box.instanceId} is in unknown/unrecognized state '${described.state}'; refusing to terminate or replace`,
                    });
                    const errNow = yield* nowIso;
                    yield* store
                      .updateBox(box.boxId, {
                        error: withPreservedFailClosedError(err.message),
                        updatedAt: errNow,
                      })
                      .pipe(Effect.ignore);
                    return yield* err;
                  }
                } else if (box.snapshotPath !== null) {
                  if (!NodeFS.existsSync(box.snapshotPath)) {
                    return yield* new T4SessionBoxError({
                      operation: "ensure-ready",
                      boxId: box.boxId,
                      reason: "error box snapshot file is missing; refusing to launch empty box",
                    });
                  }
                  if (box.snapshotSha256 !== null) {
                    const diskSha = yield* Effect.tryPromise({
                      try: () => NodeFS.promises.readFile(box.snapshotPath!).then(sha256Hex),
                      catch: (cause) =>
                        new T4SessionBoxError({
                          operation: "ensure-ready",
                          boxId: box.boxId,
                          reason: "error box snapshot file is unreadable",
                          cause,
                        }),
                    });
                    if (diskSha !== box.snapshotSha256) {
                      return yield* new T4SessionBoxError({
                        operation: "ensure-ready",
                        boxId: box.boxId,
                        reason:
                          "error box snapshot checksum mismatch; refusing to launch empty box",
                      });
                    }
                  }
                  errorNeedsFreshLaunch = true;
                  needFreshLaunch = true;
                } else if (previousFailClosedError !== null) {
                  return yield* new T4SessionBoxError({
                    operation: "ensure-ready",
                    boxId: box.boxId,
                    reason: `error box has fail-closed state (${previousFailClosedError}) without instance or snapshot`,
                  });
                } else {
                  errorNeedsFreshLaunch = true;
                  needFreshLaunch = true;
                }
              } else {
                needFreshLaunch = true;
              }

              if (needFreshLaunch) {
                hydrateSnapshot =
                  updated.snapshotPath !== null && NodeFS.existsSync(updated.snapshotPath);
                yield* emitStatus(
                  hydrateSnapshot
                    ? "Restoring hibernated session box from snapshot..."
                    : "Provisioning ephemeral EC2 session box...",
                );
                const repo = resolveRepoNameForLaunch(updated, cfg);
                const launchPricingMode: SessionBoxPricingMode =
                  cfg.pricingMode === "on-demand" ? "on-demand" : updated.pricingMode;
                const info = yield* Effect.tryPromise({
                  try: () =>
                    awsDriver
                      .launch({
                        boxId: updated.boxId,
                        threadId: updated.threadId,
                        repo,
                        client: cfg.client,
                        projectId: updated.projectId,
                        worktreePath: updated.worktreePath,
                        branch: updated.branch,
                        pricingMode: launchPricingMode,
                        instanceType: updated.instanceType ?? cfg.instanceType,
                        relayIp: cfg.relayIp,
                        publicKeyB64: keyPair.publicKeyB64,
                        ed25519PubFile: keyPair.publicKeyPath,
                      })
                      .then((launchInfo) => {
                        if (wakeInterrupted && launchInfo.instanceId) {
                          void awsDriver
                            .terminate({ boxId: updated.boxId, instanceId: launchInfo.instanceId })
                            .catch(() => {});
                        }
                        return launchInfo;
                      }),
                  catch: (cause) =>
                    new T4SessionBoxError({
                      operation: "launch",
                      boxId: updated.boxId,
                      reason: cause instanceof Error ? cause.message : String(cause),
                      cause,
                    }),
                }).pipe(Effect.tapError((err) => rollbackProvision(err)));
                newlyLaunchedInstanceId = info.instanceId || null;
                const now = yield* nowIso;
                updated = yield* withBoxMetaLock(
                  box.boxId,
                  Effect.gen(function* () {
                    const latestForMeta = (yield* getBoxById(box.boxId)) ?? updated;
                    return (
                      (yield* store
                        .updateBox(box.boxId, {
                          instanceId: info.instanceId,
                          privateIp: info.privateIp,
                          directEndpoint:
                            info.directEndpoint ??
                            (runningNeedsFreshLaunch ||
                            migratedStoppedSpotToFreshLaunch ||
                            errorNeedsFreshLaunch
                              ? null
                              : box.directEndpoint),
                          az: info.az ?? box.az,
                          instanceType: info.instanceType ?? box.instanceType,
                          ...(launchPricingMode !== latestForMeta.pricingMode
                            ? { pricingMode: launchPricingMode }
                            : {}),
                          state: "provisioning",
                          stoppedAt: null,
                          hibernatedAt: null,
                          ...(hydrateSnapshot
                            ? {
                                sessionMetadataJson: mergePendingSnapshotHydration(
                                  latestForMeta.sessionMetadataJson,
                                  box.threadId,
                                  true,
                                ),
                              }
                            : {}),
                          error: null,
                          updatedAt: now,
                        })
                        .pipe(Effect.orElseSucceed(() => null))) ?? latestForMeta
                    );
                  }),
                );
              }

              const target = yield* Effect.gen(function* () {
                let built = buildTarget(updated);
                if (built === null) {
                  return yield* new T4SessionBoxError({
                    operation: "ensure-ready",
                    boxId: updated.boxId,
                    reason: "instance launched without privateIp or directEndpoint",
                  });
                }

                if (
                  runningNeedsHealthWaitAndRebootstrap &&
                  updated.instanceId !== null &&
                  runningHealthRecheckMs > 0 &&
                  runningHealthRecheckMs < healthTimeoutMs
                ) {
                  const initialWaitMs = runningHealthRecheckMs;
                  const firstHealthy = yield* Effect.tryPromise({
                    try: () => waitForAgentHealthy(built!, initialWaitMs),
                    catch: (cause) =>
                      new T4SessionBoxError({
                        operation: "health-wait",
                        boxId: updated.boxId,
                        reason: cause instanceof Error ? cause.message : String(cause),
                        cause,
                      }),
                  }).pipe(
                    Effect.as(true),
                    Effect.orElseSucceed(() => false),
                  );
                  if (!firstHealthy) {
                    const rechecked = yield* Effect.tryPromise({
                      try: () =>
                        awsDriver.describe({
                          boxId: updated.boxId,
                          instanceId: updated.instanceId!,
                        }),
                      catch: (cause) =>
                        new T4SessionBoxError({
                          operation: "health-wait-describe",
                          boxId: updated.boxId,
                          reason: cause instanceof Error ? cause.message : String(cause),
                          cause,
                        }),
                    }).pipe(
                      Effect.tapError((cause) =>
                        Effect.logWarning(
                          "t4 session box mid-wait describe recheck failed; continuing health wait",
                          { boxId: updated.boxId, instanceId: updated.instanceId, cause },
                        ),
                      ),
                      Effect.orElseSucceed(() => null),
                    );
                    if (rechecked !== null) {
                      updated = yield* markPersistentSpotForOnDemandMigration(
                        updated,
                        rechecked,
                        "health_wait_recheck",
                      );
                      const recheckedState = rechecked.state.trim().toLowerCase();
                      if (recheckedState === "stopped" || recheckedState === "stopping") {
                        if (entry.onlyIfRunning) {
                          return yield* new T4SessionBoxError({
                            operation: "rebootstrap",
                            boxId: updated.boxId,
                            reason: `EC2 instance ${updated.instanceId} is ${rechecked.state}`,
                          });
                        }
                        yield* Effect.logWarning(
                          "t4 session box transitioned from running to stopped/stopping during health wait; starting EC2 instance",
                          {
                            boxId: updated.boxId,
                            instanceId: updated.instanceId,
                            ec2State: rechecked.state,
                          },
                        );
                        const startInfo = yield* Effect.tryPromise({
                          try: () =>
                            awsDriver
                              .start({ boxId: updated.boxId, instanceId: updated.instanceId! })
                              .then((info) => {
                                const startedId = info.instanceId || updated.instanceId!;
                                if (wakeInterrupted && startedId) {
                                  void awsDriver
                                    .stop({ boxId: updated.boxId, instanceId: startedId })
                                    .catch(() => {});
                                }
                                return info;
                              }),
                          catch: (cause) =>
                            new T4SessionBoxError({
                              operation: "start",
                              boxId: updated.boxId,
                              reason: cause instanceof Error ? cause.message : String(cause),
                              cause,
                            }),
                        });
                        startedExistingInstanceId = startInfo.instanceId || updated.instanceId;
                        updated = yield* clearHomeFoldersCopiedIfSet(updated);
                        recoveredRunningInstance = false;
                        recoveredStoppedRunningInstance = true;
                        const now = yield* nowIso;
                        updated = yield* withBoxMetaLock(
                          updated.boxId,
                          Effect.gen(function* () {
                            const latestForMeta = (yield* getBoxById(updated.boxId)) ?? updated;
                            return (
                              (yield* store
                                .updateBox(updated.boxId, {
                                  instanceId: startedExistingInstanceId,
                                  privateIp: startInfo.privateIp ?? updated.privateIp,
                                  directEndpoint:
                                    startInfo.directEndpoint ?? updated.directEndpoint,
                                  az: startInfo.az ?? updated.az,
                                  state: "provisioning",
                                  stoppedAt: null,
                                  error: null,
                                  sessionMetadataJson: mergePreserveLocalArtifactsOnNextWake(
                                    latestForMeta.sessionMetadataJson,
                                    latestForMeta.threadId,
                                    true,
                                  ),
                                  updatedAt: now,
                                })
                                .pipe(Effect.orElseSucceed(() => null))) ?? latestForMeta
                            );
                          }),
                        );
                        const rebuilt = buildTarget(updated);
                        if (rebuilt === null) {
                          return yield* new T4SessionBoxError({
                            operation: "ensure-ready",
                            boxId: updated.boxId,
                            reason: "instance started without privateIp or directEndpoint",
                          });
                        }
                        built = rebuilt;
                      } else if (recheckedState === "running" || recheckedState === "pending") {
                        if (recheckedState === "running")
                          yield* restartIfSilent(updated, rechecked);
                        if (rechecked.privateIp && rechecked.privateIp !== updated.privateIp) {
                          const now = yield* nowIso;
                          updated =
                            (yield* store
                              .updateBox(updated.boxId, {
                                privateIp: rechecked.privateIp,
                                updatedAt: now,
                              })
                              .pipe(Effect.orElseSucceed(() => null))) ?? updated;
                          const rebuilt = buildTarget(updated);
                          if (rebuilt !== null) {
                            built = rebuilt;
                          }
                        }
                      } else if (isEc2GoneState(recheckedState)) {
                        return yield* new T4SessionBoxError({
                          operation: "health-wait",
                          boxId: updated.boxId,
                          reason: `EC2 instance ${updated.instanceId} entered ${rechecked.state} while waiting for /health`,
                        });
                      }
                    }
                    const remainingWaitMs = Math.max(
                      healthPollIntervalMs,
                      healthTimeoutMs - initialWaitMs,
                    );
                    yield* Effect.tryPromise({
                      try: () => waitForAgentHealthy(built!, remainingWaitMs),
                      catch: (cause) =>
                        new T4SessionBoxError({
                          operation: "health-wait",
                          boxId: updated.boxId,
                          reason: cause instanceof Error ? cause.message : String(cause),
                          cause,
                        }),
                    });
                  }
                } else {
                  yield* Effect.tryPromise({
                    try: () => waitForAgentHealthy(built!),
                    catch: (cause) =>
                      new T4SessionBoxError({
                        operation: "health-wait",
                        boxId: updated.boxId,
                        reason: cause instanceof Error ? cause.message : String(cause),
                        cause,
                      }),
                  });
                }

                if (cfg.previewProxyUrl !== null && updated.privateIp !== null) {
                  if (cfg.devPortRange !== null) {
                    const hadLeaseBefore =
                      (yield* store
                        .getPreviewPortByBoxId(updated.boxId)
                        .pipe(Effect.orElseSucceed(() => null))) !== null;
                    const leased = yield* leasePreviewPorts({
                      boxId: updated.boxId,
                      threadId: updated.threadId,
                      preferredLo: updated.preferredPortLo,
                    }).pipe(
                      Effect.tapError((cause) =>
                        Effect.logWarning(
                          "t4 session box preview port lease before bootstrap failed; continuing without preview ports",
                          { boxId: updated.boxId, cause },
                        ),
                      ),
                      Effect.orElseSucceed(() => null),
                    );
                    if (leased !== null && !hadLeaseBefore) {
                      leasedPreviewPortsDuringWake = true;
                    }
                  } else {
                    yield* Effect.logWarning(
                      "t4 session box skipping preview port lease before bootstrap: DEV_PORT_RANGE not configured",
                      { boxId: updated.boxId },
                    );
                  }
                } else if (cfg.previewProxyUrl === null) {
                  yield* Effect.logDebug(
                    "t4 session box skipping preview port lease before bootstrap: previewProxyUrl not configured",
                    { boxId: updated.boxId },
                  );
                }

                yield* bootstrapTarget(updated, built, {
                  hydrateSnapshot,
                  disk:
                    needFreshLaunch || hydrateSnapshot
                      ? "new"
                      : initialHomeFoldersCopied
                        ? "checked"
                        : "unchecked",
                  includeArtifactsBundle,
                });
                if (hydrateSnapshot) {
                  // A saved copy holds nothing git ignores, so set the worktree up like a new one
                  // (AI-940). In bash, like the terminal of a new worktree.
                  const setupCommand =
                    (yield* readSetupCommand(updated.threadId)) ?? PLAIN_WORKTREE_SETUP;
                  yield* Effect.tryPromise({
                    try: () =>
                      runRemoteCommand(built, {
                        command: "bash",
                        args: [
                          "-c",
                          `unset T3CODE_WORKTREE_PATH T3CODE_PROJECT_ROOT; ${setupCommand}`,
                        ],
                        cwd: updated.worktreePath,
                        cgroup: "work",
                        timeoutMs: 60_000,
                      }),
                    catch: (cause) =>
                      new T4SessionBoxError({
                        operation: "post-hydrate-setup",
                        boxId: updated.boxId,
                        reason: cause instanceof Error ? cause.message : String(cause),
                        cause,
                      }),
                  }).pipe(
                    Effect.tap((setupRes) =>
                      setupRes.code !== 0
                        ? Effect.logWarning("t4 session box post-hydrate setup exited non-zero", {
                            boxId: updated.boxId,
                            worktreePath: updated.worktreePath,
                            exitCode: setupRes.code,
                            stderr: setupRes.stderr.slice(0, 500),
                          })
                        : Effect.void,
                    ),
                    Effect.tapError((cause) =>
                      Effect.logWarning("t4 session box post-hydrate setup failed", {
                        boxId: updated.boxId,
                        worktreePath: updated.worktreePath,
                        cause,
                      }),
                    ),
                    Effect.ignore,
                  );
                }
                return built;
              }).pipe(Effect.tapError((err) => rollbackProvision(err)));

              const finalBox = yield* withBoxMetaLock(
                updated.boxId,
                Effect.gen(function* () {
                  const latestBeforeReady = (yield* getBoxById(updated.boxId)) ?? updated;
                  const latestMetaBeforeReady = parseSessionMetadataJson(
                    latestBeforeReady.sessionMetadataJson,
                  );
                  const shouldClearPendingHydration =
                    hydrateSnapshot || latestMetaBeforeReady.pendingSnapshotHydration === true;
                  const shouldClearOnDemandMigration =
                    newlyLaunchedInstanceId !== null &&
                    latestBeforeReady.pricingMode === "on-demand" &&
                    latestMetaBeforeReady.needsOnDemandMigration === true;
                  const shouldClearPreserveArtifacts =
                    latestMetaBeforeReady.preserveLocalArtifactsOnNextWake === true;
                  const shouldClearHomeFoldersCopied =
                    latestMetaBeforeReady.homeFoldersCopied === true;
                  let nextMetaJson = latestBeforeReady.sessionMetadataJson;
                  if (shouldClearPendingHydration) {
                    nextMetaJson = mergePendingSnapshotHydration(
                      nextMetaJson,
                      updated.threadId,
                      false,
                    );
                  }
                  if (shouldClearOnDemandMigration) {
                    nextMetaJson = mergeNeedsOnDemandMigration(
                      nextMetaJson,
                      updated.threadId,
                      false,
                    );
                  }
                  if (shouldClearPreserveArtifacts) {
                    nextMetaJson = mergePreserveLocalArtifactsOnNextWake(
                      nextMetaJson,
                      updated.threadId,
                      false,
                    );
                  }
                  if (shouldClearHomeFoldersCopied) {
                    nextMetaJson = mergeHomeFoldersCopied(
                      nextMetaJson,
                      updated.threadId,
                      NOT_CHECKED,
                    );
                  }
                  const readyAt = yield* nowIso;
                  const shouldTouchNow = entry.touchesActivity;
                  const nextBox = (yield* store
                    .updateBox(updated.boxId, {
                      state: "running",
                      ...(shouldTouchNow ? { lastActiveAt: readyAt } : {}),
                      stoppedAt: null,
                      error: null,
                      ...(shouldClearPendingHydration ||
                      shouldClearOnDemandMigration ||
                      shouldClearPreserveArtifacts ||
                      shouldClearHomeFoldersCopied
                        ? { sessionMetadataJson: nextMetaJson }
                        : {}),
                      updatedAt: readyAt,
                    })
                    .pipe(Effect.orElseSucceed(() => null))) ?? {
                    ...updated,
                    state: "running" as const,
                  };
                  if (shouldTouchNow) {
                    entry.touchedActivity = true;
                  }
                  finalizedReady = true;
                  return nextBox;
                }),
              );

              return { kind: "ready" as const, value: { box: finalBox, target } };
            }).pipe(
              Effect.onInterrupt(() =>
                Effect.gen(function* () {
                  wakeInterrupted = true;
                  if (
                    !finalizedReady &&
                    (newlyLaunchedInstanceId !== null ||
                      startedExistingInstanceId !== null ||
                      leasedPreviewPortsDuringWake)
                  ) {
                    yield* rollbackProvision(
                      new T4SessionBoxError({
                        operation: "ensure-ready",
                        boxId: box.boxId,
                        reason: "wake interrupted during shutdown",
                      }),
                    );
                  }
                }),
              ),
            );
          }),
        ).pipe(
          Effect.catchIf(
            (err) =>
              claimedSlot &&
              AWS_FULL_RE.test(err.reason) &&
              [...entry.callers].some((caller) => caller.waitUntilFree),
            () => Effect.succeed({ kind: "refused-by-aws" as const }),
          ),
        );

        if (attempt.kind === "ready") {
          return attempt.value;
        }
        if (attempt.kind === "refused-by-aws") {
          refusedByAws = true;
          claimedSlot = false;
          yield* giveBackRefusedSlot(boxId);
        }
      }
    }).pipe(
      Effect.ensuring(releaseWakeGuards),
      Effect.onExit((exit) =>
        Effect.sync(() => {
          if (inFlightWakes.get(boxId) === entry) {
            inFlightWakes.delete(boxId);
          }
        }).pipe(Effect.andThen(Deferred.done(entry.deferred, exit))),
      ),
    );
  };

  const enqueueOrJoinBoxWake = (
    initial: T4SessionBoxRow,
    opts: {
      readonly touchActivity: boolean;
      readonly onStatus?: ((status: string) => Effect.Effect<void>) | undefined;
      readonly runningRecovery: RunningRecoveryHint | null;
      readonly onlyIfRunning: boolean;
      readonly waitUntilFree?: boolean | undefined;
    },
  ): Effect.Effect<ReadySessionBox, T4SessionBoxError> => {
    const boxId = initial.boxId;
    const shouldTouch = opts.touchActivity;
    return Effect.acquireUseRelease(
      Effect.gen(function* () {
        const caller: WakeCaller = {
          waitUntilFree: opts.waitUntilFree === true,
          sinceMs: performance.now(),
          gaveUp: Deferred.makeUnsafe<never, T4SessionBoxError>(),
        };
        const existing = inFlightWakes.get(boxId);
        if (existing !== undefined) {
          existing.callers.add(caller);
          if (opts.onStatus !== undefined) {
            existing.statusListeners.add(opts.onStatus);
          }
          if (!opts.onlyIfRunning) {
            existing.onlyIfRunning = false;
          }
          if (opts.runningRecovery !== null && existing.runningRecovery === null) {
            existing.runningRecovery = opts.runningRecovery;
          }
          if (shouldTouch) {
            existing.touchesActivity = true;
            if (!existing.released && !existing.activityGuardHeld) {
              existing.activityGuardHeld = true;
              activityWakingBoxCounts.set(boxId, (activityWakingBoxCounts.get(boxId) ?? 0) + 1);
            }
          }
          return { entry: existing, caller, listener: opts.onStatus };
        }

        const created: InFlightWake = {
          deferred: Deferred.makeUnsafe<ReadySessionBox, T4SessionBoxError>(),
          callers: new Set([caller]),
          statusListeners: new Set(),
          touchesActivity: shouldTouch,
          touchedActivity: false,
          activityGuardHeld: false,
          released: false,
          runningRecovery: opts.runningRecovery,
          onlyIfRunning: opts.onlyIfRunning,
        };
        if (opts.onStatus !== undefined) {
          created.statusListeners.add(opts.onStatus);
        }
        inFlightWakes.set(boxId, created);

        // Fork in managerScope so caller fiber interruption never aborts an in-flight EC2 launch/start/bootstrap.
        const fiber = yield* runDeduplicatedBoxWake(initial, created).pipe(
          Effect.catch(() => Effect.void),
          Effect.asVoid,
          Effect.forkIn(managerScope, { startImmediately: true }),
        );
        if (!Deferred.isDoneUnsafe(created.deferred)) {
          const immediateExit = fiber.pollUnsafe();
          if (immediateExit !== undefined) {
            created.released = true;
            if (inFlightWakes.get(boxId) === created) {
              inFlightWakes.delete(boxId);
            }
            yield* Deferred.done(
              created.deferred,
              Exit.isFailure(immediateExit)
                ? Exit.failCause(immediateExit.cause)
                : Exit.fail(
                    new T4SessionBoxError({
                      operation: "ensure-ready",
                      boxId,
                      reason: "wake fiber exited without result",
                    }),
                  ),
            );
          }
        }
        return { entry: created, caller, listener: opts.onStatus };
      }),
      (handle) =>
        Effect.gen(function* () {
          const outsideLane = yield* OutsideEffectLane;
          const ready = yield* outsideLane(
            Effect.raceFirst(
              Deferred.await(handle.entry.deferred),
              Deferred.await(handle.caller.gaveUp),
            ),
          );
          if (shouldTouch && !handle.entry.touchedActivity) {
            yield* touchActivity(ready.box.boxId);
            const refreshed = (yield* getBoxById(ready.box.boxId)) ?? ready.box;
            return { box: refreshed, target: ready.target };
          }
          return ready;
        }),
      (handle) =>
        Effect.sync(() => {
          handle.entry.callers.delete(handle.caller);
          if (handle.listener !== undefined) {
            handle.entry.statusListeners.delete(handle.listener);
          }
        }),
    );
  };

  const rebootstrapRunningBox = Effect.fn("T4SessionBoxManager.rebootstrapRunningBox")(function* (
    box: T4SessionBoxRow,
    _target: SessionBoxTarget,
    opts?: {
      readonly touchActivity?: boolean;
      readonly observedGeneration?: number;
      readonly onStatus?: ((status: string) => Effect.Effect<void>) | undefined;
      readonly onlyIfRunning?: boolean;
      readonly waitUntilFree?: boolean | undefined;
    },
  ): Effect.fn.Return<ReadySessionBox, T4SessionBoxError> {
    const observedGeneration =
      opts?.observedGeneration ?? verifiedBootstrapByBox.get(box.boxId)?.generation ?? 0;
    const touch = opts?.touchActivity ?? false;
    const onlyIfRunning = opts?.onlyIfRunning ?? true;
    const ready = yield* enqueueOrJoinBoxWake(box, {
      touchActivity: touch,
      onStatus: opts?.onStatus,
      runningRecovery: { kind: "rebootstrap", observedGeneration },
      onlyIfRunning,
      waitUntilFree: opts?.waitUntilFree,
    });
    // If we joined a prior wake that completed before our observed reboot, run one fresh re-bootstrap.
    const currentGen = verifiedBootstrapByBox.get(box.boxId)?.generation ?? 0;
    if (currentGen <= observedGeneration) {
      const freshBox = (yield* getBoxById(box.boxId)) ?? ready.box;
      if (!onlyIfRunning || freshBox.state === "running") {
        return yield* enqueueOrJoinBoxWake(freshBox, {
          touchActivity: touch,
          onStatus: opts?.onStatus,
          runningRecovery: { kind: "rebootstrap", observedGeneration },
          onlyIfRunning,
          waitUntilFree: opts?.waitUntilFree,
        });
      }
    }
    return ready;
  });

  const recoverUnbootstrappedRunningBox = Effect.fn(
    "T4SessionBoxManager.recoverUnbootstrappedRunningBox",
  )(function* (
    boxId: string,
    opts: { readonly observedGeneration: number; readonly touchActivity: boolean },
  ): Effect.fn.Return<ReadySessionBox | null, T4SessionBoxError> {
    const box = yield* getBoxById(boxId);
    if (box === null) return null;
    if (box.state === "provisioning" && inFlightWakes.has(boxId)) {
      yield* Effect.logInfo(
        "t4 session box received 412 box_not_bootstrapped while wake/bootstrap is in flight; joining active wake",
        { boxId: box.boxId, instanceId: box.instanceId },
      );
      return yield* enqueueOrJoinBoxWake(box, {
        touchActivity: opts.touchActivity,
        runningRecovery: null,
        onlyIfRunning: false,
      });
    }
    if (box.state !== "running") return null;
    const target = buildTarget(box);
    if (target === null) return null;

    const currentVerified = verifiedBootstrapByBox.get(boxId);
    if (
      currentVerified !== undefined &&
      box.instanceId !== null &&
      currentVerified.instanceId === box.instanceId &&
      currentVerified.generation > opts.observedGeneration
    ) {
      if (opts.touchActivity) yield* touchActivity(box.boxId);
      const fresh = (yield* getBoxById(box.boxId)) ?? box;
      return { box: fresh, target };
    }

    if (currentVerified === undefined || currentVerified.generation <= opts.observedGeneration) {
      verifiedBootstrapByBox.delete(boxId);
    }

    yield* Effect.logWarning(
      "t4 session box received 412 box_not_bootstrapped; re-bootstrapping running box and retrying once",
      { boxId: box.boxId, instanceId: box.instanceId },
    );

    return yield* rebootstrapRunningBox(box, target, {
      touchActivity: opts.touchActivity,
      observedGeneration: opts.observedGeneration,
      onlyIfRunning: true,
    });
  });

  const recoverTransientConnectFailure = Effect.fn(
    "T4SessionBoxManager.recoverTransientConnectFailure",
  )(function* (
    boxId: string,
    opts: {
      readonly observedGeneration: number;
      readonly touchActivity: boolean;
      readonly reason: string;
    },
  ): Effect.fn.Return<ReadySessionBox | null, T4SessionBoxError> {
    const box = yield* getBoxById(boxId);
    if (box === null || box.state === "terminated") return null;

    const currentVerified = verifiedBootstrapByBox.get(boxId);
    if (
      currentVerified !== undefined &&
      box.instanceId !== null &&
      currentVerified.instanceId === box.instanceId &&
      currentVerified.generation > opts.observedGeneration
    ) {
      const target = buildTarget(box);
      if (target !== null) {
        if (opts.touchActivity) yield* touchActivity(box.boxId);
        const fresh = (yield* getBoxById(box.boxId)) ?? box;
        return { box: fresh, target };
      }
    }

    if (currentVerified === undefined || currentVerified.generation <= opts.observedGeneration) {
      verifiedBootstrapByBox.delete(boxId);
    }

    yield* Effect.logWarning(
      "t4 session box transient pre-spawn relay/connect error; recovering box and retrying spawn once",
      {
        boxId: box.boxId,
        instanceId: box.instanceId,
        state: box.state,
        reason: opts.reason,
      },
    );

    const ready = yield* enqueueOrJoinBoxWake(box, {
      touchActivity: opts.touchActivity,
      runningRecovery: { kind: "health_failed", observedGeneration: opts.observedGeneration },
      onlyIfRunning: false,
    });

    const currentGen = verifiedBootstrapByBox.get(boxId)?.generation ?? 0;
    if (currentGen <= opts.observedGeneration) {
      verifiedBootstrapByBox.delete(boxId);
      const freshBox = (yield* getBoxById(boxId)) ?? ready.box;
      if (freshBox.state !== "terminated") {
        return yield* enqueueOrJoinBoxWake(freshBox, {
          touchActivity: opts.touchActivity,
          runningRecovery: { kind: "health_failed", observedGeneration: opts.observedGeneration },
          onlyIfRunning: false,
        });
      }
    }
    return ready;
  });

  const makeSpawnRetryOptions = (opts: {
    readonly boxId: string;
    readonly observedGeneration: number;
    readonly touchActivity: boolean;
    readonly operation: string;
    readonly allowTransientWake?: boolean;
    readonly signal?: AbortSignal | undefined;
  }): RemoteStdioRetryOptions => ({
    onNotBootstrapped: async () => {
      if (opts.signal?.aborted) return null;
      const recovered = await runEffectToPromise(
        recoverUnbootstrappedRunningBox(opts.boxId, {
          observedGeneration: opts.observedGeneration,
          touchActivity: opts.touchActivity,
        }).pipe(
          Effect.tapError((cause) =>
            Effect.logWarning(`t4 session box 412 recovery before ${opts.operation} retry failed`, {
              boxId: opts.boxId,
              cause,
            }),
          ),
          Effect.orElseSucceed(() => null),
        ),
      );
      if (opts.signal?.aborted) return null;
      return recovered?.target ?? null;
    },
    ...(opts.allowTransientWake !== false
      ? {
          onTransientConnectError: async (causeErr) => {
            if (opts.signal?.aborted) return null;
            const recovered = await runEffectToPromise(
              recoverTransientConnectFailure(opts.boxId, {
                observedGeneration: opts.observedGeneration,
                touchActivity: opts.touchActivity,
                reason: causeErr instanceof Error ? causeErr.message : String(causeErr),
              }).pipe(
                Effect.tapError((cause) =>
                  Effect.logWarning(
                    `t4 session box transient connect recovery before ${opts.operation} retry failed`,
                    { boxId: opts.boxId, cause },
                  ),
                ),
                Effect.orElseSucceed(() => null),
              ),
            );
            if (opts.signal?.aborted) return null;
            return recovered?.target ?? null;
          },
        }
      : {}),
  });

  const ensureBoxReady: T4SessionBoxManager["Service"]["ensureBoxReady"] = Effect.fn(
    "T4SessionBoxManager.ensureBoxReady",
  )(function* (threadOrBoxId, opts) {
    const shouldTouch = opts?.touchActivity !== false;
    const initial = (yield* getBoxById(threadOrBoxId)) ?? (yield* getBoxForThread(threadOrBoxId));
    if (initial === null) {
      return yield* new T4SessionBoxError({
        operation: "ensure-ready",
        threadId: threadOrBoxId,
        reason: "no session box found for thread or box id",
      });
    }

    if (initial.state === "terminated") {
      return yield* new T4SessionBoxError({
        operation: "ensure-ready",
        boxId: initial.boxId,
        reason: "session box is terminated",
      });
    }

    let runningRecovery: RunningRecoveryHint | null = null;

    // Fast path (<5ms): already running, not stopping, no wake in flight, and verified within 15s.
    if (
      initial.state === "running" &&
      !stoppingBoxes.has(initial.boxId) &&
      !inFlightWakes.has(initial.boxId)
    ) {
      const fastTarget = buildTarget(initial);
      if (fastTarget !== null) {
        const nowMs = yield* Clock.currentTimeMillis;
        const prev = verifiedBootstrapByBox.get(initial.boxId);
        if (
          prev !== undefined &&
          initial.instanceId !== null &&
          prev.instanceId === initial.instanceId &&
          nowMs - prev.verifiedAtMs < VERIFIED_BOOTSTRAP_FAST_PATH_TTL_MS
        ) {
          const cleared = yield* clearHomeFoldersCopiedIfSet(initial);
          if (shouldTouch) yield* touchActivity(initial.boxId);
          return { box: cleared, target: fastTarget };
        }

        const healthAttempt = yield* Effect.tryPromise({
          try: () => askHealth(fastTarget, fastHealthTimeoutMs),
          catch: (cause) =>
            new T4SessionBoxError({
              operation: "health-check",
              boxId: initial.boxId,
              reason: cause instanceof Error ? cause.message : String(cause),
              cause,
            }),
        }).pipe(
          Effect.map((health) => ({ ok: true as const, health })),
          Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
        );

        if (healthAttempt.ok && healthAttempt.health.ok) {
          if (!isHealthUnbootstrapped(healthAttempt.health, prev, initial.instanceId)) {
            yield* recordVerifiedBootstrap(initial.boxId, initial.instanceId, healthAttempt.health);
            if (!stoppingBoxes.has(initial.boxId) && !inFlightWakes.has(initial.boxId)) {
              const cleared = yield* clearHomeFoldersCopiedIfSet(initial);
              if (shouldTouch) yield* touchActivity(initial.boxId);
              return { box: cleared, target: fastTarget };
            }
          } else {
            yield* Effect.logWarning(
              "t4 session box health indicates reboot or unbootstrapped state; re-bootstrapping",
              {
                boxId: initial.boxId,
                instanceId: initial.instanceId,
                bootstrapped: healthAttempt.health.bootstrapped,
                bootId: healthAttempt.health.bootId ?? null,
                prevBootId: prev?.bootId ?? null,
                uptimeMs: healthAttempt.health.uptimeMs,
                prevUptimeMs: prev?.uptimeMs ?? null,
                codexLoginEqualAt: healthAttempt.health.codexLoginEqualAt ?? null,
              },
            );
            return yield* rebootstrapRunningBox(initial, fastTarget, {
              touchActivity: shouldTouch,
              observedGeneration: prev?.generation ?? 0,
              onStatus: opts?.onStatus,
              onlyIfRunning: false,
              waitUntilFree: opts?.waitUntilFree,
            });
          }
        } else {
          yield* Effect.logWarning(
            "t4 session box fast-path /health failed on running box; falling through to wake recovery",
            {
              boxId: initial.boxId,
              instanceId: initial.instanceId,
              reason: healthAttempt.ok ? "health ok=false" : healthAttempt.err.reason,
            },
          );
          verifiedBootstrapByBox.delete(initial.boxId);
          runningRecovery = {
            kind: "health_failed",
            observedGeneration: prev?.generation ?? 0,
          };
        }
      }
    }

    return yield* enqueueOrJoinBoxWake(initial, {
      touchActivity: shouldTouch,
      onStatus: opts?.onStatus,
      runningRecovery,
      onlyIfRunning: false,
      waitUntilFree: opts?.waitUntilFree,
    });
  });

  const provisionBoxForThread: T4SessionBoxManager["Service"]["provisionBoxForThread"] = Effect.fn(
    "T4SessionBoxManager.provisionBoxForThread",
  )(function* (input) {
    const cfg = getConfig();
    const boxId = `box-${NodeCrypto.randomBytes(6).toString("hex")}`;
    const worktreePath =
      input.worktreePath ?? NodePath.join(cfg.worktreesDir, sanitizeSlug(input.slug));
    const now = yield* nowIso;
    const cachedMeta = sessionMetadataByThread.get(input.threadId);
    const initialMeta: SessionBoxProviderMetadata | null =
      cachedMeta !== undefined || input.repoName !== undefined
        ? {
            provider: cachedMeta?.provider ?? null,
            nativeSessionId: cachedMeta?.nativeSessionId ?? null,
            claudeProjectSlug: cachedMeta?.claudeProjectSlug ?? null,
            antigravityProfileDir: cachedMeta?.antigravityProfileDir ?? null,
            repoName: input.repoName ?? cachedMeta?.repoName ?? null,
          }
        : null;
    if (initialMeta !== null) {
      sessionMetadataByThread.set(input.threadId, initialMeta);
    }
    const row: T4SessionBoxRow = {
      boxId,
      threadId: input.threadId,
      projectId: input.projectId,
      worktreePath,
      branch: input.branch,
      instanceId: null,
      privateIp: null,
      directEndpoint: cfg.mockEndpoint,
      az: null,
      instanceType: cfg.instanceType,
      pricingMode: cfg.pricingMode,
      state: "provisioning",
      lastActiveAt: now,
      stoppedAt: null,
      hibernatedAt: null,
      terminatedAt: null,
      snapshotPath: null,
      snapshotSha256: null,
      snapshotCreatedAt: null,
      cachedGitStatusJson: null,
      preferredPortLo: null,
      sessionMetadataJson: initialMeta !== null ? serializeSessionMetadataJson(initialMeta) : null,
      attachedThreadsJson: null,
      error: null,
      createdAt: now,
      updatedAt: now,
    };
    yield* store.upsertBox(row).pipe(
      Effect.mapError(
        (cause) =>
          new T4SessionBoxError({
            operation: "provision",
            boxId,
            threadId: input.threadId,
            reason: "failed inserting session box row",
            cause,
          }),
      ),
    );
    return yield* ensureBoxReady(boxId, { waitUntilFree: true });
  });

  const isStrictlyInsideDir = async (
    parentDir: string,
    candidatePath: string,
  ): Promise<boolean> => {
    const normParent = NodePath.resolve(parentDir);
    const normCand = NodePath.resolve(candidatePath);
    if (normCand === normParent || !normCand.startsWith(`${normParent}${NodePath.sep}`)) {
      return false;
    }
    try {
      const realParent = await NodeFS.promises.realpath(normParent);
      const realCand = await NodeFS.promises.realpath(normCand);
      return realCand !== realParent && realCand.startsWith(`${realParent}${NodePath.sep}`);
    } catch {
      return false;
    }
  };

  const isSameExistingPath = async (a: string, b: string): Promise<boolean> => {
    const normA = NodePath.resolve(a);
    const normB = NodePath.resolve(b);
    if (normA === normB) return true;
    try {
      return (await NodeFS.promises.realpath(normA)) === (await NodeFS.promises.realpath(normB));
    } catch {
      return false;
    }
  };

  const isExistingDirectory = async (targetPath: string): Promise<boolean> => {
    try {
      return (await NodeFS.promises.stat(targetPath)).isDirectory();
    } catch {
      return false;
    }
  };

  const unlinkBestEffort = (targetPath: string): void => {
    try {
      NodeFS.unlinkSync(targetPath);
    } catch {
      // File already removed or never created.
    }
  };

  const retireLocalWorktreeSafe = Effect.fn("T4SessionBoxManager.retireLocalWorktreeSafe")(
    function* (projectWorkspaceRoot: string, worktreePath: string, worktreesDir: string) {
      const removeRes = yield* Effect.tryPromise({
        try: () =>
          runExecFile(
            "git",
            ["-C", projectWorkspaceRoot, "worktree", "remove", "--force", worktreePath],
            { timeoutMs: 60_000 },
          ),
        catch: (cause) =>
          new T4SessionBoxError({
            operation: "migrate-retire-worktree",
            reason: cause instanceof Error ? cause.message : String(cause),
            cause,
          }),
      }).pipe(Effect.orElseSucceed(() => null));

      if (removeRes !== null && removeRes.code === 0) {
        return !(yield* Effect.promise(() => pathExists(worktreePath)));
      }

      const combinedOutput = `${removeRes?.stderr ?? ""}\n${removeRes?.stdout ?? ""}`;
      if (
        /not a working tree/i.test(combinedOutput) &&
        (yield* Effect.promise(() => isStrictlyInsideDir(worktreesDir, worktreePath))) &&
        !(yield* Effect.promise(() => isSameExistingPath(worktreePath, projectWorkspaceRoot)))
      ) {
        const removedByFallback = yield* Effect.tryPromise({
          try: async () => {
            // `NodeFS.promises.rm` asks for a whole tree at once and fills Node's four file threads.
            const removal = await runExecFile("rm", ["-rf", "--", worktreePath], {
              timeoutMs: 600_000,
            });
            if (removal.code !== 0) throw new Error(removal.stderr.trim() || "rm failed");
            return !(await pathExists(worktreePath));
          },
          catch: (cause) =>
            new T4SessionBoxError({
              operation: "migrate-retire-fallback",
              reason: cause instanceof Error ? cause.message : String(cause),
              cause,
            }),
        }).pipe(
          Effect.tapError((cause) =>
            Effect.logWarning("t4 session box migrate fallback worktree removal failed", {
              worktreePath,
              cause,
            }),
          ),
          Effect.orElseSucceed(() => false),
        );
        yield* Effect.tryPromise({
          try: () => runExecFile("git", ["-C", projectWorkspaceRoot, "worktree", "prune"]),
          catch: (cause) =>
            new T4SessionBoxError({
              operation: "migrate-retire-prune",
              reason: cause instanceof Error ? cause.message : String(cause),
              cause,
            }),
        }).pipe(Effect.ignore);
        return removedByFallback;
      }

      yield* Effect.logWarning("t4 session box migrate could not remove local worktree", {
        worktreePath,
        projectWorkspaceRoot,
        code: removeRes?.code ?? -1,
        stderr: (removeRes?.stderr ?? "").slice(0, 400),
      });
      return false;
    },
  );

  const migrateLocalThread: T4SessionBoxManager["Service"]["migrateLocalThread"] = Effect.fn(
    "T4SessionBoxManager.migrateLocalThread",
  )(function* (input) {
    const cfg = getConfig();
    if (!cfg.enabled) {
      return {
        ok: false,
        reason: "disabled",
        detail: "Session boxes are not enabled in configuration",
      } as const;
    }
    if (!isProjectOptedIn(cfg, input.project)) {
      return {
        ok: false,
        reason: "not_opted_in",
        detail: `Project ${input.project.title || input.project.id} is not opted in to Session Boxes`,
      } as const;
    }

    const rawWorktree = input.worktreePath.trim();
    if (!rawWorktree || !NodePath.isAbsolute(rawWorktree)) {
      return {
        ok: false,
        reason: "invalid_worktree",
        detail: "worktreePath must be an absolute path",
      } as const;
    }
    const normalizedWorktree = NodePath.resolve(rawWorktree);

    return yield* withMigrationLock(
      normalizedWorktree,
      Effect.gen(function* () {
        const existingByThreadRaw = yield* getBoxForThread(input.threadId);
        const existingByThread =
          existingByThreadRaw !== null && existingByThreadRaw.state !== "terminated"
            ? existingByThreadRaw
            : null;
        const existingByPathRaw = yield* getBoxForPath(normalizedWorktree);
        const existingByPath =
          existingByPathRaw !== null && existingByPathRaw.state !== "terminated"
            ? existingByPathRaw
            : null;
        const existing = existingByThread ?? existingByPath;
        if (existing !== null) {
          let resolvedExisting = existing;
          if (
            existing.threadId !== input.threadId &&
            !getAttachedThreadsForBox(existing).has(input.threadId)
          ) {
            const attached = yield* attachThreadToWorktree({
              threadId: input.threadId,
              worktreePath: existing.worktreePath,
            });
            if (attached !== null) resolvedExisting = attached;
          }
          return {
            ok: true,
            alreadyMigrated: true,
            box: resolvedExisting,
            snapshotBytes: 0,
            snapshotSha256: resolvedExisting.snapshotSha256,
            localWorktreeRemoved: false,
          } as const;
        }

        if (
          yield* Effect.promise(() =>
            isSameExistingPath(normalizedWorktree, input.project.workspaceRoot),
          )
        ) {
          return {
            ok: false,
            reason: "main_repo_checkout",
            detail: "Cannot migrate the main project repository checkout",
          } as const;
        }

        if (!(yield* Effect.promise(() => isExistingDirectory(normalizedWorktree)))) {
          return {
            ok: false,
            reason: "invalid_worktree",
            detail: `Worktree directory does not exist: ${normalizedWorktree}`,
          } as const;
        }

        const dedupedAttached = [
          ...new Set(
            (input.attachedThreadIds ?? [])
              .map((id) => id.trim())
              .filter((id) => id.length > 0 && id !== input.threadId),
          ),
        ];
        const allThreadIds = [input.threadId, ...dedupedAttached];
        const checkAnyActive = Effect.fn("T4SessionBoxManager.migrateCheckAnyActive")(function* () {
          const checker = input.isThreadActive ?? defaultThreadActivityChecker;
          if (checker === null) return false;
          for (const tid of allThreadIds) {
            const active = yield* checker(tid).pipe(Effect.orElseSucceed(() => true));
            if (active) return true;
          }
          return false;
        });

        if (yield* checkAnyActive()) {
          return { ok: false, reason: "thread_active" } as const;
        }

        // Detach warm local provider runtimes before exporting so transcripts flush cleanly
        // and no local CLI continues operating against the worktree after migration.
        if (input.detachLocalSessions !== undefined) {
          yield* input.detachLocalSessions();
          if (yield* checkAnyActive()) {
            return { ok: false, reason: "thread_active" } as const;
          }
        }

        const boxId = `box-${NodeCrypto.randomBytes(6).toString("hex")}`;
        const snapshotPath = NodePath.join(cfg.snapshotDir, `${boxId}.tar.zst`);
        const normalizedProvider = normalizeSnapshotProvider(input.provider ?? null);
        const claudeProjectSlug =
          input.claudeProjectSlug?.trim() || normalizedWorktree.replace(/[^A-Za-z0-9]/g, "-");
        const repoName =
          input.repoName?.trim() ||
          (input.project.workspaceRoot
            ? NodePath.basename(NodePath.resolve(input.project.workspaceRoot))
            : null) ||
          null;
        const maxBytes =
          input.maxBytes ?? Math.min(cfg.maxSnapshotBytes, DEFAULT_LOCAL_SNAPSHOT_MAX_BYTES);

        const exportOutcome = yield* Effect.tryPromise({
          try: () =>
            exportLocalWorktreeSnapshot({
              worktreePath: normalizedWorktree,
              destPath: snapshotPath,
              threadId: input.threadId,
              attachedThreadIds: dedupedAttached,
              checkpointRefPrefixes: input.checkpointRefPrefixes ?? [],
              homeDir,
              provider: normalizedProvider,
              nativeSessionId: input.nativeSessionId ?? null,
              nativeSessionIds: input.nativeSessionIds ?? [],
              claudeProjectSlug,
              antigravityProfileDir: input.antigravityProfileDir ?? null,
              maxBytes,
            }),
          catch: (
            cause,
          ): T4LocalSnapshotTooLargeError | T4LocalSnapshotError | T4SessionBoxError => {
            if (isT4LocalSnapshotTooLargeError(cause) || isT4LocalSnapshotError(cause)) {
              return cause;
            }
            return new T4SessionBoxError({
              operation: "migrate-export",
              boxId,
              threadId: input.threadId,
              reason: cause instanceof Error ? cause.message : String(cause),
              cause,
            });
          },
        }).pipe(
          Effect.map(
            (
              result,
            ):
              | { readonly kind: "ok"; readonly result: typeof result }
              | {
                  readonly kind: "refuse";
                  readonly response: MigrateLocalThreadResult;
                } => ({ kind: "ok", result }),
          ),
          Effect.catchTags({
            T4LocalSnapshotTooLargeError: (err) =>
              Effect.succeed({
                kind: "refuse" as const,
                response: {
                  ok: false as const,
                  reason: "snapshot_too_large" as const,
                  detail: err.message,
                  totalBytes: err.totalBytes,
                  maxBytes: err.maxBytes,
                  ...(err.archiveBytes !== undefined ? { archiveBytes: err.archiveBytes } : {}),
                  ...(err.encodedBytes !== undefined ? { encodedBytes: err.encodedBytes } : {}),
                  ...(err.maxEncodedBytes !== undefined
                    ? { maxEncodedBytes: err.maxEncodedBytes }
                    : {}),
                  offenders: err.offenders,
                },
              }),
            T4LocalSnapshotError: (err) =>
              err.code === "unarchivable_special_file" || err.code === "invalid_input"
                ? Effect.succeed({
                    kind: "refuse" as const,
                    response: {
                      ok: false as const,
                      reason: "invalid_worktree" as const,
                      detail: err.message,
                    },
                  })
                : Effect.fail(
                    new T4SessionBoxError({
                      operation: "migrate-export",
                      boxId,
                      threadId: input.threadId,
                      reason: err.message,
                      cause: err,
                    }),
                  ),
          }),
        );

        if (exportOutcome.kind === "refuse") {
          return exportOutcome.response;
        }
        const exported = exportOutcome.result;
        if (exported.checkpointsLeftBehind !== null) {
          yield* Effect.logWarning("t4 session box move left the thread's checkpoints behind", {
            threadId: input.threadId,
            boxId,
            reason: exported.checkpointsLeftBehind,
          });
        }

        const effectiveBranch =
          exported.branch && exported.branch !== "HEAD"
            ? exported.branch
            : exported.branch === "HEAD"
              ? null
              : input.branch;
        const sessionMetadata: SessionBoxProviderMetadata = {
          provider: normalizedProvider,
          nativeSessionId: input.nativeSessionId ?? null,
          claudeProjectSlug,
          antigravityProfileDir: input.antigravityProfileDir ?? null,
          repoName,
          pendingSnapshotHydration: true,
        };

        const now = yield* nowIso;
        const hibernatedRow: T4SessionBoxRow = {
          boxId,
          threadId: input.threadId,
          projectId: input.projectId,
          worktreePath: normalizedWorktree,
          branch: effectiveBranch,
          instanceId: null,
          privateIp: null,
          directEndpoint: cfg.mockEndpoint,
          az: null,
          instanceType: cfg.instanceType,
          pricingMode: cfg.pricingMode,
          state: "hibernated",
          lastActiveAt: now,
          stoppedAt: null,
          hibernatedAt: now,
          terminatedAt: null,
          snapshotPath,
          snapshotSha256: exported.sha256,
          snapshotCreatedAt: now,
          cachedGitStatusJson: null,
          preferredPortLo: null,
          sessionMetadataJson: serializeSessionMetadataJson(sessionMetadata),
          attachedThreadsJson: serializeAttachedThreadsJson(dedupedAttached),
          error: null,
          createdAt: now,
          updatedAt: now,
        };

        yield* store.upsertBox(hibernatedRow).pipe(
          Effect.tapError(() =>
            Effect.sync(() => {
              try {
                NodeFS.unlinkSync(snapshotPath);
              } catch {
                // Already removed.
              }
            }),
          ),
          Effect.mapError(
            (cause) =>
              new T4SessionBoxError({
                operation: "migrate-upsert",
                boxId,
                threadId: input.threadId,
                reason: "failed inserting migrated session box row",
                cause,
              }),
          ),
        );

        const previousCachedMeta = sessionMetadataByThread.get(input.threadId);
        const rollbackMigration = Effect.fn("T4SessionBoxManager.rollbackMigration")(function* () {
          const inFlight = inFlightWakes.get(boxId);
          if (inFlight !== undefined) {
            yield* Deferred.await(inFlight.deferred).pipe(Effect.ignore);
          }
          const current = yield* getBoxById(boxId);
          if (current !== null && current.instanceId !== null) {
            yield* terminateBox(boxId, { force: true }).pipe(Effect.ignore);
          } else {
            yield* releasePreviewPorts(boxId).pipe(Effect.ignore);
          }
          yield* withBoxLock(boxId, store.deleteBox(boxId)).pipe(Effect.ignore);
          for (const tid of dedupedAttached) {
            if (attachedThreadToBox.get(tid) === boxId) {
              attachedThreadToBox.delete(tid);
            }
          }
          attachedThreadsByBox.delete(boxId);
          if (previousCachedMeta !== undefined) {
            sessionMetadataByThread.set(input.threadId, previousCachedMeta);
          } else {
            sessionMetadataByThread.delete(input.threadId);
          }
          yield* Effect.sync(() => unlinkBestEffort(snapshotPath));
        });

        // Re-check activity right after snapshot export before committing/waking.
        if (yield* checkAnyActive()) {
          yield* rollbackMigration();
          return { ok: false, reason: "thread_active" } as const;
        }

        sessionMetadataByThread.set(input.threadId, sessionMetadata);
        if (dedupedAttached.length > 0) {
          const memberSet = new Set<string>(dedupedAttached);
          attachedThreadsByBox.set(boxId, memberSet);
          for (const tid of dedupedAttached) {
            attachedThreadToBox.set(tid, boxId);
          }
        }

        let finalBox: T4SessionBoxRow = hibernatedRow;
        if (input.wake === true) {
          const ready = yield* ensureBoxReady(boxId).pipe(
            Effect.tapError(() => rollbackMigration()),
            Effect.onInterrupt(() => rollbackMigration()),
          );
          finalBox = ready.box;

          if (exported.head.length > 0) {
            const remoteHead = yield* runCommand(boxId, {
              command: "git",
              args: ["rev-parse", "--verify", "HEAD"],
              cwd: normalizedWorktree,
              cgroup: "work",
              timeoutMs: 30_000,
              wakeIfStopped: false,
            }).pipe(
              Effect.tapError(() => rollbackMigration()),
              Effect.onInterrupt(() => rollbackMigration()),
            );

            const actualHead = remoteHead?.stdout.trim() ?? "";
            if (remoteHead === null || remoteHead.code !== 0 || actualHead !== exported.head) {
              yield* rollbackMigration();
              return yield* new T4SessionBoxError({
                operation: "migrate-verify-head",
                boxId,
                threadId: input.threadId,
                reason:
                  remoteHead === null
                    ? "session box unavailable for remote HEAD verification"
                    : remoteHead.code !== 0
                      ? `remote git rev-parse HEAD exited ${String(remoteHead.code)}: ${remoteHead.stderr.trim().slice(0, 200)}`
                      : `remote HEAD mismatch (expected ${exported.head}, got ${actualHead || "empty"})`,
              });
            }
          }
        }

        let localWorktreeRemoved = false;
        if (input.retireLocalWorktree === true) {
          if (exported.skippedPlaudCount > 0) {
            yield* Effect.logWarning(
              "t4 session box migrate keeping local worktree because untracked private/plaud files were excluded from snapshot",
              {
                boxId,
                worktreePath: normalizedWorktree,
                skippedPlaudCount: exported.skippedPlaudCount,
              },
            );
          } else if (yield* checkAnyActive()) {
            yield* Effect.logWarning(
              "t4 session box migrate keeping local worktree because a thread became active before retirement",
              {
                boxId,
                worktreePath: normalizedWorktree,
              },
            );
          } else {
            localWorktreeRemoved = yield* retireLocalWorktreeSafe(
              input.project.workspaceRoot,
              normalizedWorktree,
              cfg.worktreesDir,
            );
          }
        }

        return {
          ok: true,
          alreadyMigrated: false,
          box: finalBox,
          snapshotBytes: exported.sizeBytes,
          snapshotSha256: exported.sha256,
          localWorktreeRemoved,
        } as const;
      }),
    );
  });

  const recordBoxEvent: T4SessionBoxManager["Service"]["recordBoxEvent"] = Effect.fn(
    "T4SessionBoxManager.recordBoxEvent",
  )(function* (input) {
    if (input.event === "heartbeat") {
      const box = yield* getBoxById(input.boxId);
      if (box === null) return { ok: true, box: null } as const;
      const now = yield* nowIso;
      const updated = yield* store
        .updateBox(box.boxId, { updatedAt: now })
        .pipe(Effect.orElseSucceed(() => box));
      return { ok: true, box: updated } as const;
    }

    return yield* withBoxLock(
      input.boxId,
      Effect.gen(function* () {
        const box = yield* getBoxById(input.boxId);
        if (box === null) return { ok: true, box: null } as const;
        yield* Effect.logInfo("t4 session box received box-event", {
          boxId: box.boxId,
          event: input.event,
          state: box.state,
          instanceId: box.instanceId,
          detail: input.detail ?? null,
        });
        const now = yield* nowIso;

        if (input.event === "spot_reclaim") {
          const errorDetail = input.detail ? `spot_reclaim: ${input.detail}` : "spot_reclaim";
          if (box.state === "terminated") {
            const updated = yield* store
              .updateBox(box.boxId, {
                pricingMode: "on-demand",
                error: errorDetail,
                updatedAt: now,
              })
              .pipe(Effect.orElseSucceed(() => box));
            return { ok: true, box: updated } as const;
          }
          if (box.state === "hibernated") {
            if (box.pricingMode !== "on-demand") {
              const updated = yield* store
                .updateBox(box.boxId, {
                  pricingMode: "on-demand",
                  updatedAt: now,
                })
                .pipe(Effect.orElseSucceed(() => box));
              return { ok: true, box: updated } as const;
            }
            return { ok: true, box } as const;
          }

          stoppingBoxes.add(box.boxId);
          return yield* Effect.gen(function* () {
            const activeThreadIds: Array<string> = [];
            if (box.state === "running" && defaultThreadActivityChecker !== null) {
              for (const tid of [box.threadId, ...getAttachedThreadsForBox(box)]) {
                const isActive = yield* defaultThreadActivityChecker(tid).pipe(
                  Effect.orElseSucceed(() => false),
                );
                if (isActive) {
                  activeThreadIds.push(tid);
                }
              }
            }

            yield* store
              .updateBox(box.boxId, { pricingMode: "on-demand", updatedAt: now })
              .pipe(Effect.ignore);

            let emergencyExportOk = false;
            let homeFoldersSynced = false;
            if (box.state === "running") {
              const target = buildTarget(box);
              if (target !== null) {
                // AWS reclaims the spot box regardless of turn activity, so keep the emergency snapshot fresh.
                const exportEffect = exportAndVerifySnapshot(box, target, {
                  timeoutMs: SPOT_RECLAIM_SNAPSHOT_TIMEOUT_MS,
                  markStaleIfActive: false,
                }).pipe(
                  Effect.tapError((cause) =>
                    Effect.logWarning("t4 session box spot_reclaim snapshot failed", {
                      boxId: box.boxId,
                      cause,
                    }),
                  ),
                  Effect.orElseSucceed(() => ({ ok: false as const })),
                );

                const [exported, pullRes] = yield* Effect.all(
                  [
                    exportEffect,
                    pullHomeFoldersFromBox(box, target, {
                      maxMs: SPOT_RECLAIM_HOME_PULL_MAX_MS,
                    }),
                  ],
                  { concurrency: 2 },
                );
                emergencyExportOk = exported.ok;
                homeFoldersSynced = pullRes.ok && pullRes.isListed;
                if (!pullRes.ok) {
                  yield* Effect.logWarning(
                    "t4 session box spot_reclaim home folder copy failed; preserving EBS",
                    { boxId: box.boxId, reason: pullRes.reason },
                  );
                }
              }
            }

            yield* releasePreviewPorts(box.boxId).pipe(Effect.ignore);
            verifiedBootstrapByBox.delete(box.boxId);
            consecutiveSecretSyncFailures.delete(box.boxId);
            pendingCredentialRetryByBox.delete(box.boxId);
            clearStagedUploadCacheForBox(box.boxId);

            const latestPreUpdate = (yield* getBoxById(box.boxId)) ?? box;
            const emergencyFlushIncomplete = isEmergencyFlushIncompleteDetail(input.detail);
            const snapshotSafe =
              emergencyExportOk && (yield* verifySnapshotBeforeDiskDelete(latestPreUpdate)).safe;
            // Hibernate only if this emergency export succeeded fresh, passes fail-closed checks,
            // ~/artifacts finished flushing, and both home folders were copied; otherwise preserve EBS.
            const canHibernate = snapshotSafe && !emergencyFlushIncomplete && homeFoldersSynced;
            if (canHibernate && latestPreUpdate.instanceId) {
              // Cancel persistent `sir-*` Spot request and terminate old EC2 before clearing instanceId
              // so AWS Spot cannot auto-restart zombie copies 70s later.
              yield* Effect.tryPromise({
                try: () =>
                  awsDriver.terminate({
                    boxId: box.boxId,
                    instanceId: latestPreUpdate.instanceId!,
                  }),
                catch: (cause) =>
                  new T4SessionBoxError({
                    operation: "spot-reclaim-terminate",
                    boxId: box.boxId,
                    reason: cause instanceof Error ? cause.message : String(cause),
                    cause,
                  }),
              }).pipe(
                Effect.tapError((cause) =>
                  Effect.logWarning(
                    "t4 session box spot_reclaim terminate failed (continuing hibernation)",
                    {
                      boxId: box.boxId,
                      instanceId: latestPreUpdate.instanceId,
                      cause,
                    },
                  ),
                ),
                Effect.ignore,
              );
            }

            const updated = yield* withBoxMetaLock(
              box.boxId,
              Effect.gen(function* () {
                const latest = (yield* getBoxById(box.boxId)) ?? latestPreUpdate;
                const nextState: SessionBoxState = canHibernate ? "hibernated" : "stopped";
                const finalError = canHibernate
                  ? errorDetail
                  : !snapshotSafe
                    ? "spot_reclaim_snapshot_failed"
                    : emergencyFlushIncomplete
                      ? "spot_reclaim_artifacts_unsynced"
                      : "spot_reclaim_private_unsynced";
                const finalNow = yield* nowIso;
                let nextMetaJson = latest.sessionMetadataJson ?? null;
                if (activeThreadIds.length > 0) {
                  nextMetaJson = mergePendingSpotReclaimResume(nextMetaJson, latest.threadId, {
                    at: now,
                    threadIds: activeThreadIds,
                  });
                }
                if (!canHibernate) {
                  nextMetaJson = mergeNeedsOnDemandMigration(nextMetaJson, latest.threadId, true);
                  nextMetaJson = mergeHomeFoldersCopied(nextMetaJson, latest.threadId, NOT_CHECKED);
                  nextMetaJson = mergePreserveLocalArtifactsOnNextWake(
                    nextMetaJson,
                    latest.threadId,
                    true,
                  );
                } else {
                  if (parseSessionMetadataJson(nextMetaJson).needsOnDemandMigration === true) {
                    nextMetaJson = mergeNeedsOnDemandMigration(
                      nextMetaJson,
                      latest.threadId,
                      false,
                    );
                  }
                  if (
                    parseSessionMetadataJson(nextMetaJson).preserveLocalArtifactsOnNextWake === true
                  ) {
                    nextMetaJson = mergePreserveLocalArtifactsOnNextWake(
                      nextMetaJson,
                      latest.threadId,
                      false,
                    );
                  }
                  nextMetaJson = mergeHomeFoldersCopied(nextMetaJson, latest.threadId, {
                    copied: true,
                    listed: true,
                  });
                }
                return yield* store
                  .updateBox(box.boxId, {
                    pricingMode: "on-demand",
                    state: nextState,
                    instanceId: canHibernate ? null : latest.instanceId,
                    privateIp: null,
                    directEndpoint: null,
                    ...(canHibernate ? { hibernatedAt: finalNow } : { stoppedAt: finalNow }),
                    sessionMetadataJson: nextMetaJson,
                    error: finalError,
                    updatedAt: finalNow,
                  })
                  .pipe(Effect.orElseSucceed(() => latest));
              }),
            );
            return { ok: true, box: updated } as const;
          }).pipe(
            Effect.ensuring(
              Effect.sync(() => {
                stoppingBoxes.delete(box.boxId);
              }),
            ),
          );
        }

        // idle_poweroff: box powered itself down safely.
        verifiedBootstrapByBox.delete(box.boxId);
        consecutiveSecretSyncFailures.delete(box.boxId);
        pendingCredentialRetryByBox.delete(box.boxId);
        if (box.state === "terminated" || box.state === "hibernated") {
          return { ok: true, box } as const;
        }
        yield* releasePreviewPorts(box.boxId).pipe(Effect.ignore);
        const updated = yield* store
          .updateBox(box.boxId, {
            state: "stopped",
            stoppedAt: now,
            updatedAt: now,
          })
          .pipe(Effect.orElseSucceed(() => box));
        return { ok: true, box: updated } as const;
      }),
    );
  });

  const enqueueBoxEvent: T4SessionBoxManager["Service"]["enqueueBoxEvent"] = Effect.fn(
    "T4SessionBoxManager.enqueueBoxEvent",
  )(function* (input) {
    const key = `${input.boxId}:${input.event}`;
    if (inFlightBoxEvents.has(key)) {
      yield* Effect.logInfo("t4 session box coalesced duplicate in-flight box-event", {
        boxId: input.boxId,
        event: input.event,
        detail: input.detail ?? null,
      });
      return { ok: true, accepted: true } as const;
    }
    const done = Deferred.makeUnsafe<void>();
    const entry: {
      readonly done: Deferred.Deferred<void>;
      fiber: Fiber.Fiber<void, never> | null;
    } = {
      done,
      fiber: null,
    };
    inFlightBoxEvents.set(key, entry);
    // Run on managerContext so HTTP request fiber cancellation/client timeout never aborts snapshot or terminate.
    entry.fiber = runFork(
      recordBoxEvent(input).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("t4 session box detached box-event failed", {
            boxId: input.boxId,
            event: input.event,
            cause,
          }),
        ),
        Effect.asVoid,
        Effect.ensuring(
          Effect.sync(() => {
            if (inFlightBoxEvents.get(key) === entry) {
              inFlightBoxEvents.delete(key);
            }
            Deferred.doneUnsafe(done, Exit.void);
          }),
        ),
      ),
    );
    return { ok: true, accepted: true } as const;
  });

  const drainBoxEvents: T4SessionBoxManager["Service"]["drainBoxEvents"] = Effect.fn(
    "T4SessionBoxManager.drainBoxEvents",
  )(function* () {
    while (inFlightBoxEvents.size > 0) {
      const pending = [...inFlightBoxEvents.values()];
      yield* Effect.forEach(pending, (entry) => Deferred.await(entry.done), { discard: true });
    }
  });

  const removePendingSpotReclaimThread = Effect.fn(
    "T4SessionBoxManager.removePendingSpotReclaimThread",
  )(function* (boxId: string, threadId: string | "all") {
    return yield* withBoxMetaLock(
      boxId,
      Effect.gen(function* () {
        const fresh = yield* getBoxById(boxId);
        if (fresh === null) return false;
        const meta = parseSessionMetadataJson(fresh.sessionMetadataJson);
        const pending = meta.pendingSpotReclaimResume;
        if (!pending) return false;
        if (threadId !== "all" && !pending.threadIds.includes(threadId)) return false;
        const remaining =
          threadId === "all" ? [] : pending.threadIds.filter((id) => id !== threadId);
        const nextPending: PendingSpotReclaimResume | null =
          remaining.length > 0 ? { at: pending.at, threadIds: remaining } : null;
        const now = yield* nowIso;
        yield* store.updateBox(boxId, {
          sessionMetadataJson: mergePendingSpotReclaimResume(
            fresh.sessionMetadataJson,
            fresh.threadId,
            nextPending,
          ),
          updatedAt: now,
        });
        return true;
      }),
    ).pipe(Effect.orElseSucceed(() => false));
  });

  const sweepSpotReclaimResumes: T4SessionBoxManager["Service"]["sweepSpotReclaimResumes"] =
    Effect.fn("T4SessionBoxManager.sweepSpotReclaimResumes")(function* <
      TThread extends SpotReclaimResumeThreadShell = OrchestrationV2ThreadShell,
    >(sweepOptions: SweepSpotReclaimResumesOptions<TThread>) {
      const boxes = yield* store
        .listAll({ includeTerminated: false })
        .pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<T4SessionBoxRow>));
      const candidates = boxes.filter(
        (box) =>
          box.sessionMetadataJson !== null &&
          box.sessionMetadataJson !== undefined &&
          box.sessionMetadataJson.includes("pendingSpotReclaimResume"),
      );
      if (candidates.length === 0) {
        return { ok: true, resumed: [], cleared: [], pruned: [], pending: [] } as const;
      }

      const nowMs = sweepOptions.nowMs ?? (yield* Clock.currentTimeMillis);
      const resumed: Array<string> = [];
      const cleared: Array<string> = [];
      const pruned: Array<string> = [];
      const pendingOut: Array<string> = [];

      for (const box of candidates) {
        const parsed = parseSessionMetadataJson(box.sessionMetadataJson);
        const pending = parsed.pendingSpotReclaimResume;
        if (!pending || pending.threadIds.length === 0) continue;

        const reclaimAtMs = Date.parse(pending.at);
        if (!Number.isFinite(reclaimAtMs) || nowMs - reclaimAtMs > SPOT_RECLAIM_RESUME_TTL_MS) {
          const removed = yield* removePendingSpotReclaimThread(box.boxId, "all");
          if (removed) {
            pruned.push(...pending.threadIds);
          }
          continue;
        }

        for (const threadId of pending.threadIds) {
          const shell = yield* sweepOptions
            .getThreadShell(threadId)
            .pipe(Effect.orElseSucceed(() => undefined));
          if (shell === undefined) {
            pendingOut.push(threadId);
            continue;
          }
          if (shell === null || shell.deletedAt !== null || shell.archivedAt !== null) {
            const removed = yield* removePendingSpotReclaimThread(box.boxId, threadId);
            if (removed) cleared.push(threadId);
            continue;
          }

          if (isRunning(shell) || shell.status === "queued" || shell.status === "waiting") {
            pendingOut.push(threadId);
            continue;
          }

          const completedAtMs =
            shell.latestRunCompletedAt != null
              ? DateTime.toEpochMillis(shell.latestRunCompletedAt)
              : null;
          const requestedAtMs =
            shell.latestRunRequestedAt != null
              ? DateTime.toEpochMillis(shell.latestRunRequestedAt)
              : null;
          const startedAtMs =
            shell.latestRunStartedAt != null
              ? DateTime.toEpochMillis(shell.latestRunStartedAt)
              : null;

          if (
            (shell.status === "completed" ||
              shell.status === "cancelled" ||
              shell.status === "interrupted") &&
            completedAtMs !== null &&
            completedAtMs >= reclaimAtMs - SPOT_RECLAIM_COMPLETE_SLACK_MS
          ) {
            const removed = yield* removePendingSpotReclaimThread(box.boxId, threadId);
            if (removed) cleared.push(threadId);
            continue;
          }

          if (shell.status === "failed" && shell.activeRunId === null) {
            const newerTurnStarted =
              (requestedAtMs !== null &&
                requestedAtMs > reclaimAtMs + SPOT_RECLAIM_NEWER_TURN_SLACK_MS) ||
              (requestedAtMs === null &&
                startedAtMs !== null &&
                startedAtMs > reclaimAtMs + SPOT_RECLAIM_NEWER_TURN_SLACK_MS);
            if (shell.latestRunStopRequested === true || newerTurnStarted) {
              const removed = yield* removePendingSpotReclaimThread(box.boxId, threadId);
              if (removed) cleared.push(threadId);
              continue;
            }
            const failedAtMs = completedAtMs ?? DateTime.toEpochMillis(shell.updatedAt);
            if (failedAtMs >= reclaimAtMs - SPOT_RECLAIM_FAILURE_LOOKBACK_MS) {
              // Persist removal FIRST so a crash or concurrent tick can never double-fire recovery.
              const claimed = yield* removePendingSpotReclaimThread(box.boxId, threadId);
              if (claimed) {
                const delivered = yield* sweepOptions
                  .deliver({
                    target: shell,
                    text: SPOT_RECLAIM_RESUME_NOTE,
                    force: true,
                    createdBy: "system",
                    creationSource: "server",
                  })
                  .pipe(
                    Effect.as(true),
                    Effect.tapError((cause) =>
                      Effect.logWarning("t4 session box spot-reclaim resume delivery failed", {
                        boxId: box.boxId,
                        threadId,
                        cause,
                      }),
                    ),
                    Effect.orElseSucceed(() => false),
                  );
                if (delivered) {
                  yield* Effect.logInfo("t4 session box auto-resumed thread after spot_reclaim", {
                    boxId: box.boxId,
                    threadId,
                  });
                  resumed.push(threadId);
                } else {
                  cleared.push(threadId);
                }
              }
              continue;
            }
          }

          pendingOut.push(threadId);
        }
      }

      return { ok: true, resumed, cleared, pruned, pending: pendingOut } as const;
    });

  const recordFailedInfraRecoveryAttempt = Effect.fn(
    "T4SessionBoxManager.recordFailedInfraRecoveryAttempt",
  )(function* (boxId: string, threadId: string, nowMs: number, nowIsoStr: string) {
    yield* withBoxMetaLock(
      boxId,
      Effect.gen(function* () {
        const freshBox = yield* getBoxById(boxId);
        if (freshBox === null || freshBox.state === "terminated") return;
        const freshMeta = parseSessionMetadataJson(freshBox.sessionMetadataJson);
        const freshRec = freshMeta.boxInfraRecovery?.[threadId] ?? null;
        const freshWinMs = freshRec !== null ? Date.parse(freshRec.windowStartedAt) : NaN;
        const freshWindowExpired =
          freshRec === null ||
          !Number.isFinite(freshWinMs) ||
          nowMs - freshWinMs > BOX_INFRA_RECOVERY_WINDOW_MS;
        const freshAttempts = freshWindowExpired ? 0 : freshRec.attempts;
        const nextRecord: BoxInfraRecoveryRecord = {
          windowStartedAt: freshWindowExpired ? nowIsoStr : freshRec.windowStartedAt,
          attempts: freshAttempts + 1,
          lastRunId: null,
          lastAttemptAt: nowIsoStr,
        };
        const nextMap: BoxInfraRecoveryMap = {
          ...freshMeta.boxInfraRecovery,
          [threadId]: nextRecord,
        };
        yield* store.updateBox(boxId, {
          sessionMetadataJson: mergeBoxInfraRecovery(
            freshBox.sessionMetadataJson,
            freshBox.threadId,
            nextMap,
          ),
          updatedAt: nowIsoStr,
        });
      }),
    ).pipe(Effect.ignore);
  });

  const releaseFailedInfraDeliveryClaim = Effect.fn(
    "T4SessionBoxManager.releaseFailedInfraDeliveryClaim",
  )(function* (boxId: string, threadId: string, claimedRunKey: string, claimedAtIso: string) {
    yield* withBoxMetaLock(
      boxId,
      Effect.gen(function* () {
        const freshBox = yield* getBoxById(boxId);
        if (freshBox === null || freshBox.state === "terminated") return;
        const freshMeta = parseSessionMetadataJson(freshBox.sessionMetadataJson);
        const freshRec = freshMeta.boxInfraRecovery?.[threadId] ?? null;
        if (
          freshRec === null ||
          freshRec.lastRunId !== claimedRunKey ||
          freshRec.lastAttemptAt !== claimedAtIso
        ) {
          return;
        }
        const nextMap: BoxInfraRecoveryMap = {
          ...freshMeta.boxInfraRecovery,
          [threadId]: {
            ...freshRec,
            lastRunId: null,
          },
        };
        yield* store.updateBox(boxId, {
          sessionMetadataJson: mergeBoxInfraRecovery(
            freshBox.sessionMetadataJson,
            freshBox.threadId,
            nextMap,
          ),
          updatedAt: claimedAtIso,
        });
      }),
    ).pipe(Effect.ignore);
  });

  const setSetupInfraRecoveryRecord = (
    threadId: string,
    record: SetupInfraRecoveryRecord,
  ): void => {
    setupInfraRecoveryByThread.delete(threadId);
    setupInfraRecoveryByThread.set(threadId, record);
    if (setupInfraRecoveryByThread.size > MAX_SETUP_INFRA_RECOVERY_ENTRIES) {
      const oldest = setupInfraRecoveryByThread.keys().next().value;
      if (oldest !== undefined) setupInfraRecoveryByThread.delete(oldest);
    }
  };

  const releaseSetupInfraRecoveryClaim = (
    threadId: string,
    claimedRunKey: string,
    claimedAtIso: string,
    extra?: {
      readonly pendingBoxTerminated?: boolean;
      readonly lastBoxId?: string | null;
      readonly lastBoxState?: SessionBoxState;
      readonly lastBoxError?: string | null;
    },
  ): void => {
    const current = setupInfraRecoveryByThread.get(threadId);
    if (
      current === undefined ||
      current.lastRunId !== claimedRunKey ||
      current.lastAttemptAt !== claimedAtIso
    ) {
      return;
    }
    setSetupInfraRecoveryRecord(threadId, {
      ...current,
      ...extra,
      lastRunId: null,
    });
  };

  const handleDevboxJob: T4SessionBoxManager["Service"]["handleDevboxJob"] = Effect.fn(
    "T4SessionBoxManager.handleDevboxJob",
  )(function* (input) {
    const boxId = typeof input.boxId === "string" ? input.boxId.trim() : "";
    if (boxId.length === 0) {
      return { status: 400, body: { ok: false, error: "missing boxId" } };
    }
    const validated = validateDevboxJobActionPayload(input);
    if (!validated.ok) {
      return { status: 400, body: { ok: false, error: validated.error } };
    }
    const box = yield* getBoxById(boxId).pipe(Effect.orElseSucceed(() => null));
    if (box === null || box.state === "terminated") {
      return { status: 404, body: { ok: false, error: "session box not found" } };
    }
    const cfg = getConfig();
    const repoName = resolveRepoNameForLaunch(box, cfg);
    // Server-verified identity fields always override any client-supplied values.
    const payload: Readonly<Record<string, unknown>> = {
      ...validated.fields,
      boxId: box.boxId,
      threadId: box.threadId,
      worktree: box.worktreePath,
      repo: repoName,
      client: cfg.client,
    };
    const timeoutMs =
      input.action === "start" ? DEVBOX_JOB_START_TIMEOUT_MS : DEVBOX_JOB_DEFAULT_TIMEOUT_MS;
    const result = yield* Effect.tryPromise({
      try: () => devboxJobDriver({ action: input.action, payload, timeoutMs }),
      catch: (cause) =>
        new T4SessionBoxError({
          operation: "devbox-job",
          boxId: box.boxId,
          reason: cause instanceof Error ? cause.message : String(cause),
          cause,
        }),
    }).pipe(
      Effect.catch((err) =>
        Effect.logWarning("t4 session box devbox-job driver failed", {
          boxId: box.boxId,
          action: input.action,
          cause: err,
        }).pipe(
          Effect.as<DevboxJobDriverResult>({
            ok: false,
            status: 500,
            error: err.reason,
          }),
        ),
      ),
    );
    if (result.ok) {
      return { status: 200, body: result };
    }
    return {
      status: normalizeHttpErrorStatus(result.status, 500),
      body: result,
    };
  });

  const openDevboxJobFetch: T4SessionBoxManager["Service"]["openDevboxJobFetch"] = Effect.fn(
    "T4SessionBoxManager.openDevboxJobFetch",
  )(function* (input) {
    const jobId = input.jobId.trim();
    if (!DEVBOX_JOB_ID_RE.test(jobId)) {
      return { ok: false, status: 400, error: "invalid jobId" } as const;
    }
    const boxId = input.boxId.trim();
    if (boxId.length === 0) {
      return { ok: false, status: 400, error: "missing boxId" } as const;
    }
    const box = yield* getBoxById(boxId).pipe(Effect.orElseSucceed(() => null));
    if (box === null || box.state === "terminated") {
      return { ok: false, status: 404, error: "session box not found" } as const;
    }

    const opened = openDevboxJobArchiveSync({
      jobsDir: resolveDevboxJobsDir(env, homeDir),
      jobId,
      boxId: box.boxId,
      threadId: box.threadId,
      attachedThreads: getAttachedThreadsForBox(box),
    });
    if (!opened.ok) {
      return opened;
    }

    const totalSize = opened.size;
    const metaPath = opened.metaPath;
    const archiveIdentity = {
      archivePath: opened.archivePath,
      dev: opened.dev,
      ino: opened.ino,
      size: opened.size,
    };

    const markFetched = withDevboxJobMetaLock(
      jobId,
      Effect.gen(function* () {
        const nowMs = yield* managerClock.currentTimeMillis;
        yield* Effect.promise(() => markDevboxJobFetched(metaPath, nowMs)).pipe(
          Effect.uninterruptible,
        );
      }),
    ).pipe(
      Effect.catchCause((cause) =>
        Effect.logWarning("t4 session box devbox-job mark-fetched failed", {
          boxId: box.boxId,
          jobId,
          cause,
        }),
      ),
    );

    const stream = Stream.unwrap(
      Effect.acquireRelease(
        Effect.try({
          try: () => openVerifiedDevboxJobArchiveFdSync(archiveIdentity),
          catch: (cause) =>
            new T4SessionBoxError({
              operation: "devbox-job-fetch-open",
              boxId: box.boxId,
              reason: cause instanceof Error ? cause.message : String(cause),
              cause,
            }),
        }),
        (fd) =>
          Effect.sync(() => {
            try {
              NodeFS.closeSync(fd);
            } catch {
              // Already closed.
            }
          }),
      ).pipe(
        Effect.map((fd) =>
          Stream.unfold(0, (offset) => {
            if (offset >= totalSize) {
              return Effect.undefined;
            }
            const toRead = Math.min(DEVBOX_JOB_FETCH_CHUNK_BYTES, totalSize - offset);
            return Effect.callback<readonly [Uint8Array, number] | undefined, T4SessionBoxError>(
              (resume) => {
                const buf = Buffer.allocUnsafe(toRead);
                NodeFS.read(fd, buf, 0, toRead, offset, (err, bytesRead) => {
                  if (err) {
                    resume(
                      Effect.fail(
                        new T4SessionBoxError({
                          operation: "devbox-job-fetch-read",
                          boxId: box.boxId,
                          reason: err.message,
                          cause: err,
                        }),
                      ),
                    );
                    return;
                  }
                  if (bytesRead === 0) {
                    resume(
                      Effect.fail(
                        new T4SessionBoxError({
                          operation: "devbox-job-fetch-read",
                          boxId: box.boxId,
                          reason: "unexpected EOF while reading job archive",
                        }),
                      ),
                    );
                    return;
                  }
                  const chunk = bytesRead === toRead ? buf : buf.subarray(0, bytesRead);
                  resume(Effect.succeed([chunk, offset + bytesRead] as const));
                });
              },
            );
          }).pipe(Stream.concat(Stream.fromEffectDrain(markFetched))),
        ),
      ),
    );

    return {
      ok: true,
      format: opened.format,
      size: totalSize,
      stream,
    } as const;
  });

  const sweepSessionBoxInfraFailures: T4SessionBoxManager["Service"]["sweepSessionBoxInfraFailures"] =
    Effect.fn("T4SessionBoxManager.sweepSessionBoxInfraFailures")(function* <
      TThread extends SessionBoxInfraFailureThreadShell = OrchestrationV2ThreadShell,
    >(sweepOptions: SweepSessionBoxInfraFailuresOptions<TThread>) {
      const boxes = yield* store
        .listAll({ includeTerminated: false })
        .pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<T4SessionBoxRow>));
      const hasPendingTerminatedSetupRetries = [...setupInfraRecoveryByThread.values()].some(
        (rec) => rec.pendingBoxTerminated === true,
      );
      if (boxes.length === 0 && !hasPendingTerminatedSetupRetries) {
        return { ok: true, recovered: [], skipped: [], failed: [] } as const;
      }

      const nowMs = sweepOptions.nowMs ?? (yield* Clock.currentTimeMillis);
      const nowIsoStr = DateTime.formatIso(DateTime.makeUnsafe(nowMs));
      const recovered: Array<string> = [];
      const skipped: Array<{ readonly threadId: string; readonly reason: string }> = [];
      const failed: Array<{ readonly threadId: string; readonly reason: string }> = [];
      const seenThreads = new Set<string>();
      const healedBoxesInSweep = new Map<string, { readonly forceRebootstrapped: boolean }>();
      const failedHealsInSweep = new Map<string, string>();
      const failedThreads = yield* sweepOptions
        .findFailedThreads([
          ...new Set(boxes.flatMap((box) => [box.threadId, ...getAttachedThreadsForBox(box)])),
        ])
        .pipe(
          Effect.map((threadIds) => new Set(threadIds)),
          Effect.tapError((error) =>
            Effect.logWarning("t4 session box recovery could not read which threads failed", {
              error,
            }),
          ),
          Effect.orElseSucceed(() => null),
        );

      for (const box of boxes) {
        const preSweepSecretSyncFails = consecutiveSecretSyncFailures.get(box.boxId) ?? 0;
        const threadIds = [box.threadId, ...getAttachedThreadsForBox(box)];

        for (const threadId of threadIds) {
          if (seenThreads.has(threadId)) continue;
          seenThreads.add(threadId);
          if (inFlightInfraRecoveries.has(threadId)) {
            skipped.push({ threadId, reason: "in_flight" });
            continue;
          }

          if (failedThreads === null) {
            skipped.push({ threadId, reason: "lookup_failed" });
            continue;
          }
          if (!failedThreads.has(threadId)) continue;

          const shell = yield* sweepOptions
            .getThreadShell(threadId)
            .pipe(Effect.orElseSucceed(() => undefined));
          if (shell === undefined) {
            skipped.push({ threadId, reason: "lookup_failed" });
            continue;
          }
          if (
            shell === null ||
            shell.deletedAt !== null ||
            shell.archivedAt !== null ||
            isSettled(shell) ||
            shell.status !== "failed" ||
            shell.activeRunId !== null ||
            shell.latestRunStopRequested === true ||
            shell.lastErrorClass === "usage_limit"
          ) {
            continue;
          }
          if (isSnoozed(shell, nowMs)) {
            skipped.push({ threadId, reason: "snoozed" });
            continue;
          }
          if (hasBlockingRuntimeRequest(shell)) {
            skipped.push({ threadId, reason: "blocking_runtime_request" });
            continue;
          }

          const latestBoxBeforeCheck = (yield* getBoxById(box.boxId)) ?? box;
          const parsedMeta = parseSessionMetadataJson(latestBoxBeforeCheck.sessionMetadataJson);
          if (
            parsedMeta.pendingSpotReclaimResume != null &&
            parsedMeta.pendingSpotReclaimResume.threadIds.includes(threadId)
          ) {
            skipped.push({ threadId, reason: "pending_spot_reclaim_resume" });
            continue;
          }

          const failedAtMs =
            shell.latestRunCompletedAt != null
              ? DateTime.toEpochMillis(shell.latestRunCompletedAt)
              : DateTime.toEpochMillis(shell.updatedAt);
          if (nowMs - failedAtMs > BOX_INFRA_RECOVERY_MAX_FAILURE_AGE_MS) {
            skipped.push({ threadId, reason: "failure_too_old" });
            continue;
          }
          const runKey = shell.latestRunId ?? `at:${failedAtMs}`;
          // Workspace preparation retry reuses the same ordinal-1 runId; key setup dedup on runId + failedAtMs.
          const setupRunKey = `${shell.latestRunId ?? "none"}:${failedAtMs}`;
          const isPreWorktreeShell = shell.worktreePath === null;

          const checkRateLimitAndBackoff = (
            rec: BoxInfraRecoveryRecord | null,
            dedupKey: string,
          ) => {
            if (rec !== null && rec.lastRunId === dedupKey) {
              return { ok: false as const, reason: "already_retried_run" as const };
            }
            const recWindowMs = rec !== null ? Date.parse(rec.windowStartedAt) : NaN;
            const windowExpired =
              rec === null ||
              !Number.isFinite(recWindowMs) ||
              nowMs - recWindowMs > BOX_INFRA_RECOVERY_WINDOW_MS;
            const effectiveAttempts = windowExpired ? 0 : rec.attempts;
            const effectiveWindowStartedAt = windowExpired ? nowIsoStr : rec.windowStartedAt;
            if (effectiveAttempts >= BOX_INFRA_RECOVERY_MAX_ATTEMPTS) {
              return {
                ok: false as const,
                reason: "rate_limited" as const,
                effectiveAttempts,
                effectiveWindowStartedAt,
              };
            }
            const requiredBackoffMs =
              BOX_INFRA_RECOVERY_BACKOFF_MS[
                Math.min(effectiveAttempts, BOX_INFRA_RECOVERY_BACKOFF_MS.length - 1)
              ]!;
            const recLastAttemptMs = rec !== null ? Date.parse(rec.lastAttemptAt) : NaN;
            const backoffAnchorMs =
              !windowExpired && rec !== null && Number.isFinite(recLastAttemptMs)
                ? Math.max(failedAtMs, recLastAttemptMs)
                : failedAtMs;
            if (nowMs - backoffAnchorMs < requiredBackoffMs) {
              return { ok: false as const, reason: "backoff" as const };
            }
            return {
              ok: true as const,
              effectiveAttempts,
              effectiveWindowStartedAt,
            };
          };

          const logRateLimitOnce = Effect.fnUntraced(function* (
            dedupKey: string,
            attempts: number,
            windowStartedAt: string,
          ) {
            const capLogKey = `${threadId}:${dedupKey}`;
            if (!loggedInfraRecoveryCapRunIds.has(capLogKey)) {
              loggedInfraRecoveryCapRunIds.add(capLogKey);
              if (loggedInfraRecoveryCapRunIds.size > MAX_LOGGED_INFRA_CAP_RUN_IDS) {
                const oldest = loggedInfraRecoveryCapRunIds.values().next().value;
                if (oldest !== undefined) loggedInfraRecoveryCapRunIds.delete(oldest);
              }
              yield* Effect.logWarning(
                "t4 session box infra auto-recovery cap reached (3 attempts per 30m); skipping thread",
                {
                  boxId: box.boxId,
                  threadId,
                  latestRunId: shell.latestRunId,
                  attempts,
                  windowStartedAt,
                },
              );
            }
          });

          // For pre-worktree shells, check the in-memory setup tracker before querying turnItems;
          // for normal post-setup shells, preserve the existing box-metadata check order.
          const initialCheck = isPreWorktreeShell
            ? checkRateLimitAndBackoff(
                setupInfraRecoveryByThread.get(threadId) ?? null,
                setupRunKey,
              )
            : checkRateLimitAndBackoff(parsedMeta.boxInfraRecovery?.[threadId] ?? null, runKey);
          if (!initialCheck.ok) {
            if (initialCheck.reason === "rate_limited") {
              yield* logRateLimitOnce(
                isPreWorktreeShell ? setupRunKey : runKey,
                initialCheck.effectiveAttempts,
                initialCheck.effectiveWindowStartedAt,
              );
            }
            skipped.push({ threadId, reason: initialCheck.reason });
            continue;
          }

          let callbackFailureMsg: string | null = null;
          let callbackFailureCode: string | null = null;
          if (sweepOptions.getLatestFailureInfo !== undefined) {
            const info = yield* sweepOptions
              .getLatestFailureInfo(shell)
              .pipe(Effect.orElseSucceed(() => null));
            callbackFailureMsg = info?.message ?? null;
            callbackFailureCode = info?.code ?? null;
          } else if (sweepOptions.getLatestFailureMessage !== undefined) {
            callbackFailureMsg = yield* sweepOptions
              .getLatestFailureMessage(shell)
              .pipe(Effect.orElseSucceed(() => null));
          }
          const combinedFailureParts: Array<string> = [];
          if (typeof shell.lastError === "string" && shell.lastError.trim().length > 0) {
            combinedFailureParts.push(shell.lastError.trim());
          }
          if (
            typeof callbackFailureMsg === "string" &&
            callbackFailureMsg.trim().length > 0 &&
            !combinedFailureParts.includes(callbackFailureMsg.trim())
          ) {
            combinedFailureParts.push(callbackFailureMsg.trim());
          }
          const failureMessage =
            combinedFailureParts.length > 0 ? combinedFailureParts.join("\n") : null;

          const runBeganAtMs =
            shell.latestRunRequestedAt != null
              ? DateTime.toEpochMillis(shell.latestRunRequestedAt)
              : failedAtMs;
          const restartedAtMs = Date.parse(parsedMeta.agentRestartedAt ?? "");
          // The provider's words for a process that went down with the machine name no box.
          const brokeOffAtRestart =
            runBeganAtMs <= restartedAtMs &&
            restartedAtMs <= failedAtMs &&
            failedAtMs - restartedAtMs <= SILENT_RESTART_MS;
          const matched =
            classifySessionBoxInfraFailure({
              message: failureMessage,
              boxState: box.state,
              boxError: box.error,
              secretSyncFailCount: preSweepSecretSyncFails,
            }) ??
            (brokeOffAtRestart
              ? {
                  shortReason: "the machine was restarted",
                  forceRebootstrapIfAlreadyHealthy: false,
                }
              : null);
          if (matched === null) {
            skipped.push({ threadId, reason: "non_infra_failure" });
            continue;
          }

          const isWorkspacePreparationFailure =
            isPreWorktreeShell &&
            callbackFailureCode === ORCHESTRATION_V2_WORKSPACE_PREPARATION_FAILURE_CODE;

          if (isWorkspacePreparationFailure) {
            if (sweepOptions.retryPreparation === undefined) {
              skipped.push({ threadId, reason: "retry_preparation_unavailable" });
              continue;
            }
            if (shell.latestRunId === null) {
              skipped.push({ threadId, reason: "missing_latest_run_id" });
              continue;
            }
            const retryPreparation = sweepOptions.retryPreparation;
            const latestRunId = shell.latestRunId;

            inFlightInfraRecoveries.add(threadId);
            yield* Effect.gen(function* () {
              const currentSetupCheck = checkRateLimitAndBackoff(
                setupInfraRecoveryByThread.get(threadId) ?? null,
                setupRunKey,
              );
              if (!currentSetupCheck.ok) {
                skipped.push({ threadId, reason: currentSetupCheck.reason });
                return;
              }
              const attemptNumber = currentSetupCheck.effectiveAttempts + 1;
              setSetupInfraRecoveryRecord(threadId, {
                windowStartedAt: currentSetupCheck.effectiveWindowStartedAt,
                attempts: attemptNumber,
                lastRunId: setupRunKey,
                lastAttemptAt: nowIsoStr,
              });

              const ended = yield* endEmptyBox(
                (yield* getBoxById(box.boxId)) ?? box,
                threadId,
              ).pipe(Effect.result);
              if (Result.isFailure(ended)) {
                releaseSetupInfraRecoveryClaim(threadId, setupRunKey, nowIsoStr);
                yield* Effect.logWarning(
                  "t4 session box setup-failed auto-recovery could not terminate empty box; skipping preparation retry",
                  { boxId: box.boxId, threadId, reason: ended.failure.reason },
                );
                failed.push({ threadId, reason: ended.failure.reason });
                return;
              }
              const terminatedEmptyBox = ended.success;

              const freshShell = yield* sweepOptions
                .getThreadShell(threadId)
                .pipe(Effect.orElseSucceed(() => undefined));
              if (
                freshShell === undefined ||
                freshShell === null ||
                freshShell.deletedAt !== null ||
                freshShell.archivedAt !== null ||
                isSettled(freshShell) ||
                isSnoozed(freshShell, nowMs) ||
                hasBlockingRuntimeRequest(freshShell) ||
                freshShell.status !== "failed" ||
                freshShell.activeRunId !== null ||
                freshShell.latestRunStopRequested === true ||
                freshShell.lastErrorClass === "usage_limit" ||
                freshShell.worktreePath !== null ||
                freshShell.latestRunId !== latestRunId
              ) {
                // Keep the thread sweepable when we already terminated its empty box (or on transient
                // lookup/snooze/blocking skips) so it is never stranded without an active box row.
                if (terminatedEmptyBox) {
                  releaseSetupInfraRecoveryClaim(threadId, setupRunKey, nowIsoStr, {
                    pendingBoxTerminated: true,
                    lastBoxId: box.boxId,
                    lastBoxState: box.state,
                    lastBoxError: box.error,
                  });
                } else if (
                  freshShell === undefined ||
                  (freshShell !== null &&
                    (isSnoozed(freshShell, nowMs) || hasBlockingRuntimeRequest(freshShell)))
                ) {
                  releaseSetupInfraRecoveryClaim(threadId, setupRunKey, nowIsoStr);
                }
                skipped.push({ threadId, reason: "thread_changed_during_heal" });
                return;
              }

              const commandId = CommandId.make(
                `cmd:box-setup-recovery:${threadId}:${latestRunId}:${failedAtMs}:${attemptNumber}`,
              );
              const retried = yield* retryPreparation({
                commandId,
                threadId: freshShell.id,
                runId: latestRunId,
              }).pipe(
                Effect.as(true),
                Effect.tapError((cause) =>
                  Effect.logWarning("t4 session box setup-failed retryPreparation failed", {
                    boxId: box.boxId,
                    threadId,
                    latestRunId,
                    cause,
                  }),
                ),
                Effect.orElseSucceed(() => false),
              );
              if (retried) {
                yield* Effect.logInfo(
                  "t4 session box auto-retried workspace preparation after setup infra failure",
                  {
                    boxId: box.boxId,
                    threadId,
                    latestRunId,
                    attempt: attemptNumber,
                    reason: matched.shortReason,
                  },
                );
                recovered.push(threadId);
              } else {
                releaseSetupInfraRecoveryClaim(threadId, setupRunKey, nowIsoStr, {
                  pendingBoxTerminated: terminatedEmptyBox,
                  lastBoxId: box.boxId,
                  lastBoxState: box.state,
                  lastBoxError: box.error,
                });
                failed.push({ threadId, reason: "retry_preparation_failed" });
              }
            }).pipe(
              Effect.ensuring(
                Effect.sync(() => {
                  inFlightInfraRecoveries.delete(threadId);
                }),
              ),
            );
            continue;
          }

          // For a pre-worktree shell whose failure is NOT workspace_preparation_failed, also apply
          // box-metadata rate limit/backoff before falling through to normal heal + deliver.
          if (isPreWorktreeShell) {
            const normalCheck = checkRateLimitAndBackoff(
              parsedMeta.boxInfraRecovery?.[threadId] ?? null,
              runKey,
            );
            if (!normalCheck.ok) {
              if (normalCheck.reason === "rate_limited") {
                yield* logRateLimitOnce(
                  runKey,
                  normalCheck.effectiveAttempts,
                  normalCheck.effectiveWindowStartedAt,
                );
              }
              skipped.push({ threadId, reason: normalCheck.reason });
              continue;
            }
          }

          const priorSweepHealFailure = failedHealsInSweep.get(box.boxId);
          if (priorSweepHealFailure !== undefined) {
            yield* recordFailedInfraRecoveryAttempt(box.boxId, threadId, nowMs, nowIsoStr);
            failed.push({ threadId, reason: priorSweepHealFailure });
            continue;
          }

          inFlightInfraRecoveries.add(threadId);
          yield* Effect.gen(function* () {
            // Heal the box FIRST: force a live /health probe (and EC2/re-bootstrap recovery)
            // before delivering the resume message.
            const alreadyHealed = healedBoxesInSweep.get(box.boxId);
            const preBootstrapCount = bootstrapCompletionsByBox.get(box.boxId) ?? 0;
            if (alreadyHealed === undefined) {
              verifiedBootstrapByBox.delete(box.boxId);
            }
            const readyOutcome = yield* ensureBoxReady(box.boxId, { touchActivity: true }).pipe(
              Effect.map((ready) => ({ ok: true as const, ready })),
              Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
            );
            if (!readyOutcome.ok) {
              failedHealsInSweep.set(box.boxId, readyOutcome.err.reason);
              yield* recordFailedInfraRecoveryAttempt(box.boxId, threadId, nowMs, nowIsoStr);
              yield* Effect.logWarning(
                "t4 session box infra auto-recovery failed to heal box; skipping resume delivery",
                { boxId: box.boxId, threadId, reason: readyOutcome.err.reason },
              );
              failed.push({ threadId, reason: readyOutcome.err.reason });
              return;
            }

            let didForceRebootstrap = alreadyHealed?.forceRebootstrapped === true;
            const bootstrappedDuringEnsure =
              (bootstrapCompletionsByBox.get(box.boxId) ?? 0) > preBootstrapCount;
            if (
              matched.forceRebootstrapIfAlreadyHealthy &&
              !bootstrappedDuringEnsure &&
              !didForceRebootstrap
            ) {
              const observedGeneration = verifiedBootstrapByBox.get(box.boxId)?.generation ?? 0;
              const rebootstrapOutcome = yield* rebootstrapRunningBox(
                readyOutcome.ready.box,
                readyOutcome.ready.target,
                {
                  touchActivity: true,
                  observedGeneration,
                  onlyIfRunning: false,
                },
              ).pipe(
                Effect.as({ ok: true as const }),
                Effect.catch((err) => Effect.succeed({ ok: false as const, err })),
              );
              if (!rebootstrapOutcome.ok) {
                failedHealsInSweep.set(box.boxId, rebootstrapOutcome.err.reason);
                yield* recordFailedInfraRecoveryAttempt(box.boxId, threadId, nowMs, nowIsoStr);
                yield* Effect.logWarning(
                  "t4 session box infra auto-recovery forced re-bootstrap failed; skipping resume delivery",
                  { boxId: box.boxId, threadId, reason: rebootstrapOutcome.err.reason },
                );
                failed.push({ threadId, reason: rebootstrapOutcome.err.reason });
                return;
              }
              didForceRebootstrap = true;
            }
            healedBoxesInSweep.set(box.boxId, {
              forceRebootstrapped: didForceRebootstrap || bootstrappedDuringEnsure,
            });

            // Re-verify thread shell right before claiming in case the user resumed, snoozed, or closed it during wake.
            const freshShell = yield* sweepOptions
              .getThreadShell(threadId)
              .pipe(Effect.orElseSucceed(() => undefined));
            if (
              freshShell === undefined ||
              freshShell === null ||
              freshShell.deletedAt !== null ||
              freshShell.archivedAt !== null ||
              isSettled(freshShell) ||
              isSnoozed(freshShell, nowMs) ||
              hasBlockingRuntimeRequest(freshShell) ||
              freshShell.status !== "failed" ||
              freshShell.activeRunId !== null ||
              freshShell.latestRunStopRequested === true ||
              freshShell.lastErrorClass === "usage_limit" ||
              freshShell.latestRunId !== shell.latestRunId
            ) {
              skipped.push({ threadId, reason: "thread_changed_during_heal" });
              return;
            }

            // Atomically record boxInfraRecovery BEFORE delivery so crashes/concurrent ticks never double-fire.
            const claimOutcome = yield* withBoxMetaLock(
              box.boxId,
              Effect.gen(function* () {
                const freshBox = yield* getBoxById(box.boxId);
                if (freshBox === null || freshBox.state === "terminated") {
                  return { claimed: false as const, reason: "box_gone" };
                }
                const freshMeta = parseSessionMetadataJson(freshBox.sessionMetadataJson);
                if (
                  freshMeta.pendingSpotReclaimResume != null &&
                  freshMeta.pendingSpotReclaimResume.threadIds.includes(threadId)
                ) {
                  return { claimed: false as const, reason: "pending_spot_reclaim_resume" };
                }
                const freshRec = freshMeta.boxInfraRecovery?.[threadId] ?? null;
                if (freshRec !== null && freshRec.lastRunId === runKey) {
                  return { claimed: false as const, reason: "already_retried_run" };
                }
                const freshWinMs = freshRec !== null ? Date.parse(freshRec.windowStartedAt) : NaN;
                const freshWindowExpired =
                  freshRec === null ||
                  !Number.isFinite(freshWinMs) ||
                  nowMs - freshWinMs > BOX_INFRA_RECOVERY_WINDOW_MS;
                const freshAttempts = freshWindowExpired ? 0 : freshRec.attempts;
                if (freshAttempts >= BOX_INFRA_RECOVERY_MAX_ATTEMPTS) {
                  return { claimed: false as const, reason: "rate_limited" };
                }
                const nextRecord: BoxInfraRecoveryRecord = {
                  windowStartedAt: freshWindowExpired ? nowIsoStr : freshRec.windowStartedAt,
                  attempts: freshAttempts + 1,
                  lastRunId: runKey,
                  lastAttemptAt: nowIsoStr,
                };
                const nextMap: BoxInfraRecoveryMap = {
                  ...freshMeta.boxInfraRecovery,
                  [threadId]: nextRecord,
                };
                yield* store.updateBox(box.boxId, {
                  sessionMetadataJson: mergeBoxInfraRecovery(
                    freshBox.sessionMetadataJson,
                    freshBox.threadId,
                    nextMap,
                  ),
                  updatedAt: nowIsoStr,
                });
                return {
                  claimed: true as const,
                  isMachineRestarted: Date.parse(freshMeta.agentRestartedAt ?? "") >= runBeganAtMs,
                };
              }),
            ).pipe(
              Effect.orElseSucceed(() => ({ claimed: false as const, reason: "metadata_error" })),
            );

            if (!claimOutcome.claimed) {
              skipped.push({ threadId, reason: claimOutcome.reason });
              return;
            }

            const recoveryText = claimOutcome.isMachineRestarted
              ? "Note from t4, not the user: The machine of your Session Box was restarted, because T3's agent on it had stopped answering. Commands and containers that were running have stopped, and files in RAM (/run, tmpfs) are gone. Files on disk are as they were. Check git status and go on where you left off."
              : `Note from t4, not the user: Your previous turn failed due to a Session Box infrastructure/proxy interruption (${matched.shortReason}). The Session Box has been verified healthy and re-bootstrapped automatically; check git status and pick up right where you left off.`;
            const delivered = yield* sweepOptions
              .deliver({
                target: freshShell,
                text: recoveryText,
                deliveryKey: `box-infra-recovery:${threadId}:${runKey}`,
                force: true,
                patient: true,
                createdBy: "system",
                creationSource: "server",
              })
              .pipe(
                Effect.as(true),
                Effect.tapError((cause) =>
                  Effect.logWarning("t4 session box infra auto-recovery delivery failed", {
                    boxId: box.boxId,
                    threadId,
                    latestRunId: freshShell.latestRunId,
                    cause,
                  }),
                ),
                Effect.orElseSucceed(() => false),
              );
            if (delivered) {
              yield* Effect.logInfo(
                "t4 session box auto-recovered failed thread after infra error",
                {
                  boxId: box.boxId,
                  threadId,
                  latestRunId: freshShell.latestRunId,
                  reason: matched.shortReason,
                },
              );
              recovered.push(threadId);
            } else {
              // Release lastRunId so the next backed-off sweep can retry with the same idempotent deliveryKey
              // while keeping the attempt count and window intact.
              yield* releaseFailedInfraDeliveryClaim(box.boxId, threadId, runKey, nowIsoStr);
              failed.push({ threadId, reason: "deliver_failed" });
            }
          }).pipe(
            Effect.ensuring(
              Effect.sync(() => {
                inFlightInfraRecoveries.delete(threadId);
              }),
            ),
          );
        }
      }

      // Retry setup-failed threads whose empty pre-worktree box was already terminated in an earlier
      // attempt whose `retryPreparation` call failed (so the box row is no longer returned by listAll).
      for (const [threadId, pendingRec] of Array.from(setupInfraRecoveryByThread.entries())) {
        if (pendingRec.pendingBoxTerminated !== true || seenThreads.has(threadId)) continue;
        seenThreads.add(threadId);
        if (inFlightInfraRecoveries.has(threadId)) {
          skipped.push({ threadId, reason: "in_flight" });
          continue;
        }
        const shell = yield* sweepOptions
          .getThreadShell(threadId)
          .pipe(Effect.orElseSucceed(() => undefined));
        if (shell === undefined) {
          skipped.push({ threadId, reason: "lookup_failed" });
          continue;
        }
        if (
          shell === null ||
          shell.deletedAt !== null ||
          shell.archivedAt !== null ||
          isSettled(shell) ||
          shell.status !== "failed" ||
          shell.activeRunId !== null ||
          shell.latestRunStopRequested === true ||
          shell.lastErrorClass === "usage_limit" ||
          shell.worktreePath !== null ||
          shell.latestRunId === null
        ) {
          setSetupInfraRecoveryRecord(threadId, { ...pendingRec, pendingBoxTerminated: false });
          continue;
        }
        if (isSnoozed(shell, nowMs)) {
          skipped.push({ threadId, reason: "snoozed" });
          continue;
        }
        if (hasBlockingRuntimeRequest(shell)) {
          skipped.push({ threadId, reason: "blocking_runtime_request" });
          continue;
        }
        const failedAtMs =
          shell.latestRunCompletedAt != null
            ? DateTime.toEpochMillis(shell.latestRunCompletedAt)
            : DateTime.toEpochMillis(shell.updatedAt);
        if (nowMs - failedAtMs > BOX_INFRA_RECOVERY_MAX_FAILURE_AGE_MS) {
          setSetupInfraRecoveryRecord(threadId, { ...pendingRec, pendingBoxTerminated: false });
          skipped.push({ threadId, reason: "failure_too_old" });
          continue;
        }
        const setupRunKey = `${shell.latestRunId}:${failedAtMs}`;
        if (pendingRec.lastRunId === setupRunKey) {
          skipped.push({ threadId, reason: "already_retried_run" });
          continue;
        }
        const recWindowMs = Date.parse(pendingRec.windowStartedAt);
        const windowExpired =
          !Number.isFinite(recWindowMs) || nowMs - recWindowMs > BOX_INFRA_RECOVERY_WINDOW_MS;
        const effectiveAttempts = windowExpired ? 0 : pendingRec.attempts;
        const effectiveWindowStartedAt = windowExpired ? nowIsoStr : pendingRec.windowStartedAt;
        if (effectiveAttempts >= BOX_INFRA_RECOVERY_MAX_ATTEMPTS) {
          const capLogKey = `${threadId}:${setupRunKey}`;
          if (!loggedInfraRecoveryCapRunIds.has(capLogKey)) {
            loggedInfraRecoveryCapRunIds.add(capLogKey);
            if (loggedInfraRecoveryCapRunIds.size > MAX_LOGGED_INFRA_CAP_RUN_IDS) {
              const oldest = loggedInfraRecoveryCapRunIds.values().next().value;
              if (oldest !== undefined) loggedInfraRecoveryCapRunIds.delete(oldest);
            }
            yield* Effect.logWarning(
              "t4 session box infra auto-recovery cap reached (3 attempts per 30m); skipping thread",
              {
                boxId: pendingRec.lastBoxId ?? null,
                threadId,
                latestRunId: shell.latestRunId,
                attempts: effectiveAttempts,
                windowStartedAt: effectiveWindowStartedAt,
              },
            );
          }
          skipped.push({ threadId, reason: "rate_limited" });
          continue;
        }
        const requiredBackoffMs =
          BOX_INFRA_RECOVERY_BACKOFF_MS[
            Math.min(effectiveAttempts, BOX_INFRA_RECOVERY_BACKOFF_MS.length - 1)
          ]!;
        const recLastAttemptMs = Date.parse(pendingRec.lastAttemptAt);
        const backoffAnchorMs =
          !windowExpired && Number.isFinite(recLastAttemptMs)
            ? Math.max(failedAtMs, recLastAttemptMs)
            : failedAtMs;
        if (nowMs - backoffAnchorMs < requiredBackoffMs) {
          skipped.push({ threadId, reason: "backoff" });
          continue;
        }

        let callbackFailureMsg: string | null = null;
        let callbackFailureCode: string | null = null;
        if (sweepOptions.getLatestFailureInfo !== undefined) {
          const info = yield* sweepOptions
            .getLatestFailureInfo(shell)
            .pipe(Effect.orElseSucceed(() => null));
          callbackFailureMsg = info?.message ?? null;
          callbackFailureCode = info?.code ?? null;
        } else if (sweepOptions.getLatestFailureMessage !== undefined) {
          callbackFailureMsg = yield* sweepOptions
            .getLatestFailureMessage(shell)
            .pipe(Effect.orElseSucceed(() => null));
        }
        const combinedFailureParts: Array<string> = [];
        if (typeof shell.lastError === "string" && shell.lastError.trim().length > 0) {
          combinedFailureParts.push(shell.lastError.trim());
        }
        if (
          typeof callbackFailureMsg === "string" &&
          callbackFailureMsg.trim().length > 0 &&
          !combinedFailureParts.includes(callbackFailureMsg.trim())
        ) {
          combinedFailureParts.push(callbackFailureMsg.trim());
        }
        const failureMessage =
          combinedFailureParts.length > 0 ? combinedFailureParts.join("\n") : null;
        const matched = classifySessionBoxInfraFailure({
          message: failureMessage,
          boxState: pendingRec.lastBoxState ?? "error",
          boxError: pendingRec.lastBoxError ?? null,
          secretSyncFailCount: 0,
        });
        if (
          matched === null ||
          callbackFailureCode !== ORCHESTRATION_V2_WORKSPACE_PREPARATION_FAILURE_CODE
        ) {
          setSetupInfraRecoveryRecord(threadId, { ...pendingRec, pendingBoxTerminated: false });
          skipped.push({ threadId, reason: "non_infra_failure" });
          continue;
        }
        if (sweepOptions.retryPreparation === undefined) {
          skipped.push({ threadId, reason: "retry_preparation_unavailable" });
          continue;
        }
        const retryPreparation = sweepOptions.retryPreparation;
        const latestRunId = shell.latestRunId;

        inFlightInfraRecoveries.add(threadId);
        yield* Effect.gen(function* () {
          const attemptNumber = effectiveAttempts + 1;
          setSetupInfraRecoveryRecord(threadId, {
            windowStartedAt: effectiveWindowStartedAt,
            attempts: attemptNumber,
            lastRunId: setupRunKey,
            lastAttemptAt: nowIsoStr,
            pendingBoxTerminated: false,
            lastBoxId: pendingRec.lastBoxId ?? null,
            lastBoxState: pendingRec.lastBoxState ?? "error",
            lastBoxError: pendingRec.lastBoxError ?? null,
          });
          const commandId = CommandId.make(
            `cmd:box-setup-recovery:${threadId}:${latestRunId}:${failedAtMs}:${attemptNumber}`,
          );
          const retried = yield* retryPreparation({
            commandId,
            threadId: shell.id,
            runId: latestRunId,
          }).pipe(
            Effect.as(true),
            Effect.tapError((cause) =>
              Effect.logWarning("t4 session box setup-failed retryPreparation failed", {
                boxId: pendingRec.lastBoxId ?? null,
                threadId,
                latestRunId,
                cause,
              }),
            ),
            Effect.orElseSucceed(() => false),
          );
          if (retried) {
            yield* Effect.logInfo(
              "t4 session box auto-retried workspace preparation after setup infra failure",
              {
                boxId: pendingRec.lastBoxId ?? null,
                threadId,
                latestRunId,
                attempt: attemptNumber,
                reason: matched.shortReason,
              },
            );
            recovered.push(threadId);
          } else {
            releaseSetupInfraRecoveryClaim(threadId, setupRunKey, nowIsoStr, {
              pendingBoxTerminated: true,
              lastBoxId: pendingRec.lastBoxId ?? null,
              lastBoxState: pendingRec.lastBoxState ?? "error",
              lastBoxError: pendingRec.lastBoxError ?? null,
            });
            failed.push({ threadId, reason: "retry_preparation_failed" });
          }
        }).pipe(
          Effect.ensuring(
            Effect.sync(() => {
              inFlightInfraRecoveries.delete(threadId);
            }),
          ),
        );
      }

      return { ok: true, recovered, skipped, failed } as const;
    });

  const resolveTargetForOperation = Effect.fn("T4SessionBoxManager.resolveTarget")(function* (
    boxOrId: T4SessionBoxRow | string,
    wakeIfStopped: boolean,
    shouldTouchActivity: boolean = wakeIfStopped,
  ): Effect.fn.Return<ReadySessionBox | null, T4SessionBoxError> {
    const box =
      typeof boxOrId === "string"
        ? ((yield* getBoxById(boxOrId)) ?? (yield* getBoxForThread(boxOrId)))
        : boxOrId;
    if (box === null || box.state === "terminated") return null;
    if (wakeIfStopped) {
      return yield* ensureBoxReady(box.boxId, { touchActivity: shouldTouchActivity });
    }
    if (box.state === "running" && !stoppingBoxes.has(box.boxId)) {
      const target = buildTarget(box);
      if (target !== null) {
        if (shouldTouchActivity) yield* touchActivity(box.boxId);
        return { box, target };
      }
    }
    return null;
  });

  const runCommand: T4SessionBoxManager["Service"]["runCommand"] = Effect.fn(
    "T4SessionBoxManager.runCommand",
  )(function* (boxIdOrThreadId, input) {
    const wakeIfStopped = input.wakeIfStopped !== false;
    const shouldTouch = input.touchActivity ?? wakeIfStopped;
    const ready = yield* resolveTargetForOperation(boxIdOrThreadId, wakeIfStopped, shouldTouch);
    if (ready === null) return null;
    const observedGeneration = verifiedBootstrapByBox.get(ready.box.boxId)?.generation ?? 0;
    const retryOptions = makeSpawnRetryOptions({
      boxId: ready.box.boxId,
      observedGeneration,
      touchActivity: shouldTouch,
      operation: "runCommand",
      allowTransientWake: wakeIfStopped,
    });
    const toError = (cause: unknown) =>
      new T4SessionBoxError({
        operation: "run-command",
        boxId: ready.box.boxId,
        reason: cause instanceof Error ? cause.message : String(cause),
        cause,
      });
    const { stopGraceMs } = input;
    return yield* withActiveRef(
      ready.box.boxId,
      stopGraceMs === undefined
        ? Effect.tryPromise({
            try: () => runRemoteCommand(ready.target, input, retryOptions),
            catch: toError,
          })
        : Effect.callback<RemoteCommandRunResult, T4SessionBoxError>((resume, signal) => {
            const ended = runRemoteCommand(
              ready.target,
              { ...input, stop: { signal, graceMs: stopGraceMs } },
              retryOptions,
            ).then(
              (result) => resume(Effect.succeed(result)),
              (cause) => resume(Effect.fail(toError(cause))),
            );
            // An interrupted caller goes on only once the process has ended.
            return Effect.promise(() => ended);
          }),
    );
  });

  const fsStat: T4SessionBoxManager["Service"]["fsStat"] = Effect.fn("T4SessionBoxManager.fsStat")(
    function* (box, absPath, opts) {
      const wakeIfStopped = opts?.wakeIfStopped !== false;
      const shouldTouch = opts?.touchActivity ?? wakeIfStopped;
      const ready = yield* resolveTargetForOperation(box, wakeIfStopped, shouldTouch);
      if (ready === null) return null;
      return yield* Effect.tryPromise({
        try: () => agentFsStat(ready.target, absPath),
        catch: (cause) =>
          new T4SessionBoxError({
            operation: "fs-stat",
            boxId: ready.box.boxId,
            reason: cause instanceof Error ? cause.message : String(cause),
            cause,
          }),
      });
    },
  );

  const fsList: T4SessionBoxManager["Service"]["fsList"] = Effect.fn("T4SessionBoxManager.fsList")(
    function* (box, absPath, opts) {
      const wakeIfStopped = opts?.wakeIfStopped !== false;
      const shouldTouch = opts?.touchActivity ?? wakeIfStopped;
      const ready = yield* resolveTargetForOperation(box, wakeIfStopped, shouldTouch);
      if (ready === null) return null;
      return yield* Effect.tryPromise({
        try: () => agentFsList(ready.target, absPath),
        catch: (cause) =>
          new T4SessionBoxError({
            operation: "fs-list",
            boxId: ready.box.boxId,
            reason: cause instanceof Error ? cause.message : String(cause),
            cause,
          }),
      });
    },
  );

  const fsRead: T4SessionBoxManager["Service"]["fsRead"] = Effect.fn("T4SessionBoxManager.fsRead")(
    function* (box, input, opts) {
      const wakeIfStopped = opts?.wakeIfStopped !== false;
      const shouldTouch = opts?.touchActivity ?? wakeIfStopped;
      const ready = yield* resolveTargetForOperation(box, wakeIfStopped, shouldTouch);
      if (ready === null) return null;
      return yield* Effect.tryPromise({
        try: () => agentFsRead(ready.target, input),
        catch: (cause) =>
          new T4SessionBoxError({
            operation: "fs-read",
            boxId: ready.box.boxId,
            reason: cause instanceof Error ? cause.message : String(cause),
            cause,
          }),
      });
    },
  );

  const fsWrite: T4SessionBoxManager["Service"]["fsWrite"] = Effect.fn(
    "T4SessionBoxManager.fsWrite",
  )(function* (box, input, opts) {
    const ready = yield* resolveTargetForOperation(box, opts?.wakeIfStopped !== false);
    if (ready === null) {
      return yield* new T4SessionBoxError({
        operation: "fs-write",
        boxId: box.boxId,
        reason: "session box unavailable",
      });
    }
    return yield* Effect.tryPromise({
      try: () => agentFsWrite(ready.target, input),
      catch: (cause) =>
        new T4SessionBoxError({
          operation: "fs-write",
          boxId: ready.box.boxId,
          reason: cause instanceof Error ? cause.message : String(cause),
          cause,
        }),
    });
  });

  const fsRm: T4SessionBoxManager["Service"]["fsRm"] = Effect.fn("T4SessionBoxManager.fsRm")(
    function* (box, input) {
      const ready = yield* resolveTargetForOperation(box, true);
      if (ready === null) {
        return yield* new T4SessionBoxError({
          operation: "fs-rm",
          boxId: box.boxId,
          reason: "session box unavailable",
        });
      }
      return yield* Effect.tryPromise({
        try: () => agentFsRm(ready.target, input),
        catch: (cause) =>
          new T4SessionBoxError({
            operation: "fs-rm",
            boxId: ready.box.boxId,
            reason: cause instanceof Error ? cause.message : String(cause),
            cause,
          }),
      });
    },
  );

  const antigravityProbe: T4SessionBoxManager["Service"]["antigravityProbe"] = Effect.fn(
    "T4SessionBoxManager.antigravityProbe",
  )(function* (box, payload) {
    const target = targetForRunningBox(box);
    if (target === null) return null;
    return yield* Effect.tryPromise({
      try: () => agentAntigravityProbe(target, payload),
      catch: (cause) =>
        new T4SessionBoxError({
          operation: "antigravity-probe",
          boxId: box.boxId,
          reason: cause instanceof Error ? cause.message : String(cause),
          cause,
        }),
    });
  });

  const stageInboundAttachments: T4SessionBoxManager["Service"]["stageInboundAttachments"] =
    Effect.fn("T4SessionBoxManager.stageInboundAttachments")(
      function* (threadId, localPaths, worktreePath) {
        const mapped = new Map<string, string>();
        if (localPaths.length === 0) return mapped;
        const box =
          (yield* getBoxForThread(threadId)) ??
          (worktreePath ? yield* getBoxForPath(worktreePath) : null);
        if (box === null || box.state === "terminated") return mapped;
        const ready = yield* ensureBoxReady(box.boxId, { waitUntilFree: true }).pipe(
          Effect.tapError((cause) =>
            Effect.logWarning("t4 session box stageInboundAttachments failed to ready box", {
              boxId: box.boxId,
              threadId,
              cause,
            }),
          ),
          Effect.orElseSucceed(() => null),
        );
        if (ready === null) return mapped;
        const persistedEntries: Array<StagedNativeAttachmentRecord> = [];
        yield* withActiveRef(
          ready.box.boxId,
          Effect.gen(function* () {
            for (const localPath of localPaths) {
              if (!(yield* lookAtLocalFiles(() => isRegularNonSymlinkLocalFile(localPath)))) {
                yield* Effect.logWarning(
                  "t4 session box skipped missing or non-regular inbound attachment",
                  { boxId: ready.box.boxId, localPath },
                );
                continue;
              }
              const remotePath = NodePath.posix.join(
                "/tmp",
                "t3-attachments",
                ready.box.boxId,
                NodePath.basename(localPath),
              );
              const writeResult = yield* Effect.tryPromise({
                try: (signal) =>
                  agentFsWriteFile(
                    ready.target,
                    { path: remotePath, localPath, mode: 0o600 },
                    { signal },
                  ),
                catch: (cause) =>
                  new T4SessionBoxError({
                    operation: "stage-attachment",
                    boxId: ready.box.boxId,
                    reason: cause instanceof Error ? cause.message : String(cause),
                    cause,
                  }),
              }).pipe(
                Effect.as(true),
                Effect.tapError((cause) =>
                  Effect.logWarning("t4 session box failed to stage inbound attachment", {
                    boxId: ready.box.boxId,
                    localPath,
                    remotePath,
                    cause,
                  }),
                ),
                Effect.orElseSucceed(() => false),
              );
              if (writeResult) {
                mapped.set(localPath, remotePath);
                persistedEntries.push({ localPath, remotePath });
              }
            }
          }),
        );
        if (persistedEntries.length > 0) {
          yield* recordStagedFilesInMetadata(ready.box.boxId, {
            nativeAttachments: persistedEntries,
          });
        }
        return mapped;
      },
    );

  const stageReferencedArtifacts: T4SessionBoxManager["Service"]["stageReferencedArtifacts"] =
    Effect.fn("T4SessionBoxManager.stageReferencedArtifacts")(
      function* (threadId, texts, worktreePath) {
        const empty: StageReferencedArtifactsResult = {
          staged: [],
          skipped: [],
          failed: [],
          diverged: [],
        };
        if (!texts.some((text) => text.includes("/artifacts/"))) {
          return empty;
        }
        const box =
          (yield* getBoxForThread(threadId)) ??
          (worktreePath ? yield* getBoxForPath(worktreePath) : null);
        if (box === null || box.state === "terminated") {
          return empty;
        }
        const files = yield* lookAtLocalFiles(() =>
          extractControlPlaneArtifactPaths(texts, homeDir),
        );
        if (files.length === 0) {
          return empty;
        }
        const readyOutcome = yield* ensureBoxReady(box.boxId, { waitUntilFree: true }).pipe(
          Effect.map((ready) => ({ ok: true as const, ready })),
          Effect.catch((cause) =>
            Effect.logWarning("t4 session box stageReferencedArtifacts failed to ready box", {
              boxId: box.boxId,
              threadId,
              cause,
            }).pipe(
              Effect.as({
                ok: false as const,
                reason: cause instanceof Error ? cause.message : String(cause),
              }),
            ),
          ),
        );
        if (!readyOutcome.ok) {
          return {
            staged: [],
            skipped: [],
            diverged: [],
            failed: files.map((file) => ({
              path: file.remotePath,
              reason: readyOutcome.reason,
              kind: file.kind,
            })),
          };
        }
        const { ready } = readyOutcome;
        const staged: Array<string> = [];
        const skipped: Array<string> = [];
        const failed: Array<StagedArtifactFailure> = [];
        const diverged: Array<string> = [];
        const relPathsToPersist: Array<string> = [];

        yield* withActiveRef(
          ready.box.boxId,
          Effect.gen(function* () {
            for (const file of files) {
              if (file.kind === "upload_or_plaud") {
                const cacheKey = `${ready.box.boxId}\0${ready.box.instanceId ?? ""}\0${file.relPath}`;
                const cached = stagedUploadCache.get(cacheKey);
                if (
                  cached !== undefined &&
                  cached.size === file.size &&
                  cached.mtimeMs === Math.trunc(file.mtimeMs)
                ) {
                  skipped.push(file.remotePath);
                  relPathsToPersist.push(file.relPath);
                  continue;
                }

                const existingStat = yield* Effect.tryPromise({
                  try: () => agentFsStat(ready.target, file.remotePath),
                  catch: (cause) =>
                    new T4SessionBoxError({
                      operation: "stage-artifact-stat",
                      boxId: ready.box.boxId,
                      reason: cause instanceof Error ? cause.message : String(cause),
                      cause,
                    }),
                }).pipe(Effect.orElseSucceed(() => null));

                if (
                  existingStat !== null &&
                  existingStat.exists &&
                  existingStat.type === "file" &&
                  existingStat.size === file.size
                ) {
                  rememberStagedUpload(
                    ready.box.boxId,
                    ready.box.instanceId,
                    file.relPath,
                    file.size,
                    file.mtimeMs,
                  );
                  skipped.push(file.remotePath);
                  relPathsToPersist.push(file.relPath);
                  continue;
                }

                const writeOutcome = yield* Effect.tryPromise({
                  try: (signal) =>
                    agentFsWriteFile(
                      ready.target,
                      {
                        path: file.remotePath,
                        localPath: file.localPath,
                        mode: 0o644,
                      },
                      { signal },
                    ),
                  catch: (cause) =>
                    new T4SessionBoxError({
                      operation: "stage-artifact",
                      boxId: ready.box.boxId,
                      reason: cause instanceof Error ? cause.message : String(cause),
                      cause,
                    }),
                }).pipe(
                  Effect.as({ ok: true as const }),
                  Effect.catch((err) =>
                    Effect.logWarning("t4 session box failed to stage referenced upload/plaud", {
                      boxId: ready.box.boxId,
                      remotePath: file.remotePath,
                      cause: err,
                    }).pipe(Effect.as({ ok: false as const, reason: err.reason })),
                  ),
                );

                if (writeOutcome.ok) {
                  rememberStagedUpload(
                    ready.box.boxId,
                    ready.box.instanceId,
                    file.relPath,
                    file.size,
                    file.mtimeMs,
                  );
                  staged.push(file.remotePath);
                  relPathsToPersist.push(file.relPath);
                } else {
                  failed.push({
                    path: file.remotePath,
                    reason: writeOutcome.reason,
                    kind: file.kind,
                  });
                }
                continue;
              }

              // General ~/artifacts/...: ALWAYS stat first, NEVER overwrite existing box files,
              // and fail closed when stat errors.
              const statOutcome = yield* Effect.tryPromise({
                try: () => agentFsStat(ready.target, file.remotePath),
                catch: (cause) =>
                  new T4SessionBoxError({
                    operation: "stage-artifact-stat",
                    boxId: ready.box.boxId,
                    reason: cause instanceof Error ? cause.message : String(cause),
                    cause,
                  }),
              }).pipe(
                Effect.map((stat) => ({ ok: true as const, stat })),
                Effect.catch((err) =>
                  Effect.logWarning(
                    "t4 session box skipped general artifact because remote stat failed",
                    {
                      boxId: ready.box.boxId,
                      remotePath: file.remotePath,
                      cause: err,
                    },
                  ).pipe(Effect.as({ ok: false as const, reason: err.reason })),
                ),
              );

              if (!statOutcome.ok) {
                failed.push({
                  path: file.remotePath,
                  reason: `remote stat failed (${statOutcome.reason}); skipped to avoid overwriting local copy`,
                  kind: file.kind,
                });
                continue;
              }

              if (statOutcome.stat.exists) {
                const remoteSize = statOutcome.stat.size;
                const remoteMtimeMs = statOutcome.stat.mtimeMs;
                const sizeDiffers =
                  statOutcome.stat.type !== "file" ||
                  remoteSize === undefined ||
                  remoteSize !== file.size;
                const mtimeDiffers =
                  remoteMtimeMs !== undefined &&
                  file.mtimeMs - remoteMtimeMs > ARTIFACT_DIVERGENCE_MTIME_TOLERANCE_MS;
                if (sizeDiffers || mtimeDiffers) {
                  yield* Effect.logWarning(
                    "t4 session box kept existing general artifact that differs from control-plane copy",
                    {
                      boxId: ready.box.boxId,
                      remotePath: file.remotePath,
                      localSize: file.size,
                      remoteSize,
                      localMtimeMs: Math.trunc(file.mtimeMs),
                      remoteMtimeMs,
                    },
                  );
                  diverged.push(file.remotePath);
                } else {
                  skipped.push(file.remotePath);
                }
                continue;
              }

              const writeOutcome = yield* Effect.tryPromise({
                try: (signal) =>
                  agentFsWriteFile(
                    ready.target,
                    {
                      path: file.remotePath,
                      localPath: file.localPath,
                      mode: 0o644,
                    },
                    { signal },
                  ),
                catch: (cause) =>
                  new T4SessionBoxError({
                    operation: "stage-artifact",
                    boxId: ready.box.boxId,
                    reason: cause instanceof Error ? cause.message : String(cause),
                    cause,
                  }),
              }).pipe(
                Effect.as({ ok: true as const }),
                Effect.catch((err) =>
                  Effect.logWarning("t4 session box failed to stage general artifact", {
                    boxId: ready.box.boxId,
                    remotePath: file.remotePath,
                    cause: err,
                  }).pipe(Effect.as({ ok: false as const, reason: err.reason })),
                ),
              );

              if (writeOutcome.ok) {
                staged.push(file.remotePath);
                relPathsToPersist.push(file.relPath);
              } else {
                failed.push({
                  path: file.remotePath,
                  reason: writeOutcome.reason,
                  kind: file.kind,
                });
              }
            }
          }),
        );

        if (relPathsToPersist.length > 0) {
          yield* recordStagedFilesInMetadata(ready.box.boxId, {
            artifactRelPaths: relPathsToPersist,
          });
        }
        return { staged, skipped, failed, diverged };
      },
    );

  const stageSecretFilesForThread: T4SessionBoxManager["Service"]["stageSecretFilesForThread"] =
    Effect.fn("T4SessionBoxManager.stageSecretFilesForThread")(
      function* (threadId, fileNames, worktreePath, opts) {
        const box =
          (yield* getBoxForThread(threadId)) ??
          (worktreePath ? yield* getBoxForPath(worktreePath) : null);
        if (box === null || box.state === "terminated") {
          return {
            isSessionBox: false,
            staged: new Map<string, string>(),
            missing: [],
            failed: [],
          };
        }

        const staged = new Map<string, string>();
        const missing: Array<string> = [];
        const failed: Array<StageSecretFileFailure> = [];
        const seen = new Set<string>();
        const uniqueNames: Array<string> = [];
        for (const rawName of fileNames) {
          if (seen.has(rawName)) continue;
          seen.add(rawName);
          if (!REQUEST_SECRET_FILE_RE.test(rawName)) {
            failed.push({ fileName: rawName, reason: "invalid secret filename" });
            continue;
          }
          uniqueNames.push(rawName);
        }

        if (uniqueNames.length === 0) {
          return { isSessionBox: true, staged, missing, failed };
        }

        const hostSecretsDir = yield* resolveHostSecretsDir(opts?.secretsDir);
        if (hostSecretsDir === null) {
          for (const fileName of uniqueNames) {
            failed.push({ fileName, reason: "host secrets directory unavailable" });
          }
          return { isSessionBox: true, staged, missing, failed };
        }

        const toPush: Array<{ readonly fileName: string; readonly content: string }> = [];
        for (const fileName of uniqueNames) {
          const read = readHostRequestSecretFile(hostSecretsDir, fileName);
          if (read.kind === "ok") {
            toPush.push({ fileName, content: read.content });
          } else if (read.kind === "missing") {
            missing.push(fileName);
          } else {
            failed.push({ fileName, reason: read.reason });
          }
        }

        if (toPush.length === 0) {
          return { isSessionBox: true, staged, missing, failed };
        }

        const wakeIfStopped = opts?.wakeIfStopped !== false;
        const readyOutcome = wakeIfStopped
          ? yield* ensureBoxReady(box.boxId, { waitUntilFree: true }).pipe(
              Effect.map((ready) => ({ ok: true as const, ready })),
              Effect.catch((cause) =>
                Effect.logWarning("t4 session box stageSecretFilesForThread failed to ready box", {
                  boxId: box.boxId,
                  threadId,
                  fileCount: toPush.length,
                  reason: cause.reason,
                }).pipe(Effect.as({ ok: false as const, reason: cause.reason })),
              ),
            )
          : yield* resolveTargetForOperation(box, false).pipe(
              Effect.map((ready) =>
                ready !== null
                  ? ({ ok: true as const, ready } as const)
                  : ({
                      ok: false as const,
                      reason: `session box is not running (${box.state})`,
                    } as const),
              ),
              Effect.catch((cause) =>
                Effect.logWarning(
                  "t4 session box stageSecretFilesForThread could not resolve running box",
                  {
                    boxId: box.boxId,
                    threadId,
                    fileCount: toPush.length,
                    reason: cause.reason,
                  },
                ).pipe(Effect.as({ ok: false as const, reason: cause.reason })),
              ),
            );

        if (!readyOutcome.ok) {
          for (const entry of toPush) {
            failed.push({ fileName: entry.fileName, reason: readyOutcome.reason });
          }
          return { isSessionBox: true, staged, missing, failed };
        }

        const { ready } = readyOutcome;
        const envFiles: Record<string, string> = {};
        for (const entry of toPush) {
          envFiles[`${REQUEST_SECRETS_SUBDIR}/${entry.fileName}`] = entry.content;
        }

        const syncOutcome = yield* withActiveRef(
          ready.box.boxId,
          Effect.tryPromise({
            try: () => agentSyncSecrets(ready.target, { envFiles }),
            catch: (cause) => {
              const httpStatus =
                typeof cause === "object" &&
                cause !== null &&
                "status" in cause &&
                typeof (cause as { readonly status?: unknown }).status === "number"
                  ? (cause as { readonly status: number }).status
                  : undefined;
              return {
                err: new T4SessionBoxError({
                  operation: "stage-request-secrets",
                  boxId: ready.box.boxId,
                  threadId,
                  reason: cause instanceof Error ? cause.message : "secret sync failed",
                }),
                uncertainWrite: httpStatus === undefined,
              };
            },
          }),
        ).pipe(
          Effect.as({ ok: true as const }),
          Effect.catch(({ err, uncertainWrite }) =>
            Effect.logWarning("t4 session box failed to sync request secret files", {
              boxId: ready.box.boxId,
              threadId,
              fileCount: toPush.length,
              reason: err.reason,
            }).pipe(Effect.as({ ok: false as const, reason: err.reason, uncertainWrite })),
          ),
        );

        if (!syncOutcome.ok) {
          // If the request timed out or dropped without an HTTP status, the box may have written
          // the secret before the socket failed; track the filename so 24h cleanup still removes it.
          if (syncOutcome.uncertainWrite) {
            yield* recordStagedFilesInMetadata(ready.box.boxId, {
              requestSecretFiles: toPush.map((entry) => entry.fileName),
            });
          }
          for (const entry of toPush) {
            failed.push({ fileName: entry.fileName, reason: syncOutcome.reason });
          }
          return { isSessionBox: true, staged, missing, failed };
        }

        const stagedNames: Array<string> = [];
        for (const entry of toPush) {
          const remotePath = NodePath.posix.join(
            remoteSecretsDir,
            REQUEST_SECRETS_SUBDIR,
            entry.fileName,
          );
          staged.set(entry.fileName, remotePath);
          stagedNames.push(entry.fileName);
        }

        if (stagedNames.length > 0) {
          yield* recordStagedFilesInMetadata(ready.box.boxId, {
            requestSecretFiles: stagedNames,
          });
        }

        return { isSessionBox: true, staged, missing, failed };
      },
    );

  const isHostSecretFileDefinitelyMissing = (filesDir: string, fileName: string): boolean => {
    try {
      const dirStat = NodeFS.lstatSync(filesDir);
      if (dirStat.isSymbolicLink() || !dirStat.isDirectory()) return false;
    } catch (cause) {
      const code = (cause as NodeJS.ErrnoException | null)?.code;
      return code === "ENOENT" || code === "ENOTDIR";
    }
    try {
      NodeFS.lstatSync(NodePath.join(filesDir, fileName));
      return false;
    } catch (cause) {
      const code = (cause as NodeJS.ErrnoException | null)?.code;
      return code === "ENOENT" || code === "ENOTDIR";
    }
  };

  const removeExpiredSecretFiles: T4SessionBoxManager["Service"]["removeExpiredSecretFiles"] =
    Effect.fn("T4SessionBoxManager.removeExpiredSecretFiles")(function* (fileNames, opts) {
      const expiredNames = [
        ...new Set(fileNames.filter((name) => REQUEST_SECRET_FILE_RE.test(name))),
      ];
      const reconcileDir = opts?.reconcileMissingFromDir?.trim() || undefined;
      if (expiredNames.length === 0 && reconcileDir === undefined) {
        return { boxesUpdated: 0, filesRemoved: 0 };
      }
      const expiredSet = new Set(expiredNames);
      const boxes = yield* store
        .listAll({ includeTerminated: false })
        .pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<T4SessionBoxRow>));
      const matchingBoxes = boxes.flatMap((box) => {
        const persisted = parseSessionMetadataJson(box.sessionMetadataJson);
        const matched = (persisted.stagedRequestSecretFiles ?? []).filter(
          (name) =>
            expiredSet.has(name) ||
            (reconcileDir !== undefined && isHostSecretFileDefinitelyMissing(reconcileDir, name)),
        );
        return matched.length > 0 ? [{ box, matched }] : [];
      });
      if (matchingBoxes.length === 0) {
        return { boxesUpdated: 0, filesRemoved: 0 };
      }

      const outcomes = yield* Effect.forEach(
        matchingBoxes,
        ({ box, matched }) =>
          Effect.gen(function* () {
            if (box.state === "stopped" || box.state === "hibernated") {
              if (inFlightWakes.has(box.boxId)) {
                return 0;
              }
              const pruned = yield* pruneStagedRequestSecretFilesFromMetadata(box.boxId, matched);
              return pruned ? matched.length : 0;
            }
            if (box.state !== "running" || stoppingBoxes.has(box.boxId)) {
              return 0;
            }
            const target = buildTarget(box);
            if (target === null) {
              yield* Effect.logWarning(
                "t4 session box skipping expired request secret prune because running target is unavailable",
                { boxId: box.boxId, fileCount: matched.length },
              );
              return 0;
            }
            const envFiles: Record<string, null> = {};
            for (const fileName of matched) {
              envFiles[`${REQUEST_SECRETS_SUBDIR}/${fileName}`] = null;
            }
            const synced = yield* Effect.tryPromise({
              try: () => agentSyncSecrets(target, { envFiles }, 5_000),
              catch: (cause) =>
                new T4SessionBoxError({
                  operation: "remove-expired-request-secrets",
                  boxId: box.boxId,
                  reason: cause instanceof Error ? cause.message : "secret removal sync failed",
                }),
            }).pipe(
              Effect.as(true),
              Effect.catch((err) =>
                Effect.logWarning(
                  "t4 session box failed to remove expired request secret files from running box; retaining metadata for retry",
                  { boxId: box.boxId, fileCount: matched.length, reason: err.reason },
                ).pipe(Effect.as(false)),
              ),
            );
            if (!synced) {
              return 0;
            }
            const pruned = yield* pruneStagedRequestSecretFilesFromMetadata(box.boxId, matched);
            return pruned ? matched.length : 0;
          }),
        { concurrency: BROADCAST_CONCURRENCY },
      );

      let boxesUpdated = 0;
      let filesRemoved = 0;
      for (const removedCount of outcomes) {
        if (removedCount > 0) {
          boxesUpdated += 1;
          filesRemoved += removedCount;
        }
      }
      return { boxesUpdated, filesRemoved };
    });

  const stageTempToolFile: T4SessionBoxManager["Service"]["stageTempToolFile"] = Effect.fn(
    "T4SessionBoxManager.stageTempToolFile",
  )(function* (threadId, input) {
    const box = yield* getBoxForThread(threadId);
    if (box === null || box.state === "terminated") {
      return { isSessionBox: false, remotePath: null };
    }
    if (
      (input.subDir !== "t3-mcp-tool-output" && input.subDir !== "t3-browser-artifacts") ||
      !isSafeSingleSegmentFileName(input.fileName)
    ) {
      yield* Effect.logWarning("t4 session box rejected unsafe temp tool file name", {
        boxId: box.boxId,
        threadId,
        subDir: input.subDir,
      });
      return { isSessionBox: true, remotePath: null };
    }
    const ready = yield* resolveTargetForOperation(box, false).pipe(
      Effect.tapError((err) =>
        Effect.logWarning("t4 session box stageTempToolFile could not resolve running box", {
          boxId: box.boxId,
          threadId,
          subDir: input.subDir,
          reason: err.reason,
        }),
      ),
      Effect.orElseSucceed(() => null),
    );
    if (ready === null) {
      return { isSessionBox: true, remotePath: null };
    }
    const remotePath = NodePath.posix.join("/tmp", input.subDir, input.fileName);
    const written = yield* withActiveRef(
      ready.box.boxId,
      Effect.tryPromise({
        try: () =>
          agentFsWrite(ready.target, {
            path: remotePath,
            content: input.content,
            mode: input.mode,
          }),
        catch: (cause) =>
          new T4SessionBoxError({
            operation: "stage-temp-tool-file",
            boxId: ready.box.boxId,
            threadId,
            reason: cause instanceof Error ? cause.message : String(cause),
            cause,
          }),
      }),
    ).pipe(
      Effect.as(true),
      Effect.tapError((err) =>
        Effect.logWarning("t4 session box failed to write temp tool file", {
          boxId: ready.box.boxId,
          threadId,
          remotePath,
          reason: err.reason,
        }),
      ),
      Effect.orElseSucceed(() => false),
    );
    return { isSessionBox: true, remotePath: written ? remotePath : null };
  });

  const copyLinkedArtifacts: T4SessionBoxManager["Service"]["copyLinkedArtifacts"] = Effect.fn(
    "T4SessionBoxManager.copyLinkedArtifacts",
  )(function* (threadId, texts, worktreePath) {
    const links = findArtifactLinks(texts, { client: getConfig().client, homeDir });
    if (links.length === 0) return;
    yield* Effect.gen(function* () {
      const box =
        (yield* getBoxForThread(threadId)) ??
        (worktreePath ? yield* getBoxForPath(worktreePath) : null);
      const target = box?.state === "running" ? buildTarget(box) : null;
      if (box === null || target === null) return;
      // A reply is stored more than once; its files are copied once.
      const wanted = links
        .map((paths) => ({ paths, key: `${box.boxId}:${paths[0]}` }))
        .filter(({ key }) => !linkedPullsInFlight.has(key));
      if (wanted.length === 0) return;
      for (const { key } of wanted) linkedPullsInFlight.add(key);
      const result = yield* Effect.promise((signal) =>
        pullLinkedArtifacts({
          target,
          homeDir,
          links: wanted.map(({ paths }) => paths),
          noProgressMs: homePullTimeoutMs,
          maxMs: LINKED_ARTIFACTS_PULL_MAX_MS,
          signal,
        }),
      ).pipe(
        Effect.ensuring(
          Effect.sync(() => {
            for (const { key } of wanted) linkedPullsInFlight.delete(key);
          }),
        ),
      );
      if (Object.values(result).every(({ count }) => count === 0)) return;
      yield* (result.failed.count > 0 ? Effect.logWarning : Effect.logInfo)(
        "t4 session box copied linked ~/artifacts files to mserv",
        { boxId: box.boxId, threadId, ...result },
      );
    }).pipe(Effect.forkIn(managerScope));
  });

  const collectAndPersistRemoteMedia: T4SessionBoxManager["Service"]["collectAndPersistRemoteMedia"] =
    Effect.fn("T4SessionBoxManager.collectAndPersistRemoteMedia")(
      function* (threadId, markdown, worktreePath) {
        const box =
          (yield* getBoxForThread(threadId)) ??
          (worktreePath ? yield* getBoxForPath(worktreePath) : null);
        if (box === null || box.state !== "running") return markdown;
        const target = buildTarget(box);
        if (target === null) return markdown;
        const candidates = extractImageLinks(markdown, box.worktreePath);
        if (candidates.length === 0) return markdown;
        const imagesDir =
          env.T4_DURABLE_IMAGES_DIR?.trim() || NodePath.join(homeDir, "artifacts", "images");
        const collected = yield* Effect.tryPromise({
          try: () => agentMediaCollect(target, candidates),
          catch: (cause) =>
            new T4SessionBoxError({
              operation: "media-collect",
              boxId: box.boxId,
              reason: cause instanceof Error ? cause.message : String(cause),
              cause,
            }),
        }).pipe(Effect.orElseSucceed(() => []));
        if (collected.length === 0) return markdown;
        const replacements = new Map<string, string>();
        for (const file of collected) {
          if (SECRET_NAME_RE.test(file.fileName)) continue;
          const dest = yield* Effect.promise(() => persistCollectedMediaFile(imagesDir, file)).pipe(
            Effect.uninterruptible,
          );
          if (dest !== null) {
            replacements.set(file.sourcePath, dest);
          }
        }
        if (replacements.size === 0) return markdown;
        return markdown.replace(
          /(!\[[^\]]*\]\(<?)(\/[^)\s>]+?\.(?:png|jpe?g|gif|webp|svg))(>?\))/gi,
          (whole, open: string, source: string, close: string) => {
            const next = replacements.get(source);
            return next !== undefined ? `${open}${next}${close}` : whole;
          },
        );
      },
    );

  // AI-825: T3 closes an idle agent, so an agent's end is not work. markWorkingBoxes sees its work.
  const endCountsAsActivity = (req: RemoteProcSpawnRequest) => req.cgroup !== "ai-cli";

  const spawnNodeChildProcess: T4SessionBoxManager["Service"]["spawnNodeChildProcess"] = (
    ready,
    req,
    sig,
  ) => {
    const boxId = ready.box.boxId;
    const observedGeneration = verifiedBootstrapByBox.get(boxId)?.generation ?? 0;
    const release = acquireActiveRefSync(boxId);
    touchActivityFireAndForget(boxId);
    let cleaned = false;
    const onDone = () => {
      if (cleaned) return;
      cleaned = true;
      release();
      if (endCountsAsActivity(req)) touchActivityFireAndForget(boxId);
    };
    let child: ReturnType<typeof spawnRemoteNodeChildProcess>;
    try {
      child = spawnRemoteNodeChildProcess(
        ready.target,
        req,
        sig,
        makeSpawnRetryOptions({
          boxId,
          observedGeneration,
          touchActivity: true,
          operation: "spawnNodeChildProcess",
          signal: sig,
        }),
      );
    } catch (err) {
      onDone();
      throw err;
    }
    child.once("exit", onDone);
    child.once("close", onDone);
    return child;
  };

  const spawnEffectHandle: T4SessionBoxManager["Service"]["spawnEffectHandle"] = Effect.fn(
    "T4SessionBoxManager.spawnEffectHandle",
  )(function* (ready, req, opts) {
    const boxId = ready.box.boxId;
    const observedGeneration = verifiedBootstrapByBox.get(boxId)?.generation ?? 0;
    const shouldTouch = (opts?.touchActivity ?? req.touchActivity) !== false;
    const { touchActivity: _ignoredTouch, ...spawnReq } = req;
    const scope = yield* Scope.Scope;
    const release = acquireActiveRefSync(boxId);
    if (shouldTouch) yield* touchActivity(boxId);
    let released = false;
    const releaseAndTouch = Effect.suspend(() => {
      if (released) return Effect.void;
      released = true;
      release();
      return shouldTouch && endCountsAsActivity(req) ? touchActivity(boxId) : Effect.void;
    });

    const handle = yield* spawnRemoteEffectHandle(
      ready.target,
      spawnReq,
      makeSpawnRetryOptions({
        boxId,
        observedGeneration,
        touchActivity: shouldTouch,
        operation: "spawnEffectHandle",
        // AI-854: a background read whose box just stopped must not start it again.
        allowTransientWake: shouldTouch,
      }),
    ).pipe(
      Effect.tapError(() => releaseAndTouch),
      Effect.onInterrupt(() => releaseAndTouch),
    );

    yield* Scope.addFinalizer(scope, releaseAndTouch);
    yield* Effect.forkScoped(handle.exitCode.pipe(Effect.ensuring(releaseAndTouch), Effect.ignore));
    return handle;
  });

  const spawnPtyProcess: T4SessionBoxManager["Service"]["spawnPtyProcess"] = Effect.fn(
    "T4SessionBoxManager.spawnPtyProcess",
  )(function* (ready, input) {
    const boxId = ready.box.boxId;
    const observedGeneration = verifiedBootstrapByBox.get(boxId)?.generation ?? 0;
    // Hold an active ref only across the spawn handshake so stopping races cannot slip in before tracking.
    const releaseSpawnRef = acquireActiveRefSync(boxId);
    return yield* Effect.gen(function* () {
      const spawnTouchMs = yield* Clock.currentTimeMillis;
      lastPtyActivityTouchMs.set(boxId, spawnTouchMs);
      yield* touchActivity(boxId);

      const rawPty = yield* spawnRemotePtyProcess(
        ready.target,
        input,
        makeSpawnRetryOptions({
          boxId,
          observedGeneration,
          touchActivity: true,
          operation: "spawnPtyProcess",
        }),
      );

      let exited = false;
      let resolveExited!: () => void;
      const exitedPromise = new Promise<void>((resolve) => {
        resolveExited = resolve;
      });

      const wrappedPty: PtyAdapter.PtyProcess = {
        pid: rawPty.pid,
        write(data) {
          if (!exited) touchPtyActivityThrottled(boxId);
          rawPty.write(data);
        },
        resize(cols, rows) {
          rawPty.resize(cols, rows);
        },
        kill(signal) {
          rawPty.kill(signal);
        },
        onData(callback) {
          return rawPty.onData((data) => {
            touchPtyActivityThrottled(boxId);
            callback(data);
          });
        },
        onExit(callback) {
          return rawPty.onExit(callback);
        },
      };

      const tracked: TrackedRemotePty = {
        pty: wrappedPty,
        exited: exitedPromise,
        isExited: () => exited,
      };
      let boxPtys = activePtysByBox.get(boxId);
      if (boxPtys === undefined) {
        boxPtys = new Set();
        activePtysByBox.set(boxId, boxPtys);
      }
      boxPtys.add(tracked);

      rawPty.onExit(() => {
        if (exited) return;
        exited = true;
        const current = activePtysByBox.get(boxId);
        current?.delete(tracked);
        if (current !== undefined && current.size === 0) {
          activePtysByBox.delete(boxId);
        }
        resolveExited();
      });

      return wrappedPty;
    }).pipe(Effect.ensuring(Effect.sync(releaseSpawnRef)));
  });

  return T4SessionBoxManager.of({
    getConfig,
    isProjectOptedIn: (project) => isProjectOptedIn(getConfig(), project),
    getBoxById,
    getBoxForThread,
    getBoxForPath,
    listBoxes,
    listPreviewPorts,
    provisionBoxForThread,
    migrateLocalThread,
    attachThreadToWorktree,
    detachThread,
    ensureBoxReady,
    targetForRunningBox,
    touchActivity,
    markWorkingBoxes,
    setSessionMetadata,
    setThreadActivityChecker,
    setIdleAgentCloser,
    setConversationReader,
    setSetupCommandReader,
    updateCachedGitStatus,
    getCachedGitStatus,
    withActiveRef,
    runCommand,
    spawnNodeChildProcess,
    spawnEffectHandle,
    spawnPtyProcess,
    fsStat,
    fsList,
    fsRead,
    fsWrite,
    fsRm,
    antigravityProbe,
    syncCodexAuthFromBox,
    broadcastSecretsToRunningBoxes,
    pollCredentialChangesAndBroadcast,
    syncDefaultsToRunningBoxes,
    syncPreviewPorts,
    checkTroubledBoxes,
    syncSharedHomeFromBox,
    takeBoxFiles,
    openBoxFilesPort,
    leasePreviewPorts,
    releasePreviewPorts,
    recordBoxEvent,
    enqueueBoxEvent,
    drainBoxEvents,
    handleDevboxJob,
    openDevboxJobFetch,
    stopBox,
    hibernateBox,
    terminateBox,
    endEmptyBoxes,
    reopenBox,
    reap,
    sweepSpotReclaimResumes,
    sweepSessionBoxInfraFailures,
    remoteSecretsDir,
    stageInboundAttachments,
    stageReferencedArtifacts,
    stageSecretFilesForThread,
    removeExpiredSecretFiles,
    stageTempToolFile,
    copyLinkedArtifacts,
    collectAndPersistRemoteMedia,
  });
});

export const layer = Layer.effect(T4SessionBoxManager, make());
export const layerWithOptions = (options: T4SessionBoxManagerOptions) =>
  Layer.effect(T4SessionBoxManager, make(options));
