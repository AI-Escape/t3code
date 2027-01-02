// oxlint-disable effecttsgo/node-builtin-import -- local git bundle/tar snapshot exporter for migrating mserv worktrees onto EC2 Session Boxes.
/**
 * t4 fork (AI-769): Local worktree snapshot exporter matching `t4-session-agent`'s `hydrateSnapshot`.
 * Strictly isolates one worktree from mserv's shared `.git` (no sibling branches, no shared stashes).
 * Its file calls wait for the disk, so it runs in a thread of its own (AI-962): T3 calls
 * `exportLocalWorktreeSnapshot` in `LocalSnapshotExportThread.ts`.
 */
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as DateTime from "effect/DateTime";
import * as Schema from "effect/Schema";

import type * as LaunchProcess from "../launchProcess.ts";

/** Smaller than a box's own limit: this export copies the files before it packs them. */
export const DEFAULT_LOCAL_SNAPSHOT_MAX_BYTES = 524_288_000;
const MAX_BOOTSTRAP_BODY_BYTES = 512 * 1024 * 1024;
const BOOTSTRAP_ENVELOPE_RESERVE_BYTES = 112 * 1024 * 1024;
const MAX_SNAPSHOT_ENCODED_B64_BYTES = MAX_BOOTSTRAP_BODY_BYTES - BOOTSTRAP_ENVELOPE_RESERVE_BYTES;
const MAX_CHECKPOINT_BUNDLE_BYTES = 64 * 1024 * 1024;
const CHECKPOINT_BUNDLE_TIMEOUT_MS = 20_000;

export type LocalSnapshotProvider = "claude" | "codex" | "antigravity" | null;

const LocalSnapshotOffenderSchema = Schema.Struct({
  path: Schema.String,
  sizeBytes: Schema.Number,
});

export interface LocalSnapshotOffender {
  readonly path: string;
  readonly sizeBytes: number;
}

export interface LocalSnapshotExportInput {
  readonly worktreePath: string;
  readonly destPath: string;
  readonly threadId: string;
  readonly attachedThreadIds?: ReadonlyArray<string>;
  /** AI-823: ref prefixes of the checkpoints these threads made, without a trailing slash. */
  readonly checkpointRefPrefixes?: ReadonlyArray<string>;
  readonly homeDir: string;
  readonly provider: LocalSnapshotProvider;
  readonly nativeSessionId?: string | null;
  readonly nativeSessionIds?: ReadonlyArray<string>;
  readonly claudeProjectSlug?: string | null;
  readonly antigravityProfileDir?: string | null;
  readonly maxBytes?: number;
  readonly maxEncodedBytes?: number;
  readonly preferGzip?: boolean;
}

export interface LocalSnapshotExportResult {
  readonly snapshotPath: string;
  readonly sha256: string;
  readonly sizeBytes: number;
  readonly totalUncompressedBytes: number;
  readonly createdAt: string;
  readonly branch: string;
  readonly head: string;
  readonly hasGitRepo: boolean;
  readonly hasBundle: boolean;
  /** Why the session's checkpoints stay behind; null when they came along or there are none. */
  readonly checkpointsLeftBehind: string | null;
  readonly untrackedCount: number;
  readonly skippedPlaudCount: number;
  readonly providerFileCount: number;
}

export class T4LocalSnapshotTooLargeError extends Schema.TaggedError<T4LocalSnapshotTooLargeError>()(
  "T4LocalSnapshotTooLargeError",
  {
    totalBytes: Schema.Number,
    maxBytes: Schema.Number,
    archiveBytes: Schema.optional(Schema.Number),
    encodedBytes: Schema.optional(Schema.Number),
    maxEncodedBytes: Schema.optional(Schema.Number),
    offenders: Schema.Array(LocalSnapshotOffenderSchema),
  },
) {
  readonly code = "snapshot_too_large" as const;

  override get message(): string {
    const top = this.offenders
      .slice(0, 5)
      .map((o) => `${o.path} (${Math.max(1, Math.round(o.sizeBytes / (1024 * 1024)))}MB)`)
      .join(", ");
    const limitDesc =
      this.encodedBytes !== undefined && this.maxEncodedBytes !== undefined
        ? `encoded ${this.encodedBytes} > ${this.maxEncodedBytes}`
        : `${this.totalBytes} > ${this.maxBytes}`;
    return `snapshot_too_large: ${limitDesc}${top ? ` (${top})` : ""}`;
  }
}

export class T4LocalSnapshotError extends Schema.TaggedError<T4LocalSnapshotError>()(
  "T4LocalSnapshotError",
  {
    code: Schema.Literals(["invalid_input", "unarchivable_special_file", "export_failed"]),
    detail: Schema.String,
    path: Schema.optional(Schema.String),
    cause: Schema.optional(Schema.Defect()),
  },
) {
  override get message(): string {
    return this.detail;
  }
}

export const isT4LocalSnapshotTooLargeError = Schema.is(T4LocalSnapshotTooLargeError);
export const isT4LocalSnapshotError = Schema.is(T4LocalSnapshotError);

/** Everything an export can fail with, as plain data and back. */
export const LocalSnapshotFailure = Schema.Union([
  T4LocalSnapshotTooLargeError,
  T4LocalSnapshotError,
  Schema.Defect(),
]);

/** What an export leaves behind when its thread dies. Nothing exists there before it starts. */
export interface LocalSnapshotWorkPaths {
  readonly stageDir: string;
  readonly tmpArchivePath: string;
}

export const localSnapshotWorkPaths = (destPath: string): LocalSnapshotWorkPaths => {
  const nonce = NodeCrypto.randomBytes(6).toString("hex");
  return {
    stageDir: NodePath.join(NodeOS.tmpdir(), `t4-local-snap-stage-${nonce}`),
    tmpArchivePath: NodePath.join(
      NodePath.dirname(destPath),
      `.${NodePath.basename(destPath)}.${process.pid}.${nonce}.tmp`,
    ),
  };
};

/** What an export leaves to T3's main thread. */
export interface LocalSnapshotHost {
  /** A process may not start from the export's own thread (`launchProcess.ts`). */
  readonly execFile: typeof LaunchProcess.execFile;
  /** Resolves when this export may pin refs in a shared `.git`, with the way to end its turn. */
  readonly takeGitTurn: (commonGitDir: string) => Promise<() => void>;
}

interface SizedItem {
  readonly path: string;
  readonly sizeBytes: number;
}

type UntrackedNode =
  | {
      readonly kind: "file";
      readonly rel: string;
      readonly abs: string;
      readonly sizeBytes: number;
    }
  | {
      readonly kind: "symlink";
      readonly rel: string;
      readonly target: string;
      readonly sizeBytes: number;
    }
  | { readonly kind: "dir"; readonly rel: string; readonly sizeBytes: 0 };

interface ProviderFileEntry {
  readonly base: "home" | "antigravity";
  readonly relPath: string;
  readonly absPath: string;
  readonly stageRel: string;
  readonly sizeBytes: number;
  readonly skipIfMissing?: boolean;
}

interface SnapshotManifest {
  readonly version: 1;
  readonly threadId: string;
  readonly worktreePath: string;
  readonly branch: string;
  readonly head: string;
  readonly hasGitRepo: boolean;
  readonly hasBundle: boolean;
  readonly hasStash: false;
  readonly provider: LocalSnapshotProvider;
  readonly nativeSessionId: string | null;
  readonly antigravityProfileDir: string | null;
  readonly createdAt: string;
  readonly totalUncompressedBytes: number;
}

interface ConflictManifest {
  readonly unmergedPaths: ReadonlyArray<string>;
  readonly indexInfoB64: string;
  readonly deletedPaths: ReadonlyArray<string>;
  readonly stateFiles: ReadonlyArray<string>;
  readonly stateDirs: ReadonlyArray<string>;
}

interface RemoteEntry {
  readonly name: string;
  readonly fetchUrl: string;
  readonly pushUrl?: string;
}

interface SnapshotBaseRepoMeta {
  readonly baseRepoPath: string | null;
  readonly thinBundle: boolean;
  readonly excludeRef: string | null;
  readonly excludeOid: string | null;
}

interface LocalRefRecord {
  readonly ref: string;
  readonly oid: string;
}

interface GitStageArtifacts {
  readonly isGit: boolean;
  readonly hasBundle: boolean;
  readonly head: string;
  readonly branch: string;
  readonly items: ReadonlyArray<SizedItem>;
}

// Parity with session-agent/fs-ops.ts and secrets-store.ts.
const SECRET_NAME_RE =
  /(^|\.)env($|\.)|\.(pem|key|p12|pfx|jks|keystore|gpg|asc|ovpn|kdbx)$|^id_(rsa|dsa|ecdsa|ed25519)|token|secret|credential|passw(or)?d|private[._-]?key/i;
const SENSITIVE_DIR_SEGMENTS = new Set([
  ".ssh",
  ".aws",
  ".gnupg",
  "t4-secrets",
  "secrets",
  "credentials",
]);
const EXPLICIT_SECRET_BASENAMES = new Set(["auth.json", "antigravity-oauth-token"]);

const GIT_STATE_FILES = [
  "MERGE_HEAD",
  "MERGE_MSG",
  "MERGE_MODE",
  "MERGE_AUTOSTASH",
  "CHERRY_PICK_HEAD",
  "REVERT_HEAD",
  "REBASE_HEAD",
  "ORIG_HEAD",
  "AUTO_MERGE",
  "SQUASH_MSG",
] as const;
const GIT_STATE_DIRS = ["rebase-merge", "rebase-apply"] as const;
const GIT_HEAD_STATE_FILES = new Set([
  "MERGE_HEAD",
  "MERGE_AUTOSTASH",
  "CHERRY_PICK_HEAD",
  "REVERT_HEAD",
  "REBASE_HEAD",
  "ORIG_HEAD",
]);
const GIT_REBASE_OID_FILES = [
  "stopped-sha",
  "autostash",
  "orig-head",
  "onto",
  "original-commit",
] as const;

const GIT_SUBPROCESS_TIMEOUT_MS = 120_000;
const TAR_SUBPROCESS_TIMEOUT_MS = 180_000;
const REVIEW_CACHE_SCAN_MAX_BYTES = 256 * 1024;
const UI_PROOF_WORKTREE_BUCKETS = [
  "gate",
  "gate-branch",
  "last-round",
  "latest",
  "failures",
  "preflight",
] as const;
const UI_PROOF_THREAD_BUCKETS = ["threads", "asked"] as const;
const REVIEW_CODE_AI_KINDS = ["code", "ai"] as const;
const REVIEW_CODE_AI_BUCKETS = ["gate", "latest", "failures", "base"] as const;
const REVIEW_THREAD_KINDS = ["plan", "prod", "comms"] as const;
const REVIEW_THREAD_SCOPE_BUCKETS = ["gate", "latest", "failures"] as const;

let cachedZstdAvailable: boolean | null = null;
let host: LocalSnapshotHost;

export const setLocalSnapshotHost = (next: LocalSnapshotHost): void => {
  host = next;
};

/**
 * Serializes temporary ref pinning + bundle creation per shared `.git` directory so concurrent
 * detached-HEAD exports on the same repo never contend on `refs/t4-snap-head`, whose name the box
 * looks for.
 */
async function withCommonGitLock<T>(commonGitDir: string, fn: () => Promise<T>): Promise<T> {
  const endTurn = await host.takeGitTurn(commonGitDir);
  try {
    return await fn();
  } finally {
    endTurn();
  }
}

function isPlaudRelPath(rawPath: string): boolean {
  const norm = rawPath.replaceAll("\\", "/").replace(/^\/+/, "").toLowerCase();
  const parts = norm.split("/").filter(Boolean);
  for (let i = 0; i < parts.length; i += 1) {
    if (parts[i] === "private" && parts[i + 1] === "plaud") return true;
  }
  return false;
}

function isSecretShapedRelPath(relPath: string): boolean {
  const segments = relPath.replaceAll("\\", "/").split("/").filter(Boolean);
  const base = segments.at(-1) ?? "";
  const baseLower = base.toLowerCase();
  if (
    !base ||
    base.startsWith(".") ||
    EXPLICIT_SECRET_BASENAMES.has(baseLower) ||
    SECRET_NAME_RE.test(base)
  ) {
    return true;
  }
  for (let i = 0; i < segments.length - 1; i += 1) {
    const seg = (segments[i] ?? "").toLowerCase();
    if (SENSITIVE_DIR_SEGMENTS.has(seg)) return true;
    if (seg === "plaud" && i > 0 && (segments[i - 1] ?? "").toLowerCase() === "private") {
      return true;
    }
  }
  return false;
}

function isSafeSingleSegment(raw: string): boolean {
  return (
    raw.length > 0 &&
    raw !== "." &&
    raw !== ".." &&
    !raw.includes("/") &&
    !raw.includes("\\") &&
    !raw.includes("\0")
  );
}

function sha256Hex(content: string): string {
  return NodeCrypto.createHash("sha256").update(content).digest("hex");
}

function sanitizeUiProofId(raw: string): string {
  return raw.replace(/[^A-Za-z0-9_.-]+/g, "_").slice(0, 120);
}

function isUiProofAuthRelPath(relPath: string): boolean {
  const norm = relPath.replaceAll("\\", "/").replace(/^\/+/, "").toLowerCase();
  return norm === ".cache/t4-ui-proof/auth" || norm.startsWith(".cache/t4-ui-proof/auth/");
}

function isRealDirSync(dirPath: string): boolean {
  try {
    return NodeFS.lstatSync(dirPath).isDirectory();
  } catch {
    return false;
  }
}

function isEnoentError(err: unknown): boolean {
  return (
    typeof err === "object" &&
    err !== null &&
    "code" in err &&
    (err as { readonly code?: unknown }).code === "ENOENT"
  );
}

function tryReadSmallJson(absPath: string): unknown {
  try {
    const st = NodeFS.lstatSync(absPath);
    if (st.isSymbolicLink() || !st.isFile() || st.size > REVIEW_CACHE_SCAN_MAX_BYTES) {
      return null;
    }
    return JSON.parse(NodeFS.readFileSync(absPath, "utf8")) as unknown;
  } catch {
    return null;
  }
}

function stringMentionsWorktree(value: string, worktreePaths: ReadonlyArray<string>): boolean {
  for (const wt of worktreePaths) {
    if (!wt) continue;
    if (value === wt || value.startsWith(`${wt}/`)) return true;
    let idx = value.indexOf(wt);
    while (idx !== -1) {
      const before = idx > 0 ? value[idx - 1] : undefined;
      const after = value[idx + wt.length];
      const beforeOk = before === undefined || /[\s"'`:,(]/.test(before);
      const afterOk = after === undefined || /[/\s"'`:,)@]/.test(after);
      if (beforeOk && afterOk) return true;
      idx = value.indexOf(wt, idx + 1);
    }
  }
  return false;
}

function stringMentionsThreadInLabel(label: string, threadIds: ReadonlyArray<string>): boolean {
  for (const tid of threadIds) {
    if (!tid) continue;
    if (label === tid) return true;
    // plan-proof truncates long thread IDs to 28 chars in `<tid[:28]>:plan-round-<n>`.
    if (tid.length > 28 && label.startsWith(`${tid.slice(0, 28)}:`)) return true;
    let idx = label.indexOf(tid);
    while (idx !== -1) {
      const before = idx > 0 ? label[idx - 1] : undefined;
      const after = label[idx + tid.length];
      const beforeOk = before === undefined || /[:/@\s[\](),"']/.test(before);
      const afterOk = after === undefined || /[:/@\s[\](),"']/.test(after);
      if (beforeOk && afterOk) return true;
      idx = label.indexOf(tid, idx + 1);
    }
  }
  return false;
}

function jsonMentionsWorktree(
  value: unknown,
  worktreePaths: ReadonlyArray<string>,
  depth = 0,
): boolean {
  if (depth > 4 || value === null || value === undefined) return false;
  if (typeof value === "string") {
    return stringMentionsWorktree(value, worktreePaths);
  }
  if (Array.isArray(value)) {
    return value.some((item) => jsonMentionsWorktree(item, worktreePaths, depth + 1));
  }
  if (typeof value === "object") {
    for (const v of Object.values(value as Record<string, unknown>)) {
      if (jsonMentionsWorktree(v, worktreePaths, depth + 1)) return true;
    }
  }
  return false;
}

function recordMatchesReviewThreadOrWorktree(
  record: Record<string, unknown>,
  threadIds: ReadonlyArray<string>,
  worktreePaths: ReadonlyArray<string>,
): boolean {
  for (const key of ["threadId", "thread"] as const) {
    const val = record[key];
    if (typeof val === "string" && threadIds.includes(val.trim())) return true;
  }
  if (typeof record.scopeLabel === "string") {
    if (stringMentionsThreadInLabel(record.scopeLabel, threadIds)) return true;
  }
  for (const key of ["cwd", "repo", "proofDir"] as const) {
    const val = record[key];
    if (typeof val === "string" && stringMentionsWorktree(val, worktreePaths)) return true;
  }
  return false;
}

function jsonMatchesReviewThreadOrWorktree(
  parsed: unknown,
  threadIds: ReadonlyArray<string>,
  worktreePaths: ReadonlyArray<string>,
): boolean {
  if (Array.isArray(parsed)) {
    return parsed.some(
      (item) =>
        typeof item === "object" &&
        item !== null &&
        !Array.isArray(item) &&
        recordMatchesReviewThreadOrWorktree(
          item as Record<string, unknown>,
          threadIds,
          worktreePaths,
        ),
    );
  }
  if (typeof parsed === "object" && parsed !== null) {
    return recordMatchesReviewThreadOrWorktree(
      parsed as Record<string, unknown>,
      threadIds,
      worktreePaths,
    );
  }
  return false;
}

function collectReviewCacheFiles(input: {
  readonly homeDir: string;
  readonly threadIds: ReadonlyArray<string>;
  readonly worktreePaths: ReadonlyArray<string>;
  readonly branch: string;
  readonly seenRelPaths: Set<string>;
}): ReadonlyArray<ProviderFileEntry> {
  const results: Array<ProviderFileEntry> = [];
  const cacheRoot = NodePath.join(input.homeDir, ".cache");
  if (!isRealDirSync(cacheRoot)) return results;

  const tryPushCacheFile = (absPath: string, relUnderCacheSpec: string): boolean => {
    const innerSegments = relUnderCacheSpec.replaceAll("\\", "/").split("/").filter(Boolean);
    if (innerSegments.length === 0) return false;
    if (innerSegments.some((seg) => seg.startsWith(".") || seg === ".." || seg.includes("\0"))) {
      return false;
    }
    if (!relUnderCacheSpec.endsWith(".json")) return false;
    const relPath = NodePath.relative(input.homeDir, absPath).split(NodePath.sep).join("/");
    if (!relPath || relPath.startsWith("..") || NodePath.isAbsolute(relPath)) return false;
    if (isUiProofAuthRelPath(relPath) || isPlaudRelPath(relPath)) return false;
    if (EXPLICIT_SECRET_BASENAMES.has(NodePath.basename(relPath).toLowerCase())) return false;
    let st: NodeFS.Stats;
    try {
      st = NodeFS.lstatSync(absPath);
    } catch {
      return false;
    }
    if (st.isSymbolicLink() || !st.isFile()) return false;
    const key = `home:${relPath}`;
    if (input.seenRelPaths.has(key)) return true;
    input.seenRelPaths.add(key);
    results.push({
      base: "home",
      relPath,
      absPath,
      stageRel: `home/${relPath}`,
      sizeBytes: st.size,
      skipIfMissing: true,
    });
    return true;
  };

  // 1. Worktree- and thread-scoped `.cache/t4-ui-proof` JSON files (strictly excluding `auth/**`).
  const uiProofRoot = NodePath.join(cacheRoot, "t4-ui-proof");
  if (isRealDirSync(uiProofRoot)) {
    const worktreeHashes = [...new Set(input.worktreePaths.map((wt) => sha256Hex(wt)))];
    for (const bucket of UI_PROOF_WORKTREE_BUCKETS) {
      const bucketDir = NodePath.join(uiProofRoot, bucket);
      if (!isRealDirSync(bucketDir)) continue;
      for (const wtHash of worktreeHashes) {
        const wtDir = NodePath.join(bucketDir, wtHash);
        if (!isRealDirSync(wtDir)) continue;
        let entries: Array<NodeFS.Dirent>;
        try {
          entries = NodeFS.readdirSync(wtDir, { withFileTypes: true });
        } catch {
          continue;
        }
        for (const entry of entries.toSorted((a, b) => a.name.localeCompare(b.name))) {
          if (
            entry.isSymbolicLink() ||
            entry.name.startsWith(".") ||
            !entry.name.endsWith(".json")
          ) {
            continue;
          }
          tryPushCacheFile(NodePath.join(wtDir, entry.name), `${bucket}/${wtHash}/${entry.name}`);
        }
      }
    }
    for (const tid of input.threadIds) {
      const sanitizedTid = sanitizeUiProofId(tid);
      if (!sanitizedTid || sanitizedTid.startsWith(".") || !isSafeSingleSegment(sanitizedTid)) {
        continue;
      }
      const fileName = `${sanitizedTid}.json`;
      for (const bucket of UI_PROOF_THREAD_BUCKETS) {
        const bucketDir = NodePath.join(uiProofRoot, bucket);
        if (!isRealDirSync(bucketDir)) continue;
        tryPushCacheFile(NodePath.join(bucketDir, fileName), `${bucket}/${fileName}`);
      }
    }
  }

  // 2. Worktree- and thread-scoped `.cache/t4-review` JSON files.
  const reviewRoot = NodePath.join(cacheRoot, "t4-review");
  if (isRealDirSync(reviewRoot)) {
    const listSafeBucketDirs = (kindDir: string): ReadonlyArray<string> => {
      let entries: Array<NodeFS.Dirent>;
      try {
        entries = NodeFS.readdirSync(kindDir, { withFileTypes: true });
      } catch {
        return [];
      }
      const dirs: Array<string> = [];
      for (const entry of entries.toSorted((a, b) => a.name.localeCompare(b.name))) {
        if (entry.isSymbolicLink() || entry.name.startsWith(".")) continue;
        if (SENSITIVE_DIR_SEGMENTS.has(entry.name.toLowerCase())) continue;
        if (!isRealDirSync(NodePath.join(kindDir, entry.name))) continue;
        dirs.push(entry.name);
      }
      return dirs;
    };

    const listSafeJsonFiles = (bucketDir: string): ReadonlyArray<string> => {
      let entries: Array<NodeFS.Dirent>;
      try {
        entries = NodeFS.readdirSync(bucketDir, { withFileTypes: true });
      } catch {
        return [];
      }
      return entries
        .filter(
          (entry) =>
            !entry.isSymbolicLink() && !entry.name.startsWith(".") && entry.name.endsWith(".json"),
        )
        .map((entry) => entry.name)
        .toSorted((a, b) => a.localeCompare(b));
    };

    const recordMatchedScopeId = (
      matchedScopeIds: Set<string>,
      fileName: string,
      parsed: unknown,
    ): void => {
      const stem = fileName.slice(0, -".json".length);
      if (stem && !stem.startsWith(".") && isSafeSingleSegment(stem)) {
        matchedScopeIds.add(stem);
      }
      if (
        typeof parsed === "object" &&
        parsed !== null &&
        !Array.isArray(parsed) &&
        typeof (parsed as Record<string, unknown>).scopeId === "string"
      ) {
        const sid = ((parsed as Record<string, unknown>).scopeId as string).trim();
        if (sid && !sid.startsWith(".") && isSafeSingleSegment(sid)) {
          matchedScopeIds.add(sid);
        }
      }
    };

    for (const kind of REVIEW_CODE_AI_KINDS) {
      const kindDir = NodePath.join(reviewRoot, kind);
      if (!isRealDirSync(kindDir)) continue;
      const matchedScopeIds = new Set<string>();
      if (input.branch) {
        for (const wt of input.worktreePaths) {
          matchedScopeIds.add(sha256Hex(`${kind}:${wt}:${input.branch}`).slice(0, 16));
        }
      }
      for (const bucket of listSafeBucketDirs(kindDir)) {
        const bucketDir = NodePath.join(kindDir, bucket);
        for (const fileName of listSafeJsonFiles(bucketDir)) {
          const fileAbs = NodePath.join(bucketDir, fileName);
          const parsed = tryReadSmallJson(fileAbs);
          if (parsed !== null && jsonMentionsWorktree(parsed, input.worktreePaths)) {
            tryPushCacheFile(fileAbs, `${kind}/${bucket}/${fileName}`);
            recordMatchedScopeId(matchedScopeIds, fileName, parsed);
          }
        }
      }
      for (const scopeId of matchedScopeIds) {
        for (const bucket of REVIEW_CODE_AI_BUCKETS) {
          const bucketDir = NodePath.join(kindDir, bucket);
          if (!isRealDirSync(bucketDir)) continue;
          tryPushCacheFile(
            NodePath.join(bucketDir, `${scopeId}.json`),
            `${kind}/${bucket}/${scopeId}.json`,
          );
        }
      }
    }

    const anchors = [...new Set([...input.threadIds, ...input.worktreePaths].filter(Boolean))];
    for (const kind of REVIEW_THREAD_KINDS) {
      const kindDir = NodePath.join(reviewRoot, kind);
      if (!isRealDirSync(kindDir)) continue;
      const matchedScopeIds = new Set<string>();

      if (kind === "plan") {
        const lastRoundDir = NodePath.join(kindDir, "last-round");
        for (const anchor of anchors) {
          const anchorHash = sha256Hex(anchor).slice(0, 16);
          if (isRealDirSync(lastRoundDir)) {
            const absPath = NodePath.join(lastRoundDir, `${anchorHash}.json`);
            if (tryPushCacheFile(absPath, `plan/last-round/${anchorHash}.json`)) {
              const parsed = tryReadSmallJson(absPath);
              if (
                typeof parsed === "object" &&
                parsed !== null &&
                !Array.isArray(parsed) &&
                typeof (parsed as Record<string, unknown>).roundKey === "string"
              ) {
                const roundKey = ((parsed as Record<string, unknown>).roundKey as string).trim();
                if (roundKey) {
                  matchedScopeIds.add(sha256Hex(`plan:${anchor}:${roundKey}`).slice(0, 16));
                }
              }
            }
          }
          matchedScopeIds.add(sha256Hex(`plan:${anchor}:initial`).slice(0, 16));
        }
      } else if (kind === "prod") {
        const lastApprovalDir = NodePath.join(kindDir, "last-approval");
        for (const anchor of anchors) {
          const anchorHash = sha256Hex(anchor).slice(0, 16);
          if (isRealDirSync(lastApprovalDir)) {
            const absPath = NodePath.join(lastApprovalDir, `${anchorHash}.json`);
            if (tryPushCacheFile(absPath, `prod/last-approval/${anchorHash}.json`)) {
              const parsed = tryReadSmallJson(absPath);
              if (
                typeof parsed === "object" &&
                parsed !== null &&
                !Array.isArray(parsed) &&
                typeof (parsed as Record<string, unknown>).approvalId === "string"
              ) {
                const approvalId = (
                  (parsed as Record<string, unknown>).approvalId as string
                ).trim();
                if (approvalId) {
                  matchedScopeIds.add(sha256Hex(`prod:${anchor}:${approvalId}`).slice(0, 16));
                }
              }
            }
          }
          matchedScopeIds.add(sha256Hex(`prod:${anchor}:current`).slice(0, 16));
        }
      }

      for (const bucket of listSafeBucketDirs(kindDir)) {
        const bucketDir = NodePath.join(kindDir, bucket);
        for (const fileName of listSafeJsonFiles(bucketDir)) {
          const fileAbs = NodePath.join(bucketDir, fileName);
          const parsed = tryReadSmallJson(fileAbs);
          if (
            parsed !== null &&
            jsonMatchesReviewThreadOrWorktree(parsed, input.threadIds, input.worktreePaths)
          ) {
            tryPushCacheFile(fileAbs, `${kind}/${bucket}/${fileName}`);
            if (bucket !== "last-round" && bucket !== "last-approval") {
              recordMatchedScopeId(matchedScopeIds, fileName, parsed);
            }
          }
        }
      }

      for (const scopeId of matchedScopeIds) {
        for (const bucket of REVIEW_THREAD_SCOPE_BUCKETS) {
          const bucketDir = NodePath.join(kindDir, bucket);
          if (!isRealDirSync(bucketDir)) continue;
          tryPushCacheFile(
            NodePath.join(bucketDir, `${scopeId}.json`),
            `${kind}/${bucket}/${scopeId}.json`,
          );
        }
      }
    }
  }

  return results;
}

async function execFileBuffer(
  command: string,
  args: ReadonlyArray<string>,
  options: { readonly timeoutMs?: number; readonly env?: NodeJS.ProcessEnv } = {},
): Promise<Buffer> {
  const failed = (detail: string, cause: unknown) =>
    new Error(`${command} ${args.slice(0, 4).join(" ")} failed${detail}`, { cause });
  const { code, signal, stdout, stderr } = await host
    .execFile(command, args, {
      timeoutMs: options.timeoutMs ?? GIT_SUBPROCESS_TIMEOUT_MS,
      maxBytes: 128 * 1024 * 1024,
      env: options.env,
    })
    .catch((cause: unknown) => {
      throw failed("", cause);
    });
  if (code === 0) return stdout;
  const stderrText = stderr.toString("utf8").trim();
  throw failed(
    stderrText ? `: ${stderrText.slice(0, 400)}` : "",
    new Error(`Ended with ${code === null ? signal : `exit code ${code}`}`),
  );
}

async function hasZstd(): Promise<boolean> {
  if (cachedZstdAvailable !== null) return cachedZstdAvailable;
  try {
    await execFileBuffer("zstd", ["--version"], { timeoutMs: 5_000 });
    cachedZstdAvailable = true;
  } catch {
    cachedZstdAvailable = false;
  }
  return cachedZstdAvailable;
}

function buildGitEnv(): NodeJS.ProcessEnv {
  return {
    ...process.env,
    GIT_TERMINAL_PROMPT: "0",
    GIT_AUTHOR_NAME: process.env.GIT_AUTHOR_NAME || "t4-session-box-migrate",
    GIT_AUTHOR_EMAIL: process.env.GIT_AUTHOR_EMAIL || "t4-session-box-migrate@local",
    GIT_COMMITTER_NAME: process.env.GIT_COMMITTER_NAME || "t4-session-box-migrate",
    GIT_COMMITTER_EMAIL: process.env.GIT_COMMITTER_EMAIL || "t4-session-box-migrate@local",
  };
}

async function runGitBuffer(cwd: string, args: ReadonlyArray<string>): Promise<Buffer> {
  return execFileBuffer("git", ["-C", cwd, ...args], {
    timeoutMs: GIT_SUBPROCESS_TIMEOUT_MS,
    env: buildGitEnv(),
  });
}

async function runGitText(cwd: string, args: ReadonlyArray<string>): Promise<string> {
  return (await runGitBuffer(cwd, args)).toString("utf8");
}

async function tryGitText(cwd: string, args: ReadonlyArray<string>): Promise<string | null> {
  try {
    return await runGitText(cwd, args);
  } catch {
    return null;
  }
}

function sha256File(filePath: string): Promise<string> {
  return new Promise((resolve, reject) => {
    const hash = NodeCrypto.createHash("sha256");
    const stream = NodeFS.createReadStream(filePath);
    stream.on("data", (chunk) => hash.update(chunk));
    stream.on("end", () => resolve(hash.digest("hex")));
    stream.on("error", reject);
  });
}

function isSpecialStats(st: NodeFS.Stats): boolean {
  return !st.isFile() && !st.isDirectory() && !st.isSymbolicLink();
}

function failSpecialNode(rel: string): never {
  throw new T4LocalSnapshotError({
    code: "unarchivable_special_file",
    detail: `unarchivable special file: ${rel}`,
    path: rel,
  });
}

function walkFilesRecursive(
  baseDir: string,
  relPrefix = "",
  out: Array<{ readonly abs: string; readonly rel: string; readonly size: number }> = [],
): ReadonlyArray<{ readonly abs: string; readonly rel: string; readonly size: number }> {
  let entries: Array<NodeFS.Dirent>;
  try {
    entries = NodeFS.readdirSync(baseDir, { withFileTypes: true });
  } catch {
    return out;
  }
  for (const entry of entries.toSorted((a, b) => a.name.localeCompare(b.name))) {
    if (entry.isSymbolicLink()) continue;
    const rel = relPrefix ? `${relPrefix}/${entry.name}` : entry.name;
    const abs = NodePath.join(baseDir, entry.name);
    if (entry.isDirectory()) {
      walkFilesRecursive(abs, rel, out);
    } else if (entry.isFile()) {
      try {
        out.push({ abs, rel, size: NodeFS.statSync(abs).size });
      } catch {
        // Skip disappearing file.
      }
    }
  }
  return out;
}

function copyFilePreservingMode(src: string, dest: string): void {
  NodeFS.mkdirSync(NodePath.dirname(dest), { recursive: true, mode: 0o755 });
  try {
    if (NodeFS.lstatSync(dest).isSymbolicLink()) NodeFS.unlinkSync(dest);
  } catch {
    // Destination does not exist yet.
  }
  NodeFS.copyFileSync(src, dest);
  try {
    NodeFS.chmodSync(dest, NodeFS.statSync(src).mode & 0o777);
  } catch {
    // Ignore chmod failures on filesystems without POSIX modes.
  }
}

function copyNodeToDest(node: UntrackedNode, destRoot: string): void {
  const dest = NodePath.join(destRoot, node.rel);
  if (node.kind === "dir") {
    NodeFS.mkdirSync(dest, { recursive: true, mode: 0o755 });
  } else if (node.kind === "symlink") {
    NodeFS.mkdirSync(NodePath.dirname(dest), { recursive: true, mode: 0o755 });
    NodeFS.rmSync(dest, { recursive: true, force: true });
    NodeFS.symlinkSync(node.target, dest);
  } else {
    copyFilePreservingMode(node.abs, dest);
  }
}

function walkTreePreserveAll(
  dir: string,
  relPrefix: string,
  out: Array<UntrackedNode>,
  counters?: { skippedPlaudCount: number },
): void {
  let entries: Array<NodeFS.Dirent>;
  try {
    entries = NodeFS.readdirSync(dir, { withFileTypes: true });
  } catch {
    return;
  }
  if (relPrefix) out.push({ kind: "dir", rel: relPrefix, sizeBytes: 0 });
  for (const entry of entries.toSorted((a, b) => a.name.localeCompare(b.name))) {
    const rel = relPrefix ? `${relPrefix}/${entry.name}` : entry.name;
    if (isPlaudRelPath(rel)) {
      if (counters !== undefined) counters.skippedPlaudCount += 1;
      continue;
    }
    const abs = NodePath.join(dir, entry.name);
    if (entry.isSymbolicLink()) {
      const target = NodeFS.readlinkSync(abs);
      out.push({ kind: "symlink", rel, target, sizeBytes: Buffer.byteLength(target) });
    } else if (entry.isDirectory()) {
      walkTreePreserveAll(abs, rel, out, counters);
    } else if (entry.isFile()) {
      try {
        out.push({ kind: "file", rel, abs, sizeBytes: NodeFS.lstatSync(abs).size });
      } catch {
        // Skip disappearing file.
      }
    } else {
      failSpecialNode(rel);
    }
  }
}

async function checkTrackedDirsForSpecialNodes(worktreeReal: string): Promise<void> {
  const dirs = new Set<string>([""]);
  const lsFilesBuf = await runGitBuffer(worktreeReal, ["ls-files", "-z"]);
  for (const rel of lsFilesBuf.toString("utf8").split("\0")) {
    if (!rel) continue;
    let d = NodePath.posix.dirname(rel);
    while (d && d !== "." && !dirs.has(d)) {
      dirs.add(d);
      d = NodePath.posix.dirname(d);
    }
  }
  for (const relDir of dirs) {
    const absDir = relDir ? NodePath.join(worktreeReal, relDir) : worktreeReal;
    let entries: Array<NodeFS.Dirent>;
    try {
      entries = NodeFS.readdirSync(absDir, { withFileTypes: true });
    } catch {
      continue;
    }
    for (const entry of entries) {
      if (
        entry.name === ".git" ||
        entry.isFile() ||
        entry.isDirectory() ||
        entry.isSymbolicLink()
      ) {
        continue;
      }
      const rel = relDir ? `${relDir}/${entry.name}` : entry.name;
      if ((await tryGitText(worktreeReal, ["check-ignore", "-q", "--", rel])) === null) {
        failSpecialNode(rel);
      }
    }
  }
}

/**
 * AI-940: the only ignored files a saved copy takes, each by its full name, because ignored files
 * also hold keys. The box's agent keeps the same list in t4's `remote/session-agent/snapshot-git.ts`:
 * change both together.
 */
const KEPT_IGNORED_FILES = [
  // Which development database copy belongs to the worktree (usa-rs).
  "backend/.dev-neon-branch.json",
];

async function listUntrackedNodes(
  worktreeReal: string,
  isGit: boolean,
): Promise<{ readonly nodes: ReadonlyArray<UntrackedNode>; readonly skippedPlaudCount: number }> {
  const out: Array<UntrackedNode> = [];
  const counters = { skippedPlaudCount: 0 };
  if (!isGit) {
    walkTreePreserveAll(worktreeReal, "", out, counters);
    return { nodes: out, skippedPlaudCount: counters.skippedPlaudCount };
  }
  await checkTrackedDirsForSpecialNodes(worktreeReal);
  const raw = await runGitBuffer(worktreeReal, [
    "ls-files",
    "--others",
    "--exclude-standard",
    "-z",
  ]);
  for (const rawPart of raw.toString("utf8").split("\0")) {
    const rel = rawPart.replace(/\/+$/, "");
    if (!rel) continue;
    if (isPlaudRelPath(rel)) {
      counters.skippedPlaudCount += 1;
      continue;
    }
    const abs = NodePath.join(worktreeReal, rel);
    let st: NodeFS.Stats;
    try {
      st = NodeFS.lstatSync(abs);
    } catch {
      continue;
    }
    if (st.isFile()) {
      out.push({ kind: "file", rel, abs, sizeBytes: st.size });
    } else if (st.isSymbolicLink()) {
      const target = NodeFS.readlinkSync(abs);
      out.push({ kind: "symlink", rel, target, sizeBytes: Buffer.byteLength(target) });
    } else if (st.isDirectory()) {
      walkTreePreserveAll(abs, rel, out, counters);
    } else {
      failSpecialNode(rel);
    }
  }
  // Git's own list, because it does not look behind a folder that is a symlink.
  const ignored = await runGitBuffer(worktreeReal, [
    "ls-files",
    "--others",
    "--ignored",
    "--exclude-standard",
    "-z",
    "--",
    ...KEPT_IGNORED_FILES,
  ]);
  for (const rel of ignored.toString("utf8").split("\0")) {
    if (!KEPT_IGNORED_FILES.includes(rel)) continue;
    const abs = NodePath.join(worktreeReal, rel);
    const st = NodeFS.lstatSync(abs, { throwIfNoEntry: false });
    if (st?.isFile()) out.push({ kind: "file", rel, abs, sizeBytes: st.size });
  }
  return { nodes: out, skippedPlaudCount: counters.skippedPlaudCount };
}

async function collectRemotes(worktreeReal: string): Promise<ReadonlyArray<RemoteEntry>> {
  const names = ((await tryGitText(worktreeReal, ["remote"])) ?? "")
    .split(/\r?\n/)
    .map((s) => s.trim())
    .filter(Boolean);
  const remotes: Array<RemoteEntry> = [];
  for (const name of names) {
    const fetchUrl = (await tryGitText(worktreeReal, ["remote", "get-url", name]))?.trim() ?? "";
    if (!fetchUrl) continue;
    const pushUrl =
      (await tryGitText(worktreeReal, ["remote", "get-url", "--push", name]))?.trim() ?? "";
    remotes.push({ name, fetchUrl, ...(pushUrl && pushUrl !== fetchUrl ? { pushUrl } : {}) });
  }
  return remotes;
}

async function resolveCommonGitDir(worktreeReal: string): Promise<string | null> {
  const common = (
    await tryGitText(worktreeReal, ["rev-parse", "--path-format=absolute", "--git-common-dir"])
  )?.trim();
  return common || null;
}

function resolveBaseRepoPathFromCommon(
  commonGitDir: string | null,
  gitDirAbs: string,
): string | null {
  if (!commonGitDir || !gitDirAbs) return null;
  if (NodePath.resolve(commonGitDir) === NodePath.resolve(gitDirAbs)) return null;
  return NodePath.basename(commonGitDir) === ".git" ? NodePath.dirname(commonGitDir) : null;
}

async function resolveMainlineExcludeRef(
  worktreeReal: string,
): Promise<{ readonly ref: string; readonly oid: string } | null> {
  if (!(await tryGitText(worktreeReal, ["remote", "get-url", "origin"]))?.trim()) return null;
  if (
    (await tryGitText(worktreeReal, ["rev-parse", "--is-shallow-repository"]))?.trim() === "true"
  ) {
    return null;
  }
  const candidates: Array<string> = [];
  const sym = (
    await tryGitText(worktreeReal, ["symbolic-ref", "-q", "refs/remotes/origin/HEAD"])
  )?.trim();
  if (sym) candidates.push(sym);
  candidates.push("refs/remotes/origin/main", "refs/remotes/origin/master");
  for (const ref of candidates) {
    const oid = (
      await tryGitText(worktreeReal, ["rev-parse", "--verify", `${ref}^{commit}`])
    )?.trim();
    if (oid) return { ref, oid };
  }
  return null;
}

async function stageGitStateEntries(
  worktreeReal: string,
  gitDirAbs: string,
  gitStageDir: string,
  items: Array<SizedItem>,
): Promise<{
  readonly stateFiles: ReadonlyArray<string>;
  readonly stateDirs: ReadonlyArray<string>;
  readonly extraCommitOids: ReadonlyArray<string>;
  readonly rebaseHeadBranch: LocalRefRecord | null;
}> {
  const stateFiles: Array<string> = [];
  const stateDirs: Array<string> = [];
  const extraCommitOids: Array<string> = [];
  let rebaseHeadBranch: LocalRefRecord | null = null;
  if (!gitDirAbs) return { stateFiles, stateDirs, extraCommitOids, rebaseHeadBranch };

  const addCommitOid = async (raw: string): Promise<void> => {
    const trimmed = raw.trim();
    if (!trimmed) return;
    const resolved = (
      await tryGitText(worktreeReal, ["rev-parse", "--verify", `${trimmed}^{commit}`])
    )?.trim();
    if (resolved) extraCommitOids.push(resolved);
  };

  for (const name of GIT_STATE_FILES) {
    const src = NodePath.join(gitDirAbs, name);
    if (!NodeFS.existsSync(src)) continue;
    copyFilePreservingMode(src, NodePath.join(gitStageDir, "state", name));
    items.push({ path: `git/state/${name}`, sizeBytes: NodeFS.statSync(src).size });
    stateFiles.push(name);
    if (GIT_HEAD_STATE_FILES.has(name)) {
      for (const ln of NodeFS.readFileSync(src, "utf8").split(/\r?\n/)) {
        await addCommitOid(ln);
      }
    }
  }

  for (const dirName of GIT_STATE_DIRS) {
    const srcDir = NodePath.join(gitDirAbs, dirName);
    if (!NodeFS.existsSync(srcDir) || !NodeFS.lstatSync(srcDir).isDirectory()) continue;
    const nodes: Array<UntrackedNode> = [];
    walkTreePreserveAll(srcDir, dirName, nodes);
    for (const node of nodes) {
      copyNodeToDest(node, NodePath.join(gitStageDir, "state"));
      if (node.sizeBytes > 0) {
        items.push({ path: `git/state/${node.rel}`, sizeBytes: node.sizeBytes });
      }
    }
    stateDirs.push(dirName);
    for (const oidFile of GIT_REBASE_OID_FILES) {
      const oidPath = NodePath.join(srcDir, oidFile);
      if (NodeFS.existsSync(oidPath)) {
        for (const ln of NodeFS.readFileSync(oidPath, "utf8").split(/\r?\n/)) {
          await addCommitOid(ln);
        }
      }
    }
    const headNamePath = NodePath.join(srcDir, "head-name");
    if (rebaseHeadBranch === null && NodeFS.existsSync(headNamePath)) {
      const headRef = NodeFS.readFileSync(headNamePath, "utf8").trim();
      if (headRef.startsWith("refs/heads/")) {
        const oid = (
          await tryGitText(worktreeReal, ["rev-parse", "--verify", `${headRef}^{commit}`])
        )?.trim();
        if (oid) {
          rebaseHeadBranch = { ref: headRef, oid };
        }
      }
    }
  }

  return { stateFiles, stateDirs, extraCommitOids, rebaseHeadBranch };
}

async function stageConflictAndState(
  worktreeReal: string,
  gitDirAbs: string,
  gitStageDir: string,
  items: Array<SizedItem>,
): Promise<{
  readonly unmergedPaths: ReadonlyArray<string>;
  readonly extraCommitOids: ReadonlyArray<string>;
  readonly rebaseHeadBranch: LocalRefRecord | null;
}> {
  const unmergedPaths = (
    await runGitBuffer(worktreeReal, ["diff", "--name-only", "--diff-filter=U", "-z"])
  )
    .toString("utf8")
    .split("\0")
    .filter(Boolean);
  const { stateFiles, stateDirs, extraCommitOids, rebaseHeadBranch } = await stageGitStateEntries(
    worktreeReal,
    gitDirAbs,
    gitStageDir,
    items,
  );
  const deletedPaths: Array<string> = [];
  for (const rel of unmergedPaths) {
    const abs = NodePath.join(worktreeReal, rel);
    let st: NodeFS.Stats;
    try {
      st = NodeFS.lstatSync(abs);
    } catch {
      deletedPaths.push(rel);
      continue;
    }
    if (isSpecialStats(st)) failSpecialNode(rel);
    const dest = NodePath.join(gitStageDir, "conflicted", rel);
    if (st.isSymbolicLink()) {
      const target = NodeFS.readlinkSync(abs);
      NodeFS.mkdirSync(NodePath.dirname(dest), { recursive: true, mode: 0o755 });
      NodeFS.symlinkSync(target, dest);
      items.push({ path: `git/conflicted/${rel}`, sizeBytes: Buffer.byteLength(target) });
    } else if (st.isFile()) {
      copyFilePreservingMode(abs, dest);
      items.push({ path: `git/conflicted/${rel}`, sizeBytes: st.size });
    }
  }

  if (unmergedPaths.length > 0 || stateFiles.length > 0 || stateDirs.length > 0) {
    const indexInfoBuf =
      unmergedPaths.length > 0
        ? await runGitBuffer(worktreeReal, ["ls-files", "-u", "-z"])
        : Buffer.alloc(0);
    const conflict: ConflictManifest = {
      unmergedPaths,
      indexInfoB64: indexInfoBuf.toString("base64"),
      deletedPaths,
      stateFiles,
      stateDirs,
    };
    const json = JSON.stringify(conflict, null, 2);
    NodeFS.writeFileSync(NodePath.join(gitStageDir, "conflict.json"), json);
    items.push({ path: "git/conflict.json", sizeBytes: Buffer.byteLength(json) });
  }

  return { unmergedPaths, extraCommitOids, rebaseHeadBranch };
}

/** Bundles only this worktree's own branch/HEAD + extra OIDs, excluding origin mainline. */
async function stageIsolatedGitArtifacts(
  worktreeReal: string,
  gitStageDir: string,
): Promise<GitStageArtifacts> {
  if ((await tryGitText(worktreeReal, ["rev-parse", "--is-inside-work-tree"]))?.trim() !== "true") {
    return { isGit: false, hasBundle: false, head: "", branch: "", items: [] };
  }
  NodeFS.mkdirSync(gitStageDir, { recursive: true, mode: 0o755 });
  const items: Array<SizedItem> = [];
  const writeStage = (name: string, data: Buffer | string): void => {
    NodeFS.writeFileSync(NodePath.join(gitStageDir, name), data);
    items.push({
      path: `git/${name}`,
      sizeBytes: Buffer.isBuffer(data) ? data.length : Buffer.byteLength(data),
    });
  };

  const head = (await tryGitText(worktreeReal, ["rev-parse", "--verify", "HEAD"]))?.trim() ?? "";
  const branch =
    (await tryGitText(worktreeReal, ["rev-parse", "--abbrev-ref", "HEAD"]))?.trim() ?? "";
  const gitDirAbs =
    (await tryGitText(worktreeReal, ["rev-parse", "--absolute-git-dir"]))?.trim() ?? "";
  const commonGitDir = await resolveCommonGitDir(worktreeReal);
  const remotes = await collectRemotes(worktreeReal);
  const { unmergedPaths, extraCommitOids, rebaseHeadBranch } = await stageConflictAndState(
    worktreeReal,
    gitDirAbs,
    gitStageDir,
    items,
  );

  // Never include shared mserv stashes or local .env scans in isolated migration snapshots.
  writeStage("head.txt", head ? `${head}\n` : "");
  writeStage("branch.txt", branch ? `${branch}\n` : "");
  writeStage("stashes.txt", "");
  writeStage("stashes.json", "[]");
  writeStage("remotes.json", JSON.stringify(remotes, null, 2));
  writeStage("envFiles.json", "[]");

  const diffExclude =
    unmergedPaths.length > 0 ? ["--", ".", ...unmergedPaths.map((p) => `:(exclude)${p}`)] : [];
  writeStage(
    "staged.patch",
    await runGitBuffer(worktreeReal, [
      "-c",
      "diff.noprefix=false",
      "diff",
      "--binary",
      "--cached",
      ...diffExclude,
    ]),
  );
  writeStage(
    "unstaged.patch",
    await runGitBuffer(worktreeReal, [
      "-c",
      "diff.noprefix=false",
      "diff",
      "--binary",
      ...diffExclude,
    ]),
  );
  writeStage(
    "head-diff.patch",
    head
      ? await runGitBuffer(worktreeReal, [
          "-c",
          "diff.noprefix=false",
          "diff",
          "--binary",
          "HEAD",
          ...diffExclude,
        ])
      : Buffer.alloc(0),
  );

  const baseRepoPath = resolveBaseRepoPathFromCommon(commonGitDir, gitDirAbs);
  const exclude = head ? await resolveMainlineExcludeRef(worktreeReal) : null;
  const baseMeta: SnapshotBaseRepoMeta = {
    baseRepoPath,
    thinBundle: exclude !== null,
    excludeRef: exclude?.ref ?? null,
    excludeOid: exclude?.oid ?? null,
  };
  writeStage("base-repo.json", JSON.stringify(baseMeta, null, 2));

  const isNamedBranch = Boolean(head && branch && branch !== "HEAD");
  const localRefs: ReadonlyArray<LocalRefRecord> = isNamedBranch
    ? [{ ref: `refs/heads/${branch}`, oid: head }]
    : rebaseHeadBranch !== null
      ? [rebaseHeadBranch]
      : [];
  writeStage("local-refs.json", JSON.stringify(localRefs, null, 2));

  let hasBundle = false;
  if (head) {
    const bundlePath = NodePath.join(gitStageDir, "repo.bundle");
    const uniqueExtraOids = [...new Set(extraCommitOids)].filter((oid) => oid !== head);
    const lockKey = NodePath.resolve(commonGitDir ?? gitDirAbs ?? worktreeReal);
    const runBundleStep = async (): Promise<boolean> => {
      const pinnedRefs: Array<{ readonly ref: string; readonly oid: string }> = [];
      const includeRefs: Array<string> = [];
      const pinRef = async (ref: string, oid: string): Promise<void> => {
        await runGitBuffer(worktreeReal, ["update-ref", ref, oid]);
        pinnedRefs.push({ ref, oid });
        includeRefs.push(ref);
      };
      try {
        if (isNamedBranch) {
          includeRefs.push(`refs/heads/${branch}`);
        } else {
          await pinRef("refs/t4-snap-head", head);
          if (rebaseHeadBranch !== null) {
            includeRefs.push(rebaseHeadBranch.ref);
          }
        }
        const extraNonce = NodeCrypto.randomBytes(6).toString("hex");
        for (const [idx, oid] of uniqueExtraOids.entries()) {
          await pinRef(`refs/t4-snap-extra/${extraNonce}-${idx}`, oid);
        }
        if (includeRefs.length === 0) return false;
        if (exclude !== null) {
          const revCountRaw = (
            await tryGitText(worktreeReal, [
              "rev-list",
              "--objects",
              "--count",
              ...includeRefs,
              "--not",
              exclude.ref,
            ])
          )?.trim();
          const revCount = revCountRaw ? Number.parseInt(revCountRaw, 10) : Number.NaN;
          if (revCount === 0) {
            return false;
          }
          await runGitBuffer(worktreeReal, [
            "bundle",
            "create",
            bundlePath,
            ...includeRefs,
            "--not",
            exclude.ref,
          ]);
          return true;
        }
        await runGitBuffer(worktreeReal, ["bundle", "create", bundlePath, ...includeRefs]);
        return true;
      } finally {
        for (const { ref, oid } of pinnedRefs) {
          await tryGitText(worktreeReal, ["update-ref", "-d", ref, oid]);
        }
      }
    };

    const needsTempRefLock = !isNamedBranch || uniqueExtraOids.length > 0;
    hasBundle = needsTempRefLock
      ? await withCommonGitLock(lockKey, runBundleStep)
      : await runBundleStep();
    if (hasBundle) {
      items.push({ path: "git/repo.bundle", sizeBytes: NodeFS.statSync(bundlePath).size });
    }
  }

  return { isGit: true, hasBundle, head, branch, items };
}

/**
 * AI-823: the shared clone holds every session's checkpoints, and the box only gets this one's.
 * In a file of their own, so an agent that does not know it ignores it, and best effort: they are
 * measured first because an oversized snapshot is refused whole.
 */
async function stageCheckpointBundle(input: {
  readonly worktreeReal: string;
  readonly gitStageDir: string;
  readonly refPrefixes: ReadonlyArray<string>;
  readonly maxBytes: number;
}): Promise<{ readonly sizeBytes: number; readonly leftBehind: string | null }> {
  if (input.refPrefixes.length === 0) return { sizeBytes: 0, leftBehind: null };
  const bundlePath = NodePath.join(input.gitStageDir, "checkpoints.bundle");
  const deadline = performance.now() + CHECKPOINT_BUNDLE_TIMEOUT_MS;
  const git = (args: ReadonlyArray<string>) =>
    execFileBuffer("git", ["-C", input.worktreeReal, ...args], {
      // Zero would mean no limit.
      timeoutMs: Math.max(1, Math.ceil(deadline - performance.now())),
      env: buildGitEnv(),
    });
  const discard = (leftBehind: string) => {
    for (const file of [bundlePath, `${bundlePath}.lock`]) NodeFS.rmSync(file, { force: true });
    return { sizeBytes: 0, leftBehind };
  };
  try {
    const refs = (await git(["for-each-ref", "--format=%(refname)", ...input.refPrefixes]))
      .toString("utf8")
      .split("\n")
      .filter(Boolean);
    if (refs.length === 0) return { sizeBytes: 0, leftBehind: null };
    const exclude = await resolveMainlineExcludeRef(input.worktreeReal);
    await git([
      "bundle",
      "create",
      "--quiet",
      bundlePath,
      ...refs,
      ...(exclude === null ? [] : ["--not", exclude.ref]),
    ]);
    const sizeBytes = NodeFS.statSync(bundlePath).size;
    return sizeBytes > input.maxBytes
      ? discard(`their bundle of ${sizeBytes} bytes is over ${input.maxBytes}`)
      : { sizeBytes, leftBehind: null };
  } catch (err) {
    return discard(err instanceof Error ? err.message : String(err));
  }
}

function collectProviderFiles(input: {
  readonly homeDir: string;
  readonly worktreePath: string;
  readonly provider: LocalSnapshotProvider;
  readonly nativeSessionId: string | null;
  readonly nativeSessionIds: ReadonlyArray<string>;
  readonly claudeProjectSlug: string | null;
  readonly antigravityProfileDir: string | null;
}): ReadonlyArray<ProviderFileEntry> {
  const results: Array<ProviderFileEntry> = [];
  const seenRelPaths = new Set<string>();
  const allSessionIds = [
    ...new Set(
      [input.nativeSessionId, ...input.nativeSessionIds]
        .map((id) => id?.trim() ?? "")
        .filter((id) => id.length > 0),
    ),
  ];

  const pushHomeFile = (absPath: string, sizeBytes: number): void => {
    const relPath = NodePath.relative(input.homeDir, absPath).split(NodePath.sep).join("/");
    if (!relPath || relPath.startsWith("..") || NodePath.isAbsolute(relPath)) return;
    if (isPlaudRelPath(relPath) || isSecretShapedRelPath(relPath)) return;
    const key = `home:${relPath}`;
    if (seenRelPaths.has(key)) return;
    seenRelPaths.add(key);
    results.push({
      base: "home",
      relPath,
      absPath,
      stageRel: `home/${relPath}`,
      sizeBytes,
    });
  };

  if (input.provider === "claude") {
    const slug =
      input.claudeProjectSlug?.trim() || input.worktreePath.replace(/[^A-Za-z0-9]/g, "-");
    if (!isSafeSingleSegment(slug)) return results;
    const projectDir = NodePath.join(input.homeDir, ".claude", "projects", slug);
    let entries: Array<NodeFS.Dirent>;
    try {
      entries = NodeFS.readdirSync(projectDir, { withFileTypes: true });
    } catch {
      return results;
    }
    for (const entry of entries.toSorted((a, b) => a.name.localeCompare(b.name))) {
      if (entry.isSymbolicLink()) continue;
      const entryAbs = NodePath.join(projectDir, entry.name);
      if (entry.isDirectory()) {
        // `memory/` is synced separately by sharedHome; capture all session subdirs (subagents, etc.).
        if (entry.name === "memory") continue;
        for (const item of walkFilesRecursive(entryAbs)) {
          pushHomeFile(item.abs, item.size);
        }
      } else if (entry.isFile() && entry.name.endsWith(".jsonl")) {
        try {
          pushHomeFile(entryAbs, NodeFS.statSync(entryAbs).size);
        } catch {
          // Skip disappearing file.
        }
      }
    }
    return results;
  }

  if (input.provider === "codex") {
    if (allSessionIds.length === 0) return results;
    for (const sub of ["sessions", "archived_sessions"] as const) {
      const root = NodePath.join(input.homeDir, ".codex", sub);
      for (const item of walkFilesRecursive(root)) {
        const base = NodePath.basename(item.abs);
        if (!base.endsWith(".jsonl") || base.toLowerCase() === "auth.json") continue;
        if (!allSessionIds.some((id) => base.includes(id))) continue;
        pushHomeFile(item.abs, item.size);
      }
    }
    return results;
  }

  if (
    input.provider === "antigravity" &&
    input.antigravityProfileDir &&
    allSessionIds.length > 0 &&
    NodeFS.existsSync(input.antigravityProfileDir)
  ) {
    const profileDir = input.antigravityProfileDir;
    const acpRoot = NodePath.join(profileDir, "antigravity-acp");
    const safeIds = allSessionIds.filter(isSafeSingleSegment);
    if (safeIds.length === 0) return results;
    // The newest part of a conversation can still be in its write log.
    const conversationFiles = new Set(safeIds.flatMap((id) => [`${id}.db`, `${id}.db-wal`]));

    const pushProfileFile = (absPath: string, sizeBytes: number): void => {
      const relPath = NodePath.relative(profileDir, absPath).split(NodePath.sep).join("/");
      if (!relPath || relPath.startsWith("..") || NodePath.isAbsolute(relPath)) return;
      if (isPlaudRelPath(relPath) || isSecretShapedRelPath(relPath)) return;
      const key = `antigravity:${relPath}`;
      if (seenRelPaths.has(key)) return;
      seenRelPaths.add(key);
      results.push({
        base: "antigravity",
        relPath,
        absPath,
        stageRel: `antigravity/${relPath}`,
        sizeBytes,
        // SQLite removes the write log when the conversation is closed.
        skipIfMissing: relPath.endsWith(".db-wal"),
      });
    };

    for (const id of safeIds) {
      const brainDir = NodePath.join(acpRoot, "brain", id);
      for (const item of walkFilesRecursive(brainDir)) {
        pushProfileFile(item.abs, item.size);
      }
    }
    for (const item of walkFilesRecursive(NodePath.join(acpRoot, "conversations"))) {
      if (conversationFiles.has(NodePath.basename(item.abs))) {
        pushProfileFile(item.abs, item.size);
      }
    }
  }

  return results;
}

export async function packLocalWorktree(
  input: LocalSnapshotExportInput,
  { stageDir, tmpArchivePath }: LocalSnapshotWorkPaths,
): Promise<LocalSnapshotExportResult> {
  const maxBytes = input.maxBytes ?? DEFAULT_LOCAL_SNAPSHOT_MAX_BYTES;
  const maxEncodedBytes = input.maxEncodedBytes ?? MAX_SNAPSHOT_ENCODED_B64_BYTES;
  if (!Number.isSafeInteger(maxBytes) || maxBytes <= 0) {
    throw new T4LocalSnapshotError({
      code: "invalid_input",
      detail: "maxBytes must be a positive safe integer",
    });
  }
  if (!Number.isSafeInteger(maxEncodedBytes) || maxEncodedBytes <= 0) {
    throw new T4LocalSnapshotError({
      code: "invalid_input",
      detail: "maxEncodedBytes must be a positive safe integer",
    });
  }
  const normalizedWorktree = NodePath.resolve(input.worktreePath);
  let worktreeReal: string;
  try {
    const st = NodeFS.statSync(normalizedWorktree);
    if (!st.isDirectory()) {
      throw new T4LocalSnapshotError({
        code: "invalid_input",
        detail: `worktreePath is not a directory: ${normalizedWorktree}`,
      });
    }
    worktreeReal = NodeFS.realpathSync(normalizedWorktree);
  } catch (err) {
    if (isT4LocalSnapshotError(err)) throw err;
    throw new T4LocalSnapshotError({
      code: "invalid_input",
      detail: `worktreePath does not exist or is unreadable: ${normalizedWorktree}`,
      cause: err,
    });
  }

  NodeFS.mkdirSync(NodePath.dirname(input.destPath), { recursive: true });
  NodeFS.mkdirSync(stageDir, { mode: 0o700 });
  let renamed = false;

  try {
    const gitState = await stageIsolatedGitArtifacts(worktreeReal, NodePath.join(stageDir, "git"));
    const { nodes: untracked, skippedPlaudCount } = await listUntrackedNodes(
      worktreeReal,
      gitState.isGit,
    );
    const seenProviderRelPaths = new Set<string>();
    const rawProviderFiles = collectProviderFiles({
      homeDir: input.homeDir,
      worktreePath: normalizedWorktree,
      provider: input.provider,
      nativeSessionId: input.nativeSessionId ?? null,
      nativeSessionIds: input.nativeSessionIds ?? [],
      claudeProjectSlug: input.claudeProjectSlug ?? null,
      antigravityProfileDir: input.antigravityProfileDir ?? null,
    });
    for (const pf of rawProviderFiles) {
      seenProviderRelPaths.add(`${pf.base}:${pf.relPath}`);
    }
    const threadIds = [
      ...new Set(
        [input.threadId, ...(input.attachedThreadIds ?? [])]
          .map((id) => id.trim())
          .filter((id) => id.length > 0),
      ),
    ];
    const worktreePaths = [...new Set([normalizedWorktree, worktreeReal].filter(Boolean))];
    const reviewCacheFiles = collectReviewCacheFiles({
      homeDir: input.homeDir,
      threadIds,
      worktreePaths,
      branch: gitState.branch,
      seenRelPaths: seenProviderRelPaths,
    });
    const providerFiles: ReadonlyArray<ProviderFileEntry> = [
      ...rawProviderFiles,
      ...reviewCacheFiles,
    ];

    const allSized: ReadonlyArray<SizedItem> = [
      ...gitState.items,
      ...untracked
        .filter((u) => u.sizeBytes > 0)
        .map((u) => ({ path: u.rel, sizeBytes: u.sizeBytes })),
      ...providerFiles.map((p) => ({ path: `provider/${p.stageRel}`, sizeBytes: p.sizeBytes })),
    ];

    let totalBytes = 0;
    for (const item of allSized) totalBytes += item.sizeBytes;
    const topOffenders = (): ReadonlyArray<LocalSnapshotOffender> =>
      allSized
        .toSorted((a, b) => b.sizeBytes - a.sizeBytes || a.path.localeCompare(b.path))
        .slice(0, 20);

    if (totalBytes > maxBytes) {
      throw new T4LocalSnapshotTooLargeError({
        totalBytes,
        maxBytes,
        offenders: topOffenders(),
      });
    }

    const checkpoints = await stageCheckpointBundle({
      worktreeReal,
      gitStageDir: NodePath.join(stageDir, "git"),
      refPrefixes: gitState.isGit ? (input.checkpointRefPrefixes ?? []) : [],
      // Base64 takes four bytes for three, and a bundle hardly compresses.
      maxBytes: Math.min(
        MAX_CHECKPOINT_BUNDLE_BYTES,
        maxBytes - totalBytes,
        Math.floor((maxEncodedBytes / 4) * 3) - totalBytes,
      ),
    });
    totalBytes += checkpoints.sizeBytes;

    const untrackedRoot = NodePath.join(stageDir, "untracked");
    for (const node of untracked) copyNodeToDest(node, untrackedRoot);
    const copiedProviderFiles: Array<ProviderFileEntry> = [];
    for (const pf of providerFiles) {
      try {
        copyFilePreservingMode(pf.absPath, NodePath.join(stageDir, "provider", pf.stageRel));
        copiedProviderFiles.push(pf);
      } catch (err) {
        if (pf.skipIfMissing && isEnoentError(err)) continue;
        throw err;
      }
    }
    NodeFS.writeFileSync(
      NodePath.join(stageDir, "provider-manifest.json"),
      JSON.stringify(
        copiedProviderFiles.map((pf) => ({
          base: pf.base,
          relPath: pf.relPath,
          stageRel: pf.stageRel,
        })),
        null,
        2,
      ),
    );

    const createdAt = DateTime.formatIso(DateTime.nowUnsafe());
    const manifest: SnapshotManifest = {
      version: 1,
      threadId: input.threadId,
      worktreePath: normalizedWorktree,
      branch: gitState.branch,
      head: gitState.head,
      hasGitRepo: gitState.isGit,
      hasBundle: gitState.hasBundle,
      hasStash: false,
      provider: input.provider,
      nativeSessionId: input.nativeSessionId ?? null,
      antigravityProfileDir: input.antigravityProfileDir ?? null,
      createdAt,
      totalUncompressedBytes: totalBytes,
    };
    NodeFS.writeFileSync(
      NodePath.join(stageDir, "manifest.json"),
      JSON.stringify(manifest, null, 2),
    );

    const useZstd = !input.preferGzip && (await hasZstd());
    const tarArgs = useZstd
      ? ["--zstd", "-cf", tmpArchivePath, "-C", stageDir, "."]
      : ["-czf", tmpArchivePath, "-C", stageDir, "."];
    await execFileBuffer("tar", tarArgs, { timeoutMs: TAR_SUBPROCESS_TIMEOUT_MS });

    const archiveSize = NodeFS.statSync(tmpArchivePath).size;
    const encodedB64Bytes = Math.ceil(archiveSize / 3) * 4;
    if (encodedB64Bytes > maxEncodedBytes) {
      throw new T4LocalSnapshotTooLargeError({
        totalBytes,
        maxBytes,
        archiveBytes: archiveSize,
        encodedBytes: encodedB64Bytes,
        maxEncodedBytes,
        offenders: topOffenders(),
      });
    }

    try {
      NodeFS.chmodSync(tmpArchivePath, 0o600);
    } catch {
      // Best-effort on filesystems without POSIX chmod.
    }
    const sha256 = await sha256File(tmpArchivePath);
    NodeFS.renameSync(tmpArchivePath, input.destPath);
    renamed = true;

    const readbackSha = await sha256File(input.destPath);
    if (readbackSha !== sha256) {
      try {
        NodeFS.unlinkSync(input.destPath);
      } catch {
        // Best-effort cleanup of corrupt archive.
      }
      throw new T4LocalSnapshotError({
        code: "export_failed",
        detail: `snapshot readback sha256 mismatch (${readbackSha} !== ${sha256})`,
      });
    }

    return {
      snapshotPath: input.destPath,
      sha256,
      sizeBytes: archiveSize,
      totalUncompressedBytes: totalBytes,
      createdAt,
      branch: gitState.branch,
      head: gitState.head,
      hasGitRepo: gitState.isGit,
      hasBundle: gitState.hasBundle,
      checkpointsLeftBehind: checkpoints.leftBehind,
      untrackedCount: untracked.filter((u) => u.kind !== "dir").length,
      skippedPlaudCount,
      providerFileCount: copiedProviderFiles.length,
    };
  } catch (err) {
    if (isT4LocalSnapshotTooLargeError(err) || isT4LocalSnapshotError(err)) {
      throw err;
    }
    throw new T4LocalSnapshotError({
      code: "export_failed",
      detail: err instanceof Error ? err.message : String(err),
      cause: err,
    });
  } finally {
    NodeFS.rmSync(stageDir, { recursive: true, force: true });
    if (!renamed) {
      try {
        NodeFS.unlinkSync(tmpArchivePath);
      } catch {
        // Temp archive never created or already removed.
      }
    }
  }
}
