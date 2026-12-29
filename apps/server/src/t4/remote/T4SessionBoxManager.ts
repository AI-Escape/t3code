// oxlint-disable effecttsgo/node-builtin-import -- atomic file/snapshot/secret/merge I/O and devbox CLI driver.
// oxlint-disable effecttsgo/global-timers -- bounded polling backoff during EC2 /health wake.
/**
 * t4 fork (AI-770, AI-771): Ephemeral per-session EC2 Session Box manager (lifecycle,
 * opt-in policy, credential/shared-home sync, preview port leases, and remote I/O).
 */
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeHttp from "node:http";
import * as NodeHttps from "node:https";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";

import {
  agentAntigravityProbe,
  agentBootstrap,
  agentFsList,
  agentFsRead,
  agentFsRm,
  agentFsStat,
  agentFsWrite,
  agentHealth,
  agentMediaCollect,
  agentSnapshotExport,
  agentSyncSecrets,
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
  type RemoteProcSpawnRequest,
  type RemoteSecretsSyncRequest,
  type SessionBoxTarget,
} from "./RemoteProcessTransport.ts";
import {
  ensureSessionBoxKeyPair,
  isProjectOptedIn,
  loadSessionBoxConfig,
  parseDevPortRange,
  type DevPortRange,
  type SessionBoxConfig,
  type SessionBoxKeyPair,
  type SessionBoxPricingMode,
} from "./sessionBoxConfig.ts";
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
  readonly client: string;
  readonly projectId: string;
  readonly worktreePath: string;
  readonly branch: string | null;
  readonly pricingMode: SessionBoxPricingMode;
  readonly instanceType: string | null;
  readonly relayIp: string | null;
  readonly publicKeyB64: string;
}

export interface AwsInstanceInfo {
  readonly instanceId: string;
  readonly privateIp: string | null;
  readonly az?: string | null;
  readonly instanceType?: string | null;
  readonly directEndpoint?: string | null;
}

export interface SessionBoxAwsDriver {
  readonly launch: (input: AwsLaunchInput) => Promise<AwsInstanceInfo>;
  readonly start: (input: {
    readonly boxId: string;
    readonly instanceId: string;
  }) => Promise<AwsInstanceInfo>;
  readonly stop: (input: { readonly boxId: string; readonly instanceId: string }) => Promise<void>;
  readonly terminate: (input: {
    readonly boxId: string;
    readonly instanceId: string;
  }) => Promise<void>;
  readonly describe: (input: {
    readonly boxId: string;
    readonly instanceId: string;
  }) => Promise<{ readonly state: string; readonly privateIp?: string | null }>;
  readonly gc?: (input: {
    readonly client: string;
    readonly activeBoxIds: ReadonlyArray<string>;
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
}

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

export interface ArtifactSyncInput {
  readonly boxId: string;
  readonly relPath: string;
  readonly sha256: string;
  readonly contentB64: string;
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

export interface SessionBoxProviderMetadata {
  readonly provider?: string | null;
  readonly nativeSessionId?: string | null;
  readonly claudeProjectSlug?: string | null;
  readonly antigravityProfileDir?: string | null;
}

export interface T4SessionBoxManagerOptions {
  readonly config?: () => SessionBoxConfig;
  readonly env?: NodeJS.ProcessEnv;
  readonly awsDriver?: SessionBoxAwsDriver;
  readonly previewProxyDriver?: PreviewProxyDriver;
  readonly homeDir?: string;
  readonly healthPollIntervalMs?: number;
  readonly healthTimeoutMs?: number;
  readonly slotWaitTimeoutMs?: number;
  readonly slotPollIntervalMs?: number;
  readonly isThreadActive?: (threadId: string) => Effect.Effect<boolean>;
}

const BROADCAST_CONCURRENCY = 20;
const MERGEABLE_SHARED_HOME_PATHS: ReadonlySet<string> = new Set([
  ".config/t4/design-preferences.md",
  ".config/t4/access-notes.md",
]);
const SECRET_NAME_RE =
  /(?:^|\/)(?:\.env(?:\..+)?|auth\.json|\.credentials\.json|.*\.pem|.*\.key|id_rsa.*|id_ed25519.*|.*secret.*|.*token.*|.*credential.*)$/i;
const SAFE_ACCOUNT_KEY_RE = /^[A-Za-z0-9][A-Za-z0-9._-]{0,79}$/;
const STALE_RESERVATION_LOCK_MS = 30_000;
const RESERVATION_LOCK_WAIT_MS = 3_000;
const RESERVATION_LOCK_RETRY_MS = 20;
const SPOT_RECLAIM_SNAPSHOT_TIMEOUT_MS = 15_000;
const MAX_BUNDLE_BYTES = 50 * 1024 * 1024;

function sha256Hex(content: Buffer | Uint8Array | string): string {
  return NodeCrypto.createHash("sha256").update(content).digest("hex");
}

function writeFileAtomicallySync(filePath: string, data: Buffer | string, mode = 0o644): void {
  const dir = NodePath.dirname(filePath);
  NodeFS.mkdirSync(dir, { recursive: true });
  const tmp = `${filePath}.${process.pid}.${NodeCrypto.randomBytes(6).toString("hex")}.tmp`;
  NodeFS.writeFileSync(tmp, data, { mode });
  try {
    NodeFS.chmodSync(tmp, mode);
  } catch {
    // Best effort on filesystems without POSIX chmod.
  }
  NodeFS.renameSync(tmp, filePath);
}

function runExecFile(
  command: string,
  args: ReadonlyArray<string>,
  options: { readonly timeoutMs?: number; readonly env?: NodeJS.ProcessEnv } = {},
): Promise<{ readonly stdout: string; readonly stderr: string; readonly code: number }> {
  return new Promise((resolve, reject) => {
    NodeChildProcess.execFile(
      command,
      [...args],
      {
        timeout: options.timeoutMs ?? 120_000,
        maxBuffer: 16 * 1024 * 1024,
        env: options.env ?? process.env,
      },
      (error, stdout, stderr) => {
        if (error) {
          const code =
            typeof (error as { code?: unknown }).code === "number"
              ? (error as { code: number }).code
              : 1;
          if (typeof (error as { code?: unknown }).code === "string") {
            reject(error);
            return;
          }
          resolve({ stdout: String(stdout), stderr: String(stderr), code });
          return;
        }
        resolve({ stdout: String(stdout), stderr: String(stderr), code: 0 });
      },
    );
  });
}

function makeDefaultAwsDriver(getConfig: () => SessionBoxConfig): SessionBoxAwsDriver {
  const invokeDevbox = async (subcommand: string, payload: Record<string, unknown>) => {
    const config = getConfig();
    if (config.mockEndpoint !== null) {
      if (subcommand === "launch" || subcommand === "start") {
        const boxId = String(payload.boxId ?? "mock");
        return {
          instanceId: String(payload.instanceId ?? `i-mock-${boxId}`),
          privateIp: "127.0.0.1",
          az: "mock-az-1",
          instanceType: config.instanceType ?? "r8i.large",
          directEndpoint: config.mockEndpoint,
        };
      }
      if (subcommand === "describe") {
        return { state: "running", privateIp: "127.0.0.1" };
      }
      if (subcommand === "gc") {
        return { cleaned: 0 };
      }
      return {};
    }
    const { stdout, stderr, code } = await runExecFile(config.devboxBin, [
      "session-box-aws",
      subcommand,
      "--json",
      JSON.stringify(payload),
    ]);
    if (code !== 0) {
      throw new Error(
        `devbox session-box-aws ${subcommand} exited ${code}: ${(stderr || stdout).trim().slice(0, 400)}`,
      );
    }
    const trimmed = stdout.trim();
    return trimmed.length > 0 ? (JSON.parse(trimmed) as Record<string, unknown>) : {};
  };

  return {
    launch: async (input) => {
      const res = await invokeDevbox("launch", input as unknown as Record<string, unknown>);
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
      const res = await invokeDevbox("start", input);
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
      await invokeDevbox("stop", input);
    },
    terminate: async (input) => {
      await invokeDevbox("terminate", input);
    },
    describe: async (input) => {
      const res = await invokeDevbox("describe", input);
      return {
        state: String(res.state ?? "unknown"),
        privateIp:
          typeof res.privateIp === "string"
            ? res.privateIp
            : typeof res.private_ip === "string"
              ? res.private_ip
              : null,
      };
    },
    gc: async (input) => {
      const res = await invokeDevbox("gc", input);
      return { cleaned: Number(res.cleaned ?? 0) };
    },
  };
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

const defaultPreviewProxyDriver: PreviewProxyDriver = {
  register: async ({ previewProxyUrl, boxId, privateIp, ports }) => {
    const url = `${previewProxyUrl.replace(/\/$/, "")}/routes/register`;
    const status = await postJsonHttp(url, { boxId, privateIp, ports });
    if (status < 200 || status >= 300) {
      throw new Error(`preview-proxy register failed: HTTP ${status}`);
    }
  },
  unregister: async ({ previewProxyUrl, boxId }) => {
    const url = `${previewProxyUrl.replace(/\/$/, "")}/routes/unregister`;
    const status = await postJsonHttp(url, { boxId });
    if (status < 200 || status >= 300) {
      throw new Error(`preview-proxy unregister failed: HTTP ${status}`);
    }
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

/** Validates a relative path is strictly contained with no `..`, null bytes, or leading slash. */
function normalizeSafeRelPath(relPath: string): string | null {
  if (!relPath || relPath.includes("\0") || relPath.startsWith("/") || relPath.startsWith("\\")) {
    return null;
  }
  const normalized = NodePath.posix.normalize(relPath.replaceAll("\\", "/"));
  if (
    normalized === "." ||
    normalized === ".." ||
    normalized.startsWith("../") ||
    normalized.startsWith("/")
  ) {
    return null;
  }
  return normalized;
}

export function isAllowedSharedHomePath(relPath: string): boolean {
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

export function parseLastRefreshMs(
  authJson: string,
  explicitLastRefresh?: string | null,
): number | null {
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

function hasVerifiedSnapshotOnDisk(box: T4SessionBoxRow): boolean {
  if (!box.snapshotPath || !box.snapshotSha256) return false;
  if (!NodeFS.existsSync(box.snapshotPath)) return false;
  try {
    return sha256Hex(NodeFS.readFileSync(box.snapshotPath)) === box.snapshotSha256;
  } catch {
    return false;
  }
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

async function acquireSingleLockFile(lockPath: string): Promise<boolean> {
  const deadline = performance.now() + RESERVATION_LOCK_WAIT_MS;
  const nowWallMs = () => DateTime.toEpochMillis(DateTime.nowUnsafe());
  while (true) {
    try {
      const fd = NodeFS.openSync(
        lockPath,
        NodeFS.constants.O_CREAT | NodeFS.constants.O_EXCL | NodeFS.constants.O_WRONLY,
        0o644,
      );
      try {
        NodeFS.writeSync(fd, `${process.pid}\n${nowWallMs()}\n`);
      } finally {
        NodeFS.closeSync(fd);
      }
      return true;
    } catch (err) {
      const code = (err as NodeJS.ErrnoException | null)?.code;
      if (code !== "EEXIST") return false;
      try {
        const st = NodeFS.statSync(lockPath);
        if (nowWallMs() - st.mtimeMs >= STALE_RESERVATION_LOCK_MS) {
          try {
            NodeFS.unlinkSync(lockPath);
          } catch {
            // Lost stale-recovery race to another process.
          }
          continue;
        }
      } catch {
        continue;
      }
      if (performance.now() >= deadline) return false;
      await new Promise((r) => setTimeout(r, RESERVATION_LOCK_RETRY_MS));
    }
  }
}

async function acquireReservationLockFiles(
  lockPaths: ReadonlyArray<string>,
): Promise<ReadonlyArray<string>> {
  const acquired: Array<string> = [];
  for (const lockPath of lockPaths) {
    if (await acquireSingleLockFile(lockPath)) {
      acquired.push(lockPath);
    }
  }
  return acquired;
}

function releaseReservationLockFiles(lockPaths: ReadonlyArray<string>): void {
  for (const lockPath of lockPaths) {
    try {
      NodeFS.unlinkSync(lockPath);
    } catch {
      // Ignore already-removed lockfile.
    }
  }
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

function writeLocalPortReservationToFiles(
  files: ReadonlyArray<string>,
  explicitFile: string | null,
  entry: {
    readonly boxId: string;
    readonly threadId: string;
    readonly lo: number;
    readonly hi: number;
    readonly leasedAt: string;
  },
): void {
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
      writeFileAtomicallySync(file, `${JSON.stringify(doc, null, 2)}\n`, 0o644);
    } catch {
      // Ignore unwritable/malformed local reservation files.
    }
  }
}

function removeLocalPortReservationFromFiles(files: ReadonlyArray<string>, boxId: string): void {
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
        writeFileAtomicallySync(file, `${JSON.stringify(doc, null, 2)}\n`, 0o644);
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
    const child = NodeChildProcess.spawn("tar", [...tarArgs], {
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

function isExcludedDefaultsRelPath(rel: string): boolean {
  return (
    rel === ".git" ||
    rel.startsWith(".git/") ||
    rel === ".env" ||
    rel.startsWith(".env.") ||
    rel === "private/plaud" ||
    rel.startsWith("private/plaud/")
  );
}

function computeDefaultsFingerprint(rootDir: string): string | null {
  try {
    if (!NodeFS.existsSync(rootDir) || !NodeFS.statSync(rootDir).isDirectory()) {
      return null;
    }
  } catch {
    return null;
  }
  const hash = NodeCrypto.createHash("sha256");
  const walk = (dir: string, relPrefix: string) => {
    let entries: NodeFS.Dirent[];
    try {
      entries = NodeFS.readdirSync(dir, { withFileTypes: true }).toSorted((a, b) =>
        a.name.localeCompare(b.name),
      );
    } catch {
      return;
    }
    for (const entry of entries) {
      const rel = relPrefix ? `${relPrefix}/${entry.name}` : entry.name;
      if (isExcludedDefaultsRelPath(rel)) continue;
      const full = NodePath.join(dir, entry.name);
      try {
        const st = NodeFS.lstatSync(full);
        if (st.isSymbolicLink()) {
          const target = NodeFS.readlinkSync(full);
          hash.update(`L:${rel}:${target}\0`);
        } else if (st.isDirectory()) {
          hash.update(`D:${rel}\0`);
          walk(full, rel);
        } else if (st.isFile()) {
          hash.update(`F:${rel}:${st.size}:${Math.trunc(st.mtimeMs)}\0`);
        }
      } catch {
        // Ignore unreadable entries.
      }
    }
  };
  walk(rootDir, "");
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

function persistCollectedMediaFile(
  imagesDir: string,
  file: {
    readonly fileName: string;
    readonly contentB64: string;
    readonly sha256: string;
  },
): string | null {
  try {
    const bytes = Buffer.from(file.contentB64, "base64");
    const sha = file.sha256 || sha256Hex(bytes);
    const safeName = NodePath.basename(file.fileName);
    const dest = NodePath.join(imagesDir, `${sha.slice(0, 10)}-${safeName}`);
    if (!NodeFS.existsSync(dest)) {
      writeFileAtomicallySync(dest, bytes, 0o644);
    }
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
    }) => Effect.Effect<ReadySessionBox, T4SessionBoxError>;
    /** Attaches an `existing_worktree` / child thread to an owning Session Box (refcounted). */
    readonly attachThreadToWorktree: (input: {
      readonly threadId: string;
      readonly worktreePath: string;
    }) => Effect.Effect<T4SessionBoxRow | null>;
    readonly detachThread: (threadId: string) => Effect.Effect<void>;
    /** Ensures box is running & bootstrapped (`running` <5ms, `stopped` wake, `hibernated` launch+hydrate). */
    readonly ensureBoxReady: (
      threadOrBoxId: string,
      options?: { readonly onStatus?: (status: string) => Effect.Effect<void> },
    ) => Effect.Effect<ReadySessionBox, T4SessionBoxError>;
    /** Builds transport target for an already-running box without waking it. */
    readonly targetForRunningBox: (box: T4SessionBoxRow) => SessionBoxTarget | null;
    readonly touchActivity: (boxId: string) => Effect.Effect<void>;
    readonly setSessionMetadata: (
      threadId: string,
      meta: SessionBoxProviderMetadata,
    ) => Effect.Effect<void>;
    readonly setThreadActivityChecker: (
      fn: ((threadId: string) => Effect.Effect<boolean>) | null,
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
      },
    ) => Effect.Effect<RemoteCommandRunResult | null, T4SessionBoxError>;
    readonly spawnNodeChildProcess: (
      ready: ReadySessionBox,
      request: RemoteProcSpawnRequest,
      signal?: AbortSignal,
    ) => ReturnType<typeof spawnRemoteNodeChildProcess>;
    readonly spawnEffectHandle: (
      ready: ReadySessionBox,
      request: RemoteProcSpawnRequest,
    ) => ReturnType<typeof spawnRemoteEffectHandle>;
    readonly spawnPtyProcess: (
      ready: ReadySessionBox,
      input: Parameters<typeof spawnRemotePtyProcess>[1],
    ) => ReturnType<typeof spawnRemotePtyProcess>;
    readonly fsStat: (
      box: T4SessionBoxRow,
      absPath: string,
      options?: { readonly wakeIfStopped?: boolean },
    ) => Effect.Effect<RemoteFsStatResponse | null, T4SessionBoxError>;
    readonly fsList: (
      box: T4SessionBoxRow,
      absPath: string,
      options?: { readonly wakeIfStopped?: boolean },
    ) => Effect.Effect<ReadonlyArray<RemoteFsListEntry> | null, T4SessionBoxError>;
    readonly fsRead: (
      box: T4SessionBoxRow,
      input: { readonly path: string; readonly offset?: number; readonly maxBytes?: number },
      options?: { readonly wakeIfStopped?: boolean },
    ) => Effect.Effect<RemoteFsReadResult | null, T4SessionBoxError>;
    readonly fsWrite: (
      box: T4SessionBoxRow,
      input: {
        readonly path: string;
        readonly content: Buffer | Uint8Array | string;
        readonly mode?: number;
      },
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
    readonly syncSharedHomeFromBox: (
      input: SharedHomeSyncInput,
    ) => Effect.Effect<SharedHomeSyncResult, T4SessionBoxError>;
    readonly syncArtifactFromBox: (
      input: ArtifactSyncInput,
    ) => Effect.Effect<
      { readonly ok: true; readonly path: string; readonly size: number },
      T4SessionBoxError
    >;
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
    readonly stopBox: (
      boxId: string,
      options?: { readonly force?: boolean },
    ) => Effect.Effect<{ readonly ok: boolean; readonly reason?: string }, T4SessionBoxError>;
    readonly hibernateBox: (
      boxId: string,
    ) => Effect.Effect<{ readonly ok: boolean; readonly reason?: string }, T4SessionBoxError>;
    readonly terminateBox: (
      boxId: string,
      options?: { readonly retireCommand?: string | null },
    ) => Effect.Effect<{ readonly ok: true }, T4SessionBoxError>;
    readonly reap: (options?: ReapOptions) => Effect.Effect<ReapResult>;
    readonly stageInboundAttachments: (
      threadId: string,
      localPaths: ReadonlyArray<string>,
    ) => Effect.Effect<ReadonlyMap<string, string>>;
    readonly collectAndPersistRemoteMedia: (
      threadId: string,
      text: string,
    ) => Effect.Effect<string>;
  }
>()("t3/t4/remote/T4SessionBoxManager") {}

export const make = Effect.fn("T4SessionBoxManager.make")(function* (
  options: T4SessionBoxManagerOptions = {},
) {
  const store = yield* T4SessionBoxStore.T4SessionBoxStore;
  const managerContext = yield* Effect.context<never>();
  const runFork = Effect.runForkWith(managerContext);
  const env = options.env ?? process.env;
  const homeDir = options.homeDir ?? (env.HOME?.trim() || NodeOS.homedir());
  const getConfig = options.config ?? (() => loadSessionBoxConfig(env));
  const awsDriver = options.awsDriver ?? makeDefaultAwsDriver(getConfig);
  const previewProxyDriver = options.previewProxyDriver ?? defaultPreviewProxyDriver;
  const healthPollIntervalMs = options.healthPollIntervalMs ?? 500;
  const healthTimeoutMs = options.healthTimeoutMs ?? 90_000;
  const slotWaitTimeoutMs = options.slotWaitTimeoutMs ?? 60_000;
  const slotPollIntervalMs = options.slotPollIntervalMs ?? 500;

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
  const withBoxLock = <A, E, R>(boxId: string, effect: Effect.Effect<A, E, R>) => {
    let lock = boxLocks.get(boxId);
    if (lock === undefined) {
      lock = Semaphore.makeUnsafe(1);
      boxLocks.set(boxId, lock);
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

  const previewPortLock = yield* Semaphore.make(1);

  // Refcounts & child-thread attachments so parent boxes never stop while children run.
  const activeRefCounts = new Map<string, number>();
  const attachedThreadToBox = new Map<string, string>();
  const attachedThreadsByBox = new Map<string, Set<string>>();
  const sessionMetadataByThread = new Map<string, SessionBoxProviderMetadata>();
  let defaultThreadActivityChecker: ((threadId: string) => Effect.Effect<boolean>) | null =
    options.isThreadActive ?? null;
  let cachedDefaultsBundle: {
    readonly dir: string;
    readonly fingerprint: string;
    readonly defaultsBundleB64: string;
    readonly defaultsHash: string;
  } | null = null;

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
  let credentialWatcherInitialized = false;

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
    box.state === "running" ? buildTarget(box) : null;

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
    return yield* store.getByThreadId(threadId).pipe(Effect.orElseSucceed(() => null));
  });

  const getBoxForPath: T4SessionBoxManager["Service"]["getBoxForPath"] = (targetPath) =>
    store.findOwningBoxByPath(targetPath).pipe(Effect.orElseSucceed(() => null));

  const listBoxes: T4SessionBoxManager["Service"]["listBoxes"] = (opts) =>
    store.listAll(opts).pipe(Effect.orElseSucceed(() => []));

  const listPreviewPorts: T4SessionBoxManager["Service"]["listPreviewPorts"] = () =>
    store.listPreviewPorts().pipe(Effect.orElseSucceed(() => []));

  const touchActivity: T4SessionBoxManager["Service"]["touchActivity"] = Effect.fn(
    "T4SessionBoxManager.touchActivity",
  )(function* (boxId) {
    const now = yield* nowIso;
    yield* store.updateBox(boxId, { lastActiveAt: now, updatedAt: now }).pipe(Effect.ignore);
  });

  const touchActivityFireAndForget = (boxId: string): void => {
    runFork(touchActivity(boxId).pipe(Effect.ignore));
  };

  const setSessionMetadata: T4SessionBoxManager["Service"]["setSessionMetadata"] = (
    threadId,
    meta,
  ) =>
    Effect.sync(() => {
      const prev = sessionMetadataByThread.get(threadId);
      sessionMetadataByThread.set(threadId, {
        provider: meta.provider !== undefined ? meta.provider : (prev?.provider ?? null),
        nativeSessionId:
          meta.nativeSessionId !== undefined
            ? meta.nativeSessionId
            : (prev?.nativeSessionId ?? null),
        claudeProjectSlug:
          meta.claudeProjectSlug !== undefined
            ? meta.claudeProjectSlug
            : (prev?.claudeProjectSlug ?? null),
        antigravityProfileDir:
          meta.antigravityProfileDir !== undefined
            ? meta.antigravityProfileDir
            : (prev?.antigravityProfileDir ?? null),
      });
    });

  const setThreadActivityChecker: T4SessionBoxManager["Service"]["setThreadActivityChecker"] = (
    fn,
  ) => {
    defaultThreadActivityChecker = fn;
  };

  const acquireActiveRefSync = (boxId: string): (() => void) => {
    activeRefCounts.set(boxId, (activeRefCounts.get(boxId) ?? 0) + 1);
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
  ): Effect.Effect<A, E, R> => {
    const lockPaths = [...new Set(files)]
      .filter((file) => NodeFS.existsSync(NodePath.dirname(file)))
      .toSorted()
      .map((file) => NodePath.join(NodePath.dirname(file), "reservations.lock"));
    if (lockPaths.length === 0) return effect;
    return Effect.acquireUseRelease(
      Effect.promise(() => acquireReservationLockFiles(lockPaths)),
      () => effect,
      (acquired) => Effect.sync(() => releaseReservationLockFiles(acquired)),
    );
  };

  const updateCachedGitStatus: T4SessionBoxManager["Service"]["updateCachedGitStatus"] = Effect.fn(
    "T4SessionBoxManager.updateCachedGitStatus",
  )(function* (boxId, statusJson) {
    const now = yield* nowIso;
    yield* store
      .updateBox(boxId, { cachedGitStatusJson: statusJson, updatedAt: now })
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
      }),
      () => effect,
      () =>
        Effect.sync(() => {
          const next = (activeRefCounts.get(boxId) ?? 1) - 1;
          if (next <= 0) activeRefCounts.delete(boxId);
          else activeRefCounts.set(boxId, next);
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
      }
      return box;
    });

  const detachThread: T4SessionBoxManager["Service"]["detachThread"] = (threadId) =>
    Effect.sync(() => {
      const boxId = attachedThreadToBox.get(threadId);
      if (boxId !== undefined) {
        attachedThreadToBox.delete(threadId);
        const members = attachedThreadsByBox.get(boxId);
        members?.delete(threadId);
        if (members !== undefined && members.size === 0) {
          attachedThreadsByBox.delete(boxId);
        }
      }
    });

  const collectSecretsForBootstrap = (): Record<string, string | null> => {
    const secrets: Record<string, string | null> = {};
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

  const waitForAgentHealthy = async (target: SessionBoxTarget): Promise<void> => {
    const deadline = performance.now() + healthTimeoutMs;
    let lastError: unknown;
    while (performance.now() < deadline) {
      try {
        const health = await agentHealth(target, Math.min(5_000, healthTimeoutMs));
        if (health.ok) return;
      } catch (err) {
        lastError = err;
      }
      await new Promise((r) => setTimeout(r, healthPollIntervalMs));
    }
    throw new Error(
      `Timed out waiting for t4-session-agent /health (${lastError instanceof Error ? lastError.message : "unreachable"})`,
    );
  };

  const broadcastSecretsToRunningBoxes: T4SessionBoxManager["Service"]["broadcastSecretsToRunningBoxes"] =
    Effect.fn("T4SessionBoxManager.broadcastSecretsToRunningBoxes")(function* (payload, opts) {
      const running = yield* store
        .listByState(["running"])
        .pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<T4SessionBoxRow>));
      const targets = running.filter((box) => box.boxId !== opts?.excludeBoxId);
      if (targets.length === 0) return 0;
      const outcomes = yield* Effect.forEach(
        targets,
        (box) =>
          Effect.gen(function* () {
            const target = buildTarget(box);
            if (target === null) return false;
            return yield* Effect.tryPromise({
              try: async () => {
                await agentSyncSecrets(target, payload);
                return true;
              },
              catch: (cause) =>
                new T4SessionBoxError({
                  operation: "sync-secrets",
                  boxId: box.boxId,
                  reason: cause instanceof Error ? cause.message : String(cause),
                  cause,
                }),
            }).pipe(
              Effect.tapError((cause) =>
                Effect.logWarning("t4 session box secret sync failed", {
                  boxId: box.boxId,
                  cause,
                }),
              ),
              Effect.orElseSucceed(() => false),
            );
          }),
        { concurrency: BROADCAST_CONCURRENCY },
      );
      return outcomes.filter(Boolean).length;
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

        yield* Effect.try({
          try: () => writeFileAtomicallySync(authPath, input.authJson, 0o600),
          catch: (cause) =>
            new T4SessionBoxError({
              operation: "codex-auth-sync",
              reason: "failed writing auth.json",
              cause,
            }),
        });
        // Keep credential watcher digest aligned so we don't double-broadcast on next tick.
        lastCredentialDigests.set(`codex:${key}`, sha256Hex(input.authJson));

        const lastRefreshIso =
          input.lastRefresh ??
          (typeof parsed.last_refresh === "string"
            ? parsed.last_refresh
            : incomingMs !== null
              ? DateTime.formatIso(DateTime.makeUnsafe(incomingMs))
              : null);

        const broadcastCount = yield* broadcastSecretsToRunningBoxes(
          {
            codexAccounts: {
              [key]: { authJson: input.authJson, lastRefresh: lastRefreshIso },
            },
          },
          { excludeBoxId: input.boxId ?? null },
        );
        return { ok: true, accepted: true, broadcastCount } as const;
      }),
    );
  });

  /**
   * Watches `mserv` credential files (Codex `auth.json` / `fleet.json`, Claude accounts,
   * Antigravity token, `.env`) and fans out additions, changes, and sign-outs (`null`)
   * to every running Session Box.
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

      if (!credentialWatcherInitialized) {
        credentialWatcherInitialized = true;
        for (const [id, entry] of current) {
          lastCredentialDigests.set(id, entry.hash);
        }
        return 0;
      }

      const codexAccounts: Record<
        string,
        { readonly authJson: string | null; readonly lastRefresh?: string | null }
      > = {};
      const claudeAccounts: Record<string, string | null> = {};
      let antigravityToken: string | null | undefined = undefined;
      const envFiles: Record<string, string | null> = {};
      let changed = false;

      for (const [id, entry] of current) {
        if (lastCredentialDigests.get(id) === entry.hash) continue;
        changed = true;
        lastCredentialDigests.set(id, entry.hash);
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
        lastCredentialDigests.delete(id);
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

      if (!changed) return 0;

      const payload: RemoteSecretsSyncRequest = {
        ...(Object.keys(codexAccounts).length > 0 ? { codexAccounts } : {}),
        ...(Object.keys(claudeAccounts).length > 0 ? { claudeAccounts } : {}),
        ...(antigravityToken !== undefined ? { antigravityToken } : {}),
        ...(Object.keys(envFiles).length > 0 ? { envFiles } : {}),
      };
      return yield* broadcastSecretsToRunningBoxes(payload);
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
        yield* Effect.try({
          try: () => writeFileAtomicallySync(targetPath, finalBuf, 0o644),
          catch: (cause) =>
            new T4SessionBoxError({
              operation: "shared-home-sync",
              boxId: input.boxId,
              reason: "failed writing shared-home file",
              cause,
            }),
        });
        if (isMergeable) {
          rememberSharedHomeBase(normRel, finalSha, finalBuf.toString("utf8"));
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

  const syncArtifactFromBox: T4SessionBoxManager["Service"]["syncArtifactFromBox"] = Effect.fn(
    "T4SessionBoxManager.syncArtifactFromBox",
  )(function* (input) {
    const normRel = normalizeSafeRelPath(input.relPath);
    if (normRel === null || SECRET_NAME_RE.test(normRel)) {
      return yield* new T4SessionBoxError({
        operation: "artifact-sync",
        boxId: input.boxId,
        reason: `rejected unsafe artifact path '${input.relPath}'`,
      });
    }
    const bytes = Buffer.from(input.contentB64, "base64");
    const actualSha = sha256Hex(bytes);
    if (actualSha !== input.sha256) {
      return yield* new T4SessionBoxError({
        operation: "artifact-sync",
        boxId: input.boxId,
        reason: `sha256 mismatch (expected ${input.sha256}, got ${actualSha})`,
      });
    }
    const artifactsRoot = NodePath.resolve(homeDir, "artifacts");
    const destPath = NodePath.resolve(artifactsRoot, normRel);
    if (!destPath.startsWith(`${artifactsRoot}${NodePath.sep}`)) {
      return yield* new T4SessionBoxError({
        operation: "artifact-sync",
        boxId: input.boxId,
        reason: "artifact path escapes ~/artifacts",
      });
    }
    yield* Effect.try({
      try: () => writeFileAtomicallySync(destPath, bytes, 0o644),
      catch: (cause) =>
        new T4SessionBoxError({
          operation: "artifact-sync",
          boxId: input.boxId,
          reason: "failed writing artifact file",
          cause,
        }),
    });
    return { ok: true, path: destPath, size: bytes.byteLength } as const;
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
              writeLocalPortReservationToFiles(reservationFiles, explicitReservationFile, {
                boxId: input.boxId,
                threadId: input.threadId,
                lo: pickedLo,
                hi: pickedHi,
                leasedAt: now,
              });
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
            Effect.sync(() => removeLocalPortReservationFromFiles(reservationFiles, boxId)),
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

  const exportAndVerifySnapshot = Effect.fn("T4SessionBoxManager.exportAndVerifySnapshot")(
    function* (
      box: T4SessionBoxRow,
      target: SessionBoxTarget,
      opts?: { readonly timeoutMs?: number },
    ) {
      const cfg = getConfig();
      const meta = sessionMetadataByThread.get(box.threadId);
      const provider = normalizeSnapshotProvider(meta?.provider);
      const claudeProjectSlug =
        meta?.claudeProjectSlug && meta.claudeProjectSlug.trim().length > 0
          ? meta.claudeProjectSlug.trim()
          : box.worktreePath.replace(/[^A-Za-z0-9]/g, "-");
      const result = yield* Effect.tryPromise({
        try: () =>
          agentSnapshotExport(
            target,
            {
              worktreePath: box.worktreePath,
              threadId: box.threadId,
              provider,
              nativeSessionId: meta?.nativeSessionId ?? null,
              claudeProjectSlug,
              antigravityProfileDir: meta?.antigravityProfileDir ?? null,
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

      const now = yield* nowIso;
      if (!result.ok) {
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
      yield* Effect.try({
        try: () => {
          writeFileAtomicallySync(snapshotPath, archiveBytes, 0o600);
          const verifiedSha = sha256Hex(NodeFS.readFileSync(snapshotPath));
          if (verifiedSha !== result.sha256) {
            throw new Error(`disk readback sha256 mismatch (${verifiedSha} !== ${result.sha256})`);
          }
        },
        catch: (cause) =>
          new T4SessionBoxError({
            operation: "snapshot-export",
            boxId: box.boxId,
            reason: cause instanceof Error ? cause.message : "failed saving snapshot",
            cause,
          }),
      });

      yield* store
        .updateBox(box.boxId, {
          snapshotPath,
          snapshotSha256: result.sha256,
          snapshotCreatedAt: result.createdAt || now,
          error: null,
          updatedAt: now,
        })
        .pipe(Effect.ignore);
      return { ok: true, snapshotPath, sha256: result.sha256 } as const;
    },
  );

  /** Verifies all fail-closed invariants required before EBS deletion (State 2 -> State 3). */
  const verifySnapshotSafeForHibernation = (
    box: T4SessionBoxRow,
  ): { readonly safe: true } | { readonly safe: false; readonly reason: string } => {
    if (box.error?.startsWith("snapshot_too_large")) {
      return { safe: false, reason: "snapshot_too_large" };
    }
    if (!box.snapshotPath || !box.snapshotSha256 || !box.snapshotCreatedAt) {
      return { safe: false, reason: "missing_snapshot" };
    }
    const snapMs = Date.parse(box.snapshotCreatedAt);
    const activeMs = Date.parse(box.lastActiveAt);
    if (!Number.isFinite(snapMs) || !Number.isFinite(activeMs) || snapMs < activeMs) {
      return { safe: false, reason: "stale_snapshot" };
    }
    if (!NodeFS.existsSync(box.snapshotPath)) {
      return { safe: false, reason: "snapshot_file_missing" };
    }
    try {
      const diskSha = sha256Hex(NodeFS.readFileSync(box.snapshotPath));
      if (diskSha !== box.snapshotSha256) {
        return { safe: false, reason: "snapshot_sha256_mismatch" };
      }
    } catch {
      return { safe: false, reason: "snapshot_unreadable" };
    }
    return { safe: true };
  };

  const stopBoxUnlocked = Effect.fn("T4SessionBoxManager.stopBoxUnlocked")(function* (
    box: T4SessionBoxRow,
    opts?: { readonly force?: boolean },
  ) {
    if (box.state === "stopped" || box.state === "hibernated" || box.state === "terminated") {
      return { ok: true } as const;
    }
    if (!opts?.force) {
      const refs = activeRefCounts.get(box.boxId) ?? 0;
      if (refs > 0) {
        return { ok: false, reason: `active_refs:${refs}` } as const;
      }
    }

    const target = buildTarget(box);
    if (target !== null) {
      if (!opts?.force) {
        const health = yield* Effect.tryPromise({
          try: () => agentHealth(target, 5_000),
          catch: (cause) =>
            new T4SessionBoxError({
              operation: "health",
              boxId: box.boxId,
              reason: cause instanceof Error ? cause.message : String(cause),
              cause,
            }),
        }).pipe(Effect.orElseSucceed(() => null));
        if (health !== null && health.activeProcs > 0) {
          return { ok: false, reason: `active_procs:${health.activeProcs}` } as const;
        }
      }

      // Export fail-closed snapshot BEFORE stopping EC2.
      yield* exportAndVerifySnapshot(box, target).pipe(
        Effect.tapError((cause) =>
          Effect.logWarning("t4 session box pre-stop snapshot failed", {
            boxId: box.boxId,
            cause,
          }),
        ),
        Effect.orElseSucceed(() => ({ ok: false, tooLarge: false, reason: "export_failed" })),
      );
    }

    yield* releasePreviewPorts(box.boxId).pipe(Effect.ignore);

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
    yield* store
      .updateBox(box.boxId, {
        state: "stopped",
        stoppedAt: now,
        updatedAt: now,
      })
      .pipe(Effect.ignore);
    return { ok: true } as const;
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

  const hibernateBoxUnlocked = Effect.fn("T4SessionBoxManager.hibernateBoxUnlocked")(function* (
    box: T4SessionBoxRow,
  ) {
    if (box.state === "hibernated" || box.state === "terminated") {
      return { ok: true } as const;
    }
    let current = box;
    if (current.state === "running") {
      const stopped = yield* stopBoxUnlocked(current, { force: true });
      if (!stopped.ok) return stopped;
      current = (yield* getBoxById(box.boxId)) ?? current;
    }
    const safety = verifySnapshotSafeForHibernation(current);
    if (!safety.safe) {
      yield* Effect.logWarning("t4 session box hibernation refused (fail-closed)", {
        boxId: current.boxId,
        reason: safety.reason,
      });
      return { ok: false, reason: safety.reason } as const;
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
      });
    }

    const now = yield* nowIso;
    yield* store
      .updateBox(current.boxId, {
        state: "hibernated",
        hibernatedAt: now,
        instanceId: null,
        privateIp: null,
        updatedAt: now,
      })
      .pipe(Effect.ignore);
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
          // Best-effort final snapshot before permanent termination (retained 30d).
          yield* exportAndVerifySnapshot(box, target).pipe(Effect.ignore);
        }

        yield* releasePreviewPorts(box.boxId).pipe(Effect.ignore);

        if (box.instanceId) {
          yield* Effect.tryPromise({
            try: () => awsDriver.terminate({ boxId: box.boxId, instanceId: box.instanceId! }),
            catch: (cause) =>
              new T4SessionBoxError({
                operation: "terminate",
                boxId: box.boxId,
                reason: cause instanceof Error ? cause.message : String(cause),
                cause,
              }),
          }).pipe(
            Effect.tapError((cause) =>
              Effect.logWarning("t4 session box terminate aws call failed", {
                boxId: box.boxId,
                cause,
              }),
            ),
            Effect.ignore,
          );
        }

        const now = yield* nowIso;
        yield* store
          .updateBox(box.boxId, {
            state: "terminated",
            terminatedAt: now,
            instanceId: null,
            privateIp: null,
            updatedAt: now,
          })
          .pipe(Effect.ignore);

        // Clean up any child thread attachments & cached provider metadata.
        sessionMetadataByThread.delete(box.threadId);
        const members = attachedThreadsByBox.get(box.boxId);
        if (members) {
          for (const tid of members) attachedThreadToBox.delete(tid);
          attachedThreadsByBox.delete(box.boxId);
        }
        return { ok: true } as const;
      }),
    );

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
      let prunedSnapshots = 0;

      const checkThreadActive = opts?.isThreadActive ?? defaultThreadActivityChecker;

      for (const box of all) {
        if (box.state === "running") {
          const lastMs = Date.parse(box.lastActiveAt);
          if (!Number.isFinite(lastMs) || nowMs - lastMs < idleMs) continue;
          if ((activeRefCounts.get(box.boxId) ?? 0) > 0) {
            skipped.push({ boxId: box.boxId, reason: "active_refs" });
            continue;
          }
          const threadActive =
            checkThreadActive !== null
              ? yield* checkThreadActive(box.threadId).pipe(Effect.orElseSucceed(() => true))
              : false;
          if (threadActive) {
            skipped.push({ boxId: box.boxId, reason: "thread_active" });
            continue;
          }
          // Also check attached child threads!
          const attached = attachedThreadsByBox.get(box.boxId);
          if (attached && attached.size > 0 && checkThreadActive !== null) {
            let childActive = false;
            for (const childId of attached) {
              if (yield* checkThreadActive(childId).pipe(Effect.orElseSucceed(() => true))) {
                childActive = true;
                break;
              }
            }
            if (childActive) {
              skipped.push({ boxId: box.boxId, reason: "child_thread_active" });
              continue;
            }
          }
          const outcome = yield* stopBox(box.boxId).pipe(
            Effect.orElseSucceed(() => ({ ok: false, reason: "stop_error" }) as const),
          );
          if (outcome.ok) stopped.push(box.boxId);
          else skipped.push({ boxId: box.boxId, reason: outcome.reason ?? "stop_refused" });
        } else if (box.state === "stopped") {
          const stoppedMs = box.stoppedAt ? Date.parse(box.stoppedAt) : Date.parse(box.updatedAt);
          if (!Number.isFinite(stoppedMs) || nowMs - stoppedMs < deleteStoppedMs) continue;
          const outcome = yield* hibernateBox(box.boxId).pipe(
            Effect.orElseSucceed(() => ({ ok: false, reason: "hibernate_error" }) as const),
          );
          if (outcome.ok) hibernated.push(box.boxId);
          else skipped.push({ boxId: box.boxId, reason: outcome.reason ?? "hibernate_refused" });
        } else if (box.state === "terminated") {
          const termMs = box.terminatedAt ? Date.parse(box.terminatedAt) : NaN;
          if (box.snapshotPath && Number.isFinite(termMs) && nowMs - termMs >= retentionMs) {
            if (tryRemoveFileSync(box.snapshotPath)) {
              prunedSnapshots += 1;
            }
            yield* store
              .updateBox(box.boxId, {
                snapshotPath: null,
                snapshotSha256: null,
                updatedAt: now,
              })
              .pipe(Effect.ignore);
          }
        }
      }

      return { ok: true, stopped, hibernated, terminated, prunedSnapshots, skipped } as const;
    },
  );

  const waitForRunningSlot = Effect.fn("T4SessionBoxManager.waitForRunningSlot")(function* (
    boxId: string,
    onStatus?: (status: string) => Effect.Effect<void>,
  ) {
    const cfg = getConfig();
    const deadline = (yield* Clock.currentTimeMillis) + slotWaitTimeoutMs;
    let swept = false;
    while (true) {
      const running = yield* store
        .listByState(["running"])
        .pipe(Effect.orElseSucceed(() => [] as ReadonlyArray<T4SessionBoxRow>));
      const count = running.filter((b) => b.boxId !== boxId).length;
      if (count < cfg.maxRunning) return;
      const msg = `Waiting for a free session box slot (${count}/${cfg.maxRunning} running)`;
      yield* Effect.logInfo("t4 session box at maxRunning cap", {
        boxId,
        running: count,
        maxRunning: cfg.maxRunning,
      });
      if (onStatus) yield* onStatus(msg);
      if (!swept) {
        swept = true;
        yield* reap();
        continue;
      }
      if ((yield* Clock.currentTimeMillis) >= deadline) {
        return yield* new T4SessionBoxError({
          operation: "wait-slot",
          boxId,
          reason: `maxRunning cap (${cfg.maxRunning}) reached and no idle box freed in time`,
        });
      }
      yield* Effect.promise(() => new Promise((r) => setTimeout(r, slotPollIntervalMs)));
      yield* reap();
    }
  });

  const collectArtifactsBundleB64 = async (box: T4SessionBoxRow): Promise<string | undefined> => {
    const artifactsRoot = NodePath.join(homeDir, "artifacts");
    if (!NodeFS.existsSync(artifactsRoot)) return undefined;
    const issueMatch =
      /([A-Za-z]+-\d+)/.exec(box.branch ?? "")?.[1] ??
      /([A-Za-z]+-\d+)/.exec(NodePath.basename(box.worktreePath))?.[1] ??
      null;
    if (issueMatch === null) return undefined;
    const upper = issueMatch.toUpperCase();
    const lower = issueMatch.toLowerCase();
    const folderName = NodeFS.existsSync(NodePath.join(artifactsRoot, upper))
      ? upper
      : NodeFS.existsSync(NodePath.join(artifactsRoot, lower))
        ? lower
        : null;
    if (folderName === null) return undefined;
    try {
      const bytes = await createTarZstOrGz(
        ["-C", artifactsRoot, "--exclude=*.env", "--exclude=*.pem", "--exclude=*.key", folderName],
        MAX_BUNDLE_BYTES,
      );
      return bytes !== null ? bytes.toString("base64") : undefined;
    } catch {
      return undefined;
    }
  };

  const collectDefaultsBundle = async (): Promise<{
    readonly defaultsBundleB64: string;
    readonly defaultsHash: string;
  } | null> => {
    const defaultsDir = env.T4_DEFAULTS_DIR?.trim() || "/defaults";
    const fingerprint = computeDefaultsFingerprint(defaultsDir);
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

  const bootstrapTarget = Effect.fn("T4SessionBoxManager.bootstrapTarget")(function* (
    box: T4SessionBoxRow,
    target: SessionBoxTarget,
    opts: { readonly hydrateSnapshot: boolean },
  ) {
    const cfg = getConfig();
    let snapshotB64: string | undefined;
    if (opts.hydrateSnapshot && box.snapshotPath && box.snapshotSha256) {
      const bytes = yield* Effect.try({
        try: () => {
          const raw = NodeFS.readFileSync(box.snapshotPath!);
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

    const artifactsBundleB64 = yield* Effect.promise(() => collectArtifactsBundleB64(box));
    const defaultsBundle = yield* Effect.promise(() => collectDefaultsBundle());
    const secrets = collectSecretsForBootstrap();
    const sharedHome = collectSharedHomeForBootstrap();
    const bootstrapEnv: Record<string, string> = {
      T4_CLIENT: cfg.client,
      T4_SESSION_BOX: "1",
      T4_BOX_ID: box.boxId,
      ...(cfg.mopePublicHost ? { MOPE_PUBLIC_HOST: cfg.mopePublicHost } : {}),
    };
    const existingLease = yield* store
      .getPreviewPortByBoxId(box.boxId)
      .pipe(Effect.orElseSucceed(() => null));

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
          ...(snapshotB64 !== undefined ? { snapshotB64 } : {}),
          ...(artifactsBundleB64 !== undefined ? { artifactsBundleB64 } : {}),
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
    });
  });

  const ensureBoxReady: T4SessionBoxManager["Service"]["ensureBoxReady"] = Effect.fn(
    "T4SessionBoxManager.ensureBoxReady",
  )(function* (threadOrBoxId, opts) {
    const initial = (yield* getBoxById(threadOrBoxId)) ?? (yield* getBoxForThread(threadOrBoxId));
    if (initial === null) {
      return yield* new T4SessionBoxError({
        operation: "ensure-ready",
        threadId: threadOrBoxId,
        reason: "no session box found for thread or box id",
      });
    }

    // Fast path (<5ms): already running.
    if (initial.state === "running") {
      const fastTarget = buildTarget(initial);
      if (fastTarget !== null) {
        yield* touchActivity(initial.boxId);
        return { box: initial, target: fastTarget };
      }
    }

    return yield* withBoxLock(
      initial.boxId,
      Effect.gen(function* () {
        const box = (yield* getBoxById(initial.boxId)) ?? initial;
        if (box.state === "running") {
          const target = buildTarget(box);
          if (target !== null) {
            yield* touchActivity(box.boxId);
            return { box, target };
          }
        }
        if (box.state === "terminated") {
          return yield* new T4SessionBoxError({
            operation: "ensure-ready",
            boxId: box.boxId,
            reason: "session box is terminated",
          });
        }

        yield* waitForRunningSlot(box.boxId, opts?.onStatus);

        const cfg = getConfig();
        const keyPair = getKeyPair();
        const previousState = box.state;
        const previousInstanceId = box.instanceId;
        let updated: T4SessionBoxRow = box;
        let hydrateSnapshot = false;
        let newlyLaunchedInstanceId: string | null = null;
        let recoveredStoppedEbs = false;
        let recoveredStoppedInstanceId: string | null = null;

        const rollbackProvision = Effect.fn("T4SessionBoxManager.rollbackProvision")(function* (
          err: T4SessionBoxError,
        ) {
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
          }
          const rollbackNow = yield* nowIso;
          const restoreState: SessionBoxState =
            previousState === "stopped" || recoveredStoppedEbs ? "stopped" : "hibernated";
          const restoreInstanceId =
            previousState === "stopped"
              ? previousInstanceId
              : recoveredStoppedEbs
                ? recoveredStoppedInstanceId
                : null;
          yield* store
            .updateBox(box.boxId, {
              state: restoreState,
              instanceId: restoreInstanceId,
              privateIp: null,
              directEndpoint: null,
              error: err.message,
              updatedAt: rollbackNow,
            })
            .pipe(Effect.ignore);
        });

        let needFreshLaunch = false;
        if (box.state === "stopped" && box.instanceId) {
          if (opts?.onStatus) yield* opts.onStatus("Waking stopped session box...");
          const info = yield* Effect.tryPromise({
            try: () => awsDriver.start({ boxId: box.boxId, instanceId: box.instanceId! }),
            catch: (cause) =>
              new T4SessionBoxError({
                operation: "start",
                boxId: box.boxId,
                reason: cause instanceof Error ? cause.message : String(cause),
                cause,
              }),
          }).pipe(Effect.tapError((err) => rollbackProvision(err)));
          const now = yield* nowIso;
          updated =
            (yield* store
              .updateBox(box.boxId, {
                instanceId: info.instanceId || box.instanceId,
                privateIp: info.privateIp ?? box.privateIp,
                directEndpoint: info.directEndpoint ?? box.directEndpoint,
                az: info.az ?? box.az,
                state: "provisioning",
                stoppedAt: null,
                error: null,
                updatedAt: now,
              })
              .pipe(Effect.orElseSucceed(() => null))) ?? box;
        } else if (box.state === "provisioning" && box.instanceId) {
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
            Effect.orElseSucceed(() => ({
              state: "unknown",
              privateIp: null as string | null,
            })),
          );
          const describedState = described.state.trim().toLowerCase();
          if (describedState === "running") {
            const now = yield* nowIso;
            updated =
              (yield* store
                .updateBox(box.boxId, {
                  privateIp: described.privateIp ?? box.privateIp,
                  state: "provisioning",
                  error: null,
                  updatedAt: now,
                })
                .pipe(Effect.orElseSucceed(() => null))) ?? box;
          } else if (describedState === "stopped") {
            recoveredStoppedEbs = true;
            recoveredStoppedInstanceId = box.instanceId;
            if (opts?.onStatus) yield* opts.onStatus("Waking stopped session box...");
            const info = yield* Effect.tryPromise({
              try: () => awsDriver.start({ boxId: box.boxId, instanceId: box.instanceId! }),
              catch: (cause) =>
                new T4SessionBoxError({
                  operation: "start",
                  boxId: box.boxId,
                  reason: cause instanceof Error ? cause.message : String(cause),
                  cause,
                }),
            }).pipe(Effect.tapError((err) => rollbackProvision(err)));
            const now = yield* nowIso;
            updated =
              (yield* store
                .updateBox(box.boxId, {
                  instanceId: info.instanceId || box.instanceId,
                  privateIp: info.privateIp ?? box.privateIp,
                  directEndpoint: info.directEndpoint ?? box.directEndpoint,
                  az: info.az ?? box.az,
                  state: "provisioning",
                  stoppedAt: null,
                  error: null,
                  updatedAt: now,
                })
                .pipe(Effect.orElseSucceed(() => null))) ?? box;
          } else {
            if (describedState !== "terminated" && describedState !== "shutting-down") {
              yield* Effect.tryPromise({
                try: () => awsDriver.terminate({ boxId: box.boxId, instanceId: box.instanceId! }),
                catch: (cause) =>
                  new T4SessionBoxError({
                    operation: "orphan-terminate",
                    boxId: box.boxId,
                    reason: cause instanceof Error ? cause.message : String(cause),
                    cause,
                  }),
              }).pipe(
                Effect.tapError((cause) =>
                  Effect.logWarning("t4 session box orphan terminate failed", {
                    boxId: box.boxId,
                    instanceId: box.instanceId,
                    cause,
                  }),
                ),
                Effect.ignore,
              );
            }
            needFreshLaunch = true;
          }
        } else {
          needFreshLaunch = true;
        }

        if (needFreshLaunch) {
          hydrateSnapshot = box.snapshotPath !== null && NodeFS.existsSync(box.snapshotPath);
          if (opts?.onStatus) {
            yield* opts.onStatus(
              hydrateSnapshot
                ? "Restoring hibernated session box from snapshot..."
                : "Provisioning ephemeral EC2 session box...",
            );
          }
          const info = yield* Effect.tryPromise({
            try: () =>
              awsDriver.launch({
                boxId: box.boxId,
                client: cfg.client,
                projectId: box.projectId,
                worktreePath: box.worktreePath,
                branch: box.branch,
                pricingMode: box.pricingMode,
                instanceType: box.instanceType ?? cfg.instanceType,
                relayIp: cfg.relayIp,
                publicKeyB64: keyPair.publicKeyB64,
              }),
            catch: (cause) =>
              new T4SessionBoxError({
                operation: "launch",
                boxId: box.boxId,
                reason: cause instanceof Error ? cause.message : String(cause),
                cause,
              }),
          }).pipe(Effect.tapError((err) => rollbackProvision(err)));
          newlyLaunchedInstanceId = info.instanceId || null;
          const now = yield* nowIso;
          updated =
            (yield* store
              .updateBox(box.boxId, {
                instanceId: info.instanceId,
                privateIp: info.privateIp,
                directEndpoint: info.directEndpoint ?? box.directEndpoint,
                az: info.az ?? box.az,
                instanceType: info.instanceType ?? box.instanceType,
                state: "provisioning",
                stoppedAt: null,
                hibernatedAt: null,
                error: null,
                updatedAt: now,
              })
              .pipe(Effect.orElseSucceed(() => null))) ?? box;
        }

        const target = yield* Effect.gen(function* () {
          const built = buildTarget(updated);
          if (built === null) {
            return yield* new T4SessionBoxError({
              operation: "ensure-ready",
              boxId: updated.boxId,
              reason: "instance launched without privateIp or directEndpoint",
            });
          }

          yield* Effect.tryPromise({
            try: () => waitForAgentHealthy(built),
            catch: (cause) =>
              new T4SessionBoxError({
                operation: "health-wait",
                boxId: updated.boxId,
                reason: cause instanceof Error ? cause.message : String(cause),
                cause,
              }),
          });

          yield* bootstrapTarget(updated, built, { hydrateSnapshot });
          return built;
        }).pipe(Effect.tapError((err) => rollbackProvision(err)));

        const readyAt = yield* nowIso;
        const finalBox = (yield* store
          .updateBox(updated.boxId, {
            state: "running",
            lastActiveAt: readyAt,
            stoppedAt: null,
            error: null,
            updatedAt: readyAt,
          })
          .pipe(Effect.orElseSucceed(() => null))) ?? { ...updated, state: "running" as const };

        return { box: finalBox, target };
      }),
    );
  });

  const provisionBoxForThread: T4SessionBoxManager["Service"]["provisionBoxForThread"] = Effect.fn(
    "T4SessionBoxManager.provisionBoxForThread",
  )(function* (input) {
    const cfg = getConfig();
    const boxId = `box-${NodeCrypto.randomBytes(6).toString("hex")}`;
    const worktreePath =
      input.worktreePath ?? NodePath.join(cfg.worktreesDir, sanitizeSlug(input.slug));
    const now = yield* nowIso;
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
    return yield* ensureBoxReady(boxId);
  });

  const recordBoxEvent: T4SessionBoxManager["Service"]["recordBoxEvent"] = Effect.fn(
    "T4SessionBoxManager.recordBoxEvent",
  )(function* (input) {
    if (input.event === "heartbeat") {
      const box = yield* getBoxById(input.boxId);
      if (box === null) return { ok: true, box: null } as const;
      const now = yield* nowIso;
      const updated = yield* store
        .updateBox(box.boxId, { lastActiveAt: now, updatedAt: now })
        .pipe(Effect.orElseSucceed(() => box));
      return { ok: true, box: updated } as const;
    }

    return yield* withBoxLock(
      input.boxId,
      Effect.gen(function* () {
        const box = yield* getBoxById(input.boxId);
        if (box === null) return { ok: true, box: null } as const;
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

          yield* store
            .updateBox(box.boxId, { pricingMode: "on-demand", updatedAt: now })
            .pipe(Effect.ignore);

          if (box.state === "running") {
            const target = buildTarget(box);
            if (target !== null) {
              yield* exportAndVerifySnapshot(box, target, {
                timeoutMs: SPOT_RECLAIM_SNAPSHOT_TIMEOUT_MS,
              }).pipe(
                Effect.tapError((cause) =>
                  Effect.logWarning("t4 session box spot_reclaim snapshot failed", {
                    boxId: box.boxId,
                    cause,
                  }),
                ),
                Effect.ignore,
              );
            }
          }

          yield* releasePreviewPorts(box.boxId).pipe(Effect.ignore);

          const latest = (yield* getBoxById(box.boxId)) ?? box;
          const nextState: SessionBoxState = hasVerifiedSnapshotOnDisk(latest)
            ? "hibernated"
            : "stopped";
          const finalNow = yield* nowIso;
          const updated = yield* store
            .updateBox(box.boxId, {
              pricingMode: "on-demand",
              state: nextState,
              instanceId: null,
              privateIp: null,
              directEndpoint: null,
              ...(nextState === "hibernated"
                ? { hibernatedAt: finalNow }
                : { stoppedAt: finalNow }),
              error: errorDetail,
              updatedAt: finalNow,
            })
            .pipe(Effect.orElseSucceed(() => latest));
          return { ok: true, box: updated } as const;
        }

        // idle_poweroff: box powered itself down safely.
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

  const resolveTargetForOperation = Effect.fn("T4SessionBoxManager.resolveTarget")(function* (
    boxOrId: T4SessionBoxRow | string,
    wakeIfStopped: boolean,
  ): Effect.fn.Return<ReadySessionBox | null, T4SessionBoxError> {
    const box =
      typeof boxOrId === "string"
        ? ((yield* getBoxById(boxOrId)) ?? (yield* getBoxForThread(boxOrId)))
        : boxOrId;
    if (box === null || box.state === "terminated") return null;
    if (box.state === "running") {
      const target = buildTarget(box);
      if (target !== null) {
        yield* touchActivity(box.boxId);
        return { box, target };
      }
    }
    if (!wakeIfStopped) return null;
    return yield* ensureBoxReady(box.boxId);
  });

  const runCommand: T4SessionBoxManager["Service"]["runCommand"] = Effect.fn(
    "T4SessionBoxManager.runCommand",
  )(function* (boxIdOrThreadId, input) {
    const ready = yield* resolveTargetForOperation(boxIdOrThreadId, input.wakeIfStopped !== false);
    if (ready === null) return null;
    return yield* withActiveRef(
      ready.box.boxId,
      Effect.tryPromise({
        try: () => runRemoteCommand(ready.target, input),
        catch: (cause) =>
          new T4SessionBoxError({
            operation: "run-command",
            boxId: ready.box.boxId,
            reason: cause instanceof Error ? cause.message : String(cause),
            cause,
          }),
      }),
    );
  });

  const fsStat: T4SessionBoxManager["Service"]["fsStat"] = Effect.fn("T4SessionBoxManager.fsStat")(
    function* (box, absPath, opts) {
      const ready = yield* resolveTargetForOperation(box, opts?.wakeIfStopped !== false);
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
      const ready = yield* resolveTargetForOperation(box, opts?.wakeIfStopped !== false);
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
      const ready = yield* resolveTargetForOperation(box, opts?.wakeIfStopped !== false);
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
  )(function* (box, input) {
    const ready = yield* resolveTargetForOperation(box, true);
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
    Effect.fn("T4SessionBoxManager.stageInboundAttachments")(function* (threadId, localPaths) {
      const mapped = new Map<string, string>();
      if (localPaths.length === 0) return mapped;
      const box = yield* getBoxForThread(threadId);
      if (box === null || box.state === "terminated") return mapped;
      const ready = yield* ensureBoxReady(box.boxId).pipe(Effect.orElseSucceed(() => null));
      if (ready === null) return mapped;
      for (const localPath of localPaths) {
        const bytes = readOptionalBytes(localPath);
        if (bytes === null) continue;
        const remotePath = NodePath.posix.join(
          "/tmp",
          "t3-attachments",
          ready.box.boxId,
          NodePath.basename(localPath),
        );
        yield* Effect.tryPromise({
          try: () => agentFsWrite(ready.target, { path: remotePath, content: bytes, mode: 0o600 }),
          catch: (cause) =>
            new T4SessionBoxError({
              operation: "stage-attachment",
              boxId: ready.box.boxId,
              reason: cause instanceof Error ? cause.message : String(cause),
              cause,
            }),
        }).pipe(
          Effect.tap(() => Effect.sync(() => mapped.set(localPath, remotePath))),
          Effect.ignore,
        );
      }
      return mapped;
    });

  const collectAndPersistRemoteMedia: T4SessionBoxManager["Service"]["collectAndPersistRemoteMedia"] =
    Effect.fn("T4SessionBoxManager.collectAndPersistRemoteMedia")(function* (threadId, text) {
      const box = yield* getBoxForThread(threadId);
      if (box === null || box.state !== "running") return text;
      const target = buildTarget(box);
      if (target === null) return text;
      const candidates = extractImageLinks(text, box.worktreePath);
      if (candidates.length === 0) return text;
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
      if (collected.length === 0) return text;
      const replacements = new Map<string, string>();
      for (const file of collected) {
        if (SECRET_NAME_RE.test(file.fileName)) continue;
        const dest = persistCollectedMediaFile(imagesDir, file);
        if (dest !== null) {
          replacements.set(file.sourcePath, dest);
        }
      }
      if (replacements.size === 0) return text;
      return text.replace(
        /(!\[[^\]]*\]\(<?)(\/[^)\s>]+?\.(?:png|jpe?g|gif|webp|svg))(>?\))/gi,
        (whole, open: string, source: string, close: string) => {
          const next = replacements.get(source);
          return next !== undefined ? `${open}${next}${close}` : whole;
        },
      );
    });

  const spawnNodeChildProcess: T4SessionBoxManager["Service"]["spawnNodeChildProcess"] = (
    ready,
    req,
    sig,
  ) => {
    const boxId = ready.box.boxId;
    const release = acquireActiveRefSync(boxId);
    touchActivityFireAndForget(boxId);
    let cleaned = false;
    const onDone = () => {
      if (cleaned) return;
      cleaned = true;
      release();
      touchActivityFireAndForget(boxId);
    };
    let child: ReturnType<typeof spawnRemoteNodeChildProcess>;
    try {
      child = spawnRemoteNodeChildProcess(ready.target, req, sig);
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
  )(function* (ready, req) {
    const boxId = ready.box.boxId;
    const scope = yield* Scope.Scope;
    const release = acquireActiveRefSync(boxId);
    yield* touchActivity(boxId);
    let released = false;
    const releaseAndTouch = Effect.suspend(() => {
      if (released) return Effect.void;
      released = true;
      release();
      return touchActivity(boxId);
    });

    const handle = yield* spawnRemoteEffectHandle(ready.target, req).pipe(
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
    const release = acquireActiveRefSync(boxId);
    yield* touchActivity(boxId);
    let cleaned = false;
    const releaseAndTouchSync = () => {
      if (cleaned) return;
      cleaned = true;
      release();
      touchActivityFireAndForget(boxId);
    };
    const releaseAndTouchEffect = Effect.suspend(() => {
      if (cleaned) return Effect.void;
      cleaned = true;
      release();
      return touchActivity(boxId);
    });

    const pty = yield* spawnRemotePtyProcess(ready.target, input).pipe(
      Effect.tapError(() => releaseAndTouchEffect),
      Effect.onInterrupt(() => releaseAndTouchEffect),
    );
    pty.onExit(() => {
      releaseAndTouchSync();
    });
    return pty;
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
    attachThreadToWorktree,
    detachThread,
    ensureBoxReady,
    targetForRunningBox,
    touchActivity,
    setSessionMetadata,
    setThreadActivityChecker,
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
    syncSharedHomeFromBox,
    syncArtifactFromBox,
    leasePreviewPorts,
    releasePreviewPorts,
    recordBoxEvent,
    stopBox,
    hibernateBox,
    terminateBox,
    reap,
    stageInboundAttachments,
    collectAndPersistRemoteMedia,
  });
});

export const layer = Layer.effect(T4SessionBoxManager, make());
export const layerWithOptions = (options: T4SessionBoxManagerOptions) =>
  Layer.effect(T4SessionBoxManager, make(options));
