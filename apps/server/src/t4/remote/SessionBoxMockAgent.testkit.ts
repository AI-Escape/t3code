// oxlint-disable effecttsgo/node-builtin-import -- real local HTTP + Upgrade t4-stdio/1 mock server for Session Box tests.
/**
 * t4 fork (AI-770): Real local HTTP + `Upgrade: t4-stdio/1` mock implementation of
 * `t4-session-agent` (`:7051`) plus a real HTTP `CONNECT` mock relay proxy (`:7050`)
 * for end-to-end Session Box unit & integration tests.
 */
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeHttp from "node:http";
import * as NodeNet from "node:net";
import * as NodePath from "node:path";
import * as NodeTimersPromises from "node:timers/promises";
import type * as NodeStream from "node:stream";

import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";

import {
  encodeStdioFrame,
  STDIO_FRAME_TYPE,
  StdioFrameDecoder,
  type RemoteAntigravityProbePath,
  type RemoteAntigravityProbeResultItem,
  type RemoteBootstrapRequest,
  type RemoteSecretsSyncRequest,
  type RemoteSnapshotExportRequest,
} from "./RemoteProcessTransport.ts";
import { verifySessionBoxToken } from "./sessionBoxAuth.ts";
import type * as T4SessionBoxManager from "./T4SessionBoxManager.ts";
import type { T4SessionBoxRow } from "./T4SessionBoxStore.ts";

/** What a box answers to `/antigravity/probe` for the profile at `base`. */
const answerAntigravityProbe = (
  base: string,
  paths: ReadonlyArray<RemoteAntigravityProbePath>,
): ReadonlyArray<RemoteAntigravityProbeResultItem> =>
  paths.map((item) => {
    const full = NodePath.join(base, ...item.rel);
    if (!NodeFS.existsSync(full)) return { ok: false, error: "not_found" };
    // A box refuses a link that leaves the profile.
    if (!NodeFS.realpathSync(full).startsWith(`${NodeFS.realpathSync(base)}/`)) {
      return { ok: false, error: "outside allowed roots" };
    }
    if (item.kind === "readdir") {
      return { ok: true, entries: NodeFS.readdirSync(full) };
    }
    const rawBytes = NodeFS.readFileSync(full);
    const tail = item.tailBytes ?? rawBytes.byteLength;
    const sliced =
      rawBytes.byteLength > tail ? rawBytes.subarray(rawBytes.byteLength - tail) : rawBytes;
    return {
      ok: true,
      content: sliced.toString("utf8"),
      size: rawBytes.byteLength,
      truncated: rawBytes.byteLength > tail,
    };
  });

/** A running box that every thread is on and whose disk is this one, for Antigravity's files. */
export const sessionBoxOnThisDisk = () => {
  const at = "2027-01-02T12:00:00.000Z";
  const box: T4SessionBoxRow = {
    boxId: "box-this-disk",
    threadId: "thread-this-disk",
    projectId: "project-this-disk",
    worktreePath: "/t3/worktrees/this-disk",
    branch: null,
    instanceId: "i-this-disk",
    privateIp: "172.31.4.26",
    directEndpoint: null,
    az: null,
    instanceType: null,
    pricingMode: "spot-first",
    state: "running",
    lastActiveAt: at,
    stoppedAt: null,
    hibernatedAt: null,
    terminatedAt: null,
    snapshotPath: null,
    snapshotSha256: null,
    snapshotCreatedAt: null,
    cachedGitStatusJson: null,
    preferredPortLo: null,
    error: null,
    createdAt: at,
    updatedAt: at,
  };
  const service: Pick<
    T4SessionBoxManager.T4SessionBoxManager["Service"],
    | "getBoxForThread"
    | "getBoxForPath"
    | "getBoxById"
    | "setSessionMetadata"
    | "antigravityProbe"
    | "runCommand"
    | "fsWrite"
  > = {
    getBoxForThread: () => Effect.succeed(box),
    getBoxForPath: () => Effect.succeed(box),
    getBoxById: () => Effect.succeed(box),
    setSessionMetadata: () => Effect.void,
    antigravityProbe: (_box, { profileDirectory, paths }) =>
      Effect.sync(() => answerAntigravityProbe(profileDirectory, paths)),
    runCommand: (_box, input) =>
      Effect.sync(() => {
        const { status, signal, stdout, stderr } = NodeChildProcess.spawnSync(
          input.command,
          input.args,
          { cwd: input.cwd, input: input.stdin, encoding: "utf8" },
        );
        return {
          code: status,
          signal,
          stdout,
          stderr,
          stdoutTruncated: false,
          stderrTruncated: false,
          timedOut: false,
        };
      }),
    fsWrite: (_box, { path, content, mode }) =>
      Effect.sync(() => {
        // Another test may be running the same file.
        const made = `${path}.${NodeCrypto.randomUUID()}`;
        NodeFS.writeFileSync(made, content, { mode });
        NodeFS.renameSync(made, path);
        return { ok: true, size: Buffer.byteLength(content) };
      }),
  };
  return { box, manager: service as T4SessionBoxManager.T4SessionBoxManager["Service"] };
};

export interface MockAgentState {
  readonly boxId: string;
  readonly client: string;
  readonly publicKey: NodeCrypto.KeyObject;
  readonly fsRoot: string;
  readonly bootstraps: Array<RemoteBootstrapRequest>;
  readonly secretSyncs: Array<RemoteSecretsSyncRequest>;
  readonly snapshotExports: Array<RemoteSnapshotExportRequest>;
  readonly spawns: Array<{
    readonly procId: string;
    readonly command: string;
    readonly args: ReadonlyArray<string>;
    readonly cwd: string;
    readonly cgroup: string;
    readonly env?: Record<string, string>;
    readonly pty?: boolean;
  }>;
  readonly resizes: Array<{
    readonly procId: string;
    readonly cols: number;
    readonly rows: number;
  }>;
  readonly signals: Array<{ readonly procId: string; readonly signal: string }>;
  readonly probes: Array<{
    readonly profileDirectory: string;
    readonly paths: ReadonlyArray<unknown>;
  }>;
  readonly fsStatCalls: Array<string>;
  readonly fsListCalls: Array<string>;
  readonly fsReadCalls: Array<string>;
  readonly fsWriteCalls: Array<{
    readonly path: string;
    readonly size: number;
    readonly mode: string | null;
  }>;
  activeProcs: number;
  bootstrapped: boolean;
  bootId: string;
  uptimeMs: number;
  privateSync: boolean | undefined;
  codexLoginEqualAt: string | null;
  keepNullCodexLoginEqualAt: boolean;
  omitBootstrappedHealthFields: boolean;
  rejectWhenUnbootstrapped: boolean;
  healthCalls: number;
  failHealth: boolean;
  /** AI-960: an agent that hangs. Its port takes connections, and no request gets an answer. */
  hangs: boolean;
  /** AI-960: the agent on a busy machine. Every request waits this long for its answer. */
  answersAfterMs: number;
  snapshotTooLarge: boolean;
  /** AI-835: a box that cannot send its ~/private files in 10 seconds refuses the export. */
  refuseSnapshotForPrivate: boolean;
  snapshotPayloadText: string;
  failAuth: boolean;
  sendPingOnUpgrade: boolean;
  pongReceived: Array<string>;
  maxFsWriteBytes: number | null;
  failFsStatPaths: Set<string>;
  failFsListPaths: Set<string>;
  failFsReadPaths: Set<string>;
  fsReadDelayMs: number;
  /** Runs before each command; what it returns runs in its place. */
  beforeCommand: (
    command: string,
    args: ReadonlyArray<string>,
  ) => readonly [command: string, ...args: Array<string>] | void;
  /**
   * As on the real agent: output T3 does not read yet waits up to this size, the rest of the chunk
   * that crosses it is lost, and the command still ends well.
   */
  maxWaitingOutputBytes: number;
  /** How long T3 takes to start reading a command's output. */
  attachDelayMs: number;
  /** Every command that is over, as `<command> <cwd>`. */
  readonly commandsEnded: Array<string>;
  fsWriteErrorStatus: number | null;
  secretSyncErrorStatus: number | null;
  /** AI-839: what this machine's Docker and load say when T3 asks whether work still runs on it. */
  work: {
    /** With the labels Docker itself reports, not the answer T3 hopes for. */
    readonly containers?: ReadonlyArray<{
      readonly name: string;
      readonly labels?: Readonly<Record<string, string>>;
    }>;
    readonly dockerExit?: number;
    readonly load5?: number;
    /** `refused`: the agent cannot start the command. `cut`: it ended the command at its time limit. */
    readonly failure?: "refused" | "cut";
  };
}

export interface StartedMockSessionAgent {
  readonly url: string;
  readonly port: number;
  readonly state: MockAgentState;
  readonly writePrivateFile: (
    relPath: string,
    content: Buffer | string,
    opts?: { readonly mode?: number; readonly mtimeMs?: number },
  ) => string;
  readonly writeArtifactFile: (
    relPath: string,
    content: Buffer | string,
    opts?: { readonly mtimeMs?: number },
  ) => string;
  /**
   * One 10-second round of the real agent: files up to 16 MiB whose content is new since the last
   * round, the bundle or a `PUT /fs/write` land on mserv with their arrival time. Returns their paths.
   */
  readonly syncArtifacts: (mservHomeDir: string) => ReadonlyArray<string>;
  /**
   * What one 10-second round of the real agent posts from `~/private`: each file whose content is new
   * since the last round or the start bundle. The list of sent files is in RAM, so a reboot clears it.
   */
  readonly takeUnsentPrivate: () => ReadonlyArray<{
    readonly boxId: string;
    readonly relPath: string;
    readonly sha256: string;
    readonly contentB64: string;
    readonly mode: number;
    readonly mtimeMs: number;
  }>;
  readonly simulateReboot: (opts?: {
    readonly uptimeMs?: number;
    readonly rotateBootId?: boolean;
  }) => void;
  readonly close: () => Promise<void>;
}

/** Replaces each `from` with its `to` in bytes, so NUL-delimited git output survives. */
function rewriteBytes(
  input: Buffer,
  pairs: ReadonlyArray<readonly [from: string, to: string]>,
): Buffer {
  let text = input.toString("latin1");
  for (const [from, to] of pairs) {
    text = text.replaceAll(
      Buffer.from(from).toString("latin1"),
      Buffer.from(to).toString("latin1"),
    );
  }
  return Buffer.from(text, "latin1");
}

interface TrackedProc {
  readonly procId: string;
  readonly child: NodeChildProcess.ChildProcessWithoutNullStreams;
  readonly stdoutBacklog: Array<Buffer>;
  readonly stderrBacklog: Array<Buffer>;
  exited: { readonly code: number | null; readonly signal: NodeJS.Signals | null } | null;
  socket: NodeNet.Socket | null;
}

/** As the real agent does: a command and all it started. */
function signalGroup(child: NodeChildProcess.ChildProcess, signal: string): boolean {
  if (child.pid === undefined) return false;
  try {
    return process.kill(-child.pid, signal as NodeJS.Signals);
  } catch {
    return false;
  }
}

function readRequestBody(req: NodeHttp.IncomingMessage): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    const chunks: Array<Buffer> = [];
    req.on("data", (c: Buffer) => chunks.push(c));
    req.on("end", () => resolve(Buffer.concat(chunks)));
    req.on("error", reject);
  });
}

function mapPath(fsRoot: string, requestedPath: string): string {
  // If path already lies inside fsRoot (tests pass tmp paths), keep it directly; otherwise map under fsRoot.
  const normRoot = NodePath.resolve(fsRoot);
  const normReq = NodePath.resolve(requestedPath);
  if (normReq === normRoot || normReq.startsWith(`${normRoot}${NodePath.sep}`)) {
    return normReq;
  }
  const stripped = normReq.replace(/^\/+/, "");
  return NodePath.join(normRoot, stripped);
}

const MAX_SYNCED_ARTIFACT_BYTES = 16 * 1024 * 1024;

function listFiles(dir: string, prefix = ""): Array<string> {
  if (!NodeFS.existsSync(dir)) return [];
  return NodeFS.readdirSync(dir, { withFileTypes: true }).flatMap((entry) => {
    if (entry.name.startsWith(".")) return [];
    const rel = `${prefix}${entry.name}`;
    if (entry.isDirectory()) return listFiles(NodePath.join(dir, entry.name), `${rel}/`);
    return entry.isFile() ? [rel] : [];
  });
}

const sha256 = (data: Buffer): string => NodeCrypto.createHash("sha256").update(data).digest("hex");

function unpackPrivateBundleToDir(bundleB64: string, destDir: string): void {
  const archive = Buffer.from(bundleB64, "base64");
  NodeFS.mkdirSync(destDir, { recursive: true, mode: 0o700 });
  NodeFS.chmodSync(destDir, 0o700);
  const zst = NodeChildProcess.spawnSync("tar", ["--zstd", "-xf", "-", "-C", destDir], {
    input: archive,
    stdio: ["pipe", "ignore", "ignore"],
  });
  if (zst.status !== 0) {
    const gz = NodeChildProcess.spawnSync("tar", ["-xzf", "-", "-C", destDir], {
      input: archive,
      stdio: ["pipe", "ignore", "ignore"],
    });
    if (gz.status !== 0) {
      throw new Error(`failed to unpack privateBundleB64 (exit ${gz.status ?? -1})`);
    }
  }
  const tighten = (dir: string) => {
    NodeFS.chmodSync(dir, 0o700);
    for (const entry of NodeFS.readdirSync(dir, { withFileTypes: true })) {
      const full = NodePath.join(dir, entry.name);
      const st = NodeFS.lstatSync(full);
      if (st.isSymbolicLink()) continue;
      if (st.isDirectory()) {
        tighten(full);
      } else if (st.isFile()) {
        const mode = (st.mode & 0o100) !== 0 ? 0o700 : 0o600;
        NodeFS.chmodSync(full, mode);
      }
    }
  };
  tighten(destDir);
}

export interface MockSessionAgentOptions {
  readonly boxId: string;
  readonly client: string;
  readonly publicKey: NodeCrypto.KeyObject;
  readonly fsRoot: string;
  readonly sendPingOnUpgrade?: boolean;
  /** Initial bootstrap state (defaults to `false`, matching a freshly booted `t4-session-agent`). */
  readonly initialBootstrapped?: boolean;
  /** Initial uptimeMs returned by `/health` (defaults to `60_000` so reboots show uptime regression). */
  readonly initialUptimeMs?: number;
  /** Value returned for `privateSync` on `/health` (defaults to `true`; set `omitPrivateSync: true` for pre-bake AMI). */
  readonly privateSync?: boolean;
  /** When true, omits `privateSync` from `/health` to simulate a pre-bake AMI. */
  readonly omitPrivateSync?: boolean;
  /**
   * AI-823: paths as T3 names them, and where they really are on this box. A box has its own disk:
   * with these, a path T3 made on its own side is missing for a process here, as in production.
   */
  readonly pathView?: ReadonlyArray<readonly [server: string, box: string]>;
  /** AI-854: programs in this folder win over this computer's, such as a `git` that hangs. */
  readonly binDir?: string;
  /** When true, `/health` includes live spawned procs in `activeProcs` (additive with `state.activeProcs`). */
  readonly trackLiveProcs?: boolean;
  readonly onBeforeSnapshotExport?: (req: unknown) => Promise<void>;
  readonly onBootstrap?: (req: RemoteBootstrapRequest, fsRoot: string) => Promise<void> | void;
}

export async function startMockSessionAgent(
  input: MockSessionAgentOptions,
): Promise<StartedMockSessionAgent> {
  NodeFS.mkdirSync(input.fsRoot, { recursive: true });
  const initialBootstrapped = input.initialBootstrapped ?? false;
  const state: MockAgentState = {
    boxId: input.boxId,
    client: input.client,
    publicKey: input.publicKey,
    fsRoot: input.fsRoot,
    bootstraps: [],
    secretSyncs: [],
    snapshotExports: [],
    spawns: [],
    resizes: [],
    signals: [],
    probes: [],
    fsStatCalls: [],
    fsListCalls: [],
    fsReadCalls: [],
    fsWriteCalls: [],
    activeProcs: 0,
    bootstrapped: initialBootstrapped,
    bootId: NodeCrypto.randomUUID(),
    uptimeMs: input.initialUptimeMs ?? 60_000,
    privateSync: input.omitPrivateSync ? undefined : (input.privateSync ?? true),
    codexLoginEqualAt: initialBootstrapped ? DateTime.formatIso(DateTime.nowUnsafe()) : null,
    keepNullCodexLoginEqualAt: false,
    omitBootstrappedHealthFields: false,
    rejectWhenUnbootstrapped: false,
    healthCalls: 0,
    failHealth: false,
    hangs: false,
    answersAfterMs: 0,
    snapshotTooLarge: false,
    refuseSnapshotForPrivate: false,
    snapshotPayloadText: "mock-tar-zst-snapshot-contents",
    failAuth: false,
    sendPingOnUpgrade: input.sendPingOnUpgrade ?? false,
    pongReceived: [],
    maxFsWriteBytes: null,
    failFsStatPaths: new Set(),
    failFsListPaths: new Set(),
    failFsReadPaths: new Set(),
    fsReadDelayMs: 0,
    beforeCommand: () => {},
    maxWaitingOutputBytes: 4 * 1024 * 1024,
    attachDelayMs: 0,
    commandsEnded: [],
    fsWriteErrorStatus: null,
    secretSyncErrorStatus: null,
    work: {},
  };

  const artifactsDir = mapPath(input.fsRoot, "/home/max/artifacts");
  const sentArtifacts = new Map<string, string>();
  const privateDir = mapPath(state.fsRoot, "/home/max/private");
  const sentPrivate = new Map<string, string>();
  const takeUnsentPrivate: StartedMockSessionAgent["takeUnsentPrivate"] = () =>
    listFiles(privateDir).flatMap((relPath) => {
      const full = NodePath.join(privateDir, relPath);
      const bytes = NodeFS.readFileSync(full);
      const digest = sha256(bytes);
      if (sentPrivate.get(relPath) === digest) return [];
      sentPrivate.set(relPath, digest);
      const { mode, mtimeMs } = NodeFS.statSync(full);
      const contentB64 = bytes.toString("base64");
      return [
        { boxId: state.boxId, relPath, sha256: digest, contentB64, mode: mode & 0o777, mtimeMs },
      ];
    });
  const recordSentArtifact = (rel: string) => {
    const full = NodePath.join(artifactsDir, rel);
    if (NodeFS.statSync(full).size > MAX_SYNCED_ARTIFACT_BYTES) return;
    sentArtifacts.set(rel, sha256(NodeFS.readFileSync(full)));
  };

  const procs = new Map<string, TrackedProc>();
  const openSockets = new Set<NodeNet.Socket>();
  const toBox = input.pathView ?? [];
  const toServer = toBox.map(([server, box]) => [box, server] as const);
  const onBox = (text: string) =>
    toBox.reduce((value, [server, box]) => value.replaceAll(server, box), text);

  const checkAuth = (authHeader: string | undefined): boolean => {
    if (state.failAuth) return false;
    if (!authHeader || !authHeader.startsWith("Bearer ")) return false;
    const token = authHeader.slice("Bearer ".length).trim();
    const res = verifySessionBoxToken(token, {
      client: state.client,
      boxId: state.boxId,
      publicKey: state.publicKey,
    });
    return res.ok;
  };

  const server = NodeHttp.createServer(async (req, res) => {
    const sendJson = (status: number, body: unknown) => {
      const text = JSON.stringify(body);
      res.writeHead(status, {
        "Content-Type": "application/json",
        "Content-Length": Buffer.byteLength(text),
      });
      res.end(text);
    };

    if (state.hangs) return;
    if (state.answersAfterMs > 0) await NodeTimersPromises.setTimeout(state.answersAfterMs);
    if (!checkAuth(req.headers.authorization)) {
      sendJson(401, { error: "unauthorized" });
      return;
    }

    const parsedUrl = new URL(req.url ?? "/", "http://127.0.0.1");
    const pathname = parsedUrl.pathname;

    try {
      if (req.method === "GET" && pathname === "/health") {
        state.healthCalls += 1;
        if (state.failHealth) {
          sendJson(503, { error: "health_failed" });
          return;
        }
        const liveProcCount = input.trackLiveProcs
          ? [...procs.values()].filter((p) => p.exited === null).length
          : 0;
        sendJson(200, {
          ok: true,
          boxId: state.boxId,
          client: state.client,
          uptimeMs: state.uptimeMs,
          activeProcs: state.activeProcs + liveProcCount,
          splitProxyUp: true,
          codexLoginEqualAt: state.codexLoginEqualAt,
          spotReclaimAt: null,
          ...(state.omitBootstrappedHealthFields
            ? {}
            : { bootstrapped: state.bootstrapped, bootId: state.bootId }),
          ...(state.privateSync !== undefined ? { privateSync: state.privateSync } : {}),
        });
        return;
      }

      if (req.method === "POST" && pathname === "/bootstrap") {
        const raw = await readRequestBody(req);
        const body = JSON.parse(raw.toString("utf8")) as RemoteBootstrapRequest;
        state.bootstraps.push(body);
        state.bootstrapped = true;
        if (!state.keepNullCodexLoginEqualAt) {
          state.codexLoginEqualAt = DateTime.formatIso(DateTime.nowUnsafe());
        }
        if (body.privateBundleB64) {
          unpackPrivateBundleToDir(body.privateBundleB64, privateDir);
          takeUnsentPrivate();
        }
        if (body.artifactsBundleB64) {
          const archive = Buffer.from(body.artifactsBundleB64, "base64");
          NodeFS.mkdirSync(artifactsDir, { recursive: true });
          const untar = (flag: string) =>
            NodeChildProcess.spawnSync("tar", [flag, "-xf", "-", "-C", artifactsDir], {
              input: archive,
              stdio: ["pipe", "ignore", "ignore"],
            }).status;
          if (untar("--zstd") !== 0 && untar("-z") !== 0) {
            throw new Error("failed to unpack artifactsBundleB64");
          }
          for (const rel of listFiles(artifactsDir)) recordSentArtifact(rel);
        }
        if (input.onBootstrap) {
          await input.onBootstrap(body, state.fsRoot);
        }
        sendJson(200, {
          ok: true,
          secretsApplied: Object.keys(body.secrets ?? {}).length,
          hydratedSnapshot: Boolean(body.snapshotB64),
          restoredArtifacts: Boolean(body.artifactsBundleB64),
          restoredPrivate: Boolean(body.privateBundleB64),
        });
        return;
      }

      if (req.method === "POST" && pathname === "/secrets/sync") {
        if (state.rejectWhenUnbootstrapped && !state.bootstrapped) {
          sendJson(412, { error: "box_not_bootstrapped" });
          return;
        }
        const raw = await readRequestBody(req);
        const body = JSON.parse(raw.toString("utf8")) as RemoteSecretsSyncRequest;
        if (state.secretSyncErrorStatus !== null) {
          sendJson(state.secretSyncErrorStatus, {
            error: `secret_sync_${state.secretSyncErrorStatus}`,
          });
          return;
        }
        state.secretSyncs.push(body);
        sendJson(200, { ok: true, updated: 1, removed: 0 });
        return;
      }

      if (req.method === "POST" && pathname === "/proc/spawn") {
        if (!state.bootstrapped) {
          sendJson(412, { error: "box_not_bootstrapped" });
          return;
        }
        const raw = await readRequestBody(req);
        const body = JSON.parse(raw.toString("utf8")) as {
          command: string;
          args?: ReadonlyArray<string>;
          cwd?: string;
          env?: Record<string, string>;
          cgroup?: string;
          pty?: boolean;
        };
        const procId = `proc-${NodeCrypto.randomBytes(6).toString("hex")}`;
        const boxCwd = body.cwd === undefined ? undefined : onBox(body.cwd);
        // The real agent refuses a missing cwd; older tests rely on this mock making it.
        if (input.pathView !== undefined && boxCwd !== undefined && !NodeFS.existsSync(boxCwd)) {
          sendJson(400, { error: `invalid cwd: ${body.cwd}` });
          return;
        }
        const mappedCwd =
          input.pathView !== undefined && boxCwd !== undefined
            ? boxCwd
            : body.cwd
              ? mapPath(state.fsRoot, body.cwd)
              : state.fsRoot;
        NodeFS.mkdirSync(mappedCwd, { recursive: true });
        state.spawns.push({
          procId,
          command: body.command,
          args: body.args ?? [],
          cwd: body.cwd ?? state.fsRoot,
          cgroup: body.cgroup ?? "work",
          ...(body.env ? { env: body.env } : {}),
          ...(body.pty !== undefined ? { pty: body.pty } : {}),
        });
        const boxEnv = Object.fromEntries(
          Object.entries(body.env ?? {}).map(([name, value]) => [name, onBox(value)]),
        );
        // A box has a `/tmp` of its own: a file made in the server's is not there.
        if (input.pathView !== undefined) {
          boxEnv["TMPDIR"] = NodePath.join(state.fsRoot, "tmp");
          NodeFS.mkdirSync(boxEnv["TMPDIR"], { recursive: true });
        }
        if (input.binDir !== undefined) {
          boxEnv["PATH"] = `${input.binDir}:${process.env["PATH"] ?? ""}`;
        }
        let args = (body.args ?? []).map(onBox);
        if (args.some((arg) => arg.includes("/proc/loadavg"))) {
          const { containers = [], dockerExit = 0, load5 = 0, failure } = state.work;
          if (failure === "refused") {
            sendJson(500, { error: "spawn_failed" });
            return;
          }
          // The command itself runs for real, against this box's Docker and load, not this computer's.
          const machineDir = NodePath.join(state.fsRoot, "mock-machine");
          NodeFS.mkdirSync(machineDir, { recursive: true });
          const loadFile = NodePath.join(machineDir, "loadavg");
          NodeFS.writeFileSync(loadFile, `0.00 ${load5.toFixed(2)} 0.00 1/100 4242\n`);
          const format = /--format '([^']*)'/.exec(args.join(" "))?.[1] ?? "";
          const lines = containers.map(
            ({ name, labels = {} }) =>
              `${format
                .replaceAll("{{.Names}}", name)
                .replaceAll(
                  /\{\{\.Label "([^"]*)"\}\}/g,
                  (_, label: string) => labels[label] ?? "",
                )}\n`,
          );
          NodeFS.writeFileSync(
            NodePath.join(machineDir, "docker"),
            `#!/bin/sh\ncat <<'END'\n${lines.join("")}END\nexit ${dockerExit}\n`,
            { mode: 0o755 },
          );
          boxEnv["PATH"] = `${machineDir}:${process.env["PATH"] ?? ""}`;
          args =
            failure === "cut"
              ? ["-c", "kill -TERM $$"]
              : args.map((arg) => arg.replace("/proc/loadavg", loadFile));
        }
        // What the file routes cannot read, a command cannot read either.
        const unreadable = [...state.failFsListPaths, ...state.failFsReadPaths]
          .map((path) => mapPath(state.fsRoot, path))
          .filter((path) => NodeFS.existsSync(path))
          .map((path) => ({ path, mode: NodeFS.statSync(path).mode & 0o777 }));
        for (const { path } of unreadable) NodeFS.chmodSync(path, 0);
        const [command, ...commandArgs] = state.beforeCommand(body.command, args) ?? [
          body.command,
          ...args,
        ];
        const child = NodeChildProcess.spawn(command, commandArgs, {
          cwd: mappedCwd,
          env: { ...process.env, ...boxEnv },
          stdio: ["pipe", "pipe", "pipe"],
          detached: true,
        });
        const tracked: TrackedProc = {
          procId,
          child,
          stdoutBacklog: [],
          stderrBacklog: [],
          exited: null,
          socket: null,
        };
        procs.set(procId, tracked);
        // As on the real agent: a command may end before it has read its input.
        child.stdin.on("error", () => {});

        // Held until the process ends, so no chunk border can cut a path in two.
        const heldStdout: Array<Buffer> = [];
        let waitingBytes = 0;
        child.stdout.on("data", (chunk: Buffer) => {
          if (toBox.length > 0) {
            heldStdout.push(chunk);
            return;
          }
          if (tracked.socket && !tracked.socket.destroyed) {
            tracked.socket.write(encodeStdioFrame(STDIO_FRAME_TYPE.STDOUT, chunk));
            return;
          }
          const room = state.maxWaitingOutputBytes - waitingBytes;
          if (room > 0) tracked.stdoutBacklog.push(chunk.subarray(0, room));
          waitingBytes += chunk.byteLength;
          if (waitingBytes >= state.maxWaitingOutputBytes) child.stdout.pause();
        });
        child.stderr.on("data", (chunk: Buffer) => {
          if (tracked.socket && !tracked.socket.destroyed) {
            tracked.socket.write(encodeStdioFrame(STDIO_FRAME_TYPE.STDERR, chunk));
          } else {
            tracked.stderrBacklog.push(chunk);
          }
        });
        child.on("close", (code, signal) => {
          for (const { path, mode } of unreadable) NodeFS.chmodSync(path, mode);
          state.commandsEnded.push(`${body.command} ${body.cwd}`);
          if (heldStdout.length > 0) {
            const output = rewriteBytes(Buffer.concat(heldStdout), toServer);
            if (tracked.socket && !tracked.socket.destroyed) {
              tracked.socket.write(encodeStdioFrame(STDIO_FRAME_TYPE.STDOUT, output));
            } else {
              tracked.stdoutBacklog.push(output);
            }
          }
          tracked.exited = { code, signal };
          if (tracked.socket && !tracked.socket.destroyed) {
            tracked.socket.write(
              encodeStdioFrame(STDIO_FRAME_TYPE.EXIT, JSON.stringify({ code, signal })),
            );
            tracked.socket.end();
          }
        });
        child.on("error", (err) => {
          tracked.exited = { code: 127, signal: null };
          const msg = Buffer.from(err.message, "utf8");
          if (tracked.socket && !tracked.socket.destroyed) {
            tracked.socket.write(encodeStdioFrame(STDIO_FRAME_TYPE.STDERR, msg));
            tracked.socket.write(
              encodeStdioFrame(STDIO_FRAME_TYPE.EXIT, JSON.stringify({ code: 127, signal: null })),
            );
            tracked.socket.end();
          } else {
            tracked.stderrBacklog.push(msg);
          }
        });

        sendJson(200, { procId, pid: child.pid ?? 99999 });
        return;
      }

      if (req.method === "POST" && pathname === "/proc/signal") {
        const raw = await readRequestBody(req);
        const body = JSON.parse(raw.toString("utf8")) as { procId: string; signal: string };
        state.signals.push(body);
        const tracked = procs.get(body.procId);
        let delivered = false;
        if (tracked && tracked.exited === null) {
          delivered = signalGroup(tracked.child, body.signal);
        }
        sendJson(200, { ok: true, delivered });
        return;
      }

      if (pathname.startsWith("/fs/")) {
        const target = parsedUrl.searchParams.get("path") ?? "";
        if (!target || target.startsWith("/run/t4-secrets")) {
          sendJson(403, { error: "forbidden_path" });
          return;
        }
        const localPath = mapPath(state.fsRoot, target);
        if (req.method === "GET" && pathname === "/fs/stat") {
          state.fsStatCalls.push(target);
          if (state.failFsStatPaths.has(target)) {
            sendJson(500, { error: "stat_failed" });
            return;
          }
          if (!NodeFS.existsSync(localPath)) {
            sendJson(200, { exists: false });
            return;
          }
          const st = NodeFS.statSync(localPath);
          sendJson(200, {
            exists: true,
            type: st.isDirectory() ? "dir" : st.isFile() ? "file" : "other",
            size: st.size,
            mtimeMs: Math.trunc(st.mtimeMs),
            mode: st.mode & 0o777,
            realPath: target,
          });
          return;
        }
        if (req.method === "GET" && pathname === "/fs/list") {
          state.fsListCalls.push(target);
          if (state.failFsListPaths.has(target)) {
            sendJson(500, { error: "list_failed" });
            return;
          }
          if (!NodeFS.existsSync(localPath)) {
            sendJson(200, { entries: [] });
            return;
          }
          const entries = NodeFS.readdirSync(localPath, { withFileTypes: true }).map((entry) => {
            const full = NodePath.join(localPath, entry.name);
            const st = NodeFS.lstatSync(full);
            return {
              name: entry.name,
              type: entry.isDirectory()
                ? "dir"
                : entry.isFile()
                  ? "file"
                  : entry.isSymbolicLink()
                    ? "symlink"
                    : "other",
              size: st.size,
              mtimeMs: Math.trunc(st.mtimeMs),
            };
          });
          sendJson(200, { entries });
          return;
        }
        if (req.method === "GET" && pathname === "/fs/read") {
          state.fsReadCalls.push(target);
          if (state.fsReadDelayMs > 0) {
            // oxlint-disable-next-line effecttsgo/global-timers -- mock server simulated slow /fs/read latency
            await new Promise((r) => setTimeout(r, state.fsReadDelayMs));
          }
          if (state.failFsReadPaths.has(target)) {
            sendJson(500, { error: "read_failed" });
            return;
          }
          if (!NodeFS.existsSync(localPath)) {
            sendJson(404, { error: "not_found" });
            return;
          }
          const fullBytes = NodeFS.readFileSync(localPath);
          const st = NodeFS.statSync(localPath);
          const offset = Number.parseInt(parsedUrl.searchParams.get("offset") ?? "0", 10) || 0;
          const maxBytes =
            Number.parseInt(parsedUrl.searchParams.get("maxBytes") ?? "1048576", 10) || 1048576;
          const slice = fullBytes.subarray(offset, offset + maxBytes);
          const truncated = offset + slice.byteLength < fullBytes.byteLength;
          res.writeHead(200, {
            "Content-Type": "application/octet-stream",
            "Content-Length": slice.byteLength,
            "X-File-Size": String(fullBytes.byteLength),
            "X-Mtime-Ms": String(Math.trunc(st.mtimeMs)),
            "X-Real-Path": target,
            "X-Truncated": truncated ? "1" : "0",
          });
          res.end(slice);
          return;
        }
        if (req.method === "PUT" && pathname === "/fs/write") {
          const contentLength = Number.parseInt(String(req.headers["content-length"] ?? ""), 10);
          if (
            state.maxFsWriteBytes !== null &&
            Number.isFinite(contentLength) &&
            contentLength > state.maxFsWriteBytes
          ) {
            // Simulate an older Session Box AMI rejecting >64 MiB with 413 and closing connection.
            const text = JSON.stringify({ error: "file_too_large" });
            res.writeHead(413, {
              "Content-Type": "application/json",
              "Content-Length": Buffer.byteLength(text),
              Connection: "close",
            });
            res.end(text, () => {
              req.socket?.end();
            });
            return;
          }
          const body = await readRequestBody(req);
          if (state.maxFsWriteBytes !== null && body.byteLength > state.maxFsWriteBytes) {
            sendJson(413, { error: "file_too_large" });
            return;
          }
          if (state.fsWriteErrorStatus !== null) {
            sendJson(state.fsWriteErrorStatus, { error: `fs_write_${state.fsWriteErrorStatus}` });
            return;
          }
          NodeFS.mkdirSync(NodePath.dirname(localPath), { recursive: true });
          NodeFS.writeFileSync(localPath, body);
          if (localPath.startsWith(`${artifactsDir}${NodePath.sep}`)) {
            recordSentArtifact(NodePath.relative(artifactsDir, localPath));
          }
          state.fsWriteCalls.push({
            path: target,
            size: body.byteLength,
            mode: parsedUrl.searchParams.get("mode"),
          });
          sendJson(200, { ok: true, size: body.byteLength });
          return;
        }
        if (req.method === "DELETE" && pathname === "/fs/rm") {
          const existed = NodeFS.existsSync(localPath);
          if (existed) {
            const recursive = parsedUrl.searchParams.get("recursive") === "1";
            NodeFS.rmSync(localPath, { recursive, force: true });
          }
          sendJson(200, { ok: true, existed });
          return;
        }
      }

      if (req.method === "POST" && pathname === "/antigravity/probe") {
        const raw = await readRequestBody(req);
        const body = JSON.parse(raw.toString("utf8")) as {
          profileDirectory: string;
          paths: ReadonlyArray<RemoteAntigravityProbePath>;
        };
        state.probes.push(body);
        const base = mapPath(state.fsRoot, body.profileDirectory);
        const results = answerAntigravityProbe(base, body.paths);
        sendJson(200, { results });
        return;
      }

      if (req.method === "POST" && pathname === "/snapshot/export") {
        const raw = await readRequestBody(req);
        const body = JSON.parse(raw.toString("utf8")) as RemoteSnapshotExportRequest;
        if (state.rejectWhenUnbootstrapped && !state.bootstrapped) {
          sendJson(412, { error: "box_not_bootstrapped" });
          return;
        }
        state.snapshotExports.push(body);
        if (input.onBeforeSnapshotExport !== undefined) {
          await input.onBeforeSnapshotExport(body);
        }
        if (state.refuseSnapshotForPrivate) {
          sendJson(503, { error: "private sync flush incomplete before snapshot export" });
          return;
        }
        if (state.snapshotTooLarge) {
          sendJson(413, {
            error: "snapshot_too_large",
            totalBytes: (body.maxBytes ?? 524_288_000) + 100_000_000,
            maxBytes: body.maxBytes ?? 524_288_000,
            offenders: [{ path: "huge-dump.bin", sizeBytes: 600_000_000 }],
          });
          return;
        }
        const archive = Buffer.from(state.snapshotPayloadText, "utf8");
        sendJson(200, {
          ok: true,
          sha256: sha256(archive),
          sizeBytes: archive.byteLength,
          createdAt: DateTime.formatIso(DateTime.nowUnsafe()),
          archiveB64: archive.toString("base64"),
        });
        return;
      }

      if (req.method === "POST" && pathname === "/media/collect") {
        const raw = await readRequestBody(req);
        const body = JSON.parse(raw.toString("utf8")) as { paths: ReadonlyArray<string> };
        const files = [];
        for (const p of body.paths) {
          const base = NodePath.basename(p);
          if (/secret|token|\.env|auth\.json/i.test(base)) continue;
          const localPath = mapPath(state.fsRoot, p);
          if (!NodeFS.existsSync(localPath)) continue;
          const bytes = NodeFS.readFileSync(localPath);
          files.push({
            sourcePath: p,
            fileName: base,
            sha256: NodeCrypto.createHash("sha256").update(bytes).digest("hex"),
            size: bytes.byteLength,
            contentB64: bytes.toString("base64"),
          });
        }
        sendJson(200, { files });
        return;
      }

      sendJson(404, { error: "not_found" });
    } catch (err) {
      sendJson(500, { error: err instanceof Error ? err.message : String(err) });
    }
  });

  const attach = (req: NodeHttp.IncomingMessage, socket: NodeNet.Socket, head: Buffer) => {
    openSockets.add(socket);
    socket.on("close", () => openSockets.delete(socket));
    // T3 may hang up before the command has ended, and its end is still written.
    socket.on("error", () => {});

    if (!checkAuth(req.headers.authorization)) {
      socket.write("HTTP/1.1 401 Unauthorized\r\n\r\n");
      socket.destroy();
      return;
    }
    const parsedUrl = new URL(req.url ?? "/", "http://127.0.0.1");
    const procId = parsedUrl.searchParams.get("id") ?? "";
    const tracked = procs.get(procId);
    if (
      parsedUrl.pathname !== "/proc/stdio" ||
      String(req.headers.upgrade ?? "").toLowerCase() !== "t4-stdio/1" ||
      !tracked
    ) {
      socket.write("HTTP/1.1 400 Bad Request\r\n\r\n");
      socket.destroy();
      return;
    }

    socket.write(
      "HTTP/1.1 101 Switching Protocols\r\nUpgrade: t4-stdio/1\r\nConnection: Upgrade\r\n\r\n",
    );
    tracked.socket = socket;

    if (state.sendPingOnUpgrade) {
      socket.write(encodeStdioFrame(STDIO_FRAME_TYPE.PING, "hb-1"));
    }

    for (const chunk of tracked.stdoutBacklog.splice(0, tracked.stdoutBacklog.length)) {
      socket.write(encodeStdioFrame(STDIO_FRAME_TYPE.STDOUT, chunk));
    }
    for (const chunk of tracked.stderrBacklog.splice(0, tracked.stderrBacklog.length)) {
      socket.write(encodeStdioFrame(STDIO_FRAME_TYPE.STDERR, chunk));
    }
    tracked.child.stdout.resume();
    if (tracked.exited !== null) {
      socket.write(encodeStdioFrame(STDIO_FRAME_TYPE.EXIT, JSON.stringify(tracked.exited)));
      socket.end();
      return;
    }

    const decoder = new StdioFrameDecoder();
    const handleBytes = (buf: Buffer) => {
      for (const frame of decoder.push(buf)) {
        switch (frame.type) {
          case STDIO_FRAME_TYPE.STDIN:
            if (!tracked.child.stdin.destroyed) {
              tracked.child.stdin.write(rewriteBytes(frame.payload, toBox));
            }
            break;
          case STDIO_FRAME_TYPE.STDIN_EOF:
            if (!tracked.child.stdin.destroyed) tracked.child.stdin.end();
            break;
          case STDIO_FRAME_TYPE.SIGNAL: {
            const sig = frame.payload.toString("utf8").trim() || "SIGTERM";
            state.signals.push({ procId, signal: sig });
            if (tracked.exited === null) signalGroup(tracked.child, sig);
            break;
          }
          case STDIO_FRAME_TYPE.RESIZE: {
            try {
              const parsed = JSON.parse(frame.payload.toString("utf8")) as {
                cols: number;
                rows: number;
              };
              state.resizes.push({ procId, cols: parsed.cols, rows: parsed.rows });
            } catch {
              // Ignore malformed resize.
            }
            break;
          }
          case STDIO_FRAME_TYPE.PONG:
            state.pongReceived.push(frame.payload.toString("utf8"));
            break;
          default:
            break;
        }
      }
    };

    socket.on("data", handleBytes);
    if (head.byteLength > 0) handleBytes(head);
  };
  server.on("upgrade", (req, socket: NodeNet.Socket, head) => {
    if (state.attachDelayMs === 0) attach(req, socket, head);
    else
      void NodeTimersPromises.setTimeout(state.attachDelayMs).then(() => attach(req, socket, head));
  });

  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address() as NodeNet.AddressInfo;
  return {
    url: `http://127.0.0.1:${address.port}`,
    port: address.port,
    state,
    writePrivateFile: (relPath, content, opts) => {
      const fullPath = NodePath.join(privateDir, relPath);
      NodeFS.mkdirSync(NodePath.dirname(fullPath), { recursive: true, mode: 0o700 });
      const fileMode = opts?.mode ?? 0o600;
      NodeFS.writeFileSync(fullPath, content, { mode: fileMode });
      NodeFS.chmodSync(fullPath, fileMode);
      if (opts?.mtimeMs !== undefined) {
        const sec = opts.mtimeMs / 1000;
        NodeFS.utimesSync(fullPath, sec, sec);
      }
      return fullPath;
    },
    writeArtifactFile: (relPath, content, opts) => {
      const fullPath = NodePath.join(artifactsDir, relPath);
      NodeFS.mkdirSync(NodePath.dirname(fullPath), { recursive: true });
      NodeFS.writeFileSync(fullPath, content);
      if (opts?.mtimeMs !== undefined) {
        NodeFS.utimesSync(fullPath, opts.mtimeMs / 1000, opts.mtimeMs / 1000);
      }
      return fullPath;
    },
    syncArtifacts: (mservHomeDir) =>
      listFiles(artifactsDir).filter((rel) => {
        const full = NodePath.join(artifactsDir, rel);
        if (NodeFS.statSync(full).size > MAX_SYNCED_ARTIFACT_BYTES) return false;
        const digest = sha256(NodeFS.readFileSync(full));
        if (sentArtifacts.get(rel) === digest) return false;
        sentArtifacts.set(rel, digest);
        const dest = NodePath.join(mservHomeDir, "artifacts", rel);
        NodeFS.mkdirSync(NodePath.dirname(dest), { recursive: true });
        NodeFS.writeFileSync(dest, NodeFS.readFileSync(full));
        return true;
      }),
    takeUnsentPrivate,
    simulateReboot: (opts) => {
      sentPrivate.clear();
      state.bootstrapped = false;
      state.codexLoginEqualAt = null;
      if (opts?.rotateBootId !== false) {
        state.bootId = NodeCrypto.randomUUID();
      }
      state.uptimeMs = opts?.uptimeMs ?? 100;
      // Simulate tmpfs/ephemeral `/tmp/t3-attachments` loss across kernel reboot while EBS stays intact.
      const ephemeralAttachDir = NodePath.join(state.fsRoot, "tmp", "t3-attachments");
      NodeFS.rmSync(ephemeralAttachDir, { recursive: true, force: true });
    },
    close: async () => {
      for (const tracked of procs.values()) {
        if (tracked.exited === null) {
          signalGroup(tracked.child, "SIGKILL");
        }
      }
      for (const sock of openSockets) sock.destroy();
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

export type MockRelayConnectAction =
  | { readonly rejectStatusLine: string }
  | { readonly closeImmediately: true }
  | { readonly targetHost?: string; readonly targetPort?: number }
  | null
  | undefined;

/** Real local HTTP `CONNECT` proxy for testing relay tunnel transport (`t4-relay-link-<c>:7050`). */
export async function startMockRelayConnectProxy(options?: {
  readonly onConnect?: (req: NodeHttp.IncomingMessage, attempt: number) => MockRelayConnectAction;
}): Promise<{
  readonly url: string;
  readonly connectCount: () => number;
  readonly close: () => Promise<void>;
}> {
  let connects = 0;
  const openSockets = new Set<NodeStream.Duplex>();
  const server = NodeHttp.createServer((_req, res) => {
    res.writeHead(405);
    res.end();
  });
  server.on("connect", (req, clientSocket, head) => {
    connects += 1;
    const attempt = connects;
    openSockets.add(clientSocket);
    clientSocket.on("close", () => openSockets.delete(clientSocket));

    const action = options?.onConnect?.(req, attempt);
    if (action && "rejectStatusLine" in action) {
      clientSocket.end(`${action.rejectStatusLine}\r\nConnection: close\r\n\r\n`);
      return;
    }
    if (action && "closeImmediately" in action) {
      clientSocket.destroy();
      return;
    }

    const [host, portStr] = (req.url ?? "").split(":");
    const targetHost =
      action && "targetHost" in action && action.targetHost
        ? action.targetHost
        : host || "127.0.0.1";
    const targetPort =
      action && "targetPort" in action && action.targetPort !== undefined
        ? action.targetPort
        : Number.parseInt(portStr ?? "7051", 10);
    const upstream = NodeNet.connect(targetPort, targetHost, () => {
      clientSocket.write("HTTP/1.1 200 Connection Established\r\n\r\n");
      if (head.byteLength > 0) upstream.write(head);
      upstream.pipe(clientSocket);
      clientSocket.pipe(upstream);
    });
    openSockets.add(upstream);
    upstream.on("close", () => {
      openSockets.delete(upstream);
      clientSocket.destroy();
    });
    clientSocket.on("close", () => upstream.destroy());
    upstream.on("error", () => clientSocket.destroy());
    clientSocket.on("error", () => upstream.destroy());
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const address = server.address() as NodeNet.AddressInfo;
  return {
    url: `http://127.0.0.1:${address.port}`,
    connectCount: () => connects,
    close: async () => {
      for (const sock of openSockets) sock.destroy();
      openSockets.clear();
      server.closeAllConnections();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

/** A file as a box sends it with `/api/t4/internal/file-sync`. */
export const boxFile = (
  area: "artifacts" | "private",
  relPath: string,
  text: string,
  more: {
    readonly mode?: number;
    readonly mtimeMs?: number;
    readonly fromBefore?: boolean;
  } = {},
) => {
  const bytes = Buffer.from(text);
  return { area, relPath, size: bytes.byteLength, sha256: sha256(bytes), bytes, ...more };
};

/** The same file when the box only asks whether mserv needs it. */
export const withoutBytes = (file: ReturnType<typeof boxFile>) => ({ ...file, bytes: null });
