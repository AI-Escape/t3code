// oxlint-disable effecttsgo/node-builtin-import -- low-level TCP/HTTP CONNECT/Upgrade t4-stdio/1 binary framing transport.
// oxlint-disable effecttsgo/global-timers -- socket handshake and remote command kill deadlines.
/**
 * t4 fork (AI-770): Remote Session Box transport (`t4-session-agent` `:7051`) over direct TCP
 * or HTTP `CONNECT` relay with Ed25519 JWT auth and `Upgrade: t4-stdio/1` framed streaming.
 */
import * as NodeCrypto from "node:crypto";
import * as NodeEvents from "node:events";
import * as NodeFS from "node:fs";
import * as NodeHttp from "node:http";
import * as NodeNet from "node:net";
import * as NodeStream from "node:stream";

import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as PlatformError from "effect/PlatformError";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Sink from "effect/Sink";
import * as Stream from "effect/Stream";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as PtyAdapter from "@t3tools/shared/PtyAdapter";

import { signSessionBoxToken } from "./sessionBoxAuth.ts";

const DEFAULT_SESSION_AGENT_PORT = 7051;
const DEFAULT_HTTP_TIMEOUT_MS = 30_000;
const DEFAULT_FS_WRITE_IDLE_TIMEOUT_MS = 60_000;
const STDIO_TCP_KEEPALIVE_MS = 15_000;
const MAX_FRAME_BYTES = 32 * 1024 * 1024;
const MAX_UPGRADE_HEADER_BYTES = 64 * 1024;

export const STDIO_FRAME_TYPE = {
  STDIN: 0x01,
  STDOUT: 0x02,
  STDERR: 0x03,
  SIGNAL: 0x04,
  RESIZE: 0x05,
  STDIN_EOF: 0x06,
  EXIT: 0x07,
  PING: 0x08,
  PONG: 0x09,
} as const;

export type StdioFrameType = (typeof STDIO_FRAME_TYPE)[keyof typeof STDIO_FRAME_TYPE];

export interface StdioFrame {
  readonly type: number;
  readonly payload: Buffer;
}

export function encodeStdioFrame(type: number, payload?: Buffer | Uint8Array | string): Buffer {
  const body =
    payload === undefined
      ? Buffer.alloc(0)
      : typeof payload === "string"
        ? Buffer.from(payload, "utf8")
        : Buffer.isBuffer(payload)
          ? payload
          : Buffer.from(payload.buffer, payload.byteOffset, payload.byteLength);
  const frame = Buffer.allocUnsafe(5 + body.byteLength);
  frame[0] = type & 0xff;
  frame.writeUInt32BE(body.byteLength, 1);
  if (body.byteLength > 0) {
    body.copy(frame, 5);
  }
  return frame;
}

/** Incremental 5-byte length-prefixed binary frame decoder for `Upgrade: t4-stdio/1`. */
export class StdioFrameDecoder {
  private buffer: Buffer = Buffer.alloc(0);

  push(chunk: Buffer | Uint8Array): Array<StdioFrame> {
    if (chunk.byteLength === 0) return [];
    const incoming = Buffer.isBuffer(chunk)
      ? chunk
      : Buffer.from(chunk.buffer, chunk.byteOffset, chunk.byteLength);
    this.buffer = this.buffer.byteLength === 0 ? incoming : Buffer.concat([this.buffer, incoming]);
    const frames: Array<StdioFrame> = [];
    let offset = 0;
    while (this.buffer.byteLength - offset >= 5) {
      const type = this.buffer[offset]!;
      const length = this.buffer.readUInt32BE(offset + 1);
      if (length > MAX_FRAME_BYTES) {
        throw new Error(`t4-stdio/1 frame length ${length} exceeds limit ${MAX_FRAME_BYTES}`);
      }
      if (this.buffer.byteLength - offset < 5 + length) {
        break;
      }
      const payload = Buffer.from(this.buffer.subarray(offset + 5, offset + 5 + length));
      frames.push({ type, payload });
      offset += 5 + length;
    }
    if (offset > 0) {
      this.buffer =
        offset === this.buffer.byteLength
          ? Buffer.alloc(0)
          : Buffer.from(this.buffer.subarray(offset));
    }
    return frames;
  }
}

function hasTransientConnectCauseCode(cause: unknown, depth = 0): boolean {
  if (depth >= 4 || cause === null || cause === undefined || typeof cause !== "object") {
    return false;
  }
  const obj = cause as {
    readonly code?: unknown;
    readonly errors?: unknown;
    readonly cause?: unknown;
  };
  if (obj.code === "ECONNREFUSED" || obj.code === "ECONNRESET" || obj.code === "ETIMEDOUT") {
    return true;
  }
  if (Array.isArray(obj.errors)) {
    for (const inner of obj.errors) {
      if (hasTransientConnectCauseCode(inner, depth + 1)) {
        return true;
      }
    }
  }
  if (obj.cause !== undefined && obj.cause !== cause) {
    return hasTransientConnectCauseCode(obj.cause, depth + 1);
  }
  return false;
}

function isTransientRelayConnectDetail(
  status: number | undefined,
  reason: string,
  cause: unknown,
): boolean {
  if (status !== undefined) {
    return status === 502 || status === 504;
  }
  if (
    /Relay CONNECT rejected with 'HTTP\/\d+\.\d+\s+(?:502|504)\b/i.test(reason) ||
    /Relay CONNECT timeout\b/i.test(reason) ||
    /Connect timeout to\b/i.test(reason) ||
    /Relay socket closed before CONNECT completed/i.test(reason) ||
    /\b(?:ECONNREFUSED|ECONNRESET|ETIMEDOUT)\b/i.test(reason)
  ) {
    return true;
  }
  return hasTransientConnectCauseCode(cause);
}

export class RemoteSessionTransportError extends Schema.TaggedError<RemoteSessionTransportError>()(
  "RemoteSessionTransportError",
  {
    operation: Schema.String,
    boxId: Schema.String,
    status: Schema.optional(Schema.Number),
    reason: Schema.String,
    /** How long the box held an open connection without a word, when that is how the request failed (AI-960). */
    unansweredMs: Schema.optional(Schema.Number),
    cause: Schema.optional(Schema.Defect()),
  },
) {
  get isBoxNotBootstrapped(): boolean {
    return this.status === 412 && this.reason.toLowerCase().includes("box_not_bootstrapped");
  }

  get isTransientRelayConnect(): boolean {
    return isTransientRelayConnectDetail(this.status, this.reason, this.cause);
  }

  override get message(): string {
    const statusSuffix = this.status !== undefined ? ` (HTTP ${this.status})` : "";
    return `Session box '${this.boxId}' ${this.operation} failed${statusSuffix}: ${this.reason}`;
  }
}

export function isBoxNotBootstrappedError(error: unknown): boolean {
  const isRemoteTransportError = Schema.is(RemoteSessionTransportError);
  const seen = new Set<unknown>();
  let current: unknown = error;
  for (let depth = 0; depth < 8 && current !== null && current !== undefined; depth += 1) {
    if (seen.has(current)) return false;
    seen.add(current);
    if (isRemoteTransportError(current) && current.isBoxNotBootstrapped) {
      return true;
    }
    if (typeof current !== "object") return false;
    const obj = current as {
      readonly _tag?: unknown;
      readonly status?: unknown;
      readonly reason?: unknown;
      readonly cause?: unknown;
    };
    if (
      obj._tag === "RemoteSessionTransportError" &&
      obj.status === 412 &&
      typeof obj.reason === "string" &&
      obj.reason.toLowerCase().includes("box_not_bootstrapped")
    ) {
      return true;
    }
    if (
      typeof obj.reason === "object" &&
      obj.reason !== null &&
      "cause" in obj.reason &&
      (obj.reason as { readonly cause?: unknown }).cause !== undefined
    ) {
      current = (obj.reason as { readonly cause?: unknown }).cause;
      continue;
    }
    if (obj.cause !== undefined) {
      current = obj.cause;
      continue;
    }
    return false;
  }
  return false;
}

export function isTransientRelayConnectError(error: unknown): boolean {
  const isRemoteTransportError = Schema.is(RemoteSessionTransportError);
  const seen = new Set<unknown>();
  let current: unknown = error;
  for (let depth = 0; depth < 8 && current !== null && current !== undefined; depth += 1) {
    if (seen.has(current)) return false;
    seen.add(current);
    if (isRemoteTransportError(current) && current.isTransientRelayConnect) {
      return true;
    }
    if (typeof current !== "object") return false;
    const obj = current as {
      readonly _tag?: unknown;
      readonly status?: unknown;
      readonly reason?: unknown;
      readonly cause?: unknown;
    };
    if (
      obj._tag === "RemoteSessionTransportError" &&
      typeof obj.reason === "string" &&
      isTransientRelayConnectDetail(
        typeof obj.status === "number" ? obj.status : undefined,
        obj.reason,
        obj.cause,
      )
    ) {
      return true;
    }
    if (
      typeof obj.reason === "object" &&
      obj.reason !== null &&
      "cause" in obj.reason &&
      (obj.reason as { readonly cause?: unknown }).cause !== undefined
    ) {
      current = (obj.reason as { readonly cause?: unknown }).cause;
      continue;
    }
    if (obj.cause !== undefined) {
      current = obj.cause;
      continue;
    }
    return false;
  }
  return false;
}

export interface SessionBoxTarget {
  readonly boxId: string;
  readonly client: string;
  readonly privateIp: string | null;
  readonly directEndpoint: string | null;
  readonly relayProxyUrl: string | null;
  readonly privateKey: NodeCrypto.KeyLike;
  readonly agentPort?: number;
}

export type RemoteCgroup = "ai-cli" | "work";

export interface RemoteProcSpawnRequest {
  readonly command: string;
  readonly args: ReadonlyArray<string>;
  readonly cwd: string;
  readonly env?: Record<string, string>;
  readonly cgroup: RemoteCgroup;
  readonly timeoutMs?: number;
  readonly pty?: boolean;
  readonly cols?: number;
  readonly rows?: number;
  readonly startSuspended?: boolean;
}

export interface RemoteProcSpawnResponse {
  readonly procId: string;
  readonly pid: number;
}

export interface RemoteHealthResponse {
  readonly ok: boolean;
  readonly boxId: string;
  readonly client: string;
  readonly uptimeMs: number;
  readonly load1?: number;
  readonly memAvailMb?: number;
  readonly diskAvailGb?: number;
  readonly activeProcs: number;
  readonly aiCliDrops?: number;
  readonly splitProxyUp?: boolean;
  readonly codexLoginEqualAt?: string | null;
  readonly lastActiveAt?: string | null;
  readonly spotReclaimAt?: string | null;
  readonly bootstrapped?: boolean;
  readonly bootId?: string | null;
  readonly privateSync?: boolean;
}

export interface RemoteBootstrapRequest {
  readonly secrets?: Readonly<Record<string, string | null>>;
  readonly defaultsBundleB64?: string;
  readonly defaultsHash?: string;
  readonly clientBundleB64?: string;
  readonly snapshotB64?: string;
  readonly artifactsBundleB64?: string;
  readonly privateBundleB64?: string;
  readonly sharedHome?: Readonly<
    Record<string, { readonly contentB64: string; readonly sha256: string }>
  >;
  readonly devPortRange?: string;
  readonly env?: Readonly<Record<string, string>>;
}

export interface RemoteBootstrapResponse {
  readonly ok: boolean;
  readonly secretsApplied?: number;
  readonly defaultsHash?: string;
  readonly hydratedSnapshot?: boolean;
  readonly restoredArtifacts?: boolean;
  readonly restoredPrivate?: boolean;
}

export interface RemoteSecretsSyncRequest {
  readonly codexAccounts?: Readonly<
    Record<
      string,
      {
        readonly authJson: string | null;
        readonly lastRefresh?: string | null;
      }
    >
  >;
  readonly claudeAccounts?: Readonly<Record<string, string | null>>;
  readonly antigravityToken?: string | null;
  readonly envFiles?: Readonly<Record<string, string | null>>;
  readonly sharedHome?: Readonly<
    Record<string, { readonly contentB64: string; readonly sha256: string } | null>
  >;
}

export interface RemoteSecretsSyncResponse {
  readonly ok: boolean;
  readonly updated?: number;
  readonly removed?: number;
  readonly codexLoginEqualAt?: string | null;
}

export interface RemoteFsStatResponse {
  readonly exists: boolean;
  readonly type?: "file" | "dir" | "other";
  readonly size?: number;
  readonly mtimeMs?: number;
  readonly mode?: number;
  readonly realPath?: string;
}

export interface RemoteFsListEntry {
  readonly name: string;
  readonly type: "file" | "dir" | "symlink" | "other";
  readonly size?: number;
  readonly mtimeMs?: number;
}

export interface RemoteFsReadResult {
  readonly bytes: Buffer;
  readonly size: number;
  readonly mtimeMs: number;
  readonly realPath: string;
  readonly truncated: boolean;
}

export type RemoteAntigravityProbePath =
  | { readonly kind: "readdir"; readonly rel: ReadonlyArray<string> }
  | { readonly kind: "readFile"; readonly rel: ReadonlyArray<string>; readonly tailBytes?: number }
  | { readonly kind: "stat"; readonly rel: ReadonlyArray<string> };

export interface RemoteAntigravityProbeResultItem {
  readonly ok: boolean;
  readonly entries?: ReadonlyArray<string>;
  readonly content?: string;
  readonly size?: number;
  readonly truncated?: boolean;
  readonly exists?: boolean;
  readonly type?: string;
  readonly error?: string;
}

export interface RemoteSnapshotConversation {
  readonly provider: "claude" | "codex" | "antigravity";
  readonly nativeSessionId: string;
  readonly antigravityProfileDir?: string | null;
}

export interface RemoteSnapshotExportRequest {
  readonly worktreePath: string;
  readonly threadId: string;
  readonly provider: "claude" | "codex" | "antigravity" | null;
  readonly nativeSessionId?: string | null;
  readonly claudeProjectSlug?: string | null;
  readonly antigravityProfileDir?: string | null;
  /** Of the open helpers on the box, last used first: what fits is saved too (AI-914). */
  readonly helperConversations?: ReadonlyArray<RemoteSnapshotConversation>;
  readonly maxBytes: number;
}

export type RemoteSnapshotExportResult =
  | {
      readonly ok: true;
      readonly sha256: string;
      readonly sizeBytes: number;
      readonly createdAt: string;
      readonly archiveB64: string;
    }
  | {
      readonly ok: false;
      readonly tooLarge: true;
      readonly totalBytes: number;
      readonly maxBytes: number;
      readonly offenders: ReadonlyArray<{ readonly path: string; readonly sizeBytes: number }>;
    };

export interface RemoteMediaCollectFile {
  readonly sourcePath: string;
  readonly fileName: string;
  readonly sha256: string;
  readonly size: number;
  readonly contentB64: string;
}

interface ResolvedEndpoint {
  readonly targetHost: string;
  readonly targetPort: number;
  readonly viaRelay: { readonly host: string; readonly port: number } | null;
}

function resolveEndpoint(target: SessionBoxTarget): ResolvedEndpoint {
  if (target.directEndpoint) {
    const parsed = new URL(target.directEndpoint);
    const port = parsed.port
      ? Number.parseInt(parsed.port, 10)
      : parsed.protocol === "https:"
        ? 443
        : 80;
    return {
      targetHost: parsed.hostname,
      targetPort: port,
      viaRelay: null,
    };
  }
  if (!target.privateIp) {
    throw new RemoteSessionTransportError({
      operation: "connect",
      boxId: target.boxId,
      reason: "box has neither directEndpoint nor privateIp",
    });
  }
  const agentPort = target.agentPort ?? DEFAULT_SESSION_AGENT_PORT;
  if (!target.relayProxyUrl) {
    return {
      targetHost: target.privateIp,
      targetPort: agentPort,
      viaRelay: null,
    };
  }
  const relay = new URL(target.relayProxyUrl);
  const relayPort = relay.port ? Number.parseInt(relay.port, 10) : 7050;
  return {
    targetHost: target.privateIp,
    targetPort: agentPort,
    viaRelay: { host: relay.hostname, port: relayPort },
  };
}

function authHeader(target: SessionBoxTarget): string {
  const token = signSessionBoxToken({
    client: target.client,
    boxId: target.boxId,
    privateKey: target.privateKey,
  });
  return `Bearer ${token}`;
}

/**
 * Opens a raw TCP socket to `t4-session-agent`, tunneling via HTTP `CONNECT` through
 * `t4-relay-link-<c>:7050` when `viaRelay` is configured.
 */
function openAgentSocket(
  target: SessionBoxTarget,
  timeoutMs: number,
): Promise<{ readonly socket: NodeNet.Socket; readonly hostHeader: string }> {
  const endpoint = resolveEndpoint(target);
  const hostHeader = `${endpoint.targetHost}:${endpoint.targetPort}`;
  if (endpoint.viaRelay === null) {
    return new Promise((resolve, reject) => {
      const socket = NodeNet.createConnection({
        host: endpoint.targetHost,
        port: endpoint.targetPort,
      });
      const timer = setTimeout(() => {
        socket.destroy(new Error(`Connect timeout to ${hostHeader}`));
      }, timeoutMs);
      const cleanup = () => {
        clearTimeout(timer);
        socket.off("error", onError);
        socket.off("connect", onConnect);
      };
      const onError = (err: Error) => {
        cleanup();
        reject(err);
      };
      const onConnect = () => {
        cleanup();
        socket.setNoDelay(true);
        socket.setKeepAlive(true, STDIO_TCP_KEEPALIVE_MS);
        resolve({ socket, hostHeader });
      };
      socket.once("error", onError);
      socket.once("connect", onConnect);
    });
  }

  const relay = endpoint.viaRelay;
  return new Promise((resolve, reject) => {
    const socket = NodeNet.createConnection({ host: relay.host, port: relay.port });
    let headerBuf: Buffer = Buffer.alloc(0);
    let settled = false;
    const timer = setTimeout(() => {
      fail(new Error(`Relay CONNECT timeout via ${relay.host}:${relay.port} to ${hostHeader}`));
    }, timeoutMs);
    const cleanup = () => {
      clearTimeout(timer);
      socket.off("error", onError);
      socket.off("close", onClose);
      socket.off("data", onData);
      socket.off("connect", onConnect);
    };
    const fail = (err: Error) => {
      if (settled) return;
      settled = true;
      cleanup();
      socket.destroy();
      reject(err);
    };
    const onError = (err: Error) => fail(err);
    const onClose = () => fail(new Error("Relay socket closed before CONNECT completed"));
    const onConnect = () => {
      socket.setNoDelay(true);
      socket.setKeepAlive(true, STDIO_TCP_KEEPALIVE_MS);
      socket.write(`CONNECT ${hostHeader} HTTP/1.1\r\nHost: ${hostHeader}\r\n\r\n`);
    };
    const onData = (chunk: Buffer) => {
      headerBuf = headerBuf.byteLength === 0 ? chunk : Buffer.concat([headerBuf, chunk]);
      const idx = headerBuf.indexOf("\r\n\r\n");
      if (idx === -1) {
        if (headerBuf.byteLength > MAX_UPGRADE_HEADER_BYTES) {
          fail(new Error("Relay CONNECT response headers too large"));
        }
        return;
      }
      const head = headerBuf.subarray(0, idx).toString("latin1");
      const statusLine = head.split("\r\n")[0] ?? "";
      const match = /^HTTP\/\d+\.\d+\s+(\d{3})/.exec(statusLine);
      const status = match ? Number.parseInt(match[1]!, 10) : 0;
      if (status !== 200) {
        fail(new Error(`Relay CONNECT rejected with '${statusLine}'`));
        return;
      }
      settled = true;
      cleanup();
      const extra = headerBuf.subarray(idx + 4);
      if (extra.byteLength > 0) {
        socket.unshift(extra);
      }
      resolve({ socket, hostHeader });
    };
    socket.on("error", onError);
    socket.on("close", onClose);
    socket.on("data", onData);
    socket.once("connect", onConnect);
  });
}

/**
 * The box took the connection and did not answer in time. Not used when T3 itself stood still: then
 * the timer is late too, and the answer may be waiting here.
 */
class NoAnswerError extends Schema.TaggedError<NoAnswerError>()("NoAnswerError", {
  reason: Schema.String,
}) {
  override get message(): string {
    return this.reason;
  }
}
const isNoAnswerError = Schema.is(NoAnswerError);
const LATE_TIMER_MS = 1_000;

export interface RawHttpResponse {
  readonly status: number;
  readonly headers: NodeHttp.IncomingHttpHeaders;
  readonly body: Buffer;
}

async function requestRaw(
  target: SessionBoxTarget,
  input: {
    readonly method: "GET" | "POST" | "PUT" | "DELETE";
    readonly path: string;
    readonly headers?: Record<string, string>;
    readonly body?: Buffer | Uint8Array | string;
    readonly timeoutMs?: number;
  },
): Promise<RawHttpResponse> {
  const timeoutMs = input.timeoutMs ?? DEFAULT_HTTP_TIMEOUT_MS;
  const { socket, hostHeader } = await openAgentSocket(target, timeoutMs);
  const bodyBuf =
    input.body === undefined
      ? undefined
      : typeof input.body === "string"
        ? Buffer.from(input.body, "utf8")
        : Buffer.isBuffer(input.body)
          ? input.body
          : Buffer.from(input.body.buffer, input.body.byteOffset, input.body.byteLength);

  return await new Promise<RawHttpResponse>((resolve, reject) => {
    let settled = false;
    const req = NodeHttp.request(
      {
        host: hostHeader.split(":")[0],
        port: Number.parseInt(hostHeader.split(":")[1] ?? "7051", 10),
        method: input.method,
        path: input.path,
        // Omit `agent`: `agent: false` constructs a fresh Agent that ignores `createConnection`.
        createConnection: () => socket,
        headers: {
          Host: hostHeader,
          Authorization: authHeader(target),
          Connection: "close",
          ...(bodyBuf !== undefined ? { "Content-Length": String(bodyBuf.byteLength) } : {}),
          ...input.headers,
        },
      },
      (res) => {
        const chunks: Array<Buffer> = [];
        res.on("data", (chunk: Buffer) => chunks.push(chunk));
        res.on("end", () => {
          if (settled) return;
          settled = true;
          clearTimeout(timer);
          socket.destroy();
          resolve({
            status: res.statusCode ?? 0,
            headers: res.headers,
            body: Buffer.concat(chunks),
          });
        });
        res.on("error", (err) => {
          if (settled) return;
          settled = true;
          clearTimeout(timer);
          socket.destroy();
          reject(err);
        });
      },
    );
    const askedAt = performance.now();
    const timer = setTimeout(() => {
      if (settled) return;
      settled = true;
      const reason = `HTTP ${input.method} ${input.path} timed out after ${timeoutMs}ms`;
      const isLate = performance.now() - askedAt > timeoutMs + LATE_TIMER_MS;
      const error = isLate ? new Error(reason) : new NoAnswerError({ reason });
      req.destroy(error);
      socket.destroy();
      reject(error);
    }, timeoutMs);
    req.on("error", (err) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      socket.destroy();
      reject(err);
    });
    req.on("socket", (s) => {
      if (s.isPaused()) s.resume();
    });
    if (req.socket && req.socket.isPaused()) {
      req.socket.resume();
    }
    if (bodyBuf !== undefined) {
      req.end(bodyBuf);
    } else {
      req.end();
    }
  });
}

async function requestJson<T>(
  target: SessionBoxTarget,
  input: {
    readonly method: "GET" | "POST" | "PUT" | "DELETE";
    readonly path: string;
    readonly body?: unknown;
    readonly timeoutMs?: number;
    readonly allowErrorStatus?: boolean;
  },
): Promise<{ readonly status: number; readonly data: T }> {
  const payload = input.body === undefined ? undefined : JSON.stringify(input.body);
  let res: RawHttpResponse;
  try {
    res = await requestRaw(target, {
      method: input.method,
      path: input.path,
      ...(payload !== undefined
        ? { headers: { "Content-Type": "application/json" }, body: payload }
        : {}),
      ...(input.timeoutMs !== undefined ? { timeoutMs: input.timeoutMs } : {}),
    });
  } catch (cause) {
    throw new RemoteSessionTransportError({
      operation: `${input.method} ${input.path}`,
      boxId: target.boxId,
      reason: cause instanceof Error ? cause.message : String(cause),
      ...(isNoAnswerError(cause)
        ? { unansweredMs: input.timeoutMs ?? DEFAULT_HTTP_TIMEOUT_MS }
        : {}),
      cause,
    });
  }
  let parsed: unknown = null;
  if (res.body.byteLength > 0) {
    try {
      parsed = JSON.parse(res.body.toString("utf8"));
    } catch {
      if (!input.allowErrorStatus || res.status < 400) {
        throw new RemoteSessionTransportError({
          operation: `${input.method} ${input.path}`,
          boxId: target.boxId,
          status: res.status,
          reason: "invalid JSON response",
        });
      }
    }
  }
  if (!input.allowErrorStatus && (res.status < 200 || res.status >= 300)) {
    const errText =
      typeof parsed === "object" && parsed !== null && "error" in parsed
        ? String((parsed as { error?: unknown }).error)
        : res.body.toString("utf8").slice(0, 200) || `status ${res.status}`;
    throw new RemoteSessionTransportError({
      operation: `${input.method} ${input.path}`,
      boxId: target.boxId,
      status: res.status,
      reason: errText,
    });
  }
  return { status: res.status, data: parsed as T };
}

/**
 * Connects to `GET /proc/stdio?id=<procId>` with `Upgrade: t4-stdio/1`.
 * Returns the upgraded raw TCP socket plus any bytes already received past `\r\n\r\n`.
 */
async function upgradeProcStdio(
  target: SessionBoxTarget,
  procId: string,
  timeoutMs: number,
): Promise<{ readonly socket: NodeNet.Socket; readonly initialBytes: Buffer }> {
  const { socket, hostHeader } = await openAgentSocket(target, timeoutMs);
  const path = `/proc/stdio?id=${encodeURIComponent(procId)}`;
  return await new Promise((resolve, reject) => {
    let headerBuf: Buffer = Buffer.alloc(0);
    let settled = false;
    const timer = setTimeout(() => {
      fail(new Error(`Upgrade timeout for ${path}`));
    }, timeoutMs);
    const cleanup = () => {
      clearTimeout(timer);
      socket.off("data", onData);
      socket.off("error", onError);
      socket.off("close", onClose);
    };
    const fail = (err: Error) => {
      if (settled) return;
      settled = true;
      cleanup();
      socket.destroy();
      reject(err);
    };
    const onError = (err: Error) => fail(err);
    const onClose = () => fail(new Error(`Socket closed before 101 Upgrade on ${path}`));
    const onData = (chunk: Buffer) => {
      headerBuf = headerBuf.byteLength === 0 ? chunk : Buffer.concat([headerBuf, chunk]);
      const idx = headerBuf.indexOf("\r\n\r\n");
      if (idx === -1) {
        if (headerBuf.byteLength > MAX_UPGRADE_HEADER_BYTES) {
          fail(new Error("Upgrade response headers too large"));
        }
        return;
      }
      const head = headerBuf.subarray(0, idx).toString("latin1");
      const lines = head.split("\r\n");
      const statusLine = lines[0] ?? "";
      const match = /^HTTP\/\d+\.\d+\s+(\d{3})/.exec(statusLine);
      const status = match ? Number.parseInt(match[1]!, 10) : 0;
      const upgradeHeader = lines
        .slice(1)
        .find((line) => line.toLowerCase().startsWith("upgrade:"))
        ?.slice("upgrade:".length)
        .trim()
        .toLowerCase();
      if (status !== 101 || upgradeHeader !== "t4-stdio/1") {
        fail(
          new Error(
            `Expected 101 t4-stdio/1, got '${statusLine}' (upgrade=${upgradeHeader ?? "none"})`,
          ),
        );
        return;
      }
      settled = true;
      cleanup();
      const initialBytes = Buffer.from(headerBuf.subarray(idx + 4));
      resolve({ socket, initialBytes });
    };
    socket.on("data", onData);
    socket.on("error", onError);
    socket.on("close", onClose);
    if (socket.isPaused()) socket.resume();
    socket.write(
      `GET ${path} HTTP/1.1\r\n` +
        `Host: ${hostHeader}\r\n` +
        `Authorization: ${authHeader(target)}\r\n` +
        `Connection: Upgrade\r\n` +
        `Upgrade: t4-stdio/1\r\n\r\n`,
    );
  });
}

export interface RemoteStdioCallbacks {
  readonly onSpawn?: (info: RemoteProcSpawnResponse) => void;
  readonly onRecoveryStart?: () => void;
  readonly onRecoveryEnd?: () => void;
  readonly onStdout: (chunk: Buffer) => void;
  readonly onStderr: (chunk: Buffer) => void;
  readonly onExit: (code: number | null, signal: NodeJS.Signals | null) => void;
  readonly onError: (error: Error) => void;
}

export interface RemoteStdioRetryOptions {
  /** Called once on HTTP 412 `box_not_bootstrapped` from `/proc/spawn`; returns refreshed target to retry. */
  readonly onNotBootstrapped?: () => Promise<SessionBoxTarget | null>;
  /** Called once on pre-spawn relay/connect failures (502/504/timeout/ECONNREFUSED/ECONNRESET) from `/proc/spawn`; returns refreshed target to retry. */
  readonly onTransientConnectError?: (error: unknown) => Promise<SessionBoxTarget | null>;
}

/**
 * Low-level multiplexed process connection over `/proc/spawn` + `Upgrade: t4-stdio/1`.
 * Buffers stdin/resize/signal calls made before the upgrade completes so callers can
 * write synchronously immediately after creating the handle.
 */
export class RemoteStdioConnection {
  private procId: string | null = null;
  private pidValue: number | undefined;
  private socket: NodeNet.Socket | null = null;
  private pendingFrames: Array<Buffer> = [];
  private stdinClosed = false;
  private exited = false;
  private sigkillSent = false;
  private preSpawnSignal: NodeJS.Signals | null = null;
  private intentionallyClosed = false;
  private unrefed = false;
  private readonly decoder = new StdioFrameDecoder();
  private target: SessionBoxTarget;
  private readonly spawnRequest: RemoteProcSpawnRequest;
  private readonly callbacks: RemoteStdioCallbacks;
  private readonly retryOptions: RemoteStdioRetryOptions | undefined;

  constructor(
    target: SessionBoxTarget,
    spawnRequest: RemoteProcSpawnRequest,
    callbacks: RemoteStdioCallbacks,
    retryOptions?: RemoteStdioRetryOptions,
  ) {
    this.target = target;
    this.spawnRequest = spawnRequest;
    this.callbacks = callbacks;
    this.retryOptions = retryOptions;
  }

  get pid(): number | undefined {
    return this.pidValue;
  }

  get id(): string | null {
    return this.procId;
  }

  start(): void {
    void this.connect();
  }

  ref(): void {
    this.unrefed = false;
    this.socket?.ref();
  }

  unref(): void {
    this.unrefed = true;
    this.socket?.unref();
  }

  close(): void {
    this.intentionallyClosed = true;
    const sock = this.socket;
    if (sock !== null && !sock.destroyed) {
      sock.end();
    }
  }

  private async connect(): Promise<void> {
    try {
      let data: RemoteProcSpawnResponse;
      try {
        ({ data } = await requestJson<RemoteProcSpawnResponse>(this.target, {
          method: "POST",
          path: "/proc/spawn",
          body: this.spawnRequest,
        }));
      } catch (err) {
        const recoveryCallback = isBoxNotBootstrappedError(err)
          ? this.retryOptions?.onNotBootstrapped
          : isTransientRelayConnectError(err)
            ? this.retryOptions?.onTransientConnectError
            : undefined;
        if (
          recoveryCallback === undefined ||
          this.exited ||
          this.intentionallyClosed ||
          this.preSpawnSignal !== null
        ) {
          throw err;
        }
        this.callbacks.onRecoveryStart?.();
        const refreshedTarget = await recoveryCallback(err);
        if (this.exited || this.intentionallyClosed || this.preSpawnSignal !== null) {
          if (!this.exited) {
            this.finishExit(
              null,
              this.preSpawnSignal ?? (this.sigkillSent ? "SIGKILL" : "SIGTERM"),
            );
          }
          return;
        }
        if (refreshedTarget === null) {
          throw err;
        }
        this.target = refreshedTarget;
        this.callbacks.onRecoveryEnd?.();
        ({ data } = await requestJson<RemoteProcSpawnResponse>(this.target, {
          method: "POST",
          path: "/proc/spawn",
          body: this.spawnRequest,
        }));
      }
      this.procId = data.procId;
      this.pidValue = data.pid;

      const { socket, initialBytes } = await upgradeProcStdio(
        this.target,
        data.procId,
        DEFAULT_HTTP_TIMEOUT_MS,
      );
      if (this.exited || this.intentionallyClosed) {
        socket.destroy();
        if (!this.exited) {
          this.finishExit(null, this.sigkillSent ? "SIGKILL" : "SIGTERM");
        }
        return;
      }
      this.socket = socket;
      if (this.unrefed) {
        socket.unref();
      }

      socket.on("error", (err) => {
        if (!this.exited) this.fail(err);
      });
      socket.on("close", () => {
        if (!this.exited) {
          if (this.sigkillSent || this.intentionallyClosed) {
            this.finishExit(null, this.sigkillSent ? "SIGKILL" : "SIGTERM");
          } else {
            this.fail(new Error("Remote stdio stream closed unexpectedly without EXIT frame"));
          }
        }
      });

      for (const frame of this.pendingFrames) {
        if (!socket.destroyed) socket.write(frame);
      }
      this.pendingFrames = [];

      // Fire onSpawn only after Upgrade: t4-stdio/1 succeeds so upgrade errors surface as spawn errors.
      this.callbacks.onSpawn?.(data);
      if (this.exited) {
        if (!socket.destroyed) socket.destroy();
        return;
      }

      const processBytes = (chunk: Buffer) => {
        try {
          const frames = this.decoder.push(chunk);
          for (const frame of frames) {
            this.handleFrame(frame);
          }
        } catch (err) {
          this.fail(err instanceof Error ? err : new Error(String(err)));
        }
      };

      if (initialBytes.byteLength > 0) {
        processBytes(initialBytes);
      }
      if (!this.exited && !socket.destroyed) {
        socket.on("data", processBytes);
        if (socket.isPaused()) socket.resume();
      }
    } catch (err) {
      this.fail(err instanceof Error ? err : new Error(String(err)));
    }
  }

  private handleFrame(frame: StdioFrame): void {
    switch (frame.type) {
      case STDIO_FRAME_TYPE.STDOUT:
        this.callbacks.onStdout(frame.payload);
        break;
      case STDIO_FRAME_TYPE.STDERR:
        this.callbacks.onStderr(frame.payload);
        break;
      case STDIO_FRAME_TYPE.EXIT: {
        let code: number | null = null;
        let signal: NodeJS.Signals | null = null;
        try {
          const parsed = JSON.parse(frame.payload.toString("utf8")) as {
            code?: number | null;
            signal?: NodeJS.Signals | null;
          };
          code = typeof parsed.code === "number" ? parsed.code : null;
          signal = typeof parsed.signal === "string" ? parsed.signal : null;
        } catch {
          code = null;
        }
        this.finishExit(code, signal);
        break;
      }
      case STDIO_FRAME_TYPE.PING:
        this.writeFrame(encodeStdioFrame(STDIO_FRAME_TYPE.PONG, frame.payload));
        break;
      default:
        break;
    }
  }

  private writeFrame(frame: Buffer): void {
    if (this.exited) return;
    if (this.socket !== null && !this.socket.destroyed) {
      this.socket.write(frame);
    } else {
      this.pendingFrames.push(frame);
    }
  }

  sendStdin(chunk: Buffer | Uint8Array): void {
    if (this.stdinClosed || this.exited) return;
    this.writeFrame(encodeStdioFrame(STDIO_FRAME_TYPE.STDIN, chunk));
  }

  sendStdinEof(): void {
    if (this.stdinClosed || this.exited) return;
    this.stdinClosed = true;
    this.writeFrame(encodeStdioFrame(STDIO_FRAME_TYPE.STDIN_EOF));
  }

  sendResize(cols: number, rows: number): void {
    if (this.exited) return;
    this.writeFrame(encodeStdioFrame(STDIO_FRAME_TYPE.RESIZE, JSON.stringify({ cols, rows })));
  }

  sendSignal(signal: string = "SIGTERM"): void {
    if (this.exited) return;
    if (signal === "SIGKILL" || signal === "9") {
      this.sigkillSent = true;
    }
    if (
      this.procId === null &&
      this.preSpawnSignal === null &&
      (signal === "SIGTERM" ||
        signal === "SIGKILL" ||
        signal === "SIGINT" ||
        signal === "SIGHUP" ||
        signal === "SIGQUIT" ||
        signal === "SIGABRT" ||
        signal === "9" ||
        signal === "15" ||
        signal === "2" ||
        signal === "1")
    ) {
      this.preSpawnSignal =
        signal === "9"
          ? "SIGKILL"
          : signal === "15"
            ? "SIGTERM"
            : signal === "2"
              ? "SIGINT"
              : signal === "1"
                ? "SIGHUP"
                : (signal as NodeJS.Signals);
    }
    if (this.socket !== null && !this.socket.destroyed) {
      this.socket.write(encodeStdioFrame(STDIO_FRAME_TYPE.SIGNAL, signal));
      return;
    }
    if (this.procId !== null) {
      void requestJson(this.target, {
        method: "POST",
        path: "/proc/signal",
        body: { procId: this.procId, signal },
        timeoutMs: 5_000,
        allowErrorStatus: true,
      }).catch(() => undefined);
      return;
    }
    this.pendingFrames.push(encodeStdioFrame(STDIO_FRAME_TYPE.SIGNAL, signal));
  }

  /**
   * AI-823: after the connection broke. Stops the process and asks until the box reports its end
   * or `timeoutMs` is over. One stop signal only, since another can restart a cleanup; SIGCONT
   * does nothing to a running process, so it serves as the question.
   */
  async stopAndConfirm(timeoutMs: number): Promise<void> {
    const procId = this.procId;
    if (procId === null) return;
    const deadline = performance.now() + timeoutMs;
    let signal = "SIGTERM";
    while (performance.now() < deadline) {
      const delivered = await requestJson<{ readonly delivered?: boolean }>(this.target, {
        method: "POST",
        path: "/proc/signal",
        body: { procId, signal },
        timeoutMs: 2_000,
        allowErrorStatus: true,
      }).then(
        ({ status, data }) => (status === 404 ? false : data.delivered),
        () => undefined,
      );
      if (delivered === false) return;
      if (delivered === true) signal = "SIGCONT";
      await new Promise((resolve) => setTimeout(resolve, 250));
    }
  }

  private finishExit(code: number | null, signal: NodeJS.Signals | null): void {
    if (this.exited) return;
    this.exited = true;
    this.pendingFrames = [];
    const sock = this.socket;
    this.socket = null;
    if (sock !== null && !sock.destroyed) {
      sock.end();
    }
    this.callbacks.onExit(code, signal);
  }

  private fail(error: Error): void {
    if (this.exited) return;
    this.exited = true;
    this.pendingFrames = [];
    const sock = this.socket;
    this.socket = null;
    if (sock !== null && !sock.destroyed) {
      sock.destroy();
    }
    this.callbacks.onError(error);
  }
}

/**
 * Node `ChildProcess`-compatible handle backed by `t4-session-agent` `Upgrade: t4-stdio/1`.
 * Satisfies `@anthropic-ai/claude-agent-sdk`'s `SpawnedProcess` and `ClaudeAdapter`'s expectations.
 */
export class RemoteNodeChildProcess extends NodeEvents.EventEmitter {
  readonly stdin: NodeStream.Writable;
  readonly stdout: NodeStream.PassThrough;
  readonly stderr: NodeStream.PassThrough;
  readonly stdio: readonly [NodeStream.Writable, NodeStream.PassThrough, NodeStream.PassThrough];
  pid: number | undefined = undefined;
  exitCode: number | null = null;
  signalCode: NodeJS.Signals | null = null;
  killed = false;

  private readonly connection: RemoteStdioConnection;
  private abortCleanup: (() => void) | undefined;

  constructor(
    target: SessionBoxTarget,
    request: RemoteProcSpawnRequest,
    signal?: AbortSignal,
    retryOptions?: RemoteStdioRetryOptions,
  ) {
    super();
    this.stdout = new NodeStream.PassThrough();
    this.stderr = new NodeStream.PassThrough();
    const self = this;
    this.stdin = new NodeStream.Writable({
      write(chunk, encoding, callback) {
        const buf = Buffer.isBuffer(chunk)
          ? chunk
          : Buffer.from(String(chunk), String(encoding) === "buffer" ? "utf8" : encoding);
        self.connection.sendStdin(buf);
        callback();
      },
      final(callback) {
        self.connection.sendStdinEof();
        callback();
      },
    });
    this.stdio = [this.stdin, this.stdout, this.stderr] as const;

    this.connection = new RemoteStdioConnection(
      target,
      request,
      {
        onSpawn: ({ pid }) => {
          this.pid = pid;
          this.emit("spawn");
        },
        onStdout: (chunk) => {
          this.stdout.write(chunk);
        },
        onStderr: (chunk) => {
          this.stderr.write(chunk);
        },
        onExit: (code, exitSignal) => {
          this.abortCleanup?.();
          this.exitCode = code;
          this.signalCode = exitSignal;
          this.stdout.end();
          this.stderr.end();
          this.emit("exit", code, exitSignal);
          this.emit("close", code, exitSignal);
        },
        onError: (err) => {
          this.abortCleanup?.();
          if (this.exitCode === null && this.signalCode === null) {
            this.exitCode = 1;
          }
          this.stdout.end();
          this.stderr.end();
          if (this.listenerCount("error") > 0) {
            this.emit("error", err);
          }
          this.emit("exit", this.exitCode, this.signalCode);
          this.emit("close", this.exitCode, this.signalCode);
        },
      },
      retryOptions,
    );

    if (signal !== undefined) {
      if (signal.aborted) {
        this.killed = true;
        queueMicrotask(() => {
          const err = new Error("Aborted");
          err.name = "AbortError";
          this.signalCode = "SIGTERM";
          this.stdout.end();
          this.stderr.end();
          if (this.listenerCount("error") > 0) {
            this.emit("error", err);
          }
          this.emit("exit", null, "SIGTERM");
          this.emit("close", null, "SIGTERM");
        });
        return;
      }
      const onAbort = () => {
        this.kill("SIGTERM");
      };
      signal.addEventListener("abort", onAbort, { once: true });
      this.abortCleanup = () => signal.removeEventListener("abort", onAbort);
    }

    this.connection.start();
  }

  kill(signal: NodeJS.Signals | number = "SIGTERM"): boolean {
    this.killed = true;
    const sig = typeof signal === "number" ? "SIGKILL" : signal;
    this.connection.sendSignal(sig);
    return true;
  }

  ref(): this {
    this.connection.ref();
    return this;
  }

  unref(): this {
    this.connection.unref();
    return this;
  }
}

export function spawnRemoteNodeChildProcess(
  target: SessionBoxTarget,
  request: RemoteProcSpawnRequest,
  signal?: AbortSignal,
  retryOptions?: RemoteStdioRetryOptions,
): RemoteNodeChildProcess {
  return new RemoteNodeChildProcess(target, request, signal, retryOptions);
}

/**
 * Spawns a remote process and wraps it as an Effect `ChildProcessSpawner.ChildProcessHandle`,
 * usable anywhere T3 accepts a `ChildProcessSpawner` (`CodexAdapter`, `AntigravityAdapter`,
 * `VcsProcess`, `GitVcsDriverCore`, `ClaudeAdapter` history worker).
 */
export const spawnRemoteEffectHandle = Effect.fn("RemoteProcessTransport.spawnEffectHandle")(
  function* (
    target: SessionBoxTarget,
    request: RemoteProcSpawnRequest,
    retryOptions?: RemoteStdioRetryOptions,
  ): Effect.fn.Return<
    ChildProcessSpawner.ChildProcessHandle,
    PlatformError.PlatformError,
    Scope.Scope
  > {
    const scope = yield* Scope.Scope;
    const spawnedDeferred = yield* Deferred.make<RemoteProcSpawnResponse, Error>();
    const exitDeferred = yield* Deferred.make<
      {
        readonly code: number | null;
        readonly signal: NodeJS.Signals | null;
      },
      PlatformError.PlatformError
    >();

    const MAX_UNSUBSCRIBED_BUFFER_BYTES = 256 * 1024;
    let running = true;
    let stdoutEnded = false;
    let stderrEnded = false;
    const stdoutBuf: Array<Uint8Array> = [];
    const stderrBuf: Array<Uint8Array> = [];
    let stderrBufBytes = 0;
    let stderrDropped = false;
    const allBuf: Array<Uint8Array> = [];
    let allBufBytes = 0;
    let allDropped = false;
    let stdoutSubscribed = false;
    let stderrSubscribed = false;
    let allSubscribed = false;
    let stdoutEmit: ((chunk: Uint8Array | null) => void) | null = null;
    let stderrEmit: ((chunk: Uint8Array | null) => void) | null = null;
    let allEmit: ((chunk: Uint8Array | null) => void) | null = null;

    const dropStderrBacklog = () => {
      if (stderrBuf.length > 0) stderrBuf.length = 0;
      stderrBufBytes = 0;
      stderrDropped = true;
    };

    const dropAllBacklog = () => {
      if (allBuf.length > 0) allBuf.length = 0;
      allBufBytes = 0;
      allDropped = true;
    };

    const pushAll = (copy: Uint8Array) => {
      if (allEmit !== null) {
        allEmit(copy);
        return;
      }
      if (allDropped || allSubscribed || stdoutEmit !== null || stderrEmit !== null) {
        dropAllBacklog();
        return;
      }
      if (allBufBytes + copy.byteLength > MAX_UNSUBSCRIBED_BUFFER_BYTES) {
        dropAllBacklog();
        return;
      }
      allBuf.push(copy);
      allBufBytes += copy.byteLength;
    };

    const pushStdout = (chunk: Buffer) => {
      const copy = new Uint8Array(chunk);
      if (stdoutEmit !== null) stdoutEmit(copy);
      else if (!stdoutSubscribed && !allSubscribed) stdoutBuf.push(copy);
      pushAll(copy);
    };
    const pushStderr = (chunk: Buffer) => {
      const copy = new Uint8Array(chunk);
      if (stderrEmit !== null) {
        stderrEmit(copy);
      } else if (!stderrDropped && !stderrSubscribed && !allSubscribed) {
        if (stderrBufBytes + copy.byteLength > MAX_UNSUBSCRIBED_BUFFER_BYTES) {
          dropStderrBacklog();
        } else {
          stderrBuf.push(copy);
          stderrBufBytes += copy.byteLength;
        }
      }
      pushAll(copy);
    };
    const endStreams = () => {
      if (!stdoutEnded) {
        stdoutEnded = true;
        stdoutEmit?.(null);
      }
      if (!stderrEnded) {
        stderrEnded = true;
        if (stderrEmit !== null) {
          stderrEmit(null);
          stderrBuf.length = 0;
          stderrBufBytes = 0;
        } else if (stderrDropped || stderrSubscribed || allSubscribed) {
          dropStderrBacklog();
        }
      }
      if (allEmit !== null) {
        allEmit(null);
        allBuf.length = 0;
        allBufBytes = 0;
      } else if (allDropped || allSubscribed || stdoutSubscribed || stderrSubscribed) {
        dropAllBacklog();
      }
    };

    const conn = new RemoteStdioConnection(
      target,
      request,
      {
        onSpawn: (info) => {
          Deferred.doneUnsafe(spawnedDeferred, Exit.succeed(info));
        },
        onStdout: pushStdout,
        onStderr: pushStderr,
        onExit: (code, signal) => {
          running = false;
          endStreams();
          Deferred.doneUnsafe(exitDeferred, Exit.succeed({ code, signal }));
        },
        onError: (err) => {
          running = false;
          endStreams();
          Deferred.doneUnsafe(spawnedDeferred, Exit.fail(err));
          Deferred.doneUnsafe(
            exitDeferred,
            Exit.fail(
              PlatformError.systemError({
                _tag: "Unknown",
                module: "ChildProcess",
                method: "exitCode",
                pathOrDescriptor: request.command,
                cause: err,
              }),
            ),
          );
        },
      },
      retryOptions,
    );
    conn.start();

    const spawned = yield* Deferred.await(spawnedDeferred).pipe(
      Effect.onInterrupt(() =>
        Effect.sync(() => {
          conn.sendSignal("SIGTERM");
          conn.close();
        }),
      ),
      Effect.mapError((cause) =>
        PlatformError.systemError({
          _tag: "Unknown",
          module: "ChildProcess",
          method: "spawn",
          pathOrDescriptor: request.command,
          cause,
        }),
      ),
    );

    yield* Scope.addFinalizer(
      scope,
      Effect.sync(() => {
        if (running) {
          conn.sendSignal("SIGTERM");
          conn.close();
        }
        stdoutBuf.length = 0;
        dropStderrBacklog();
        dropAllBacklog();
      }),
    );

    const makeByteStream = (
      kind: "stdout" | "stderr" | "all",
    ): Stream.Stream<Uint8Array, PlatformError.PlatformError> =>
      Stream.callback<Uint8Array, PlatformError.PlatformError>((queue) =>
        Effect.acquireRelease(
          Effect.sync(() => {
            const push = (chunk: Uint8Array | null) => {
              if (chunk === null) {
                Queue.endUnsafe(queue);
              } else {
                Queue.offerUnsafe(queue, chunk);
              }
            };
            if (kind === "stdout") {
              stdoutSubscribed = true;
              if (allEmit === null && !allSubscribed) dropAllBacklog();
            } else if (kind === "stderr") {
              stderrSubscribed = true;
              if (allEmit === null && !allSubscribed) dropAllBacklog();
            } else {
              allSubscribed = true;
              if (stdoutEmit === null && !stdoutSubscribed) stdoutBuf.length = 0;
              if (stderrEmit === null && !stderrSubscribed) dropStderrBacklog();
            }
            const backlog = kind === "stdout" ? stdoutBuf : kind === "stderr" ? stderrBuf : allBuf;
            const ended =
              kind === "stdout"
                ? stdoutEnded
                : kind === "stderr"
                  ? stderrEnded
                  : stdoutEnded && stderrEnded;
            for (const item of backlog.splice(0, backlog.length)) {
              Queue.offerUnsafe(queue, item);
            }
            if (kind === "stderr") {
              stderrBufBytes = 0;
            } else if (kind === "all") {
              allBufBytes = 0;
            }
            if (ended) {
              Queue.endUnsafe(queue);
              return null;
            }
            if (kind === "stdout") stdoutEmit = push;
            else if (kind === "stderr") stderrEmit = push;
            else allEmit = push;
            return push;
          }),
          (push) =>
            Effect.sync(() => {
              if (push === null) return;
              if (kind === "stdout" && stdoutEmit === push) stdoutEmit = null;
              else if (kind === "stderr" && stderrEmit === push) stderrEmit = null;
              else if (kind === "all" && allEmit === push) allEmit = null;
            }),
        ),
      );

    const stdinSink: Sink.Sink<void, Uint8Array, never, PlatformError.PlatformError> = Sink.forEach<
      Uint8Array,
      void,
      PlatformError.PlatformError,
      never
    >((chunk) =>
      Effect.sync(() => {
        conn.sendStdin(chunk);
      }),
    ).pipe(
      Sink.mapEffect(() =>
        Effect.sync(() => {
          conn.sendStdinEof();
        }),
      ),
    );

    const exitCodeEffect = Deferred.await(exitDeferred).pipe(
      Effect.map(({ code }) => ChildProcessSpawner.ExitCode(code ?? 1)),
    );

    const exitStatusEffect: ChildProcessSpawner.ChildProcessHandle["exitStatus"] = Deferred.await(
      exitDeferred,
    ).pipe(
      Effect.map(({ code, signal }) =>
        code !== null
          ? ({ _tag: "Exited", code: ChildProcessSpawner.ExitCode(code) } as const)
          : ({
              _tag: "Signaled",
              signal: (signal ?? "SIGTERM") as NodeJS.Signals,
            } as const),
      ),
    );

    return ChildProcessSpawner.makeHandle({
      pid: ChildProcessSpawner.ProcessId(spawned.pid),
      exitCode: exitCodeEffect,
      exitStatus: exitStatusEffect,
      isRunning: Effect.sync(() => running),
      kill: (options) =>
        Effect.sync(() => {
          const sig = options?.killSignal ?? "SIGTERM";
          conn.sendSignal(String(sig));
        }),
      unref: Effect.sync(() => {
        conn.unref();
        return Effect.sync(() => {
          conn.ref();
        }) satisfies ChildProcessSpawner.Reref;
      }),
      stdin: stdinSink,
      stdout: makeByteStream("stdout"),
      stderr: makeByteStream("stderr"),
      all: makeByteStream("all"),
      getInputFd: () => stdinSink,
      getOutputFd: () => Stream.empty,
    });
  },
);

/**
 * Spawns a remote interactive PTY process over `/proc/spawn` (`pty: true`) + `Upgrade: t4-stdio/1`,
 * returning a `PtyAdapter.PtyProcess` for `TerminalManager` and `ProjectSetupScriptRunner`.
 */
export const spawnRemotePtyProcess = Effect.fn("RemoteProcessTransport.spawnPtyProcess")(function* (
  target: SessionBoxTarget,
  input: PtyAdapter.PtySpawnInput,
  retryOptions?: RemoteStdioRetryOptions,
): Effect.fn.Return<PtyAdapter.PtyProcess, PtyAdapter.PtySpawnError> {
  const spawnedDeferred = yield* Deferred.make<RemoteProcSpawnResponse, Error>();
  const dataListeners = new Set<(data: string) => void>();
  const exitListeners = new Set<(event: PtyAdapter.PtyExitEvent) => void>();
  const pendingOutput: Array<string> = [];
  let exitedEvent: PtyAdapter.PtyExitEvent | null = null;
  const decoder = new TextDecoder("utf-8", { fatal: false });

  const emitData = (chunk: Buffer) => {
    const text = decoder.decode(chunk, { stream: true });
    if (text.length === 0) return;
    if (dataListeners.size === 0) {
      pendingOutput.push(text);
    } else {
      for (const listener of dataListeners) listener(text);
    }
  };

  const envRecord: Record<string, string> = {};
  for (const [k, v] of Object.entries(input.env)) {
    if (typeof v === "string") envRecord[k] = v;
  }

  const conn = new RemoteStdioConnection(
    target,
    {
      command: input.shell,
      args: input.args ?? [],
      cwd: input.cwd,
      env: envRecord,
      cgroup: "work",
      pty: true,
      cols: input.cols,
      rows: input.rows,
    },
    {
      onSpawn: (info) => {
        Deferred.doneUnsafe(spawnedDeferred, Exit.succeed(info));
      },
      onStdout: emitData,
      onStderr: emitData,
      onExit: (code, signal) => {
        const tail = decoder.decode();
        if (tail.length > 0) {
          for (const listener of dataListeners) listener(tail);
        }
        const event: PtyAdapter.PtyExitEvent = {
          exitCode: code ?? (signal ? 128 : 0),
          signal: null,
        };
        exitedEvent = event;
        for (const listener of exitListeners) listener(event);
      },
      onError: (err) => {
        const tail = decoder.decode();
        if (tail.length > 0) {
          for (const listener of dataListeners) listener(tail);
        }
        Deferred.doneUnsafe(spawnedDeferred, Exit.fail(err));
        if (exitedEvent === null) {
          const event: PtyAdapter.PtyExitEvent = { exitCode: 1, signal: null };
          exitedEvent = event;
          for (const listener of exitListeners) listener(event);
        }
      },
    },
    retryOptions,
  );
  conn.start();

  const spawned = yield* Deferred.await(spawnedDeferred).pipe(
    Effect.onInterrupt(() =>
      Effect.sync(() => {
        conn.sendSignal("SIGTERM");
        conn.close();
      }),
    ),
    Effect.mapError(
      (cause) =>
        new PtyAdapter.PtySpawnError({
          adapter: "t4-session-box",
          shell: input.shell,
          cause,
        }),
    ),
  );

  return {
    pid: spawned.pid,
    write(data: string | Buffer) {
      const buf = Buffer.isBuffer(data) ? data : Buffer.from(data, "utf8");
      conn.sendStdin(buf);
    },
    resize(cols: number, rows: number) {
      conn.sendResize(cols, rows);
    },
    kill(signal?: string) {
      conn.sendSignal(signal ?? "SIGTERM");
    },
    onData(callback: (data: string) => void) {
      dataListeners.add(callback);
      if (pendingOutput.length > 0) {
        for (const chunk of pendingOutput.splice(0, pendingOutput.length)) {
          callback(chunk);
        }
      }
      return () => {
        dataListeners.delete(callback);
      };
    },
    onExit(callback: (event: PtyAdapter.PtyExitEvent) => void) {
      if (exitedEvent !== null) {
        callback(exitedEvent);
        return () => {};
      }
      exitListeners.add(callback);
      return () => {
        exitListeners.delete(callback);
      };
    },
  } satisfies PtyAdapter.PtyProcess;
});

export interface RemoteCommandRunResult {
  readonly code: number | null;
  readonly signal: NodeJS.Signals | null;
  readonly stdout: string;
  readonly stderr: string;
  readonly stdoutTruncated: boolean;
  readonly stderrTruncated: boolean;
  readonly timedOut: boolean;
}

/** Longer than the five seconds the box gives a process whose connection is gone. */
const LOST_PROCESS_WAIT_MS = 10_000;

/**
 * Runs a single remote command to completion over `/proc/spawn` + `Upgrade: t4-stdio/1`.
 * Used by server-side hooks, settle scripts, VCS commands, and Claude history worker.
 */
export async function runRemoteCommand(
  target: SessionBoxTarget,
  input: {
    readonly command: string;
    readonly args: ReadonlyArray<string>;
    readonly cwd: string;
    readonly env?: Record<string, string>;
    readonly cgroup: RemoteCgroup;
    readonly stdin?: string | Uint8Array;
    readonly timeoutMs?: number;
    readonly maxOutputBytes?: number;
    readonly onStdoutChunk?: (chunk: Uint8Array) => void;
    readonly onSpawn?: () => void;
    /**
     * AI-823: for a command that must clean up after itself. An abort or the time limit sends
     * SIGTERM and this settles only once the process is gone; SIGKILL follows after the grace.
     */
    readonly stop?: { readonly signal: AbortSignal; readonly graceMs: number };
  },
  retryOptions?: RemoteStdioRetryOptions,
): Promise<RemoteCommandRunResult> {
  const maxBytes = input.maxOutputBytes ?? 4 * 1024 * 1024;
  return await new Promise<RemoteCommandRunResult>((resolve, reject) => {
    const stdoutChunks: Array<Buffer> = [];
    const stderrChunks: Array<Buffer> = [];
    let stdoutBytes = 0;
    let stderrBytes = 0;
    let stdoutTruncated = false;
    let stderrTruncated = false;
    let timedOut = false;
    let settled = false;
    let timer: ReturnType<typeof setTimeout> | undefined;

    const clearCommandTimer = () => {
      if (timer !== undefined) {
        clearTimeout(timer);
        timer = undefined;
      }
    };

    const finish = (code: number | null, signal: NodeJS.Signals | null) => {
      if (settled) return;
      settled = true;
      clearCommandTimer();
      input.stop?.signal.removeEventListener("abort", stop);
      resolve({
        code,
        signal,
        stdout: Buffer.concat(stdoutChunks).toString("utf8"),
        stderr: Buffer.concat(stderrChunks).toString("utf8"),
        stdoutTruncated,
        stderrTruncated,
        timedOut,
      });
    };

    const conn = new RemoteStdioConnection(
      target,
      {
        command: input.command,
        args: input.args,
        cwd: input.cwd,
        ...(input.env !== undefined ? { env: input.env } : {}),
        cgroup: input.cgroup,
        // The box gives a timed-out process five seconds; leave the longer grace to this side.
        timeoutMs: input.timeoutMs ? input.timeoutMs + (input.stop?.graceMs ?? 0) : 0,
      },
      {
        onSpawn: () => {
          input.onSpawn?.();
        },
        onRecoveryStart: () => {
          if (!stopping) clearCommandTimer();
        },
        onRecoveryEnd: () => {
          armCommandTimer();
        },
        onStdout: (chunk) => {
          input.onStdoutChunk?.(chunk);
          if (stdoutBytes < maxBytes) {
            const take = Math.min(chunk.byteLength, maxBytes - stdoutBytes);
            stdoutChunks.push(take === chunk.byteLength ? chunk : chunk.subarray(0, take));
            stdoutBytes += take;
            if (take < chunk.byteLength) stdoutTruncated = true;
          } else {
            stdoutTruncated = true;
          }
        },
        onStderr: (chunk) => {
          if (stderrBytes < maxBytes) {
            const take = Math.min(chunk.byteLength, maxBytes - stderrBytes);
            stderrChunks.push(take === chunk.byteLength ? chunk : chunk.subarray(0, take));
            stderrBytes += take;
            if (take < chunk.byteLength) stderrTruncated = true;
          } else {
            stderrTruncated = true;
          }
        },
        onExit: (code, signal) => finish(code, signal),
        onError: (err) => {
          if (settled) return;
          settled = true;
          clearCommandTimer();
          input.stop?.signal.removeEventListener("abort", stop);
          if (input.stop === undefined) {
            reject(err);
            return;
          }
          void conn.stopAndConfirm(LOST_PROCESS_WAIT_MS).then(() => reject(err));
        },
      },
      retryOptions,
    );

    let stopping = false;
    const stop = () => {
      if (settled || stopping) return;
      stopping = true;
      clearCommandTimer();
      conn.sendSignal("SIGTERM");
      timer = setTimeout(() => {
        conn.sendSignal("SIGKILL");
        timer = setTimeout(() => finish(null, "SIGKILL"), LOST_PROCESS_WAIT_MS);
      }, input.stop?.graceMs ?? 0);
    };

    const armCommandTimer = () => {
      if (stopping) return;
      clearCommandTimer();
      if (settled || input.timeoutMs === undefined || input.timeoutMs <= 0) return;
      timer = setTimeout(() => {
        timedOut = true;
        if (input.stop !== undefined) {
          stop();
          return;
        }
        conn.sendSignal("SIGKILL");
        finish(null, "SIGKILL");
      }, input.timeoutMs);
    };

    input.stop?.signal.addEventListener("abort", stop, { once: true });

    armCommandTimer();

    conn.start();
    if (input.stdin !== undefined) {
      const buf =
        typeof input.stdin === "string"
          ? Buffer.from(input.stdin, "utf8")
          : Buffer.from(input.stdin.buffer, input.stdin.byteOffset, input.stdin.byteLength);
      if (buf.byteLength > 0) {
        conn.sendStdin(buf);
      }
      conn.sendStdinEof();
    } else {
      conn.sendStdinEof();
    }
  });
}

export async function agentHealth(
  target: SessionBoxTarget,
  timeoutMs = 5_000,
): Promise<RemoteHealthResponse> {
  const { data } = await requestJson<RemoteHealthResponse>(target, {
    method: "GET",
    path: "/health",
    timeoutMs,
  });
  return data;
}

export async function agentBootstrap(
  target: SessionBoxTarget,
  payload: RemoteBootstrapRequest,
  timeoutMs = 120_000,
): Promise<RemoteBootstrapResponse> {
  const { data } = await requestJson<RemoteBootstrapResponse>(target, {
    method: "POST",
    path: "/bootstrap",
    body: payload,
    timeoutMs,
  });
  return data;
}

export async function agentSyncSecrets(
  target: SessionBoxTarget,
  payload: RemoteSecretsSyncRequest,
  timeoutMs = 15_000,
): Promise<RemoteSecretsSyncResponse> {
  const { data } = await requestJson<RemoteSecretsSyncResponse>(target, {
    method: "POST",
    path: "/secrets/sync",
    body: payload,
    timeoutMs,
  });
  return data;
}

export async function agentFsStat(
  target: SessionBoxTarget,
  absPath: string,
  timeoutMs = 10_000,
): Promise<RemoteFsStatResponse> {
  const { data } = await requestJson<RemoteFsStatResponse>(target, {
    method: "GET",
    path: `/fs/stat?path=${encodeURIComponent(absPath)}`,
    timeoutMs,
  });
  return data;
}

export async function agentFsList(
  target: SessionBoxTarget,
  absPath: string,
  timeoutMs = 10_000,
): Promise<ReadonlyArray<RemoteFsListEntry>> {
  const { data } = await requestJson<{ readonly entries: ReadonlyArray<RemoteFsListEntry> }>(
    target,
    {
      method: "GET",
      path: `/fs/list?path=${encodeURIComponent(absPath)}`,
      timeoutMs,
    },
  );
  return data.entries ?? [];
}

export async function agentFsRead(
  target: SessionBoxTarget,
  input: { readonly path: string; readonly offset?: number; readonly maxBytes?: number },
  timeoutMs = 15_000,
): Promise<RemoteFsReadResult> {
  const params = new URLSearchParams({ path: input.path });
  if (input.offset !== undefined) params.set("offset", String(input.offset));
  if (input.maxBytes !== undefined) params.set("maxBytes", String(input.maxBytes));
  let res: RawHttpResponse;
  try {
    res = await requestRaw(target, {
      method: "GET",
      path: `/fs/read?${params.toString()}`,
      timeoutMs,
    });
  } catch (cause) {
    throw new RemoteSessionTransportError({
      operation: "GET /fs/read",
      boxId: target.boxId,
      reason: cause instanceof Error ? cause.message : String(cause),
      cause,
    });
  }
  if (res.status < 200 || res.status >= 300) {
    throw new RemoteSessionTransportError({
      operation: "GET /fs/read",
      boxId: target.boxId,
      status: res.status,
      reason: res.body.toString("utf8").slice(0, 200) || `status ${res.status}`,
    });
  }
  const size = Number.parseInt(String(res.headers["x-file-size"] ?? res.body.byteLength), 10);
  const mtimeMs = Number.parseInt(String(res.headers["x-mtime-ms"] ?? "0"), 10);
  const realPath = String(res.headers["x-real-path"] ?? input.path);
  const truncated = String(res.headers["x-truncated"] ?? "0") === "1";
  return {
    bytes: res.body,
    size: Number.isFinite(size) ? size : res.body.byteLength,
    mtimeMs: Number.isFinite(mtimeMs) ? mtimeMs : 0,
    realPath,
    truncated,
  };
}

export async function agentFsWrite(
  target: SessionBoxTarget,
  input: {
    readonly path: string;
    readonly content: Buffer | Uint8Array | string;
    readonly mode?: number;
  },
  timeoutMs = 15_000,
): Promise<{ readonly ok: boolean; readonly size: number }> {
  const params = new URLSearchParams({ path: input.path });
  if (input.mode !== undefined) {
    params.set("mode", input.mode.toString(8));
  }
  const res = await requestRaw(target, {
    method: "PUT",
    path: `/fs/write?${params.toString()}`,
    headers: { "Content-Type": "application/octet-stream" },
    body: input.content,
    timeoutMs,
  });
  if (res.status < 200 || res.status >= 300) {
    throw new RemoteSessionTransportError({
      operation: "PUT /fs/write",
      boxId: target.boxId,
      status: res.status,
      reason: res.body.toString("utf8").slice(0, 200) || `status ${res.status}`,
    });
  }
  return JSON.parse(res.body.toString("utf8")) as { readonly ok: boolean; readonly size: number };
}

export interface AgentFsWriteFileOptions {
  readonly idleTimeoutMs?: number;
  readonly connectTimeoutMs?: number;
  readonly signal?: AbortSignal;
}

/**
 * Streams a local file directly to `PUT /fs/write` with zero full-file RAM buffering
 * and an activity-based idle timeout that resets on upload/socket/response progress.
 */
export async function agentFsWriteFile(
  target: SessionBoxTarget,
  input: {
    readonly path: string;
    readonly localPath: string;
    readonly mode?: number;
  },
  opts?: AgentFsWriteFileOptions,
): Promise<{ readonly ok: boolean; readonly size: number }> {
  const operation = "PUT /fs/write";
  const idleTimeoutMs = opts?.idleTimeoutMs ?? DEFAULT_FS_WRITE_IDLE_TIMEOUT_MS;
  const connectTimeoutMs = opts?.connectTimeoutMs ?? DEFAULT_HTTP_TIMEOUT_MS;
  const signal = opts?.signal;

  if (signal?.aborted) {
    throw new RemoteSessionTransportError({
      operation,
      boxId: target.boxId,
      reason: "upload aborted",
      cause: signal.reason,
    });
  }

  let fileHandle: NodeFS.promises.FileHandle;
  let stat: NodeFS.Stats;
  try {
    fileHandle = await NodeFS.promises.open(input.localPath, "r");
    try {
      stat = await fileHandle.stat();
    } catch (cause) {
      await fileHandle.close().catch(() => {});
      throw cause;
    }
  } catch (cause) {
    throw new RemoteSessionTransportError({
      operation,
      boxId: target.boxId,
      reason: cause instanceof Error ? cause.message : String(cause),
      cause,
    });
  }

  if (!stat.isFile()) {
    await fileHandle.close().catch(() => {});
    throw new RemoteSessionTransportError({
      operation,
      boxId: target.boxId,
      reason: `local path '${input.localPath}' is not a regular file`,
    });
  }

  const fileSize = stat.size;
  const params = new URLSearchParams({ path: input.path });
  if (input.mode !== undefined) {
    params.set("mode", input.mode.toString(8));
  }
  const reqPath = `/fs/write?${params.toString()}`;

  let socket: NodeNet.Socket;
  let hostHeader: string;
  try {
    ({ socket, hostHeader } = await openAgentSocket(target, connectTimeoutMs));
  } catch (cause) {
    await fileHandle.close().catch(() => {});
    throw new RemoteSessionTransportError({
      operation,
      boxId: target.boxId,
      reason: cause instanceof Error ? cause.message : String(cause),
      cause,
    });
  }

  if (signal?.aborted) {
    socket.destroy();
    await fileHandle.close().catch(() => {});
    throw new RemoteSessionTransportError({
      operation,
      boxId: target.boxId,
      reason: "upload aborted",
      cause: signal.reason,
    });
  }

  let readStream: NodeFS.ReadStream | null = null;
  if (fileSize === 0) {
    await fileHandle.close().catch(() => {});
  } else {
    readStream = fileHandle.createReadStream({
      autoClose: true,
      start: 0,
      end: fileSize - 1,
    });
  }

  let res: RawHttpResponse;
  try {
    res = await new Promise<RawHttpResponse>((resolve, reject) => {
      let settled = false;
      let responseReceived = false;
      let pendingWriteError: Error | null = null;
      let writeErrorGraceTimer: ReturnType<typeof setTimeout> | null = null;
      let bytesRead = 0;
      let idleTimer: ReturnType<typeof setTimeout> | null = null;

      const cleanup = () => {
        if (idleTimer !== null) {
          clearTimeout(idleTimer);
          idleTimer = null;
        }
        if (writeErrorGraceTimer !== null) {
          clearTimeout(writeErrorGraceTimer);
          writeErrorGraceTimer = null;
        }
        signal?.removeEventListener("abort", onAbort);
        socket.off("drain", resetIdleTimer);
        socket.off("data", resetIdleTimer);
        socket.off("close", onSocketClose);
      };

      const stopReadStream = () => {
        if (readStream !== null) {
          try {
            readStream.unpipe(req);
          } catch {
            // Ignore unpipe error if not attached.
          }
          if (!readStream.destroyed) {
            readStream.destroy();
          }
        }
      };

      const destroyAll = () => {
        stopReadStream();
        if (!req.destroyed) {
          req.destroy();
        }
        if (!socket.destroyed) {
          socket.destroy();
        }
      };

      const fail = (err: Error) => {
        if (settled) return;
        settled = true;
        cleanup();
        destroyAll();
        reject(err);
      };

      const isEarlyServerRejectWriteError = (err: Error): boolean => {
        const code = (err as NodeJS.ErrnoException).code;
        return (
          code === "EPIPE" ||
          code === "ECONNRESET" ||
          code === "ERR_STREAM_DESTROYED" ||
          code === "ERR_STREAM_PREMATURE_CLOSE"
        );
      };

      const handleWriteError = (err: Error) => {
        if (settled || responseReceived) return;
        stopReadStream();
        // When a server sends an early 413 and closes mid-upload, the 413 bytes may still be in
        // the receive buffer / in flight over the relay. Give the readable half a brief grace window.
        if (isEarlyServerRejectWriteError(err) && !socket.destroyed && socket.readable) {
          pendingWriteError ??= err;
          if (writeErrorGraceTimer === null) {
            writeErrorGraceTimer = setTimeout(
              () => {
                if (!settled && !responseReceived) {
                  fail(pendingWriteError ?? err);
                }
              },
              Math.min(idleTimeoutMs, 500),
            );
          }
          return;
        }
        fail(err);
      };

      const resetIdleTimer = () => {
        if (settled) return;
        if (idleTimer !== null) clearTimeout(idleTimer);
        idleTimer = setTimeout(() => {
          fail(new Error(`HTTP PUT ${reqPath} idle timeout after ${idleTimeoutMs}ms`));
        }, idleTimeoutMs);
      };

      const onAbort = () => {
        fail(new Error("upload aborted"));
      };

      const onSocketClose = () => {
        if (!settled && !responseReceived) {
          fail(
            pendingWriteError ?? new Error(`HTTP PUT ${reqPath} connection closed before response`),
          );
        }
      };

      const req = NodeHttp.request(
        {
          host: hostHeader.split(":")[0],
          port: Number.parseInt(hostHeader.split(":")[1] ?? "7051", 10),
          method: "PUT",
          path: reqPath,
          // Omit `agent`: `agent: false` constructs a fresh Agent that ignores `createConnection`.
          createConnection: () => socket,
          headers: {
            Host: hostHeader,
            Authorization: authHeader(target),
            Connection: "close",
            "Content-Type": "application/octet-stream",
            "Content-Length": String(fileSize),
          },
        },
        (response) => {
          responseReceived = true;
          if (writeErrorGraceTimer !== null) {
            clearTimeout(writeErrorGraceTimer);
            writeErrorGraceTimer = null;
          }
          resetIdleTimer();
          // Stop streaming the request body immediately on early 4xx/5xx (e.g. 413 on older AMIs).
          if (response.statusCode === undefined || response.statusCode >= 400) {
            stopReadStream();
          }
          const chunks: Array<Buffer> = [];
          response.on("data", (chunk: Buffer) => {
            resetIdleTimer();
            chunks.push(chunk);
          });
          response.on("end", () => {
            if (settled) return;
            settled = true;
            cleanup();
            stopReadStream();
            if (!socket.destroyed) {
              socket.destroy();
            }
            resolve({
              status: response.statusCode ?? 0,
              headers: response.headers,
              body: Buffer.concat(chunks),
            });
          });
          response.on("close", () => {
            if (!settled && !response.complete) {
              fail(new Error(`HTTP PUT ${reqPath} response stream closed prematurely`));
            }
          });
          response.on("error", (err) => fail(err));
        },
      );

      req.on("error", handleWriteError);
      req.on("drain", resetIdleTimer);
      req.on("socket", (s) => {
        if (s.isPaused()) s.resume();
      });
      if (req.socket && req.socket.isPaused()) {
        req.socket.resume();
      }
      socket.on("error", handleWriteError);
      socket.on("drain", resetIdleTimer);
      socket.on("data", resetIdleTimer);
      socket.on("close", onSocketClose);
      signal?.addEventListener("abort", onAbort, { once: true });

      resetIdleTimer();

      if (readStream === null) {
        req.end();
      } else {
        readStream.on("data", (chunk: Buffer | string) => {
          bytesRead += typeof chunk === "string" ? Buffer.byteLength(chunk) : chunk.byteLength;
          resetIdleTimer();
        });
        readStream.on("end", () => {
          if (!settled && !responseReceived && bytesRead !== fileSize) {
            fail(
              new Error(
                `local file '${input.localPath}' changed size while streaming (expected ${fileSize} bytes, read ${bytesRead})`,
              ),
            );
          }
        });
        readStream.on("error", (err) => {
          if (responseReceived) return;
          fail(err);
        });
        readStream.pipe(req);
      }
    });
  } catch (cause) {
    throw new RemoteSessionTransportError({
      operation,
      boxId: target.boxId,
      reason: cause instanceof Error ? cause.message : String(cause),
      cause,
    });
  }

  let parsed: unknown = null;
  if (res.body.byteLength > 0) {
    try {
      parsed = JSON.parse(res.body.toString("utf8"));
    } catch {
      if (res.status >= 200 && res.status < 300) {
        throw new RemoteSessionTransportError({
          operation,
          boxId: target.boxId,
          status: res.status,
          reason: "invalid JSON response",
        });
      }
    }
  }
  if (res.status < 200 || res.status >= 300) {
    const errText =
      typeof parsed === "object" && parsed !== null && "error" in parsed
        ? String((parsed as { error?: unknown }).error)
        : res.body.toString("utf8").slice(0, 200) || `status ${res.status}`;
    throw new RemoteSessionTransportError({
      operation,
      boxId: target.boxId,
      status: res.status,
      reason: errText,
    });
  }
  if (typeof parsed !== "object" || parsed === null) {
    throw new RemoteSessionTransportError({
      operation,
      boxId: target.boxId,
      status: res.status,
      reason: "invalid JSON response",
    });
  }
  const result = parsed as { readonly ok: boolean; readonly size: number };
  if (typeof result.size === "number" && result.size !== fileSize) {
    throw new RemoteSessionTransportError({
      operation,
      boxId: target.boxId,
      status: res.status,
      reason: `remote wrote ${result.size} bytes, expected ${fileSize}`,
    });
  }
  return result;
}

export async function agentFsRm(
  target: SessionBoxTarget,
  input: { readonly path: string; readonly recursive?: boolean },
  timeoutMs = 10_000,
): Promise<{ readonly ok: boolean; readonly existed: boolean }> {
  const params = new URLSearchParams({
    path: input.path,
    recursive: input.recursive ? "1" : "0",
  });
  const { data } = await requestJson<{ readonly ok: boolean; readonly existed: boolean }>(target, {
    method: "DELETE",
    path: `/fs/rm?${params.toString()}`,
    timeoutMs,
  });
  return data;
}

export async function agentAntigravityProbe(
  target: SessionBoxTarget,
  payload: {
    readonly profileDirectory: string;
    readonly paths: ReadonlyArray<RemoteAntigravityProbePath>;
  },
  timeoutMs = 15_000,
): Promise<ReadonlyArray<RemoteAntigravityProbeResultItem>> {
  const { data } = await requestJson<{
    readonly results: ReadonlyArray<RemoteAntigravityProbeResultItem>;
  }>(target, {
    method: "POST",
    path: "/antigravity/probe",
    body: payload,
    timeoutMs,
  });
  return data.results ?? [];
}

const PRIVATE_FLUSH_REFUSAL = "private sync flush incomplete before snapshot export";
/** The box refuses an archive over 400 MB encoded, so a whole answer always fits. */
const MAX_SNAPSHOT_ANSWER_BYTES = 420 * 1024 * 1024;
/** Runs on the box: its agent's own export, with the answer the route would have given. */
const SNAPSHOT_EXPORT_SCRIPT = `
import { readFileSync } from "node:fs";
const agent = "/srv/data/t4/remote/session-agent";
const { exportSnapshot } = await import(agent + "/snapshot.ts");
const roots = await import(agent + "/fs-ops.ts");
let answer;
try {
  const config = {
    homeDir: process.env.HOME,
    fsOps: {
      allowedRoots: roots.DEFAULT_ALLOWED_ROOTS,
      secretsDir: roots.DEFAULT_SECRETS_DIR,
      antigravityRoot: roots.DEFAULT_ANTIGRAVITY_ROOT,
    },
  };
  answer = { status: 200, data: exportSnapshot(config, JSON.parse(readFileSync(0, "utf8"))) };
} catch (error) {
  if (typeof error?.status !== "number") throw error;
  answer = { status: error.status, data: error.body ?? { error: error.message } };
}
process.stdout.write(JSON.stringify(answer));
`;

/**
 * t4 fork (AI-835): a box first sends its unsent ~/private files one by one and refuses the export
 * when that takes over 10 seconds. The archive holds none of them and T3 compares and copies them
 * itself before a disk may go (AI-818), so the export then runs without that step.
 */
async function requestSnapshotExport(
  target: SessionBoxTarget,
  payload: RemoteSnapshotExportRequest,
  timeoutMs: number,
): Promise<{ readonly status: number; readonly data: Record<string, unknown> }> {
  const startedAt = performance.now();
  const answer = await requestJson<Record<string, unknown>>(target, {
    method: "POST",
    path: "/snapshot/export",
    body: payload,
    timeoutMs,
    allowErrorStatus: true,
  });
  if (answer.status !== 503 || answer.data?.error !== PRIVATE_FLUSH_REFUSAL) return answer;
  const run = await runRemoteCommand(target, {
    command: "node",
    args: ["--no-warnings", "--input-type=module", "-e", SNAPSHOT_EXPORT_SCRIPT],
    cwd: "/",
    cgroup: "work",
    stdin: JSON.stringify(payload),
    timeoutMs: Math.max(1, timeoutMs - (performance.now() - startedAt)),
    maxOutputBytes: MAX_SNAPSHOT_ANSWER_BYTES,
  });
  if (run.code !== 0 || run.stdoutTruncated) {
    throw new RemoteSessionTransportError({
      operation: "snapshot export command",
      boxId: target.boxId,
      reason: run.timedOut
        ? "timed out"
        : run.stdoutTruncated
          ? "the answer was cut off"
          : run.stderr.trim().slice(-500) || `exit ${run.code ?? run.signal}`,
    });
  }
  return JSON.parse(run.stdout) as { status: number; data: Record<string, unknown> };
}

export async function agentSnapshotExport(
  target: SessionBoxTarget,
  payload: RemoteSnapshotExportRequest,
  timeoutMs = 180_000,
): Promise<RemoteSnapshotExportResult> {
  const { status, data } = await requestSnapshotExport(target, payload, timeoutMs);
  if (status === 413 && data?.error === "snapshot_too_large") {
    return {
      ok: false,
      tooLarge: true,
      totalBytes: Number(data.totalBytes ?? 0),
      maxBytes: Number(data.maxBytes ?? payload.maxBytes),
      offenders: Array.isArray(data.offenders)
        ? (data.offenders as ReadonlyArray<{ readonly path: string; readonly sizeBytes: number }>)
        : [],
    };
  }
  if (status < 200 || status >= 300 || data?.ok !== true) {
    throw new RemoteSessionTransportError({
      operation: "POST /snapshot/export",
      boxId: target.boxId,
      status,
      reason: typeof data?.error === "string" ? data.error : `status ${status}`,
    });
  }
  return {
    ok: true,
    sha256: String(data.sha256),
    sizeBytes: Number(data.sizeBytes ?? 0),
    createdAt: String(data.createdAt ?? DateTime.formatIso(DateTime.nowUnsafe())),
    archiveB64: String(data.archiveB64 ?? ""),
  };
}

export async function agentMediaCollect(
  target: SessionBoxTarget,
  paths: ReadonlyArray<string>,
  timeoutMs = 30_000,
): Promise<ReadonlyArray<RemoteMediaCollectFile>> {
  if (paths.length === 0) return [];
  const { data } = await requestJson<{ readonly files: ReadonlyArray<RemoteMediaCollectFile> }>(
    target,
    {
      method: "POST",
      path: "/media/collect",
      body: { paths },
      timeoutMs,
    },
  );
  return data.files ?? [];
}
