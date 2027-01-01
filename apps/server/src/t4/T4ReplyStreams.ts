// oxlint-disable effecttsgo/node-builtin-import -- supervises long-lived local event-stream subprocesses and stats local config/sentinel files.
/**
 * t4 fork (AI-655): supervises an optional per-client event-stream subprocess (e.g. `usars events`)
 * that emits NDJSON event notices so `T4ReplyWatch` wakes immediately instead of polling on timers.
 */
import * as NodeFS from "node:fs";
import * as NodeFSP from "node:fs/promises";
import * as NodePath from "node:path";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";

import * as LaunchProcess from "./launchProcess.ts";
import * as T4Store from "./T4Store.ts";

const META_KEY = "reply-event-stream-state";
const DEFAULT_CONFIG_PATHS = [
  "/defaults/reply-streams.json",
  "/client/reply-streams.json",
] as const;
const DEFAULT_AFTER_FLAG = "--after";
const DEFAULT_FALLBACK_AFTER_SECONDS = 120;
const DEFAULT_HEARTBEAT_TIMEOUT_SECONDS = 180;
const DEFAULT_SECRETS_DIR = "/run/t4-secrets";

const IDLE_STOP_MS = 60_000;
const HEALTHY_RESET_MS = 60_000;
const SIGKILL_GRACE_MS = 5_000;
const UNSUPPORTED_BACKOFF_MS = 10 * 60_000;
const BACKOFF_MS = [2_000, 5_000, 15_000, 30_000, 60_000] as const;

const MAX_LINE_BYTES = 64 * 1024;
const SEEN_EVENT_ID_CAP = 5_000;
const EVENT_RING_CAP = 2_000;
const STDERR_LOG_INTERVAL_MS = 10_000;
const BAD_JSON_LOG_INTERVAL_MS = 30_000;

const EVENT_ID_RE = /^[A-Za-z0-9_.:-]+$/;
const NON_NEG_INT_RE = /^\d+$/;
const CONTROL_KINDS = new Set(["ready", "reset", "heartbeat", "status", "unsupported"]);

const StreamDefJson = Schema.Struct({
  name: Schema.String,
  clients: Schema.optional(Schema.Array(Schema.String)),
  command: Schema.String,
  afterFlag: Schema.optional(Schema.String),
  fallbackAfterSeconds: Schema.optional(Schema.Number),
  heartbeatTimeoutSeconds: Schema.optional(Schema.Number),
  restartOnChange: Schema.optional(Schema.Array(Schema.String)),
});

const StreamsConfigJson = Schema.Struct({
  streams: Schema.Array(StreamDefJson),
});
const decodeStreamsConfig = Schema.decodeUnknownSync(Schema.fromJsonString(StreamsConfigJson));
const decodeUnknownJson = Schema.decodeUnknownOption(Schema.fromJsonString(Schema.Unknown));

const StreamCursorEntry = Schema.Struct({
  lastEventId: Schema.String,
  updatedAt: Schema.Number,
});
const StreamStateMap = Schema.fromJsonString(Schema.Record(Schema.String, StreamCursorEntry));
const decodeStreamState = Schema.decodeUnknownEffect(StreamStateMap);
const encodeStreamState = Schema.encodeEffect(StreamStateMap);

export interface ReplyStreamEventRef {
  readonly kind: string;
  readonly key: string;
}

interface ReplyStreamDef {
  readonly name: string;
  readonly clients: ReadonlyArray<string> | undefined;
  readonly command: string;
  readonly afterFlag: string;
  readonly fallbackAfterSeconds: number;
  readonly heartbeatTimeoutSeconds: number;
  readonly restartOnChange: ReadonlyArray<string>;
}

export interface ReplyStreamStatus {
  readonly name: string;
  readonly command: string;
  readonly running: boolean;
  readonly connected: boolean;
  readonly pid: number | null;
  readonly lastEventId: string | null;
  readonly lastEventAt: string | null;
  readonly lastHeartbeatAt: string | null;
  readonly disconnectedSince: string | null;
  readonly fallbackActive: boolean;
  readonly subscribedWatchCount: number;
  readonly eventsReceived: number;
  readonly checksTriggered: number;
  readonly restarts: number;
  readonly lastError: string | null;
}

export interface ReplyStreamHandlers {
  readonly onEvent: (event: {
    readonly kind: string;
    readonly key: string;
    readonly id: string | null;
  }) => Effect.Effect<void>;
  readonly onReset: (reason: "reset" | "cold_ready") => Effect.Effect<void>;
}

export interface SpawnedStreamProcess {
  readonly pid: number | null;
  readonly onStdout: (listener: (chunk: string) => void) => void;
  readonly onStderr: (listener: (chunk: string) => void) => void;
  readonly onExit: (listener: (code: number | null, signal: NodeJS.Signals | null) => void) => void;
  readonly onError: (listener: (error: Error) => void) => void;
  readonly kill: (signal: NodeJS.Signals) => void;
}

export interface StreamSpawner {
  readonly spawn: (command: string, env: NodeJS.ProcessEnv) => SpawnedStreamProcess;
}

export interface T4ReplyStreamsOptions {
  readonly configPaths?: ReadonlyArray<string>;
  readonly env?: NodeJS.ProcessEnv;
  readonly spawner?: StreamSpawner;
  readonly secretsDir?: string;
}

export interface T4ReplyStreamsShape {
  /** Reconcile stream lifecycle against currently active watches (called on 30s sweep and state changes). */
  readonly sync: (
    activeWatches: ReadonlyArray<{
      readonly events?: ReadonlyArray<ReplyStreamEventRef> | undefined;
    }>,
  ) => Effect.Effect<void>;
  /** Register callbacks invoked when matching events or stream resets arrive. */
  readonly setHandlers: (handlers: ReplyStreamHandlers | null) => Effect.Effect<void>;
  /** Current monotonic in-memory sequence number (recorded before launching a check). */
  readonly currentSeq: () => number;
  /** True if any event since `startedSeq` matches `events`, or if a reset/ring wrap occurred. */
  readonly hasMatchingEventSince: (
    startedSeq: number,
    events: ReadonlyArray<ReplyStreamEventRef>,
  ) => boolean;
  /** True when a configured stream is connected (within heartbeat timeout) or within disconnect grace. */
  readonly isHealthyForFallback: (nowMs: number) => boolean;
  /** Timestamp when disconnect fallback began, or null if healthy / unconfigured. */
  readonly fallbackSince: (nowMs: number) => number | null;
  /** Increment checksTriggered metric when a stream event or reset runs a watch check. */
  readonly recordCheckTriggered: Effect.Effect<void>;
  /** Operator status snapshot for `GET /api/t4/reply-streams`. */
  readonly status: Effect.Effect<ReadonlyArray<ReplyStreamStatus>>;
  /** Operator restart for `POST /api/t4/reply-streams/restart`. */
  readonly restart: Effect.Effect<{
    readonly restarted: boolean;
    readonly streams: ReadonlyArray<ReplyStreamStatus>;
  }>;
  /** Wait until all already-queued stream stdout/exit/respawn signals have been processed. */
  readonly drain: Effect.Effect<void>;
}

export class T4ReplyStreams extends Context.Service<T4ReplyStreams, T4ReplyStreamsShape>()(
  "t3/t4/T4ReplyStreams",
) {}

const resolveActiveClient = (env: NodeJS.ProcessEnv): string => {
  const direct = env.T4_CLIENT?.trim();
  if (direct) return direct;
  const label = env.T4_LABEL?.trim();
  if (label && label.startsWith("t4-")) return label.slice(3).trim();
  return "";
};

const resolveConfigPaths = (
  options: T4ReplyStreamsOptions | undefined,
  env: NodeJS.ProcessEnv,
): ReadonlyArray<string> => {
  if (options?.configPaths !== undefined) return options.configPaths;
  const fromEnv = env.T4_REPLY_STREAMS_FILE?.trim();
  if (fromEnv) {
    return fromEnv
      .split(/[:,]/)
      .map((p) => p.trim())
      .filter((p) => p.length > 0);
  }
  return DEFAULT_CONFIG_PATHS;
};

const fingerprintPath = (filePath: string) =>
  Effect.promise(async () => {
    try {
      const lstat = await NodeFSP.lstat(filePath);
      if (lstat.isSymbolicLink()) {
        return `symlink:${lstat.mtimeMs}:${await NodeFSP.readlink(filePath)}`;
      }
      if (lstat.isFile() && lstat.size <= 4096) {
        return `file:${lstat.mtimeMs}:${lstat.size}:${await NodeFSP.readFile(filePath, "utf8")}`;
      }
      return `stat:${lstat.mtimeMs}:${lstat.size}`;
    } catch {
      return "missing";
    }
  });

const fingerprintConfigFiles = (paths: ReadonlyArray<string>): string =>
  paths
    .map((filePath) => {
      try {
        const stat = NodeFS.statSync(filePath);
        return `${filePath}:${stat.mtimeMs}:${stat.size}`;
      } catch {
        return `${filePath}:missing`;
      }
    })
    .join("|");

const sameStreamDef = (a: ReplyStreamDef | null, b: ReplyStreamDef | null): boolean => {
  if (a === b) return true;
  if (a === null || b === null) return false;
  if (
    a.name !== b.name ||
    a.command !== b.command ||
    a.afterFlag !== b.afterFlag ||
    a.fallbackAfterSeconds !== b.fallbackAfterSeconds ||
    a.heartbeatTimeoutSeconds !== b.heartbeatTimeoutSeconds ||
    a.restartOnChange.length !== b.restartOnChange.length
  ) {
    return false;
  }
  for (let i = 0; i < a.restartOnChange.length; i++) {
    if (a.restartOnChange[i] !== b.restartOnChange[i]) return false;
  }
  return true;
};

const positiveOrDefault = (value: number | undefined, fallback: number): number =>
  value !== undefined && Number.isFinite(value) && value > 0 ? value : fallback;

const normalizeEventId = (raw: unknown): string | null => {
  if (typeof raw === "number") {
    if (!Number.isSafeInteger(raw) || raw <= 0) return null;
    return String(raw);
  }
  if (typeof raw !== "string") return null;
  const trimmed = raw.trim();
  if (!trimmed || !EVENT_ID_RE.test(trimmed)) return null;
  if (NON_NEG_INT_RE.test(trimmed) && BigInt(trimmed) === 0n) return null;
  return trimmed;
};

const shouldAdvanceEventId = (prev: string | null, next: string): boolean => {
  if (prev === null) return true;
  if (prev === next) return false;
  if (NON_NEG_INT_RE.test(prev) && NON_NEG_INT_RE.test(next)) {
    return BigInt(next) > BigInt(prev);
  }
  return true;
};

const buildStreamCommand = (def: ReplyStreamDef, lastEventId: string | null): string => {
  const base = def.command.trim();
  const flag = def.afterFlag.trim();
  if (lastEventId !== null && flag.length > 0) {
    return `exec ${base} ${flag} ${lastEventId}`;
  }
  return `exec ${base}`;
};

const formatIsoOrNull = (ms: number | null): string | null =>
  ms === null ? null : DateTime.formatIso(DateTime.makeUnsafe(ms));

const nodeStreamSpawner: StreamSpawner = {
  spawn: (command, env) => {
    const child = LaunchProcess.spawn("bash", ["-c", command], {
      detached: true,
      stdio: ["ignore", "pipe", "pipe"],
      env,
    });
    child.stdout.setEncoding("utf8");
    child.stderr.setEncoding("utf8");
    return {
      get pid() {
        return child.pid ?? null;
      },
      onStdout: (listener) => {
        child.stdout.on("data", (chunk: string | Buffer) => {
          listener(typeof chunk === "string" ? chunk : chunk.toString("utf8"));
        });
      },
      onStderr: (listener) => {
        child.stderr.on("data", (chunk: string | Buffer) => {
          listener(typeof chunk === "string" ? chunk : chunk.toString("utf8"));
        });
      },
      onExit: (listener) => {
        child.on("exit", (code, signal) => listener(code, signal));
      },
      onError: (listener) => {
        child.on("error", listener);
      },
      kill: (signal) => {
        const killGroup = () => {
          if (child.pid !== undefined) {
            try {
              process.kill(-child.pid, signal);
              return;
            } catch {
              // Process group may already have exited or not be a group leader; fall back to child.kill.
            }
          }
          try {
            child.kill(signal);
          } catch {
            // Process already exited.
          }
        };
        // `child.kill` alone would keep the signal for bash and leave what it started.
        if (child.pid === undefined) child.once("spawn", killGroup);
        else killGroup();
      },
    };
  },
};

type StreamSignal =
  | { readonly _tag: "line"; readonly generation: number; readonly line: string }
  | { readonly _tag: "oversized"; readonly generation: number }
  | { readonly _tag: "stderr"; readonly generation: number; readonly text: string }
  | {
      readonly _tag: "exit";
      readonly generation: number;
      readonly code: number | null;
      readonly signal: NodeJS.Signals | null;
    }
  | { readonly _tag: "error"; readonly generation: number; readonly message: string }
  | { readonly _tag: "respawn"; readonly generation: number }
  | { readonly _tag: "fence"; readonly done: Deferred.Deferred<void> };

interface ActiveChild {
  readonly generation: number;
  readonly proc: SpawnedStreamProcess;
  readonly spawnedAt: number;
  readonly startedWithoutCursor: boolean;
  readonly secretsGenAtSpawn: string;
  readonly restartFingerprintsAtSpawn: ReadonlyMap<string, string>;
  exited: boolean;
  stopping: boolean;
  seenReadyOrEvent: boolean;
  coldReadyHandled: boolean;
  receivedUnsupported: boolean;
  connectedAt: number | null;
  explicitlyDisconnected: boolean;
  killTimerFiber: Fiber.Fiber<void, never> | null;
}

type ReadConfigFileResult =
  | { readonly kind: "missing" }
  | { readonly kind: "unreadable"; readonly error: string }
  | { readonly kind: "invalid"; readonly error: string }
  | { readonly kind: "ok"; readonly streams: ReadonlyArray<typeof StreamDefJson.Type> };

const readConfigFile = (filePath: string): ReadConfigFileResult => {
  let raw: string;
  try {
    raw = NodeFS.readFileSync(filePath, "utf8");
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === "ENOENT") return { kind: "missing" };
    return { kind: "unreadable", error: String(err) };
  }
  try {
    return { kind: "ok", streams: decodeStreamsConfig(raw).streams };
  } catch (err) {
    return { kind: "invalid", error: String(err) };
  }
};

const make = Effect.fn("t4.T4ReplyStreams.make")(function* (options?: T4ReplyStreamsOptions) {
  const store = yield* T4Store.T4Store;
  const scope = yield* Scope.Scope;
  const env = options?.env ?? process.env;
  const spawner = options?.spawner ?? nodeStreamSpawner;
  const configPaths = resolveConfigPaths(options, env);
  const activeClient = resolveActiveClient(env);
  const secretsGenPath = NodePath.join(
    options?.secretsDir ?? (env.T4_SECRETS_DIR?.trim() || DEFAULT_SECRETS_DIR),
    "gen",
  );

  const lifecycleLock = yield* Semaphore.make(1);
  const queue = yield* Queue.unbounded<StreamSignal>();

  let handlers: ReplyStreamHandlers | null = null;
  let activeDef: ReplyStreamDef | null = null;
  let lastConfigFingerprint: string | null = null;
  let shuttingDown = false;

  let generation = 0;
  let child: ActiveChild | null = null;
  let respawnFiber: Fiber.Fiber<void, never> | null = null;
  let nextRetryAt: number | null = null;
  let backoffAttempt = 0;
  let unsupportedBackoff = false;
  let loggedUnsupported = false;
  let lastSpawnSecretsGen: string | null = null;
  let lastSpawnRestartFingerprints: ReadonlyMap<string, string> = new Map();

  let subscribedWatchCount = 0;
  let idleSince: number | null = null;
  let connected = false;
  let lastEventId: string | null = null;
  let lastEventAt: number | null = null;
  let lastHeartbeatAt: number | null = null;
  let lastStdoutAt: number | null = null;
  let disconnectedSince: number | null = null;
  let eventsReceived = 0;
  let checksTriggered = 0;
  let restarts = 0;
  let lastError: string | null = null;

  let lastStderrLogAt = -Infinity;
  let lastBadJsonLogAt = -Infinity;

  let currentSeq = 0;
  let lastResetSeq = 0;
  let ringDroppedUpToSeq = 0;
  const eventRing: Array<{ readonly seq: number; readonly kind: string; readonly key: string }> =
    [];
  const seenEventIds = new Set<string>();

  const loadConfig = Effect.fnUntraced(function* () {
    const merged = new Map<string, ReplyStreamDef>();
    for (const filePath of configPaths) {
      const loaded = readConfigFile(filePath);
      if (loaded.kind === "missing") continue;
      if (loaded.kind === "unreadable") {
        yield* Effect.logWarning("t4.reply-streams.config-unreadable", {
          path: filePath,
          error: loaded.error,
        });
        continue;
      }
      if (loaded.kind === "invalid") {
        yield* Effect.logWarning("t4.reply-streams.config-invalid", {
          path: filePath,
          error: loaded.error,
        });
        continue;
      }
      for (const entry of loaded.streams) {
        const name = entry.name.trim();
        const command = entry.command.trim();
        if (!name || !command) continue;
        merged.set(name, {
          name,
          clients: entry.clients?.map((c) => c.trim()).filter((c) => c.length > 0),
          command,
          afterFlag: entry.afterFlag === undefined ? DEFAULT_AFTER_FLAG : entry.afterFlag.trim(),
          fallbackAfterSeconds: positiveOrDefault(
            entry.fallbackAfterSeconds,
            DEFAULT_FALLBACK_AFTER_SECONDS,
          ),
          heartbeatTimeoutSeconds: positiveOrDefault(
            entry.heartbeatTimeoutSeconds,
            DEFAULT_HEARTBEAT_TIMEOUT_SECONDS,
          ),
          restartOnChange: (entry.restartOnChange ?? [])
            .map((p) => p.trim())
            .filter((p) => p.length > 0),
        });
      }
    }
    for (const def of merged.values()) {
      if (def.clients !== undefined) {
        if (!activeClient || !def.clients.includes(activeClient)) continue;
      }
      return def;
    }
    return null;
  });

  const loadPersistedCursor = Effect.fnUntraced(function* (streamName: string) {
    const raw = yield* store.meta(META_KEY).pipe(Effect.orElseSucceed(() => undefined));
    if (raw === undefined) return null;
    const decoded = yield* decodeStreamState(raw).pipe(
      Effect.tapError((cause) => Effect.logWarning("t4.reply-streams.state-invalid", { cause })),
      Effect.orElseSucceed(() => ({}) as Record<string, typeof StreamCursorEntry.Type>),
    );
    const entry = decoded[streamName];
    return entry === undefined ? null : normalizeEventId(entry.lastEventId);
  });

  const persistCursor = Effect.fnUntraced(function* (streamName: string, nextId: string) {
    if (!shouldAdvanceEventId(lastEventId, nextId)) return;
    const now = yield* Clock.currentTimeMillis;
    const raw = yield* store.meta(META_KEY).pipe(Effect.orElseSucceed(() => undefined));
    const existing =
      raw === undefined
        ? ({} as Record<string, typeof StreamCursorEntry.Type>)
        : yield* decodeStreamState(raw).pipe(
            Effect.orElseSucceed(() => ({}) as Record<string, typeof StreamCursorEntry.Type>),
          );
    const persistedPrev = existing[streamName]
      ? normalizeEventId(existing[streamName].lastEventId)
      : null;
    if (!shouldAdvanceEventId(persistedPrev, nextId)) {
      if (activeDef?.name === streamName) lastEventId = persistedPrev;
      return;
    }
    const nextMap = {
      ...existing,
      [streamName]: { lastEventId: nextId, updatedAt: now },
    };
    const encoded = yield* encodeStreamState(nextMap).pipe(Effect.orElseSucceed(() => null));
    if (encoded === null) return;
    yield* store.setMeta(META_KEY, encoded).pipe(Effect.ignore);
    if (activeDef?.name === streamName) lastEventId = nextId;
  });

  const cancelRespawnTimer = Effect.gen(function* () {
    nextRetryAt = null;
    if (respawnFiber !== null) {
      const fiber = respawnFiber;
      respawnFiber = null;
      yield* Fiber.interrupt(fiber);
    }
  });

  // Helpers already covered by sync/restart/exit spans stay untraced.
  const stopCurrentChild = Effect.fnUntraced(function* (
    reason: "idle" | "restart" | "shutdown" | "heartbeat" | "unsupported",
  ) {
    if (child === null) return;
    const current = child;
    child = null;
    current.stopping = true;
    connected = false;
    if (current.killTimerFiber !== null) {
      const timer = current.killTimerFiber;
      current.killTimerFiber = null;
      yield* Fiber.interrupt(timer);
    }
    if (reason === "idle") {
      disconnectedSince = null;
    }
    if (current.exited) return;
    current.proc.kill("SIGTERM");
    if (reason === "shutdown") return;
    // Schedule SIGKILL fallback in case `uv`/Python ignores SIGTERM.
    const killFiber = yield* Effect.sleep(Duration.millis(SIGKILL_GRACE_MS)).pipe(
      Effect.andThen(
        Effect.sync(() => {
          if (!current.exited) current.proc.kill("SIGKILL");
        }),
      ),
      Effect.ignoreCause({ log: false }),
      Effect.forkIn(scope),
    );
    current.killTimerFiber = killFiber;
  });

  const captureRestartFingerprints = Effect.fnUntraced(function* (def: ReplyStreamDef) {
    const map = new Map<string, string>();
    for (const path of def.restartOnChange) {
      map.set(path, yield* fingerprintPath(path));
    }
    return map;
  });

  const restartFingerprintsChanged = Effect.fnUntraced(function* (
    def: ReplyStreamDef,
    previous: ReadonlyMap<string, string>,
  ) {
    if (def.restartOnChange.length !== previous.size) return true;
    for (const path of def.restartOnChange) {
      if (previous.get(path) !== (yield* fingerprintPath(path))) return true;
    }
    return false;
  });

  const spawnStream = Effect.fnUntraced(function* (isRestart: boolean) {
    if (shuttingDown || activeDef === null) return;
    yield* cancelRespawnTimer;
    const def = activeDef;
    if (lastEventId === null) {
      lastEventId = yield* loadPersistedCursor(def.name);
    }
    const restartFingerprints = yield* captureRestartFingerprints(def);
    const secretsGen = yield* fingerprintPath(secretsGenPath);
    // Shutdown does not wait for the lock: a process started after it would be left running.
    if (shuttingDown) return;
    const now = yield* Clock.currentTimeMillis;
    const gen = ++generation;
    const cmd = buildStreamCommand(def, lastEventId);
    lastSpawnRestartFingerprints = restartFingerprints;
    lastSpawnSecretsGen = secretsGen;
    const proc = spawner.spawn(cmd, env);

    const active: ActiveChild = {
      generation: gen,
      proc,
      spawnedAt: now,
      startedWithoutCursor: lastEventId === null,
      secretsGenAtSpawn: secretsGen,
      restartFingerprintsAtSpawn: restartFingerprints,
      exited: false,
      stopping: false,
      seenReadyOrEvent: false,
      coldReadyHandled: false,
      receivedUnsupported: false,
      connectedAt: null,
      explicitlyDisconnected: false,
      killTimerFiber: null,
    };
    child = active;
    connected = false;
    lastStdoutAt = null;
    if (disconnectedSince === null) disconnectedSince = now;
    if (isRestart) restarts += 1;

    let lineBuf = "";
    let discardingOversized = false;

    proc.onStdout((chunk) => {
      let cursor = 0;
      while (cursor < chunk.length) {
        const nl = chunk.indexOf("\n", cursor);
        if (nl === -1) {
          const tail = chunk.slice(cursor);
          if (!discardingOversized) {
            if (
              Buffer.byteLength(lineBuf, "utf8") + Buffer.byteLength(tail, "utf8") >
              MAX_LINE_BYTES
            ) {
              lineBuf = "";
              discardingOversized = true;
              Queue.offerUnsafe(queue, { _tag: "oversized", generation: gen });
            } else {
              lineBuf += tail;
            }
          }
          break;
        }
        const part = chunk.slice(cursor, nl);
        cursor = nl + 1;
        if (discardingOversized) {
          discardingOversized = false;
          lineBuf = "";
          continue;
        }
        const combined = lineBuf + part;
        lineBuf = "";
        if (Buffer.byteLength(combined, "utf8") > MAX_LINE_BYTES) {
          Queue.offerUnsafe(queue, { _tag: "oversized", generation: gen });
          continue;
        }
        const trimmed = combined.endsWith("\r") ? combined.slice(0, -1) : combined;
        if (trimmed.length > 0) {
          Queue.offerUnsafe(queue, { _tag: "line", generation: gen, line: trimmed });
        }
      }
    });

    proc.onStderr((chunk) => {
      const text = chunk.trim();
      if (text.length > 0) {
        Queue.offerUnsafe(queue, { _tag: "stderr", generation: gen, text });
      }
    });

    proc.onExit((code, signal) => {
      active.exited = true;
      Queue.offerUnsafe(queue, { _tag: "exit", generation: gen, code, signal });
    });

    proc.onError((err) => {
      Queue.offerUnsafe(queue, { _tag: "error", generation: gen, message: err.message });
    });

    yield* Effect.logInfo("t4.reply-streams.started", {
      stream: def.name,
      afterId: lastEventId,
      isRestart,
    });
  });

  const scheduleRespawn = Effect.fnUntraced(function* (gen: number, delayMs: number, now: number) {
    yield* cancelRespawnTimer;
    if (shuttingDown || subscribedWatchCount === 0 || activeDef === null) return;
    nextRetryAt = now + delayMs;
    respawnFiber = yield* Effect.sleep(Duration.millis(delayMs)).pipe(
      Effect.andThen(
        Effect.sync(() => {
          Queue.offerUnsafe(queue, { _tag: "respawn", generation: gen });
        }),
      ),
      Effect.ignoreCause({ log: false }),
      Effect.forkIn(scope),
    );
  });

  const resetBackoffState = () => {
    backoffAttempt = 0;
    unsupportedBackoff = false;
    loggedUnsupported = false;
  };

  const reloadConfigIfChanged = Effect.fnUntraced(function* (spawnOnChange: boolean) {
    const fp = fingerprintConfigFiles(configPaths);
    if (fp === lastConfigFingerprint) return false;
    lastConfigFingerprint = fp;
    const nextDef = yield* loadConfig();
    const changed = !sameStreamDef(activeDef, nextDef);
    if (!changed) return false;
    const prevName = activeDef?.name ?? null;
    activeDef = nextDef;
    if (nextDef === null) {
      lastEventId = null;
      seenEventIds.clear();
      resetBackoffState();
      yield* cancelRespawnTimer;
      yield* stopCurrentChild("restart");
      return true;
    }
    if (prevName !== nextDef.name) {
      seenEventIds.clear();
      lastEventId = yield* loadPersistedCursor(nextDef.name);
    }
    resetBackoffState();
    yield* cancelRespawnTimer;
    if (child !== null) {
      yield* stopCurrentChild("restart");
      if (spawnOnChange && subscribedWatchCount > 0) {
        yield* spawnStream(true);
      }
    }
    return true;
  });

  const handleLine = Effect.fnUntraced(function* (gen: number, rawLine: string) {
    if (child === null || child.generation !== gen || activeDef === null) return;
    const current = child;
    const def = activeDef;
    const now = yield* Clock.currentTimeMillis;

    const decoded = decodeUnknownJson(rawLine);
    if (decoded._tag === "None") {
      if (now - lastBadJsonLogAt >= BAD_JSON_LOG_INTERVAL_MS) {
        lastBadJsonLogAt = now;
        yield* Effect.logWarning("t4.reply-streams.bad-json", {
          stream: def.name,
          sample: rawLine.slice(0, 200),
        });
      }
      return;
    }
    const parsed = decoded.value;
    if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) {
      if (now - lastBadJsonLogAt >= BAD_JSON_LOG_INTERVAL_MS) {
        lastBadJsonLogAt = now;
        yield* Effect.logWarning("t4.reply-streams.bad-json", {
          stream: def.name,
          sample: rawLine.slice(0, 200),
        });
      }
      return;
    }

    const msg = parsed as Record<string, unknown>;
    const rawKind = typeof msg.kind === "string" ? msg.kind.trim() : "";
    const rawType = typeof msg.type === "string" ? msg.type.trim() : "";
    const control = CONTROL_KINDS.has(rawKind)
      ? rawKind
      : CONTROL_KINDS.has(rawType)
        ? rawType
        : null;

    if (control === "ready") {
      connected = true;
      current.seenReadyOrEvent = true;
      current.explicitlyDisconnected = false;
      current.connectedAt ??= now;
      disconnectedSince = null;
      lastHeartbeatAt = now;
      lastStdoutAt = now;
      lastError = null;
      unsupportedBackoff = false;
      loggedUnsupported = false;
      const readyId = normalizeEventId(msg.id);
      if (current.startedWithoutCursor && !current.coldReadyHandled && subscribedWatchCount > 0) {
        current.coldReadyHandled = true;
        lastResetSeq = ++currentSeq;
        if (handlers !== null) {
          yield* handlers.onReset("cold_ready").pipe(Effect.ignoreCause({ log: true }));
        }
      }
      if (readyId !== null) {
        yield* persistCursor(def.name, readyId);
      }
      return;
    }

    if (control === "reset") {
      connected = true;
      current.seenReadyOrEvent = true;
      current.explicitlyDisconnected = false;
      current.connectedAt ??= now;
      disconnectedSince = null;
      lastHeartbeatAt = now;
      lastStdoutAt = now;
      lastError = null;
      unsupportedBackoff = false;
      loggedUnsupported = false;
      lastResetSeq = ++currentSeq;
      if (handlers !== null) {
        yield* handlers.onReset("reset").pipe(Effect.ignoreCause({ log: true }));
      }
      const resetId = normalizeEventId(msg.id);
      if (resetId !== null) {
        yield* persistCursor(def.name, resetId);
      }
      return;
    }

    if (control === "heartbeat") {
      lastHeartbeatAt = now;
      lastStdoutAt = now;
      if (!current.explicitlyDisconnected) {
        connected = true;
        current.connectedAt ??= now;
        disconnectedSince = null;
      }
      return;
    }

    if (control === "status") {
      lastHeartbeatAt = now;
      lastStdoutAt = now;
      if (typeof msg.connected === "boolean") {
        connected = msg.connected;
        current.explicitlyDisconnected = !msg.connected;
        if (msg.connected) {
          current.seenReadyOrEvent = true;
          current.connectedAt ??= now;
          disconnectedSince = null;
          lastError = null;
          unsupportedBackoff = false;
          loggedUnsupported = false;
        } else {
          current.connectedAt = null;
          disconnectedSince ??= now;
        }
      }
      return;
    }

    if (control === "unsupported") {
      current.receivedUnsupported = true;
      connected = false;
      current.connectedAt = null;
      disconnectedSince ??= now;
      const reason = typeof msg.reason === "string" ? msg.reason.trim() : "";
      lastError = reason ? reason.slice(0, 300) : "stream reported unsupported";
      unsupportedBackoff = true;
      if (!loggedUnsupported) {
        loggedUnsupported = true;
        yield* Effect.logInfo("t4.reply-streams.unsupported", {
          stream: def.name,
          reason: lastError,
        });
      }
      yield* lifecycleLock.withPermits(1)(
        Effect.gen(function* () {
          if (child?.generation !== gen) return;
          yield* stopCurrentChild("unsupported");
          yield* scheduleRespawn(gen, UNSUPPORTED_BACKOFF_MS, now);
        }),
      );
      return;
    }

    // Event notice: non-empty `kind` (not control) and non-empty `key`.
    const rawKey = typeof msg.key === "string" ? msg.key.trim() : "";
    if (!rawKind || !rawKey) return;

    connected = true;
    current.seenReadyOrEvent = true;
    current.explicitlyDisconnected = false;
    current.connectedAt ??= now;
    disconnectedSince = null;
    lastHeartbeatAt = now;
    lastStdoutAt = now;
    lastError = null;
    unsupportedBackoff = false;
    loggedUnsupported = false;

    const eventId = normalizeEventId(msg.id);
    if (eventId !== null && seenEventIds.has(eventId)) {
      // Replayed within the reconnect overlap window; still keep cursor monotonic.
      yield* persistCursor(def.name, eventId);
      return;
    }
    if (eventId !== null) {
      if (seenEventIds.size >= SEEN_EVENT_ID_CAP) {
        const oldest = seenEventIds.values().next().value;
        if (oldest !== undefined) seenEventIds.delete(oldest);
      }
      seenEventIds.add(eventId);
    }

    const seq = ++currentSeq;
    eventRing.push({ seq, kind: rawKind, key: rawKey });
    if (eventRing.length > EVENT_RING_CAP) {
      const evicted = eventRing.shift();
      if (evicted !== undefined) ringDroppedUpToSeq = evicted.seq;
    }
    lastEventAt = now;
    eventsReceived += 1;

    // Restart-safe ordering: mark matching watches pending in t4_meta BEFORE advancing lastEventId.
    if (handlers !== null) {
      yield* handlers
        .onEvent({ kind: rawKind, key: rawKey, id: eventId })
        .pipe(Effect.ignoreCause({ log: true }));
    }
    if (eventId !== null) {
      yield* persistCursor(def.name, eventId);
    }
  });

  const handleExit = (gen: number, code: number | null, signal: NodeJS.Signals | null) =>
    lifecycleLock.withPermits(1)(
      Effect.gen(function* () {
        if (child === null || child.generation !== gen) return;
        const exitedChild = child;
        child = null;
        if (exitedChild.killTimerFiber !== null) {
          const timer = exitedChild.killTimerFiber;
          exitedChild.killTimerFiber = null;
          yield* Fiber.interrupt(timer);
        }
        if (exitedChild.stopping || shuttingDown) return;

        const now = yield* Clock.currentTimeMillis;
        connected = false;
        disconnectedSince ??= now;
        if (exitedChild.connectedAt !== null && now - exitedChild.connectedAt >= HEALTHY_RESET_MS) {
          backoffAttempt = 0;
        }

        const isUnsupported =
          exitedChild.receivedUnsupported ||
          (!exitedChild.seenReadyOrEvent && (code === 2 || code === 127));

        if (isUnsupported) {
          unsupportedBackoff = true;
          lastError = exitedChild.receivedUnsupported
            ? (lastError ?? "stream reported unsupported")
            : `stream exited ${code} (unsupported)`;
          if (!loggedUnsupported) {
            loggedUnsupported = true;
            yield* Effect.logInfo("t4.reply-streams.unsupported", {
              stream: activeDef?.name,
              code,
            });
          }
          yield* scheduleRespawn(gen, UNSUPPORTED_BACKOFF_MS, now);
          return;
        }

        const idx = Math.min(backoffAttempt, BACKOFF_MS.length - 1);
        const delayMs = BACKOFF_MS[idx]!;
        backoffAttempt += 1;
        lastError = signal ? `exited with signal ${signal}` : `exited with code ${code ?? "null"}`;
        yield* Effect.logWarning("t4.reply-streams.exited", {
          stream: activeDef?.name,
          code,
          signal,
          retryInMs: delayMs,
        });
        yield* scheduleRespawn(gen, delayMs, now);
      }),
    );

  const handleRespawn = (gen: number) =>
    lifecycleLock.withPermits(1)(
      Effect.gen(function* () {
        if (shuttingDown || generation !== gen) return;
        nextRetryAt = null;
        respawnFiber = null;
        if (child !== null || subscribedWatchCount === 0 || activeDef === null) return;
        yield* spawnStream(true);
      }),
    );

  // Single FIFO consumer preserves strict stdout ordering and restart-safe cursor persistence.
  const consumer = Effect.forever(
    Queue.take(queue).pipe(
      Effect.flatMap((sig) => {
        switch (sig._tag) {
          case "line":
            return handleLine(sig.generation, sig.line);
          case "oversized":
            return Effect.gen(function* () {
              const now = yield* Clock.currentTimeMillis;
              if (now - lastBadJsonLogAt >= BAD_JSON_LOG_INTERVAL_MS) {
                lastBadJsonLogAt = now;
                yield* Effect.logWarning("t4.reply-streams.line-too-large", {
                  stream: activeDef?.name,
                  maxBytes: MAX_LINE_BYTES,
                });
              }
            });
          case "stderr":
            return Effect.gen(function* () {
              if (child === null || child.generation !== sig.generation) return;
              const now = yield* Clock.currentTimeMillis;
              if (now - lastStderrLogAt >= STDERR_LOG_INTERVAL_MS) {
                lastStderrLogAt = now;
                yield* Effect.logWarning("t4.reply-streams.stderr", {
                  stream: activeDef?.name,
                  stderr: sig.text.slice(0, 500),
                });
              }
            });
          case "error":
            return lifecycleLock.withPermits(1)(
              Effect.gen(function* () {
                if (child === null || child.generation !== sig.generation) return;
                const failedChild = child;
                child = null;
                failedChild.exited = true;
                if (failedChild.killTimerFiber !== null) {
                  const timer = failedChild.killTimerFiber;
                  failedChild.killTimerFiber = null;
                  yield* Fiber.interrupt(timer);
                }
                if (failedChild.stopping || shuttingDown) return;
                const now = yield* Clock.currentTimeMillis;
                connected = false;
                disconnectedSince ??= now;
                const idx = Math.min(backoffAttempt, BACKOFF_MS.length - 1);
                const delayMs = BACKOFF_MS[idx]!;
                backoffAttempt += 1;
                lastError = sig.message.slice(0, 300);
                yield* Effect.logWarning("t4.reply-streams.spawn-error", {
                  stream: activeDef?.name,
                  error: lastError,
                  retryInMs: delayMs,
                });
                yield* scheduleRespawn(sig.generation, delayMs, now);
              }),
            );
          case "exit":
            return handleExit(sig.generation, sig.code, sig.signal);
          case "respawn":
            return handleRespawn(sig.generation);
          case "fence":
            return Deferred.succeed(sig.done, undefined).pipe(Effect.asVoid);
        }
      }),
      Effect.ignoreCause({ log: true }),
    ),
  );

  const consumerFiber = yield* Effect.forkIn(consumer, scope);

  // Load initial config and persisted cursor without spawning (lazy spawn).
  yield* lifecycleLock.withPermits(1)(reloadConfigIfChanged(false));

  yield* Effect.addFinalizer(() =>
    Effect.gen(function* () {
      shuttingDown = true;
      yield* cancelRespawnTimer;
      yield* stopCurrentChild("shutdown");
      yield* Queue.shutdown(queue);
      yield* Fiber.interrupt(consumerFiber);
    }).pipe(Effect.ignoreCause({ log: false })),
  );

  const isHealthyForFallback = (nowMs: number): boolean => {
    if (activeDef === null) return false;
    if (unsupportedBackoff) return false;
    const heartbeatMs = activeDef.heartbeatTimeoutSeconds * 1_000;
    const fallbackMs = activeDef.fallbackAfterSeconds * 1_000;
    if (child !== null && connected) {
      const anchor = lastStdoutAt ?? child.spawnedAt;
      return nowMs - anchor < heartbeatMs;
    }
    if (disconnectedSince !== null) {
      return nowMs - disconnectedSince < fallbackMs;
    }
    return false;
  };

  const fallbackSince = (nowMs: number): number | null => {
    if (activeDef === null) return null;
    if (isHealthyForFallback(nowMs)) return null;
    if (unsupportedBackoff) return disconnectedSince ?? nowMs;
    const heartbeatMs = activeDef.heartbeatTimeoutSeconds * 1_000;
    const fallbackMs = activeDef.fallbackAfterSeconds * 1_000;
    if (child !== null && connected) {
      const anchor = lastStdoutAt ?? child.spawnedAt;
      return anchor + heartbeatMs;
    }
    if (disconnectedSince !== null) {
      return disconnectedSince + fallbackMs;
    }
    return nowMs;
  };

  const buildStatus = (nowMs: number): ReadonlyArray<ReplyStreamStatus> => {
    if (activeDef === null) return [];
    return [
      {
        name: activeDef.name,
        command: activeDef.command,
        running: child !== null && !child.exited,
        connected,
        pid: child !== null && !child.exited ? child.proc.pid : null,
        lastEventId,
        lastEventAt: formatIsoOrNull(lastEventAt),
        lastHeartbeatAt: formatIsoOrNull(lastHeartbeatAt),
        disconnectedSince: formatIsoOrNull(disconnectedSince),
        fallbackActive: subscribedWatchCount > 0 && !isHealthyForFallback(nowMs),
        subscribedWatchCount,
        eventsReceived,
        checksTriggered,
        restarts,
        lastError,
      },
    ];
  };

  const sync: T4ReplyStreamsShape["sync"] = Effect.fn("t4.T4ReplyStreams.sync")(
    function* (activeWatches) {
      yield* lifecycleLock.withPermits(1)(
        Effect.gen(function* () {
          if (shuttingDown) return;
          const now = yield* Clock.currentTimeMillis;
          const count = activeWatches.filter((w) => (w.events?.length ?? 0) > 0).length;
          subscribedWatchCount = count;

          yield* reloadConfigIfChanged(true);
          if (activeDef === null) return;
          const def = activeDef;

          if (count === 0) {
            if (child !== null) {
              if (idleSince === null) {
                idleSince = now;
              } else if (now - idleSince > IDLE_STOP_MS) {
                idleSince = null;
                yield* cancelRespawnTimer;
                yield* stopCurrentChild("idle");
                yield* Effect.logInfo("t4.reply-streams.stopped-idle", { stream: def.name });
              }
            } else {
              idleSince = null;
              yield* cancelRespawnTimer;
            }
            return;
          }

          idleSince = null;

          if (child !== null) {
            const running = child;
            const secretsChanged =
              (yield* fingerprintPath(secretsGenPath)) !== running.secretsGenAtSpawn;
            const sentinelChanged = yield* restartFingerprintsChanged(
              def,
              running.restartFingerprintsAtSpawn,
            );
            if (secretsChanged || sentinelChanged) {
              yield* Effect.logInfo("t4.reply-streams.restarting-on-change", {
                stream: def.name,
                secretsChanged,
                sentinelChanged,
              });
              resetBackoffState();
              yield* stopCurrentChild("restart");
              yield* spawnStream(true);
              return;
            }

            const heartbeatMs = def.heartbeatTimeoutSeconds * 1_000;
            const anchor = lastStdoutAt ?? running.spawnedAt;
            if (now - anchor >= heartbeatMs) {
              lastError = `heartbeat timeout after ${def.heartbeatTimeoutSeconds}s`;
              disconnectedSince ??= now;
              yield* Effect.logWarning("t4.reply-streams.heartbeat-timeout", {
                stream: def.name,
                timeoutSeconds: def.heartbeatTimeoutSeconds,
              });
              yield* stopCurrentChild("heartbeat");
              yield* spawnStream(true);
            }
            return;
          }

          // Not currently running, >= 1 subscribed watch.
          const secretsChangedWhileStopped =
            lastSpawnSecretsGen !== null &&
            (yield* fingerprintPath(secretsGenPath)) !== lastSpawnSecretsGen;
          const sentinelChangedWhileStopped =
            def.restartOnChange.length > 0 &&
            lastSpawnRestartFingerprints.size > 0 &&
            (yield* restartFingerprintsChanged(def, lastSpawnRestartFingerprints));
          if (secretsChangedWhileStopped || sentinelChangedWhileStopped) {
            resetBackoffState();
            yield* cancelRespawnTimer;
            yield* spawnStream(true);
            return;
          }
          if (nextRetryAt !== null && now < nextRetryAt) return;
          yield* spawnStream(backoffAttempt > 0 || unsupportedBackoff);
        }),
      );
    },
  );

  const restart: T4ReplyStreamsShape["restart"] = lifecycleLock
    .withPermits(1)(
      Effect.gen(function* () {
        const now = yield* Clock.currentTimeMillis;
        yield* reloadConfigIfChanged(false);
        resetBackoffState();
        yield* cancelRespawnTimer;
        if (activeDef === null) {
          return { restarted: false, streams: buildStatus(now) };
        }
        const wasRunning = child !== null;
        if (wasRunning) {
          yield* stopCurrentChild("restart");
        }
        if (subscribedWatchCount > 0) {
          yield* spawnStream(true);
          return { restarted: true, streams: buildStatus(yield* Clock.currentTimeMillis) };
        }
        return { restarted: false, streams: buildStatus(now) };
      }),
    )
    .pipe(Effect.withSpan("t4.T4ReplyStreams.restart"));

  const hasMatchingEventSince: T4ReplyStreamsShape["hasMatchingEventSince"] = (
    startedSeq,
    events,
  ) => {
    if (events.length === 0) return false;
    if (lastResetSeq > startedSeq) return true;
    if (ringDroppedUpToSeq > startedSeq) return true;
    for (let i = eventRing.length - 1; i >= 0; i--) {
      const entry = eventRing[i]!;
      if (entry.seq <= startedSeq) break;
      for (const target of events) {
        if (entry.kind === target.kind && entry.key === target.key) return true;
      }
    }
    return false;
  };

  const drain: T4ReplyStreamsShape["drain"] = Effect.gen(function* () {
    const done = yield* Deferred.make<void>();
    Queue.offerUnsafe(queue, { _tag: "fence", done });
    yield* Deferred.await(done);
  });

  const setHandlers: T4ReplyStreamsShape["setHandlers"] = Effect.fnUntraced(function* (
    next: ReplyStreamHandlers | null,
  ) {
    yield* Effect.sync(() => {
      handlers = next;
    });
  });

  return T4ReplyStreams.of({
    sync,
    setHandlers,
    currentSeq: () => currentSeq,
    hasMatchingEventSince,
    isHealthyForFallback,
    fallbackSince,
    recordCheckTriggered: Effect.sync(() => {
      checksTriggered += 1;
    }),
    status: Clock.currentTimeMillis.pipe(Effect.map(buildStatus)),
    restart,
    drain,
  });
});

export const layer = Layer.effect(T4ReplyStreams, make());

export const layerWithOptions = (options: T4ReplyStreamsOptions) =>
  Layer.effect(T4ReplyStreams, make(options));
