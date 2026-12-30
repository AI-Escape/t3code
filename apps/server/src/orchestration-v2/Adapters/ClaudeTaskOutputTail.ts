import * as Deferred from "effect/Deferred";
import { directoryCandidateNames } from "@t3tools/shared/directoryEntries";
import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";
import * as Result from "effect/Result";

// t4 fork (AI-770): remote Session Box `/fs/read` support for ClaudeTaskOutputTail.
import * as T4SessionBoxManager from "../../t4/remote/T4SessionBoxManager.ts";
import type { T4SessionBoxRow } from "../../t4/remote/T4SessionBoxStore.ts";

/** The SDK withholds stdout until tool results; tail task_started files for live output.
 * The private Claude layout can change; failures omit live output and retain the final result. */

const CLAUDE_TASK_OUTPUT_POLL_MS = 250;
const REMOTE_LOCATE_POLL_MS = 1_000;
const REMOTE_ACTIVE_POLL_MS = 1_000;
const REMOTE_BASE_POLL_MS = 2_000;
const REMOTE_IDLE_POLL_MS = 4_000;
const REMOTE_IDLE_BACKOFF_POLLS = 3;
const MAX_REMOTE_CONSECUTIVE_ERRORS = 3;
/** Bound discovery when Claude never writes the file. */
const MAX_LOCATE_ATTEMPTS = 40;
const MAX_REMOTE_LOCATE_ATTEMPTS = 15;
/** Skip ahead of fast writers; only the tail is displayed. */
const MAX_READ_BYTES = 256 * 1024;

interface RemoteBoxTarget {
  readonly manager: T4SessionBoxManager.T4SessionBoxManager["Service"];
  readonly box: T4SessionBoxRow;
}

type LocateResult =
  | { readonly kind: "found"; readonly path: string }
  | { readonly kind: "missing" }
  | { readonly kind: "transient_error" }
  | { readonly kind: "unavailable" };

const refreshRunningRemoteBox = Effect.fnUntraced(function* (remote: RemoteBoxTarget) {
  const fresh = yield* remote.manager.getBoxById(remote.box.boxId).pipe(NodeSqliteClient.readOnly);
  if (fresh === null || fresh.state !== "running") return null;
  return { manager: remote.manager, box: fresh } satisfies RemoteBoxTarget;
});

/** Claude Code's per-user temp root, or none where it has no uid (Windows). */
export function claudeTaskOutputRoot(
  environment: Readonly<Record<string, string | undefined>> | undefined,
  path: Path.Path,
  cwd: string | null,
  platform: NodeJS.Platform,
): string | undefined {
  const uid = process.getuid?.();
  if (uid === undefined) return undefined;
  // Claude Code's macOS build falls back to /tmp and ignores the TMPDIR that
  // launchd always sets. Its other builds use `os.tmpdir()`, which reads these
  // from the environment it was launched with. A relative value is relative
  // to Claude's working directory, not this server's.
  const fallback =
    platform === "darwin"
      ? "/tmp"
      : environment?.TMPDIR || environment?.TMP || environment?.TEMP || "/tmp";
  const base = environment?.CLAUDE_CODE_TMPDIR?.trim() || fallback;
  return path.resolve(cwd ?? ".", base, `claude-${uid}`);
}

const isNotFoundBoxError = (error: unknown): boolean => {
  if (typeof error !== "object" || error === null) return false;
  if ("status" in error && error.status === 404) return true;
  if ("cause" in error && typeof error.cause === "object" && error.cause !== null) {
    return "status" in error.cause && error.cause.status === 404;
  }
  return false;
};

const locate = Effect.fn("ClaudeTaskOutputTail.locate")(function* (input: {
  readonly root: string;
  readonly sessionId: string;
  readonly taskId: string;
  readonly remote?: RemoteBoxTarget;
}): Effect.fn.Return<LocateResult, never, FileSystem.FileSystem | Path.Path> {
  const path = yield* Path.Path;
  if (input.remote !== undefined) {
    const entriesResult = yield* Effect.result(
      input.remote.manager.fsList(input.remote.box, input.root, { wakeIfStopped: false }),
    );
    if (Result.isFailure(entriesResult)) {
      return isNotFoundBoxError(entriesResult.failure)
        ? { kind: "missing" }
        : { kind: "transient_error" };
    }
    if (entriesResult.success === null) {
      return { kind: "unavailable" };
    }
    for (const entry of entriesResult.success) {
      if (entry.type !== "dir") continue;
      const candidate = path.join(
        input.root,
        entry.name,
        input.sessionId,
        "tasks",
        `${input.taskId}.output`,
      );
      const statResult = yield* Effect.result(
        input.remote.manager.fsStat(input.remote.box, candidate, { wakeIfStopped: false }),
      );
      if (Result.isFailure(statResult)) {
        return { kind: "transient_error" };
      }
      if (statResult.success === null) {
        return { kind: "unavailable" };
      }
      if (statResult.success.exists) return { kind: "found", path: candidate };
    }
    return { kind: "missing" };
  }
  const fileSystem = yield* FileSystem.FileSystem;
  const projects = yield* fileSystem.readDirectoryEntries(input.root).pipe(
    Effect.map(directoryCandidateNames),
    Effect.orElseSucceed(() => []),
  );
  for (const project of projects) {
    const candidate = path.join(
      input.root,
      project,
      input.sessionId,
      "tasks",
      `${input.taskId}.output`,
    );
    if (yield* fileSystem.exists(candidate).pipe(Effect.orElseSucceed(() => false))) {
      return { kind: "found", path: candidate };
    }
  }
  return { kind: "missing" };
});

/** Complete stop on tool result or turn end, then await the effect; it performs a final read before returning. */
export const tailClaudeTaskOutput = Effect.fn("ClaudeTaskOutputTail.tail")(function* (input: {
  readonly root: string;
  readonly sessionId: string;
  readonly taskId: string;
  readonly stop: Deferred.Deferred<void>;
  readonly onChunk: (chunk: string) => Effect.Effect<void>;
  readonly threadId?: string;
  readonly cwd?: string;
}) {
  const fileSystem = yield* FileSystem.FileSystem;
  // t4 fork (AI-770): read Claude task output files via `/fs/read` when thread runs on a Session Box.
  const boxesOpt = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
  let remote: RemoteBoxTarget | undefined;
  if (Option.isSome(boxesOpt) && (input.threadId || input.cwd)) {
    const box =
      (input.threadId
        ? yield* boxesOpt.value.getBoxForThread(input.threadId).pipe(NodeSqliteClient.readOnly)
        : null) ??
      (input.cwd
        ? yield* boxesOpt.value.getBoxForPath(input.cwd).pipe(NodeSqliteClient.readOnly)
        : null);
    if (box !== null && box.state === "running") {
      remote = { manager: boxesOpt.value, box };
    }
  }
  const pause = (durationMs: number) =>
    Deferred.await(input.stop).pipe(
      Effect.as(true),
      Effect.timeoutOrElse({
        duration: durationMs,
        orElse: () => Effect.succeed(false),
      }),
    );
  const maxLocateAttempts = remote !== undefined ? MAX_REMOTE_LOCATE_ATTEMPTS : MAX_LOCATE_ATTEMPTS;
  const locatePollMs = remote !== undefined ? REMOTE_LOCATE_POLL_MS : CLAUDE_TASK_OUTPUT_POLL_MS;
  let filePath: string | undefined;
  let locateErrors = 0;
  for (let attempt = 0; filePath === undefined; attempt += 1) {
    if (remote !== undefined && attempt > 0) {
      const freshRemote = yield* refreshRunningRemoteBox(remote);
      if (freshRemote === null) return;
      remote = freshRemote;
    }
    const located = yield* locate({ ...input, ...(remote !== undefined ? { remote } : {}) });
    if (located.kind === "found") {
      filePath = located.path;
      break;
    }
    if (located.kind === "unavailable") return;
    if (located.kind === "transient_error") {
      locateErrors += 1;
      if (locateErrors >= MAX_REMOTE_CONSECUTIVE_ERRORS) return;
    } else {
      locateErrors = 0;
    }
    const retryDelayMs =
      located.kind === "transient_error"
        ? Math.min(REMOTE_IDLE_POLL_MS, REMOTE_BASE_POLL_MS * locateErrors)
        : locatePollMs;
    if (attempt + 1 >= maxLocateAttempts || (yield* pause(retryDelayMs))) return;
  }
  let decoder = new TextDecoder("utf-8", { fatal: false });
  let offset = 0;
  let unchangedPolls = 0;
  let consecutiveRemoteErrors = 0;
  let last = yield* Deferred.isDone(input.stop);
  const flushDecoder = Effect.fnUntraced(function* () {
    const rest = decoder.decode();
    if (rest.length > 0) yield* input.onChunk(rest);
  });
  const nextRemoteIdlePollMs = () => {
    unchangedPolls += 1;
    return unchangedPolls >= REMOTE_IDLE_BACKOFF_POLLS ? REMOTE_IDLE_POLL_MS : REMOTE_BASE_POLL_MS;
  };
  while (true) {
    let size: number;
    if (remote !== undefined) {
      const freshRemote = yield* refreshRunningRemoteBox(remote);
      if (freshRemote === null) {
        yield* flushDecoder();
        return;
      }
      remote = freshRemote;
      const statResult = yield* Effect.result(
        remote.manager.fsStat(remote.box, filePath, { wakeIfStopped: false }),
      );
      if (Result.isFailure(statResult)) {
        consecutiveRemoteErrors += 1;
        if (last || consecutiveRemoteErrors >= MAX_REMOTE_CONSECUTIVE_ERRORS) {
          yield* flushDecoder();
          return;
        }
        last = yield* pause(nextRemoteIdlePollMs());
        continue;
      }
      if (statResult.success === null) {
        yield* flushDecoder();
        return;
      }
      consecutiveRemoteErrors = 0;
      const info = statResult.success;
      size = info.exists && info.size !== undefined ? info.size : offset;
    } else {
      size = yield* fileSystem.stat(filePath).pipe(
        Effect.map((info) => Number(info.size)),
        Effect.orElseSucceed(() => offset),
      );
    }
    if (size < offset) {
      offset = 0;
      decoder = new TextDecoder("utf-8", { fatal: false });
    }
    let bytesRead = false;
    if (size > offset) {
      const start = size - offset > MAX_READ_BYTES ? size - MAX_READ_BYTES : offset;
      let bytes: Option.Option<Uint8Array>;
      if (remote !== undefined) {
        const readResult = yield* Effect.result(
          remote.manager.fsRead(
            remote.box,
            { path: filePath, offset: start, maxBytes: size - start },
            { wakeIfStopped: false },
          ),
        );
        if (Result.isFailure(readResult)) {
          consecutiveRemoteErrors += 1;
          if (last || consecutiveRemoteErrors >= MAX_REMOTE_CONSECUTIVE_ERRORS) {
            yield* flushDecoder();
            return;
          }
          last = yield* pause(nextRemoteIdlePollMs());
          continue;
        }
        if (readResult.success === null) {
          yield* flushDecoder();
          return;
        }
        consecutiveRemoteErrors = 0;
        bytes = Option.some(new Uint8Array(readResult.success.bytes));
      } else {
        bytes = yield* Effect.scoped(
          Effect.gen(function* () {
            const handle = yield* fileSystem.open(filePath, { flag: "r" });
            yield* handle.seek(BigInt(start), "start");
            return yield* handle.readAlloc(size - start);
          }),
        ).pipe(Effect.orElseSucceed(() => Option.none<Uint8Array>()));
      }
      if (Option.isSome(bytes)) {
        if (bytes.value.byteLength > 0) bytesRead = true;
        // Skipped output must not splice two unrelated lines together.
        const skipped = start > offset;
        let first = 0;
        if (skipped) {
          // Reset partial UTF-8 bytes, and skip the rest of a code point the cut landed inside.
          decoder = new TextDecoder("utf-8", { fatal: false });
          while (((bytes.value[first] ?? 0) & 0xc0) === 0x80) first += 1;
        }
        offset = start + bytes.value.byteLength;
        const text =
          (skipped ? "\n" : "") + decoder.decode(bytes.value.subarray(first), { stream: true });
        if (text.length > 0) yield* input.onChunk(text);
      }
    }
    if (last) {
      yield* flushDecoder();
      return;
    }
    let pollMs = CLAUDE_TASK_OUTPUT_POLL_MS;
    if (remote !== undefined) {
      if (bytesRead) {
        unchangedPolls = 0;
        pollMs = REMOTE_ACTIVE_POLL_MS;
      } else {
        pollMs = nextRemoteIdlePollMs();
      }
    }
    last = yield* pause(pollMs);
  }
});
