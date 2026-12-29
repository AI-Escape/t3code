import * as Deferred from "effect/Deferred";
import { directoryCandidateNames } from "@t3tools/shared/directoryEntries";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Option from "effect/Option";
import * as Path from "effect/Path";

// t4 fork (AI-770): remote Session Box `/fs/read` support for ClaudeTaskOutputTail.
import * as T4SessionBoxManager from "../../t4/remote/T4SessionBoxManager.ts";
import type { T4SessionBoxRow } from "../../t4/remote/T4SessionBoxStore.ts";

/** The SDK withholds stdout until tool results; tail task_started files for live output.
 * The private Claude layout can change; failures omit live output and retain the final result. */

const CLAUDE_TASK_OUTPUT_POLL_MS = 250;
/** Bound discovery when Claude never writes the file. */
const MAX_LOCATE_ATTEMPTS = 40;
/** Skip ahead of fast writers; only the tail is displayed. */
const MAX_READ_BYTES = 256 * 1024;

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

const locate = Effect.fn("ClaudeTaskOutputTail.locate")(function* (input: {
  readonly root: string;
  readonly sessionId: string;
  readonly taskId: string;
  readonly remote?: {
    readonly manager: T4SessionBoxManager.T4SessionBoxManager["Service"];
    readonly box: T4SessionBoxRow;
  };
}) {
  const path = yield* Path.Path;
  if (input.remote !== undefined) {
    const entries = yield* input.remote.manager
      .fsList(input.remote.box, input.root, { wakeIfStopped: false })
      .pipe(Effect.orElseSucceed(() => null));
    if (entries === null) return Option.none<string>();
    for (const entry of entries) {
      if (entry.type !== "dir") continue;
      const candidate = path.join(
        input.root,
        entry.name,
        input.sessionId,
        "tasks",
        `${input.taskId}.output`,
      );
      const st = yield* input.remote.manager
        .fsStat(input.remote.box, candidate, { wakeIfStopped: false })
        .pipe(Effect.orElseSucceed(() => null));
      if (st?.exists) return Option.some(candidate);
    }
    return Option.none<string>();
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
      return Option.some(candidate);
    }
  }
  return Option.none<string>();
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
  let remote:
    | {
        readonly manager: T4SessionBoxManager.T4SessionBoxManager["Service"];
        readonly box: T4SessionBoxRow;
      }
    | undefined;
  if (Option.isSome(boxesOpt) && (input.threadId || input.cwd)) {
    const box =
      (input.threadId ? yield* boxesOpt.value.getBoxForThread(input.threadId) : null) ??
      (input.cwd ? yield* boxesOpt.value.getBoxForPath(input.cwd) : null);
    if (box !== null && box.state === "running") {
      remote = { manager: boxesOpt.value, box };
    }
  }
  const pause = Deferred.await(input.stop).pipe(
    Effect.as(true),
    Effect.timeoutOrElse({
      duration: CLAUDE_TASK_OUTPUT_POLL_MS,
      orElse: () => Effect.succeed(false),
    }),
  );
  let file = Option.none<string>();
  for (let attempt = 0; Option.isNone(file); attempt += 1) {
    file = yield* locate({ ...input, ...(remote !== undefined ? { remote } : {}) });
    if (Option.isSome(file)) break;
    if (attempt + 1 >= MAX_LOCATE_ATTEMPTS || (yield* pause)) return;
  }
  const filePath = file.value;
  let decoder = new TextDecoder("utf-8", { fatal: false });
  let offset = 0;
  let last = yield* Deferred.isDone(input.stop);
  while (true) {
    const size =
      remote !== undefined
        ? yield* remote.manager.fsStat(remote.box, filePath, { wakeIfStopped: false }).pipe(
            Effect.map((info) => (info?.exists && info.size !== undefined ? info.size : offset)),
            Effect.orElseSucceed(() => offset),
          )
        : yield* fileSystem.stat(filePath).pipe(
            Effect.map((info) => Number(info.size)),
            Effect.orElseSucceed(() => offset),
          );
    if (size < offset) {
      offset = 0;
      decoder = new TextDecoder("utf-8", { fatal: false });
    }
    if (size > offset) {
      const start = size - offset > MAX_READ_BYTES ? size - MAX_READ_BYTES : offset;
      const bytes =
        remote !== undefined
          ? yield* remote.manager
              .fsRead(
                remote.box,
                { path: filePath, offset: start, maxBytes: size - start },
                { wakeIfStopped: false },
              )
              .pipe(
                Effect.map((res) =>
                  res !== null ? Option.some(new Uint8Array(res.bytes)) : Option.none<Uint8Array>(),
                ),
                Effect.orElseSucceed(() => Option.none<Uint8Array>()),
              )
          : yield* Effect.scoped(
              Effect.gen(function* () {
                const handle = yield* fileSystem.open(filePath, { flag: "r" });
                yield* handle.seek(BigInt(start), "start");
                return yield* handle.readAlloc(size - start);
              }),
            ).pipe(Effect.orElseSucceed(() => Option.none<Uint8Array>()));
      if (Option.isSome(bytes)) {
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
      const rest = decoder.decode();
      if (rest.length > 0) yield* input.onChunk(rest);
      return;
    }
    last = yield* pause;
  }
});
