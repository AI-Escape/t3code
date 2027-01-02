// oxlint-disable effecttsgo/node-builtin-import -- temp file + rename writes, used from promise code.
/**
 * t4 fork (AI-827): how files copied from a Session Box are written. Off the main thread: on a busy
 * disk each `open` and `rename` there stopped all of T3 for up to 1.5 s.
 */
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as NodeWorkerThreads from "node:worker_threads";
import * as Effect from "effect/Effect";

// Node has four threads for every file call in T3, and a slow disk holds each one for a second.
export const COPY_WRITES_AT_ONCE = 2;

/**
 * Lines that all of T3's threads stand in (AI-923): the thread that takes files from the boxes and
 * the main thread, which copies them too, write the same files. First come, first served. A thread
 * that dies leaves its places.
 */
const inLine = <T>(name: string, work: () => Promise<T>, signal?: AbortSignal): Promise<T> =>
  NodeWorkerThreads.locks.request(
    `t4-box-files:${name}`,
    signal === undefined ? {} : { signal },
    work,
  );

/** Node 26 looks at the lines of a thread that died only when somebody asks for a place again. */
export const moveLinesOn = (): Promise<void> => inLine("moved-on", async () => undefined);

/** Resolves with the way to give the slot back. Only the first in line may ask. */
const takeFreeCopySlot = () =>
  new Promise<() => void>((resolve) => {
    const taken = new AbortController();
    for (let slot = 0; slot < COPY_WRITES_AT_ONCE; slot += 1) {
      inLine(
        `slot-${slot}`,
        async () => {
          if (taken.signal.aborted) return;
          taken.abort();
          await new Promise<void>((giveBack) => resolve(giveBack));
        },
        taken.signal,
      ).catch(() => undefined);
    }
  });

/** Runs `work` in one of the slots. `signal` ends the wait for one, not the work. */
export async function withCopySlot<T>(work: () => Promise<T>, signal?: AbortSignal): Promise<T> {
  const giveBack = await inLine("slots", takeFreeCopySlot, signal);
  try {
    signal?.throwIfAborted();
    return await work();
  } finally {
    giveBack();
  }
}

/**
 * Runs work on one copied file after all work asked for that file before it, so an older copy never
 * lands last. `work` must not ask for a turn itself. An aborted `signal` rejects instead of starting.
 */
export const inFileTurn = <T>(
  filePath: string,
  work: () => Promise<T>,
  signal?: AbortSignal,
): Promise<T> => inLine(`file:${filePath}`, () => withCopySlot(work, signal), signal);

/**
 * A copy for a request: once begun it ends, also when the request is cut off. One still waiting for
 * its turn never begins, or a server that stops waits for all of them on a slow disk (AI-834). The
 * box got no answer, so it sends the file again.
 */
export const copyForRequest = <T, E>(input: {
  readonly try: (signal: AbortSignal) => Promise<T>;
  readonly catch: (cause: unknown) => E;
}): Effect.Effect<T, E> =>
  Effect.callback<T, E>((resume) => {
    const gaveUp = new AbortController();
    const ended = input.try(gaveUp.signal).then(
      (value) => resume(Effect.succeed(value)),
      (cause: unknown) => resume(Effect.fail(input.catch(cause))),
    );
    return Effect.promise(() => {
      gaveUp.abort();
      return ended;
    });
  });

/** Puts `data` in place of `filePath` in one step, so nobody reads half a file. */
export async function replaceFile(
  filePath: string,
  data: Buffer | string,
  mode: number,
  mtimeMs?: number | null,
): Promise<void> {
  const tmp = `${filePath}.${process.pid}.${NodeCrypto.randomBytes(6).toString("hex")}.tmp`;
  try {
    await NodeFS.promises.writeFile(tmp, data, { mode });
    // Best effort on filesystems without POSIX modes or times.
    await NodeFS.promises.chmod(tmp, mode).catch(() => undefined);
    if (mtimeMs != null && Number.isFinite(mtimeMs) && mtimeMs > 0) {
      await NodeFS.promises.utimes(tmp, mtimeMs / 1000, mtimeMs / 1000).catch(() => undefined);
    }
    await NodeFS.promises.rename(tmp, filePath);
  } catch (cause) {
    await NodeFS.promises.rm(tmp, { force: true }).catch(() => undefined);
    throw cause;
  }
}

/** `replaceFile`, with the folders above it made first. */
export async function writeFileAtomically(
  filePath: string,
  data: Buffer | string,
  mode = 0o644,
): Promise<void> {
  await NodeFS.promises.mkdir(NodePath.dirname(filePath), { recursive: true });
  await replaceFile(filePath, data, mode);
}
