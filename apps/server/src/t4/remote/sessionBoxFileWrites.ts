// oxlint-disable effecttsgo/node-builtin-import -- temp file + rename writes, used from promise code.
/**
 * t4 fork (AI-827): how files copied from a Session Box are written. Off the main thread: on a busy
 * disk each `open` and `rename` there stopped all of T3 for up to 1.5 s.
 */
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";
import * as Effect from "effect/Effect";

// Node has four threads for every file call in T3, and a slow disk holds each one for a second.
export const COPY_WRITES_AT_ONCE = 2;

/** Who waits, in order. The first ones have their turn, so leaving is the same at any time. */
type Line = Set<() => void>;

interface Turn {
  readonly came: Promise<void>;
  /** Also gives up one that did not come yet. */
  readonly end: () => void;
}

const standIn = (line: Line, atOnce: number): Turn => {
  const { promise: came, resolve: comes } = Promise.withResolvers<void>();
  const callFirst = () => {
    for (const first of line.values().take(atOnce)) first();
  };
  line.add(comes);
  callFirst();
  return {
    came,
    end: () => {
      line.delete(comes);
      callFirst();
    },
  };
};

/** Who writes a file or waits to, by its path. */
export const fileLines = new Map<string, Line>();
const copySlots: Line = new Set();

const standInFileLine = (filePath: string): Turn => {
  const line = fileLines.get(filePath) ?? new Set();
  fileLines.set(filePath, line);
  const { came, end } = standIn(line, 1);
  return {
    came,
    end: () => {
      end();
      if (line.size === 0) fileLines.delete(filePath);
    },
  };
};

/** A turn at a file with a copy slot, or only a slot. A wait for the file holds no slot. */
export const takeTurn = (filePath?: string): Turn => {
  const file = filePath === undefined ? undefined : standInFileLine(filePath);
  let slot: Turn | undefined;
  let hasEnded = false;
  const takeSlot = async () => {
    await file?.came;
    if (hasEnded) return;
    slot = standIn(copySlots, COPY_WRITES_AT_ONCE);
    await slot.came;
  };
  return {
    came: takeSlot(),
    end: () => {
      hasEnded = true;
      slot?.end();
      file?.end();
    },
  };
};

let askForTurn = takeTurn;

/**
 * The main thread keeps the lines for the thread that takes files from the boxes too (AI-964): both
 * write the same files. Not Node's locks: two threads can hold one of those at once (`gitTurns`).
 */
export const askMainThreadForTurns = (ask: typeof takeTurn): void => {
  askForTurn = ask;
};

const untilTurnComes = (turn: Turn, signal: AbortSignal) =>
  new Promise<void>((resolve, reject) => {
    const giveUp = () => reject(signal.reason);
    signal.addEventListener("abort", giveUp, { once: true });
    void turn.came.then(() => {
      signal.removeEventListener("abort", giveUp);
      resolve();
    });
  });

const inTurn = async <T>(
  filePath: string | undefined,
  work: () => Promise<T>,
  signal: AbortSignal | undefined,
): Promise<T> => {
  signal?.throwIfAborted();
  const turn = askForTurn(filePath);
  try {
    await (signal === undefined ? turn.came : untilTurnComes(turn, signal));
    signal?.throwIfAborted();
    return await work();
  } finally {
    turn.end();
  }
};

/** Runs `work` in one of the slots. `signal` ends the wait for one, not the work. */
export const withCopySlot = <T>(work: () => Promise<T>, signal?: AbortSignal): Promise<T> =>
  inTurn(undefined, work, signal);

/**
 * Runs work on one copied file after all work asked for that file before it, so an older copy never
 * lands last. `work` must not ask for a turn itself. An aborted `signal` rejects instead of starting.
 */
export const inFileTurn = <T>(
  filePath: string,
  work: () => Promise<T>,
  signal?: AbortSignal,
): Promise<T> => inTurn(filePath, work, signal);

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
