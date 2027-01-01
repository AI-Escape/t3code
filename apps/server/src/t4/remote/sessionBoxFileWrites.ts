// oxlint-disable effecttsgo/node-builtin-import -- temp file + rename writes, used from promise code.
/**
 * t4 fork (AI-827): how files copied from a Session Box are written. Off the main thread: on a busy
 * disk each `open` and `rename` there stopped all of T3 for up to 1.5 s.
 */
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodePath from "node:path";

// Node has four threads for every file call in T3, and a slow disk holds each one for a second.
const COPY_WRITES_AT_ONCE = 2;

let freeCopySlots = COPY_WRITES_AT_ONCE;
const waitingForCopySlot: Array<() => void> = [];

export async function withCopySlot<T>(work: () => Promise<T>): Promise<T> {
  if (freeCopySlots > 0) freeCopySlots -= 1;
  else await new Promise<void>((resolve) => waitingForCopySlot.push(resolve));
  try {
    return await work();
  } finally {
    const next = waitingForCopySlot.shift();
    if (next === undefined) freeCopySlots += 1;
    else next();
  }
}

const lastCopyTo = new Map<string, Promise<void>>();

/**
 * Runs work on one copied file after all work asked for that file before it, so an older copy never
 * lands last. `work` must not ask for a turn itself.
 */
export function inFileTurn<T>(filePath: string, work: () => Promise<T>): Promise<T> {
  const before = lastCopyTo.get(filePath) ?? Promise.resolve();
  const result = before.then(() => withCopySlot(work));
  const ended: Promise<void> = result
    .then(
      () => undefined,
      () => undefined,
    )
    .then(() => {
      if (lastCopyTo.get(filePath) === ended) lastCopyTo.delete(filePath);
    });
  lastCopyTo.set(filePath, ended);
  return result;
}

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
