// oxlint-disable effecttsgo/node-builtin-import -- hashes and packs the worker file it sends.
/**
 * t4 fork (AI-823): runs T3's own code on a Session Box, for work that needs the box's files. A
 * worker (`session-box-<name>-worker.ts`) reads one request on stdin and answers on stdout. Its file
 * is sent once per version, so a box that is already running needs no new image.
 */
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeUtil from "node:util";

import * as Effect from "effect/Effect";

import * as T4SessionBoxManager from "./T4SessionBoxManager.ts";
import type { T4SessionBoxRow } from "./T4SessionBoxStore.ts";

export type SessionBoxWorkerName = "checkpoint" | "antigravity";

const WORKER_MISSING_EXIT_CODE = 97;
const RUN_WORKER_SCRIPT = `[ -f "$1" ] || exit ${WORKER_MISSING_EXIT_CODE}; exec node --no-warnings "$1"`;

const readWorker = async (name: SessionBoxWorkerName) => {
  const file = `session-box-${name}-worker.mjs`;
  if (!import.meta.url.endsWith(".ts")) {
    return NodeFSP.readFile(new URL(`./${file}`, import.meta.url));
  }
  const outDir = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), `t3-${name}-pack-`));
  try {
    const script = new URL("../../../scripts/session-box-worker-pack.ts", import.meta.url).pathname;
    await NodeUtil.promisify(NodeChildProcess.execFile)(process.execPath, [script, outDir, name]);
    return await NodeFSP.readFile(NodePath.join(outDir, file));
  } finally {
    await NodeFSP.rm(outDir, { recursive: true, force: true });
  }
};

const workers = new Map<
  SessionBoxWorkerName,
  Promise<{ readonly path: string; readonly content: Buffer }>
>();

export const loadSessionBoxWorker = (name: SessionBoxWorkerName) => {
  const loaded = workers.get(name);
  if (loaded !== undefined) return loaded;
  const loading = readWorker(name).then(
    (content) => {
      const version = NodeCrypto.createHash("sha256").update(content).digest("hex").slice(0, 16);
      return { path: `/tmp/t3-${name}-worker-${version}.mjs`, content };
    },
    (cause) => {
      workers.delete(name);
      throw cause;
    },
  );
  workers.set(name, loading);
  return loading;
};

/** `null` when the box is not running and `wakeIfStopped` is false. */
export const runSessionBoxWorker = Effect.fn("runSessionBoxWorker")(function* (
  boxes: T4SessionBoxManager.T4SessionBoxManager["Service"],
  box: T4SessionBoxRow,
  name: SessionBoxWorkerName,
  input: {
    readonly stdin: string;
    readonly timeoutMs: number;
    readonly stopGraceMs?: number;
    readonly wakeIfStopped: boolean;
  },
) {
  const { path, content } = yield* Effect.tryPromise({
    try: () => loadSessionBoxWorker(name),
    catch: (cause) =>
      new T4SessionBoxManager.T4SessionBoxError({
        operation: "load-worker",
        boxId: box.boxId,
        reason: cause instanceof Error ? cause.message : String(cause),
        cause,
      }),
  });
  const run = boxes.runCommand(box.boxId, {
    command: "sh",
    args: ["-c", RUN_WORKER_SCRIPT, "sh", path],
    // The worktree itself may be missing, which the worker answers for.
    cwd: "/",
    cgroup: "work",
    ...input,
  });
  const result = yield* run;
  if (result?.code !== WORKER_MISSING_EXIT_CODE) return result;
  yield* boxes.fsWrite(box, { path, content, mode: 0o600 }, { wakeIfStopped: input.wakeIfStopped });
  return yield* run;
});
