/** t4 fork (AI-962): the thread `LocalSnapshotExportThread` starts. It packs one session's files. */
import * as NodeWorkerThreads from "node:worker_threads";

import * as Schema from "effect/Schema";

import type {
  SnapshotCommandEnd,
  SnapshotExportThreadData,
  SnapshotExportThreadMessage,
  SnapshotExportThreadReply,
} from "./LocalSnapshotExportThread.ts";
import {
  LocalSnapshotFailure,
  packLocalWorktree,
  setLocalSnapshotHost,
} from "./T4LocalSnapshotExport.ts";

const main = NodeWorkerThreads.parentPort!;
const { input, work } = NodeWorkerThreads.workerData as SnapshotExportThreadData;
const encodeFailure = Schema.encodeSync(LocalSnapshotFailure);
const reply = (message: SnapshotExportThreadReply) => {
  // oxlint-disable-next-line unicorn/require-post-message-target-origin -- a worker thread has no origin.
  main.postMessage(message);
};

const running = new Map<number, (end: SnapshotCommandEnd) => void>();
let nextId = 0;
let onGitTurn = () => {};
main.on("message", (message: SnapshotExportThreadMessage) => {
  if (message.type === "git-turn") {
    onGitTurn();
    return;
  }
  running.get(message.id)?.(message.end);
  running.delete(message.id);
});

setLocalSnapshotHost({
  execFile: async (command, args, options) => {
    const id = nextId++;
    const end = await new Promise<SnapshotCommandEnd>((resolve) => {
      running.set(id, resolve);
      reply({ type: "run", id, command, args, options });
    });
    if ("failure" in end) throw new Error(end.failure);
    const { stdout, stderr } = end;
    return { ...end, stdout: Buffer.from(stdout.buffer), stderr: Buffer.from(stderr.buffer) };
  },
  takeGitTurn: async (commonGitDir) => {
    await new Promise<void>((resolve) => {
      onGitTurn = resolve;
      reply({ type: "take-git-turn", commonGitDir });
    });
    return () => reply({ type: "end-git-turn" });
  },
});

packLocalWorktree(input, work)
  .then(
    (result) => reply({ type: "packed", result }),
    (cause: unknown) => reply({ type: "failed", failure: encodeFailure(cause) }),
  )
  .finally(() => main.close());
