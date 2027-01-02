// oxlint-disable effecttsgo/node-builtin-import -- removes what a thread that died left behind.
/**
 * t4 fork (AI-962): packs one session's files for its own machine in a thread that ends with it. On
 * a busy disk each of its file calls can wait for a second, and there are several for every file.
 */
import * as NodeFS from "node:fs";
import * as NodeWorkerThreads from "node:worker_threads";

import * as Schema from "effect/Schema";

import * as LaunchProcess from "../launchProcess.ts";
import {
  LocalSnapshotFailure,
  localSnapshotWorkPaths,
  T4LocalSnapshotError,
  type LocalSnapshotExportInput,
  type LocalSnapshotExportResult,
  type LocalSnapshotWorkPaths,
} from "./T4LocalSnapshotExport.ts";

export interface SnapshotExportThreadData {
  readonly input: LocalSnapshotExportInput;
  readonly work: LocalSnapshotWorkPaths;
}

type Command = Parameters<typeof LaunchProcess.execFile>;

interface SnapshotCommand {
  readonly type: "run";
  readonly id: number;
  readonly command: Command[0];
  readonly args: Command[1];
  readonly options: Command[2];
}

type SnapshotExportAnswer =
  | { readonly type: "packed"; readonly result: LocalSnapshotExportResult }
  | { readonly type: "failed"; readonly failure: typeof LocalSnapshotFailure.Encoded };

export type SnapshotExportThreadReply =
  | SnapshotCommand
  | { readonly type: "take-git-turn"; readonly commonGitDir: string }
  | { readonly type: "end-git-turn" }
  | SnapshotExportAnswer;

export type SnapshotCommandEnd =
  | {
      readonly code: number | null;
      readonly signal: NodeJS.Signals | null;
      readonly stdout: Uint8Array<ArrayBuffer>;
      readonly stderr: Uint8Array<ArrayBuffer>;
    }
  | { readonly failure: string };

export type SnapshotExportThreadMessage =
  | { readonly type: "ended"; readonly id: number; readonly end: SnapshotCommandEnd }
  | { readonly type: "git-turn" };

// The build bundles this module into `dist/` itself and keeps the worker, an entry, in
// `dist/t4/remote/`.
const workerUrl = new URL(
  import.meta.url.endsWith(".ts")
    ? "./local-snapshot-export-worker.ts"
    : "./t4/remote/local-snapshot-export-worker.mjs",
  import.meta.url,
);

const decodeFailure = Schema.decodeSync(LocalSnapshotFailure);

const reasonOf = (cause: unknown) => (cause instanceof Error ? cause.message : String(cause));

/**
 * The last turn at each shared `.git`. Not Node's locks: two threads can hold one of those at once,
 * because Node 26 takes a request off the queue and marks the lock as held in two steps.
 */
const gitTurns = new Map<string, Promise<void>>();

const takeGitTurn = async (commonGitDir: string): Promise<() => void> => {
  const before = gitTurns.get(commonGitDir);
  const { promise: turn, resolve: end } = Promise.withResolvers<void>();
  gitTurns.set(commonGitDir, turn);
  await before;
  return () => {
    end();
    if (gitTurns.get(commonGitDir) === turn) gitTurns.delete(commonGitDir);
  };
};

const post = (
  worker: NodeWorkerThreads.Worker,
  message: SnapshotExportThreadMessage,
  transfer: ReadonlyArray<ArrayBuffer> = [],
) => worker.postMessage(message, transfer);

/** Runs one of the thread's commands through T3's process launcher, which only this thread has. */
const runFor = async (
  worker: NodeWorkerThreads.Worker,
  { id, command, args, options }: SnapshotCommand,
): Promise<void> => {
  const end = await LaunchProcess.execFile(command, args, options).then(
    // A copy, because a small `Buffer` shares its memory with others.
    ({ code, signal, stdout, stderr }): SnapshotCommandEnd => ({
      code,
      signal,
      stdout: new Uint8Array(stdout),
      stderr: new Uint8Array(stderr),
    }),
    (cause: unknown): SnapshotCommandEnd => ({ failure: reasonOf(cause) }),
  );
  post(
    worker,
    { type: "ended", id, end },
    "failure" in end ? [] : [end.stdout.buffer, end.stderr.buffer],
  );
};

export async function exportLocalWorktreeSnapshot(
  input: LocalSnapshotExportInput,
): Promise<LocalSnapshotExportResult> {
  const work = localSnapshotWorkPaths(input.destPath);
  const data: SnapshotExportThreadData = { input, work };
  const worker = new NodeWorkerThreads.Worker(workerUrl, {
    workerData: data,
    name: "t4-snapshot-export",
  });
  const commands: Array<Promise<void>> = [];
  let gitTurn: Promise<() => void> | undefined;
  const endGitTurn = () => void gitTurn?.then((end) => end());
  let reason = "";
  const answer = await new Promise<SnapshotExportAnswer | null>((resolve) => {
    worker.on("message", (reply: SnapshotExportThreadReply) => {
      switch (reply.type) {
        case "run":
          commands.push(runFor(worker, reply));
          return;
        case "take-git-turn":
          gitTurn = takeGitTurn(reply.commonGitDir);
          void gitTurn.then(() => post(worker, { type: "git-turn" }));
          return;
        case "end-git-turn":
          endGitTurn();
          return;
        default:
          resolve(reply);
      }
    });
    worker.on("error", (cause) => {
      reason = reasonOf(cause);
    });
    worker.on("exit", (code) => {
      reason ||= `exit code ${code}`;
      resolve(null);
    });
  });
  if (answer?.type === "packed") return answer.result;
  if (answer?.type === "failed") throw decodeFailure(answer.failure);

  // One that still runs would write there again.
  await Promise.all(commands);
  endGitTurn();
  for (const path of [work.stageDir, work.tmpArchivePath, input.destPath]) {
    await NodeFS.promises.rm(path, { recursive: true, force: true }).catch(() => undefined);
  }
  throw new T4LocalSnapshotError({
    code: "export_failed",
    detail: `the thread that packs the session's files stopped: ${reason}`,
  });
}
