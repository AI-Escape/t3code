// oxlint-disable effecttsgo/node-builtin-import -- hashes and packs the worker file it sends.
/**
 * t4 fork (AI-823): checkpoint operations that touch files as well as git run whole on the Session
 * Box that holds the worktree, by `session-box-checkpoint-worker.ts`. The file is sent once per
 * version, so a box that is already running needs no new image.
 */
import * as NodeChildProcess from "node:child_process";
import * as NodeCrypto from "node:crypto";
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeUtil from "node:util";

import {
  VcsProcessExitError,
  VcsProcessSpawnError,
  VcsProcessTimeoutError,
  type VcsError,
} from "@t3tools/contracts";
import * as KeyedLock from "@t3tools/shared/KeyedLock";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";

import type * as VcsDriver from "../../vcs/VcsDriver.ts";
import * as VcsProcess from "../../vcs/VcsProcess.ts";
import {
  CheckpointRangeAnswer,
  CheckpointRequest,
  checkpointReply,
} from "./sessionBoxCheckpointProtocol.ts";
import * as T4SessionBoxManager from "./T4SessionBoxManager.ts";
import type { T4SessionBoxRow } from "./T4SessionBoxStore.ts";

/** Git commands in the worker keep their own limits; this only ends one that hangs. */
const WORKER_TIMEOUT_MS = 10 * 60_000;
/** What a stopped worker may take to remove its scratch files and end its git commands. */
const WORKER_STOP_GRACE_MS = 30_000;
const WORKER_MISSING_EXIT_CODE = 97;
const RUN_WORKER_SCRIPT = `[ -f "$1" ] || exit ${WORKER_MISSING_EXIT_CODE}; exec node --no-warnings "$1"`;

const encodeRequest = Schema.encodeEffect(Schema.fromJsonString(CheckpointRequest));
const decodeRange = Schema.decodeUnknownEffect(
  Schema.fromJsonString(checkpointReply(CheckpointRangeAnswer)),
);
const decodeBoolean = Schema.decodeUnknownEffect(
  Schema.fromJsonString(checkpointReply(Schema.Boolean)),
);
const decodeCommit = Schema.decodeUnknownEffect(
  Schema.fromJsonString(checkpointReply(Schema.NullOr(Schema.String))),
);

type WorkerReply<Value> =
  | { readonly ok: true; readonly value: Value }
  | { readonly ok: false; readonly error: VcsError; readonly prepareObjectsIn?: string };

const WORKER_FILE = "session-box-checkpoint-worker.mjs";

const readWorker = async () => {
  if (!import.meta.url.endsWith(".ts")) {
    return NodeFSP.readFile(new URL(`./${WORKER_FILE}`, import.meta.url));
  }
  const outDir = await NodeFSP.mkdtemp(NodePath.join(NodeOS.tmpdir(), "t3-checkpoint-pack-"));
  try {
    const script = new URL("../../../scripts/checkpoint-worker-pack.ts", import.meta.url).pathname;
    await NodeUtil.promisify(NodeChildProcess.execFile)(process.execPath, [script, outDir]);
    return await NodeFSP.readFile(NodePath.join(outDir, WORKER_FILE));
  } finally {
    await NodeFSP.rm(outDir, { recursive: true, force: true });
  }
};

let worker: Promise<{ readonly path: string; readonly content: Buffer }> | undefined;
export const loadCheckpointWorker = () => {
  worker ??= readWorker().then(
    (content) => {
      const version = NodeCrypto.createHash("sha256").update(content).digest("hex").slice(0, 16);
      return { path: `/tmp/t3-checkpoint-worker-${version}.mjs`, content };
    },
    (cause) => {
      worker = undefined;
      throw cause;
    },
  );
  return worker;
};

/** `local` with the operations that also read or write files sent to the box of a box's folder. */
export const routeCheckpointsToSessionBox = Effect.fn("routeCheckpointsToSessionBox")(function* (
  local: VcsDriver.VcsCheckpointOps,
) {
  // A caller's short budget ends before a stopped worker has; the next one must not join it.
  const workers = yield* KeyedLock.make<string>();

  const ask = Effect.fn("SessionBoxCheckpoints.ask")(function* <Value>(
    boxes: T4SessionBoxManager.T4SessionBoxManager["Service"],
    box: T4SessionBoxRow,
    request: CheckpointRequest,
    decode: (text: string) => Effect.Effect<WorkerReply<Value>, Schema.SchemaError>,
  ) {
    const context = {
      operation: `GitVcsDriver.checkpoints.${request.op}`,
      command: "checkpoint worker",
      cwd: request.input.cwd,
    };
    const spawnError = (cause: unknown) => new VcsProcessSpawnError({ ...context, cause });
    const wakeIfStopped =
      request.op !== "prepareObjects" &&
      !(yield* VcsProcess.RunningSessionBoxOnly) &&
      !(yield* VcsProcess.Background) &&
      !(yield* VcsProcess.BackgroundGitWork);
    const { path, content } = yield* Effect.tryPromise({
      try: loadCheckpointWorker,
      catch: spawnError,
    });
    const stdin = yield* encodeRequest(request).pipe(Effect.orDie);
    const run = boxes
      .runCommand(box.boxId, {
        command: "sh",
        args: ["-c", RUN_WORKER_SCRIPT, "sh", path],
        // The worktree itself may be missing, which the operation answers for.
        cwd: "/",
        cgroup: "work",
        stdin,
        timeoutMs: WORKER_TIMEOUT_MS,
        stopGraceMs: WORKER_STOP_GRACE_MS,
        wakeIfStopped,
      })
      .pipe(
        Effect.mapError(spawnError),
        Effect.filterOrFail(
          (result) => result !== null,
          () => spawnError(new Error(VcsProcess.SESSION_BOX_NOT_RUNNING_DETAIL)),
        ),
      );
    let result = yield* run;
    if (result.code === WORKER_MISSING_EXIT_CODE) {
      yield* boxes
        .fsWrite(box, { path, content, mode: 0o600 }, { wakeIfStopped })
        .pipe(Effect.mapError(spawnError));
      result = yield* run;
    }
    if (result.timedOut) {
      return yield* new VcsProcessTimeoutError({ ...context, timeoutMs: WORKER_TIMEOUT_MS });
    }
    if (result.stderr !== "") {
      yield* Effect.logWarning("Checkpoint worker on a Session Box wrote to stderr", {
        boxId: box.boxId,
        operation: context.operation,
        stderr: result.stderr.slice(-2_000),
      });
    }
    return yield* decode(result.stdout).pipe(
      Effect.mapError(
        () =>
          new VcsProcessExitError({
            ...context,
            exitCode: result.code ?? -1,
            detail:
              result.stderr.trim().slice(-500) ||
              `The checkpoint worker gave no answer (${result.signal ?? `exit ${result.code}`}).`,
          }),
      ),
    );
  });

  const route = Effect.fn("SessionBoxCheckpoints.route")(function* <Value>(
    request: CheckpointRequest,
    decode: (text: string) => Effect.Effect<WorkerReply<Value>, Schema.SchemaError>,
    onServer: Effect.Effect<Value, VcsError>,
    onStagingTimeout?: VcsDriver.VcsCaptureCheckpointInput["onStagingTimeout"],
  ) {
    const boxes = yield* Effect.serviceOption(T4SessionBoxManager.T4SessionBoxManager);
    if (Option.isNone(boxes)) return yield* onServer;
    const { cwd } = request.input;
    const box = yield* boxes.value.getBoxForPath(cwd);
    if (box === null || box.state === "terminated") return yield* onServer;
    const reply = yield* workers.withLock(cwd, ask(boxes.value, box, request, decode));
    if (reply.ok) return reply.value;
    const { prepareObjectsIn } = reply;
    if (prepareObjectsIn !== undefined && request.op === "captureCheckpoint") {
      const { previousCheckpointRef: _, ...input } = request.input;
      // Adds objects only, beside any other operation, so it takes no turn on the lock.
      const prepare = ask(
        boxes.value,
        box,
        { op: "prepareObjects", input: { ...input, prepareObjectsIn } },
        decodeRange,
      ).pipe(Effect.flatMap((answer) => (answer.ok ? Effect.void : Effect.fail(answer.error))));
      onStagingTimeout?.(prepare, prepareObjectsIn);
    }
    return yield* reply.error;
  });

  return {
    ...local,
    captureCheckpoint: (input) =>
      route(
        { op: "captureCheckpoint", input },
        decodeRange,
        local.captureCheckpoint(input),
        input.onStagingTimeout,
      ),
    restoreCheckpoint: (input) =>
      route({ op: "restoreCheckpoint", input }, decodeBoolean, local.restoreCheckpoint(input)),
    copyCheckpointRefIfUnchanged: (input) =>
      route(
        { op: "copyCheckpointRefIfUnchanged", input },
        decodeBoolean,
        local.copyCheckpointRefIfUnchanged(input),
      ),
    resolveCleanHead: (cwd) =>
      route({ op: "resolveCleanHead", input: { cwd } }, decodeCommit, local.resolveCleanHead(cwd)),
  } satisfies VcsDriver.VcsCheckpointOps;
});
