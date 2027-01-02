/**
 * t4 fork (AI-823): checkpoint operations that touch files as well as git run whole on the Session
 * Box that holds the worktree, by `session-box-checkpoint-worker.ts`.
 */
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
import { runSessionBoxWorker } from "./sessionBoxWorker.ts";
import * as T4SessionBoxManager from "./T4SessionBoxManager.ts";
import type { T4SessionBoxRow } from "./T4SessionBoxStore.ts";

/** Git commands in the worker keep their own limits; this only ends one that hangs. */
const WORKER_TIMEOUT_MS = 10 * 60_000;
/** What a stopped worker may take to remove its scratch files and end its git commands. */
const WORKER_STOP_GRACE_MS = 30_000;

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
    const result = yield* runSessionBoxWorker(boxes, box, "checkpoint", {
      stdin: yield* encodeRequest(request).pipe(Effect.orDie),
      timeoutMs: WORKER_TIMEOUT_MS,
      stopGraceMs: WORKER_STOP_GRACE_MS,
      wakeIfStopped,
    }).pipe(
      Effect.mapError(spawnError),
      Effect.filterOrFail(
        (ended) => ended !== null,
        () => spawnError(new Error(VcsProcess.SESSION_BOX_NOT_RUNNING_DETAIL)),
      ),
    );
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
