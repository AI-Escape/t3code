/**
 * t4 fork (AI-823): T3's own checkpoint code, run whole on a Session Box. A capture or a restore
 * mixes file steps with git on the same paths, so it cannot be split between two machines.
 * Packed as one file (`scripts/session-box-worker-pack.ts`) for the Node 22 of the boxes.
 */
import * as NodeRuntime from "@effect/platform-node/NodeRuntime";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as Schema from "effect/Schema";
import * as Stdio from "effect/Stdio";
import * as Stream from "effect/Stream";

import type { VcsError } from "@t3tools/contracts";

import * as GitVcsDriver from "../../vcs/GitVcsDriver.ts";
import * as VcsProcess from "../../vcs/VcsProcess.ts";
import {
  CheckpointAnswer,
  CheckpointRequest,
  checkpointReply,
} from "./sessionBoxCheckpointProtocol.ts";

const decodeRequest = Schema.decodeUnknownEffect(Schema.fromJsonString(CheckpointRequest));
const encodeReply = Schema.encodeEffect(Schema.fromJsonString(checkpointReply(CheckpointAnswer)));

const main = Effect.gen(function* () {
  const stdio = yield* Stdio.Stdio;
  const request = yield* stdio.stdin.pipe(
    Stream.decodeText,
    Stream.mkString,
    Effect.flatMap(decodeRequest),
  );
  const { checkpoints } = yield* GitVcsDriver.makeVcsDriverShape();
  let prepareObjectsIn: string | undefined;
  const run = Effect.suspend((): Effect.Effect<CheckpointAnswer, VcsError> => {
    switch (request.op) {
      case "captureCheckpoint":
        return checkpoints.captureCheckpoint({
          ...request.input,
          onStagingTimeout: (_prepare, objectsIn) => {
            prepareObjectsIn = objectsIn;
          },
        });
      case "prepareObjects":
        return checkpoints.captureCheckpoint(request.input);
      case "restoreCheckpoint":
        return checkpoints.restoreCheckpoint(request.input);
      case "copyCheckpointRefIfUnchanged":
        return checkpoints.copyCheckpointRefIfUnchanged(request.input);
      case "resolveCleanHead":
        return checkpoints.resolveCleanHead(request.input.cwd);
    }
  });
  const reply = yield* run.pipe(
    Effect.map((value) => ({ ok: true as const, value })),
    Effect.catch((error) =>
      Effect.succeed({
        ok: false as const,
        error,
        ...(prepareObjectsIn === undefined ? {} : { prepareObjectsIn }),
      }),
    ),
  );
  yield* Console.log(yield* encodeReply(reply));
});

// A stop signal interrupts the operation, which then removes what it made before the exit.
NodeRuntime.runMain(
  main.pipe(
    Effect.provide(
      Layer.mergeAll(
        VcsProcess.layer.pipe(Layer.provideMerge(NodeServices.layer)),
        SecureRandom.layerWebCrypto,
        // Stdout carries the answer alone.
        Logger.layer([Logger.withConsoleError(Logger.formatLogFmt)]),
      ),
    ),
  ),
);
