/**
 * t4 fork (AI-834): one line per stop in `<logs>/stop-times.log`, each step added as it ends. The
 * trace rolls over within minutes and the container's log goes with the container. A server killed
 * before it was done leaves a line without `total`: the step after the last one named hung.
 */
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import * as ServerConfig from "../config.ts";

export class T4StopTimes extends Context.Reference<{
  readonly begin: Effect.Effect<void>;
  /** Records that the named step ended, timed from the one before it. */
  readonly ended: (step: string) => Effect.Effect<void>;
}>("t3/t4/T4StopTimes", {
  defaultValue: () => ({ begin: Effect.void, ended: () => Effect.void }),
}) {}

const seconds = (ms: number) => `${(ms / 1000).toFixed(2)}s`;

const make = Effect.gen(function* () {
  const { logsDir } = yield* ServerConfig.ServerConfig;
  const fileSystem = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  // Open from the start: on a busy disk the open is what takes long, and every step would add one.
  const file = yield* fileSystem.open(path.join(logsDir, "stop-times.log"), { flag: "a" });
  const append = (text: string) =>
    file.writeAll(new TextEncoder().encode(text)).pipe(Effect.ignore({ log: true }));
  let startedAt: number | undefined;
  let lastAt = 0;
  const ended = Effect.fnUntraced(function* (step: string) {
    if (startedAt === undefined) return;
    const now = yield* Clock.currentTimeMillis;
    const took = now - lastAt;
    lastAt = now;
    yield* append(` ${step}=${seconds(took)}`);
  });
  // Last to close, so everything else has ended by then.
  yield* Effect.addFinalizer(() =>
    Effect.gen(function* () {
      if (startedAt === undefined) return;
      yield* ended("services");
      yield* append(` total=${seconds(lastAt - startedAt)}`);
    }),
  );
  return T4StopTimes.of({
    begin: Effect.gen(function* () {
      if (startedAt !== undefined) return;
      startedAt = lastAt = yield* Clock.currentTimeMillis;
      yield* append(`\n${DateTime.formatIso(DateTime.makeUnsafe(startedAt))}`);
    }),
    ended,
  });
});

/** A server that cannot write the file still starts and stops. */
export const layer = Layer.effect(
  T4StopTimes,
  make.pipe(
    Effect.catch((cause) =>
      Effect.logWarning("t4: stop times are not recorded", { cause }).pipe(
        Effect.as(T4StopTimes.defaultValue()),
      ),
    ),
  ),
);

/** Merged beside the routes: its finalizer runs the moment the server starts to stop. */
export const layerBegin = Layer.effectDiscard(
  Effect.gen(function* () {
    const stopTimes = yield* T4StopTimes;
    yield* Effect.addFinalizer(() => stopTimes.begin);
  }),
);
