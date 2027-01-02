/**
 * t4 fork (AI-968): counts the tokens in Antigravity's conversation databases in a thread. Each is
 * read from start to end, and on a busy disk every part of it can wait. This thread holds the
 * reader, unlike the one of `antigravityDatabases.ts`, so it ends when there was nothing to read.
 */
import * as NodeWorkerThreads from "node:worker_threads";

import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as RcRef from "effect/RcRef";
import * as Schema from "effect/Schema";

import type { AntigravityDatabaseData } from "../provider/Drivers/antigravityUsageReader.ts";

type DatabaseToRead = readonly [path: string, sessionId: string, fallbackTimestamp: number];

export interface UsageReadRequest {
  readonly id: number;
  readonly database: DatabaseToRead;
}

export type UsageReadReply =
  | { readonly id: number; readonly data: AntigravityDatabaseData }
  | { readonly id: number; readonly failure: string };

class AntigravityUsageThreadError extends Schema.TaggedError<AntigravityUsageThreadError>()(
  "AntigravityUsageThreadError",
  { path: Schema.String, cause: Schema.Defect() },
) {
  override get message(): string {
    return `The thread that counts Antigravity usage could not read ${this.path}.`;
  }
}

type ReadDatabase<E> = (...database: DatabaseToRead) => Effect.Effect<AntigravityDatabaseData, E>;

// The build bundles this module into `dist/` itself and keeps the worker, an entry, in `dist/t4/`.
const workerUrl = new URL(
  import.meta.url.endsWith(".ts")
    ? "./antigravity-usage-worker.ts"
    : "./t4/antigravity-usage-worker.mjs",
  import.meta.url,
);

const startThread = () => {
  const worker = new NodeWorkerThreads.Worker(workerUrl, { name: "t4-antigravity-usage" });
  worker.unref();
  const waiting = new Map<number, PromiseWithResolvers<AntigravityDatabaseData>>();
  let nextId = 0;
  let stopped: Error | null = null;
  const stop = (reason: string) => {
    stopped ??= new Error(`The thread that counts Antigravity usage stopped: ${reason}`);
    for (const read of waiting.values()) read.reject(stopped);
    waiting.clear();
  };
  worker.on("message", (reply: UsageReadReply) => {
    const read = waiting.get(reply.id);
    waiting.delete(reply.id);
    if ("failure" in reply) read?.reject(new Error(reply.failure));
    else read?.resolve(reply.data);
  });
  worker.on("error", (cause) => stop(cause instanceof Error ? cause.message : String(cause)));
  worker.on("exit", (code) => stop(`exit code ${code}`));

  const read = (database: DatabaseToRead): Promise<AntigravityDatabaseData> => {
    if (stopped !== null) return Promise.reject(stopped);
    const request: UsageReadRequest = { id: nextId++, database };
    const data = Promise.withResolvers<AntigravityDatabaseData>();
    waiting.set(request.id, data);
    // oxlint-disable-next-line unicorn/require-post-message-target-origin -- a worker thread has no origin.
    worker.postMessage(request);
    return data.promise;
  };
  return { read, hasStopped: () => stopped !== null, terminate: () => worker.terminate() };
};

let readInThread: ReadDatabase<AntigravityUsageThreadError> | null = null;

/** `read` itself, or the thread once the server has `layer`. */
export const inUsageThread =
  <E>(read: ReadDatabase<E>): ReadDatabase<E | AntigravityUsageThreadError> =>
  (...database) =>
    (readInThread ?? read)(...database);

/** Reads them in a thread from now on. One that died fails what it was asked; the next read starts another. */
export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const threads = yield* RcRef.make({
      acquire: Effect.acquireRelease(Effect.sync(startThread), (thread) =>
        Effect.promise(() => thread.terminate()),
      ),
      idleTimeToLive: "30 seconds",
    });
    const read: ReadDatabase<AntigravityUsageThreadError> = (...database) =>
      Effect.scoped(
        Effect.gen(function* () {
          const thread = yield* RcRef.get(threads);
          return yield* Effect.tryPromise({
            try: () => thread.read(database),
            catch: (cause) => new AntigravityUsageThreadError({ path: database[0], cause }),
          }).pipe(
            Effect.tapError(() => (thread.hasStopped() ? RcRef.invalidate(threads) : Effect.void)),
          );
        }),
      );
    yield* Effect.acquireRelease(
      Effect.sync(() => {
        const before = readInThread;
        readInThread = read;
        return before;
      }),
      (before) =>
        Effect.sync(() => {
          readInThread = before;
        }),
    );
  }),
);
