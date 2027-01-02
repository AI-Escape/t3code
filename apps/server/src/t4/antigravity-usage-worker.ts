/** t4 fork (AI-968): the thread `antigravityUsageThread.ts` starts. */
import * as NodeWorkerThreads from "node:worker_threads";

import * as Effect from "effect/Effect";

import { readDatabaseHere } from "../provider/Drivers/antigravityUsageReader.ts";
import type { UsageReadReply, UsageReadRequest } from "./antigravityUsageThread.ts";

const main = NodeWorkerThreads.parentPort!;

main.on("message", ({ id, database }: UsageReadRequest) => {
  void Effect.runPromise(readDatabaseHere(...database))
    .then(
      (data): UsageReadReply => ({ id, data }),
      (cause): UsageReadReply => ({
        id,
        failure: cause instanceof Error ? cause.message : String(cause),
      }),
    )
    // oxlint-disable-next-line unicorn/require-post-message-target-origin -- a worker thread has no origin.
    .then((reply) => main.postMessage(reply));
});
