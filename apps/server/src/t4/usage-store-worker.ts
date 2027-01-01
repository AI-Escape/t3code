/** t4 fork (AI-827): the thread `T4UsageStoreThread` starts. Only it opens `t4-usage.sqlite`. */
import * as NodeWorkerThreads from "node:worker_threads";

import { T4UsageStore } from "./T4UsageStore.ts";
import type { UsageStoreMessage, UsageStoreReply } from "./T4UsageStoreThread.ts";

const port = NodeWorkerThreads.parentPort!;
const store = new T4UsageStore((NodeWorkerThreads.workerData as { dbPath: string }).dbPath);
const reads = new Map<number, Iterator<unknown>>();
let compaction = new AbortController();

const nextBatch = (id: number) => {
  const read = reads.get(id);
  if (read === undefined) throw new Error("The usage database thread restarted during a read.");
  const { value, done } = read.next();
  if (done === true) reads.delete(id);
  return { value, done: done === true };
};

const run = async (message: Extract<UsageStoreMessage, { readonly id: number }>) => {
  switch (message.type) {
    case "call": {
      const method = store[message.method] as (...args: readonly unknown[]) => unknown;
      return { value: method.apply(store, [...message.args]) };
    }
    case "read": {
      const method = store[message.method] as (...args: readonly unknown[]) => Iterator<unknown>;
      reads.set(message.id, method.apply(store, [...message.args]));
      return nextBatch(message.id);
    }
    case "next":
      return nextBatch(message.read);
    case "compact":
      compaction = new AbortController();
      return {
        value: await store.compactDuplicatesBatchAsync({
          maxFiles: message.maxFiles,
          vacuumPages: message.vacuumPages,
          signal: compaction.signal,
        }),
      };
  }
};

const reply = (message: UsageStoreReply) => {
  port.postMessage(message);
};

port.on("message", (message: UsageStoreMessage) => {
  if (message.type === "cancel-compact") {
    compaction.abort();
    return;
  }
  if (message.type === "close") {
    store.close();
    port.close();
    return;
  }
  void run(message).then(
    (result) => reply({ id: message.id, ...result }),
    (error: unknown) => reply({ id: message.id, error }),
  );
});
