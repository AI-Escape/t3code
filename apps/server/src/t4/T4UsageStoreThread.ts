/**
 * t4 fork (AI-827): runs `T4UsageStore` in a thread of its own. On a busy disk every call into
 * `t4-usage.sqlite` can wait for seconds, reads too: each one updates the file's access time.
 */
import * as NodeWorkerThreads from "node:worker_threads";

import type { UsageProviderKind } from "@t3tools/contracts";

import {
  mergeUsageFiles,
  type StoredUsageFileWithRecords,
  type T4UsageStore,
  type UsageCompactionBatchResult,
  type UsageFileMeta,
} from "./T4UsageStore.ts";

/** Each is one step in the store: nothing else reads or writes while it runs. */
type StoreCall =
  | "appendFileRecords"
  | "getMeta"
  | "ingestRemoteRecords"
  | "isDedupeCompactionDone"
  | "isEmpty"
  | "replaceFileRecords"
  | "seedFromCachedFiles"
  | "upsertCwdProbe";

/** Sent back one batch at a time, each after the one before it was taken in. */
type StoreRead = "listFileBatches" | "readWindowBatches";

type UsageStoreRequest =
  | { readonly type: "call"; readonly method: StoreCall; readonly args: readonly unknown[] }
  | { readonly type: "read"; readonly method: StoreRead; readonly args: readonly unknown[] }
  | { readonly type: "next"; readonly read: number }
  | { readonly type: "compact"; readonly maxFiles: number; readonly vacuumPages: number };

export type UsageStoreMessage =
  | (UsageStoreRequest & { readonly id: number })
  | { readonly type: "cancel-compact" }
  | { readonly type: "close" };

interface UsageStoreValue {
  readonly id: number;
  readonly value: unknown;
  readonly done?: boolean;
}

export type UsageStoreReply = UsageStoreValue | { readonly id: number; readonly error: unknown };

// The build bundles this module into `dist/` itself and keeps the worker, an entry, in `dist/t4/`.
const workerUrl = new URL(
  import.meta.url.endsWith(".ts") ? "./usage-store-worker.ts" : "./t4/usage-store-worker.mjs",
  import.meta.url,
);

const post = (worker: NodeWorkerThreads.Worker, message: UsageStoreMessage) => {
  // oxlint-disable-next-line unicorn/require-post-message-target-origin -- a worker thread has no origin.
  worker.postMessage(message);
};

export class T4UsageStoreThread {
  private readonly dbPath: string;
  private worker: NodeWorkerThreads.Worker | null = null;
  private readonly pending = new Map<number, PromiseWithResolvers<UsageStoreValue>>();
  private nextId = 0;
  private closed = false;

  constructor(dbPath: string) {
    this.dbPath = dbPath;
  }

  /** The thread opens the database as it starts. After it stops, the next call starts another. */
  private start(): NodeWorkerThreads.Worker {
    const worker = new NodeWorkerThreads.Worker(workerUrl, { workerData: { dbPath: this.dbPath } });
    const stop = (message: string, cause?: unknown) => {
      if (this.worker !== worker) return;
      this.worker = null;
      const error = new Error(message, { cause });
      for (const call of this.pending.values()) call.reject(error);
      this.pending.clear();
    };
    worker.on("message", (reply: UsageStoreReply) => {
      const call = this.pending.get(reply.id);
      if (call === undefined) return;
      this.pending.delete(reply.id);
      if (this.pending.size === 0) worker.unref();
      if ("error" in reply) call.reject(reply.error);
      else call.resolve(reply);
    });
    worker.on("error", (cause) => {
      stop(
        `The usage database thread failed: ${cause instanceof Error ? cause.message : String(cause)}`,
        cause,
      );
    });
    worker.on("exit", (code) => stop(`The usage database thread stopped with exit code ${code}.`));
    return worker;
  }

  private async request(request: UsageStoreRequest): Promise<UsageStoreValue> {
    if (this.closed) throw new Error("The usage database is closed.");
    this.worker ??= this.start();
    const id = this.nextId++;
    post(this.worker, { ...request, id });
    const reply = Promise.withResolvers<UsageStoreValue>();
    this.pending.set(id, reply);
    this.worker.ref();
    return await reply.promise;
  }

  async call<K extends StoreCall>(
    method: K,
    ...args: Parameters<T4UsageStore[K]>
  ): Promise<ReturnType<T4UsageStore[K]>> {
    const reply = await this.request({ type: "call", method, args });
    return reply.value as ReturnType<T4UsageStore[K]>;
  }

  private async *read<Item>(
    method: StoreRead,
    ...args: readonly unknown[]
  ): AsyncGenerator<readonly Item[]> {
    let reply = await this.request({ type: "read", method, args });
    const read = reply.id;
    while (reply.done !== true) {
      yield reply.value as readonly Item[];
      reply = await this.request({ type: "next", read });
    }
  }

  async listFiles(provider?: UsageProviderKind): Promise<UsageFileMeta[]> {
    const files: UsageFileMeta[] = [];
    for await (const batch of this.read<UsageFileMeta>("listFileBatches", provider)) {
      files.push(...batch);
    }
    return files;
  }

  async readFilesWithRecordsSince(
    windowStartMs: number,
    batchSize?: number,
  ): Promise<StoredUsageFileWithRecords[]> {
    const files = new Map<string, StoredUsageFileWithRecords>();
    for await (const batch of this.read<StoredUsageFileWithRecords>(
      "readWindowBatches",
      windowStartMs,
      batchSize,
    )) {
      mergeUsageFiles(files, batch);
    }
    return [...files.values()];
  }

  async compactDuplicatesBatch(options: {
    readonly maxFiles: number;
    readonly vacuumPages: number;
    readonly signal: AbortSignal;
  }): Promise<UsageCompactionBatchResult> {
    const { signal, ...limits } = options;
    const cancel = () => {
      if (this.worker !== null) post(this.worker, { type: "cancel-compact" });
    };
    signal.addEventListener("abort", cancel, { once: true });
    try {
      const reply = await this.request({ type: "compact", ...limits });
      return reply.value as UsageCompactionBatchResult;
    } finally {
      signal.removeEventListener("abort", cancel);
    }
  }

  /** Calls already made finish first. Resolves once the thread has closed the database. */
  async close(): Promise<void> {
    this.closed = true;
    const worker = this.worker;
    if (worker === null) return;
    const exited = new Promise<void>((resolve) => {
      worker.once("exit", () => resolve());
    });
    worker.ref();
    post(worker, { type: "close" });
    await exited;
  }
}
