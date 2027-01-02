/**
 * t4 fork (AI-967): opens the databases Antigravity keeps for its sessions. On a busy disk that
 * waits for seconds, also just to read: SQLite first makes its helper files next to the database.
 * So the server does it in one thread, which stays, because helpers are looked up every 3 seconds.
 */
import * as NodeSqlite from "node:sqlite";
import * as NodeWorkerThreads from "node:worker_threads";

import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

type Value = NodeSqlite.SQLInputValue;
type Row = Record<string, NodeSqlite.SQLOutputValue>;

/** What the readers use of a `DatabaseSync`; await every answer. */
export interface AntigravityDatabase {
  readonly exec: (sql: string) => void | Promise<void>;
  readonly prepare: (sql: string) => {
    readonly get: (...values: Array<Value>) => Row | undefined | Promise<Row | undefined>;
    readonly all: (...values: Array<Value>) => Array<Row> | Promise<Array<Row>>;
    readonly iterate: (...values: Array<Value>) => Iterable<Row> | AsyncIterable<Row>;
  };
  readonly close: () => void | Promise<void>;
}

interface Query {
  readonly sql: string;
  readonly values: ReadonlyArray<Value>;
}

export type DatabaseCall =
  | { readonly type: "open"; readonly file: string }
  | { readonly type: "exec"; readonly sql: string }
  | ({ readonly type: "get" | "all" } & Query)
  | ({ readonly type: "iterate"; readonly rows: number } & Query)
  | { readonly type: "next"; readonly rows: number }
  | { readonly type: "close" };

export interface DatabaseRequest {
  readonly id: number;
  readonly database: number;
  readonly call: DatabaseCall;
}

export type DatabaseReply =
  | { readonly id: number; readonly value: unknown }
  | { readonly id: number; readonly error: unknown };

// The build bundles this module into `dist/` itself and keeps the worker, an entry, in `dist/t4/`.
const workerUrl = new URL(
  import.meta.url.endsWith(".ts")
    ? "./antigravity-databases-worker.ts"
    : "./t4/antigravity-databases-worker.mjs",
  import.meta.url,
);

const startThread = () => {
  const worker = new NodeWorkerThreads.Worker(workerUrl, { name: "t4-antigravity-databases" });
  worker.unref();
  const waiting = new Map<number, PromiseWithResolvers<unknown>>();
  let nextId = 0;
  let stopped: Error | null = null;
  const stop = (reason: string) => {
    stopped ??= new Error(`The thread that reads Antigravity's databases stopped: ${reason}`);
    for (const call of waiting.values()) call.reject(stopped);
    waiting.clear();
  };
  worker.on("message", (reply: DatabaseReply) => {
    const call = waiting.get(reply.id);
    waiting.delete(reply.id);
    if ("error" in reply) call?.reject(reply.error);
    else call?.resolve(reply.value);
  });
  worker.on("error", (cause) => stop(cause instanceof Error ? cause.message : String(cause)));
  worker.on("exit", (code) => stop(`exit code ${code}`));

  const ask = (database: number, call: DatabaseCall): Promise<unknown> => {
    if (stopped !== null) return Promise.reject(stopped);
    const request: DatabaseRequest = { id: nextId++, database, call };
    const answer = Promise.withResolvers<unknown>();
    waiting.set(request.id, answer);
    // oxlint-disable-next-line unicorn/require-post-message-target-origin -- a worker thread has no origin.
    worker.postMessage(request);
    return answer.promise;
  };
  const open = async (file: string): Promise<AntigravityDatabase> => {
    const database = nextId++;
    await ask(database, { type: "open", file });
    return {
      exec: (sql) => ask(database, { type: "exec", sql }) as Promise<void>,
      prepare: (sql) => ({
        get: (...values) => ask(database, { type: "get", sql, values }) as Promise<Row | undefined>,
        all: (...values) => ask(database, { type: "all", sql, values }) as Promise<Array<Row>>,
        iterate: async function* (...values) {
          const rows = nextId++;
          await ask(database, { type: "iterate", rows, sql, values });
          while (true) {
            const row = (await ask(database, { type: "next", rows })) as Row | undefined;
            if (row === undefined) return;
            yield row;
          }
        },
      }),
      // A thread that died closed it too. Readers close in a `finally`, where an error would
      // replace what they answer when a database cannot be read.
      close: () =>
        ask(database, { type: "close" }).then(
          () => undefined,
          () => undefined,
        ),
    };
  };
  return { open, hasStopped: () => stopped !== null, terminate: () => worker.terminate() };
};

const openHere = async (file: string): Promise<AntigravityDatabase> =>
  new NodeSqlite.DatabaseSync(file, { readOnly: true });

let open = openHere;

/** Read-only. Without `layer` it opens here: a Session Box runs the readers by themselves (AI-953). */
export const openAntigravityDatabase = (file: string): Promise<AntigravityDatabase> => open(file);

/** Opens them in a thread from now on. One that died fails what it was asked; the next read starts another. */
export const layer = Layer.effectDiscard(
  Effect.acquireRelease(
    Effect.sync(() => {
      let thread: ReturnType<typeof startThread> | null = null;
      const before = open;
      open = (file) => {
        if (thread === null || thread.hasStopped()) thread = startThread();
        return thread.open(file);
      };
      return async () => {
        open = before;
        await thread?.terminate();
      };
    }),
    (stop) => Effect.promise(stop),
  ),
);
