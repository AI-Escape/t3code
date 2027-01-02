/** t4 fork (AI-967): the thread `antigravityDatabases.ts` starts. It knows databases, not Antigravity. */
import * as NodeSqlite from "node:sqlite";
import * as NodeWorkerThreads from "node:worker_threads";

import type { DatabaseCall, DatabaseReply, DatabaseRequest } from "./antigravityDatabases.ts";

interface OpenDatabase {
  readonly database: NodeSqlite.DatabaseSync;
  readonly rows: Map<number, Iterator<unknown>>;
}

const main = NodeWorkerThreads.parentPort!;
const openDatabases = new Map<number, OpenDatabase>();

const answer = (id: number, call: DatabaseCall): unknown => {
  if (call.type === "open") {
    const database = new NodeSqlite.DatabaseSync(call.file, { readOnly: true });
    openDatabases.set(id, { database, rows: new Map() });
    return;
  }
  const { database, rows } = openDatabases.get(id)!;
  switch (call.type) {
    case "exec":
      database.exec(call.sql);
      return;
    case "get":
      return database.prepare(call.sql).get(...call.values);
    case "all":
      return database.prepare(call.sql).all(...call.values);
    case "iterate":
      rows.set(call.rows, database.prepare(call.sql).iterate(...call.values));
      return;
    case "next": {
      const next = rows.get(call.rows)!.next();
      return next.done === true ? undefined : next.value;
    }
    case "close":
      openDatabases.delete(id);
      database.close();
  }
};

main.on("message", ({ id, database, call }: DatabaseRequest) => {
  let reply: DatabaseReply;
  try {
    reply = { id, value: answer(database, call) };
  } catch (error) {
    reply = { id, error };
  }
  // oxlint-disable-next-line unicorn/require-post-message-target-origin -- a worker thread has no origin.
  main.postMessage(reply);
});
