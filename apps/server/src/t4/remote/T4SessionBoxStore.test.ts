// oxlint-disable effecttsgo/node-builtin-import -- the store mirrors its boxes to a real file.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as PlatformNodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Scope from "effect/Scope";
import * as SqlClient from "effect/sql/SqlClient";
import * as Statement from "effect/sql/Statement";
import * as TestClock from "effect/testing/TestClock";
import { vi } from "vite-plus/test";

import * as ServerConfig from "../../config.ts";
import * as T4Sql from "../T4Sql.ts";
import * as T4SessionBoxStore from "./T4SessionBoxStore.ts";

const at = (seconds: number) =>
  `2027-01-01T10:${String(Math.floor(seconds / 60)).padStart(2, "0")}:${String(seconds % 60).padStart(2, "0")}.000Z`;

const boxRow = (
  boxId: string,
  overrides: Partial<T4SessionBoxStore.T4SessionBoxRow> = {},
): T4SessionBoxStore.T4SessionBoxRow => ({
  boxId,
  threadId: `t-${boxId}`,
  projectId: "p-1",
  worktreePath: `/t3/worktrees/${boxId}`,
  branch: "main",
  instanceId: `i-${boxId}`,
  privateIp: null,
  directEndpoint: null,
  az: null,
  instanceType: null,
  pricingMode: "on-demand",
  state: "running",
  lastActiveAt: at(0),
  stoppedAt: null,
  hibernatedAt: null,
  terminatedAt: null,
  snapshotPath: null,
  snapshotSha256: null,
  snapshotCreatedAt: null,
  cachedGitStatusJson: null,
  preferredPortLo: null,
  sessionMetadataJson: null,
  attachedThreadsJson: null,
  error: null,
  createdAt: at(0),
  updatedAt: at(0),
  ...overrides,
});

const makeTmp = Effect.acquireRelease(
  Effect.sync(() => NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-sb-store-"))),
  (dir) => Effect.sync(() => NodeFS.rmSync(dir, { recursive: true, force: true })),
);

/** One start of T3: its own memory over the database file in `tmp`, until `stop`. */
const start = Effect.fnUntraced(function* (tmp: string) {
  const scope = yield* Effect.acquireRelease(Scope.make(), (made) => Scope.close(made, Exit.void));
  const context = yield* Layer.buildWithScope(
    T4SessionBoxStore.layerWithOptions({ activeIndexPath: NodePath.join(tmp, "active") }).pipe(
      Layer.provideMerge(Layer.fresh(T4Sql.layer)),
      Layer.provide(ServerConfig.layerTest("/work", NodePath.join(tmp, "t3"))),
      Layer.provide(PlatformNodeServices.layer),
    ),
    scope,
  );
  return {
    store: Context.get(context, T4SessionBoxStore.T4SessionBoxStore),
    sql: Context.get(context, SqlClient.SqlClient),
    stop: Scope.close(scope, Exit.void),
  };
});

const savedUses = (sql: SqlClient.SqlClient) =>
  sql<{ readonly box_id: string; readonly last_active_at: string }>`
    SELECT box_id, last_active_at FROM t4_session_boxes ORDER BY box_id
  `.pipe(Effect.map((rows) => rows.map((row) => [row.box_id, row.last_active_at])));

it.effect("sees a use at once and saves it once a minute, without reading or listing boxes", () =>
  Effect.gen(function* () {
    const tmp = yield* makeTmp;
    yield* Effect.gen(function* () {
      const store = yield* T4SessionBoxStore.T4SessionBoxStore;
      const sql = yield* SqlClient.SqlClient;
      const boxIds = Array.from({ length: 20 }, (_, index) => `box-${10 + index}`);
      for (const boxId of boxIds) yield* store.upsertBox(boxRow(boxId));
      yield* sql`CREATE TABLE saves (box_id TEXT, last_active_at TEXT)`;
      yield* sql`
        CREATE TRIGGER note_save AFTER UPDATE ON t4_session_boxes
        BEGIN INSERT INTO saves VALUES (new.box_id, new.last_active_at); END
      `;
      const saves = sql<{ readonly box_id: string; readonly last_active_at: string }>`
        SELECT * FROM saves ORDER BY rowid
      `.pipe(Effect.map((rows) => rows.map((row) => [row.box_id, row.last_active_at])));
      const indexWrites = yield* Effect.acquireRelease(
        Effect.sync(() => vi.spyOn(NodeFS.promises, "rename")),
        (spy) => Effect.sync(() => spy.mockRestore()),
      );

      const statements: Array<string> = [];
      yield* Effect.gen(function* () {
        for (const second of [10, 20, 30, 40, 50]) {
          for (const boxId of boxIds) {
            yield* store.touchBox(boxId, at(second));
            const row = yield* store.getByBoxId(boxId);
            expect([row?.lastActiveAt, row?.updatedAt]).toEqual([at(second), at(second)]);
          }
          yield* store.getByWorktreePath("/t3/worktrees/box-10");
          yield* store.findOwningBoxByPath("/srv/Code/elsewhere/src");
          yield* store.listAll();
        }
      }).pipe(
        Effect.provideService(Statement.CurrentTransformer, (statement) => {
          statements.push(statement.compile()[0]);
          return Effect.succeed(statement);
        }),
      );
      expect(statements).toEqual([]);
      expect(yield* saves).toEqual([]);

      // The last use is saved although no other follows it.
      yield* TestClock.adjust("1 minute");
      expect(yield* saves).toEqual(boxIds.map((boxId) => [boxId, at(50)]));
      yield* TestClock.adjust("5 minutes");
      expect(yield* saves).toHaveLength(boxIds.length);

      // Any other change of the row takes the use along.
      yield* store.touchBox("box-10", at(90));
      yield* store.updateBox("box-10", { privateIp: "172.31.1.9", updatedAt: at(91) });
      yield* TestClock.adjust("1 minute");
      expect((yield* saves).slice(boxIds.length)).toEqual([["box-10", at(90)]]);
      // An older time never takes the place of a later one.
      yield* store.updateBox("box-10", { lastActiveAt: at(80), updatedAt: at(92) });
      expect((yield* store.getByBoxId("box-10"))?.lastActiveAt).toBe(at(90));
      expect(indexWrites).not.toHaveBeenCalled();
    }).pipe(
      Effect.provide(
        T4SessionBoxStore.layerWithOptions({ activeIndexPath: NodePath.join(tmp, "active") }).pipe(
          Layer.provideMerge(T4Sql.layerMemory),
        ),
      ),
    );
  }),
);

it.effect("saves a use before it returns when the saved row calls a snapshot newer", () =>
  Effect.gen(function* () {
    const { store, sql } = yield* start(yield* makeTmp);
    yield* store.upsertBox(boxRow("box-a", { snapshotCreatedAt: at(5) }));
    yield* store.touchBox("box-a", at(10));
    expect(yield* savedUses(sql)).toEqual([["box-a", at(10)]]);
    yield* store.touchBox("box-a", at(20));
    expect(yield* savedUses(sql)).toEqual([["box-a", at(10)]]);

    // A use that comes while the snapshot is being saved.
    const saving = yield* Effect.forkChild(
      store.updateBox("box-a", { snapshotCreatedAt: at(30), updatedAt: at(30) }),
      { startImmediately: true },
    );
    yield* store.touchBox("box-a", at(31));
    yield* Fiber.join(saving);
    expect(yield* savedUses(sql)).toEqual([["box-a", at(31)]]);
    expect(yield* store.getByBoxId("box-a")).toMatchObject({
      lastActiveAt: at(31),
      snapshotCreatedAt: at(30),
    });
  }),
);

it.effect("a failed write changes nothing, and an unsaved use or index is tried again", () =>
  Effect.gen(function* () {
    const tmp = yield* makeTmp;
    const { store, sql } = yield* start(tmp);
    const index = () => NodeFS.readFileSync(NodePath.join(tmp, "active"), "utf8");
    yield* store.upsertBox(boxRow("box-a", { attachedThreadsJson: '["t-child"]' }));
    const before = yield* store.getByBoxId("box-a");
    yield* sql`
      CREATE TRIGGER disk_full BEFORE UPDATE ON t4_session_boxes
      BEGIN SELECT RAISE(ABORT, 'disk full'); END
    `;
    const failed = yield* Effect.exit(
      store.updateBox("box-a", {
        state: "stopped",
        worktreePath: "/t3/worktrees/moved",
        attachedThreadsJson: null,
        updatedAt: at(5),
      }),
    );
    expect(Exit.isFailure(failed)).toBe(true);
    expect(yield* store.getByBoxId("box-a")).toBe(before);
    expect(yield* store.getByWorktreePath("/t3/worktrees/box-a")).toBe(before);
    expect(yield* store.getByWorktreePath("/t3/worktrees/moved")).toBeNull();
    expect(yield* store.getByThreadId("t-child")).toBe(before);
    expect(index()).toBe("/t3/worktrees/box-a\tbox-a\trunning\n");
    expect(() => Object.assign(before!, { state: "stopped" })).toThrow(TypeError);

    yield* store.touchBox("box-a", at(10));
    yield* TestClock.adjust("1 minute");
    // The next write waits for the failed one.
    expect(
      Exit.isFailure(yield* Effect.exit(store.updateBox("box-a", { updatedAt: at(61) }))),
    ).toBe(true);
    expect((yield* store.getByBoxId("box-a"))?.lastActiveAt).toBe(at(10));
    yield* sql`DROP TRIGGER disk_full`;

    const indexWritten = Promise.withResolvers<void>();
    const realRename = NodeFS.promises.rename;
    const rename = yield* Effect.acquireRelease(
      Effect.sync(() =>
        vi
          .spyOn(NodeFS.promises, "rename")
          .mockRejectedValueOnce(new Error("disk full"))
          .mockImplementationOnce(async (from, to) => {
            await realRename(from, to);
            indexWritten.resolve();
          }),
      ),
      (spy) => Effect.sync(() => spy.mockRestore()),
    );
    yield* store.updateBox("box-a", { state: "stopped", updatedAt: at(62) });
    expect(yield* savedUses(sql)).toEqual([["box-a", at(10)]]);
    expect(index()).toContain("running");
    yield* TestClock.adjust("1 minute");
    yield* Effect.promise(() => indexWritten.promise);
    expect(index()).toContain("stopped");
    yield* store.syncActiveIndex();
    expect(rename).toHaveBeenCalledTimes(2);
  }),
);

it.effect("a stop saves the last uses, and the next start has every row and writes the index", () =>
  Effect.gen(function* () {
    const tmp = yield* makeTmp;
    const first = yield* start(tmp);
    yield* first.store.upsertBox(boxRow("box-a", { attachedThreadsJson: '["t-child"]' }));
    yield* first.store.upsertBox(boxRow("box-b"));
    yield* first.store.upsertBox(boxRow("box-gone", { state: "terminated", terminatedAt: at(1) }));
    yield* first.store.upsertBox(boxRow("box-deleted"));
    yield* first.store.deleteBox("box-deleted");
    yield* first.store.touchBox("box-a", at(10));
    yield* first.store.touchBox("box-b", at(20));
    const before = yield* first.store.listAll({ includeTerminated: true });
    yield* first.stop;
    NodeFS.rmSync(NodePath.join(tmp, "active"));

    const indexWritten = Promise.withResolvers<void>();
    const rename = NodeFS.promises.rename;
    yield* Effect.acquireRelease(
      Effect.sync(() =>
        vi.spyOn(NodeFS.promises, "rename").mockImplementationOnce(async (from, to) => {
          await rename(from, to);
          indexWritten.resolve();
        }),
      ),
      (spy) => Effect.sync(() => spy.mockRestore()),
    );
    const second = yield* start(tmp);
    expect(yield* second.store.listAll({ includeTerminated: true })).toEqual(before);
    expect(before.map((row) => [row.boxId, row.lastActiveAt])).toEqual([
      ["box-a", at(10)],
      ["box-b", at(20)],
      ["box-gone", at(0)],
    ]);
    yield* Effect.promise(() => indexWritten.promise);
    expect(NodeFS.readFileSync(NodePath.join(tmp, "active"), "utf8")).toBe(
      "/t3/worktrees/box-a\tbox-a\trunning\n/t3/worktrees/box-b\tbox-b\trunning\n",
    );
  }),
);

it.effect("finds and orders boxes as the table does, equal times included", () =>
  Effect.gen(function* () {
    const { store, sql } = yield* start(yield* makeTmp);
    const states = ["running", "stopped", "terminated", "provisioning"] as const;
    for (let index = 0; index < 60; index += 1) {
      const row = boxRow(`box-${(index * 37) % 60}`, {
        threadId: `t-${index % 5}`,
        worktreePath: `/t3/worktrees/w-${index % 4}${index % 8 > 5 ? "/nested" : ""}`,
        state: states[(index * 7) % 4]!,
        attachedThreadsJson: index % 3 === 0 ? `["t-${index % 7}","t-child-${index % 2}"]` : null,
        createdAt: at(index % 6),
        updatedAt: at(index % 3),
      });
      yield* store.upsertBox(row);
      // A box that moves keeps its place in the table.
      if (index % 10 === 0) {
        yield* store.updateBox(row.boxId, {
          worktreePath: "/t3/worktrees/w-1",
          updatedAt: at(2),
        });
      }
    }
    const ids = (rows: ReadonlyArray<{ readonly box_id: string }>) => rows.map((row) => row.box_id);
    type Id = { readonly box_id: string };
    for (const includeTerminated of [true, false]) {
      expect((yield* store.listAll({ includeTerminated })).map((row) => row.boxId)).toEqual(
        ids(
          yield* sql<Id>`
            SELECT box_id FROM t4_session_boxes
            WHERE ${includeTerminated ? 1 : 0} OR state != 'terminated'
            ORDER BY created_at DESC, box_id ASC
          `,
        ),
      );
    }
    expect((yield* store.listByState(["running", "provisioning"])).map((row) => row.boxId)).toEqual(
      ids(
        yield* sql<Id>`
          SELECT box_id FROM t4_session_boxes WHERE state IN ('running', 'provisioning')
          ORDER BY updated_at DESC, box_id ASC
        `,
      ),
    );
    for (const path of [0, 1, 2, 3, 4].map((id) => `/t3/worktrees/w-${id}`)) {
      const exact = ids(
        yield* sql<Id>`
          SELECT box_id FROM t4_session_boxes WHERE worktree_path = ${path} AND state != 'terminated'
          ORDER BY updated_at DESC LIMIT 1
        `,
      )[0];
      expect((yield* store.getByWorktreePath(path))?.boxId).toBe(exact);
      expect((yield* store.findOwningBoxByPath(`${path}/`))?.boxId).toBe(exact);
      const above = ids(
        yield* sql<Id>`
          SELECT box_id FROM t4_session_boxes WHERE worktree_path = ${path} AND state != 'terminated'
          ORDER BY created_at DESC, box_id ASC LIMIT 1
        `,
      )[0];
      expect((yield* store.findOwningBoxByPath(`${path}/src/app.ts`))?.boxId).toBe(above);
    }
    for (const threadId of [0, 1, 2, 3, 4, 5, 6].map((id) => `t-${id}`).concat("t-child-1", "x")) {
      const attached = ids(
        yield* sql<Id>`
          SELECT box_id FROM t4_session_boxes, json_each(attached_threads_json) AS child
          WHERE state != 'terminated' AND child.value = ${threadId}
          ORDER BY updated_at DESC, box_id ASC LIMIT 1
        `,
      )[0];
      expect((yield* store.findByAttachedThread(threadId))?.boxId).toBe(attached);
      const own = (yield* sql<Id & { readonly state: string }>`
        SELECT box_id, state FROM t4_session_boxes WHERE thread_id = ${threadId}
        ORDER BY CASE WHEN state != 'terminated' THEN 0 ELSE 1 END ASC, updated_at DESC LIMIT 1
      `)[0];
      expect((yield* store.getByThreadId(threadId))?.boxId).toBe(
        own !== undefined && own.state !== "terminated" ? own.box_id : (attached ?? own?.box_id),
      );
    }
  }),
);
