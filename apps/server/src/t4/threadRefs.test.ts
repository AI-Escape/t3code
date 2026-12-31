import * as NodeSqliteClient from "@t3tools/shared/nodeSqliteClient";
import { describe, expect, it } from "@effect/vitest";
import { ThreadId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";

import * as ThreadManagementService from "../orchestration-v2/ThreadManagementService.ts";
import { resolveThreadRef, shortId } from "./T4Threads.ts";
import { resolveThreadIdParam } from "./threadRefs.ts";

const thread = (id: string, title: string) =>
  ({ id: ThreadId.make(id), title, archivedAt: null, deletedAt: null }) as never;

const threads = [
  thread("t4-1c558f0a-1111-4222-8333-444455556666", "USA-1520 Backorder status"),
  thread("mcp:9b2e7d41-aaaa-4bbb-8ccc-dddd00001111", "USA-1519 No invoice request"),
  thread("t4-1c55aaaa-1111-4222-8333-444455556666", "Release manager — usa-rs"),
];

const services = Layer.mock(ThreadManagementService.ThreadManagementService)({
  getThreadShell: (id: ThreadId) =>
    Effect.succeed((threads.find((t: { id: string }) => t.id === id) ?? null) as never),
  getShellSnapshot: () => Effect.succeed({ threads, archivedThreads: [] } as never),
});

const resolve = (threadId: string) =>
  resolveThreadIdParam({ threadId, message: "hi" }).pipe(Effect.provide(services));

describe("t4 thread refs", () => {
  it("short ids leave out t4-", () => {
    expect(shortId("t4-1c558f0a-1111-4222-8333-444455556666")).toBe("1c558f0a");
    expect(shortId("mcp:9b2e7d41-aaaa-4bbb-8ccc-dddd00001111")).toBe("9b2e7d41");
  });

  it.effect("resolves short ids with or without t4-, bare uuids and titles", () =>
    Effect.gen(function* () {
      expect((yield* resolve("1c558f0a")).threadId).toBe("t4-1c558f0a-1111-4222-8333-444455556666");
      expect((yield* resolve("t4-1c558f0a")).threadId).toBe(
        "t4-1c558f0a-1111-4222-8333-444455556666",
      );
      expect((yield* resolve("9b2e7d41-aaaa-4bbb-8ccc-dddd00001111")).threadId).toBe(
        "mcp:9b2e7d41-aaaa-4bbb-8ccc-dddd00001111",
      );
      expect((yield* resolve("USA-1519")).threadId).toBe(
        "mcp:9b2e7d41-aaaa-4bbb-8ccc-dddd00001111",
      );
      expect((yield* resolve("USA-1519")).message).toBe("hi");
      // The title it had before the thread renamed itself still finds it by issue id.
      expect((yield* resolve("USA-1520 Save real warehouse addresses")).threadId).toBe(
        "t4-1c558f0a-1111-4222-8333-444455556666",
      );
    }),
  );

  it.effect("leaves exact, ambiguous and unknown refs alone", () =>
    Effect.gen(function* () {
      expect((yield* resolve("t4-1c558f0a-1111-4222-8333-444455556666")).threadId).toBe(
        "t4-1c558f0a-1111-4222-8333-444455556666",
      );
      // "t4-1c55" names two threads; too short a bare prefix matches nothing.
      expect((yield* resolve("t4-1c55")).threadId).toBe("t4-1c55");
      expect((yield* resolve("nope")).threadId).toBe("nope");
      expect(resolveThreadRef("1c5", threads).type).toBe("none");
    }),
  );

  it.effect("passes params without a threadId through", () =>
    Effect.gen(function* () {
      expect(
        yield* resolveThreadIdParam({ projectId: "p" }).pipe(Effect.provide(services)),
      ).toEqual({ projectId: "p" });
    }),
  );

  it.effect(
    "resolves short ids, titles, and archived threads via SqlClient without calling getShellSnapshot (AI-770)",
    () =>
      Effect.gen(function* () {
        const sql = yield* SqlClient.SqlClient;
        yield* sql`CREATE TABLE orchestration_v2_projection_threads (
          thread_id TEXT PRIMARY KEY,
          title TEXT NOT NULL,
          archived_at TEXT,
          deleted_at TEXT
        )`;
        yield* sql`INSERT INTO orchestration_v2_projection_threads VALUES
          ('t4-1c558f0a-1111-4222-8333-444455556666', 'USA-1520 Backorder status', NULL, NULL),
          ('t4-99887766-aaaa-4bbb-8ccc-dddd00001111', 'USA-9999 Archived task', '2026-12-01T00:00:00.000Z', NULL),
          ('t4-deadbeef-aaaa-4bbb-8ccc-dddd00001111', 'USA-0000 Deleted task', NULL, '2026-12-01T00:00:00.000Z')`;

        let snapshotCalls = 0;
        const noSnapshotThreads = Layer.mock(ThreadManagementService.ThreadManagementService)({
          getThreadShell: () => Effect.succeed(null),
          getShellSnapshot: () =>
            Effect.sync(() => {
              snapshotCalls += 1;
              return { threads: [], archivedThreads: [] } as never;
            }),
        });

        const resolvedActive = yield* resolveThreadIdParam({ threadId: "1c558f0a" }).pipe(
          Effect.provide(noSnapshotThreads),
        );
        expect(resolvedActive.threadId).toBe("t4-1c558f0a-1111-4222-8333-444455556666");

        const resolvedArchived = yield* resolveThreadIdParam({ threadId: "USA-9999" }).pipe(
          Effect.provide(noSnapshotThreads),
        );
        expect(resolvedArchived.threadId).toBe("t4-99887766-aaaa-4bbb-8ccc-dddd00001111");

        const deletedIgnored = yield* resolveThreadIdParam({ threadId: "USA-0000" }).pipe(
          Effect.provide(noSnapshotThreads),
        );
        expect(deletedIgnored.threadId).toBe("USA-0000");

        expect(snapshotCalls).toBe(0);
      }).pipe(Effect.provide(NodeSqliteClient.layer({ filename: ":memory:" }))),
  );
});
