import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { describe, expect, it } from "@effect/vitest";
import {
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ThreadShell,
  ThreadId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as TestClock from "effect/testing/TestClock";

import * as McpToolAccessTestkit from "../mcp/McpToolAccess.testkit.ts";
import * as ThreadManagement from "../orchestration-v2/ThreadManagementService.ts";
import * as T4ArchivedHandoffs from "./T4ArchivedHandoffs.ts";
import * as T4Config from "./T4Config.ts";
import * as T4Delivery from "./T4Delivery.ts";
import * as T4Ledger from "./T4Ledger.ts";
import * as T4Sql from "./T4Sql.ts";
import * as T4Store from "./T4Store.ts";

const NOW = Date.parse("2026-12-08T16:00:00.000Z");
const DAY_MS = 24 * 3600_000;

const shell = (
  id: string,
  title: string,
  overrides: Partial<OrchestrationV2ThreadShell> = {},
): OrchestrationV2ThreadShell => ({
  ...McpToolAccessTestkit.liveThreadShell(ThreadId.make(id)),
  title,
  ...overrides,
});

const makeHarness = (initial: ReadonlyArray<OrchestrationV2ThreadShell>) => {
  const byId = new Map<string, OrchestrationV2ThreadShell>(initial.map((t) => [t.id, t]));
  const delivered: Array<{
    readonly to: string;
    readonly text: string;
    readonly patient: boolean;
    readonly notice: boolean;
  }> = [];

  const snapshotCalls: Array<unknown> = [];
  const broken = { deliver: false };

  const threadMgmt = Layer.mock(ThreadManagement.ThreadManagementService)({
    getShellSnapshot: (options) =>
      Effect.sync(() => {
        snapshotCalls.push(options);
        return {
          threads: [...byId.values()].filter((t) => t.archivedAt === null),
          archivedThreads: [...byId.values()].filter((t) => t.archivedAt !== null),
        } as never;
      }),
    getThreadShell: (id) => Effect.succeed(byId.get(id) ?? null),
  });

  const delivery = Layer.mock(T4Delivery.T4Delivery)({
    deliver: (input) =>
      Effect.suspend(() => {
        if (broken.deliver)
          return Effect.fail(new T4Delivery.T4DeliveryError({ message: "box asleep" }));
        delivered.push({
          to: input.target.id,
          text: input.text,
          patient: input.patient === true,
          notice: input.notice === true,
        });
        return Effect.succeed({ delivery: "started", how: "delivered" } as never);
      }),
  });

  const base = Layer.mergeAll(
    threadMgmt,
    delivery,
    Layer.succeed(T4Config.T4ServerConfig, T4Config.defaultT4ServerConfig),
    T4Store.layer.pipe(Layer.provide(Layer.merge(T4Sql.layerMemory, NodeCrypto.layer))),
  );

  const layer = Layer.mergeAll(base, T4Ledger.layer.pipe(Layer.provide(base)));
  return { byId, delivered, snapshotCalls, broken, layer };
};

const archivedEvent = (thread: OrchestrationV2ThreadShell): OrchestrationV2DomainEvent =>
  ({
    type: "thread.archived",
    threadId: thread.id,
    payload: thread,
  }) as unknown as OrchestrationV2DomainEvent;

describe("T4ArchivedHandoffs and T4Ledger targetClosed (AI-232)", () => {
  it.effect("excludes handoffs targeting archived or deleted threads from world.live", () => {
    const sender = shell("t4-sender", "PM: USA-3811");
    const activeTarget = shell("t4-active", "USA-3812 Active");
    const archivedTarget = shell("t4-archived", "USA-3811 Archived", {
      archivedAt: DateTime.makeUnsafe(NOW - 3600_000),
    });
    const h = makeHarness([sender, activeTarget, archivedTarget]);
    return Effect.gen(function* () {
      const store = yield* T4Store.T4Store;
      const ledger = yield* T4Ledger.T4Ledger;
      yield* store.recordHandoff({
        kind: "handoff",
        fromThreadId: sender.id,
        fromTitle: sender.title,
        toThreadId: activeTarget.id,
        projectId: sender.projectId,
        summary: "still open",
      });
      yield* store.recordHandoff({
        kind: "handoff",
        fromThreadId: sender.id,
        fromTitle: sender.title,
        toThreadId: archivedTarget.id,
        projectId: sender.projectId,
        summary: "archived target",
      });
      yield* store.recordHandoff({
        kind: "handoff",
        fromThreadId: sender.id,
        fromTitle: sender.title,
        toThreadId: "t4-deleted-gone",
        projectId: sender.projectId,
        summary: "deleted target",
      });

      const world = yield* ledger.world();
      expect(world.open).toHaveLength(3);
      expect(world.live.map((entry) => entry.toThreadId)).toEqual([activeTarget.id]);
      expect(ledger.facts(world, sender.id).owedBy).toBe(1);
      expect(ledger.facts(world, archivedTarget.id).owes).toBe(0);
    }).pipe(Effect.provide(h.layer));
  });

  it.effect(
    "notifies an active sender once and settles debt when a target archives, without reopening it",
    () => {
      const sender = shell("t4-sender", "PM: Release");
      const target = shell("t4-target", "AB-5 Target");
      const h = makeHarness([sender, target]);
      return Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const store = yield* T4Store.T4Store;
        yield* store.recordHandoff({
          kind: "spawn",
          fromThreadId: sender.id,
          fromTitle: sender.title,
          toThreadId: target.id,
          projectId: sender.projectId,
          summary: "Own AB-5 fix",
        });

        const archived = { ...target, archivedAt: DateTime.makeUnsafe(NOW) };
        h.byId.set(target.id, archived);
        yield* T4ArchivedHandoffs.handleEvent(archivedEvent(archived));

        expect(yield* store.openHandoffs()).toEqual([]);
        expect(h.delivered).toHaveLength(1);
        expect(h.delivered[0]).toMatchObject({ to: sender.id, patient: true, notice: true });
        expect(h.delivered[0]!.text).toContain('spawned thread "AB-5 Target"');
        expect(h.delivered[0]!.text).toContain("was archived before answering your spawn");
        expect(h.delivered[0]!.text).toContain('("Own AB-5 fix")');
        expect(h.delivered[0]!.text).toContain("Do not reopen the archived thread");

        // Replaying the event or running the sweep does not notify again.
        yield* T4ArchivedHandoffs.handleEvent(archivedEvent(archived));
        yield* T4ArchivedHandoffs.sweep;
        expect(h.delivered).toHaveLength(1);
      }).pipe(Effect.provide(h.layer));
    },
  );

  it.effect("keeps the debt until the sender could be told, then tells it once (AI-837)", () => {
    const sender = shell("t4-sender", "PM: Release");
    const target = shell("t4-target", "AB-5 Target", { archivedAt: DateTime.makeUnsafe(NOW) });
    const h = makeHarness([sender, target]);
    return Effect.gen(function* () {
      yield* TestClock.setTime(NOW);
      const store = yield* T4Store.T4Store;
      for (const kind of ["spawn", "handoff"] as const) {
        yield* store.recordHandoff({
          kind,
          fromThreadId: sender.id,
          fromTitle: sender.title,
          toThreadId: target.id,
          projectId: sender.projectId,
          summary: `Own AB-5 (${kind})`,
        });
      }
      const owed = (yield* store.openHandoffs()).length;
      h.broken.deliver = true;
      yield* T4ArchivedHandoffs.handleEvent(archivedEvent(target));
      expect(yield* store.openHandoffs()).toHaveLength(owed);

      h.broken.deliver = false;
      yield* TestClock.adjust("5 minutes");
      yield* T4ArchivedHandoffs.sweep;
      yield* T4ArchivedHandoffs.sweep;
      expect(h.delivered).toHaveLength(1);
      expect(yield* store.openHandoffs()).toEqual([]);
    }).pipe(Effect.provide(h.layer));
  });

  it.effect(
    "settles incoming debts for settled/archived senders and outgoing debts silently without reopening",
    () => {
      const settledSender = shell("t4-settled-sender", "Done PM", {
        settledAt: DateTime.makeUnsafe(NOW - 3600_000),
      });
      const archivedSender = shell("t4-archived-sender", "Old PM", {
        archivedAt: DateTime.makeUnsafe(NOW - 3600_000),
      });
      const activeDownstream = shell("t4-downstream", "Downstream worker");
      const target = shell("t4-target", "USA-3811 Worker");
      const h = makeHarness([settledSender, archivedSender, activeDownstream, target]);
      return Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const store = yield* T4Store.T4Store;
        yield* store.recordHandoff({
          kind: "handoff",
          fromThreadId: settledSender.id,
          fromTitle: settledSender.title,
          toThreadId: target.id,
          projectId: target.projectId,
          summary: "from settled",
        });
        yield* store.recordHandoff({
          kind: "handoff",
          fromThreadId: archivedSender.id,
          fromTitle: archivedSender.title,
          toThreadId: target.id,
          projectId: target.projectId,
          summary: "from archived",
        });
        yield* store.recordHandoff({
          kind: "handoff",
          fromThreadId: target.id,
          fromTitle: target.title,
          toThreadId: activeDownstream.id,
          projectId: target.projectId,
          summary: "outgoing from archived",
        });

        const archived = { ...target, archivedAt: DateTime.makeUnsafe(NOW) };
        h.byId.set(target.id, archived);
        yield* T4ArchivedHandoffs.handleEvent(archivedEvent(archived));

        expect(yield* store.openHandoffs()).toEqual([]);
        expect(h.delivered).toEqual([]);
      }).pipe(Effect.provide(h.layer));
    },
  );

  it.effect(
    "sweep notifies for recently archived targets and settles ancient pre-upgrade rows silently",
    () => {
      const sender = shell("t4-sender", "Linear orchestrator");
      const recentArchived = shell("t4-recent", "USA-3811 Recent", {
        archivedAt: DateTime.makeUnsafe(NOW - 4 * DAY_MS),
      });
      const ancientArchived = shell("t4-ancient", "USA-100 Ancient", {
        archivedAt: DateTime.makeUnsafe(NOW - 30 * DAY_MS),
      });
      const h = makeHarness([sender, recentArchived, ancientArchived]);
      return Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const store = yield* T4Store.T4Store;
        yield* store.recordHandoff({
          kind: "handoff",
          fromThreadId: sender.id,
          fromTitle: sender.title,
          toThreadId: recentArchived.id,
          projectId: sender.projectId,
          summary: "recent debt",
        });
        yield* store.recordHandoff({
          kind: "handoff",
          fromThreadId: sender.id,
          fromTitle: sender.title,
          toThreadId: ancientArchived.id,
          projectId: sender.projectId,
          summary: "ancient debt",
        });

        yield* T4ArchivedHandoffs.sweep;
        expect(yield* store.openHandoffs()).toEqual([]);
        expect(h.delivered).toHaveLength(1);
        expect(h.delivered[0]!.text).toContain("USA-3811 Recent");
      }).pipe(Effect.provide(h.layer));
    },
  );

  it.effect(
    "skips getShellSnapshot when no open handoffs exist and scopes world/reconcile calls without full archive scans (AI-770)",
    () => {
      const sender = shell("t4-sender", "Active PM");
      const activeTarget = shell("t4-target", "Active Target");
      const unrelatedActive = shell("t4-unrelated-active", "Unrelated Active");
      const unrelatedArchived = shell("t4-unrelated-archived", "Unrelated Archived", {
        archivedAt: DateTime.makeUnsafe(NOW - 10 * DAY_MS),
      });
      const h = makeHarness([sender, activeTarget, unrelatedActive, unrelatedArchived]);
      return Effect.gen(function* () {
        yield* TestClock.setTime(NOW);
        const store = yield* T4Store.T4Store;
        const ledger = yield* T4Ledger.T4Ledger;

        // 0 open handoffs: sweep, handleEvent, and worldForOpenHandoffs make 0 getShellSnapshot calls.
        yield* T4ArchivedHandoffs.sweep;
        yield* T4ArchivedHandoffs.handleEvent(archivedEvent(unrelatedArchived));
        const emptyWorld = yield* ledger.worldForOpenHandoffs();
        expect(emptyWorld.threads).toEqual([]);
        expect(h.snapshotCalls).toEqual([]);

        // Bare ledger.world() defaults to location: "active" and never includes archived threads.
        const defaultWorld = yield* ledger.world();
        expect(defaultWorld.byId.has(unrelatedArchived.id)).toBe(false);
        expect(h.snapshotCalls).toEqual([{ location: "active" }]);
        h.snapshotCalls.length = 0;

        // With one open handoff, archiving the target only fetches the 2 participating threadIds.
        yield* store.recordHandoff({
          kind: "handoff",
          fromThreadId: sender.id,
          fromTitle: sender.title,
          toThreadId: activeTarget.id,
          projectId: sender.projectId,
          summary: "Finish fix",
        });
        const archivedTarget = { ...activeTarget, archivedAt: DateTime.makeUnsafe(NOW) };
        h.byId.set(activeTarget.id, archivedTarget);
        yield* T4ArchivedHandoffs.handleEvent(archivedEvent(archivedTarget));
        expect(h.snapshotCalls).toHaveLength(1);
        expect(h.snapshotCalls[0]).toEqual({
          threadIds: expect.arrayContaining([sender.id, activeTarget.id]),
        });
        expect((h.snapshotCalls[0] as { threadIds: ReadonlyArray<string> }).threadIds).toHaveLength(
          2,
        );
      }).pipe(Effect.provide(h.layer));
    },
  );
});
