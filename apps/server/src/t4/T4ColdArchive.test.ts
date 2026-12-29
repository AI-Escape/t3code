// oxlint-disable effecttsgo/node-builtin-import -- tests verify real .jsonl.zst cold archives and tamper rejection on disk.
import * as NodeFS from "node:fs";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";

import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import {
  EventId,
  MessageId,
  NodeId,
  ProjectId,
  ProviderInstanceId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2AppThread,
  type OrchestrationV2ExecutionNode,
  type OrchestrationV2Run,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as SqlClient from "effect/sql/SqlClient";
import * as SqlError from "effect/sql/SqlError";
import * as TestClock from "effect/testing/TestClock";

import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import {
  checkArchiveDestination,
  layer as coldArchiveLayer,
  resolveColdArchiveConfig,
  T4ColdArchive,
} from "./T4ColdArchive.ts";
import * as T4Sql from "./T4Sql.ts";
import * as T4Store from "./T4Store.ts";
import { readThreadContext } from "./T4ThreadContext.ts";

const PROJECT_ID = ProjectId.make("proj-cold");
const INSTANCE_ID = ProviderInstanceId.make("claudeAgent");

const makeTestLayer = () => {
  const basePersistence = SqlitePersistence.layerMemory;
  const t4StoreLayer = T4Store.layer.pipe(
    Layer.provide(T4Sql.layerMemory),
    Layer.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  );
  const coldLayer = coldArchiveLayer.pipe(Layer.provideMerge(t4StoreLayer));
  const projectionLayer = ProjectionStore.layer.pipe(
    Layer.provideMerge(coldLayer),
    Layer.provide(NodeCrypto.layerDigest),
  );
  return projectionLayer.pipe(Layer.provideMerge(basePersistence));
};

const makeThreadPayload = (
  threadId: ThreadId,
  opts: {
    readonly createdAt: DateTime.Utc;
    readonly updatedAt: DateTime.Utc;
    readonly archivedAt: DateTime.Utc | null;
    readonly settledAt: DateTime.Utc | null;
    readonly forkedFromThreadId?: ThreadId;
  },
): OrchestrationV2AppThread => ({
  id: threadId,
  projectId: PROJECT_ID,
  title: `Thread ${threadId}`,
  modelSelection: { instanceId: INSTANCE_ID, model: "claude-opus-5-5" },
  runtimeMode: "full-access",
  interactionMode: "default",
  branch: null,
  worktreePath: null,
  providerInstanceId: INSTANCE_ID,
  activeProviderThreadId: null,
  lineage: {
    rootThreadId: threadId,
    parentThreadId: null,
    relationshipToParent: null,
  },
  forkedFrom:
    opts.forkedFromThreadId === undefined
      ? null
      : {
          type: "run" as const,
          threadId: opts.forkedFromThreadId,
          runId: RunId.make(`run:${opts.forkedFromThreadId}`),
        },
  createdBy: "user",
  creationSource: "web",
  settledOverride: opts.settledAt === null ? null : "settled",
  settledAt: opts.settledAt,
  lastVisitedAt: null,
  createdAt: opts.createdAt,
  updatedAt: opts.updatedAt,
  archivedAt: opts.archivedAt,
  deletedAt: null,
});

const seedThread = Effect.fn("T4ColdArchive.test.seedThread")(function* (input: {
  readonly threadId: ThreadId;
  readonly archivedAt: DateTime.Utc | null;
  readonly settledAt: DateTime.Utc | null;
  readonly updatedAt: DateTime.Utc;
  readonly turnItemCount: number;
  readonly includeUserInputCard?: boolean;
  readonly forkedFromThreadId?: ThreadId;
}) {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const sql = yield* SqlClient.SqlClient;
  const thread = makeThreadPayload(input.threadId, {
    createdAt: input.updatedAt,
    updatedAt: input.updatedAt,
    archivedAt: input.archivedAt,
    settledAt: input.settledAt,
    ...(input.forkedFromThreadId === undefined
      ? {}
      : { forkedFromThreadId: input.forkedFromThreadId }),
  });
  const runId = RunId.make(`run:${input.threadId}`);
  const nodeId = NodeId.make(`node:${input.threadId}`);
  const run: OrchestrationV2Run = {
    id: runId,
    threadId: input.threadId,
    ordinal: 1,
    providerInstanceId: INSTANCE_ID,
    providerThreadId: null,
    userMessageId: MessageId.make(`msg:${input.threadId}`),
    rootNodeId: nodeId,
    activeAttemptId: null,
    status: "completed",
    modelSelection: thread.modelSelection,
    requestedAt: input.updatedAt,
    startedAt: input.updatedAt,
    completedAt: input.updatedAt,
    checkpointId: null,
    contextHandoffId: null,
    queuePosition: null,
  };
  const node: OrchestrationV2ExecutionNode = {
    id: nodeId,
    threadId: input.threadId,
    runId,
    parentNodeId: null,
    rootNodeId: nodeId,
    kind: "root_turn",
    status: "completed",
    countsForRun: true,
    providerThreadId: null,
    providerTurnId: null,
    nativeItemRef: null,
    runtimeRequestId: null,
    checkpointScopeId: null,
    startedAt: input.updatedAt,
    completedAt: input.updatedAt,
  };

  yield* projections.apply({
    id: EventId.make(`evt:create:${input.threadId}`),
    type: "thread.created",
    threadId: input.threadId,
    occurredAt: input.updatedAt,
    payload: thread,
  });
  yield* projections.apply({
    id: EventId.make(`evt:run:${input.threadId}`),
    type: "run.updated",
    threadId: input.threadId,
    runId,
    occurredAt: input.updatedAt,
    payload: run,
  });
  yield* projections.apply({
    id: EventId.make(`evt:node:${input.threadId}`),
    type: "node.updated",
    threadId: input.threadId,
    runId,
    nodeId,
    occurredAt: input.updatedAt,
    payload: node,
  });

  let ordinal = 1;
  for (let i = 0; i < input.turnItemCount; i += 1) {
    const item: OrchestrationV2TurnItem = {
      id: TurnItemId.make(`item:${input.threadId}:${i}`),
      threadId: input.threadId,
      runId,
      nodeId,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: ordinal++,
      type: "command_execution",
      status: "completed",
      title: `Command ${i}`,
      input: `echo step ${i}`,
      output: `payload-${input.threadId}-${i}-${"x".repeat(64)}`,
      exitCode: 0,
      startedAt: input.updatedAt,
      completedAt: input.updatedAt,
      updatedAt: input.updatedAt,
    };
    yield* projections.apply({
      id: EventId.make(`evt:item:${input.threadId}:${i}`),
      type: "turn-item.updated",
      threadId: input.threadId,
      runId,
      nodeId,
      occurredAt: input.updatedAt,
      payload: item,
    });
    yield* sql`
      INSERT INTO orchestration_v2_turn_item_positions (thread_id, turn_item_id, ordinal)
      VALUES (${input.threadId}, ${item.id}, ${item.ordinal})
    `;
  }

  if (input.includeUserInputCard) {
    const card: OrchestrationV2TurnItem = {
      id: TurnItemId.make(`item:${input.threadId}:card`),
      threadId: input.threadId,
      runId,
      nodeId,
      providerThreadId: null,
      providerTurnId: null,
      nativeItemRef: null,
      parentItemId: null,
      ordinal: ordinal++,
      type: "user_input_request",
      status: "completed",
      title: "Plan",
      requestId: RuntimeRequestId.make(`req:${input.threadId}`),
      questions: [
        {
          id: "q1",
          header: "Plan",
          question: "Approve?",
          options: [{ label: "Approve", description: "Proceed" }],
        },
      ],
      questionAnswer: {
        requestId: RuntimeRequestId.make(`req:${input.threadId}`),
        answers: { q1: "Approve" },
        attachmentsByQuestionId: {},
      },
      startedAt: input.updatedAt,
      completedAt: input.updatedAt,
      updatedAt: input.updatedAt,
    };
    yield* projections.apply({
      id: EventId.make(`evt:card:${input.threadId}`),
      type: "turn-item.updated",
      threadId: input.threadId,
      runId,
      nodeId,
      occurredAt: input.updatedAt,
      payload: card,
    });
    yield* sql`
      INSERT INTO orchestration_v2_turn_item_positions (thread_id, turn_item_id, ordinal)
      VALUES (${input.threadId}, ${card.id}, ${card.ordinal})
    `;
  }
});

describe("T4ColdArchive", () => {
  it("defaults to OFF (T4_COLD_ARCHIVE_DAYS=0) and enforces fail-closed destination checks", () => {
    expect(resolveColdArchiveConfig({})).toEqual({
      days: 0,
      archiveDir: "/cold-archive",
      allowSameFs: false,
      dryRun: false,
    });
    expect(resolveColdArchiveConfig({ T4_COLD_ARCHIVE_DAYS: "-5" }).days).toBe(0);
    expect(resolveColdArchiveConfig({ T4_COLD_ARCHIVE_DAYS: "30" }).days).toBe(30);

    const tmp = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-cold-check-"));
    try {
      const missing = checkArchiveDestination(NodePath.join(tmp, "missing"), ":memory:", true);
      expect(missing.ok).toBe(false);
      expect(missing.exists).toBe(false);

      const dbDir = NodePath.join(tmp, "userdata");
      const archiveDir = NodePath.join(tmp, "archive");
      NodeFS.mkdirSync(dbDir);
      NodeFS.mkdirSync(archiveDir);
      // Same filesystem fails closed unless T4_COLD_ARCHIVE_ALLOW_SAME_FS=1.
      const sameFsBlocked = checkArchiveDestination(
        archiveDir,
        NodePath.join(dbDir, "statev2.sqlite"),
        false,
      );
      expect(sameFsBlocked.ok).toBe(false);
      expect(sameFsBlocked.sameFs).toBe(true);

      const sameFsAllowed = checkArchiveDestination(
        archiveDir,
        NodePath.join(dbDir, "statev2.sqlite"),
        true,
      );
      expect(sameFsAllowed.ok).toBe(true);
    } finally {
      NodeFS.rmSync(tmp, { recursive: true, force: true });
    }
  });

  it.effect(
    "archives eligible aged threads in 50-row batches, preserves hot user_input_request cards, skips protected/fork-source threads, and transparently hydrates via ProjectionStore",
    () =>
      Effect.gen(function* () {
        const archiveDir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-cold-archive-"));
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => NodeFS.rmSync(archiveDir, { recursive: true, force: true })),
        );

        const sql = yield* SqlClient.SqlClient;
        const store = yield* T4Store.T4Store;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const cold = yield* T4ColdArchive;

        const nowMs = Date.parse("2026-12-28T18:00:00.000Z");
        yield* TestClock.setTime(nowMs);
        const oldAt = DateTime.makeUnsafe(nowMs - 45 * 24 * 3600_000);
        const recentAt = DateTime.makeUnsafe(nowMs - 5 * 24 * 3600_000);

        const eligibleId = ThreadId.make("t4-eligible-old");
        const recentId = ThreadId.make("t4-recent-archived");
        const keptOpenId = ThreadId.make("t4-kept-open");
        const forkSourceId = ThreadId.make("t4-fork-source");
        const liveForkId = ThreadId.make("t4-live-fork");

        // 65 turn items exercises multi-batch (PURGE_BATCH_SIZE=50) deletion + 1 hot card.
        yield* seedThread({
          threadId: eligibleId,
          archivedAt: oldAt,
          settledAt: oldAt,
          updatedAt: oldAt,
          turnItemCount: 65,
          includeUserInputCard: true,
        });
        yield* seedThread({
          threadId: recentId,
          archivedAt: recentAt,
          settledAt: recentAt,
          updatedAt: recentAt,
          turnItemCount: 3,
        });
        yield* seedThread({
          threadId: keptOpenId,
          archivedAt: oldAt,
          settledAt: oldAt,
          updatedAt: oldAt,
          turnItemCount: 3,
        });
        yield* store.setKeepOpen(keptOpenId, { at: DateTime.formatIso(oldAt), by: "user" });
        yield* seedThread({
          threadId: forkSourceId,
          archivedAt: oldAt,
          settledAt: oldAt,
          updatedAt: oldAt,
          turnItemCount: 4,
        });
        yield* seedThread({
          threadId: liveForkId,
          archivedAt: null,
          settledAt: null,
          updatedAt: recentAt,
          turnItemCount: 1,
          forkedFromThreadId: forkSourceId,
        });

        // 1. Disabled by default when days = 0.
        const disabled = yield* cold.sweep({
          config: { days: 0, archiveDir, allowSameFs: true, dryRun: false },
        });
        expect(disabled.enabled).toBe(false);
        expect(disabled.archivedThreads).toBe(0);

        // 2. Dry-run rehearsal measures exact counts and verifies zstd round-trip without mutating DBs.
        const rehearsal = yield* cold.rehearse({
          days: 30,
          archiveDir,
          allowSameFs: true,
          roundTripSample: 2,
        });
        expect(rehearsal.eligibleThreads).toBe(1);
        expect(rehearsal.turnItemCount).toBe(65);
        expect(rehearsal.nodeCount).toBe(1);
        expect(rehearsal.positionCount).toBe(65);
        expect(rehearsal.userInputRequestsKeptHot).toBe(1);
        expect(rehearsal.roundTripSamples).toHaveLength(1);
        expect(rehearsal.roundTripSamples[0]).toMatchObject({
          threadId: eligibleId,
          turnItemCount: 65,
          nodeCount: 1,
          positionCount: 65,
          verified: true,
        });
        expect(yield* store.coldArchive(eligibleId)).toBeNull();

        // 3. Live sweep archives ONLY eligibleId.
        const swept = yield* cold.sweep({
          config: { days: 30, archiveDir, allowSameFs: true, dryRun: false },
        });
        expect(swept).toMatchObject({
          enabled: true,
          dryRun: false,
          archivedThreads: 1,
          deletedTurnItems: 65,
          deletedNodes: 1,
          deletedPositions: 65,
        });

        const manifest = yield* store.coldArchive(eligibleId);
        expect(manifest).not.toBeNull();
        expect(manifest!.restoredAt).toBeNull();
        expect(manifest!.turnItemCount).toBe(65);
        expect(manifest!.nodeCount).toBe(1);
        expect(manifest!.positionCount).toBe(65);
        expect(manifest!.archivePath).toMatch(/\/2026-11\/t4-eligible-old\.jsonl\.zst$/);
        expect(NodeFS.existsSync(manifest!.archivePath)).toBe(true);

        // Protected threads stayed untouched.
        expect(yield* store.coldArchive(recentId)).toBeNull();
        expect(yield* store.coldArchive(keptOpenId)).toBeNull();
        expect(yield* store.coldArchive(forkSourceId)).toBeNull();

        // In statev2.sqlite: non-card turn items, nodes, and their positions are gone,
        // while the user_input_request card stayed hot!
        const remainingItems = yield* sql<{ readonly type: string }>`
          SELECT type FROM orchestration_v2_projection_turn_items WHERE thread_id = ${eligibleId}
        `;
        expect(remainingItems).toEqual([{ type: "user_input_request" }]);
        const remainingNodes = yield* sql<{ readonly count: number }>`
          SELECT COUNT(*) AS count FROM orchestration_v2_projection_nodes WHERE thread_id = ${eligibleId}
        `;
        expect(remainingNodes[0]?.count).toBe(0);

        // Reading ONLY user_input_request cards (t4-recall/decisions) stays hot WITHOUT hydrating!
        const hotCards = yield* projections.getThreadRecords(eligibleId, ["turnItems"], {
          turnItemTypes: ["user_input_request"],
        });
        expect(hotCards.turnItems).toHaveLength(1);
        expect((yield* store.coldArchive(eligibleId))?.restoredAt).toBeNull();

        // 4. Single-point transparent hydration via ProjectionStore.getThreadSnapshot restores all rows & counts.
        const snapshot = yield* projections.getThreadSnapshot(eligibleId);
        expect(snapshot.projection.turnItems).toHaveLength(66);
        expect(snapshot.projection.nodes).toHaveLength(1);
        expect(snapshot.projection.turnItems[0]).toMatchObject({
          id: TurnItemId.make(`item:${eligibleId}:0`),
          title: "Command 0",
        });

        // Manifest is now marked restored_at, and count triggers restored exact counts.
        const afterRestore = yield* store.coldArchive(eligibleId);
        expect(afterRestore?.restoredAt).not.toBeNull();
        const itemCountRow = yield* sql<{ readonly item_count: number }>`
          SELECT item_count FROM orchestration_v2_projection_thread_item_counts WHERE thread_id = ${eligibleId}
        `;
        expect(itemCountRow[0]?.item_count).toBe(66);
        const restoredPositions = yield* sql<{ readonly count: number }>`
          SELECT COUNT(*) AS count FROM orchestration_v2_turn_item_positions WHERE thread_id = ${eligibleId}
        `;
        expect(restoredPositions[0]?.count).toBe(66);
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect("fails closed if a cold archive file is tampered with (sha256 mismatch)", () =>
    Effect.gen(function* () {
      const archiveDir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-cold-corrupt-"));
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => NodeFS.rmSync(archiveDir, { recursive: true, force: true })),
      );
      const store = yield* T4Store.T4Store;
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const cold = yield* T4ColdArchive;

      const nowMs = Date.parse("2026-12-28T18:00:00.000Z");
      yield* TestClock.setTime(nowMs);
      const oldAt = DateTime.makeUnsafe(Date.parse("2026-10-01T00:00:00.000Z"));
      const threadId = ThreadId.make("t4-corrupt-test");
      yield* seedThread({
        threadId,
        archivedAt: oldAt,
        settledAt: oldAt,
        updatedAt: oldAt,
        turnItemCount: 3,
      });

      const swept = yield* cold.sweep({
        config: { days: 30, archiveDir, allowSameFs: true, dryRun: false },
      });
      expect(swept.archivedThreads).toBe(1);

      const manifest = yield* store.coldArchive(threadId);
      expect(manifest).not.toBeNull();
      // Corrupt one byte on disk.
      const bytes = NodeFS.readFileSync(manifest!.archivePath);
      bytes[bytes.length - 1] = (bytes[bytes.length - 1]! ^ 0xff) & 0xff;
      NodeFS.writeFileSync(manifest!.archivePath, bytes);

      const failed = yield* Effect.flip(projections.getThreadSnapshot(threadId));
      expect(failed._tag).toBe("ProjectionStoreReadError");
      expect((yield* store.coldArchive(threadId))?.restoredAt).toBeNull();
    }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect(
    "hydrates transparently on getTimelinePage (t3_thread_read) and getThreadSnapshotWindow (/threads/:id/bounded)",
    () =>
      Effect.gen(function* () {
        const archiveDir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-cold-views-"));
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => NodeFS.rmSync(archiveDir, { recursive: true, force: true })),
        );
        const store = yield* T4Store.T4Store;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const cold = yield* T4ColdArchive;

        const nowMs = Date.parse("2026-12-28T18:00:00.000Z");
        yield* TestClock.setTime(nowMs);
        const oldAt = DateTime.makeUnsafe(nowMs - 45 * 24 * 3600_000);

        const timelineId = ThreadId.make("t4-cold-timeline");
        const boundedId = ThreadId.make("t4-cold-bounded");
        yield* seedThread({
          threadId: timelineId,
          archivedAt: oldAt,
          settledAt: oldAt,
          updatedAt: oldAt,
          turnItemCount: 5,
        });
        yield* seedThread({
          threadId: boundedId,
          archivedAt: oldAt,
          settledAt: oldAt,
          updatedAt: oldAt,
          turnItemCount: 4,
        });

        const swept = yield* cold.sweep({
          config: { days: 30, archiveDir, allowSameFs: true, dryRun: false },
        });
        expect(swept.archivedThreads).toBe(2);

        // t3_thread_read path -> ProjectionStore.getTimelinePage
        const page = yield* projections.getTimelinePage(timelineId, {
          view: "activity",
          limit: 20,
        });
        expect(page.totalItems).toBe(5);
        expect(page.items).toHaveLength(5);
        expect((yield* store.coldArchive(timelineId))?.restoredAt).not.toBeNull();
        // boundedId is still cold-archived until read.
        expect((yield* store.coldArchive(boundedId))?.restoredAt).toBeNull();

        // /threads/:id/bounded path -> ProjectionStore.getThreadSnapshotWindow
        const bounded = yield* projections.getThreadSnapshotWindow(boundedId, {
          rowLimit: 50,
          userTurnLimit: 10,
          deferWork: false,
          pruneOffWindowMessages: false,
          detachPrompt: false,
        });
        expect(bounded.projection.turnItems).toHaveLength(4);
        expect((yield* store.coldArchive(boundedId))?.restoredAt).not.toBeNull();
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect(
    "never deletes a row inserted during batched purge and skips recently hydrated threads on next sweep",
    () =>
      Effect.gen(function* () {
        const archiveDir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-cold-late-"));
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => NodeFS.rmSync(archiveDir, { recursive: true, force: true })),
        );
        const sql = yield* SqlClient.SqlClient;
        const store = yield* T4Store.T4Store;
        const projections = yield* ProjectionStore.ProjectionStoreV2;
        const cold = yield* T4ColdArchive;

        const nowMs = Date.parse("2026-12-28T18:00:00.000Z");
        yield* TestClock.setTime(nowMs);
        const oldAt = DateTime.makeUnsafe(nowMs - 45 * 24 * 3600_000);
        const threadId = ThreadId.make("t4-cold-late-write");
        yield* seedThread({
          threadId,
          archivedAt: oldAt,
          settledAt: oldAt,
          updatedAt: oldAt,
          turnItemCount: 160,
        });

        const manifestRecorded = yield* Deferred.make<void>();
        const watchedStore = T4Store.T4Store.of({
          ...store,
          recordColdArchive: (row) =>
            store
              .recordColdArchive(row)
              .pipe(Effect.tap(() => Deferred.succeed(manifestRecorded, undefined))),
        });
        const watchedColdLayer = Layer.fresh(coldArchiveLayer).pipe(
          Layer.provide(Layer.succeed(T4Store.T4Store, watchedStore)),
          Layer.provide(Layer.succeed(SqlClient.SqlClient, sql)),
        );
        const sweepCfg = { config: { days: 30, archiveDir, allowSameFs: true, dryRun: false } };
        const swept = yield* Effect.gen(function* () {
          const watchedCold = yield* T4ColdArchive;
          const fiber = yield* Effect.forkChild(watchedCold.sweep(sweepCfg));
          yield* Deferred.await(manifestRecorded);
          // Inject a concurrent row after manifest recording while batched deletes are still yielding.
          yield* sql`
            INSERT INTO orchestration_v2_projection_turn_items (
              turn_item_id, thread_id, run_id, node_id, provider_thread_id, provider_turn_id,
              parent_item_id, ordinal, type, status, updated_at, payload_json, inline_work_output
            )
            SELECT
              'item:late', thread_id, run_id, node_id, provider_thread_id, provider_turn_id,
              parent_item_id, 999999, type, status, updated_at,
              json_set(payload_json, '$.id', 'item:late', '$.ordinal', 999999),
              inline_work_output
            FROM orchestration_v2_projection_turn_items
            WHERE thread_id = ${threadId}
            LIMIT 1
          `;
          return yield* Fiber.join(fiber);
        }).pipe(Effect.provide(watchedColdLayer));
        expect(swept.archivedThreads).toBe(1);
        expect(swept.deletedTurnItems).toBe(160);

        const snap = yield* projections.getThreadSnapshot(threadId);
        expect(snap.projection.turnItems).toHaveLength(161);
        expect(snap.projection.turnItems.some((item) => item.id === "item:late")).toBe(true);

        // Next hourly sweep does not immediately re-archive a recently hydrated thread.
        const secondSweep = yield* cold.sweep(sweepCfg);
        expect(secondSweep.archivedThreads).toBe(0);
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect(
    "fails closed when manifest index read fails at startup and hydrates once DB recovers",
    () =>
      Effect.gen(function* () {
        const archiveDir = NodeFS.mkdtempSync(
          NodePath.join(NodeOS.tmpdir(), "t4-cold-failclosed-"),
        );
        yield* Effect.addFinalizer(() =>
          Effect.sync(() => NodeFS.rmSync(archiveDir, { recursive: true, force: true })),
        );
        const sql = yield* SqlClient.SqlClient;
        const store = yield* T4Store.T4Store;
        const cold = yield* T4ColdArchive;

        const nowMs = Date.parse("2026-12-28T18:00:00.000Z");
        yield* TestClock.setTime(nowMs);
        const oldAt = DateTime.makeUnsafe(nowMs - 45 * 24 * 3600_000);
        const threadId = ThreadId.make("t4-cold-failclosed");
        yield* seedThread({
          threadId,
          archivedAt: oldAt,
          settledAt: oldAt,
          updatedAt: oldAt,
          turnItemCount: 5,
        });

        const swept = yield* cold.sweep({
          config: { days: 30, archiveDir, allowSameFs: true, dryRun: false },
        });
        expect(swept.archivedThreads).toBe(1);

        // Simulate a restarted process whose first manifest read fails transiently.
        let calls = 0;
        const flakyStore = T4Store.T4Store.of({
          ...store,
          activeColdArchiveThreadIds: () =>
            calls++ === 0
              ? Effect.fail(
                  new SqlError.SqlError({
                    reason: new SqlError.UnknownError({
                      cause: "database is locked",
                      message: "database is locked",
                    }),
                  }),
                )
              : store.activeColdArchiveThreadIds(),
        });
        const restartedCold = Layer.fresh(coldArchiveLayer).pipe(
          Layer.provide(Layer.succeed(T4Store.T4Store, flakyStore)),
          Layer.provide(Layer.succeed(SqlClient.SqlClient, sql)),
        );
        const restartedProjections = Layer.fresh(ProjectionStore.layer).pipe(
          Layer.provideMerge(restartedCold),
          Layer.provide(NodeCrypto.layerDigest),
          Layer.provide(Layer.succeed(SqlClient.SqlClient, sql)),
        );

        const [firstAttempt, secondAttempt] = yield* Effect.gen(function* () {
          const restartedProj = yield* ProjectionStore.ProjectionStoreV2;
          const firstErr = yield* Effect.flip(restartedProj.getThreadSnapshot(threadId));
          const secondSnap = yield* restartedProj.getThreadSnapshot(threadId);
          return [firstErr, secondSnap] as const;
        }).pipe(Effect.provide(restartedProjections));

        expect(firstAttempt._tag).toBe("ProjectionStoreReadError");
        expect(secondAttempt.projection.turnItems).toHaveLength(5);
      }).pipe(Effect.provide(makeTestLayer())),
  );

  it.effect("readThreadContext transparently hydrates cold-archived user messages", () =>
    Effect.gen(function* () {
      const archiveDir = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t4-cold-ctx-"));
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => NodeFS.rmSync(archiveDir, { recursive: true, force: true })),
      );
      const projections = yield* ProjectionStore.ProjectionStoreV2;
      const store = yield* T4Store.T4Store;
      const cold = yield* T4ColdArchive;

      const nowMs = Date.parse("2026-12-28T18:00:00.000Z");
      yield* TestClock.setTime(nowMs);
      const oldAt = DateTime.makeUnsafe(nowMs - 45 * 24 * 3600_000);
      const threadId = ThreadId.make("t4-cold-context");
      yield* seedThread({
        threadId,
        archivedAt: oldAt,
        settledAt: oldAt,
        updatedAt: oldAt,
        turnItemCount: 2,
      });
      yield* projections.apply({
        id: EventId.make("evt:user-msg"),
        type: "turn-item.updated",
        threadId,
        runId: RunId.make(`run:${threadId}`),
        nodeId: NodeId.make(`node:${threadId}`),
        occurredAt: oldAt,
        payload: {
          id: TurnItemId.make("item:user-msg"),
          threadId,
          runId: RunId.make(`run:${threadId}`),
          nodeId: NodeId.make(`node:${threadId}`),
          providerThreadId: null,
          providerTurnId: null,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: 10,
          type: "user_message",
          status: "completed",
          title: "User",
          messageId: MessageId.make("msg:human-note"),
          text: "Remember to keep cards hot",
          createdBy: "user",
          creationSource: "web",
          inputIntent: "turn_start",
          attachments: [],
          startedAt: oldAt,
          completedAt: oldAt,
          updatedAt: oldAt,
        },
      });

      const swept = yield* cold.sweep({
        config: { days: 30, archiveDir, allowSameFs: true, dryRun: false },
      });
      expect(swept.archivedThreads).toBe(1);
      expect((yield* store.coldArchive(threadId))?.restoredAt).toBeNull();

      const ctx = yield* readThreadContext(threadId);
      expect(ctx.notes.map((note) => note.text)).toContain("Remember to keep cards hot");
      expect((yield* store.coldArchive(threadId))?.restoredAt).not.toBeNull();
    }).pipe(Effect.provide(makeTestLayer())),
  );
});
