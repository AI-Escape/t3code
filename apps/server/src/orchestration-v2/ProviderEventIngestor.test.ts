import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, describe, it } from "@effect/vitest";
import {
  MessageId,
  NodeId,
  PlanId,
  ProjectId,
  ProviderDriverKind,
  ProviderInstanceId,
  ProviderSessionId,
  RunId,
  RuntimeRequestId,
  ThreadId,
  TurnItemId,
  type OrchestrationV2DomainEvent,
  type OrchestrationV2ExecutionNode,
  type OrchestrationV2PlanArtifact,
  type OrchestrationV2RuntimeRequest,
  type OrchestrationV2TurnItem,
} from "@t3tools/contracts";
import * as IdAllocator from "@t3tools/provider-core/server/IdAllocator";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";

import * as ServerConfig from "../config.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProviderInstanceRegistry from "../provider/ProviderInstanceRegistry.ts";
import * as T4SessionBoxManager from "../t4/remote/T4SessionBoxManager.ts";
import * as GitVcsDriver from "../vcs/GitVcsDriver.ts";
import * as EventSink from "./EventSink.ts";
import * as EventStore from "./EventStore.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ProviderEventIngestor from "./ProviderEventIngestor.ts";
import * as ThreadCommandExecutor from "./ThreadCommandExecutor.ts";

const threadId = ThreadId.make("thread:ingest-plan");
const instanceId = ProviderInstanceId.make("acp");
const originRunId = RunId.make("run:ingest-plan:origin");
const laterRunId = RunId.make("run:ingest-plan:later");

const plan: OrchestrationV2PlanArtifact = {
  id: PlanId.make("plan:ingest-plan"),
  threadId,
  runId: originRunId,
  nodeId: NodeId.make("node:ingest-plan"),
  status: "active",
  kind: "todo_list",
  steps: [{ id: "1", text: "Count to three", status: "running" }],
};

const layer = (() => {
  const database = SqlitePersistence.layerMemory;
  const stores = Layer.merge(
    EventStore.layer,
    ProjectionStore.layer.pipe(Layer.provide(NodeCrypto.layer)),
  ).pipe(Layer.provide(database));
  const git = GitVcsDriver.layer.pipe(
    Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "ingest-plan-" })),
    Layer.provideMerge(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer)),
  );
  return ProviderEventIngestor.layer.pipe(
    Layer.provideMerge(
      Layer.mergeAll(
        stores,
        EventSink.layer.pipe(Layer.provide(Layer.mergeAll(stores, database))),
        IdAllocator.layer,
        ThreadCommandExecutor.layer,
        ProviderInstanceRegistry.layerEmpty,
      ).pipe(Layer.provideMerge(git)),
    ),
  );
})();

const reportedBy = (runId: RunId) =>
  Effect.gen(function* () {
    const ingestor = yield* ProviderEventIngestor.ProviderEventIngestorV2;
    const [event] = yield* ingestor.normalize({
      providerSessionId: ProviderSessionId.make("provider-session:ingest-plan"),
      providerInstanceId: instanceId,
      threadId,
      runId,
      event: { type: "plan.updated", driver: ProviderDriverKind.make("acp"), plan },
    });
    assert(event?.type === "plan.updated" && event.payload.kind === "todo_list");
    assert.equal(event.payload.runId, originRunId);
    return event.payload.reportedByRunId;
  });

const createThread = Effect.gen(function* () {
  const now = yield* DateTime.now;
  const idAllocator = yield* IdAllocator.IdAllocatorV2;
  const eventSink = yield* EventSink.EventSinkV2;
  yield* eventSink.write({
    events: [
      {
        id: yield* idAllocator.allocate.event({ threadId }),
        type: "thread.created",
        threadId,
        occurredAt: now,
        payload: {
          createdBy: "user",
          creationSource: "web",
          id: threadId,
          projectId: ProjectId.make("project:ingest-plan"),
          title: "Plan",
          providerInstanceId: instanceId,
          modelSelection: { instanceId, model: "test" },
          runtimeMode: "full-access",
          interactionMode: "default",
          branch: null,
          worktreePath: null,
          branchPullRequest: null,
          activeOrderKey: null,
          activeProviderThreadId: null,
          lineage: { parentThreadId: null, relationshipToParent: null, rootThreadId: threadId },
          forkedFrom: null,
          createdAt: now,
          updatedAt: now,
          archivedAt: null,
          settledOverride: null,
          settledAt: null,
          lastVisitedAt: null,
          deletedAt: null,
        },
      },
    ],
  });
});

describe("ProviderEventIngestor plan updates", () => {
  it.effect("records the run that reported each todo list update", () =>
    Effect.gen(function* () {
      yield* createThread;
      assert.equal(yield* reportedBy(laterRunId), laterRunId);
      assert.equal(yield* reportedBy(originRunId), originRunId);
    }).pipe(Effect.provide(layer)),
  );

  // t4 fork: AI-819 - mserv gets a linked Session Box file before the user opens the link.
  it.effect("copies files linked in a finished reply, a question card or send_to_user", () =>
    Effect.gen(function* () {
      yield* createThread;
      const ingestor = yield* ProviderEventIngestor.ProviderEventIngestorV2;
      const now = yield* DateTime.now;
      const copied: Array<string> = [];
      const boxes = {
        copyLinkedArtifacts: (_threadId: string, texts: ReadonlyArray<string>) =>
          Effect.sync(() => copied.push(...texts.filter((text) => text.length > 0))),
      } as unknown as T4SessionBoxManager.T4SessionBoxManager["Service"];
      const base = {
        threadId,
        runId: null,
        nodeId: null,
        providerThreadId: null,
        providerTurnId: null,
        nativeItemRef: null,
        parentItemId: null,
        ordinal: 1,
        title: null,
        startedAt: now,
        completedAt: now,
        updatedAt: now,
        status: "completed" as const,
      };
      const reply = (key: string, streaming: boolean): OrchestrationV2TurnItem => ({
        ...base,
        id: TurnItemId.make(`${threadId}:${key}`),
        type: "assistant_message",
        messageId: MessageId.make(`${threadId}:${key}`),
        text: `~/artifacts/AI-819/${key}.mp4`,
        streaming,
      });
      const items: ReadonlyArray<OrchestrationV2TurnItem> = [
        reply("half", true),
        reply("reply", false),
        {
          ...base,
          id: TurnItemId.make(`${threadId}:card`),
          type: "user_input_request",
          requestId: RuntimeRequestId.make(`${threadId}:card`),
          questions: [
            { id: "1", header: "UI", question: "~/artifacts/AI-819/card.mp4", options: [] },
          ],
        },
        {
          ...base,
          id: TurnItemId.make(`${threadId}:sent`),
          type: "dynamic_tool",
          toolName: "mcp__t3-code__send_to_user",
          input: { message: "~/artifacts/AI-819/sent.mp4" },
          output: { sentMessage: "~/artifacts/AI-819/sent.mp4" },
        },
      ];
      yield* Effect.forEach(items, (turnItem) =>
        ingestor.normalize({
          providerSessionId: ProviderSessionId.make("provider-session:links"),
          providerInstanceId: instanceId,
          threadId,
          event: { type: "turn_item.updated", driver: ProviderDriverKind.make("codex"), turnItem },
        }),
      ).pipe(Effect.provideService(T4SessionBoxManager.T4SessionBoxManager, boxes));
      assert.deepEqual(
        copied.map((text) => text.split("/").at(-1)),
        ["reply.mp4", "card.mp4", "sent.mp4"],
      );
    }).pipe(Effect.provide(layer)),
  );

  // t4 fork: AI-105 - a thread's new message-mode question replaces its older open ones.
  it.effect("closes a thread's older open message-mode questions when it asks a new one", () =>
    Effect.gen(function* () {
      const now = yield* DateTime.now;
      const eventSink = yield* EventSink.EventSinkV2;
      const projectionStore = yield* ProjectionStore.ProjectionStoreV2;
      const ingestor = yield* ProviderEventIngestor.ProviderEventIngestorV2;
      const idAllocator = yield* IdAllocator.IdAllocatorV2;
      yield* createThread;
      const driver = ProviderDriverKind.make("codex");
      const providerSessionId = yield* idAllocator.allocate.providerSession({
        providerInstanceId: instanceId,
        threadId,
      });
      const providerThreadId = idAllocator.derive.providerThread({
        driver,
        nativeThreadId: `${threadId}:replace`,
      });
      const providerTurnId = idAllocator.derive.providerTurn({
        driver,
        nativeTurnId: `${threadId}:replace`,
      });
      // In the past: the cancel is stamped now, and a projection keeps the newest update.
      const at = (minutes: number) => DateTime.add(now, { minutes: minutes - 60 });
      const question = (
        key: string,
        text: string,
        minutes: number,
        capability: OrchestrationV2RuntimeRequest["responseCapability"],
      ) => {
        const nodeId = NodeId.make(`${threadId}:${key}`);
        const request: OrchestrationV2RuntimeRequest = {
          id: RuntimeRequestId.make(`${threadId}:${key}`),
          nodeId,
          providerTurnId,
          nativeRequestRef: null,
          kind: "user_input",
          status: "pending",
          responseCapability: capability,
          createdAt: at(minutes),
          resolvedAt: null,
        };
        const node: OrchestrationV2ExecutionNode = {
          id: nodeId,
          threadId,
          runId: null,
          parentNodeId: null,
          rootNodeId: nodeId,
          kind: "user_input_request",
          status: "waiting",
          countsForRun: false,
          providerThreadId,
          providerTurnId,
          nativeItemRef: null,
          runtimeRequestId: request.id,
          checkpointScopeId: null,
          startedAt: at(minutes),
          completedAt: null,
        };
        const item: OrchestrationV2TurnItem = {
          id: TurnItemId.make(`${threadId}:${key}`),
          threadId,
          runId: null,
          nodeId,
          providerThreadId,
          providerTurnId,
          nativeItemRef: null,
          parentItemId: null,
          ordinal: minutes,
          status: "waiting",
          title: text,
          startedAt: at(minutes),
          completedAt: null,
          updatedAt: at(minutes),
          type: "user_input_request",
          requestId: request.id,
          questions: [{ id: text, header: "Run", question: text, options: [] }],
          ...(capability.type === "message" ? { responseMode: "message" as const } : {}),
        };
        return { request, node, item };
      };
      const seed = (fixture: ReturnType<typeof question>) =>
        Effect.gen(function* () {
          const events: Array<OrchestrationV2DomainEvent> = [];
          for (const payload of [
            { type: "runtime-request.updated" as const, payload: fixture.request },
            { type: "node.updated" as const, payload: fixture.node },
            { type: "turn-item.updated" as const, payload: fixture.item },
          ])
            events.push({
              id: yield* idAllocator.allocate.event({ threadId }),
              threadId,
              occurredAt: now,
              ...payload,
            });
          yield* eventSink.write({ events });
        });
      const ask = (fixture: ReturnType<typeof question>) =>
        Effect.gen(function* () {
          yield* ingestor.ingestNormalized({
            providerSessionId,
            providerInstanceId: instanceId,
            threadId,
            event: {
              type: "runtime_request.updated",
              driver,
              runtimeRequest: fixture.request,
            },
          });
          yield* ingestor.ingestNormalized({
            providerSessionId,
            providerInstanceId: instanceId,
            threadId,
            event: {
              type: "turn_item.updated",
              driver,
              // A changed item: an unchanged one is skipped as already stored.
              turnItem: { ...fixture.item, updatedAt: at(30) },
            },
          });
        });
      const older = question("older", "Run the history backfill, capped at $900?", 0, {
        type: "message",
      });
      const live = question("live", "Which workspace?", 1, {
        type: "live",
        providerSessionId,
      });
      const newer = question("newer", "Start the history backfill now?", 10, {
        type: "message",
      });
      // AI-165: an interrupted run marked this card's item and node interrupted while its
      // message-mode request stayed pending - still an open card the newer one replaces.
      const asked = question("stranded", "Ship the sales order links?", 5, { type: "message" });
      const stranded = {
        ...asked,
        node: { ...asked.node, status: "interrupted" as const },
        item: { ...asked.item, status: "interrupted" as const },
      };
      yield* seed(older);
      yield* seed(live);
      yield* seed(stranded);
      yield* seed(newer);
      // A late update of the older card does not close the newer one.
      yield* ask(older);
      const afterOlder = yield* projectionStore.getThreadProjection(threadId);
      assert.equal(
        afterOlder.turnItems.find((entry) => entry.id === newer.item.id)?.status,
        "waiting",
      );
      yield* ask(newer);

      const projection = yield* projectionStore.getThreadProjection(threadId);
      const statusOf = (fixture: ReturnType<typeof question>) => ({
        request: projection.runtimeRequests.find((entry) => entry.id === fixture.request.id)
          ?.status,
        item: projection.turnItems.find((entry) => entry.id === fixture.item.id)?.status,
      });
      assert.deepEqual(statusOf(older), { request: "cancelled", item: "cancelled" });
      assert.deepEqual(statusOf(stranded), { request: "cancelled", item: "cancelled" });
      assert.deepEqual(statusOf(newer), { request: "pending", item: "waiting" });
      assert.deepEqual(statusOf(live), { request: "pending", item: "waiting" });
    }).pipe(Effect.provide(layer)),
  );
});
